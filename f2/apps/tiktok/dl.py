# path: f2/apps/tiktok/dl.py

import asyncio
import contextlib
import re
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

import aiofiles  # type: ignore
import httpx
from rich.live import Live
from rich.progress import TaskID
from rich.rule import Rule

from f2.apps.tiktok.db import AsyncUserDB
from f2.apps.tiktok.utils import format_file_name
from f2.cli.cli_console import RichConsoleManager
from f2.dl.base_downloader import BaseDownloader
from f2.exceptions.conf_exceptions import ConfError
from f2.i18n.translator import _
from f2.log.logger import logger
from f2.utils.core.run_report import record_completed_download
from f2.utils.core.signal import SignalManager
from f2.utils.http.utils import trim_filename
from f2.utils.time.filter import filter_by_date_interval
from f2.utils.time.timestamp import get_timestamp, parse_interval, timestamp_2_str

_CONTENT_RANGE_PATTERN = re.compile(r"^bytes\s+(\d+)-(\d+)/(\d+|\*)")


class TiktokDownloader(BaseDownloader):
    def __init__(self, kwargs: dict = {}):
        # 只检查是否提供了 cookie：空字符串允许通过，抖音直播等请求不需要用户的 cookie
        if kwargs.get("cookie") is None:
            raise ConfError(
                _(
                    "cookie不能为空。请提供有效的 cookie 参数，或自动从浏览器获取。如 `--auto-cookie edge`"
                ),
                key="cookie",
            )

        # 日期区间格式错误时在请求前报错，否则各模式会翻完所有页面，却因筛选失败一个都不下载
        parse_interval(kwargs.get("interval"))

        super().__init__(kwargs)
        self._fallback_urls_by_target: Dict[Path, List[str]] = {}
        self._prefer_cookieless_fallback = False
        self._logged_cookieless_switch = False

    async def save_last_aweme_id(self, secUid: str, aweme_id: str) -> None:
        """
        保存最后一个请求的aweme_id
        (Save the last requested aweme_id)

        Args:
            aweme_id (str): 作品id (aweme_id)
        """

        async with AsyncUserDB("tiktok_users.db") as db:
            await db.update_user_info(secUid=secUid, last_aweme_id=aweme_id)

    def _build_cookieless_client(self) -> httpx.AsyncClient:
        cookieless_headers = {
            k: v for k, v in self.headers.items() if k.lower() != "cookie"
        }
        return httpx.AsyncClient(
            headers=cookieless_headers,
            mounts=self._create_mount(async_mode=True),
            trust_env=self._trust_env(),
            verify=self._verify,
            follow_redirects=True,
            timeout=httpx.Timeout(connect=15.0, read=60.0, write=30.0, pool=30.0),
        )

    @staticmethod
    def _parse_fallback_content_range(
        response: httpx.Response,
    ) -> Tuple[Optional[int], int]:
        raw = response.headers.get("Content-Range", "")
        match = _CONTENT_RANGE_PATTERN.match(raw)
        if not match:
            return None, 0
        start = int(match.group(1))
        total = int(match.group(3)) if match.group(3) != "*" else 0
        return start, total

    async def _download_cookieless_fallback(
        self, task_id: TaskID, fallback_urls: Sequence[str], full_path: Path
    ) -> bool:
        async with self.semaphore:
            try:
                full_path.parent.mkdir(parents=True, exist_ok=True)
            except OSError as exc:
                await self._record_local_file_error(task_id, full_path, exc)
                return False

            tmp_path = full_path.with_suffix(".tmp")
            async with self._build_cookieless_client() as client:
                for url in fallback_urls:
                    for attempt in range(2):
                        if SignalManager.is_shutdown_signaled():
                            return False
                        start_byte = tmp_path.stat().st_size if tmp_path.exists() else 0
                        req_headers = (
                            {"Range": f"bytes={start_byte}-"} if start_byte > 0 else {}
                        )
                        expected_size = 0
                        try:
                            async with client.stream(
                                "GET", url, headers=req_headers
                            ) as response:
                                status_code = response.status_code
                                if status_code not in (200, 206):
                                    logger.debug(
                                        f"无 Cookie 备用链路返回 HTTP {status_code}：{full_path.name}"
                                    )
                                    break

                                if status_code == 206:
                                    range_start, total = (
                                        self._parse_fallback_content_range(response)
                                    )
                                    if (
                                        start_byte > 0
                                        and range_start is not None
                                        and range_start != start_byte
                                    ):
                                        tmp_path.unlink(missing_ok=True)
                                        start_byte = 0
                                    expected_size = total
                                else:
                                    if start_byte > 0:
                                        tmp_path.unlink(missing_ok=True)
                                        start_byte = 0
                                    raw_cl = response.headers.get("Content-Length")
                                    expected_size = (
                                        int(raw_cl)
                                        if raw_cl and raw_cl.isdigit()
                                        else 0
                                    )

                                await self.progress.update(
                                    task_id,
                                    completed=start_byte,
                                    total=expected_size or None,
                                )
                                async with aiofiles.open(
                                    tmp_path, "ab" if start_byte else "wb"
                                ) as handle:
                                    async for chunk in response.aiter_bytes(65536):
                                        if SignalManager.is_shutdown_signaled():
                                            break
                                        if not chunk:
                                            continue
                                        await handle.write(chunk)
                                        await self.progress.update(
                                            task_id,
                                            advance=len(chunk),
                                            total=expected_size or None,
                                        )
                        except (httpx.HTTPError, OSError) as exc:
                            logger.debug(
                                f"无 Cookie 备用链路尝试 {attempt + 1}/2 失败 ({full_path.name})：{exc}"
                            )
                            if attempt == 0:
                                await asyncio.sleep(1.0)
                            continue

                        if tmp_path.exists():
                            actual_size = tmp_path.stat().st_size
                            if actual_size > 0 and (
                                expected_size == 0 or actual_size == expected_size
                            ):
                                try:
                                    tmp_path.rename(full_path)
                                except (FileExistsError, PermissionError):
                                    tmp_path.replace(full_path)
                                logger.info(
                                    _("[green][  完成  ]：{0}[/green]").format(
                                        full_path.name
                                    )
                                    + " (cookieless fallback)"
                                )
                                record_completed_download()
                                await self.progress.update(
                                    task_id,
                                    description=_("[green][  完成  ]：[/green]"),
                                    filename=trim_filename(full_path.name, 45),
                                    state="completed",
                                    visible=False,
                                )
                                return True

                        with contextlib.suppress(OSError):
                            tmp_path.unlink(missing_ok=True)
            return False

    async def download_file(
        self,
        task_id: TaskID,
        urls: Union[str, List[str]],
        full_path: Union[str, Path],
    ) -> None:
        target_path = self._ensure_path(full_path)
        fallback_urls = self._fallback_urls_by_target.pop(target_path, None)
        if not fallback_urls:
            await super().download_file(task_id, urls, full_path)
            return

        if self._prefer_cookieless_fallback:
            if await self._download_cookieless_fallback(
                task_id, fallback_urls, target_path
            ):
                return
            await super().download_file(task_id, urls, full_path)
            return

        await super().download_file(task_id, urls, full_path)
        if target_path.is_file() and target_path.stat().st_size > 0:
            return

        if await self._download_cookieless_fallback(
            task_id, fallback_urls, target_path
        ):
            self._prefer_cookieless_fallback = True
            if not self._logged_cookieless_switch:
                self._logged_cookieless_switch = True
                logger.info(
                    "TikTok 主链下载受阻，已通过无 Cookie 备用链路完成下载；后续视频将优先直走备用链路。"
                )

    async def filter_aweme_datas_by_interval(
        self, aweme_datas: Union[list, dict], interval: str
    ) -> Union[list[dict], dict, None]:
        """
        筛选指定日期区间内的作品

        Args:
            aweme_datas (Union[list, dict]): 作品数据列表
            interval (str): 日期区间，格式：2022-01-01|2023-01-01

        Returns:
            filtered_aweme_datas (Union[list, dict]): 筛选后的作品数据列表
        """

        if not aweme_datas or not interval:
            return None

        start_str, end_str = interval.split("|")

        try:
            start_date = datetime.strptime(start_str + " 00-00-00", "%Y-%m-%d %H-%M-%S")
            end_date = datetime.strptime(end_str + " 23-59-59", "%Y-%m-%d %H-%M-%S")
            logger.info(_("筛选日期区间：{0} 至 {1}").format(start_date, end_date))
        except ValueError:
            logger.error(_("日期区间参数格式错误，请查阅文档后重试"))
            return None

        if isinstance(aweme_datas, dict):
            aweme_date_str = str(aweme_datas.get("createTime"))
            if not aweme_date_str:
                logger.warning(_("作品发布时间为空"))
                return None
            try:
                aweme_date = datetime.strptime(aweme_date_str, "%Y-%m-%d %H-%M-%S")
            except ValueError:
                logger.warning(_("无法解析作品发布时间：{0}").format(aweme_date_str))
                return None

            # 检查作品发布时间是否在指定区间内
            if start_date <= aweme_date <= end_date:
                logger.info(
                    _("作品发布时间在指定区间内：作品id {0} 发布时间 {1}").format(
                        aweme_datas.get("aweme_id"), aweme_date_str
                    )
                )
                return aweme_datas
            else:
                logger.warning(
                    _("作品发布时间不在指定区间内：{0}").format(aweme_date_str)
                )
                return None

        elif isinstance(aweme_datas, list):
            # 遍历列表中的每个字典
            filtered_list = []
            for aweme_data in aweme_datas:
                filtered_data = await self.filter_aweme_datas_by_interval(
                    aweme_data, interval
                )
                # 确保只添加非空的字典类型结果
                if filtered_data is not None:
                    if isinstance(filtered_data, dict):
                        filtered_list.append(filtered_data)
                    elif isinstance(filtered_data, list):
                        # 扁平化列表结果
                        filtered_list.extend(filtered_data)

            return filtered_list

    async def create_download_tasks(
        self, kwargs: dict, aweme_datas: Union[list, dict], user_path: Any
    ) -> None:
        """
        创建下载任务

        Args:
            kwargs (dict): 命令行参数
            aweme_datas (list, dict): 作品数据列表或字典
            user_path (str): 用户目录路径
        """

        if (
            not kwargs
            or not aweme_datas
            or not isinstance(aweme_datas, (list, dict))
            or not user_path
        ):
            return

        # 统一处理，将 aweme_datas 转为列表
        aweme_datas_list = (
            [aweme_datas] if isinstance(aweme_datas, dict) else aweme_datas
        )

        # 筛选指定日期区间内的作品
        if kwargs.get("interval") is None:
            logger.warning(_("未提供日期区间参数"))
        elif kwargs.get("interval") != "all":
            filtered_data = await filter_by_date_interval(
                aweme_datas_list, str(kwargs.get("interval")), "createTime"
            )
            # 处理返回结果确保类型一致
            if filtered_data is None:
                aweme_datas_list = []
            elif isinstance(filtered_data, dict):
                aweme_datas_list = [filtered_data]
            else:
                aweme_datas_list = filtered_data

        # 检查是否有符合条件的作品
        if not aweme_datas_list:
            if kwargs.get("interval") and kwargs.get("interval") != "all":
                logger.warning(
                    _("没有找到更多符合日期区间 '{0}' 的作品，请检查参数设置").format(
                        kwargs.get("interval")
                    )
                )
            else:
                logger.warning(_("没有可处理的作品数据"))
            return

        # 使用 Rich 的 Live 管理器
        with Live(
            console=RichConsoleManager().rich_console,
            auto_refresh=False,
            # refresh_per_second=2,
            vertical_overflow="visible",
        ) as live:
            for aweme_data in aweme_datas_list:
                await self.handler_download(kwargs, aweme_data, user_path)
                # 手动刷新防止过快闪屏
                live.refresh()

            # 延时更新，避免过快刷新导致界面错乱
            await asyncio.sleep(0.2)
            # 动态更新规则输出
            live.update(Rule(_("当前任务处理完成")))

            await self.execute_tasks()

    async def handler_download(
        self, kwargs: dict, aweme_data_dict: dict, user_path: Any
    ) -> None:
        """
        处理下载任务

        Args:
            kwargs (dict): 命令行参数
        """

        # 构建文件夹路径
        base_path = (
            self._folder_path(
                user_path,
                format_file_name(
                    kwargs.get("naming", "{create}_{desc}"), aweme_data_dict
                ),
            )
            if kwargs.get("folderize")
            else user_path
        )

        secUid = str(aweme_data_dict.get("secUid"))  # 用户ID
        aweme_privateItem = aweme_data_dict.get(
            "privateItem"
        )  # 作品权限 false公开, true私密
        aweme_secret = aweme_data_dict.get("secret")  # 作品权限 false公开, true私密
        aweme_id = str(aweme_data_dict.get("aweme_id"))  # 视频ID

        logger.debug(f"========{aweme_id}========")
        logger.debug(aweme_data_dict)
        logger.debug("===================================")

        # 检查作品是否被屏蔽
        if aweme_privateItem:
            logger.warning(_("该 {0} 作品已被屏蔽，无法下载").format(aweme_id))
            return

        # 检查作品是否可见
        if not aweme_secret:
            video_name = (
                format_file_name(
                    kwargs.get("naming", "{create}_{desc}"), aweme_data_dict
                )
                + "_video"
            )

            video_url = aweme_data_dict.get("video_playAddr")
            fallback_urls = [
                u
                for u in (aweme_data_dict.get("video_fallback_playAddr") or [])
                if isinstance(u, str) and u
            ]
            if fallback_urls:
                _fname, target_path = self._build_target(base_path, video_name, ".mp4")
                self._fallback_urls_by_target[self._ensure_path(target_path)] = (
                    fallback_urls
                )
            if video_url:
                await self.initiate_download(
                    _("视频"), video_url, base_path, video_name, ".mp4"
                )
            elif fallback_urls:
                await self.initiate_download(
                    _("视频"), fallback_urls[0], base_path, video_name, ".mp4"
                )
            else:
                logger.warning(_("{0} 该作品没有视频链接，无法下载").format(aweme_id))

            # 处理音乐下载任务
            if kwargs.get("music"):
                music_name = (
                    format_file_name(
                        kwargs.get("naming", "{create}_{desc}"), aweme_data_dict
                    )
                    + "_music"
                )

                music_url = aweme_data_dict.get("music_playUrl")
                if music_url is not None:
                    # 原声有 MP3 也有 M4A，此前一律存成 .mp3
                    music_suffix = await self._media_suffix(music_url, ".mp3")
                    await self.initiate_download(
                        _("原声"), music_url, base_path, music_name, music_suffix
                    )
                else:
                    logger.warning(_("{0} 该原声已被屏蔽，无法下载").format(aweme_id))

            # 处理封面下载任务
            if kwargs.get("cover"):
                cover_name = (
                    format_file_name(
                        kwargs.get("naming", "{create}_{desc}"), aweme_data_dict
                    )
                    + "_cover"
                )
                animated_cover_url = aweme_data_dict.get("video_dynamicCover")
                cover_url = aweme_data_dict.get("video_cover")
                if animated_cover_url is not None:
                    # 动态封面有 WebP 也有 JPEG，此前一律存成 .webp
                    cover_suffix = await self._media_suffix(animated_cover_url, ".webp")
                    await self.initiate_download(
                        _("封面"),
                        animated_cover_url,
                        base_path,
                        cover_name,
                        cover_suffix,
                    )
                elif cover_url is not None:
                    logger.debug(_("{0} 该作品没有动态封面").format(aweme_id))
                    await self.initiate_download(
                        _("封面"), cover_url, base_path, cover_name, ".jpeg"
                    )
                else:
                    logger.warning(_("{0} 该作品没有封面").format(aweme_id))

            # 处理文案下载任务
            if kwargs.get("desc"):
                desc_name = (
                    format_file_name(
                        kwargs.get("naming", "{create}_{desc}"), aweme_data_dict
                    )
                    + "_desc"
                )
                desc_content = aweme_data_dict.get("desc")
                await self.initiate_static_download(
                    _("文案"), desc_content, base_path, desc_name, ".txt"
                )

        # 保存最后一个aweme_id
        await self.save_last_aweme_id(secUid, aweme_id)

    async def create_stream_tasks(
        self, kwargs: dict, webcast_datas: Union[list, dict], user_path: Any
    ) -> None:
        """
        创建视频流下载任务

        Args:
            kwargs (dict): 命令行参数
            aweme_datas (list, dict): 作品数据列表或字典
            user_path (str): 用户目录路径
        """

        if (
            not kwargs
            or not webcast_datas
            or not isinstance(webcast_datas, (list, dict))
            or not user_path
        ):
            return

        if isinstance(webcast_datas, dict):
            await self.handler_stream(kwargs, webcast_datas, user_path)
        else:
            for webcast_data in webcast_datas:
                await self.handler_stream(kwargs, webcast_data, user_path)

        # 执行下载任务
        await self.execute_tasks()

    async def handler_stream(
        self, kwargs: dict, webcast_data_dict: dict, user_path: Any
    ) -> None:
        """
        处理视频流下载任务

        Args:
            kwargs (dict): 命令行参数
        """
        # 构建自定义字段
        custom_fields = {
            "create": timestamp_2_str(timestamp=get_timestamp(unit="sec")),
            "nickname": webcast_data_dict.get("nickname", ""),
            "uniqueId": webcast_data_dict.get("uniqueId", ""),
            "aweme_id": webcast_data_dict.get("live_room_id", ""),
            "desc": webcast_data_dict.get("live_title", ""),
            "uid": webcast_data_dict.get("user_id", ""),
        }

        # 格式化文件名
        formated_name = format_file_name(
            kwargs.get("naming", "{create}_{desc}"),
            webcast_data_dict,
            custom_fields=custom_fields,
        )

        # 构建文件夹路径
        base_path = (
            self._folder_path(user_path, formated_name)
            if kwargs.get("folderize")
            else user_path
        )

        webcast_name = f"{formated_name}_live"
        webcast_url = webcast_data_dict.get("live_hls_url", None)

        # 检查直播流URL是否有效
        if webcast_url is not None and isinstance(webcast_url, str):
            # HLS 流录下来是 MPEG-TS，此前存成 .flv，按扩展名识别格式的播放器打不开
            await self.initiate_m3u8_download(
                _("直播"), webcast_url, base_path, webcast_name, ".ts"
            )
        else:
            logger.warning(_("直播流URL无效，无法下载"))
