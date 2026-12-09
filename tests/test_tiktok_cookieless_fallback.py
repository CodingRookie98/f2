# path: tests/test_tiktok_cookieless_fallback.py

from types import SimpleNamespace

import httpx

import f2.utils.http.utils as f2_http_utils
from f2.apps.tiktok.dl import TiktokDownloader
from f2.apps.tiktok.filter import UserPostFilter


class _DummyProgress:
    async def add_task(self, *args, **kwargs):
        return 0

    async def update(self, *args, **kwargs):
        return None


def test_user_post_filter_extracts_sorted_fallback_play_urls():
    raw_data = {
        "hasMore": False,
        "cursor": 0,
        "itemList": [
            {
                "id": "1001",
                "createTime": 1700000000,
                "desc": "sample",
                "author": {
                    "id": "u1",
                    "secUid": "sec1",
                    "nickname": "nick",
                    "uniqueId": "uniq",
                },
                "music": {"id": "m1", "title": "song"},
                "stats": {},
                "video": {
                    "playAddr": "https://v16-webapp-prime.us.tiktok.com/primary",
                    "bitrateInfo": [
                        {
                            "Bitrate": 500000,
                            "PlayAddr": {
                                "UrlList": [
                                    "https://v16-webapp-prime.us.tiktok.com/low",
                                    "https://www.tiktok.com/aweme/v1/play/?id=low",
                                ]
                            },
                        },
                        {
                            "Bitrate": 1800000,
                            "PlayAddr": {
                                "UrlList": [
                                    "https://v16-webapp-prime.us.tiktok.com/high",
                                    "https://www.tiktok.com/aweme/v1/play/?id=high",
                                    "https://www.tiktok.com/aweme/v1/play/?id=high",
                                ]
                            },
                        },
                    ],
                },
            },
            {
                "id": "1002",
                "createTime": 1700000001,
                "desc": "no_fallback",
                "author": {
                    "id": "u2",
                    "secUid": "sec2",
                    "nickname": "nick2",
                    "uniqueId": "uniq2",
                },
                "music": {"id": "m2", "title": "song2"},
                "stats": {},
                "video": {"playAddr": ""},
            },
        ],
    }

    filt = UserPostFilter(raw_data)
    assert filt.video_fallback_playAddr == [
        [
            "https://www.tiktok.com/aweme/v1/play/?id=high",
            "https://www.tiktok.com/aweme/v1/play/?id=low",
        ],
        [],
    ]


async def test_tiktok_downloader_skips_empty_url_and_uses_cookieless_fallback(
    monkeypatch, tmp_path
):
    requests_log = []
    payload_1 = b"video-bytes-1"
    payload_2 = b"video-bytes-2"

    def handler(request):
        host = request.url.host
        cookie = request.headers.get("cookie")
        requests_log.append((request.method, host, cookie))
        if host == "v16-webapp-prime.us.tiktok.com":
            return httpx.Response(403, headers={"Server": "AkamaiGHost"}, text="Denied")
        if host == "www.tiktok.com":
            if cookie is not None:
                return httpx.Response(403, text="Cookie rejected")
            body = payload_1 if "id=1" in str(request.url) else payload_2
            return httpx.Response(
                200,
                headers={"Content-Length": str(len(body))},
                content=body,
            )
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    real_client = httpx.AsyncClient

    def mocked_client(**kwargs):
        kwargs.pop("transport", None)
        kwargs.pop("mounts", None)
        return real_client(transport=transport, **kwargs)

    mock_httpx = SimpleNamespace(
        AsyncClient=mocked_client,
        AsyncHTTPTransport=httpx.AsyncHTTPTransport,
        Timeout=httpx.Timeout,
        Limits=httpx.Limits,
        TimeoutException=httpx.TimeoutException,
        ConnectTimeout=httpx.ConnectTimeout,
        ReadTimeout=httpx.ReadTimeout,
        HTTPStatusError=httpx.HTTPStatusError,
    )
    monkeypatch.setattr(f2_http_utils, "httpx", mock_httpx)

    downloader = TiktokDownloader(
        {
            "cookie": "tt_chain_token=secret",
            "headers": {"User-Agent": "ua-test", "Referer": "https://www.tiktok.com/"},
        }
    )
    downloader.progress = _DummyProgress()
    downloader._aclient = httpx.AsyncClient(
        transport=transport, headers=downloader.headers
    )
    downloader._build_cookieless_client = lambda: httpx.AsyncClient(  # type: ignore[method-assign]
        transport=transport,
        headers={k: v for k, v in downloader.headers.items() if k.lower() != "cookie"},
        follow_redirects=True,
    )

    kwargs = {
        "naming": "{aweme_id}",
        "folderize": False,
        "cover": False,
        "music": False,
        "desc": False,
        "interval": "all",
    }

    # Empty URL without fallback must not initiate any HTTP request
    await downloader.handler_download(
        kwargs,
        {
            "aweme_id": "000",
            "secUid": "sec0",
            "privateItem": False,
            "secret": False,
            "video_playAddr": "",
            "video_fallback_playAddr": [],
        },
        tmp_path,
    )
    await downloader.execute_tasks()
    assert requests_log == []

    await downloader.handler_download(
        kwargs,
        {
            "aweme_id": "111",
            "secUid": "sec1",
            "privateItem": False,
            "secret": False,
            "video_playAddr": "https://v16-webapp-prime.us.tiktok.com/v1",
            "video_fallback_playAddr": ["https://www.tiktok.com/aweme/v1/play/?id=1"],
        },
        tmp_path,
    )
    await downloader.execute_tasks()
    v16_hits_after_first = sum(
        1 for _m, h, _c in requests_log if h == "v16-webapp-prime.us.tiktok.com"
    )
    assert v16_hits_after_first > 0
    assert downloader._prefer_cookieless_fallback is True

    await downloader.handler_download(
        kwargs,
        {
            "aweme_id": "222",
            "secUid": "sec2",
            "privateItem": False,
            "secret": False,
            "video_playAddr": "https://v16-webapp-prime.us.tiktok.com/v2",
            "video_fallback_playAddr": ["https://www.tiktok.com/aweme/v1/play/?id=2"],
        },
        tmp_path,
    )
    await downloader.execute_tasks()
    v16_hits_after_second = sum(
        1 for _m, h, _c in requests_log if h == "v16-webapp-prime.us.tiktok.com"
    )
    assert v16_hits_after_second == v16_hits_after_first

    await downloader.close()
    assert (tmp_path / "111_video.mp4").read_bytes() == payload_1
    assert (tmp_path / "222_video.mp4").read_bytes() == payload_2
    assert [(m, c) for m, h, c in requests_log if h == "www.tiktok.com"] == [
        ("GET", None),
        ("GET", None),
    ]
