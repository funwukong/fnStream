"""电视直播固定地址：不预热、不检测（2026-12-16 池田定规）。

直播点哪条播哪条、播放时直连原地址；启动/海报墙/打开目录本就不碰
直播地址，这里锁死点开频道详情这一漏口：_warm_playlist 与浏览探活
都必须跳过 zhibo。
"""
from unittest.mock import MagicMock, patch

import app as appmod
import hls_race


def test_warm_playlist_skips_zhibo():
    picked = {"zhibo": True, "url": "https://live.example/cctv1.m3u8",
              "line": "直播线路", "index": 0, "online_guid": "og-live"}
    with patch.object(hls_race.asyncio, "create_task") as create:
        hls_race._warm_playlist("mg-live", picked, MagicMock())
    create.assert_not_called()


def test_warm_playlist_still_warms_vod():
    picked = {"url": "https://vod.example/movie.m3u8",
              "line": "线路1", "index": 0, "online_guid": "og-vod"}
    hls_race._PLAYLIST_CACHE.pop(hls_race._playlist_cache_key(picked), None)
    hls_race._PLAYLIST_FUT.pop(hls_race._playlist_cache_key(picked), None)
    with patch.object(hls_race.asyncio, "create_task") as create:
        hls_race._warm_playlist("mg-vod", picked, MagicMock())
    create.assert_called_once()
    # create_task 被 mock，协程未被调度，关掉避免警告
    create.call_args[0][0].close()


def test_browse_probe_guids_skip_zhibo(monkeypatch):
    briefs = {
        "og-live": {"guid": "og-live", "locator": {"kind": "zhibo"}},
        "og-vod": {"guid": "og-vod", "locator": {"kind": "cms"}},
    }
    monkeypatch.setattr(appmod.store, "get_title_by_guid",
                        lambda og: briefs.get(og))
    rows = [{"guid": "og-live"}, {"guid": "og-vod"}]
    assert appmod._browse_probe_guids(rows) == ["og-vod"]
