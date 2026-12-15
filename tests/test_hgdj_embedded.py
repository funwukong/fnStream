"""红果剧场内嵌引擎：字段映射 / 内嵌-外置判定 / 缓存上限（纯函数，无网络）。

引擎子进程与真实红果接口不在单测范围（需 NAS Node + 真机验证）；
这里锁住 Python 侧契约：hongguo-web 条目字段 -> 内部 rec、
hgdj_url 空/旧默认=内嵌、自定义=外置、缓存上限读取与夹取。
"""
import asyncio
import time
from unittest.mock import AsyncMock

import hgdj
import hongguo_engine


def test_lib_name_is_hongguo_theater():
    assert hgdj.HGDJ_LIB_NAME == "红果短剧"


def _isolate_library(monkeypatch):
    monkeypatch.setattr(hgdj, "_cfg", lambda: (True, "http://test", True))
    monkeypatch.setattr(hgdj, "_cache", {"items": {"old": {}}, "order": ["old"],
                                       "ts": time.time(), "all_loaded": True})
    monkeypatch.setattr(hgdj, "_disk_loaded", True)
    monkeypatch.setattr(hgdj, "_refresh_status", dict(hgdj._refresh_status))
    monkeypatch.setattr(hgdj, "_last_fetch_stats", {})
    monkeypatch.setattr(hgdj, "_next_check", 0.0)
    monkeypatch.setattr(hgdj, "_refresh_task", None)
    monkeypatch.setattr(hgdj, "_save", lambda **kwargs: None)
    monkeypatch.setattr(hgdj, "_auth_headers", AsyncMock(return_value={}))
    monkeypatch.setattr(hgdj, "_ensure_engine", AsyncMock(return_value=True))


def test_refresh_publishes_latest_before_backfill(monkeypatch):
    _isolate_library(monkeypatch)
    monkeypatch.setattr(hgdj, "HGDJ_GENRES", ("short_play",))

    async def request(client, url, headers):
        if "/latest" in url:
            return {"items": [{"series_id": 1, "title": "首批"}]}
        assert hgdj.refresh_status()["stage"] == "backfill"
        assert hgdj.series_guids() == [hgdj.hgdj_guid_of(1), "old"]
        assert not hgdj.refresh_status()["all_loaded"]
        return {"items": [{"series_id": 2, "title": "补充"}]}

    monkeypatch.setattr(hgdj, "_get_json", request)
    assert asyncio.run(hgdj.fetch_library(force=True))
    assert hgdj.total() == 3
    assert hgdj.refresh_status()["all_loaded"]


def test_cached_start_checks_engine_once_without_refetch(monkeypatch):
    _isolate_library(monkeypatch)

    async def run():
        hgdj.kick_refresh()
        assert hgdj.refresh_status()["stage"] == "starting"
        hgdj.kick_refresh()
        await hgdj._refresh_task
        assert hgdj.refresh_status()["stage"] == "cached"
        hgdj._ensure_engine.assert_awaited_once()
        hgdj._auth_headers.assert_not_called()
        hgdj._ensure_engine.return_value = False
        hgdj.kick_refresh(force=True)
        await hgdj._refresh_task
        assert hgdj.refresh_status()["stage"] == "failed"
        assert hgdj.series_guids() == ["old"]

    asyncio.run(run())


def test_raw_rec_maps_hongguo_web_item():
    raw = {
        "series_id": "12345",
        "title": "测试短剧",
        "cover": "https://example.com/c.jpg",
        "abstract": "简介文本",
        "tags": ["逆袭", "都市"],
        "episode_cnt": 80,
        "vid": "v1",
    }
    rec = hgdj._raw_rec(raw)
    assert rec["title"] == "测试短剧"
    assert rec["pic"] == "https://example.com/c.jpg"
    assert rec["pic_cms"] == "https://example.com/c.jpg"
    assert rec["overview"] == "简介文本"
    assert rec["tags"] == ["逆袭", "都市"]
    assert rec["episode_cnt"] == 80
    assert rec["hgdj_sid"] == "12345"
    assert len(rec["eps"]) == 80
    assert rec["eps"][0] == {"name": "第1集", "hgdj_ep": 1}
    assert rec["guid"] == hgdj.hgdj_guid_of("12345")


def test_raw_rec_clamps_episode_cnt():
    rec = hgdj._raw_rec({"series_id": "1", "title": "x", "episode_cnt": 99999})
    assert rec["episode_cnt"] == 1000
    rec = hgdj._raw_rec({"series_id": "1", "title": "x", "episode_cnt": "bad"})
    assert rec["episode_cnt"] == 0
    assert rec["eps"] == []


def _cfg_with(monkeypatch, values):
    monkeypatch.setattr(
        hgdj.config, "read",
        lambda k, d=None: values.get(k, d))
    hgdj.invalidate_config_cache()
    return hgdj._cfg()


def test_cfg_empty_url_is_embedded(monkeypatch):
    on, base, embedded = _cfg_with(
        monkeypatch, {"hgdj_enabled": True, "hgdj_url": ""})
    assert on is True
    assert embedded is True
    assert base == hongguo_engine.BASE_URL


def test_cfg_legacy_url_is_embedded(monkeypatch):
    _on, base, embedded = _cfg_with(
        monkeypatch,
        {"hgdj_enabled": True, "hgdj_url": "http://127.0.0.1:18098"})
    assert embedded is True
    assert base == hongguo_engine.BASE_URL


def test_cfg_custom_url_is_external(monkeypatch):
    _on, base, embedded = _cfg_with(
        monkeypatch,
        {"hgdj_enabled": True, "hgdj_url": "http://192.168.1.20:8000/"})
    assert embedded is False
    assert base == "http://192.168.1.20:8000"


def test_cache_max_mb_default_and_parse(monkeypatch):
    monkeypatch.setattr(
        hongguo_engine.config, "read", lambda k, d=None: d)
    assert hongguo_engine.cache_max_mb() == 2048
    monkeypatch.setattr(
        hongguo_engine.config, "read", lambda k, d=None: "512")
    assert hongguo_engine.cache_max_mb() == 512
    monkeypatch.setattr(
        hongguo_engine.config, "read", lambda k, d=None: "bad")
    assert hongguo_engine.cache_max_mb() == 2048
    monkeypatch.setattr(
        hongguo_engine.config, "read", lambda k, d=None: -5)
    assert hongguo_engine.cache_max_mb() == 0


def test_engine_status_shape():
    st = hongguo_engine.status()
    for key in ("running", "pid", "port", "node",
                "cache_bytes", "cache_files", "cache_max_mb", "last_error"):
        assert key in st
    assert st["port"] == 18099
