"""红果已移除（修 bug「红果模块很卡」）：入口恒关 + 防御性纯函数。

enabled 恒 False、kick 不建库、total 恒 0、引擎 ensure/install 不启动、
status 报 disabled；字段映射等防御性代码保留，回退旧包不受影响。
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


def test_fetch_library_disabled_never_fetches(monkeypatch):
    """红果已移除：即使 _cfg 被 mock 成开启，fetch 也不打引擎。"""
    _isolate_library(monkeypatch)
    called = []

    async def request(client, url, headers):
        called.append(url)
        return {"items": []}

    monkeypatch.setattr(hgdj, "_get_json", request)
    assert asyncio.run(hgdj.fetch_library(force=True)) is False
    assert called == []
    assert hgdj.total() == 0
    assert hgdj.refresh_status()["stage"] == "disabled"
    assert hgdj.refresh_status()["library_total"] == 0


def test_kick_refresh_noop_only_stops_residual_engine(monkeypatch):
    """kick 不建库/不启动；唯一动作是停旧版残留引擎孤儿。"""
    _isolate_library(monkeypatch)
    stopped = []
    monkeypatch.setattr(hgdj.hongguo_engine, "stop",
                        lambda: stopped.append(True))
    hgdj.kick_refresh()
    hgdj.kick_refresh(force=True)
    assert stopped == [True, True]
    assert hgdj._refresh_task is None
    hgdj._ensure_engine.assert_not_called()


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
    assert on is False  # 红果已移除：存量 hgdj_enabled=true 也不启用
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
    assert st["disabled"] is True and st["enabled"] is False
    assert st["node_install"]["state"] == "disabled"


def test_engine_ensure_and_install_never_start(monkeypatch):
    """ensure/install 不启动：不探活、不 spawn、不下载 Node。"""
    async def boom(*a, **k):
        raise AssertionError("disabled engine must not be touched")
    monkeypatch.setattr(hongguo_engine, "_health_ok", boom)
    monkeypatch.setattr(hongguo_engine, "_spawn",
                        lambda: (_ for _ in ()).throw(AssertionError))
    assert asyncio.run(hongguo_engine.ensure_running()) is False
    out = asyncio.run(hongguo_engine.install_node())
    assert out["state"] == "disabled"
    assert asyncio.run(hongguo_engine.api_key()) == ""
    checks = asyncio.run(hongguo_engine.diagnose())
    assert checks[0]["detail"].startswith("已移除")
