"""修 bug「红果模块很卡」：红果模块整体移除的全表面回归。

入口全关：features.HONGGUO=False、默认源无红果、搜索/探活恒空、
独立库/catalog 作用域与预热过滤存量红果源、引擎不启动、管理端
状态报 disabled 且 diagnose/install/refresh 报已移除、配置白名单
去 hgdj_*（旧键兼容忽略）、admin.html 无红果卡/JS、打包 staging
删 hongguo/hongguo-resolver 资产。idj/guoapp 红果插件不受影响。
"""
from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import patch

import admin_api
import app as appmod
import catalog as catalogmod
import config as config_mod
import features
import hgdj
import hongguo_engine
import providers

ROOT = Path(__file__).resolve().parents[1]

HG_BY_ID = {"id": "hongguo", "name": "红果短剧", "enabled": True,
            "standalone": True,
            "api": "http://127.0.0.1:18821/s/hongguo_web/provide/vod/at/json"}
HG_BY_KIND = {"id": "hg1", "kind": "hongguo", "enabled": True,
              "standalone": True, "api": "https://hg.example"}
HG_BY_API = {"id": "custom1", "enabled": True, "standalone": True,
             "api": "http://127.0.0.1:18821/s/hongguo_web/provide/vod/at/json"}
IDJ_HG = {"id": "idj-hongguo", "name": "红果短剧（连季）", "kind": "idj",
          "enabled": True, "standalone": True, "api": "idj://hongguo"}


def test_feature_flag_off_and_source_predicate():
    assert features.HONGGUO is False
    for src in (HG_BY_ID, HG_BY_KIND, HG_BY_API,
                {"id": "x", "api": "http://h/s/hongguo_web/x"}):
        assert features.hongguo_source_blocked(src), src
    # idj/guoapp 红果插件与普通源不受影响
    assert not features.hongguo_source_blocked(IDJ_HG)
    assert not features.hongguo_source_blocked(
        {"id": "baofeng", "api": "https://bfzyapi.com/api.php/provide/vod/at/json"})


def test_default_sources_have_no_hongguo():
    assert all(not features.hongguo_source_blocked(s)
               for s in providers.DEFAULT_SOURCES)
    assert all(s["id"] != "hongguo" for s in providers.DEFAULT_SOURCES)


def test_search_and_probe_return_empty_for_hongguo():
    for src in (HG_BY_ID, HG_BY_KIND, HG_BY_API):
        assert asyncio.run(
            providers._dispatch_search(None, src, "短剧")) == []
        assert asyncio.run(
            providers.search_source(None, src, "短剧")) == []
        out = asyncio.run(providers.probe_any_source(src))
        assert out["alive"] is False and "已移除" in out["reason"]


def test_hgdj_entry_points_closed(monkeypatch):
    monkeypatch.setattr(hgdj.config, "read",
                        lambda k, d=None: True if k == "hgdj_enabled" else d)
    assert hgdj.enabled() is False
    assert hgdj.total() == 0
    assert hgdj.cached_posters() == []
    assert hgdj.browse_guids(1, 20) == ([], 0, 1)
    assert hgdj.search_items("短剧") == []
    assert asyncio.run(hgdj.series_detail("x")) is None
    status, _h, gen = asyncio.run(hgdj.proxy_media("x", 1, {}))
    assert status == 404 and gen is None
    checks = asyncio.run(hgdj.diagnose())
    assert "已移除" in checks[0]["detail"]


def test_engine_never_starts():
    assert asyncio.run(hongguo_engine.ensure_running()) is False
    assert asyncio.run(hongguo_engine.install_node())["state"] == "disabled"
    st = hongguo_engine.status()
    assert st["disabled"] is True and st["enabled"] is False


def test_app_standalone_filters_hongguo_keeps_idj(monkeypatch):
    normal = {"id": "baofeng", "enabled": True, "standalone": True,
              "api": "https://bfzyapi.com/api.php/provide/vod/at/json"}
    monkeypatch.setattr(
        appmod.config, "enabled_sources",
        lambda: [HG_BY_ID, HG_BY_KIND, HG_BY_API, IDJ_HG, normal])
    ids = [s["id"] for s in appmod.standalone_sources_active()]
    assert ids == ["idj-hongguo", "baofeng"]
    assert appmod.hgdj_enabled() is False
    with patch.object(appmod.hgdjmod, "kick_refresh") as kick:
        assert appmod._hongguo_standalone_count() == 0
    kick.assert_not_called()


def test_catalog_scopes_warm_and_routes_skip_hongguo(monkeypatch):
    monkeypatch.setattr(
        config_mod.config, "all_sources",
        lambda: [HG_BY_ID, HG_BY_API, IDJ_HG])
    cat = catalogmod.Catalog()
    assert cat.standalone_scopes() == ["idj-hongguo"]
    assert catalogmod._is_non_cms_source(HG_BY_ID) is True
    assert asyncio.run(cat.ensure_source_routes(HG_BY_ID)) is False

    async def boom(*a, **k):
        raise AssertionError("warm must skip hongguo")
    cat.get_page = boom
    cat._source_by_id = lambda sid: HG_BY_API
    asyncio.run(cat.warm_standalone("hongguo"))
    asyncio.run(cat.warm_standalone("custom1"))


def test_admin_hgdj_endpoints_report_removed():
    for fn in (admin_api.ext_hgdj_diagnose,
               admin_api.ext_hgdj_install_node,
               admin_api.ext_hgdj_refresh):
        out = asyncio.run(fn(None))
        assert out["code"] == 400 and "已移除" in out["msg"]
        assert out["data"]["disabled"] is True


def test_admin_status_and_checkup_report_disabled():
    st = asyncio.run(admin_api.ext_status(None))
    assert st["hgdj"]["disabled"] is True
    assert st["hgdj"]["enabled"] is False
    assert st["hgdj"]["library_total"] == 0
    assert st["hgdj_refresh"]["stage"] == "disabled"
    assert not any(k.startswith("hgdj_") for k in st["config"])
    assert all(lib["kind"] != "hgdj" and lib["group"] != "hgdj"
               for lib in admin_api._virtual_lib_list())
    out = asyncio.run(admin_api.ext_library_checkup())
    assert out["data"]["hongguo"]["disabled"] is True
    assert out["data"]["hgdj_refresh"]["stage"] == "disabled"


def test_config_hgdj_keys_removed_and_ignored(monkeypatch):
    assert not any(k.startswith("hgdj_") for k in config_mod.DEFAULTS)
    assert {"hgdj_enabled", "hgdj_url", "hgdj_cache_max_mb"} \
        <= config_mod._DEPRECATED

    saved = {}
    monkeypatch.setattr(appmod.config, "save",
                        lambda patch: saved.update(patch) or
                        {"applied": list(patch), "ignored": []})

    class Req:
        async def json(self):
            return {"hgdj_enabled": True, "hgdj_url": "http://x",
                    "hgdj_cache_max_mb": 512, "hot_limit": 10}

    out = asyncio.run(admin_api.ext_set_config(Req()))
    assert out["code"] == 0
    assert not any(k.startswith("hgdj_") for k in saved)
    assert {"hgdj_enabled", "hgdj_url", "hgdj_cache_max_mb"} \
        <= set(out["ignored_keys"])


def test_admin_html_and_packaging_have_no_hongguo_entry():
    html = (ROOT / "proxy/assets/admin.html").read_text(encoding="utf-8")
    for token in ("hgdj", "hongguo", "红果", "Hgdj"):
        assert token not in html, token
    build_sh = (ROOT / "packaging/fpk/build.sh").read_text(encoding="utf-8")
    assert 'proxy/assets/hongguo"' in build_sh
    assert 'proxy/assets/hongguo-resolver"' in build_sh
    stage_win = (ROOT / "tools/build_stage_win.py").read_text(
        encoding="utf-8")
    assert '"proxy/assets/hongguo"' in stage_win
    assert '"proxy/assets/hongguo-resolver"' in stage_win
