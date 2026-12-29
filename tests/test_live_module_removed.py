"""电视直播模块切除回归：全表面无入口、存量行只忽略不可播。"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "proxy"))

import catalog
import config as cfgmod
import features
import idj as idjmod
import libfilter
import playback_target
import providers
import store as storemod


def test_module_and_assets_gone():
    assert not (ROOT / "proxy" / "zhibo.py").exists()
    assert not (ROOT / "proxy" / "assets" / "drpy" / "huya.js").exists()
    assert not (ROOT / "proxy" / "assets" / "drpy" / "douyu.js").exists()
    assert not (ROOT / "proxy" / "assets" / "drpy" / "._huya_remote.js").exists()


def test_default_sources_have_no_live():
    ids = {s["id"] for s in providers.DEFAULT_SOURCES}
    assert not ids & {"zhibo", "drpy-huya", "drpy-douyu"}
    names = {s.get("name") for s in providers.DEFAULT_SOURCES}
    assert not names & {"直播频道", "虎牙直播", "斗鱼直播"}


def test_live_source_blocked_matrix():
    blocked = [
        {"id": "zhibo", "kind": "zhibo"},
        {"id": "x", "kind": "zhibo"},
        {"id": "drpy-huya", "kind": "drpy", "api": "drpy://huya.js"},
        {"id": "drpy-douyu", "kind": "drpy", "api": "drpy://douyu.js"},
        {"id": "idj-k", "kind": "idj", "type": "live"},
        {"id": "idj-k", "kind": "idj", "type": "iptv"},
        {"id": "idj-k", "kind": "idj", "engine": "guoapp",
         "name": "直播频道"},
        {"id": "idj-k", "kind": "idj", "guoapp_module_id": "zhibo"},
    ]
    for src in blocked:
        assert features.live_source_blocked(src), src
    # 普通 CMS 影视源名字含直播不误杀；普通 idj 影视插件不误杀。
    assert not features.live_source_blocked(
        {"id": "cms1", "kind": "", "name": "直播回放影视"})
    assert not features.live_source_blocked(
        {"id": "idj-k", "kind": "idj", "type": "video", "name": "影视"})


def test_config_defaults_and_deprecated_keys():
    assert not [k for k in cfgmod.DEFAULTS if k.startswith("zhibo_")]
    for key in ("zhibo_enabled", "zhibo_subscriptions", "zhibo_categories",
                "zhibo_ua", "zhibo_direct", "zhibo_hide_dead",
                "zhibo_auto_refresh", "zhibo_categories_v2"):
        assert key in cfgmod._DEPRECATED, key


def test_catalog_live_removed():
    assert "live" not in catalog.CATALOG_GUIDS
    assert "live" not in catalog.CATALOG_DEFS
    assert catalog.classify("电视直播") is None
    assert catalog.classify_source_class("电视直播",
                                         adult_allowed=False) is None
    brief = {"guid": "g", "title": "频道", "type_name": "电视直播",
             "lines": {"s::线": []}}
    assert libfilter.brief_lib_keys(brief) == set()
    brief2 = dict(brief, type_name="动作片",
                  catalog_route={"source": "s", "cat": "live"})
    assert libfilter.brief_lib_keys(brief2) == set()
    brief3 = dict(brief, type_name="动作片",
                  locator={"kind": "zhibo"})
    assert libfilter.brief_lib_keys(brief3) == set()


def test_legacy_live_episode_not_playable():
    ep = {"title": "直播", "url": "https://x.test/a.m3u8",
          "direct": True, "zhibo": True}
    assert providers.ep_is_playable(ep) is False
    assert storemod.Store._playable_eps([ep]) == []
    assert playback_target.mode(
        {"url": ep["url"], "zhibo": True, "m3u8": True}) == "none"
    # 普通点播集不受影响。
    ok = {"title": "正片", "url": "https://x.test/a.m3u8", "direct": True}
    assert providers.ep_is_playable(ok) is True
    assert storemod.Store._playable_eps([ok]) == [ok]


def test_idj_live_plugin_blocked():
    assert idjmod._is_live_plugin({"type": "live"})
    assert idjmod._is_live_plugin({"guoapp_module_id": "zhibo"})
    assert idjmod._is_live_plugin({"id": "zhibo", "entry": "main.js"})
    assert not idjmod._is_live_plugin({"id": "alpha", "type": "video"})


def test_admin_html_has_no_live_surface():
    html = (ROOT / "proxy" / "assets" / "admin.html").read_text(
        encoding="utf-8")
    for token in ("直播频道", "zhibo", "loadZhibo"):
        assert token not in html


def test_admin_api_live_routes_return_removed():
    import admin_api
    assert admin_api._zhibo_removed() == {
        "code": 400, "msg": "电视直播模块已移除",
        "data": {"disabled": True, "enabled": False}}
