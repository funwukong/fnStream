"""第 10/11/12 项回归：seg/poster SSRF 私网拦截+单图上限、
reset 统一清理、冷 miss 反向索引/负缓存。全部 mock，不发真实网络
（DNS 一律注入 resolver 或字面地址）。"""
from __future__ import annotations

import asyncio
import sys
import types
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import netutil
import poster_proxy
import poster_serve
import store as storemod


@pytest.fixture(autouse=True)
def _no_private_whitelist(monkeypatch):
    monkeypatch.delenv("FNM_ALLOW_PRIVATE_SOURCES", raising=False)
    monkeypatch.delenv("FNSTREAM_ALLOW_PRIVATE_SOURCES", raising=False)
    monkeypatch.delenv("FNM_PRIVATE_SOURCE_HOSTS", raising=False)
    monkeypatch.delenv("FNSTREAM_PRIVATE_SOURCE_HOSTS", raising=False)
    netutil.clear_dns_cache()
    yield
    netutil.clear_dns_cache()


# ---------------- 10: SSRF 判定 ----------------

@pytest.mark.parametrize("url", [
    "http://127.0.0.1:5666/admin",
    "http://192.168.1.5/poster.jpg",
    "http://10.0.0.9/seg.ts",
    "http://172.16.0.1/seg.ts",
    "http://169.254.169.254/latest/meta-data/",
    "http://[::1]/x",
    "http://[fe80::1]/x",
    "http://[::ffff:127.0.0.1]/x",
    "http://2130706433/x",          # 整数形态 127.0.0.1
    "http://0x7f000001/x",          # 十六进制形态
    "http://0177.0.0.1/x",          # 八进制形态
    "http://localhost/x",
    "http://nas.lan/x",
    "http://printer.local/x",
    "https://user:pass@8.8.8.8/x",  # 凭证
    "file:///etc/passwd",
    "gopher://8.8.8.8/x",
])
def test_ssrf_literal_blocked(url):
    assert netutil.url_blocked_literal(url) is True
    with pytest.raises(netutil.BlockedUrlError):
        netutil.validate_public_http_url(url, resolve_dns=False)


@pytest.mark.parametrize("url", [
    "https://8.8.8.8/poster.jpg",
    "https://cdn.example.com:8443/seg.ts?token=abc",
])
def test_ssrf_public_literal_allowed(url):
    assert netutil.url_blocked_literal(url) is False


def test_ssrf_dns_private_blocked_fake_ip_allowed():
    with pytest.raises(netutil.BlockedUrlError):
        netutil.validate_public_http_url(
            "https://evil.example.com/a.jpg",
            resolver=lambda h: ["10.0.0.5"])
    with pytest.raises(netutil.BlockedUrlError):
        netutil.validate_public_http_url(
            "https://evil.example.com/a.jpg",
            resolver=lambda h: ["8.8.8.8", "192.168.0.1"])
    # Clash fake-ip 应答段放行（连接进代理隧道，非真内网）
    assert netutil.validate_public_http_url(
        "https://cdn.example.com/a.jpg",
        resolver=lambda h: ["198.18.0.5"])
    assert netutil.validate_public_http_url(
        "https://cdn.example.com/a.jpg",
        resolver=lambda h: ["93.184.216.34"])


def test_ssrf_dns_failure_fail_open():
    # 批D-7 新口径：直连 DNS 失败拒绝本次请求（DnsResolveError，
    # 瞬时失败不记源死）；走用户代理时放行（代理端解析）。
    def boom(host):
        raise OSError("dns down")
    with pytest.raises(netutil.DnsResolveError):
        netutil.validate_public_http_url(
            "https://x.example.com/a.jpg", resolver=boom)
    assert netutil.validate_public_http_url(
        "https://x.example.com/a.jpg", resolver=boom,
        dns_failure="allow")


def test_ssrf_whitelist_hosts_and_switch(monkeypatch):
    monkeypatch.setattr(netutil, "private_source_hosts",
                        lambda: ("nas.lan", "192.168.1.0/24"))
    assert not netutil.url_blocked_literal("http://nas.lan:8096/x.jpg")
    assert not netutil.url_blocked_literal("http://media.nas.lan/x.jpg")
    assert not netutil.url_blocked_literal("http://192.168.1.20/x.ts")
    assert netutil.url_blocked_literal("http://192.168.2.20/x.ts")
    assert netutil.url_blocked_literal("http://other.lan/x.jpg")
    # 解析 IP 命中 CIDR 白名单也放行
    assert netutil.validate_public_http_url(
        "https://home.example.com/x.jpg",
        resolver=lambda h: ["192.168.1.20"])
    monkeypatch.setattr(netutil, "private_sources_allowed", lambda: True)
    assert not netutil.url_blocked_literal("http://127.0.0.1/x")


def test_ssrf_env_switch(monkeypatch):
    monkeypatch.setenv("FNM_ALLOW_PRIVATE_SOURCES", "1")
    assert netutil.private_sources_allowed() is True
    assert not netutil.url_blocked_literal("http://192.168.1.5/x")
    monkeypatch.delenv("FNM_ALLOW_PRIVATE_SOURCES")
    monkeypatch.setenv("FNM_PRIVATE_SOURCE_HOSTS", "nas.lan,10.0.0.0/8")
    assert netutil.private_source_hosts() == ("nas.lan", "10.0.0.0/8")
    assert not netutil.url_blocked_literal("http://10.1.2.3/x.ts")


def test_private_source_config_defaults():
    import config as cfgmod
    assert cfgmod.DEFAULTS["allow_private_sources"] is False
    assert cfgmod.DEFAULTS["private_source_hosts"] == []


# ---------------- 10: poster / seg 接入 ----------------

def test_poster_upstream_private_blocked_no_fetch(monkeypatch):
    monkeypatch.setattr(
        poster_serve, "adfilter_mod",
        types.SimpleNamespace(mirror_poster_url=lambda u: u))
    out = asyncio.run(poster_serve._poster_upstream_get(
        None, "http://192.168.1.5/poster.jpg"))
    assert out is None


def test_poster_load_private_no_disk_no_fetch(monkeypatch, tmp_path):
    monkeypatch.setattr(poster_proxy, "_POSTER_DISK_DIR",
                        tmp_path / "poster_disk")
    hit, reason = asyncio.run(poster_serve._load_poster_image(
        None, "http://127.0.0.1/x.jpg", {}, "http://127.0.0.1/x.jpg"))
    assert hit is None and reason == "fetch_fail"


def test_poster_oversize_rejected_and_not_cached(monkeypatch, tmp_path):
    monkeypatch.setattr(poster_proxy, "_POSTER_DISK_DIR",
                        tmp_path / "poster_disk")
    poster_proxy.reset_ok_cache()
    big = b"\xff\xd8\xff" + b"x" * poster_proxy.POSTER_MAX_BYTES
    resp = types.SimpleNamespace(
        status_code=200, content=big,
        headers={"content-type": "image/jpeg",
                 "content-length": str(len(big))},
        url="https://img.example.com/big.jpg")

    async def fake_upstream(request, url, extra):
        return resp

    monkeypatch.setitem(sys.modules, "app", types.SimpleNamespace(
        _poster_upstream_get=fake_upstream))
    hit, reason = asyncio.run(poster_serve._load_poster_image(
        None, "https://img.example.com/big.jpg", {},
        "https://img.example.com/big.jpg"))
    assert hit is None and reason == "fetch_fail"
    assert poster_proxy._poster_ok_get(
        "https://img.example.com/big.jpg") is None
    # 缓存层本身也封口
    poster_proxy._poster_ok_put("k", big, "image/jpeg")
    assert poster_proxy._poster_ok_get("k") is None
    poster_proxy._poster_disk_write("k", big)
    assert poster_proxy._poster_disk_read("k") is None
    poster_proxy.reset_ok_cache()


def test_poster_redirect_to_private_rejected(monkeypatch, tmp_path):
    monkeypatch.setattr(poster_proxy, "_POSTER_DISK_DIR",
                        tmp_path / "poster_disk")
    resp = types.SimpleNamespace(
        status_code=200, content=b"\xff\xd8\xff" + b"x" * 100,
        headers={"content-type": "image/jpeg"},
        url="http://169.254.169.254/latest/meta-data/")

    async def fake_upstream(request, url, extra):
        return resp

    monkeypatch.setitem(sys.modules, "app", types.SimpleNamespace(
        _poster_upstream_get=fake_upstream))
    hit, reason = asyncio.run(poster_serve._load_poster_image(
        None, "https://img.example.com/a.jpg", {},
        "https://img.example.com/a.jpg"))
    assert hit is None and reason == "fetch_fail"


def test_logo_prewarm_private_skipped():
    calls = []
    stats = poster_proxy.prewarm_posters(
        ["http://127.0.0.1/logo.png"],
        fetcher=lambda url, headers: calls.append(url))
    assert calls == [] and stats["skipped"] == 1


def test_seg_url_private_placeholder(monkeypatch):
    import play_proxy
    out = play_proxy._seg_url("mg1", "http://192.168.1.5/seg0.ts")
    assert out == "/v/media/online/mg1/_placeholder/placeholder.ts"
    out = play_proxy._seg_url("mg1", "file:///etc/passwd")
    assert out.endswith("/_placeholder/placeholder.ts")
    monkeypatch.setitem(sys.modules, "app", types.SimpleNamespace(
        b64e=lambda s: "B64"))
    out = play_proxy._seg_url("mg1", "https://8.8.8.8/seg0.ts", "dec=1")
    assert out == "/v/media/online/mg1/seg?u=B64&dec=1"


def test_direct_upstream_blocked_helper():
    import play_proxy
    assert asyncio.run(
        play_proxy._upstream_url_blocked("http://127.0.0.1/x.mp4"))
    assert not asyncio.run(
        play_proxy._upstream_url_blocked("https://8.8.8.8/x.mp4"))


# ---------------- 11: reset 统一清理 ----------------

def _brief(guid, online_id, lines, locator=None):
    return {"guid": guid, "online_id": online_id, "title": guid,
            "type_name": "国产剧", "year": "2026", "poster": "",
            "lines": lines,
            "locator": locator or {"origins": [
                {"source_id": online_id.split(":")[0],
                 "vod_id": "1"}]}}


def _eps(n=2):
    return [{"title": f"第{i + 1}集",
             "url": f"https://cdn.example.com/{i + 1}.m3u8",
             "direct": True, "resolve": False} for i in range(n)]


def _store(tmp_path):
    st = storemod.Store()
    st._state = tmp_path / "titles.json"
    return st


def test_forget_providers_batch_strips_aggregate(tmp_path):
    st = _store(tmp_path)
    st.remember_merged([
        _brief("g-del", "custom1:1", {"custom1::线1": _eps()}),
        _brief("g-agg", "builtin1:2",
               {"builtin1::线1": _eps(), "custom1::线2": _eps(),
                "idj-k1::线3": _eps()}),
        _brief("g-keep", "builtin1:3", {"builtin1::线1": _eps()}),
        _brief("g-live", "zhibo:ch1", {"zhibo::直播": _eps(1)}),
    ])
    removed = st.forget_providers({"custom1", "idj-k1", "zhibo"})
    assert removed == 2  # g-del + g-live 整条删
    assert st.get_title_by_guid("g-del") is None
    assert st.get_title_by_guid("g-live") is None
    agg = st.get_title_by_guid("g-agg")
    assert agg is not None
    assert list(agg["lines"]) == ["builtin1::线1"]
    assert st.get_title_by_guid("g-keep") is not None
    # 被删源集 guid 不再解析，保留源照常
    assert st.resolve_media_guid(
        storemod.media_guid("g-del")) is None
    assert st.resolve_media_guid(
        storemod.media_guid("g-keep")) is not None


def test_reset_subscriptions_sync_purges_deleted_briefs(monkeypatch):
    import admin_config

    class FakeConfig:
        def __init__(self):
            self.calls = 0

        def all_sources(self):
            self.calls += 1
            if self.calls == 1:
                return [{"id": "builtin1", "kind": ""},
                        {"id": "custom1", "kind": ""},
                        {"id": "idj-k1", "kind": "idj"},
                        {"id": "dblib-abc", "kind": "dblib"}]
            return [{"id": "builtin1", "kind": ""},
                    {"id": "dblib-abc", "kind": "dblib"}]

        def reset_subscriptions(self):
            return True, "ok"

    purged = {}

    class FakeStore:
        def forget_providers(self, ids):
            purged["ids"] = set(ids)
            return 7

    monkeypatch.setitem(sys.modules, "idj", types.SimpleNamespace(
        reset_all_plugins=lambda: {"plugins_cleared": 1}))
    monkeypatch.setitem(sys.modules, "guoapp", types.SimpleNamespace(
        reset_catalog=lambda: {"catalog_cleared": True}))
    monkeypatch.setitem(sys.modules, "zhibo", types.SimpleNamespace(
        reset_subscriptions=lambda: {"files_cleared": 1}))
    monkeypatch.setitem(sys.modules, "subscriptions",
                        types.SimpleNamespace(
                            reset_all=lambda: {"subscriptions_cleared": 1}))
    monkeypatch.setitem(sys.modules, "store",
                        types.SimpleNamespace(store=FakeStore()))
    detail = admin_config._reset_subscriptions_sync(FakeConfig())
    assert detail["sources_removed"] == 2
    assert detail["store_briefs_removed"] == 7
    # 被删源 + 直播频道 brief；保留的内置/.db 不清
    assert purged["ids"] == {"custom1", "idj-k1", "zhibo"}
    assert detail["dblib_kept"] == 1


def test_clear_runtime_caches_covers_agg_catalog_item_mediadb(
        monkeypatch):
    import admin_config
    import item_routes
    import mediadb_list

    calls = []
    monkeypatch.setitem(sys.modules, "app", types.SimpleNamespace(
        _agg_cache_clear=lambda: calls.append("agg")))
    monkeypatch.setattr(admin_config, "catalog", types.SimpleNamespace(
        reset=lambda: calls.append("catalog")))
    item_routes._ITEM_LIST_CACHE["k"] = (0.0, b"x")
    monkeypatch.setattr(mediadb_list, "_invalidate_mediadb_list_cache",
                        lambda: calls.append("mediadb"))
    done = admin_config._clear_runtime_caches()
    assert done == {"agg": True, "catalog": True,
                    "item": True, "mediadb": True}
    assert calls == ["agg", "catalog", "mediadb"]
    assert item_routes._ITEM_LIST_CACHE == {}


def test_config_reset_calls_catalog_reset(monkeypatch):
    import admin_config
    calls = []
    fake_config = types.SimpleNamespace(
        reset_all=lambda: (True, "ok"))
    monkeypatch.setitem(sys.modules, "app", types.SimpleNamespace(
        app=None, config=fake_config,
        _agg_cache_clear=lambda: calls.append("agg"),
        _schedule_routes_refresh=lambda: calls.append("routes")))
    monkeypatch.setattr(admin_config, "catalog", types.SimpleNamespace(
        reset=lambda: calls.append("catalog")))
    resp = asyncio.run(admin_config.ext_reset_config())
    assert resp.status_code == 200
    assert "catalog" in calls and "agg" in calls


# ---------------- 12: 冷 miss 索引/负缓存 ----------------

def _filled_store(tmp_path, n=60):
    st = _store(tmp_path)
    st.remember_merged([
        _brief(f"g{i}", f"cms-a:{i}", {"cms-a::线1": _eps(3)})
        for i in range(n)])
    return st


def test_get_season_index_and_negative_cache(tmp_path, monkeypatch):
    st = _filled_store(tmp_path)
    sg = storemod.season_guid("g59")
    assert st.get_season(sg)["online_guid"] == "g59"

    calls = {"n": 0}
    real = storemod.season_guid

    def counting(g, season=1):
        calls["n"] += 1
        return real(g, season)

    monkeypatch.setattr(storemod, "season_guid", counting)
    # 命中走反向索引：只剩自校验 1 次 md5，不全池扫描
    assert st.get_season(sg)["online_guid"] == "g59"
    assert calls["n"] <= 2
    # 未知季 guid：首扫建索引+负缓存，第二次零扫描
    calls["n"] = 0
    assert st.get_season("f" * 32) is None
    first = calls["n"]
    assert first >= 60
    calls["n"] = 0
    assert st.get_season("f" * 32) is None
    assert calls["n"] == 0
    # 失效正确：新标题入库后其季 guid 可解析（负缓存不误挡）
    monkeypatch.setattr(storemod, "season_guid", real)
    st.remember_merged([
        _brief("g-new", "cms-a:new", {"cms-a::线1": _eps(2)})])
    assert st.get_season(
        real("g-new"))["online_guid"] == "g-new"


def test_resolve_media_negative_cache_and_invalidation(
        tmp_path, monkeypatch):
    st = _filled_store(tmp_path)
    calls = {"n": 0}
    real_media = storemod.ep_media_guid
    real_video = storemod.ep_video_guid

    def counting_media(eg, line=""):
        calls["n"] += 1
        return real_media(eg, line)

    def counting_video(eg, line=""):
        calls["n"] += 1
        return real_video(eg, line)

    monkeypatch.setattr(storemod, "ep_media_guid", counting_media)
    monkeypatch.setattr(storemod, "ep_video_guid", counting_video)
    unknown = "e" * 32
    assert st.resolve_media_guid(unknown) is None
    first = calls["n"]
    assert first >= 60 * 3  # 首扫集索引
    calls["n"] = 0
    assert st.resolve_media_guid(unknown) is None
    assert calls["n"] == 0  # 负缓存命中，零 md5
    # 新标题入库使负缓存失效，其集 media guid 可解析
    monkeypatch.setattr(storemod, "ep_media_guid", real_media)
    monkeypatch.setattr(storemod, "ep_video_guid", real_video)
    st.remember_merged([
        _brief("g-new", "cms-a:new", {"cms-a::线1": _eps(2)})])
    eg = storemod.episode_guid("g-new", "", 0)
    target = st.resolve_media_guid(real_media(eg, "cms-a::线1"))
    assert target is not None and target["online_guid"] == "g-new"


def test_online_guid_by_media_reverse_index(tmp_path, monkeypatch):
    st = _filled_store(tmp_path)
    assert st.online_guid_by_media(
        storemod.media_guid("g42")) == "g42"
    assert st.online_guid_by_media(
        storemod.video_guid("g42")) == "g42"
    eg = storemod.episode_guid("g42", "", 1)
    assert st.online_guid_by_media(
        storemod.ep_media_guid(eg, "cms-a::线1")) == "g42"

    calls = {"n": 0}
    real = storemod.media_guid

    def counting(g):
        calls["n"] += 1
        return real(g)

    monkeypatch.setattr(storemod, "media_guid", counting)
    assert st.online_guid_by_media("d" * 32) is None
    assert calls["n"] >= 60  # 首扫回填
    calls["n"] = 0
    assert st.online_guid_by_media("d" * 32) is None
    assert calls["n"] == 0  # 负缓存零扫描
    monkeypatch.setattr(storemod, "media_guid", real)
    st.remember_merged([
        _brief("g-new", "cms-a:new", {"cms-a::线1": _eps(1)})])
    assert st.online_guid_by_media(real("g-new")) == "g-new"
    # 删除后反向索引不回幽灵
    st.forget_providers({"cms-a"})
    assert st.online_guid_by_media(real("g42")) is None
    assert st.get_season(storemod.season_guid("g42")) is None
