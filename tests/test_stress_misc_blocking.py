"""杂项阻塞/热路径改造回归（stress misc blocking）。

覆盖：
- admin_config 订阅代理同步 httpx 探测移出 loop（to_thread）；
- xlib DoH 同步 urlopen 移出 loop（_real_ips_async + 缓存命中直回）；
- providers._source_health_enabled / netutil.source_proxy 热路径
  config.get 整份深拷贝改 config.read 单键；
- skip_marks 解析缓存（stat 校验、外部改文件失效、写穿）+
  play_config_for 单键 read；
- vlibs.ViewerContext 快照 read_many 建一次、viewer_acl 每请求复用
  一份（打桩两参 account_can_see 自动退回）；
- history/marks 落盘移出 loop + 防抖合并，flush 同步屏障不丢数据，
  写失败保留脏标记重试，同步上下文保持立即落盘；
- admin_continue favorite enrich、admin_source idj export_payload
  调用方移 to_thread。
"""
from __future__ import annotations

import asyncio
import inspect
import io
import json
import os
import sys
import threading
import time
import types
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import admin_config
import admin_continue
import admin_source
import config as configmod
import history as histmod
import marks as marksmod
import netutil
import providers
import skip_marks
import vlibs
import xlib


def _fake_app_module(monkeypatch, **attrs):
    fake = types.ModuleType("app")
    for k, v in attrs.items():
        setattr(fake, k, v)
    monkeypatch.setitem(sys.modules, "app", fake)
    return fake


async def _assert_loop_free(coro, slow=0.3):
    """coro 内含 slow 秒同步阻塞时，loop 仍能及时跑 sleep(0.05)。"""
    task = asyncio.ensure_future(coro)
    t0 = time.monotonic()
    await asyncio.sleep(0.05)
    elapsed = time.monotonic() - t0
    assert elapsed < slow / 2, f"事件循环被阻塞 {elapsed:.2f}s"
    return await task


# ---------- admin_config：订阅代理探测移线程 ----------

def test_subscription_proxy_probe_off_loop(monkeypatch):
    seen = {}

    class FakeClient:
        def __init__(self, **kw):
            seen["kw"] = kw

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def get(self, url):
            seen["thread"] = threading.get_ident()
            time.sleep(0.3)
            return SimpleNamespace(status_code=204)

    monkeypatch.setattr(admin_config.httpx, "Client", FakeClient)
    cfg = SimpleNamespace(
        set_subscription_proxy=lambda px: (True, ""))
    _fake_app_module(monkeypatch, app=None, config=cfg)
    subfetch = types.ModuleType("subfetch")
    subfetch.subscription_proxy = lambda: "http://127.0.0.1:7890"
    monkeypatch.setitem(sys.modules, "subfetch", subfetch)

    async def fake_json():
        return {"proxy": "http://127.0.0.1:7890"}

    req = SimpleNamespace(json=fake_json)
    main_thread = threading.get_ident()
    out = asyncio.run(_assert_loop_free(
        admin_config.ext_set_subscription_proxy(req)))
    assert out["data"]["test_ok"] is True
    assert out["data"]["test_msg"] == "HTTP 204"
    assert seen["thread"] != main_thread
    assert seen["kw"]["verify"] is True  # TLS 严格校验不放松


# ---------- xlib：DoH urlopen 移线程 ----------

def test_xlib_real_ips_async_off_loop_and_cached(monkeypatch):
    host = "cdn-test.115cdn.net"
    xlib._doh_cache.pop(host, None)
    calls = {"n": 0, "thread": None}

    def fake_urlopen(req, timeout=0):
        calls["n"] += 1
        calls["thread"] = threading.get_ident()
        time.sleep(0.3)
        return io.BytesIO(json.dumps(
            {"Answer": [{"type": 1, "data": "1.2.3.4"},
                        {"type": 5, "data": "ignore"}]}).encode())

    monkeypatch.setattr(xlib.urllib.request, "urlopen", fake_urlopen)
    main_thread = threading.get_ident()
    ips = asyncio.run(_assert_loop_free(xlib._real_ips_async(host)))
    assert ips == ["1.2.3.4"]
    assert calls["thread"] != main_thread
    # 缓存命中直回，不再 urlopen、不起线程活。
    assert asyncio.run(xlib._real_ips_async(host)) == ["1.2.3.4"]
    assert calls["n"] == 1
    xlib._doh_cache.pop(host, None)


# ---------- providers / netutil：热路径 config.read ----------

def test_hot_path_config_read_not_get(monkeypatch):
    def boom_get():
        raise AssertionError("热路径不应 config.get() 整份深拷贝")

    values = {"source_health_enabled": False,
              "source_proxy": " http://127.0.0.1:7890 "}
    monkeypatch.setattr(configmod.config, "get", boom_get)
    monkeypatch.setattr(
        configmod.config, "read",
        lambda key, default=None: values.get(key, default))
    assert providers._source_health_enabled() is False
    assert netutil.source_proxy() == "http://127.0.0.1:7890"


# ---------- skip_marks：缓存 + read ----------

def test_skip_marks_cache_stat_validated(tmp_path, monkeypatch):
    state = tmp_path / "skip_marks.json"
    monkeypatch.setattr(skip_marks, "_STATE", state)
    tokens = histmod.set_current_user("user-1")
    try:
        skip_marks.set_mark("season-1", {"skip_opening": 90,
                                         "skip_ending": 120})
        assert skip_marks.get("season-1")["skip_opening"] == 90
        # 缓存命中：不再读盘解析（read_text 打爆也照常返回）。
        with monkeypatch.context() as m:
            m.setattr(Path, "read_text",
                      lambda *a, **kw: (_ for _ in ()).throw(
                          AssertionError("缓存命中不应读盘")))
            assert skip_marks.get("season-1")["skip_ending"] == 120
        # 外部改文件：stat 变化即失效，不吃陈旧缓存。
        data = json.loads(state.read_text(encoding="utf-8"))
        data["users"]["user-1"]["season-1"]["skip_opening"] = 91
        state.write_text(json.dumps(data), encoding="utf-8")
        st = state.stat()
        os.utime(state, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000))
        assert skip_marks.get("season-1")["skip_opening"] == 91
        # 写路径不污染缓存：delete 后立即 get 为默认。
        skip_marks.delete("season-1")
        assert skip_marks.get("season-1")["skip_opening"] == 0
    finally:
        histmod.reset_current_user(tokens)


def test_skip_marks_play_config_for_uses_read(tmp_path, monkeypatch):
    monkeypatch.setattr(skip_marks, "_STATE",
                        tmp_path / "skip_marks.json")
    tokens = histmod.set_current_user("user-1")
    try:
        skip_marks.set_mark("season-1", {"skip_opening": 85,
                                         "skip_ending": 100})
        # 只有 read、没有 get 的配置替身：证明走单键读。
        stub = SimpleNamespace(read=lambda key, default=None: {
            "skip_intro_enabled": True,
            "skip_outro_enabled": False}.get(key, default))
        _fake_app_module(monkeypatch, config=stub)
        out = skip_marks.play_config_for("season-1", is_tv=True)
        assert out == {"guid": "season-1", "skip_opening": 0,
                       "skip_ending": 100}
    finally:
        histmod.reset_current_user(tokens)


# ---------- vlibs / viewer_acl：快照复用 ----------

def test_viewer_context_read_many_once_and_ctx_reuse(monkeypatch):
    orig = vlibs.config.read_many
    calls = {"n": 0}

    def counting(*a, **kw):
        calls["n"] += 1
        return orig(*a, **kw)

    monkeypatch.setattr(vlibs.config, "read_many", counting)
    user = {"known": True, "guid": "u1", "is_admin": True}
    snap = vlibs.ViewerContext.for_user(user)
    for key in ("chart:movie", "chart:tv", "catalog:movie", "t4"):
        snap.can_see(key)
        vlibs.account_can_see(user, key, _ctx=snap)
    vlibs.account_online_allowed(user, _ctx=snap)
    assert calls["n"] == 1  # 建一次，整请求复用零配置读取


def test_viewer_acl_reuses_one_snapshot_per_request(monkeypatch):
    import app as _app  # noqa: F401  viewer_acl 须经 app 先行导入
    import viewer_acl

    admin = {"known": True, "guid": "admin-guid", "name": "admin",
             "is_admin": True, "token": "tok"}
    monkeypatch.setattr(viewer_acl, "fnusersmod",
                        SimpleNamespace(resolve=lambda req: admin))
    monkeypatch.setattr(viewer_acl, "vlibsmod", vlibs)
    orig = vlibs.ViewerContext.for_user
    calls = {"n": 0}

    def counting(cls, user):
        calls["n"] += 1
        return orig(user)

    monkeypatch.setattr(vlibs.ViewerContext, "for_user",
                        classmethod(counting))
    ctx = viewer_acl._ViewerCtx(SimpleNamespace(state=SimpleNamespace()))
    for key in ("chart:movie", "chart:tv", "catalog:movie",
                "catalog:tv"):
        assert ctx.can_open_key(key) is True
    assert calls["n"] == 1  # 多个库键只建一份快照

    # 打桩两参 account_can_see：自动退回两参、不白建快照。
    monkeypatch.setattr(vlibs, "account_can_see",
                        lambda user, key: key == "chart:movie")
    ctx2 = viewer_acl._ViewerCtx(SimpleNamespace(state=SimpleNamespace()))
    assert ctx2.can_open_key("chart:movie") is True
    assert ctx2.can_open_key("chart:tv") is False
    assert calls["n"] == 1


# ---------- history：落盘移 loop + 防抖 + 不丢 ----------

def test_history_async_flush_off_loop_and_barrier(tmp_path, monkeypatch):
    state = tmp_path / "history.json"
    monkeypatch.setattr(histmod, "_STATE", state)
    h = histmod.History()
    real_write = netutil.write_state_json
    writes = {"n": 0, "thread": None}

    def slow_write(path, blob):
        writes["n"] += 1
        writes["thread"] = threading.get_ident()
        time.sleep(0.3)
        return real_write(path, blob)

    monkeypatch.setattr(netutil, "write_state_json", slow_write)
    main_thread = threading.get_ident()

    async def run():
        h.record({"item_guid": "ep1", "ts": 100, "duration": 3600})
        h.record({"item_guid": "ep2", "ts": 200, "duration": 3600})
        t0 = time.monotonic()
        await asyncio.sleep(0.05)  # 写盘在后台，loop 不被 fsync 卡住
        assert time.monotonic() - t0 < 0.15
        await asyncio.to_thread(h.flush)  # 同步屏障：返回即已落盘

    asyncio.run(run())
    assert writes["thread"] != main_thread
    assert writes["n"] <= 2  # 连报合并，不是一报一写
    h2 = histmod.History()
    assert h2.get("ep1")["ts"] == 100
    assert h2.get("ep2")["ts"] == 200


def test_history_sync_context_immediate_and_retry(tmp_path, monkeypatch):
    state = tmp_path / "history.json"
    monkeypatch.setattr(histmod, "_STATE", state)
    h = histmod.History()
    h.set_position("ep1", ts=600, duration=3600)  # 同步上下文立即落盘
    assert json.loads(state.read_text(encoding="utf-8"))["users"]

    # 写失败保留脏标记并重试，最终落盘不丢。
    real_write = netutil.write_state_json
    attempts = {"n": 0}

    def flaky_write(path, blob):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise OSError("disk busy")
        return real_write(path, blob)

    monkeypatch.setattr(netutil, "write_state_json", flaky_write)
    monkeypatch.setattr(histmod, "_FLUSH_INTERVAL", 0.05)
    h2 = histmod.History()

    async def run():
        h2.record({"item_guid": "ep9", "ts": 42, "duration": 3600})
        for _ in range(100):
            if attempts["n"] >= 2:
                break
            await asyncio.sleep(0.05)
        await asyncio.to_thread(h2.flush)

    asyncio.run(run())
    assert attempts["n"] >= 2
    assert histmod.History().get("ep9")["ts"] == 42


# ---------- marks：防抖合并 + 屏障 + 同步立即 ----------

def test_marks_async_debounce_coalesce_and_barrier(tmp_path, monkeypatch):
    state = tmp_path / "marks.json"
    monkeypatch.setattr(marksmod, "_STATE", state)
    m = marksmod.Marks()
    real_write = netutil.write_state_json
    writes = {"n": 0}

    def counting_write(path, blob):
        writes["n"] += 1
        return real_write(path, blob)

    monkeypatch.setattr(netutil, "write_state_json", counting_write)

    async def run():
        m.add_favorite("g1", {"title": "片1"}, user="u1")
        m.add_favorite("g2", {"title": "片2"}, user="u1")
        m.set_watched("g1", user="u1")
        # 防抖窗口内尚未落盘（loop 上不做同步 fsync）。
        assert not state.exists()
        await asyncio.to_thread(m.flush)

    asyncio.run(run())
    assert writes["n"] == 1  # 三连变更合并一次写
    m2 = marksmod.Marks()
    assert m2.favorite_guids(user="u1") == {"g1", "g2"}
    assert m2.is_watched("g1", user="u1") is True


def test_marks_sync_context_immediate_roundtrip(tmp_path, monkeypatch):
    monkeypatch.setattr(marksmod, "_STATE", tmp_path / "marks.json")
    m = marksmod.Marks()
    m.add_favorite("g1", {"title": "片1"}, user="u1")
    # 同步上下文保持旧语义：返回时已落盘，重载可见。
    assert marksmod.Marks().favorite_guids(user="u1") == {"g1"}


# ---------- admin_continue / admin_source：to_thread ----------

def test_favorite_enrich_off_loop(monkeypatch):
    seen = {}

    def slow_enrich(brief, cands):
        seen["thread"] = threading.get_ident()
        time.sleep(0.3)
        return {**brief, "overview": "简介", "score": "8.0"}

    monkeypatch.setattr(admin_continue.metadata_mod,
                        "enrich_brief", slow_enrich)
    # 路由确实经 to_thread 调 helper（防回归成 loop 内直跑）。
    src = inspect.getsource(admin_continue.ext_favorite_enrich)
    assert "to_thread(_enrich_favorites" in src
    main_thread = threading.get_ident()
    out = asyncio.run(_assert_loop_free(asyncio.to_thread(
        admin_continue._enrich_favorites,
        [{"guid": "g1", "title": "片1"}], [{"title": "片1"}])))
    assert out[0]["overview"] == "简介"
    assert seen["thread"] != main_thread


def test_idj_export_payload_off_loop(monkeypatch):
    seen = {}
    fake_idj = types.ModuleType("idj")

    def slow_export(rows):
        seen["thread"] = threading.get_ident()
        time.sleep(0.3)
        return rows, {"k1": "aGVsbG8="}

    fake_idj.export_payload = slow_export
    monkeypatch.setitem(sys.modules, "idj", fake_idj)
    cfg = SimpleNamespace(
        all_sources=lambda: [
            {"id": "idj-k1", "name": "插件", "api": "idj://k1",
             "kind": "idj", "enabled": True, "_script_key": "k1"},
            {"id": "cms1", "name": "CMS", "api": "https://x.example/api",
             "enabled": True}],
        read=lambda key, default=None: default)
    _fake_app_module(monkeypatch, app=None, config=cfg)
    main_thread = threading.get_ident()
    out = asyncio.run(_assert_loop_free(
        admin_source.ext_source_export()))
    assert out["data"]["idj_scripts"] == {"k1": "aGVsbG8="}
    assert len(out["data"]["sources"]) == 1
    assert seen["thread"] != main_thread
