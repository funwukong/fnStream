"""P1 回归：config.save 移出事件循环 + 竞速排队候选轮转。

1. save_async 与 save 语义一致（applied/ignored、落盘、异常传播），
   且等待期间不堵事件循环；
2. 鉴权路径（verify_admin_token / admin_token_info）不再全量深拷贝；
3. 竞速候选（6）多于并发（4）时第 5/6 个必被探，总预算不放大；
4. prefer 折扣真实生效：默认线在宽限内完成可凭折扣胜出，
   默认线已失败时不白等宽限。
"""
from __future__ import annotations

import asyncio
import json
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as appmod  # noqa: E402
import config as config_mod  # noqa: E402
import line_state  # noqa: E402


@pytest.fixture(autouse=True)
def _clean_line_state():
    line_state._LINE_BAD.clear()
    line_state._LINE_FAST.clear()
    line_state._LINE_SPEED.clear()
    yield
    line_state._LINE_BAD.clear()
    line_state._LINE_FAST.clear()
    line_state._LINE_SPEED.clear()


def _tmp_config(monkeypatch, tmp_path):
    state = tmp_path / "state" / "config.json"
    monkeypatch.setattr(config_mod, "_STATE", state)
    return config_mod.Config(), state


# ---------------- save_async ----------------

def test_save_async_applies_and_persists(monkeypatch, tmp_path):
    c, state = _tmp_config(monkeypatch, tmp_path)
    result = asyncio.run(c.save_async(
        {"hot_limit": 321, "no_such_key_xyz": 1}))
    assert result == {"applied": ["hot_limit"],
                      "ignored": ["no_such_key_xyz"]}
    assert c.read("hot_limit") == 321
    on_disk = json.loads(state.read_text(encoding="utf-8"))
    assert on_disk["hot_limit"] == 321
    assert "no_such_key_xyz" not in on_disk


def test_save_async_does_not_block_event_loop(monkeypatch, tmp_path):
    c, _state = _tmp_config(monkeypatch, tmp_path)
    main_thread = threading.get_ident()
    seen = {}

    def slow_save(patch):
        seen["thread"] = threading.get_ident()
        time.sleep(0.3)  # 模拟文件锁 + fsync 的同步等待
        return {"applied": list(patch), "ignored": []}

    monkeypatch.setattr(c, "save", slow_save)

    async def run():
        ticks = 0

        async def ticker():
            nonlocal ticks
            while True:
                ticks += 1
                await asyncio.sleep(0.02)

        task = asyncio.create_task(ticker())
        try:
            result = await c.save_async({"hot_limit": 1})
        finally:
            task.cancel()
        return result, ticks

    result, ticks = asyncio.run(run())
    assert result["applied"] == ["hot_limit"]
    assert seen["thread"] != main_thread  # 在工作线程里落盘
    assert ticks >= 5  # 等待期间事件循环一直在跑


def test_save_async_propagates_persist_error(monkeypatch, tmp_path):
    c, _state = _tmp_config(monkeypatch, tmp_path)
    before = c.read("hot_limit")

    def boom(cfg, backup=True):
        raise OSError("disk full")

    monkeypatch.setattr(c, "_persist", boom)
    with pytest.raises(OSError, match="disk full"):
        asyncio.run(c.save_async({"hot_limit": 999}))
    assert c.read("hot_limit") == before  # 失败不改内存配置


def test_save_async_sequential_order_preserved(monkeypatch, tmp_path):
    c, state = _tmp_config(monkeypatch, tmp_path)

    async def run():
        await c.save_async({"hot_limit": 111})
        await c.save_async({"hot_limit": 222})

    asyncio.run(run())
    assert c.read("hot_limit") == 222
    assert json.loads(state.read_text(encoding="utf-8"))["hot_limit"] == 222


def test_auth_path_no_full_deepcopy(monkeypatch, tmp_path):
    c, _state = _tmp_config(monkeypatch, tmp_path)
    c._cfg["admin_token"] = "tok-abc"
    c._cfg["admin_setup_done"] = True
    calls = []
    real = config_mod.fastjson.deepcopy

    def counting(obj):
        calls.append(1)
        return real(obj)

    monkeypatch.setattr(config_mod.fastjson, "deepcopy", counting)
    ok, reason = c.verify_admin_token("tok-abc")
    assert (ok, reason) == (True, "ok")
    info = c.admin_token_info()
    assert info["length"] == len("tok-abc")
    assert calls == []  # 只读校验/状态不再整份深拷贝


def test_async_handlers_no_direct_config_save():
    """async 处理器文件不得再在事件循环里直调 config.save。"""
    proxy = Path(__file__).resolve().parents[1] / "proxy"
    for name in ("admin_api.py", "admin_config.py", "admin_import.py",
                 "admin_libs.py", "admin_misc.py"):
        for line in (proxy / name).read_text(
                encoding="utf-8").splitlines():
            code = line.split("#", 1)[0]
            assert ".save(" not in code or "save_async" in code, (
                f"{name}: {line.strip()}")


# ---------------- 竞速排队轮转 ----------------

def _cand(line):
    return {"line": line, "online_guid": "og1", "index": 0,
            "title": "片", "url": "https://x.test/v.mp4"}


def _race_env(monkeypatch, cands, behaviors, default="", timeout=0.4,
              prefer=0.25):
    """behaviors: line -> (delay, lat)；记录每条线探活的启动顺序。"""
    started = []
    monkeypatch.setattr(appmod, "_race_candidates",
                        lambda picked, seed="": list(cands))
    monkeypatch.setattr(appmod.store, "best_line", lambda og: default)
    monkeypatch.setattr(appmod, "_line_speed", lambda c: 0.0)
    monkeypatch.setattr(appmod, "_remember_fast",
                        lambda picked, line, lat=None: None)
    cfg = {"line_fastest_timeout": timeout,
           "line_fastest_prefer": prefer}
    monkeypatch.setattr(appmod.config, "read",
                        lambda k, d=None: cfg.get(k, d))

    async def fake_probe(cand, request, build_hls=False):
        started.append(cand["line"])
        delay, lat = behaviors[cand["line"]]
        cand["_probe_outcome"] = "ok" if lat is not None else "transient"
        await asyncio.sleep(delay)
        return lat

    monkeypatch.setattr(appmod, "_probe_latency", fake_probe)
    req = SimpleNamespace(query_params={},
                          state=SimpleNamespace(_play_mg=""))
    picked = {"line": cands[0]["line"], "online_guid": "og1",
              "index": 0, "title": "片"}
    return picked, req, started


def test_race_queued_candidates_get_probed(monkeypatch):
    """第一波 4 条全挂时，第 5 条（好线）必须轮到并胜出。"""
    cands = [_cand(f"s{i}::A") for i in range(6)]
    behaviors = {f"s{i}::A": (5.0, 0.01) for i in range(4)}
    behaviors["s4::A"] = (0.02, 0.05)   # 排队的好线
    behaviors["s5::A"] = (5.0, 0.01)
    picked, req, started = _race_env(monkeypatch, cands, behaviors,
                                     timeout=0.4)
    t0 = time.monotonic()
    winner = asyncio.run(appmod._race_fastest(picked, req))
    elapsed = time.monotonic() - t0
    assert winner is not None and winner["line"] == "s4::A"
    assert "s4::A" in started and "s5::A" in started
    assert elapsed < 0.4  # 切片 0.2s 让槽 + 好线 0.02s，不等满预算


def test_race_all_hang_total_budget_unchanged(monkeypatch):
    """6 条全挂：全部被探过，总等待仍是 timeout（不翻倍到两波）。"""
    cands = [_cand(f"s{i}::A") for i in range(6)]
    behaviors = {f"s{i}::A": (5.0, 0.01) for i in range(6)}
    picked, req, started = _race_env(monkeypatch, cands, behaviors,
                                     timeout=0.4)
    t0 = time.monotonic()
    assert asyncio.run(appmod._race_fastest(picked, req)) is None
    elapsed = time.monotonic() - t0
    assert sorted(started) == sorted(behaviors)  # 6 条全探过
    assert 0.35 <= elapsed < 0.65


def test_race_prefer_grace_lets_default_win(monkeypatch):
    """默认线慢 0.1s 完成，prefer=0.25 折扣后应胜出（旧语义首胜即退）。"""
    cands = [_cand("fast::A"), _cand("default::A")]
    behaviors = {"fast::A": (0.05, 0.05), "default::A": (0.15, 0.15)}
    picked, req, _started = _race_env(
        monkeypatch, cands, behaviors, default="default::A", timeout=1.0)
    winner = asyncio.run(appmod._race_fastest(picked, req))
    assert winner["line"] == "default::A"


def test_race_prefer_no_wait_when_default_failed(monkeypatch):
    """默认线已失败时首胜即退，不白等 prefer 宽限。"""
    cands = [_cand("default::A"), _cand("fast::A"), _cand("hang::A")]
    behaviors = {"default::A": (0.01, None), "fast::A": (0.05, 0.05),
                 "hang::A": (5.0, 0.01)}
    picked, req, _started = _race_env(
        monkeypatch, cands, behaviors, default="default::A", timeout=1.0)
    t0 = time.monotonic()
    winner = asyncio.run(appmod._race_fastest(picked, req))
    assert winner["line"] == "fast::A"
    assert time.monotonic() - t0 < 0.2


# ---------------- admin_source / admin_idj / admin_token 残留 ----------------

_PERSIST_METHODS = {
    "add_source", "set_standalone", "remove_source", "restore_builtin",
    "set_source_enabled", "set_loose_filter", "set_adult", "load",
    "import_idj_sources", "verify_admin_token", "rotate_admin_token",
    "set_admin_token",
}


def test_admin_handlers_no_direct_config_persist():
    """三域 async 处理器不得在事件循环里直调 config 落盘方法。

    落盘方法只能以引用形式传给 asyncio.to_thread（AST 里不是 Call
    的 func）；唯一例外是探活 _disable 回调无事件循环时的同步兜底。
    """
    import ast

    proxy = Path(__file__).resolve().parents[1] / "proxy"
    for name in ("admin_source.py", "admin_idj.py", "admin_token.py"):
        tree = ast.parse((proxy / name).read_text(encoding="utf-8"))
        parents = {}
        for node in ast.walk(tree):
            for child in ast.iter_child_nodes(node):
                parents[child] = node

        def enclosing_func(node):
            while node in parents:
                node = parents[node]
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    return node.name
            return ""

        direct = []
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            if not isinstance(func, ast.Attribute) \
                    or func.attr not in _PERSIST_METHODS:
                continue
            base = func.value
            is_config = (isinstance(base, ast.Name) and base.id == "config") \
                or (isinstance(base, ast.Attribute) and base.attr == "config"
                    and isinstance(base.value, ast.Name)
                    and base.value.id == "cfgmod")
            if is_config:
                direct.append((func.attr, enclosing_func(node), node.lineno))
        if name == "admin_source.py":
            # _disable 无运行中事件循环时的同步兜底，仅此一处。
            assert direct == [("remove_source", "_disable",
                               direct[0][2])] if direct else False, direct
        else:
            assert direct == [], (name, direct)


class _FakeRequest:
    def __init__(self, body):
        self._body = body
        self.headers = {}
        self.cookies = {}

    async def json(self):
        return self._body


def _thread_recorder(seen, key, result):
    def fake(*args, **kwargs):
        seen[key] = threading.get_ident()
        return result
    return fake


def test_source_handlers_persist_off_event_loop(monkeypatch):
    import admin_source

    seen = {}
    cfg = appmod.config
    monkeypatch.setattr(cfg, "add_source",
                        _thread_recorder(seen, "add", (True, "sid1")))
    monkeypatch.setattr(cfg, "set_standalone",
                        _thread_recorder(seen, "standalone", (True, "ok")))
    monkeypatch.setattr(cfg, "set_source_enabled",
                        _thread_recorder(seen, "enabled", True))
    monkeypatch.setattr(cfg, "remove_source",
                        _thread_recorder(seen, "remove", (True, "ok")))
    monkeypatch.setattr(cfg, "restore_builtin",
                        _thread_recorder(seen, "restore", (True, "ok")))
    monkeypatch.setattr(appmod, "_schedule_routes_refresh", lambda: None)
    monkeypatch.setattr(appmod, "_agg_cache_clear", lambda: None)

    async def run():
        r = await admin_source.ext_source_add(_FakeRequest(
            {"name": "x", "api": "https://x.test/api"}))
        assert r["data"]["id"] == "sid1"
        r = await admin_source.ext_source_standalone(_FakeRequest(
            {"id": "sid1", "standalone": True}))
        assert r["code"] == 0
        r = await admin_source.ext_source_delete(
            _FakeRequest({"id": "sid1"}))
        assert r["code"] == 0
        r = await admin_source.ext_source_restore(_FakeRequest({}))
        assert r["code"] == 0

    asyncio.run(run())
    main_thread = threading.get_ident()
    assert set(seen) == {"add", "standalone", "enabled", "remove",
                         "restore"}
    assert all(t != main_thread for t in seen.values()), seen


def test_probe_disable_callback_removes_off_event_loop(monkeypatch):
    import admin_source
    import source_probe

    seen = {}
    done = threading.Event()

    def fake_remove(sid):
        seen["thread"] = threading.get_ident()
        seen["sid"] = sid
        done.set()
        return True, "ok"

    monkeypatch.setattr(appmod.config, "remove_source", fake_remove)
    captured = {}

    async def fake_start(targets, concurrency=4, limit=0,
                         disable_sink=None):
        captured["sink"] = disable_sink
        return {"running": True}

    monkeypatch.setattr(source_probe, "start", fake_start)

    async def run():
        r = await admin_source.ext_source_probe_start(_FakeRequest({}))
        assert r["code"] == 0
        captured["sink"]("dead-sid")
        for _ in range(100):
            if done.is_set():
                break
            await asyncio.sleep(0.01)

    asyncio.run(run())
    assert done.is_set()
    assert seen["sid"] == "dead-sid"
    assert seen["thread"] != threading.get_ident()


def test_idj_handlers_persist_off_event_loop(monkeypatch):
    import admin_idj
    import idj as idjmod

    seen = {}
    monkeypatch.setattr(idjmod, "import_subscription",
                        lambda url: {"added": 1})
    monkeypatch.setattr(idjmod, "remote_sources", lambda: [])
    monkeypatch.setattr(appmod.config, "import_idj_sources",
                        _thread_recorder(seen, "import", {"added": 1}))
    monkeypatch.setattr(appmod.config, "set_standalone",
                        _thread_recorder(seen, "standalone", (True, "ok")))
    monkeypatch.setattr(idjmod, "set_remote_enabled", lambda k, on: True)
    monkeypatch.setattr(admin_idj, "_sync_guoapp_live_source",
                        lambda: None)
    monkeypatch.setattr(appmod, "_schedule_routes_refresh", lambda: None)
    monkeypatch.setattr(appmod, "_agg_cache_clear", lambda: None)

    async def run():
        r = await admin_idj.ext_import_idj(_FakeRequest(
            {"url": "https://example.invalid/sub.json",
             "ack_plugin_risk": True}))
        assert r["code"] == 0 and r["data"]["sources"] == {"added": 1}
        r = await admin_idj.ext_idj_subscription_update(
            _FakeRequest({"url": "https://example.invalid/sub.json"}))
        assert r["code"] == 0
        r = await admin_idj.ext_sub_bulk(_FakeRequest(
            {"action": "standalone",
             "items": [{"kind": "idj", "key": "k1"}]}))
        assert r["data"]["done"] == 1

    asyncio.run(run())
    main_thread = threading.get_ident()
    assert set(seen) == {"import", "standalone"}
    assert all(t != main_thread for t in seen.values()), seen


def test_token_handlers_persist_off_event_loop(monkeypatch):
    import admin_token

    seen = {}
    cfg = appmod.config
    monkeypatch.setattr(cfg, "verify_admin_token",
                        _thread_recorder(seen, "verify", (True, "ok")))
    monkeypatch.setattr(cfg, "rotate_admin_token",
                        _thread_recorder(seen, "rotate",
                                         ("new-tok", {"length": 7})))
    monkeypatch.setattr(cfg, "set_admin_token",
                        _thread_recorder(seen, "set", {"length": 9}))
    monkeypatch.setattr(cfg, "admin_token_info", lambda: {"length": 7})
    limiter = SimpleNamespace(
        is_locked=lambda ip, cand: (False, 0),
        record_success=lambda ip, cand: None,
        record_failure=lambda ip, cand: None)
    monkeypatch.setattr(admin_token, "_admin_limiter_from_config",
                        lambda: limiter)
    monkeypatch.setattr(admin_token, "_admin_client_key",
                        lambda request: "127.0.0.1")
    response = SimpleNamespace(headers={},
                               delete_cookie=lambda *a, **k: None)

    async def run():
        r = await admin_token.ext_admin_login(
            _FakeRequest({"token": "cur"}), response)
        assert r["data"]["ok"] is True
        r = await admin_token.ext_admin_token_rotate(
            _FakeRequest({"token": "cur", "confirm": True}), response)
        assert r["data"]["new_token"] == "new-tok"
        r = await admin_token.ext_admin_token_custom(
            _FakeRequest({"new_token": "custom-123"}), response)
        assert r["code"] == 0

    asyncio.run(run())
    main_thread = threading.get_ident()
    assert set(seen) == {"verify", "rotate", "set"}
    assert all(t != main_thread for t in seen.values()), seen
