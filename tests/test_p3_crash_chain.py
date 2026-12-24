"""P3 崩溃/重启链修复回归（2026-12-18 日志 13 复盘）。

1. 看门狗独立线程探活：候选路径必须包含 STATE/health.sock（旧实现按 staged 父目录算，
   与子进程实际绑定路径不一致，永远落空回落 in-loop 探活）。
2. hot-worker 整轮后台刷新（榜单/路由/预热）统一走 _PREWARM_ACTIVE 门，不叠加。
3. resolve_error 定论：_build_playlist_body 不再拿原始剧集标识抓清单；失败即标坏线。
4. _compact_brief 不再逐集 json.dumps 比较 headers（4000 条快照 1.8s -> 0.6s）。
"""
from __future__ import annotations

import asyncio
import sys
import time
from pathlib import Path
from unittest.mock import patch

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as appmod
import hls_race
import store as storemod
import supervise


# ---------------- 1. 看门狗健康 socket 候选路径 ----------------

def test_health_sock_candidates_include_state_health_sock(tmp_path):
    staged = tmp_path / "listen.sock"
    cands = supervise._health_sock_candidates(staged)
    assert (supervise.STATE / "health.sock") in cands, (
        "看门狗候选路径必须包含子进程实际绑定的 STATE/health.sock，"
        f"实际={cands}")
    # 去重
    assert len(cands) == len(set(cands))


@pytest.mark.skipif(not hasattr(__import__("socket"), "AF_UNIX"),
                    reason="AF_UNIX 仅在 Linux 真机可测")
def test_health_probe_dual_uses_thread_socket_when_inloop_blocked(tmp_path, monkeypatch):
    """事件循环探活超时（staged 无应答）时，只要 STATE/health.sock 由独立线程应答即判存活。"""
    import socket
    import threading

    staged = tmp_path / "listen.sock"
    # 一个连上就沉默的 staged（模拟事件循环被占满）
    silent = socket.socket(socket.AF_UNIX)
    silent.bind(str(staged))
    silent.listen(4)

    health = tmp_path / "state" / "health.sock"
    health.parent.mkdir(parents=True, exist_ok=True)
    srv = socket.socket(socket.AF_UNIX)
    srv.bind(str(health))
    srv.listen(4)

    def serve():
        try:
            c, _ = srv.accept()
            c.recv(4096)
            body = b'{"ok":true,"source":"thread"}'
            c.sendall(b"HTTP/1.0 200 OK\r\nContent-Length: " + str(len(body)).encode()
                      + b"\r\n\r\n" + body)
            c.close()
        except OSError:
            pass

    t = threading.Thread(target=serve, daemon=True)
    t.start()
    monkeypatch.setattr(supervise, "STATE", tmp_path / "state")
    try:
        ok, reason = supervise.health_probe_dual(staged, timeout=1.0)
        assert ok is True and reason == ""
    finally:
        srv.close()
        silent.close()


# ---------------- 2. hot-worker 后台刷新门 ----------------

def test_hot_worker_skips_when_prewarm_gate_held():
    class _Ev:
        def __init__(self):
            self.flag = False

        def is_set(self):
            return self.flag

        async def wait(self):
            self.flag = True
            return True

    appmod._prewarm_release()
    assert appmod._prewarm_try_acquire()
    try:
        class _State:
            stop_hot = _Ev()
            catalog_prewarm = False

        class _App:
            state = _State()

        async def _boom(*a, **k):
            raise AssertionError("门被占用时不得刷新榜单/路由/预热")

        with patch.object(appmod, "chart_cache") as ch, \
                patch.object(appmod, "catalog") as cat, \
                patch.object(appmod, "_prewarm_catalog_inner", _boom), \
                patch.object(appmod, "_prewarm_ai_adult_first_page", _boom):
            ch.stale.return_value = True
            ch.refresh = _boom
            cat.routes_stale.return_value = True
            asyncio.run(appmod._hot_worker(_App()))
        assert appmod._PREWARM_ACTIVE is True, "跳过后不得释放别人的门"
    finally:
        appmod._prewarm_release()


# ---------------- 3. resolve_error 定论 ----------------

def test_build_playlist_body_short_circuits_on_resolve_error():
    """resolve 已失败（如 idj 插件返回无效播放信息）：不得拿原始剧集标识抓清单。"""
    called = []

    async def _resolve(picked, request):
        picked["resolve_error"] = True
        picked["resolve_error_code"] = "idj_play_exception"
        picked["resolve_error_msg"] = "汽水短劇 播放信息無效，請刷新詳情"
        return picked

    async def _fetch(*a, **k):
        called.append(1)
        raise AssertionError("resolve 失败后仍去抓清单")

    req = type("R", (), {"state": type("S", (), {})()})()
    picked = {"line": "idj-x::播放", "index": 0, "url": "1", "idj": True}
    with patch.object(appmod, "_resolve_if_needed", _resolve), \
            patch.object(appmod, "_fetch_playlist", _fetch):
        body, base = asyncio.run(
            hls_race._build_playlist_body("mg", picked, req))
    assert body is None and base is None
    assert not called


def test_resolve_error_marks_line_bad_for_failover():
    # main 5989c7e 时实现全在 hls_race.py；拆分后 hls_race 只是薄路由层，
    # 真实实现分别在 playlist_build._build_playlist_body（短路）与
    # play_routes._hls_main_inner._serve_normal（标坏线），断言改读这两处。
    proxy = Path(__file__).resolve().parents[1] / "proxy"
    build_src = (proxy / "playlist_build.py").read_text(encoding="utf-8")
    i = build_src.index('if picked.get("resolve_error"):')
    assert "return None, None" in build_src[i:i + 200]
    routes_src = (proxy / "play_routes.py").read_text(encoding="utf-8")
    # 首个命中在 _serve_normal 入口；其后须标坏线再回 502
    j = routes_src.index('if picked.get("resolve_error"):')
    seg = routes_src[j:j + 500]
    assert "_mark_line_bad(picked)" in seg


# ---------------- 4. _compact_brief 不再逐集 json 往返 ----------------

def _brief(n_eps=30, lines=3):
    ls = {}
    for l in range(lines):
        ls[f"L{l}"] = [{"url": f"https://cdn.example/{l}/{e}.m3u8",
                        "headers": {"User-Agent": "UA"}, "direct": True}
                       for e in range(n_eps)]
    return {"guid": "g", "title": "t", "lines": ls}


def test_compact_brief_headers_hoist_still_equivalent():
    b = _brief()
    out = storemod._compact_brief(b)
    for l in range(3):
        val = out["lines"][f"L{l}"]
        assert isinstance(val, dict) and val["headers"] == {"User-Agent": "UA"}
        assert len(val["eps"]) == 30
        assert all("headers" not in e for e in val["eps"])
    # headers 不同的线路保持列表形态
    b2 = _brief()
    b2["lines"]["L0"][1]["headers"] = {"User-Agent": "OTHER"}
    out2 = storemod._compact_brief(b2)
    assert isinstance(out2["lines"]["L0"], list)


def test_compact_brief_4000_titles_under_budget():
    briefs = []
    for i in range(4000):
        b = _brief(n_eps=3, lines=1)
        b["guid"] = f"g{i}"
        briefs.append(b)
    t0 = time.monotonic()
    for b in briefs:
        storemod._compact_brief(b)
    elapsed = time.monotonic() - t0
    assert elapsed < 3.0, f"_compact_brief 4000 条耗时 {elapsed:.2f}s（旧实现逐集 json.dumps）"
