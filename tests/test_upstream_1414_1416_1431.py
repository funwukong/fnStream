#!/usr/bin/env python3
"""上游三项合并回归：1.4.16 进程池 / 1.4.30-31 分片预取 / 1.4.14 小内存。"""
from __future__ import annotations

import os
import sys
import threading
import time
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "proxy"))

import drpy  # noqa: E402
import memguard  # noqa: E402
import segprefetch  # noqa: E402


# ---------------- 进程池 ----------------
def test_pool_size_default_and_clamp(monkeypatch):
    monkeypatch.delenv("FNM_DRPY_POOL", raising=False)
    monkeypatch.setenv("FNM_MEM_LIMIT_MB", "8192")
    assert drpy._pool_size() == 4
    monkeypatch.setenv("FNM_MEM_LIMIT_MB", "1024")
    assert drpy._pool_size() == 1
    monkeypatch.setenv("FNM_MEM_LIMIT_MB", "1900")
    assert drpy._pool_size() == 2
    monkeypatch.setenv("FNM_DRPY_POOL", "99")
    assert drpy._pool_size() == 8
    monkeypatch.setenv("FNM_DRPY_POOL", "oops")
    assert drpy._pool_size() == 4


class _FakeSidecar:
    lock = threading.Lock()
    active = 0
    peak = 0

    def __init__(self, heap_mb=None):
        self.heap_mb = heap_mb
        self.calls = 0

    def call(self, payload, timeout=90.0, queue_timeout=None):
        with _FakeSidecar.lock:
            _FakeSidecar.active += 1
            _FakeSidecar.peak = max(_FakeSidecar.peak, _FakeSidecar.active)
            self.calls += 1
        try:
            time.sleep(0.15)
            return {"ok": True}
        finally:
            with _FakeSidecar.lock:
                _FakeSidecar.active -= 1

    def stop(self):
        pass

    def stats(self):
        return {"waiting": 0, "calls": self.calls, "busy_rejects": 0,
                "failures": 0, "max_wait_ms": 0, "last_wait_ms": 0,
                "running": False, "deprivileged": False}


def test_pool_parallel_different_sites_serial_same_site(monkeypatch):
    _FakeSidecar.active = _FakeSidecar.peak = 0
    with mock.patch.object(drpy, "Sidecar", _FakeSidecar):
        pool = drpy.SidecarPool(3)
        out = []

        def work(i):
            out.append(pool.call(
                {"site": {"engine": "idj", "id": f"s{i}"}}, timeout=5.0))

        threads = [threading.Thread(target=work, args=(i,))
                   for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(5)
        assert len(out) == 6
        assert _FakeSidecar.peak == 3
        assert all(64 <= m.heap_mb <= 192 for m in pool._members)
        # 同一插件并发：绝不并行（不竞速）
        _FakeSidecar.peak = 0
        threads = [threading.Thread(
            target=lambda: pool.call(
                {"site": {"engine": "idj", "id": "same"}}, timeout=5.0))
            for _ in range(3)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(5)
        assert _FakeSidecar.peak == 1


def test_pool_queue_timeout_busy(monkeypatch):
    entered = threading.Event()

    class _Slow(_FakeSidecar):
        def call(self, payload, timeout=90.0, queue_timeout=None):
            entered.set()
            time.sleep(0.6)
            return {}

    with mock.patch.object(drpy, "Sidecar", _Slow):
        pool = drpy.SidecarPool(1)
        t = threading.Thread(target=lambda: pool.call(
            {"site": {"id": "a"}}, timeout=3.0))
        t.start()
        assert entered.wait(2.0)
        try:
            pool.call({"site": {"id": "b"}}, timeout=0.3,
                      queue_timeout=0.2)
            raise AssertionError("should raise SidecarBusy")
        except drpy.SidecarBusy:
            pass
        t.join(3)


def test_search_timeout_passed_down(monkeypatch):
    seen = []

    class _Pool:
        def call(self, payload, timeout=90.0, queue_timeout=None):
            seen.append((payload.get("method"), timeout))
            return {"list": [{"vod_name": "x"}]}

    monkeypatch.setattr(drpy, "_sidecar", _Pool())
    with mock.patch("runner_client.enabled", return_value=False):
        rows = drpy.search({"ext": "/x.js"}, "x", False, 1, timeout=8.0)
    assert rows and seen == [("search", 8.0)]


# ---------------- 分片预取 ----------------
def test_seg_chain_carries_next_dec_params():
    segprefetch.clear()
    segprefetch.register_chain("mg1", [
        ("http://cdn/1.ts", {"k": "aa", "iv": "01"}),
        ("http://cdn/2.ts", {"k": "aa", "iv": "02"}),
        ("http://cdn/3.ts", {"k": "aa", "iv": "03"}),
    ])
    url, dec = segprefetch.next_of("mg1", "http://cdn/1.ts")
    assert url == "http://cdn/2.ts" and dec["iv"] == "02"  # 下一片自身 IV
    assert segprefetch.next_of("mg2", "http://cdn/1.ts") is None  # mg 隔离
    assert segprefetch.put("mg1", url, 200, {}, b"x" * 200)
    hit = segprefetch.take("mg1", url)
    assert hit and hit[2] == b"x" * 200
    assert segprefetch.take("mg1", url) is not None  # 多读共享，不弹出
    segprefetch.clear()


def test_seg_prefetch_switch(monkeypatch):
    monkeypatch.setenv("FNM_SEG_PREFETCH", "0")
    assert segprefetch.enabled() is False
    assert segprefetch.register_chain("m", [("a", None), ("b", None)]) == 0
    monkeypatch.setenv("FNM_SEG_PREFETCH", "1")
    assert segprefetch.enabled() is True


# ---------------- 小内存 ----------------
def test_memguard_tiers(monkeypatch):
    monkeypatch.setenv("FNM_MEM_LIMIT_MB", "1024")
    assert memguard.tier() == "tiny"
    assert memguard.budget("resident") == 1
    monkeypatch.setenv("FNM_MEM_LIMIT_MB", "1900")
    assert memguard.tier() == "small"
    monkeypatch.setenv("FNM_MEM_LIMIT_MB", "16384")
    assert memguard.tier() == "normal"
    assert memguard.budget("resident") == 4
    assert memguard.target_mb() >= 1400  # 大内存不频繁裁剪


def test_memguard_trim_callbacks():
    memguard.register("t_ok", lambda level=1: level)
    out = memguard.trim(2)
    assert out["t_ok"] == 2


def test_deploy_mem_limits():
    svc = (ROOT / "deploy" / "fnstream.service.in").read_text(
        encoding="utf-8")
    assert "MALLOC_ARENA_MAX=2" in svc
    assert "MALLOC_TRIM_THRESHOLD_=65536" in svc
    inst = (ROOT / "deploy" / "install.sh").read_text(encoding="utf-8")
    assert "tools/apply-mem-limits.sh" in inst
    assert '|| echo "[WARN] 内存上限设置失败' in inst
    un = (ROOT / "deploy" / "uninstall.sh").read_text(encoding="utf-8")
    assert "60-memory.conf" in un
    sup = (ROOT / "proxy" / "supervise.py").read_text(encoding="utf-8")
    assert 'setdefault("MALLOC_ARENA_MAX", "2")' in sup
