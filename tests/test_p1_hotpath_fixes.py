"""P1 热路径优化回归：分片预取增量记账、sidecar 重启冷却与池转派、海报 host 限流淘汰。"""
from __future__ import annotations

import asyncio
import sys
import threading
import time
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import drpy
import poster_proxy
import segprefetch


# ---------------- 分片预取：增量字节记账 ----------------

def test_segprefetch_bytes_accounting_tracks_put_take_discard():
    segprefetch.clear()
    assert segprefetch.put("m", "u1", 200, {}, b"x" * 100)
    assert segprefetch.info()["cached_bytes"] == 100
    # 同 key 覆盖：只按新长度计
    assert segprefetch.put("m", "u1", 200, {}, b"y" * 30)
    assert segprefetch.info()["cached_bytes"] == 30
    segprefetch.put("m", "u2", 200, {}, b"z" * 70)
    assert segprefetch.info()["cached_bytes"] == 100
    # bundle 多读共享语义：take 不消费，记账不变；discard 才释放
    assert segprefetch.take("m", "u1") is not None
    assert segprefetch.info()["cached_bytes"] == 100
    segprefetch.discard("m", "u1")
    assert segprefetch.info()["cached_bytes"] == 70
    segprefetch.discard("m", "u2")
    assert segprefetch.info()["cached_bytes"] == 0
    segprefetch.clear()


def test_segprefetch_bytes_bounded_by_budget(monkeypatch):
    segprefetch.clear()
    # bundle 另有单片 cap/4 超大不缓存守卫，预算取 400 使 100 字节片可入
    monkeypatch.setattr(segprefetch, "_cache_bytes_max", lambda: 400)
    for k in "abcde":
        segprefetch.put("m", k, 200, {}, b"x" * 100)
    info = segprefetch.info()
    assert info["cached"] == 4 and info["cached_bytes"] == 400
    segprefetch.clear()


def test_segprefetch_put_is_not_quadratic(monkeypatch):
    """旧实现每次 put 都 sum() 全表字节：12 条 × 大块重复写会退化。"""
    segprefetch.clear()
    monkeypatch.setattr(segprefetch, "CACHE_MAX", 12)
    monkeypatch.setattr(segprefetch, "_cache_bytes_max", lambda: 64 * 1024 * 1024)
    body = b"x" * 1024
    t0 = time.monotonic()
    for i in range(2000):
        segprefetch.put("m", f"u{i % 12}", 200, {}, body)
    assert time.monotonic() - t0 < 2.0
    assert segprefetch.info()["cached"] == 12
    segprefetch.clear()


# ---------------- sidecar：重启冷却 + 池转派 ----------------

class _FakeMember:
    def __init__(self, heap_mb=None):
        self.heap_mb = heap_mb
        self.calls = 0
        self.busy = False

    def call(self, payload, timeout=90.0, queue_timeout=None):
        self.calls += 1
        if self.busy:
            raise drpy.SidecarBusy("冷却中")
        return {"ok": True}

    def stop(self):
        pass

    def stats(self):
        return {"waiting": 0, "calls": self.calls, "busy_rejects": 0,
                "failures": 0, "max_wait_ms": 0, "last_wait_ms": 0,
                "running": True, "deprivileged": False, "restarts": 0}


def test_pool_fails_over_when_preferred_member_in_cooldown(monkeypatch):
    members = []

    def _make(heap_mb=None):
        m = _FakeMember(heap_mb)
        members.append(m)
        return m

    monkeypatch.setattr(drpy, "Sidecar", _make)
    pool = drpy.SidecarPool(2)
    ident = {"site": {"engine": "idj", "id": "same"}}
    pref = pool._affinity({"site": {"engine": "idj", "id": "same"}}, 2)
    pool._members[pref].busy = True
    assert pool.call(ident, timeout=2.0) == {"ok": True}
    # 首选成员拒绝后应换到另一个成员，而不是整池失败
    assert pool._members[1 - pref].calls == 1


def test_sidecar_cooldown_rejects_fast_after_restart():
    sc = drpy.Sidecar(heap_mb=64)
    sc._last_restart = time.monotonic()
    t0 = time.monotonic()
    try:
        sc.call({"site": {"id": "x"}}, timeout=5.0)
        raise AssertionError("should raise SidecarBusy")
    except drpy.SidecarBusy as exc:
        assert "冷却" in str(exc)
    assert time.monotonic() - t0 < 0.5


# ---------------- 海报 host 信号量淘汰 ----------------

def test_poster_limit_prune_keeps_active_hosts(monkeypatch):
    async def main():
        q = poster_proxy.PosterQueue()
        monkeypatch.setattr(poster_proxy, "_POSTER_HOST_LIMIT", 1)
        held = q._limit("active.test", 1)
        await held.acquire()
        # 塞满 512 个 host 信号量后触发一次淘汰
        for i in range(600):
            q._limit(f"h{i}.test", 1)
        assert q.limits.get("active.test") is held
        assert len(q.limits) <= 520
        held.release()

    asyncio.run(main())


def test_poster_disk_write_avoids_full_scan_per_image(tmp_path, monkeypatch):
    """P1：首屏并发写 22 张不应触发 22 次全目录 stat 扫描。"""
    import poster_proxy as pp

    monkeypatch.setattr(pp, "_POSTER_DISK_DIR", tmp_path / "poster_disk")
    monkeypatch.setattr(pp, "_poster_disk_bytes", -1)
    monkeypatch.setattr(pp, "_poster_disk_gc_last", 0.0)
    monkeypatch.setattr(pp, "_poster_disk_enabled", lambda: True)
    monkeypatch.setattr(pp, "_poster_disk_max_bytes", lambda: 64 * 1024 * 1024)
    monkeypatch.setattr(pp, "_poster_disk_read", lambda url: None)
    scans = []
    real_gc = pp._poster_disk_gc

    def _gc(force=False):
        scans.append(force)
        return real_gc(force)

    monkeypatch.setattr(pp, "_poster_disk_gc", _gc)
    jpeg = b"\xff\xd8\xff\xe0" + b"x" * 2000
    for i in range(22):
        pp._poster_disk_write(f"https://img.test/{i}.jpg", jpeg)
    for _ in range(100):
        if len(scans) >= 1:
            break
        time.sleep(0.02)
    time.sleep(0.2)
    assert len(scans) <= 1
