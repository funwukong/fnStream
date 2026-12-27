"""全面分析第一批七项回归：长驻池/内存口径/公开剥离/空结果短TTL/
海报分级计数/探活全局预算/mediadb SWR。"""
from __future__ import annotations

import asyncio
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))

import app as appmod
import config as config_mod
import memguard
import netutil
import poster_proxy


# ① 搜索/建库/翻页长驻连接池 -------------------------------------------

def test_pooled_client_reused_and_lease_close_keeps_pool(monkeypatch):
    monkeypatch.setattr(netutil, "proxy_mode", lambda: "off")
    monkeypatch.setattr(netutil, "source_proxy", lambda: "")

    async def run():
        await netutil.close_pooled_clients()
        async with netutil.async_client(timeout=7.0) as c1:
            underlying = c1._underlying
            assert c1._timeout == 7.0
            req = c1.build_request("GET", "https://example.test/x")
            assert req.extensions["timeout"]["read"] == 7.0
        # 租约关闭不关池：下次同键拿到同一底层客户端（keepalive 复用）
        assert not underlying.is_closed
        async with netutil.async_client(timeout=3.0) as c2:
            assert c2._underlying is underlying
            assert c2._timeout == 3.0  # timeout 是租约级，不串扰
        stats = netutil.pooled_stats()
        assert stats["pools"] == 1 and stats["modes"] == ["off"]
        # 代理配置变更失效：关池后重建
        assert await netutil.invalidate_pooled_clients() == 1
        assert underlying.is_closed
        async with netutil.async_client() as c3:
            assert c3._underlying is not underlying
        await netutil.close_pooled_clients()

    asyncio.run(run())


def test_pooled_client_keyed_by_proxy_mode(monkeypatch):
    state = {"mode": "off", "px": ""}
    monkeypatch.setattr(netutil, "proxy_mode", lambda: state["mode"])
    monkeypatch.setattr(netutil, "source_proxy", lambda: state["px"])

    async def run():
        await netutil.close_pooled_clients()
        async with netutil.async_client() as direct:
            pass
        state.update(mode="on", px="http://127.0.0.1:9")
        async with netutil.async_client() as proxied:
            assert proxied._underlying is not direct._underlying
            assert len(proxied._underlying._mounts) > 0
        state.update(mode="auto")
        async with netutil.async_client() as adaptive:
            assert isinstance(adaptive._underlying,
                              netutil._AdaptiveAsyncClient)
        assert netutil.pooled_stats()["pools"] == 3
        await netutil.close_pooled_clients()

    asyncio.run(run())


def test_async_client_without_loop_keeps_oneshot():
    # 同步构造（无事件循环）保持旧一次性客户端语义，不跨 loop 复用
    import httpx
    c = netutil.async_client(px="")
    assert isinstance(c, httpx.AsyncClient)
    asyncio.run(c.aclose())


# ② 内存双口径统一 ------------------------------------------------------

def test_memory_limit_takes_tighter_of_physical_and_cgroup(monkeypatch):
    monkeypatch.delenv("FNM_MEM_LIMIT_MB", raising=False)
    monkeypatch.setattr(memguard, "_LIMIT_CACHE", (0.0, 0))
    monkeypatch.setattr(memguard, "_meminfo_mb", lambda: 8192)
    monkeypatch.setattr(memguard, "_cgroup_mb", lambda: 1024)
    assert memguard.limit_mb() == 1024
    assert memguard.tier() == "tiny"
    desc = memguard.describe()
    assert desc["physical_mb"] == 8192 and desc["cgroup_mb"] == 1024
    # config 缓存档位同源：大宿主小容器 auto 应收紧（批C：1024MB 为 tiny）
    monkeypatch.setattr(config_mod, "_TOTAL_RAM_MB", None)
    monkeypatch.setattr(
        config_mod.config, "read",
        lambda key, default=None: "auto"
        if key == "cache_budget_profile" else default)
    assert config_mod._total_ram_mb() == 1024
    assert config_mod.cache_budget_mb("agg_cache_mb") == \
        config_mod.CACHE_BUDGET_PROFILES["tiny"]["agg_cache_mb"]  # 批C：auto ≤1100MB 现为 tiny 档


# ③ 公开剥离树 import app 冒烟 ------------------------------------------

def test_public_strip_import_smoke():
    import ci_gate
    assert ci_gate.public_import_smoke() == 0


# ④ 搜索空结果短 TTL ----------------------------------------------------

def test_agg_empty_result_short_ttl(monkeypatch):
    calls = []

    async def fake_inner(keyword, *args, **kwargs):
        calls.append(keyword)
        return [{"title": "新结果"}]

    monkeypatch.setattr(appmod, "__aggregate_briefs_inner", fake_inner)
    appmod._agg_cache_clear()
    now = appmod._monotonic()
    try:
        # 空结果 30s 前：超过短 TTL 20s，应重搜（旧口径 180s 会假阴性）
        appmod._AGG_CACHE["空片\x000\x001"] = (now - 30, [])
        out = asyncio.run(appmod._aggregate_briefs("空片"))
        assert calls == ["空片"] and out[0]["title"] == "新结果"
        # 空结果 10s 前：短 TTL 内仍命中，不扇出
        appmod._AGG_CACHE["空片2\x000\x001"] = (now - 10, [])
        assert asyncio.run(appmod._aggregate_briefs("空片2")) == []
        assert calls == ["空片"]
        # 非空 30s 前：180s TTL 不变，仍命中
        appmod._AGG_CACHE["有片\x000\x001"] = (now - 30, [{"title": "旧"}])
        out = asyncio.run(appmod._aggregate_briefs("有片"))
        assert out[0]["title"] == "旧" and calls == ["空片"]
        assert appmod.AGG_CACHE_TTL == 180
        assert appmod.AGG_CACHE_EMPTY_TTL == 20
    finally:
        appmod._agg_cache_clear()


# ⑤ 海报失败分级 + 计数器 -----------------------------------------------

def test_poster_transient_reasons_and_counters():
    poster_proxy.reset_poster_counters()

    async def run():
        queue = poster_proxy.PosterQueue()

        async def fail():
            return None

        for _ in range(3):
            resp, reason = await queue.upstream_reasoned("bad.test", fail)
            assert resp is None and reason == "fetch_fail"
        # 熔断后：瞬时占位，不入负缓存
        resp, reason = await queue.upstream_reasoned("bad.test", fail)
        assert resp is None and reason == "circuit"
        assert reason in poster_proxy.POSTER_TRANSIENT_REASONS
        assert "fetch_fail" not in poster_proxy.POSTER_TRANSIENT_REASONS

    asyncio.run(run())
    counters = poster_proxy.poster_counters()
    assert counters["fetch_fail"] == 3
    assert counters["circuit"] == 1
    assert "ok_hit" in counters and "queue" in counters
    assert "neg_hit" in counters and "neg_cached" in counters


def test_poster_load_propagates_transient_reason(monkeypatch):
    async def queued(request, url, extra):
        poster_proxy.set_last_reason("queue")
        return None

    monkeypatch.setattr(appmod, "_poster_upstream_get", queued)
    hit, reason = asyncio.run(appmod._load_poster_image(
        None, "https://img.test/x.jpg", None, "https://img.test/x.jpg"))
    assert hit is None and reason == "queue"


# ⑥ 浏览探活全局预算 ----------------------------------------------------

def test_browse_probe_global_budget(monkeypatch):
    async def run():
        sem1 = appmod._browse_probe_global_sem()
        sem2 = appmod._browse_probe_global_sem()
        assert sem1 is sem2  # 全 worker 共用一份信号量
        assert sem1._value == appmod._BROWSE_PROBE_CONCURRENCY

    asyncio.run(run())
    # 速率预算：填满近一分钟启动戳后拒绝
    saved = list(appmod._BROWSE_PROBE_STARTS)
    try:
        now = time.monotonic()
        appmod._BROWSE_PROBE_STARTS[:] = \
            [now] * appmod._BROWSE_PROBE_RATE_PER_MIN
        assert not appmod._browse_probe_rate_ok(now)
        assert appmod._browse_probe_rate_ok(now + 61)
    finally:
        appmod._BROWSE_PROBE_STARTS[:] = saved
    # worker 上限：在途满时调度直接跳过
    saved_tasks = set(appmod._BROWSE_PROBE_TASKS)
    before = appmod._BROWSE_PROBE_STATS["skipped_workers"]
    try:
        appmod._BROWSE_PROBE_TASKS.update({object(), object()})
        appmod._schedule_browse_probe([{"guid": "og1"}], None)
        assert appmod._BROWSE_PROBE_STATS["skipped_workers"] == before + 1
    finally:
        appmod._BROWSE_PROBE_TASKS.clear()
        appmod._BROWSE_PROBE_TASKS.update(saved_tasks)


# ⑦ mediadb/list SWR -----------------------------------------------------

def test_mediadb_swr_stale_then_background_refresh(monkeypatch):
    key = ("swr-test",)
    old = {"pinned": [], "rest": [{"guid": "old"}], "placement": "front",
           "anchor": "", "inserted": 1}
    new = {"pinned": [], "rest": [{"guid": "new"}], "placement": "front",
           "anchor": "", "inserted": 1}
    appmod._invalidate_mediadb_list_cache()
    appmod._mediadb_list_cache_put(key, old)
    # 回拨到过期 40s（新鲜期 30s 已过、stale 窗口 120s 内）
    ts, val = appmod._MEDIADB_LIST_CACHE[key]
    appmod._MEDIADB_LIST_CACHE[key] = (ts - 40, val)
    assert appmod._mediadb_list_cache_get(key) is None
    stale = appmod._mediadb_list_cache_get_stale(key)
    assert stale["rest"][0]["guid"] == "old"

    async def run():
        started, release = asyncio.Event(), asyncio.Event()
        calls = []

        async def fake_build(request, viewer):
            calls.append(1)
            started.set()
            await release.wait()
            return new

        monkeypatch.setattr(appmod, "_build_mediadb_virtual_cards",
                            fake_build)
        assert appmod._schedule_mediadb_refresh(None, {}, key)
        await asyncio.wait_for(started.wait(), 3)
        # 单飞：刷新中再调度直接拒绝
        assert not appmod._schedule_mediadb_refresh(None, {}, key)
        release.set()
        for _ in range(50):
            await asyncio.sleep(0.02)
            if key not in appmod._MEDIADB_REFRESHING:
                break
        fresh = appmod._mediadb_list_cache_get(key)
        assert fresh["rest"][0]["guid"] == "new"
        assert len(calls) == 1

    asyncio.run(run())
    appmod._invalidate_mediadb_list_cache()
