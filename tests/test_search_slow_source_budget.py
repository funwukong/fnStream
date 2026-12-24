"""聚合搜索慢源预算 + leader future 噪音回归。

真机日志（2026-12-20）：45 源聚合，慢脚本源三次 cancelled；
慢源现为 drpy（Python 站源已下线，预算机制不变）。
ERROR Future exception was never retrieved: aggregate leader cancelled。
"""
from __future__ import annotations

import asyncio
import gc
import sys
import time
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as appmod
import providers


def _patch_dispatch(monkeypatch, fake):
    @asynccontextmanager
    async def client(**kwargs):
        yield object()

    monkeypatch.setattr(providers.netutil, "async_client", client)
    monkeypatch.setattr(providers, "_dispatch_search", fake)
    monkeypatch.setattr(providers, "_source_health_enabled", lambda: False)


def _cms(sid):
    return {"id": sid, "api": f"https://{sid}.test/api", "enabled": True}


def test_slow_drpy_not_cancelled_by_early_return(monkeypatch):
    """快源凑满+同名命中时，drpy 慢源在门内回来不被早返回取消。"""
    async def fake(client, source, keyword, **kwargs):
        if source.get("kind") == "drpy":
            await asyncio.sleep(0.6)
            return [SimpleNamespace(title="庆余年·JS源")]
        return [SimpleNamespace(title="庆余年")] + [
            SimpleNamespace(title=f"别的{i}") for i in range(20)]

    _patch_dispatch(monkeypatch, fake)
    sources = [_cms(f"cms{i}") for i in range(10)] + [
        {"id": "drpy-x", "kind": "drpy", "drpy": True,
         "enabled": True, "api": "drpy://x.js"}]

    async def run():
        t0 = time.monotonic()
        out = await providers.search_all("庆余年", sources, budget=5.0)
        assert time.monotonic() - t0 < 4
        assert "庆余年·JS源" in [t.title for t in out]

    asyncio.run(asyncio.wait_for(run(), 10))


def test_slow_source_total_duration_capped(monkeypatch):
    """慢源挂死时总时长封顶：早返回门到点即返回，不等满单源 12s。"""
    monkeypatch.setattr(providers, "_SLOW_EARLY_GATE", 0.6)
    monkeypatch.setattr(providers, "_SLOW_BUDGET_EXTEND", 0.5)

    async def fake(client, source, keyword, **kwargs):
        if source.get("kind") == "drpy":
            await asyncio.sleep(30)
        return [SimpleNamespace(title="庆余年")] + [
            SimpleNamespace(title=f"别的{i}") for i in range(20)]

    _patch_dispatch(monkeypatch, fake)
    sources = [_cms("cms0"),
               {"id": "drpy-x", "kind": "drpy", "drpy": True,
                "enabled": True, "api": "drpy://x.js"}]

    async def run():
        t0 = time.monotonic()
        out = await providers.search_all("庆余年", sources, budget=1.0)
        assert time.monotonic() - t0 < 2.5
        assert "庆余年" in [t.title for t in out]

    asyncio.run(asyncio.wait_for(run(), 10))


def test_slow_source_gets_extended_deadline(monkeypatch):
    """无早返回触发（结果少）时，慢源在延长预算内回来。"""
    async def fake(client, source, keyword, **kwargs):
        if source.get("kind") == "drpy":
            await asyncio.sleep(0.8)
            return [SimpleNamespace(title="冷门片·JS源")]
        return []

    _patch_dispatch(monkeypatch, fake)
    sources = [_cms("cms0"),
               {"id": "drpy-x", "kind": "drpy", "drpy": True,
                "enabled": True, "api": "drpy://x.js"}]

    async def run():
        out = await providers.search_all("冷门片", sources, budget=0.3)
        assert "冷门片·JS源" in [t.title for t in out]

    asyncio.run(asyncio.wait_for(run(), 10))


def test_aggregate_leader_cancelled_no_unretrieved_future():
    """leader 被取消且无等待者：不刷 Future exception was never retrieved。"""
    async def slow_search(*a, **k):
        await asyncio.sleep(30)
        return []

    async def run():
        loop = asyncio.get_running_loop()
        errors = []
        loop.set_exception_handler(lambda _l, ctx: errors.append(ctx))
        with patch.object(providers, "search_all", slow_search):
            task = asyncio.create_task(
                appmod._aggregate_briefs("取消噪音片", refresh=True))
            await asyncio.sleep(0.1)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        gc.collect()
        await asyncio.sleep(0.1)
        gc.collect()
        await asyncio.sleep(0.1)
        assert not [e for e in errors
                    if "never retrieved" in str(e.get("message", ""))], errors

    asyncio.run(asyncio.wait_for(run(), 10))
