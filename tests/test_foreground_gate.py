"""载入慢优化回归：前台闸门/探活熔断/item-list SWR/死源冷却。"""
import asyncio
import json
import time

import pytest
from fastapi.responses import JSONResponse

import app as appmod  # noqa: F401  先导入 app 避免循环导入顺序问题
import browse_probe
import catalog_routes
import foreground
import item_routes


def test_foreground_busy_and_wait_idle():
    async def run():
        assert not foreground.busy()
        foreground.note_start()
        assert foreground.busy()
        assert await foreground.wait_idle(timeout=0.05) is False
        foreground.note_end()
        # quiet 窗口内仍忙，窗口后空闲
        assert foreground.busy()
        assert await foreground.wait_idle(timeout=1.0) is True
    asyncio.run(run())


def test_browse_probe_circuit_all_fail_then_recover():
    browse_probe._circuit_note(0, 6)
    assert browse_probe._circuit_open()
    browse_probe._circuit_note(1, 6)
    assert not browse_probe._circuit_open()
    # 预算已收紧
    assert appmod._BROWSE_PROBE_BUDGET == 3.0
    assert appmod._BROWSE_PROBE_PER_LINE_TIMEOUT == 3.0


def test_dead_source_cooldown_rounds():
    catalog_routes._dead_source_note_round({"s1": [0, 10], "s2": [3, 2]})
    assert catalog_routes._dead_source_cooling("s1")
    assert not catalog_routes._dead_source_cooling("s2")
    catalog_routes._dead_source_note_round({"s1": [1, 0]})
    assert not catalog_routes._dead_source_cooling("s1")
    assert catalog_routes.PROBE_CONCURRENCY == 3


class _Req:
    def __init__(self, body=b'{"ancestor_guid":"g1","page":1}'):
        self.method = "POST"
        self._body = body
        self.headers = {}
        self.query_params = {}

        class U:
            query = ""
        self.url = U()

    async def body(self):
        return self._body

    async def is_disconnected(self):
        return False


@pytest.fixture()
def _item_clean(monkeypatch):
    item_routes._ITEM_LIST_CACHE.clear()
    item_routes._ITEM_LIST_INFLIGHT.clear()
    monkeypatch.setattr(item_routes, "_client_of", lambda r: "web")
    import viewer_acl
    monkeypatch.setattr(
        viewer_acl, "_viewer_ctx",
        lambda r: type("C", (), {"user": {
            "known": True, "guid": "u1", "is_admin": False}})())
    yield
    item_routes._ITEM_LIST_CACHE.clear()
    item_routes._ITEM_LIST_INFLIGHT.clear()


def test_item_list_ttl_120_and_swr(_item_clean, monkeypatch):
    assert item_routes._ITEM_LIST_TTL_S == 120.0
    calls = 0

    async def inner(req):
        nonlocal calls
        calls += 1
        return JSONResponse({"code": 0, "data": {"n": calls}})

    monkeypatch.setattr(item_routes, "_item_list_impl_inner", inner)
    monkeypatch.setattr(item_routes, "_ITEM_LIST_TTL_S", 0.05)

    async def run():
        r1 = await item_routes.item_list_impl(_Req())
        await asyncio.sleep(0.07)  # 过期但在 stale 窗口
        r2 = await item_routes.item_list_impl(_Req())  # SWR 先回旧
        await asyncio.sleep(0.02)  # 后台刷新完成
        r3 = await item_routes.item_list_impl(_Req())
        return [json.loads(r.body)["data"]["n"] for r in (r1, r2, r3)]

    assert asyncio.run(run()) == [1, 1, 2]
    assert calls == 2


def test_item_list_disconnect_cancels_leader(_item_clean, monkeypatch):
    started = asyncio.Event()
    cancelled = []

    async def inner(req):
        started.set()
        try:
            await asyncio.sleep(5)
        except asyncio.CancelledError:
            cancelled.append(True)
            raise
        return JSONResponse({"code": 0, "data": {}})

    monkeypatch.setattr(item_routes, "_item_list_impl_inner", inner)

    class GoneReq(_Req):
        async def is_disconnected(self):
            return True

    async def run():
        t0 = time.monotonic()
        with pytest.raises(asyncio.CancelledError):
            await item_routes.item_list_impl(GoneReq())
        return time.monotonic() - t0

    elapsed = asyncio.run(run())
    assert cancelled and elapsed < 2.0
