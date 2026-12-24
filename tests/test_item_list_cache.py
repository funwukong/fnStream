"""item/list 请求合并 + 短缓存回归。"""
import asyncio, json
import pytest
from fastapi.responses import JSONResponse
import item_routes


class _Req:
    def __init__(self, body=b'{"ancestor_guid":"g1","page":1}', user="u1"):
        self.method = "POST"; self._body = body; self._user = user
        self.headers = {}; self.query_params = {}
        class U: query = ""
        self.url = U()
    async def body(self): return self._body


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    item_routes._ITEM_LIST_CACHE.clear(); item_routes._ITEM_LIST_INFLIGHT.clear()
    monkeypatch.setattr(item_routes, "_client_of", lambda r: "web")
    import viewer_acl
    monkeypatch.setattr(viewer_acl, "_viewer_ctx",
        lambda r: type("C", (), {"user": {"known": True, "guid": r._user, "is_admin": False}})())
    yield
    item_routes._ITEM_LIST_CACHE.clear(); item_routes._ITEM_LIST_INFLIGHT.clear()


def test_concurrent_same_params_execute_once(monkeypatch):
    calls = 0
    async def inner(req):
        nonlocal calls; calls += 1
        await asyncio.sleep(0.05)
        return JSONResponse({"code": 0, "data": {"n": calls}})
    monkeypatch.setattr(item_routes, "_item_list_impl_inner", inner)
    async def run():
        rs = await asyncio.gather(*[item_routes.item_list_impl(_Req()) for _ in range(3)])
        return [json.loads(r.body)["data"]["n"] for r in rs]
    assert asyncio.run(run()) == [1, 1, 1] and calls == 1


def test_cache_hit_and_viewer_isolation(monkeypatch):
    calls = 0
    async def inner(req):
        nonlocal calls; calls += 1
        return JSONResponse({"code": 0, "data": {"n": calls, "u": req._user}})
    monkeypatch.setattr(item_routes, "_item_list_impl_inner", inner)
    async def run():
        a = await item_routes.item_list_impl(_Req(user="u1"))
        b = await item_routes.item_list_impl(_Req(user="u1"))  # 缓存命中
        c = await item_routes.item_list_impl(_Req(user="u2"))  # 不同 viewer 不串
        return [json.loads(r.body)["data"] for r in (a, b, c)]
    out = asyncio.run(run())
    assert out[0] == out[1] and out[2]["u"] == "u2" and calls == 2


def test_ttl_expiry_refreshes(monkeypatch):
    calls = 0
    async def inner(req):
        nonlocal calls; calls += 1
        return JSONResponse({"code": 0, "data": {"n": calls}})
    monkeypatch.setattr(item_routes, "_item_list_impl_inner", inner)
    monkeypatch.setattr(item_routes, "_ITEM_LIST_TTL_S", 0.01)
    async def run():
        await item_routes.item_list_impl(_Req())
        await asyncio.sleep(0.03)
        r = await item_routes.item_list_impl(_Req())
        return json.loads(r.body)["data"]["n"]
    assert asyncio.run(run()) == 2 and calls == 2


def test_waiter_cancellation_does_not_kill_leader(monkeypatch):
    """等待者断开被取消，不能连带取消 leader 的 future 殃及其他等待者。"""
    calls = 0
    async def inner(req):
        nonlocal calls; calls += 1
        await asyncio.sleep(0.05)
        return JSONResponse({"code": 0, "data": {"n": calls}})
    monkeypatch.setattr(item_routes, "_item_list_impl_inner", inner)
    async def run():
        leader = asyncio.create_task(item_routes.item_list_impl(_Req()))
        await asyncio.sleep(0.01)
        waiter = asyncio.create_task(item_routes.item_list_impl(_Req()))
        survivor = asyncio.create_task(item_routes.item_list_impl(_Req()))
        await asyncio.sleep(0.01)
        waiter.cancel()
        results = await asyncio.gather(leader, waiter, survivor,
                                       return_exceptions=True)
        return results
    leader_r, waiter_r, survivor_r = asyncio.run(run())
    assert isinstance(waiter_r, asyncio.CancelledError)
    assert json.loads(leader_r.body)["data"]["n"] == 1
    assert json.loads(survivor_r.body)["data"]["n"] == 1
    assert calls == 1
