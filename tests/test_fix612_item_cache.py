"""第 6/9 项回归：item/list 分级 TTL + SWR 刷新失败冷却；
缓存键指纹化（sources 按 revision 复用、client 语义字段、JSON
规范化、blocked/marks 版本入键、viewer scope 防串 ACL）；
mediadb/list 键同样 sources 指纹复用 + blocked 入键。
"""
import asyncio
import json
import time

import pytest
from fastapi.responses import JSONResponse

import app as appmod
import client as clientmod
import item_routes
import mediadb_list


class _Req:
    def __init__(self, body=b'{"ancestor_guid":"g1","page":1}',
                 user="u1", known=True, is_admin=False, method="POST",
                 query="", client="web"):
        self.method = method
        self._body = body
        self._user = user
        self._known = known
        self._is_admin = is_admin
        self._client = client
        self.headers = {}
        self.query_params = {}

        class U:
            pass
        self.url = U()
        self.url.query = query

    async def body(self):
        return self._body

    async def is_disconnected(self):
        return False


def _clear_all():
    item_routes._ITEM_LIST_CACHE.clear()
    item_routes._ITEM_LIST_INFLIGHT.clear()
    item_routes._ITEM_LIST_WAITERS.clear()
    item_routes._ITEM_LIST_REFRESH_FAIL.clear()
    item_routes._SOURCES_FP_CACHE = None
    item_routes._BLOCKED_FP_CACHE = None
    mediadb_list._MEDIADB_SOURCES_FP_CACHE = None
    mediadb_list._MEDIADB_BLOCKED_FP_CACHE = None


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    _clear_all()
    monkeypatch.setattr(item_routes, "_client_of", lambda r: r._client)
    import viewer_acl
    monkeypatch.setattr(
        viewer_acl, "_viewer_ctx",
        lambda r: type("C", (), {"user": {
            "known": r._known, "guid": r._user,
            "is_admin": r._is_admin}})())
    # blocked 默认空集：隔离真实健康表/源扫描，专项用例再覆盖
    monkeypatch.setattr(item_routes.catalogmod, "blocked_source_ids",
                        lambda: set())
    yield
    _clear_all()


def _run(coro):
    return asyncio.run(coro)


# ---------- 第 6 项：分级 TTL ----------

def test_ttl_constants():
    assert item_routes._ITEM_LIST_TTL_S == 120.0
    assert 10.0 <= item_routes._ITEM_LIST_EMPTY_TTL_S <= 15.0
    assert item_routes._ITEM_LIST_ERROR_TTL_S <= 5.0
    assert 30.0 <= item_routes._ITEM_LIST_REFRESH_FAIL_COOLDOWN_S <= 60.0


def test_classify_normal_empty_error():
    c = item_routes._item_list_classify
    assert c(200, b'{"code":0,"data":{"list":[{"guid":"a"}],"total":1}}') \
        == ("normal", True)
    # 无 list 字段的正常 data 不误判为空
    assert c(200, b'{"code":0,"data":{"n":1}}') == ("normal", True)
    assert c(200, b'{"code":0,"data":{"list":[],"total":0}}') \
        == ("empty", True)
    assert c(200, b'{"code":0,"data":null}') == ("empty", True)
    assert c(200, b'{"code":-6,"data":null}') == ("error", True)
    assert c(504, b'{"code":-1,"data":null}') == ("error", True)
    # 非 JSON / 空 body 不缓存
    assert c(200, b'<html>oops</html>') == ("error", False)
    assert c(200, b'') == ("error", False)


def test_empty_result_short_ttl(monkeypatch):
    calls = 0

    async def inner(req):
        nonlocal calls
        calls += 1
        rows = [] if calls == 1 else [{"guid": "a"}]
        return JSONResponse({"code": 0, "data": {
            "list": rows, "total": len(rows)}})

    monkeypatch.setattr(item_routes, "_item_list_impl_inner", inner)
    monkeypatch.setattr(item_routes, "_ITEM_LIST_EMPTY_TTL_S", 0.05)

    async def run():
        r1 = await item_routes.item_list_impl(_Req())
        r2 = await item_routes.item_list_impl(_Req())  # 空结果短缓存命中
        await asyncio.sleep(0.08)  # 过空 TTL，不等正常 120s
        r3 = await item_routes.item_list_impl(_Req())
        return [json.loads(r.body)["data"]["total"] for r in (r1, r2, r3)]

    assert _run(run()) == [0, 0, 1]
    assert calls == 2


def test_error_result_short_ttl_and_status(monkeypatch):
    calls = 0

    async def inner(req):
        nonlocal calls
        calls += 1
        if calls == 1:
            return JSONResponse({"code": -1, "msg": "timeout",
                                 "data": None}, status_code=504)
        return JSONResponse({"code": 0, "data": {
            "list": [{"guid": "a"}], "total": 1}})

    monkeypatch.setattr(item_routes, "_item_list_impl_inner", inner)
    monkeypatch.setattr(item_routes, "_ITEM_LIST_ERROR_TTL_S", 0.05)

    async def run():
        r1 = await item_routes.item_list_impl(_Req())
        r2 = await item_routes.item_list_impl(_Req())  # 错误短缓存命中
        await asyncio.sleep(0.08)
        r3 = await item_routes.item_list_impl(_Req())
        return [(r.status_code, json.loads(r.body)["code"])
                for r in (r1, r2, r3)]

    assert _run(run()) == [(504, -1), (504, -1), (200, 0)]
    assert calls == 2


def _swr_scenario(monkeypatch, refresh_outcome):
    """正常结果过期进 SWR，刷新 outcome 后再请求：应回旧结果且
    冷却内不重复刷新；冷却拨过后刷新成功换新。"""
    calls = 0

    async def inner(req):
        nonlocal calls
        calls += 1
        if calls == 1:
            return JSONResponse({"code": 0, "data": {
                "list": [{"guid": "old"}], "total": 1}})
        if calls == 2:
            if refresh_outcome == "error":
                return JSONResponse({"code": -1, "data": None},
                                    status_code=502)
            if refresh_outcome == "empty":
                return JSONResponse({"code": 0, "data": {
                    "list": [], "total": 0}})
            raise RuntimeError("source down")
        return JSONResponse({"code": 0, "data": {
            "list": [{"guid": "new"}], "total": 1}})

    monkeypatch.setattr(item_routes, "_item_list_impl_inner", inner)
    monkeypatch.setattr(item_routes, "_ITEM_LIST_TTL_S", 0.2)

    async def run():
        r1 = await item_routes.item_list_impl(_Req())
        await asyncio.sleep(0.25)  # 过新鲜期、stale 窗口内
        r2 = await item_routes.item_list_impl(_Req())  # SWR 回旧+后台刷新
        await asyncio.sleep(0.05)  # 刷新失败完成
        r3 = await item_routes.item_list_impl(_Req())  # 冷却内只回旧
        calls_after_cooling = calls
        # 拨过失败冷却（不真等 45s）
        for k in list(item_routes._ITEM_LIST_REFRESH_FAIL):
            item_routes._ITEM_LIST_REFRESH_FAIL[k] -= 100.0
        r4 = await item_routes.item_list_impl(_Req())  # 回旧+再刷新
        await asyncio.sleep(0.05)
        r5 = await item_routes.item_list_impl(_Req())  # 新结果
        guids = [json.loads(r.body)["data"]["list"][0]["guid"]
                 for r in (r1, r2, r3, r4, r5)]
        return guids, calls_after_cooling

    guids, calls_after_cooling = _run(run())
    assert guids == ["old", "old", "old", "old", "new"]
    assert calls_after_cooling == 2  # 冷却内没有连续打源
    assert calls == 3


def test_swr_refresh_error_cooldown_keeps_old(monkeypatch):
    _swr_scenario(monkeypatch, "error")


def test_swr_refresh_empty_cooldown_keeps_old(monkeypatch):
    _swr_scenario(monkeypatch, "empty")


def test_swr_refresh_exception_cooldown_keeps_old(monkeypatch):
    _swr_scenario(monkeypatch, "raise")


# ---------- 第 9 项：item/list 缓存键 ----------

def test_key_json_and_query_canonicalization():
    k1 = item_routes._item_list_key(
        _Req(body=b'{"ancestor_guid":"g1","page":1}'),
        b'{"ancestor_guid":"g1","page":1}')
    k2 = item_routes._item_list_key(
        _Req(body=b'{ "page" : 1, "ancestor_guid" : "g1" }'),
        b'{ "page" : 1, "ancestor_guid" : "g1" }')
    assert k1 == k2  # 键序/空白差异同键
    k3 = item_routes._item_list_key(
        _Req(body=b'{"ancestor_guid":"g1","page":2}'),
        b'{"ancestor_guid":"g1","page":2}')
    assert k3 != k1  # 参数不同不同键
    g1 = item_routes._item_list_key(
        _Req(method="GET", query="page=1&ancestor_guid=g1"),
        b"page=1&ancestor_guid=g1")
    g2 = item_routes._item_list_key(
        _Req(method="GET", query="ancestor_guid=g1&page=1"),
        b"ancestor_guid=g1&page=1")
    assert g1 == g2  # query 顺序差异同键
    assert g1 != k1  # method 不同不同键


def test_key_client_semantic_fields_only():
    tv_a = clientmod.Client(clientmod.TV, "1.4.2 (com.trim.tv) okHttp/4.9",
                            is_tv=True, strict_card=True)
    tv_b = clientmod.Client(clientmod.TV, "9.9.9 (com.trim.tv) okHttp/5.0",
                            is_tv=True, strict_card=True)
    web = clientmod.Client(clientmod.WEB, "Mozilla/5.0", is_web=True)
    body = b'{"ancestor_guid":"g1"}'
    assert item_routes._item_list_key(_Req(client=tv_a), body) == \
        item_routes._item_list_key(_Req(client=tv_b), body)  # UA 版本不入键
    assert item_routes._item_list_key(_Req(client=tv_a), body) != \
        item_routes._item_list_key(_Req(client=web), body)  # 端形态入键


def test_key_viewer_scope_isolation():
    body = b'{"ancestor_guid":"g1"}'
    u1 = item_routes._item_list_key(_Req(user="u1"), body)
    u2 = item_routes._item_list_key(_Req(user="u2"), body)
    admin = item_routes._item_list_key(
        _Req(user="u1", is_admin=True), body)
    unknown_a = item_routes._item_list_key(
        _Req(user="", known=False), body)
    unknown_b = item_routes._item_list_key(
        _Req(user="someone", known=False, is_admin=True), body)
    assert len({u1, u2, admin, unknown_a}) == 4  # 防 ACL 串号
    assert unknown_a == unknown_b  # 未知身份统一一档


class _FakeCfg:
    def __init__(self, rows):
        self.revision = 1
        self.rows = rows
        self.calls = 0

    def all_sources(self):
        self.calls += 1
        return [dict(r) for r in self.rows]


def test_sources_fingerprint_reused_until_revision_changes():
    cfg = _FakeCfg([{"id": "s1", "api": "http://a", "enabled": True}])
    fp1 = item_routes._sources_fingerprint(cfg)
    cfg.rows.append({"id": "s2", "api": "http://b", "enabled": True})
    # revision 不变复用指纹：不扫源（真实写路径必 bump revision）
    assert item_routes._sources_fingerprint(cfg) == fp1
    assert cfg.calls == 1
    cfg.revision += 1
    fp2 = item_routes._sources_fingerprint(cfg)
    assert fp2 != fp1 and cfg.calls == 2
    # 换 config 对象（同 revision）不误用旧指纹
    other = _FakeCfg([{"id": "s9", "api": "http://z", "enabled": False}])
    other.revision = cfg.revision
    assert item_routes._sources_fingerprint(other) != fp2


def test_key_does_not_scan_sources_when_revision_unchanged(monkeypatch):
    calls = 0
    real = appmod.config.all_sources

    def counting():
        nonlocal calls
        calls += 1
        return real()

    monkeypatch.setattr(appmod.config, "all_sources", counting)
    body = b'{"ancestor_guid":"g1"}'
    item_routes._item_list_key(_Req(), body)
    item_routes._item_list_key(_Req(), body)
    assert calls == 1  # 热路径第二次零源扫描
    monkeypatch.setattr(appmod.config, "_rev", appmod.config._rev + 1)
    item_routes._item_list_key(_Req(), body)
    assert calls == 2  # revision 变化重算一次


def test_key_blocked_version(monkeypatch):
    blocked = {"s1"}
    monkeypatch.setattr(item_routes.catalogmod, "blocked_source_ids",
                        lambda: set(blocked))
    body = b'{"ancestor_guid":"g1"}'
    k1 = item_routes._item_list_key(_Req(), body)
    blocked.add("s2")
    # 15s TTL 内复用旧指纹（热路径不扫健康表）
    assert item_routes._item_list_key(_Req(), body) == k1
    ts, fp = item_routes._BLOCKED_FP_CACHE
    item_routes._BLOCKED_FP_CACHE = (ts - 100.0, fp)  # 拨过 TTL
    assert item_routes._item_list_key(_Req(), body) != k1


def test_key_marks_version(monkeypatch, tmp_path):
    state = tmp_path / "marks.json"
    state.write_text('{"users":{}}', encoding="utf-8")
    monkeypatch.setattr(appmod.marksmod, "_STATE", state)
    body = b'{"ancestor_guid":"g1"}'
    k1 = item_routes._item_list_key(_Req(), body)
    # 收藏变更落盘（内容变长）→ 版本变化 → 键变化，星标不冻结
    state.write_text('{"users":{"u1":{"favorites":{"g":{}}}}}',
                     encoding="utf-8")
    assert item_routes._item_list_key(_Req(), body) != k1


# ---------- 第 9 项：mediadb/list 缓存键 ----------

class _FakeMediadbCfg:
    def __init__(self):
        self.revision = 7
        self.values = {}
        self.rows = [{"id": "s1", "name": "源1", "api": "http://a",
                      "enabled": True, "standalone": True}]
        self.source_calls = 0

    def maybe_reload(self):
        pass

    def read_many(self, *keys):
        return tuple(self.values.get(k) for k in keys)

    def all_sources(self):
        self.source_calls += 1
        return [dict(r) for r in self.rows]


def test_mediadb_key_fingerprint_reuse_and_scope(monkeypatch):
    fake = _FakeMediadbCfg()
    monkeypatch.setattr(appmod, "config", fake)
    admin = {"known": True, "guid": "a1", "is_admin": True}
    kid = {"known": True, "guid": "k1", "is_admin": False}
    unknown = {"known": False, "guid": "", "is_admin": False}
    k_admin = mediadb_list._mediadb_list_cache_key(admin)
    # revision 不变：sources 不重扫，键稳定
    assert mediadb_list._mediadb_list_cache_key(admin) == k_admin
    assert fake.source_calls == 1
    # viewer scope 防串 ACL；未知统一一档
    assert mediadb_list._mediadb_list_cache_key(kid) != k_admin
    assert mediadb_list._mediadb_list_cache_key(unknown) == \
        mediadb_list._mediadb_list_cache_key(
            {"known": False, "guid": "x", "is_admin": True})
    # relevant 配置内存改动（不经 save、revision 不变）仍换键
    fake.values["lib_hidden"] = ["chart:movie"]
    assert mediadb_list._mediadb_list_cache_key(admin) != k_admin
    assert fake.source_calls == 1  # 仍未重扫源
    # revision 变化重算 sources 指纹
    fake.revision += 1
    mediadb_list._mediadb_list_cache_key(admin)
    assert fake.source_calls == 2


def test_mediadb_key_blocked_version(monkeypatch):
    fake = _FakeMediadbCfg()
    monkeypatch.setattr(appmod, "config", fake)
    blocked = {"s1"}
    monkeypatch.setattr(mediadb_list.catalogmod, "blocked_source_ids",
                        lambda: set(blocked))
    admin = {"known": True, "guid": "a1", "is_admin": True}
    k1 = mediadb_list._mediadb_list_cache_key(admin)
    blocked.clear()
    assert mediadb_list._mediadb_list_cache_key(admin) == k1  # TTL 内复用
    ts, fp = mediadb_list._MEDIADB_BLOCKED_FP_CACHE
    mediadb_list._MEDIADB_BLOCKED_FP_CACHE = (ts - 100.0, fp)
    assert mediadb_list._mediadb_list_cache_key(admin) != k1
