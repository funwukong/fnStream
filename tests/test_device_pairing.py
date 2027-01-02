"""设备配对回归：配对码/限频/撤销/账号隔离/上游注入/非设备零变化。

官方账号库用 tmp SQLite 真建（trimmedia.db/trimactivity.db），
上游用 MockTransport 捕获实际发送的路径/头/body，不 mock 被测链。
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import sqlite3
import sys
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as appmod
import app_middleware
import config as config_mod
import device_pairing as dp
import fnusers as fnusersmod
import vlibs as vlibsmod

ADMIN_GUID = "admin-guid-0001"
CHILD_GUID = "child-guid-0002"
NOTOKEN_GUID = "notoken-guid-0003"
CHILD_TRIM = "child-trim-token-fixture"
ADMIN_TRIM = "admin-trim-token-fixture"


def _make_official_dbs(tmp_path: Path) -> Path:
    db_dir = tmp_path / "official"
    db_dir.mkdir()
    with sqlite3.connect(db_dir / "trimmedia.db") as c:
        c.execute("CREATE TABLE user (guid TEXT, username TEXT, "
                  "is_admin INTEGER, status INTEGER)")
        c.executemany("INSERT INTO user VALUES (?,?,?,?)", [
            (ADMIN_GUID, "管理员", 1, 1),
            (CHILD_GUID, "孩子", 0, 1),
            (NOTOKEN_GUID, "无令牌账号", 0, 1),
            ("gone-guid-0004", "已删账号", 0, 0),
        ])
    with sqlite3.connect(db_dir / "trimactivity.db") as c:
        c.execute("CREATE TABLE user_token (token TEXT, user_guid TEXT, "
                  "status INTEGER, update_time INTEGER)")
        c.executemany("INSERT INTO user_token VALUES (?,?,?,?)", [
            ("child-old-token", CHILD_GUID, 1, 100),
            (CHILD_TRIM, CHILD_GUID, 1, 200),
            ("child-revoked-token", CHILD_GUID, 0, 300),
            (ADMIN_TRIM, ADMIN_GUID, 1, 200),
        ])
    return db_dir


@pytest.fixture()
def env(tmp_path, monkeypatch):
    db_dir = _make_official_dbs(tmp_path)
    monkeypatch.setattr(fnusersmod, "_DB_CANDIDATES", [str(db_dir)])
    fnusersmod._cache.clear()
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    monkeypatch.setenv("FNM_STATE_DIR", str(state_dir))
    dp._reset_for_test()
    # 子账号只允许电影榜：成人库/剧集榜都应被既有 ACL 挡住。
    cfg = config_mod.config._cfg
    monkeypatch.setitem(cfg, "lib_acl", {CHILD_GUID: ["chart:movie"]})
    monkeypatch.setitem(cfg, "extension_enabled", True)
    monkeypatch.setitem(cfg, "acl_default_visible", True)
    appmod._MEDIADB_LIST_CACHE.clear()

    captured: list[httpx.Request] = []

    class _BytesStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b"video-"
            yield b"bytes"

        async def aclose(self):
            return None

    def upstream(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        path = request.url.path
        if path == "/v/api/v1/mediadb/list":
            if not request.headers.get("authorization"):
                return httpx.Response(
                    200, json={"code": -1, "msg": "unauthorized",
                               "data": None})
            return httpx.Response(200, json={"code": 0, "msg": "", "data": [
                {"guid": "local-db", "name": "本地库"}]})
        if path.startswith("/v/media/"):
            return httpx.Response(200, stream=_BytesStream(),
                                  headers={"content-type": "video/mp4",
                                           "content-length": "11"})
        return httpx.Response(200, json={"code": 0, "msg": "",
                                         "data": {"path": path}})

    up = httpx.AsyncClient(transport=httpx.MockTransport(upstream))
    monkeypatch.setattr(appmod, "up_client", lambda request: up)
    monkeypatch.setattr(appmod, "charts_enabled", lambda: True)
    monkeypatch.setattr(appmod, "catalog_enabled", lambda: False)
    monkeypatch.setattr(appmod, "standalone_sources_active", lambda: [])
    monkeypatch.setattr(appmod, "chart_cache",
                        SimpleNamespace(items=lambda cat: []))
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=appmod.app),
        base_url="http://fnmedia.test")
    yield SimpleNamespace(client=client, captured=captured,
                          db_dir=db_dir, state_dir=state_dir)
    dp._reset_for_test()
    fnusersmod._cache.clear()
    appmod._MEDIADB_LIST_CACHE.clear()


def _admin_headers() -> dict:
    return {"x-fnmedia-admin-token":
            config_mod.config.read("admin_token")}


async def _pair_via_http(env, account_guid=CHILD_GUID,
                         device_name="测试手机") -> str:
    r = await env.client.post(
        "/v/api/ext/device/code", headers=_admin_headers(),
        json={"account_guid": account_guid})
    assert r.status_code == 200, r.text
    assert r.json()["code"] == 0, r.text
    code = r.json()["data"]["code"]
    assert len(code) == 8
    assert not set(code) & set("IO01")
    assert r.json()["data"]["expires_in"] == 300
    # 配对无管理令牌
    r = await env.client.post(
        "/v/api/ext/device/pair",
        json={"code": code, "device_name": device_name})
    assert r.status_code == 200, r.text
    assert r.json()["code"] == 0, r.text
    return r.json()["data"]["device_token"]


def _device_headers(token: str) -> dict:
    return {"X-FnStream-Device-Token": token}


# ---------- 配对码生命周期 ----------

def test_pair_success_replay_and_store_hash_only(env):
    code, expires = dp.generate_code(CHILD_GUID)
    assert expires == 300 and len(code) == 8
    data = dp.pair(code.lower(), "  我的手机  ", "1.2.3.4")
    assert data["account_name"] == "孩子"
    assert data["is_admin"] is False
    token = data["device_token"]
    assert dp.authenticate(token)["account"]["guid"] == CHILD_GUID
    with pytest.raises(dp.PairError):
        dp.pair(code, "重放设备", "1.2.3.4")
    raw = (env.state_dir / "device_pairing.json").read_text(
        encoding="utf-8")
    assert token not in raw and code not in raw
    assert dp._hash(token) in raw
    mode = os.stat(env.state_dir / "device_pairing.json").st_mode & 0o777
    assert mode == 0o600
    devices = dp.list_devices()
    assert devices[0]["name"] == "我的手机"
    assert devices[0]["account_name"] == "孩子"
    assert "token_hash" not in devices[0]


def test_code_expiry_and_new_code_invalidates_old(env):
    old, _ = dp.generate_code(CHILD_GUID, now=1000.0)
    new, _ = dp.generate_code(CHILD_GUID, now=1001.0)
    with pytest.raises(dp.PairError):
        dp.pair(old, "手机", "1.1.1.1", now=1002.0)
    with pytest.raises(dp.PairError):
        dp.pair(new, "手机", "1.1.1.1", now=1001.0 + 301)
    # 过期/失效不泄露账号信息
    try:
        dp.pair("ZZZZZZZZ", "手机", "1.1.1.2", now=1002.0)
    except dp.PairError as exc:
        assert "孩子" not in str(exc) and CHILD_GUID not in str(exc)


def test_wrong_code_ip_lockout_and_code_guess_cap(env):
    code, _ = dp.generate_code(CHILD_GUID)
    for _ in range(dp.IP_MAX_FAILURES):
        with pytest.raises(dp.PairError):
            dp.pair("AAAAAAAA", "手机", "9.9.9.9")
    # 同 IP 锁定：正确码也拒绝
    with pytest.raises(dp.PairError) as locked:
        dp.pair(code, "手机", "9.9.9.9")
    assert "稍后再试" in str(locked.value)
    # 换 IP 正确码仍可用（猜测未达作废上限）
    assert dp.pair(code, "手机", "8.8.8.8")["account_name"] == "孩子"

    code2, _ = dp.generate_code(ADMIN_GUID)
    for i in range(dp.CODE_MAX_GUESSES):
        with pytest.raises(dp.PairError):
            dp.pair("BBBBBBBB", "手机", f"7.7.7.{i}")
    # 码被猜多次即作废：正确码也失效
    with pytest.raises(dp.PairError):
        dp.pair(code2, "手机", "6.6.6.6")


def test_generate_code_unknown_or_deleted_account(env):
    assert dp.generate_code("gone-guid-0004") is None
    assert dp.generate_code("no-such-guid") is None
    assert dp.generate_code("") is None
    accounts = dp.list_accounts()
    assert {a["guid"] for a in accounts} == {
        ADMIN_GUID, CHILD_GUID, NOTOKEN_GUID}


def test_revoke_and_account_status_recheck(env):
    code, _ = dp.generate_code(CHILD_GUID)
    token = dp.pair(code, "手机", "1.2.3.4")["device_token"]
    device_id = dp.list_devices()[0]["id"]
    assert dp.revoke(device_id) is True
    assert dp.authenticate(token) is None
    assert dp.revoke(device_id) is True  # 已撤销幂等
    assert dp.revoke("missing") is False

    code, _ = dp.generate_code(CHILD_GUID)
    token2 = dp.pair(code, "平板", "1.2.3.4")["device_token"]
    # is_admin 以官方库现状为准
    with sqlite3.connect(env.db_dir / "trimmedia.db") as c:
        c.execute("UPDATE user SET is_admin=1 WHERE guid=?", (CHILD_GUID,))
    assert dp.authenticate(token2)["account"]["is_admin"] is True
    # 账号停用即拒绝
    with sqlite3.connect(env.db_dir / "trimmedia.db") as c:
        c.execute("UPDATE user SET status=0 WHERE guid=?", (CHILD_GUID,))
    assert dp.authenticate(token2) is None


def test_latest_trim_token_real_db(env):
    assert fnusersmod.latest_trim_token(CHILD_GUID) == CHILD_TRIM
    assert fnusersmod.latest_trim_token(NOTOKEN_GUID) == ""
    assert fnusersmod.latest_trim_token("") == ""


def test_fnusers_resolve_prefers_device_account(env):
    request = SimpleNamespace(
        headers={"authorization": ADMIN_TRIM},
        state=SimpleNamespace(device_account={
            "known": True, "guid": CHILD_GUID, "name": "孩子",
            "is_admin": False}))
    # 客户端自带管理员 trim token 也不能冒充：设备绑定账号优先
    assert fnusersmod.resolve(request)["guid"] == CHILD_GUID
    assert fnusersmod.resolve_cached(request)["guid"] == CHILD_GUID


# ---------- HTTP 全链 ----------

async def _test_admin_endpoints_require_token_impl(env):
    for method, path, body in (
            ("GET", "/v/api/ext/device/accounts", None),
            ("GET", "/v/api/ext/device/devices", None),
            ("POST", "/v/api/ext/device/code",
             {"account_guid": CHILD_GUID}),
            ("POST", "/v/api/ext/device/revoke", {"device_id": "x"})):
        r = await env.client.request(method, path, json=body)
        assert r.status_code == 401, (method, path, r.text)
        r = await env.client.request(
            method, path, json=body,
            headers={"x-fnmedia-admin-token": "wrong-token"})
        assert r.status_code == 401, (method, path, r.text)
    r = await env.client.get("/v/api/ext/device/accounts",
                             headers=_admin_headers())
    assert r.json()["code"] == 0
    assert {a["guid"] for a in r.json()["data"]["accounts"]} == {
        ADMIN_GUID, CHILD_GUID, NOTOKEN_GUID}
    r = await env.client.post(
        "/v/api/ext/device/code", headers=_admin_headers(),
        json={"account_guid": "gone-guid-0004"})
    assert r.json()["code"] != 0


async def _test_device_mediadb_isolation_and_detail_impl(env):
    child_token = await _pair_via_http(env, CHILD_GUID)
    admin_token = await _pair_via_http(env, ADMIN_GUID)
    movie_guid = appmod.CHART_LIB_GUIDS["movie"]
    tv_guid = appmod.CHART_LIB_GUIDS["tv"]

    r = await env.client.get(
        "/v/api/ext/device/api/v1/mediadb/list",
        headers=_device_headers(child_token))
    assert r.status_code == 200, r.text
    assert r.json()["code"] == 0
    child_guids = {row["guid"] for row in r.json()["data"]}
    assert "local-db" in child_guids
    assert movie_guid in child_guids
    assert tv_guid not in child_guids  # 子账号 ACL 外的库不可见

    r = await env.client.get(
        "/v/api/ext/device/api/v1/mediadb/list",
        headers=_device_headers(admin_token))
    admin_guids = {row["guid"] for row in r.json()["data"]}
    assert movie_guid in admin_guids and tv_guid in admin_guids

    # 详情走既有路由
    r = await env.client.get(
        f"/v/api/ext/device/api/v1/mdb/{movie_guid}",
        headers=_device_headers(child_token))
    assert r.status_code == 200, r.text
    assert r.json()["code"] == 0
    assert r.json()["data"]["guid"] == movie_guid

    # 成人库判定注入：子账号 account_can_see 成人分类为 False
    auth = dp.authenticate(child_token)
    assert vlibsmod.account_can_see(
        auth["account"], "catalog:adult") is False
    assert vlibsmod.account_can_see(
        auth["account"], "chart:movie") is True


async def _test_device_prefix_rejects_missing_forged_revoked_impl(env):
    for headers in ({}, _device_headers("forged-token")):
        r = await env.client.get(
            "/v/api/ext/device/api/v1/mediadb/list", headers=headers)
        assert r.status_code == 401
        assert r.json()["code"] == 401
        r = await env.client.get(
            "/v/api/ext/device/media/online/x/preset.m3u8",
            headers=headers)
        assert r.status_code == 401
    # 未知 device 子路径 404 且不透传上游
    before = len(env.captured)
    r = await env.client.get("/v/api/ext/device/unknown",
                             headers=_device_headers("forged"))
    assert r.status_code == 404
    assert len(env.captured) == before
    # 路径穿越拒绝
    token = await _pair_via_http(env)
    r = await env.client.get(
        "/v/api/ext/device/api/v1/../../ext/device/devices",
        headers=_device_headers(token))
    assert r.status_code in (400, 404, 401)
    # 撤销后立即拒绝
    devices = (await env.client.get(
        "/v/api/ext/device/devices",
        headers=_admin_headers())).json()["data"]["devices"]
    r = await env.client.post(
        "/v/api/ext/device/revoke", headers=_admin_headers(),
        json={"device_id": devices[0]["id"]})
    assert r.json()["code"] == 0
    r = await env.client.get(
        "/v/api/ext/device/api/v1/mediadb/list",
        headers=_device_headers(token))
    assert r.status_code == 401


async def _test_upstream_injection_get_and_post_impl(env):
    token = await _pair_via_http(env, CHILD_GUID)
    headers = {**_device_headers(token),
               "Authorization": "Bearer evil-admin-token",
               "Cookie": "Trim-MC-token=evil; session=evil",
               "authx": "evil-signature",
               "Trim-MC-token": "evil"}
    env.captured.clear()
    r = await env.client.get(
        "/v/api/ext/device/api/v1/mediadb/list?type=Movie&page=1",
        headers=headers)
    assert r.status_code == 200, r.text
    up = env.captured[-1]
    assert up.url.path == "/v/api/v1/mediadb/list"
    # GET 签名 query 与实际发送一致（canonical 排序）
    assert up.url.query.decode() == "page=1&type=Movie"
    assert up.headers["authorization"] == CHILD_TRIM
    assert up.headers["trim-mc-token"] == CHILD_TRIM
    assert "mode=relay" in up.headers["cookie"]
    assert CHILD_TRIM in up.headers["cookie"]
    assert "evil" not in str(up.headers)
    assert token not in str(up.headers)
    assert re.fullmatch(
        r"nonce=\d{6}&timestamp=\d+&sign=[0-9a-f]{32}",
        up.headers["authx"])

    env.captured.clear()
    payload = {"guid": "local-db", "b": 1}
    r = await env.client.post(
        "/v/api/ext/device/api/v1/user/getData",
        headers=headers, json=payload)
    assert r.status_code == 200, r.text
    up = env.captured[-1]
    assert up.url.path == "/v/api/v1/user/getData"
    # POST 签名 body 与实际发送 body 逐字节一致
    assert up.content == json.dumps(payload).encode("utf-8")
    assert up.headers["content-type"] == "application/json"
    assert up.headers["authorization"] == CHILD_TRIM
    assert token not in str(up.headers)
    assert re.fullmatch(
        r"nonce=\d{6}&timestamp=\d+&sign=[0-9a-f]{32}",
        up.headers["authx"])


async def _test_upstream_media_prefix_streaming_impl(env):
    token = await _pair_via_http(env, CHILD_GUID)
    env.captured.clear()
    async with env.client.stream(
            "GET", "/v/api/ext/device/media/local/movie.mp4",
            headers={**_device_headers(token),
                     "Range": "bytes=0-3"}) as r:
        assert r.status_code == 200
        content = await r.aread()
    assert content == b"video-bytes"
    up = env.captured[-1]
    assert up.url.path == "/v/media/local/movie.mp4"
    assert up.headers["range"] == "bytes=0-3"
    assert up.headers["authorization"] == CHILD_TRIM
    assert "authx" in up.headers
    assert token not in str(up.headers)
    # 直调流式透传：设备身份注入 + 字节完整
    from starlette.requests import Request as _Request
    async def _empty_receive():
        return {"type": "http.request", "body": b"",
                "more_body": False}
    scope = {"type": "http", "method": "GET",
             "path": "/v/media/local/movie.mp4", "query_string": b"",
             "headers": [(b"range", b"bytes=0-3"),
                         (b"x-fnstream-device-token",
                          token.encode())],
             "client": ("127.0.0.1", 1234), "server": ("t", 80),
             "scheme": "http", "http_version": "1.1", "state": {},
             "app": appmod.app,
             "receive": _empty_receive}
    req = _Request(scope, _empty_receive)
    req.state.device_account = {
        "known": True, "guid": CHILD_GUID, "name": "孩子",
        "is_admin": False}
    req.state.is_device_request = True
    resp = await app_middleware.forward_upstream_streaming(req)
    assert resp.status_code == 200, getattr(resp, "body", b"")
    chunks = [chunk async for chunk in resp.body_iterator]
    assert b"".join(chunks) == b"video-bytes"
    up = env.captured[-1]
    assert up.headers["authorization"] == CHILD_TRIM
    assert token not in str(up.headers)


async def _test_no_trim_token_virtual_libs_still_served_impl(env):
    token = await _pair_via_http(env, NOTOKEN_GUID)
    env.captured.clear()
    r = await env.client.get(
        "/v/api/ext/device/api/v1/mediadb/list",
        headers=_device_headers(token))
    assert r.status_code == 200, r.text
    # 上游因无 trim token 回鉴权失败，虚拟库仍兜底出卡
    assert r.json()["code"] == 0
    guids = {row["guid"] for row in r.json()["data"]}
    assert appmod.CHART_LIB_GUIDS["movie"] in guids
    assert "local-db" not in guids
    up = env.captured[-1]
    assert "authorization" not in up.headers
    assert up.headers["cookie"] == "mode=relay"
    assert "authx" in up.headers


async def _test_non_device_request_unchanged_impl(env):
    env.captured.clear()
    r = await env.client.get(
        "/v/api/v1/mediadb/list?type=Movie&page=1",
        headers={"Authorization": "fixture-session",
                 "authx": "fixture-signature",
                 "Cookie": "Trim-MC-token=fixture; mode=web",
                 "X-FnStream-Device-Token": "must-not-leak"})
    assert r.status_code == 200, r.text
    up = env.captured[-1]
    assert up.url.path == "/v/api/v1/mediadb/list"
    assert up.url.query.decode() == "type=Movie&page=1"  # 不重排不重签
    assert up.headers["authorization"] == "fixture-session"
    assert up.headers["authx"] == "fixture-signature"
    assert up.headers["cookie"] == "Trim-MC-token=fixture; mode=web"
    assert "x-fnstream-device-token" not in up.headers
    assert "must-not-leak" not in str(up.headers)


def test_admin_page_device_card_present():
    html = (Path(__file__).resolve().parents[1]
            / "proxy" / "assets" / "admin.html").read_text(
                encoding="utf-8")
    for marker in ("设备配对", 'id="deviceAccount"',
                   'id="deviceCodeBtn"', 'id="deviceCodeText"',
                   'id="deviceCodeCountdown"', 'id="deviceList"',
                   "loadDevicePairing", "generateDeviceCode",
                   "revokeDevice", "/v/api/ext/device/accounts",
                   "/v/api/ext/device/code",
                   "/v/api/ext/device/devices",
                   "/v/api/ext/device/revoke"):
        assert marker in html, marker


# 仓库无 pytest-asyncio：异步用例以 asyncio.run 同步包装

def test_admin_endpoints_require_token(env):
    asyncio.run(_test_admin_endpoints_require_token_impl(env))

def test_device_mediadb_isolation_and_detail(env):
    asyncio.run(_test_device_mediadb_isolation_and_detail_impl(env))

def test_device_prefix_rejects_missing_forged_revoked(env):
    asyncio.run(_test_device_prefix_rejects_missing_forged_revoked_impl(env))

def test_upstream_injection_get_and_post(env):
    asyncio.run(_test_upstream_injection_get_and_post_impl(env))

def test_upstream_media_prefix_streaming(env):
    asyncio.run(_test_upstream_media_prefix_streaming_impl(env))

def test_no_trim_token_virtual_libs_still_served(env):
    asyncio.run(_test_no_trim_token_virtual_libs_still_served_impl(env))

def test_non_device_request_unchanged(env):
    asyncio.run(_test_non_device_request_unchanged_impl(env))


async def _test_device_token_cannot_admin_and_adult_denied_impl(env):
    token = await _pair_via_http(env, CHILD_GUID)
    # 设备令牌不是管理令牌：管理端点一律 401
    for method, path, body in (
            ("GET", "/v/api/ext/device/accounts", None),
            ("GET", "/v/api/ext/device/devices", None),
            ("POST", "/v/api/ext/device/code",
             {"account_guid": ADMIN_GUID}),
            ("POST", "/v/api/ext/device/revoke", {"device_id": "x"})):
        r = await env.client.request(
            method, path, json=body, headers=_device_headers(token))
        assert r.status_code == 401, (method, path, r.text)
    # 成人库 guid 直达被既有 ACL 拒绝（子账号未授权）
    adult_guid = appmod.CATALOG_GUID_CAT and [
        g for g, c in appmod.CATALOG_GUID_CAT.items() if c == "adult"][0]
    r = await env.client.get(
        f"/v/api/ext/device/api/v1/mdb/{adult_guid}",
        headers=_device_headers(token))
    assert r.json()["code"] != 0, r.text
    # 畸形配对 body 不 500、不泄露
    for payload in ({"code": {"x": 1}, "device_name": ["a"]},
                    {"code": None}, {"code": "A" * 5000}):
        r = await env.client.post("/v/api/ext/device/pair", json=payload)
        assert r.status_code == 200, r.text
        assert r.json()["code"] != 0
    r = await env.client.post(
        "/v/api/ext/device/pair", content=b"x" * (128 * 1024),
        headers={"content-type": "application/json"})
    assert r.status_code == 200, r.text
    assert r.json()["code"] != 0


def test_device_token_cannot_admin_and_adult_denied(env):
    asyncio.run(_test_device_token_cannot_admin_and_adult_denied_impl(env))


async def _test_ordinary_path_device_token_fallback_impl(env):
    """HLS 绝对路径分片兜底：普通 /v/media/*、/v/api/v1/* 带有效
    设备令牌头注入绑定账号+上游注入；伪造/撤销不注入不拒绝。"""
    token = await _pair_via_http(env, CHILD_GUID)
    # 普通媒体路径（清单内同主机绝对路径形态）：流式上游注入
    env.captured.clear()
    async with env.client.stream(
            "GET", "/v/media/local/movie.mp4",
            headers={**_device_headers(token),
                     "Authorization": "Bearer evil",
                     "authx": "evil-signature",
                     "Range": "bytes=0-3"}) as r:
        assert r.status_code == 200
        content = await r.aread()
    assert content == b"video-bytes"
    up = env.captured[-1]
    assert up.url.path == "/v/media/local/movie.mp4"
    assert up.headers["authorization"] == CHILD_TRIM
    assert up.headers["trim-mc-token"] == CHILD_TRIM
    assert "mode=relay" in up.headers["cookie"]
    assert "evil" not in str(up.headers)
    assert token not in str(up.headers)
    assert re.fullmatch(
        r"nonce=\d{6}&timestamp=\d+&sign=[0-9a-f]{32}",
        up.headers["authx"])
    # 普通 API 路径：账号隔离同样生效（子账号看不到剧集榜）
    r = await env.client.get("/v/api/v1/mediadb/list",
                             headers=_device_headers(token))
    assert r.status_code == 200, r.text
    guids = {row["guid"] for row in r.json()["data"]}
    assert appmod.CHART_LIB_GUIDS["movie"] in guids
    assert appmod.CHART_LIB_GUIDS["tv"] not in guids
    # 伪造令牌：不拒绝、不注入，官方身份头原样透传
    env.captured.clear()
    r = await env.client.get(
        "/v/api/v1/mediadb/list",
        headers={"X-FnStream-Device-Token": "forged-token",
                 "Authorization": "fixture-session",
                 "authx": "fixture-signature",
                 "Cookie": "Trim-MC-token=fixture; mode=web"})
    assert r.status_code == 200, r.text
    up = env.captured[-1]
    assert up.headers["authorization"] == "fixture-session"
    assert up.headers["authx"] == "fixture-signature"
    assert up.headers["cookie"] == "Trim-MC-token=fixture; mode=web"
    assert "forged-token" not in str(up.headers)
    # 撤销后普通路径同样不注入不拒绝（上游无注入身份）
    devices = (await env.client.get(
        "/v/api/ext/device/devices",
        headers=_admin_headers())).json()["data"]["devices"]
    r = await env.client.post(
        "/v/api/ext/device/revoke", headers=_admin_headers(),
        json={"device_id": devices[0]["id"]})
    assert r.json()["code"] == 0
    env.captured.clear()
    async with env.client.stream(
            "GET", "/v/media/local/movie.mp4",
            headers=_device_headers(token)) as r:
        assert r.status_code == 200
        await r.aread()
    up = env.captured[-1]
    assert "authorization" not in up.headers
    assert "authx" not in up.headers
    assert token not in str(up.headers)


def test_ordinary_path_device_token_fallback(env):
    asyncio.run(_test_ordinary_path_device_token_fallback_impl(env))


# ---------- 海报设备前缀 + mediadb 上游预算（海报转圈/连接慢修复） ----------

async def _test_device_poster_prefix_impl(env):
    """修 bug「海报图一直在转」：在线海报 /online/<tok>.jpg 不在
    /v 下，设备模式改走 /v/api/ext/device/online/... 必须带有效
    设备令牌才出图字节，伪造/撤销 401，不放宽无令牌可取。"""
    import inject as injectmod
    import poster_placeholder
    token = await _pair_via_http(env)
    poster_path = injectmod._poster(
        poster_placeholder.placeholder_ref("测试片", "电影", "2024"))
    assert poster_path.startswith("/online/")
    device_path = "/v/api/ext/device" + poster_path
    r = await env.client.get(device_path, headers=_device_headers(token))
    assert r.status_code == 200, r.text
    assert r.headers["content-type"].startswith("image/")
    assert len(r.content) > 100
    assert r.content[:2] in (b"\xff\xd8", b"\x89P")  # 真实图片字节
    for headers in ({}, _device_headers("forged-token")):
        r = await env.client.get(device_path, headers=headers)
        assert r.status_code == 401
    # 路径穿越拒绝
    r = await env.client.get(
        "/v/api/ext/device/online/%2e%2e/api/v1/mediadb/list",
        headers=_device_headers(token))
    assert r.status_code in (400, 404, 401)
    # 撤销后海报同样立即拒绝
    device_id = dp.list_devices()[0]["id"]
    assert dp.revoke(device_id) is True
    r = await env.client.get(device_path, headers=_device_headers(token))
    assert r.status_code == 401


def test_device_poster_prefix(env):
    asyncio.run(_test_device_poster_prefix_impl(env))


async def _test_mediadb_upstream_budget_stale_impl(env, monkeypatch):
    """修 bug「mediadb/list 间歇 8 秒超时」：官方上游慢时
    3s 预算内先回陈旧本地库+虚拟库，不挂到客户端超时；
    同账号并发只打一次上游（单飞）。"""
    import mediadb_list as mdbmod
    token = await _pair_via_http(env)
    # 先成功一次填充陈旧缓存
    r = await env.client.get(
        "/v/api/ext/device/api/v1/mediadb/list",
        headers=_device_headers(token))
    assert r.status_code == 200
    assert "local-db" in {row["guid"] for row in r.json()["data"]}

    calls = {"n": 0}
    real_forward = appmod.forward_upstream

    async def slow_forward(request):
        calls["n"] += 1
        await asyncio.sleep(10)
        return await real_forward(request)

    monkeypatch.setattr(appmod, "forward_upstream", slow_forward)
    monkeypatch.setattr(mdbmod, "_MEDIADB_UPSTREAM_BUDGET_S", 0.3)
    import time as _time
    started = _time.monotonic()
    results = await asyncio.gather(*[
        env.client.get("/v/api/ext/device/api/v1/mediadb/list",
                       headers=_device_headers(token))
        for _ in range(5)])
    elapsed = _time.monotonic() - started
    assert elapsed < 3.0, elapsed  # 不等慢上游 10s
    for r in results:
        assert r.status_code == 200, r.text
        guids = {row["guid"] for row in r.json()["data"]}
        assert "local-db" in guids  # 陈旧本地库仍在
        assert appmod.CHART_LIB_GUIDS["movie"] in guids
    assert calls["n"] == 1  # 同账号并发单飞
    diag = mdbmod.mediadb_diag()
    assert diag["upstream_timeout"] >= 1
    assert diag["upstream_stale_hit"] >= 1


def test_mediadb_upstream_budget_stale(env, monkeypatch):
    asyncio.run(_test_mediadb_upstream_budget_stale_impl(env, monkeypatch))


