"""P2 鉴权门测试补齐：admin_common 鉴权门 / GET-POST 差异 /
令牌显示与自定义后不显示 / 限流。

只断言现有行为（令牌 UX 与 P0 安全行为不在本任务改动范围）：
- GET/HEAD/OPTIONS 只读放行（含 config/export 等 GET 端点，现状如此，
  收紧与否是 P0 决策，不在此改）；
- POST/PUT/PATCH/DELETE 须有效令牌（Bearer 或 x-fnmedia-admin-token，
  永不从 query 取），login 与 token/display 两端点豁免写门；
- 会话 cookie 须带 x-fnmedia-ui=1，sec-fetch-site 只拒显式 cross-site
  （缺头/same-site/none 放行，issue #28）；空令牌失败不计限流；
- 安装生成的随机令牌未修改时 display 返回原文，自定义/轮换/直存后
  永久 403 且响应不含令牌；customized 标记缺失时默认按已自定义处理。
配置一律打到 tmp_path，绝不碰仓库真实 state/。
"""
import asyncio
import json
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

import admin_auth
import admin_common
import app as appmod
import config as configmod


def _fresh_env(tmp_path, monkeypatch):
    cfg_state = tmp_path / "config.json"
    monkeypatch.setattr(configmod, "_STATE", cfg_state)
    cfg = configmod.Config()
    monkeypatch.setattr(appmod, "config", cfg)
    monkeypatch.setattr(configmod, "config", cfg)
    monkeypatch.setattr(appmod, "_ADMIN_LOGIN_LIMITER",
                        admin_auth.LoginAttemptLimiter())
    monkeypatch.setattr(appmod, "_schedule_routes_refresh", lambda: None)
    return cfg


def _req(method="POST", path="/v/api/ext/live/clear", headers=None,
         cookies=None, client_host="10.0.0.9"):
    return SimpleNamespace(
        method=method,
        url=SimpleNamespace(path=path, scheme="http"),
        headers={k.lower(): v for k, v in (headers or {}).items()},
        cookies=cookies or {},
        client=SimpleNamespace(host=client_host) if client_host else None,
    )


def _gate(request):
    return asyncio.run(admin_common._require_admin_write(request))


def _denied(request):
    with pytest.raises(admin_common.AdminDenied) as ei:
        _gate(request)
    return ei.value


# ---------------------------------------------------------------- GET/POST 差异

@pytest.mark.parametrize("method", ["GET", "HEAD", "OPTIONS"])
def test_read_methods_pass_without_token(tmp_path, monkeypatch, method):
    _fresh_env(tmp_path, monkeypatch)
    assert _gate(_req(method=method)) is None
    # 即便是写语义路径，GET 也只读放行（现状断言，P0 决策另议）
    assert _gate(_req(method=method,
                      path="/v/api/ext/admin/token/custom")) is None


@pytest.mark.parametrize("method", ["POST", "PUT", "PATCH", "DELETE"])
def test_write_methods_require_token(tmp_path, monkeypatch, method):
    cfg = _fresh_env(tmp_path, monkeypatch)
    exc = _denied(_req(method=method))
    assert exc.code == 401 and exc.data["reason"] == "empty"
    exc = _denied(_req(method=method,
                       headers={"x-fnmedia-admin-token": "wrong-token"}))
    assert exc.code == 401 and exc.data["reason"] == "invalid"
    raw = cfg.read("admin_token")
    assert _gate(_req(method=method,
                      headers={"authorization": f"Bearer {raw}"})) is None
    assert _gate(_req(method=method,
                      headers={"x-fnmedia-admin-token": raw})) is None


def test_login_and_display_exempt_from_write_gate(tmp_path, monkeypatch):
    _fresh_env(tmp_path, monkeypatch)
    assert _gate(_req(path="/v/api/ext/admin/login")) is None
    assert _gate(_req(path="/v/api/ext/admin/token/display")) is None
    # 豁免只认精确路径：相近路径仍上锁
    assert _denied(_req(path="/v/api/ext/admin/login/extra")).code == 401
    assert _denied(_req(path="/v/api/ext/admin/token/reveal")).code == 401


def test_token_never_taken_from_query(tmp_path, monkeypatch):
    cfg = _fresh_env(tmp_path, monkeypatch)
    raw = cfg.read("admin_token")
    # query 里的令牌不被提取（会进访问日志）：无头即 empty
    req = _req(path=f"/v/api/ext/live/clear?token={raw}")
    req.query_params = {"token": raw}
    assert _denied(req).data["reason"] == "empty"
    assert admin_common._admin_token_from_request(req) == ""


def test_bearer_precedence_and_malformed_fallback(tmp_path, monkeypatch):
    cfg = _fresh_env(tmp_path, monkeypatch)
    raw = cfg.read("admin_token")
    # Bearer 优先于 x 头：Bearer 错、x 对 → 仍拒
    exc = _denied(_req(headers={"authorization": "Bearer wrong",
                                "x-fnmedia-admin-token": raw}))
    assert exc.data["reason"] == "invalid"
    # Authorization 非 Bearer 形态时回退 x 头
    assert _gate(_req(headers={"authorization": "Basic abc",
                               "x-fnmedia-admin-token": raw})) is None
    # Bearer 大小写不敏感、令牌两侧空白被 strip
    assert _gate(_req(headers={"authorization": f"bearer  {raw} "})) is None


# ---------------------------------------------------------------- 会话 cookie

def test_session_cookie_needs_ui_and_not_cross_site(tmp_path, monkeypatch):
    cfg = _fresh_env(tmp_path, monkeypatch)
    raw = cfg.read("admin_token")
    cookie = admin_auth.issue_session(raw)
    cookies = {admin_common._SESSION_COOKIE: cookie}
    both = {"x-fnmedia-ui": "1", "sec-fetch-site": "same-origin"}
    assert _gate(_req(headers=both, cookies=cookies)) is None
    # issue #28：缺 Sec-Fetch-Site / same-site / none 都认会话，
    # 只拒显式 cross-site；缺 x-fnmedia-ui 仍不认
    assert _gate(_req(headers={"x-fnmedia-ui": "1"},
                      cookies=cookies)) is None
    for site in ("same-site", "none"):
        assert _gate(_req(headers={"x-fnmedia-ui": "1",
                                   "sec-fetch-site": site},
                          cookies=cookies)) is None
    assert _denied(_req(headers={"sec-fetch-site": "same-origin"},
                        cookies=cookies)).code == 401
    assert _denied(_req(headers={"x-fnmedia-ui": "1",
                                 "sec-fetch-site": "cross-site"},
                        cookies=cookies)).code == 401
    # 篡改 cookie 不认
    assert _denied(_req(headers=both, cookies={
        admin_common._SESSION_COOKIE: cookie + "x"})).code == 401
    # 带了（错误的）令牌头时不走会话分支
    assert _denied(_req(headers={**both, "x-fnmedia-admin-token": "wrong"},
                        cookies=cookies)).code == 401


# ---------------------------------------------------------------- 限流（门级）

def test_gate_failures_count_toward_lockout(tmp_path, monkeypatch):
    cfg = _fresh_env(tmp_path, monkeypatch)
    cfg.save({"admin_auth_max_failures": 3,
              "admin_auth_lockout_seconds": 60,
              "admin_auth_window_seconds": 60})
    bad = {"x-fnmedia-admin-token": "wrong-token"}
    for _ in range(3):
        assert _denied(_req(headers=bad)).code == 401
    exc = _denied(_req(headers=bad))
    assert exc.code == 429 and exc.data["retry_after_seconds"] >= 1
    # 锁定期间正确令牌也被挡（先查锁）
    raw = cfg.read("admin_token")
    assert _denied(_req(headers={"x-fnmedia-admin-token": raw})).code == 429


def test_empty_token_failures_never_lock(tmp_path, monkeypatch):
    # issue #28 连带问题：空令牌被拒不计限流，反复空请求后
    # 正确令牌仍可登录、写门仍放行（不被锁 429）。
    cfg = _fresh_env(tmp_path, monkeypatch)
    cfg.save({"admin_auth_max_failures": 3,
              "admin_auth_lockout_seconds": 60,
              "admin_auth_window_seconds": 60})
    for _ in range(10):
        assert _denied(_req()).code == 401
    raw = cfg.read("admin_token")
    assert _gate(_req(headers={"x-fnmedia-admin-token": raw})) is None
    with TestClient(appmod.app, raise_server_exceptions=False) as cli:
        for _ in range(10):
            assert cli.post("/v/api/ext/admin/login",
                            json={"token": ""}).status_code == 401
        r = cli.post("/v/api/ext/admin/login", json={"token": raw})
        assert r.status_code == 200


def test_token_status_signed_in_without_sec_fetch_site(tmp_path, monkeypatch):
    # issue #28：无 Sec-Fetch-Site 时 signed_in 也须为 true；
    # 显式 cross-site 仍为 false。
    cfg = _fresh_env(tmp_path, monkeypatch)
    raw = cfg.read("admin_token")
    cookie = admin_auth.issue_session(raw)
    with TestClient(appmod.app, raise_server_exceptions=False) as cli:
        cli.cookies.set(admin_common._SESSION_COOKIE, cookie)
        r = cli.get("/v/api/ext/admin/token",
                    headers={"x-fnmedia-ui": "1"})
        assert r.status_code == 200
        assert r.json()["data"]["signed_in"] is True
        r = cli.get("/v/api/ext/admin/token",
                    headers={"x-fnmedia-ui": "1",
                             "sec-fetch-site": "cross-site"})
        assert r.json()["data"]["signed_in"] is False


def test_gate_success_resets_failure_count(tmp_path, monkeypatch):
    cfg = _fresh_env(tmp_path, monkeypatch)
    cfg.save({"admin_auth_max_failures": 3})
    bad = {"x-fnmedia-admin-token": "wrong-token"}
    raw = cfg.read("admin_token")
    for _ in range(2):
        assert _denied(_req(headers=bad)).code == 401
    assert _gate(_req(headers={"x-fnmedia-admin-token": raw})) is None
    for _ in range(2):  # 成功清零：再错 2 次仍不锁
        assert _denied(_req(headers=bad)).code == 401
    assert _gate(_req(headers={"x-fnmedia-admin-token": raw})) is None


def test_client_key_xff_first_hop_and_fallbacks():
    key = admin_common._admin_client_key
    assert key(_req(headers={"x-forwarded-for": "1.2.3.4, 5.6.7.8"})) == "1.2.3.4"
    assert key(_req(headers={"x-forwarded-for": " 1.2.3.4 "})) == "1.2.3.4"
    assert key(_req()) == "10.0.0.9"
    assert key(_req(client_host=None)) == "unknown"
    assert key(_req(headers={"x-forwarded-for": ", 5.6.7.8"})) == "unknown"


def test_denied_response_shape(tmp_path, monkeypatch):
    _fresh_env(tmp_path, monkeypatch)
    exc = _denied(_req())
    resp = asyncio.run(admin_common.admin_denied_response(_req(), exc))
    assert resp.status_code == 401
    body = json.loads(resp.body)
    assert body["code"] == 401 and body["data"]["reason"] == "empty"
    assert body["msg"]


# ---------------------------------------------------------------- 端点级 GET/POST

def test_endpoint_get_open_post_locked(tmp_path, monkeypatch):
    cfg = _fresh_env(tmp_path, monkeypatch)
    raw = cfg.read("admin_token")
    with TestClient(appmod.app, raise_server_exceptions=False) as cli:
        # GET 状态/导出只读放行（现状断言）
        assert cli.get("/v/api/ext/admin/token").status_code == 200
        assert cli.get("/v/api/ext/config/export").status_code == 200
        # 同域 POST 写端点无令牌一律 401
        for path, body in (("/v/api/ext/admin/token/custom",
                            {"new_token": "my-secret-1"}),
                           ("/v/api/ext/admin/token/reveal", {}),
                           ("/v/api/ext/admin/token/rotate",
                            {"confirm": True, "token": raw})):
            r = cli.post(path, json=body)
            assert r.status_code == 401, path
            assert raw not in r.text
        # reveal 带有效令牌返回原文（与调用方所持相同）
        r = cli.post("/v/api/ext/admin/token/reveal",
                     headers={"x-fnmedia-admin-token": raw}, json={})
        assert r.status_code == 200 and r.json()["data"]["token"] == raw


# ---------------------------------------------------------------- 令牌显示/自定义

def test_display_shows_install_token_then_never_after_custom(
        tmp_path, monkeypatch):
    cfg = _fresh_env(tmp_path, monkeypatch)
    raw = cfg.read("admin_token")
    assert cfg.get()["admin_token_customized"] is False
    with TestClient(appmod.app, raise_server_exceptions=False) as cli:
        r = cli.post("/v/api/ext/admin/token/display", json={})
        assert r.status_code == 200 and r.json()["data"]["token"] == raw
        # 自定义后永久不显示，响应不含新旧令牌
        r = cli.post("/v/api/ext/admin/token/custom",
                     headers={"x-fnmedia-admin-token": raw},
                     json={"new_token": "my-secret-1"})
        assert r.status_code == 200
        r = cli.post("/v/api/ext/admin/token/display", json={})
        assert r.status_code == 403
        assert "my-secret-1" not in r.text and raw not in r.text


def test_display_defaults_to_customized_when_flag_missing(
        tmp_path, monkeypatch):
    # 存量配置没有 admin_token_customized 字段：按已自定义处理（不显示），
    # 避免升级后把用户改过的令牌重新暴露在登录框。
    state = tmp_path / "config.json"
    state.write_text(json.dumps({"admin_token": "legacy-secret-1"}),
                     encoding="utf-8")
    monkeypatch.setattr(configmod, "_STATE", state)
    cfg = configmod.Config()
    monkeypatch.setattr(appmod, "config", cfg)
    monkeypatch.setattr(configmod, "config", cfg)
    monkeypatch.setattr(appmod, "_ADMIN_LOGIN_LIMITER",
                        admin_auth.LoginAttemptLimiter())
    with TestClient(appmod.app, raise_server_exceptions=False) as cli:
        r = cli.post("/v/api/ext/admin/token/display", json={})
        assert r.status_code == 403
        assert "legacy-secret-1" not in r.text


def test_display_404_when_no_token_and_not_customized(tmp_path, monkeypatch):
    cfg = _fresh_env(tmp_path, monkeypatch)
    # 直接改内存配置模拟「未修改但令牌为空」的异常态（现状：404 不 403）
    cfg._cfg["admin_token"] = ""
    cfg._cfg["admin_token_customized"] = False
    with TestClient(appmod.app, raise_server_exceptions=False) as cli:
        r = cli.post("/v/api/ext/admin/token/display", json={})
        assert r.status_code == 404


def test_login_rate_limit_via_endpoint_threshold_from_config(
        tmp_path, monkeypatch):
    cfg = _fresh_env(tmp_path, monkeypatch)
    cfg.save({"admin_auth_max_failures": 2,
              "admin_auth_lockout_seconds": 60,
              "admin_auth_window_seconds": 60})
    with TestClient(appmod.app, raise_server_exceptions=False) as cli:
        for _ in range(2):
            assert cli.post("/v/api/ext/admin/login",
                            json={"token": "wrong"}).status_code == 401
        r = cli.post("/v/api/ext/admin/login", json={"token": "wrong"})
        assert r.status_code == 429
        assert r.json()["data"]["retry_after_seconds"] >= 1
