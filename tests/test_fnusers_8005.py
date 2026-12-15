"""Issue #8：8005 门户入口子账号看不到虚拟库。

8005 请求可能带门户注入的 Authorization（系统会话），trim 登录
token 在 Trim-MC-token 头/cookie。旧实现只取 Authorization 查
trim 库必 miss，身份 unknown，acl_default_visible=False 时全隐藏。
修复后多候选逐个查库。
"""
import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import fnusers


def _req(headers):
    return SimpleNamespace(headers={k.lower(): v for k, v in headers.items()})


def _stub_lookup(monkeypatch):
    fnusers._cache.clear()
    monkeypatch.setattr(fnusers, "_lookup", lambda tok: (
        {"guid": "user-1", "name": "子账号", "is_admin": False}
        if tok == "trim-token-abc" else None))


def test_8005_portal_authorization_does_not_shadow_cookie(monkeypatch):
    _stub_lookup(monkeypatch)
    req = _req({"Authorization": "Bearer portal-system-jwt",
                "Cookie": "Trim-MC-token=trim-token-abc; other=1"})
    r = fnusers.resolve(req)
    assert r["known"] and r["guid"] == "user-1" and not r["is_admin"]


def test_8005_trim_header_and_bearer_forms(monkeypatch):
    _stub_lookup(monkeypatch)
    for headers in (
        {"Trim-MC-token": "trim-token-abc",
         "Authorization": "Bearer portal-system-jwt"},
        {"Authorization": "Bearer trim-token-abc"},
        {"Authorization": "trim-token-abc"},
        {"Cookie": "trim-mc-token=%22trim-token-abc%22"},
    ):
        fnusers._cache.clear()
        r = fnusers.resolve(_req(headers))
        assert r["known"] and r["guid"] == "user-1", headers


def test_unknown_token_still_unknown(monkeypatch):
    _stub_lookup(monkeypatch)
    r = fnusers.resolve(_req({"Authorization": "Bearer nope"}))
    assert not r["known"]
