"""管理令牌域（阶段 3 从 admin_api.py 拆出）。

令牌状态/登录/轮换/自定义/查看 + 配置导出。安装生成随机令牌并在管理页显示，复制登录后可自行修改。
鉴权门在 admin_common；本域路由挂回 admin_router 同一依赖链。
"""
from __future__ import annotations

import asyncio
import json

from fastapi import APIRouter, Depends, Request, Response
from fastapi.responses import JSONResponse

import admin_auth as admin_authmod
from admin_common import (_SESSION_COOKIE, _SESSION_PATH,
                          _admin_client_key, _admin_limiter_from_config,
                          _admin_token_from_request, _require_admin,
                          _require_admin_write, _set_session)
from fnlog import get_logger

_log = get_logger("app")

router = APIRouter(dependencies=[Depends(_require_admin_write)])


# --------------------------------------------------------------- 管理令牌：状态 / 登录 / 轮换
# 2026-12-05 owner 重新决定：给 /v/api/ext/* 写接口加鉴权门（P0-2），
# 取代 2026-11-09“不对写接口加鉴权”的决定。令牌首次生成时记入服务日志
# （仅显示一次）与 state/config.json 的 admin_token 字段，管理页登录后
# 可在“令牌轮换”里更换。不要再以“历史决定不加”为由拆掉这道门。


@router.get("/v/api/ext/admin/token")
async def ext_admin_token_status(request: Request, response: Response):
    """管理令牌状态：掩码、长度、年龄、过期策略、宽限剩余、限流阈值。
    永不返回令牌原文（原文只在轮换成功那一次返回）。"""
    from app import config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    response.headers['Cache-Control'] = 'no-store'
    info = config.admin_token_info()
    # 与 _require_admin 同口径（issue #28）：只拒显式 cross-site，
    # 缺 Sec-Fetch-Site 头不判未登录。
    info['signed_in'] = bool(
        request.headers.get('x-fnmedia-ui') == '1' and
        request.headers.get('sec-fetch-site') != 'cross-site' and
        config.valid_admin_session(request.cookies.get(_SESSION_COOKIE, '')))
    return {"code": 0, "msg": "", "data": info}


@router.post("/v/api/ext/admin/login")
async def ext_admin_login(request: Request, response: Response):
    """管理令牌登录校验（检查点，供后续鉴权门与管理页“验证令牌”用）。
    失败记入限流（按 IP 与令牌指纹分别计数）；锁定中返回 429。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        body = await request.json()
    except Exception:
        _log.debug("ext_admin_login failed", exc_info=True)
        body = {}
    if not isinstance(body, dict):
        body = {}
    ui = request.headers.get('x-fnmedia-ui') == '1'
    if ui and body.get('logout') is True:
        response.delete_cookie(_SESSION_COOKIE, path=_SESSION_PATH)
        return {"code": 0, "msg": "已退出登录"}
    candidate = str((body or {}).get("token") or "")
    ip = _admin_client_key(request)
    limiter = _admin_limiter_from_config()
    locked, remaining = limiter.is_locked(ip, candidate)
    if locked:
        return JSONResponse(
            {"code": 429, "msg": "登录尝试过多，请稍后再试",
             "data": {"retry_after_seconds": int(remaining) + 1}},
            status_code=429)
    ok, reason = await asyncio.to_thread(
        config.verify_admin_token, candidate)
    if ok:
        limiter.record_success(ip, candidate)
        if ui:
            current_token = str(config.read("admin_token", "") or "")
            _set_session(request, response, current_token,
                         body.get('remember') is True)
        return {"code": 0, "msg": "ok",
                "data": {"ok": True, "via": reason,
                         "token": config.admin_token_info()}}
    limiter.record_failure(ip, candidate)
    locked, remaining = limiter.is_locked(ip, candidate)
    msg = {"empty": "令牌为空", "expired": "令牌已过期，请重新生成",
           "no_token_configured": "未配置管理令牌"}.get(reason, "令牌不正确")
    if locked:
        msg += f"，已锁定，请 {int(remaining) + 1} 秒后再试"
    return JSONResponse({"code": 401, "msg": msg,
                         "data": {"ok": False, "reason": reason,
                                  "retry_after_seconds": int(remaining) + 1 if locked else 0}},
                        status_code=401)


@router.post("/v/api/ext/admin/token/rotate")
async def ext_admin_token_rotate(request: Request, response: Response):
    """轮换管理令牌：旧令牌在宽限期（默认 24 小时）内仍可登录。
    须 body {"token": <当前令牌>, "confirm": true}：P0-4，轮换前必须
    校验当前令牌，否则任何可达者凭 confirm=true 就能夺权并把主人
    踢出管理页。新令牌原文只在本次响应里返回一次，请立即复制保存；
    刷新页面后不再显示原文（只显示掩码）。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        body = await request.json()
    except Exception:
        _log.debug("ext_admin_token_rotate failed", exc_info=True)
        body = {}
    if not isinstance(body, dict) or body.get("confirm") is not True:
        return JSONResponse({"code": 400, "msg": "轮换须显式确认（confirm=true）"},
                            status_code=400)
    # P0-4：先验当前令牌（失败记入限流，锁定中返回 429），再轮换。
    candidate = str((body or {}).get("token") or "")
    ip = _admin_client_key(request)
    limiter = _admin_limiter_from_config()
    locked, remaining = limiter.is_locked(ip, candidate)
    if locked:
        return JSONResponse(
            {"code": 429, "msg": "登录尝试过多，请稍后再试",
             "data": {"retry_after_seconds": int(remaining) + 1}},
            status_code=429)
    ok, reason = await asyncio.to_thread(
        config.verify_admin_token, candidate)
    if not ok:
        limiter.record_failure(ip, candidate)
        msg = {"empty": "轮换须提供当前令牌",
               "expired": "当前令牌已过期，请重新生成",
               "no_token_configured": "未配置管理令牌"}.get(reason, "当前令牌不正确")
        return JSONResponse({"code": 401, "msg": msg,
                             "data": {"ok": False, "reason": reason}},
                            status_code=401)
    limiter.record_success(ip, candidate)
    new_token, info = await asyncio.to_thread(config.rotate_admin_token)
    if request.headers.get('x-fnmedia-ui') == '1':
        _set_session(request, response, new_token, body.get('remember') is True)
    return {"code": 0, "msg": "已重新生成，旧令牌在宽限期内仍可用",
            "data": {"new_token": new_token, "token": info}}


@router.post("/v/api/ext/admin/token/custom")
async def ext_admin_token_custom(request: Request, response: Response):
    """自定义管理令牌（owner 2026-12-16）：须已登录（路由级写门校验
    令牌或会话）；新令牌落盘持久、旧令牌立即失效（无宽限期），
    本设备会话随即按新令牌重签，其余设备须用新令牌重新登录。
    不允许设回历史公开默认令牌。"""
    from app import config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        body = await request.json()
    except Exception:
        _log.debug("ext_admin_token_custom failed", exc_info=True)
        body = {}
    if not isinstance(body, dict):
        body = {}
    new_token = str(body.get("new_token") or "").strip()
    if not 4 <= len(new_token) <= 128 or any(c.isspace() for c in new_token):
        return JSONResponse(
            {"code": 400, "msg": "新令牌须为 4–128 个非空白字符"},
            status_code=400)
    if new_token == admin_authmod.DEFAULT_TOKEN:
        return JSONResponse(
            {"code": 400, "msg": "该令牌是历史公开默认值，不能再使用，请换一个"},
            status_code=400)
    info = await asyncio.to_thread(config.set_admin_token, new_token)
    if request.headers.get('x-fnmedia-ui') == '1':
        _set_session(request, response, new_token,
                     body.get('remember') is True)
    return {"code": 0, "msg": "已修改管理令牌，旧令牌立即失效",
            "data": {"token": info}}


@router.post("/v/api/ext/admin/token/reveal")
async def ext_admin_token_reveal(request: Request):
    """显示当前令牌原文（仅已登录者可用）：调用方须已带有效令牌
    （路由级写接口门校验），返回的原文与调用方所持令牌相同，不扩大
    信任边界。用于把令牌复制到另一台设备或存入密码管理器。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    token = str(config.read("admin_token", "") or "")
    if not token:
        return JSONResponse({"code": 404, "msg": "未配置管理令牌"},
                            status_code=404)
    return {"code": 0, "msg": "", "data": {"token": token}}



@router.post("/v/api/ext/admin/token/display")
async def ext_admin_token_display(request: Request):
    """显示安装生成的随机令牌（owner 决定）：仅当令牌仍是安装生成、
    未被用户修改过时返回原文，管理页登录框直接显示供复制登录；
    用户改过令牌后永久不再显示。注意：显示期间局域网内能打开
    管理页的设备都能看到令牌，不想公开请登录后改成自己的令牌。"""
    from app import config  # noqa: E402
    if config.read("admin_token_customized", True):
        return JSONResponse({"code": 403, "msg": "令牌已修改，不再显示"},
                            status_code=403)
    token = str(config.read("admin_token", "") or "")
    if not token:
        return JSONResponse({"code": 404, "msg": "未配置管理令牌"},
                            status_code=404)
    return {"code": 0, "msg": "", "data": {"token": token}}


@router.get("/v/api/ext/config/export")
async def ext_config_export(request: Request):
    from app import config  # noqa: E402
    from config_export import export_config
    return {"code": 0, "msg": "", "data": export_config(config)}
