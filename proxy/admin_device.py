# -*- coding: utf-8 -*-
"""设备配对端点（/v/api/ext/device/*）。

- POST /pair：设备凭配对码换令牌，无管理令牌（admin_common
  写门对该确切路径放行），错码限频在 device_pairing 内。
- 其余管理端点须管理令牌：含 GET 在内每端点显式
  _require_admin（不只靠 admin_router 的写门，GET 默认放行）。
"""
from __future__ import annotations

import asyncio
import json
import os

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse

import device_pairing as devicepairingmod
from admin_common import _admin_client_key, _require_admin, \
    _require_admin_write
from fnlog import get_logger

_log = get_logger("app")

router = APIRouter(dependencies=[Depends(_require_admin_write)])


_BODY_MAX = 64 * 1024


async def _json_body(request: Request) -> dict:
    """有界读 JSON body：pair 是未鉴权入口，大 body 不整包载入。"""
    chunks: list[bytes] = []
    total = 0
    try:
        async for chunk in request.stream():
            total += len(chunk)
            if total > _BODY_MAX:
                _log.debug("device endpoint body too large")
                return {}
            chunks.append(chunk)
        body = json.loads(b"".join(chunks).decode("utf-8") or "{}")
    except (ValueError, TypeError, RuntimeError, UnicodeDecodeError):
        _log.debug("device endpoint body parse failed", exc_info=True)
        return {}
    return body if isinstance(body, dict) else {}


@router.post("/v/api/ext/device/pair")
async def ext_device_pair(request: Request):
    body = await _json_body(request)
    try:
        data = await asyncio.to_thread(
            devicepairingmod.pair,
            str(body.get("code") or ""),
            str(body.get("device_name") or ""),
            _admin_client_key(request))
    except devicepairingmod.PairError as exc:
        return {"code": 1, "msg": str(exc), "data": None}
    return {"code": 0, "msg": "", "data": data}


@router.get("/v/api/ext/device/accounts")
async def ext_device_accounts(request: Request):
    await _require_admin(request)
    accounts = await asyncio.to_thread(devicepairingmod.list_accounts)
    return {"code": 0, "msg": "", "data": {"accounts": accounts}}


@router.post("/v/api/ext/device/code")
async def ext_device_code(request: Request):
    await _require_admin(request)
    body = await _json_body(request)
    result = await asyncio.to_thread(
        devicepairingmod.generate_code,
        str(body.get("account_guid") or ""))
    if result is None:
        return JSONResponse(
            {"code": 400, "msg": "账号不存在或已停用", "data": None})
    code, expires_in = result
    return {"code": 0, "msg": "",
            "data": {"code": code, "expires_in": expires_in}}


@router.get("/v/api/ext/device/devices")
async def ext_device_devices(request: Request):
    await _require_admin(request)
    devices = await asyncio.to_thread(devicepairingmod.list_devices)
    return {"code": 0, "msg": "", "data": {"devices": devices}}


@router.post("/v/api/ext/device/revoke")
async def ext_device_revoke(request: Request):
    await _require_admin(request)
    body = await _json_body(request)
    device_id = str(body.get("device_id") or "")
    ok = await asyncio.to_thread(devicepairingmod.revoke, device_id)
    if not ok:
        return JSONResponse(
            {"code": 404, "msg": "设备不存在", "data": None})
    return {"code": 0, "msg": "",
            "data": {"device_id": device_id, "revoked": True}}


# TMDB 元数据补全（安卓海报失败兜底）：Key 只在服务端配置里，
# 永不下发安卓；设备令牌鉴权在 app_middleware._device_gate 完成
# （is_device_request），管理写门对确切路径放行、端点内再验。
_tmdb_sem = asyncio.Semaphore(4)
_tmdb_diag = {"ok": 0, "no_key": 0, "no_match": 0, "adult_skip": 0,
              "unauthorized": 0}


def tmdb_diag() -> dict:
    return dict(_tmdb_diag)


@router.post("/v/api/ext/device/tmdb")
async def ext_device_tmdb(request: Request):
    if not getattr(request.state, "is_device_request", False):
        _tmdb_diag["unauthorized"] += 1
        return JSONResponse(
            {"code": 401, "msg": "设备令牌无效或已撤销", "data": None},
            status_code=401)
    body = await _json_body(request)
    title = str(body.get("title") or "").strip()[:200]
    if body.get("adult") is True:
        # 成人库不外查不补全（池田口径），不打 TMDB。
        _tmdb_diag["adult_skip"] += 1
        return {"code": 0, "msg": "", "data": {
            "matched": False, "reason": "adult_skip"}}
    if not title:
        return {"code": 0, "msg": "", "data": {
            "matched": False, "reason": "no_title"}}
    from config import config as _cfg
    key = os.environ.get("TMDB_API_KEY", "") or str(
        _cfg.read("tmdb_api_key", "") or "")
    if not key:
        _tmdb_diag["no_key"] += 1
        return {"code": 0, "msg": "", "data": {
            "matched": False, "reason": "no_key",
            "hint": "服务端未配置 TMDB Key，去 fnStream 管理台"
                    "「TMDB 元数据补全」填 Key 后再试"}}
    year_raw = body.get("year")
    year = int(year_raw) if str(year_raw or "").isdigit() else None
    kind = "tv" if str(body.get("kind") or "") in (
        "tv", "series", "TV", "剧集", "综艺", "动漫") else "movie"
    import tmdb_client as _tmdb
    async with _tmdb_sem:
        meta = await _tmdb.lookup(
            title, year, kind=kind, api_key=key,
            language=_cfg.read("tmdb_language", "zh-CN"),
            timeout=float(_cfg.read("tmdb_timeout", 5)),
            api_base=_cfg.read(
                "tmdb_api_base", "https://api.themoviedb.org/3"),
            include_adult=False)
    if not meta or not meta.get("poster"):
        _tmdb_diag["no_match"] += 1
        return {"code": 0, "msg": "", "data": {
            "matched": False, "reason": "no_match"}}
    _tmdb_diag["ok"] += 1
    return {"code": 0, "msg": "", "data": {
        "matched": True,
        "poster": meta.get("poster") or "",
        "backdrop": meta.get("backdrop") or "",
        "overview": meta.get("overview") or "",
        "vote_average": meta.get("vote_average") or 0,
        "release_date": meta.get("release_date") or "",
        "tmdb_id": meta.get("tmdb_id"),
        "confidence": meta.get("confidence") or 0,
    }}
