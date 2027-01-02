# -*- coding: utf-8 -*-
"""FongMi 插件路线端点（自用）：配置/直播/EPG 出口 + 合并配置。

原版 FongMi 扫码导入 config.json（URL 含设备令牌 dt），飞牛作
一条线路：点播蜘蛛站点 + 直播源，与原有站点互切。出口端点自行
验设备令牌（authenticate，撤销即失效）；合并端点须管理令牌。
令牌不进日志。
"""
from __future__ import annotations

import asyncio
import json
from pathlib import Path

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, Response

import device_pairing as devicepairingmod
import fongmi_export
from admin_common import _require_admin, _require_admin_write
from fnlog import get_logger

_log = get_logger("app")

router = APIRouter(dependencies=[Depends(_require_admin_write)])

_SPIDER_JAR = Path(__file__).resolve().parent / "assets" / "fongmi" \
    / "fnstream-spider.jar"


def _base(request: Request) -> str:
    return f"{request.url.scheme}://{request.url.netloc}"


async def _auth(request: Request) -> str:
    """返回通过校验的设备令牌，失败返回空串。"""
    token = (request.query_params.get("dt")
             or request.headers.get(
                 devicepairingmod.DEVICE_TOKEN_HEADER, ""))
    if not token:
        return ""
    auth = await asyncio.to_thread(devicepairingmod.authenticate, token)
    return token if auth is not None else ""


def _deny():
    return JSONResponse({"code": 401, "msg": "设备令牌无效或已撤销"},
                        status_code=401)


def _spider_md5() -> str:
    try:
        return fongmi_export.spider_md5(_SPIDER_JAR.read_bytes())
    except OSError:
        _log.debug("fongmi spider jar missing", exc_info=True)
        return ""


@router.get("/v/api/ext/fongmi/config.json")
async def ext_fongmi_config(request: Request):
    token = await _auth(request)
    if not token:
        return _deny()
    doc = fongmi_export.build_config(
        _base(request), token, await asyncio.to_thread(_spider_md5))
    return JSONResponse(doc)


@router.get("/v/api/ext/fongmi/live.m3u")
async def ext_fongmi_live_m3u(request: Request):
    token = await _auth(request)
    if not token:
        return _deny()
    import zhibo as _zb
    data = await asyncio.to_thread(_zb.tv_channels)
    epg_url = f"{_base(request)}/v/api/ext/fongmi/epg.xml?dt={token}"
    text = fongmi_export.live_m3u(data.get("channels") or [], epg_url)
    return Response(text, media_type="audio/x-mpegurl")


@router.get("/v/api/ext/fongmi/live.txt")
async def ext_fongmi_live_txt(request: Request):
    token = await _auth(request)
    if not token:
        return _deny()
    import zhibo as _zb
    data = await asyncio.to_thread(_zb.tv_channels)
    return Response(fongmi_export.live_txt(data.get("channels") or []),
                    media_type="text/plain; charset=utf-8")


@router.get("/v/api/ext/fongmi/epg.xml")
async def ext_fongmi_epg(request: Request):
    token = await _auth(request)
    if not token:
        return _deny()
    import zhibo as _zb
    data = await asyncio.to_thread(_zb.tv_channels)
    epg = await asyncio.to_thread(_zb.epg_snapshot)
    return Response(
        fongmi_export.epg_xmltv(data.get("channels") or [], epg),
        media_type="application/xml; charset=utf-8")


@router.get("/v/api/ext/fongmi/spider.jar")
async def ext_fongmi_spider(request: Request):
    """蜘蛛 jar 无秘密（令牌在配置 ext 里），免鉴权下发。"""
    try:
        data = await asyncio.to_thread(_SPIDER_JAR.read_bytes)
    except OSError:
        _log.debug("fongmi spider jar read failed", exc_info=True)
        return JSONResponse({"code": 404, "msg": "蜘蛛包未构建"},
                            status_code=404)
    return Response(data, media_type="application/java-archive")


@router.post("/v/api/ext/fongmi/merge")
async def ext_fongmi_merge(request: Request):
    """合并配置（管理令牌）：body {existing: 配置dict或JSON文本,
    dt: 设备令牌} → 合并后配置。existing 由管理员粘贴，不服务端
    拉取任意 URL（防 SSRF）。"""
    await _require_admin(request)
    try:
        body = await request.json()
    except (ValueError, TypeError):
        _log.debug("fongmi merge body parse failed", exc_info=True)
        body = {}
    if not isinstance(body, dict):
        body = {}
    existing = body.get("existing") or {}
    if isinstance(existing, str):
        try:
            existing = json.loads(existing)
        except ValueError:
            _log.debug("fongmi merge existing parse failed",
                       exc_info=True)
            existing = {}
    token = str(body.get("dt") or "")
    auth = await asyncio.to_thread(
        devicepairingmod.authenticate, token) if token else None
    if auth is None:
        return JSONResponse({"code": 400, "msg": "设备令牌无效"},
                            status_code=400)
    ours = fongmi_export.build_config(
        _base(request), token, await asyncio.to_thread(_spider_md5))
    merged = fongmi_export.merge_config(
        existing if isinstance(existing, dict) else {}, ours)
    return {"code": 0, "msg": "", "data": merged}
