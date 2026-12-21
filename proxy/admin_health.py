"""片库健康检查域：状态/启动/取消/一键停用死源/报告导出。

鉴权与现有 admin 一致（admin_router 依赖 _require_admin_write）。
检查本体在 healthcheck.manager 后台任务里跑，路由只做触发与读状态，
同步落盘动作走 to_thread，不占事件循环。
"""
from __future__ import annotations

import asyncio

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, PlainTextResponse

import healthcheck
from admin_common import _require_admin_write
from fnlog import get_logger

_log = get_logger("app")

router = APIRouter(dependencies=[Depends(_require_admin_write)])


@router.get("/v/api/ext/healthcheck/status")
async def ext_healthcheck_status():
    """检查状态：运行进度 + 最近报告 + 历史分数趋势（读盘走线程）。"""
    data = await asyncio.to_thread(healthcheck.manager.status)
    return {"code": 0, "msg": "", "data": data}


@router.post("/v/api/ext/healthcheck/run")
async def ext_healthcheck_run(request: Request):
    """启动一次检查（已在跑则返回 running，不重复启动）。"""
    started = healthcheck.manager.start()
    return {"code": 0, "msg": "started" if started else "already running",
            "data": {"started": started,
                     "state": healthcheck.manager.status()["state"]}}


@router.post("/v/api/ext/healthcheck/cancel")
async def ext_healthcheck_cancel(request: Request):
    cancelled = healthcheck.manager.cancel()
    return {"code": 0, "msg": "cancelled" if cancelled else "not running",
            "data": {"cancelled": cancelled}}


@router.post("/v/api/ext/healthcheck/disable-dead")
async def ext_healthcheck_disable_dead(request: Request):
    """一键停用死源：body {ids:[...]}，用户已在管理台确认。

    只停用不删除（内置源隐藏可恢复）。停用后清聚合缓存并调度
    路由刷新，与手动停用源口径一致。
    """
    try:
        body = await request.json()
    except (ValueError, TypeError):
        body = {}
    ids = body.get("ids") if isinstance(body, dict) else None
    if not isinstance(ids, list) or not ids:
        return JSONResponse({"code": 400, "msg": "ids 为空"},
                            status_code=400)
    result = await asyncio.to_thread(
        healthcheck.disable_dead_sources, [str(i) for i in ids][:500])
    if result["done"]:
        try:
            from app import _agg_cache_clear, _schedule_routes_refresh
            _agg_cache_clear()
            _schedule_routes_refresh()
        except (ImportError, RuntimeError) as exc:
            _log.debug("disable-dead cache refresh skipped: %s", exc)
    return {"code": 0, "msg": "ok", "data": result}


@router.get("/v/api/ext/healthcheck/report.md")
async def ext_healthcheck_report():
    """导出最近一次检查报告（Markdown 下载）。"""
    data = await asyncio.to_thread(healthcheck.manager.status)
    last = data.get("last")
    if not last:
        return JSONResponse({"code": 404, "msg": "尚无检查报告，先运行一次检查"},
                            status_code=404)
    text = healthcheck.render_markdown(last)
    return PlainTextResponse(
        text, media_type="text/markdown; charset=utf-8",
        headers={"Content-Disposition":
                 'attachment; filename="fnstream-healthcheck.md"'})
