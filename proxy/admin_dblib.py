"""本地 .db 独立库管理域：上传/列表/启停/删除/改名/库内浏览。

上传走原始请求体（无 multipart 依赖）：POST
``/v/api/ext/dblib/upload?filename=<名>&name=<库名>&adult=0|1``，
body 为 .db（或内含单个 .db 的 .zip）字节，上限 200MB 流式落盘
校验，超限/坏文件明示报错不建空库。同名重传覆盖更新（保留启用
与成人标记，guid 稳定保进度）。

写端点由 admin_router 的 ``_require_admin_write`` 令牌门守门；
停用/删除同步清 store brief 与聚合搜索缓存，影片立即从库/搜索
消失，重新启用后浏览/搜索按同一 guid 恢复。
"""
from __future__ import annotations

import asyncio
import os
import tempfile
from pathlib import Path

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse

import dblib
from admin_common import _require_admin, _require_admin_write
from fnlog import get_logger

_log = get_logger("app")

router = APIRouter(dependencies=[Depends(_require_admin_write)])


def _clear_caches(source_id: str = "", *, purge: bool = False) -> None:
    """变更后清聚合缓存；停用/删除再清该库 brief（影片同步消失）。"""
    try:
        from app import _agg_cache_clear, store
        _agg_cache_clear()
        if purge and source_id:
            store.forget_provider(source_id)
    except (ImportError, AttributeError, RuntimeError, ValueError):
        _log.debug("dblib cache clear failed: %s", source_id, exc_info=True)


def _find(config, source_id: str) -> dict | None:
    return next((s for s in config.all_sources()
                 if str(s.get("id") or "") == str(source_id or "")
                 and dblib.is_dblib(s)), None)


async def _prewarm_dblib_posters(request, config,
                                 source_id: str = "") -> None:
    """后台预热 .db 首屏海报进正缓存（修 bug「.db海报蓝墙」）。

    导入后只预热该库、管理台库列表预热全部启用库，各取首屏 48 张；
    节流/去重/并发在 poster_serve.schedule_poster_prewarm 内，
    失败只记日志不影响导入/列表结果。"""
    try:
        import poster_serve
        srcs = [s for s in config.all_sources() if dblib.is_dblib(s)
                and s.get("enabled", True)
                and (not source_id
                     or str(s.get("id") or "") == source_id)]
        for src in srcs:
            titles, _total = await asyncio.to_thread(
                dblib.window, src, 0, 48)
            poster_serve.schedule_poster_prewarm(
                request, [t.poster for t in titles])
    except (ImportError, AttributeError, RuntimeError, ValueError,
            TypeError, OSError):  # 预热失败不拖主链路
        _log.debug("dblib poster prewarm failed", exc_info=True)


def _schedule_dblib_prewarm(request, config, source_id: str = "") -> None:
    try:
        from app import _managed_task
        _managed_task(_prewarm_dblib_posters(request, config, source_id),
                      name="dblib-poster-prewarm")
    except (ImportError, RuntimeError):
        _log.debug("dblib poster prewarm schedule failed", exc_info=True)


@router.get("/v/api/ext/dblib/list")
async def ext_dblib_list(request: Request):
    # 修 bug「.db浏览接口无令牌」：库列表含成人库名/分类，
    # 读接口同样须管理令牌/会话（写门对 GET 放行，故显式校验）。
    await _require_admin(request)
    from app import config
    libs = await asyncio.to_thread(dblib.list_libs, config)
    _schedule_dblib_prewarm(request, config)
    return {"code": 0, "msg": "", "data": {"libs": libs,
                                           "max_mb": dblib.MAX_BYTES // (1024 * 1024)}}


@router.post("/v/api/ext/dblib/upload")
async def ext_dblib_upload(request: Request):
    from app import config
    filename = str(request.query_params.get("filename") or "library.db")
    name = str(request.query_params.get("name") or "").strip()
    adult = str(request.query_params.get("adult") or "") in ("1", "true")
    declared = request.headers.get("content-length") or ""
    if declared.isdigit() and int(declared) > dblib.MAX_BYTES:
        return JSONResponse(
            {"code": 400, "msg": "文件超过 200MB 上限，未导入"},
            status_code=400)
    tmp = None
    extracted = None
    try:
        fd, tmp_name = tempfile.mkstemp(prefix="dblib-upload-",
                                       suffix=".bin")
        tmp = Path(tmp_name)
        written = 0
        with os.fdopen(fd, "wb") as fh:
            async for chunk in request.stream():
                written += len(chunk)
                if written > dblib.MAX_BYTES:
                    return JSONResponse(
                        {"code": 400, "msg": "文件超过 200MB 上限，未导入"},
                        status_code=400)
                fh.write(chunk)
        if written == 0:
            return JSONResponse({"code": 400, "msg": "上传内容为空"},
                                status_code=400)

        def _install():
            nonlocal extracted
            db_file, inner_name = dblib.extract_upload(tmp, filename)
            extracted = db_file if db_file != tmp else None
            lib_name = name or dblib.default_name(inner_name)
            return dblib.install(db_file, name=lib_name, adult=adult,
                                 config=config)

        result = await asyncio.to_thread(_install)
    except dblib.DbLibError as exc:
        return JSONResponse({"code": 400, "msg": str(exc)},
                            status_code=400)
    except (OSError, ValueError) as exc:
        _log.debug("dblib upload failed", exc_info=True)
        return JSONResponse({"code": 400, "msg": f"导入失败：{exc}"},
                            status_code=400)
    finally:
        for path in (tmp, extracted):
            if path is not None:
                try:
                    Path(path).unlink(missing_ok=True)
                except OSError:
                    _log.debug("dblib tmp cleanup failed: %s", path,
                               exc_info=True)
    _clear_caches(result["id"], purge=result["overwritten"])
    _schedule_dblib_prewarm(request, config, str(result["id"]))
    return {"code": 0, "msg": "", "data": result}


@router.post("/v/api/ext/dblib/toggle")
async def ext_dblib_toggle(request: Request):
    from app import config
    try:
        body = await request.json()
    except (ValueError, TypeError):
        body = {}
    src = _find(config, str(body.get("id") or ""))
    if src is None:
        return JSONResponse({"code": 404, "msg": "本地库不存在"},
                            status_code=404)
    enabled = bool(body.get("enabled", True))
    ok = await asyncio.to_thread(
        config.set_source_enabled, str(src["id"]), enabled)
    if not ok:
        return JSONResponse({"code": 500, "msg": "保存失败"},
                            status_code=500)
    _clear_caches(str(src["id"]), purge=not enabled)
    return {"code": 0, "msg": "", "data": {"id": src["id"],
                                           "enabled": enabled}}


@router.post("/v/api/ext/dblib/remove")
async def ext_dblib_remove(request: Request):
    from app import config
    try:
        body = await request.json()
    except (ValueError, TypeError):
        body = {}
    src = _find(config, str(body.get("id") or ""))
    if src is None:
        return JSONResponse({"code": 404, "msg": "本地库不存在"},
                            status_code=404)
    # remove_source 同步删 state/dblib 文件（config 内 dblib 清理）。
    ok, msg = await asyncio.to_thread(config.remove_source, str(src["id"]))
    if not ok:
        return JSONResponse({"code": 500, "msg": msg}, status_code=500)
    _clear_caches(str(src["id"]), purge=True)
    return {"code": 0, "msg": "", "data": {"id": src["id"], "removed": True}}


@router.post("/v/api/ext/dblib/update")
async def ext_dblib_update(request: Request):
    """改名 / 改成人标记 / 直连播放开关（id 不变，guid 与进度不受影响）。"""
    from app import config
    try:
        body = await request.json()
    except (ValueError, TypeError):
        body = {}
    src = _find(config, str(body.get("id") or ""))
    if src is None:
        return JSONResponse({"code": 404, "msg": "本地库不存在"},
                            status_code=404)
    sources = [dict(s) for s in config.all_sources()]
    adult_changed = False
    for row in sources:
        if str(row.get("id") or "") != str(src["id"]):
            continue
        if "name" in body:
            name = str(body.get("name") or "").strip()[:60]
            if not name:
                return JSONResponse({"code": 400, "msg": "库名不能为空"},
                                    status_code=400)
            row["name"] = name
        if "adult" in body:
            adult_changed = bool(body.get("adult")) != bool(
                row.get("adult"))
            row["adult"] = bool(body.get("adult"))
        if "direct_play" in body:
            # 双字段同写：direct_play 为现行名（播放时动态读源行
            # 判定、即时生效），db_direct_play 为本地批旧名，存量
            # 配置/旧 brief 仍认；下方再原地翻存量 brief 标记。
            row["direct_play"] = bool(body.get("direct_play"))
            row["db_direct_play"] = bool(body.get("direct_play"))
    await asyncio.to_thread(config.set_sources, sources)
    if "direct_play" in body:
        # 直连开关原地翻存量 brief 标记（含合并 brief 的 .db 线），
        # 续播/收藏不重进库也立即按新口径播/恢复代理。
        try:
            from app import store as _store
            await asyncio.to_thread(
                _store.refresh_dblib_direct, str(src["id"]),
                bool(body.get("direct_play")))
        except (ImportError, AttributeError, RuntimeError, ValueError):
            _log.debug("dblib direct refresh failed", exc_info=True)
    # 只有成人标记变化才 purge brief（隔离口径变了）；单纯改名
    # purge 会把已入库条目全清、进度关联短暂断链。purge 后冷
    # 详情/播放经 .db 本地反查重建，续播不断链。
    _clear_caches(str(src["id"]), purge=adult_changed)
    updated = _find(config, str(src["id"])) or {}
    return {"code": 0, "msg": "", "data": {
        "id": src["id"], "name": updated.get("name"),
        "adult": bool(updated.get("adult")),
        "direct_play": bool(updated.get(
            "direct_play", updated.get("db_direct_play")))}}


@router.get("/v/api/ext/dblib/browse")
async def ext_dblib_browse(request: Request):
    """库内浏览预览：分类筛选 + 标题搜索 + 分页（管理台核对用）。

    含成人库全部标题/海报，须管理令牌/会话（同 list 口径）。"""
    await _require_admin(request)
    from app import config
    src = _find(config, str(request.query_params.get("id") or ""))
    if src is None:
        return JSONResponse({"code": 404, "msg": "本地库不存在"},
                            status_code=404)
    try:
        page = max(1, int(request.query_params.get("page") or 1))
        page_size = max(1, min(int(
            request.query_params.get("page_size") or 22), 100))
    except (TypeError, ValueError):
        page, page_size = 1, 22
    category = str(request.query_params.get("category") or "")
    keyword = str(request.query_params.get("q") or "")
    titles, total = await asyncio.to_thread(
        dblib.window, src, (page - 1) * page_size, page_size,
        category=category, keyword=keyword)
    cats = await asyncio.to_thread(dblib.categories, src)
    import inject as _inj
    return {"code": 0, "msg": "", "data": {
        "total": total, "page": page, "page_size": page_size,
        "categories": cats,
        "list": [{"vod_id": t.vod_id, "title": t.title,
                  "type_name": t.type_name, "year": t.year,
                  # 海报走同源 token（源站图床常需 UA，浏览器直拉 403）；
                  # 无真图用本地占位引用，管理台不空白
                  "poster": _inj._poster(
                      dblib.title_poster_ref(src, t),
                      t.poster_candidates),
                  "poster_raw": bool(t.poster),
                  "remarks": t.remarks,
                  "lines": [{"name": name, "episodes": len(eps),
                             "playable": bool(eps)}
                            for name, eps in t.sources.items()]}
                 for t in titles]}}
