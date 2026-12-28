"""源池管理域（新增模块）：统一源表/体检/聚合/双池/导出。

只新增路由与管理台区，不改现有播放/竞速/订阅/库逻辑。写端点由
admin_router 的 _require_admin_write 令牌门守门；读端点含源地址/导出
令牌，显式 _require_admin。局域网自更新导出端点用独立 export_token
（TVBox 无法带管理头），令牌在管理台二维码/链接里。
后台长任务经 app._managed_task 登记，单任务可取消。
"""
from __future__ import annotations

import asyncio
import os
import tempfile
from pathlib import Path

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse

import sourcepool
from admin_common import _require_admin, _require_admin_write
from fnlog import get_logger

_log = get_logger("app")

router = APIRouter(dependencies=[Depends(_require_admin_write)])


def _ok(data):
    return {"code": 0, "msg": "", "data": data}


def _err(msg: str, code: int = 400):
    return JSONResponse({"code": code, "msg": str(msg)}, status_code=code)


async def _body(request: Request) -> dict:
    try:
        body = await request.json()
    except (ValueError, TypeError):
        _log.debug("sourcepool body parse failed", exc_info=True)
        return {}
    return body if isinstance(body, dict) else {}


def _pool_of(value: str = "") -> str:
    return value if value in ("local", "snapshot") \
        else sourcepool.active_pool()


@router.get("/v/api/ext/sourcepool/overview")
async def ext_sourcepool_overview(request: Request):
    await _require_admin(request)
    from app import config
    q = request.query_params
    await asyncio.to_thread(sourcepool.sync_category_libs, config)
    data = await asyncio.to_thread(
        sourcepool.overview, config.all_sources(),
        pool=_pool_of(q.get("pool", "")), q=q.get("q", ""),
        kind=q.get("kind", ""), status=q.get("status", ""),
        sort=q.get("sort", "score"))
    return _ok(data)


@router.get("/v/api/ext/sourcepool/source")
async def ext_sourcepool_source(request: Request):
    await _require_admin(request)
    try:
        sid = int(request.query_params.get("id") or 0)
        data = await asyncio.to_thread(
            sourcepool.source_history,
            _pool_of(request.query_params.get("pool", "")), sid)
    except (ValueError, sourcepool.PoolError) as exc:
        return _err(str(exc))
    return _ok(data)


@router.post("/v/api/ext/sourcepool/toggle")
async def ext_sourcepool_toggle(request: Request):
    from app import config
    body = await _body(request)
    try:
        data = await asyncio.to_thread(
            sourcepool.toggle_source, config,
            _pool_of(str(body.get("pool") or "")),
            int(body.get("id") or 0), bool(body.get("enabled")))
    except (ValueError, sourcepool.PoolError) as exc:
        return _err(str(exc))
    return _ok(data)


@router.post("/v/api/ext/sourcepool/recover")
async def ext_sourcepool_recover(request: Request):
    from app import config
    return _ok(await asyncio.to_thread(
        sourcepool.recover_auto_disabled, config))


@router.post("/v/api/ext/sourcepool/check")
async def ext_sourcepool_check(request: Request):
    """快测/深测：后台任务，管理台轮询 overview.task。"""
    from app import _managed_task, config
    body = await _body(request)
    if sourcepool.task_busy():
        return _err("已有源池任务在运行，先等它结束或点停止", 409)
    mode = "deep" if str(body.get("mode") or "") == "deep" else "fast"
    ids = body.get("ids")
    ids = [int(i) for i in ids] if isinstance(ids, list) and ids else None
    _managed_task(
        sourcepool.run_check(config, pool=_pool_of(
            str(body.get("pool") or "")), ids=ids, mode=mode),
        name=f"sourcepool-check-{mode}")
    return _ok({"started": True, "mode": mode})


@router.post("/v/api/ext/sourcepool/collect")
async def ext_sourcepool_collect(request: Request):
    from app import _managed_task, config
    body = await _body(request)
    if sourcepool.task_busy():
        return _err("已有源池任务在运行，先等它结束或点停止", 409)
    try:
        pages = int(body.get("pages", sourcepool.DEFAULT_PAGES))
    except (TypeError, ValueError):
        pages = sourcepool.DEFAULT_PAGES
    ids = body.get("ids")
    ids = [int(i) for i in ids] if isinstance(ids, list) and ids else None
    _managed_task(sourcepool.run_collect(config, ids=ids, pages=pages),
                  name="sourcepool-collect")
    return _ok({"started": True, "pages": pages})


@router.post("/v/api/ext/sourcepool/cancel")
async def ext_sourcepool_cancel(request: Request):
    return _ok(sourcepool.cancel_task())


@router.get("/v/api/ext/sourcepool/browse")
async def ext_sourcepool_browse(request: Request):
    await _require_admin(request)
    q = request.query_params
    try:
        data = await asyncio.to_thread(
            sourcepool.browse, _pool_of(q.get("pool", "")),
            q=q.get("q", ""), cat=q.get("cat", ""),
            page=int(q.get("page") or 1),
            page_size=int(q.get("page_size") or 48),
            sort=q.get("sort", "updated"), order=q.get("order", "desc"))
    except ValueError as exc:
        return _err(str(exc))
    return _ok(data)


@router.get("/v/api/ext/sourcepool/video")
async def ext_sourcepool_video(request: Request):
    await _require_admin(request)
    try:
        data = await asyncio.to_thread(
            sourcepool.video_detail,
            _pool_of(request.query_params.get("pool", "")),
            request.query_params.get("vid", ""))
    except sourcepool.PoolError as exc:
        return _err(str(exc), 404)
    return _ok(data)


@router.post("/v/api/ext/sourcepool/resolve")
async def ext_sourcepool_resolve(request: Request):
    from app import config
    body = await _body(request)
    try:
        data = await sourcepool.resolve_line(
            config, _pool_of(str(body.get("pool") or "")),
            str(body.get("vid") or ""), int(body.get("source_row_id") or 0))
    except (ValueError, sourcepool.PoolError, RuntimeError,
            TimeoutError, OSError) as exc:
        _log.debug("sourcepool resolve failed", exc_info=True)
        return _err(str(exc))
    return _ok(data)


@router.post("/v/api/ext/sourcepool/py-play")
async def ext_sourcepool_py_play(request: Request):
    """py 单集解析：playerContent 解直链后签发浏览器播放代理。"""
    body = await _body(request)
    try:
        data = await sourcepool.py_play(
            _pool_of(str(body.get("pool") or "")),
            int(body.get("source_row_id") or 0),
            str(body.get("flag") or ""), str(body.get("ep_id") or ""))
    except (ValueError, sourcepool.PoolError, RuntimeError,
            TimeoutError, OSError) as exc:
        _log.debug("sourcepool py-play failed", exc_info=True)
        return _err(str(exc))
    return _ok(data)


@router.get("/v/api/ext/sourcepool/hls.js")
async def ext_sourcepool_hls_js():
    """内嵌 hls.js（Apache-2.0）：局域网离线播 m3u8，不走 CDN。"""
    path = Path(__file__).parent / "assets" / "hls.min.js"
    try:
        data = path.read_bytes()
    except OSError:
        return _err("播放器组件缺失", 404)
    return Response(data, media_type="application/javascript",
                    headers={"Cache-Control": "public, max-age=86400"})


@router.get("/v/api/ext/sourcepool/stream")
async def ext_sourcepool_stream(request: Request):
    """浏览器内播放代理：签名校验后回源，m3u8 重写分片走代理。

    管理台聚合页内嵌播放器用；签名由点播回源时签发（6 小时），
    无签名/过期一律拒，不做开放代理。SSRF 逐跳校验走 netutil。
    """
    import httpx

    import netutil
    q = request.query_params
    try:
        url, play_headers = sourcepool.verify_stream_url_full(
            q.get("u", ""), q.get("exp", ""), q.get("sig", ""),
            q.get("h", ""))
    except sourcepool.PoolError as exc:
        return _err(str(exc), 403)
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                             "AppleWebKit/537.36 (KHTML, like Gecko) "
                             "Chrome/126.0 Safari/537.36",
               "Referer": url}
    # 蜘蛛 playerContent 的防盗链 header（签名覆盖、白名单清洗后）
    # 覆盖默认 UA/Referer 回源，子清单/分片重写时继续继承。
    headers.update(play_headers)
    if request.headers.get("range"):
        headers["Range"] = request.headers["range"]
    client = httpx.AsyncClient(timeout=httpx.Timeout(30.0, read=60.0),
                               follow_redirects=False)
    try:
        req = client.build_request("GET", url, headers=headers)
        resp = await netutil.safe_send(client, req, stream=True)
    except (httpx.HTTPError, OSError, ValueError, RuntimeError) as exc:
        await client.aclose()
        _log.debug("sourcepool stream fetch failed", exc_info=True)
        return _err(f"回源失败：{exc}", 502)
    final_url = str(resp.url)
    ctype = resp.headers.get("content-type", "")
    is_playlist = ("mpegurl" in ctype or ".m3u8" in final_url.lower())
    if is_playlist and resp.status_code == 200:
        try:
            body = await netutil.read_limited(resp, 4 * 1024 * 1024)
        finally:
            await resp.aclose()
            await client.aclose()
        text = body.decode("utf-8", "replace")
        if "#EXTM3U" not in text[:200]:
            return _err("回源不是有效播放清单", 502)
        return Response(
            sourcepool.rewrite_playlist(text, final_url, play_headers),
            media_type="application/vnd.apple.mpegurl",
            headers={"Cache-Control": "no-store"})

    async def _gen():
        try:
            async for chunk in resp.aiter_raw(64 * 1024):
                yield chunk
        finally:
            await resp.aclose()
            await client.aclose()

    out_headers = {"Cache-Control": "no-store"}
    for key in ("content-length", "content-range", "accept-ranges"):
        if resp.headers.get(key):
            out_headers[key] = resp.headers[key]
    return StreamingResponse(
        _gen(), status_code=resp.status_code,
        media_type=ctype or "application/octet-stream",
        headers=out_headers)


@router.post("/v/api/ext/sourcepool/reverse")
async def ext_sourcepool_reverse(request: Request):
    from app import config
    body = await _body(request)
    try:
        data = await sourcepool.reverse_lookup(
            config, str(body.get("title") or ""))
    except (sourcepool.PoolError, RuntimeError, TimeoutError,
            OSError, ValueError) as exc:
        _log.debug("sourcepool reverse failed", exc_info=True)
        return _err(str(exc))
    return _ok(data)


@router.post("/v/api/ext/sourcepool/switch")
async def ext_sourcepool_switch(request: Request):
    body = await _body(request)
    try:
        data = sourcepool.switch_pool(str(body.get("pool") or ""))
        from app import config
        data["cat_libs"] = await asyncio.to_thread(
            sourcepool.sync_category_libs, config)
        return _ok(data)
    except sourcepool.PoolError as exc:
        return _err(str(exc))


@router.post("/v/api/ext/sourcepool/settings")
async def ext_sourcepool_settings(request: Request):
    body = await _body(request)
    patch = {}
    if "snapshot_url" in body:
        patch["snapshot_url"] = str(body["snapshot_url"] or "").strip()
    if "snapshot_auto_daily" in body:
        patch["snapshot_auto_daily"] = bool(body["snapshot_auto_daily"])
    if "auto_check_minutes" in body:
        try:
            minutes = int(body["auto_check_minutes"] or 0)
        except (TypeError, ValueError):
            minutes = 0
        patch["auto_check_minutes"] = 0 if minutes <= 0 else \
            max(10, min(360, minutes))
    if "export_min_score" in body:
        try:
            patch["export_min_score"] = max(
                0, min(100, float(body["export_min_score"])))
        except (TypeError, ValueError):
            _log.debug("export_min_score parse failed", exc_info=True)
    if "cat_libs_enabled" in body:
        patch["cat_libs_enabled"] = bool(body["cat_libs_enabled"])
    if "collect_pages" in body:
        try:
            patch["collect_pages"] = max(
                0, min(sourcepool.MAX_PAGES, int(body["collect_pages"])))
        except (TypeError, ValueError):
            _log.debug("collect_pages parse failed", exc_info=True)
    data = sourcepool.save_settings(patch)
    from app import config
    data["cat_libs"] = await asyncio.to_thread(
        sourcepool.sync_category_libs, config)
    return _ok(data)


@router.post("/v/api/ext/sourcepool/snapshot-url")
async def ext_sourcepool_snapshot_url(request: Request):
    from app import _managed_task
    body = await _body(request)
    url = str(body.get("url") or "").strip()
    if not url.startswith(("http://", "https://")):
        return _err("快照地址需以 http(s):// 开头")
    if sourcepool.task_busy():
        return _err("已有源池任务在运行，先等它结束或点停止", 409)
    _managed_task(sourcepool.download_snapshot(url),
                  name="sourcepool-snapshot")
    return _ok({"started": True})


@router.post("/v/api/ext/sourcepool/snapshot-upload")
async def ext_sourcepool_snapshot_upload(request: Request):
    filename = str(request.query_params.get("filename") or "snapshot.db.gz")
    declared = request.headers.get("content-length") or ""
    if declared.isdigit() and int(declared) > sourcepool.MAX_SNAPSHOT_BYTES:
        return _err("快照超过 300MB 上限，未导入")
    tmp = None
    try:
        fd, tmp_name = tempfile.mkstemp(prefix="pool-snap-", suffix=".bin")
        tmp = Path(tmp_name)
        written = 0
        with os.fdopen(fd, "wb") as fh:
            async for chunk in request.stream():
                written += len(chunk)
                if written > sourcepool.MAX_SNAPSHOT_BYTES:
                    return _err("快照超过 300MB 上限，未导入")
                fh.write(chunk)
        if written == 0:
            return _err("上传内容为空")
        data = await asyncio.to_thread(tmp.read_bytes)
        result = await asyncio.to_thread(
            sourcepool.import_snapshot_bytes, data, filename)
        return _ok(result)
    except sourcepool.PoolError as exc:
        return _err(str(exc))
    finally:
        if tmp is not None:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                _log.debug("snapshot upload tmp cleanup failed",
                           exc_info=True)


@router.get("/v/api/ext/sourcepool/export-info")
async def ext_sourcepool_export_info(request: Request):
    await _require_admin(request)
    from app import config
    base = f"{request.url.scheme}://{request.url.netloc}"
    data = await asyncio.to_thread(sourcepool.export_info, config, base)
    return _ok(data)


@router.get("/v/api/ext/sourcepool/export.json")
async def ext_sourcepool_export(request: Request):
    """局域网自更新端点：export_token 校验（TVBox 扫码订阅用）。"""
    token = str(request.query_params.get("token") or "")
    if not token or token != str(
            sourcepool.settings().get("export_token") or ""):
        return _err("导出令牌不正确", 401)
    from app import config
    doc, _meta = await asyncio.to_thread(sourcepool.export_tvbox, config)
    return JSONResponse(doc)
