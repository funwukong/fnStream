"""管理页/catvod/源健康画像/linepredict 域（阶段 3 从 admin_api.py 拆出）。

catvod 与 drpy 块保留 PRIVATE 标记，公开构建剥离后其余路由照常。
"""
from __future__ import annotations

import asyncio
import gzip
import hashlib
import json
import os

from fastapi import APIRouter, Depends, Request, Response
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, StreamingResponse

import chartbind
import features
import linepredict
import providers
import sourcehealth
from admin_common import _require_admin, _require_admin_write
from fnlog import get_logger

_log = get_logger("app")

router = APIRouter(dependencies=[Depends(_require_admin_write)])


# ---- 管理页响应优化：预压缩 + ETag/304 --------------------------------------
# 管理页是一份 ~172KB 的内联 HTML（编译期常量，不含任何令牌/会话数据）。
# 原先每打开一次都完整下载 172KB 且 Cache-Control: no-store 让浏览器永不缓存。
# 现改为：
#   1) 首次请求时用 gzip 压一次并缓存字节（172KB → ~49KB，-71%），
#      之后每请求直接返回缓存字节，无额外 CPU；
#   2) 用内容摘要做 ETag，Cache-Control 改成 no-cache（每次协商校验）：
#      内容没变就直接 304，浏览器不发响应体；
#   3) Vary: Accept-Encoding，避免压缩/未压缩版本被中间层串味。
_ADMIN_ETAG: str | None = None
_ADMIN_GZIP: bytes | None = None


def _admin_page_assets() -> tuple[str, bytes]:
    """返回 (ETag, gzip 字节)；两者按 ADMIN_HTML 内容算一次后缓存。"""
    global _ADMIN_ETAG, _ADMIN_GZIP
    from admin_ui import ADMIN_HTML
    if _ADMIN_ETAG is None:
        raw = ADMIN_HTML.encode("utf-8")
        _ADMIN_ETAG = '"' + hashlib.md5(raw).hexdigest() + '"'
        _ADMIN_GZIP = gzip.compress(raw, 9)
    return _ADMIN_ETAG, _ADMIN_GZIP or b""


@router.get("/v/online-admin")
async def admin_page(request: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    from admin_ui import ADMIN_HTML
    etag, gz = _admin_page_assets()
    headers = {"Cache-Control": "no-cache", "ETag": etag,
               "Vary": "Accept-Encoding"}
    # 协商缓存：内容未变（同一构建）直接 304，不传响应体。
    if request.headers.get("if-none-match") == etag:
        return Response(status_code=304, headers=headers)
    if "gzip" in request.headers.get("accept-encoding", "").lower():
        headers["Content-Encoding"] = "gzip"
        return Response(gz, media_type="text/html; charset=utf-8",
                        headers=headers)
    return Response(ADMIN_HTML, media_type="text/html; charset=utf-8",
                    headers=headers)



# >>> PRIVATE:CATVOD
# ---------------- 小雅网盘 HTTP 配置与 xlib 播放 ----------------
import catvod as _catvod

def _catvod_gate():
    return None
@router.get("/v/api/ext/catvod/credentials",
                  dependencies=[Depends(_require_admin)])
async def catvod_credentials_get():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return JSONResponse({"code": 0, "msg": "",
                         "data": _catvod.private_status()})

@router.post("/v/api/ext/catvod/credentials")
async def catvod_credentials_save(request: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    try:
        st = await asyncio.to_thread(
            _catvod.save_credentials,
            body.get("server"), body.get("username"), body.get("password"))
        return JSONResponse({"code": 0, "msg": "已保存并生效", "data": st})
    except Exception as exc:  # noqa: BLE001
        _log.debug("catvod_credentials_save failed", exc_info=True)
        return JSONResponse({"code": 500, "msg": str(exc)[:200],
                             "data": None}, status_code=500)

@router.get("/v/ext/xlib/play")
async def xlib_play(g: str, i: int = 0):
    """小雅分类库播放：用 AList /api/fs/get 取最终公网 CDN 直链，302 客户端直连。
    NAS 到该 CDN 不通，故服务端不代流，只做签名与跳转。"""
    from app import _xlib_on, app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    gate_r = _catvod_gate()
    if gate_r:
        return gate_r
    if not _xlib_on():
        return JSONResponse({"code": 403, "msg": "小雅库未启用"}, status_code=403)
    import xlib as _xl
    found = _xl.library.by_guid(g)
    if not found:
        return JSONResponse({"code": 404, "msg": "影片不在索引"}, status_code=404)
    files = await _xl.library.show_files(found["show"])
    if not files:
        return JSONResponse({"code": 404, "msg": "无视频文件"}, status_code=404)
    i = max(0, min(i, len(files) - 1))
    try:
        url = await _xl.library.signed_raw(files[i])
    except Exception as exc:  # noqa: BLE001
        _log.debug("xlib_play failed", exc_info=True)
        return JSONResponse({"code": 502, "msg": str(exc)[:200]}, status_code=502)
    return RedirectResponse(url, status_code=302,
                            headers={"Cache-Control": "no-store"})
# <<< PRIVATE:CATVOD

# >>> PRIVATE:DRPY
# ---------------- drpyS JS 爬虫（Node sidecar，仅完整构建） ----------------
if features.DRPY:
    import drpy as _drpy

    def _drpy_src(sid: str):
        from app import config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        for s in config.all_sources():
            if s.get("drpy") and s.get("id") == sid:
                return s
        return None

    def _drpy_gate():
        if not _drpy.available():
            return JSONResponse(
                {"code": 503, "msg": "JS 爬虫运行时不可用（缺 Node/规则脚本）", "data": None},
                status_code=503)
        return None

    @router.get("/v/api/ext/drpy/status")
    async def drpy_status():
        from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        sites = [{"id": s.get("id"), "name": s.get("name"),
                  "enabled": bool(s.get("enabled"))}
                 for s in config.all_sources() if s.get("drpy")]
        return JSONResponse({"code": 0, "msg": "", "data": {
            "available": _drpy.available(), "sites": sites}})

    @router.get("/v/api/ext/drpy/home")
    async def drpy_home(sid: str):
        from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        g = _drpy_gate()
        if g:
            return g
        src = _drpy_src(sid)
        if not src:
            return JSONResponse({"code": 404, "msg": "未知 JS 源"}, status_code=404)
        try:
            site = providers._drpy_site(src)
            home = await asyncio.to_thread(_drpy.home, site)
            return JSONResponse({"code": 0, "msg": "", "data": {
                "classes": catalogmod.filter_category_list(home.get("class", [])), "filters": home.get("filters", {})}})
        except Exception as exc:  # noqa: BLE001
            _log.debug("drpy_home failed: sid=%s", sid, exc_info=True)
            return JSONResponse({"code": 500, "msg": str(exc)[:200], "data": None})

    @router.get("/v/api/ext/drpy/category")
    async def drpy_category(sid: str, tid: str, pg: int = 1):
        from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        g = _drpy_gate()
        if g:
            return g
        src = _drpy_src(sid)
        if not src:
            return JSONResponse({"code": 404, "msg": "未知 JS 源"}, status_code=404)
        try:
            res = await asyncio.to_thread(_drpy.category, providers._drpy_site(src), tid, pg)
            return JSONResponse({"code": 0, "msg": "", "data": res})
        except Exception as exc:  # noqa: BLE001
            _log.debug("drpy_category failed: sid=%s tid=%s", sid, tid, exc_info=True)
            return JSONResponse({"code": 500, "msg": str(exc)[:200], "data": None})

    @router.get("/v/api/ext/drpy/detail")
    async def drpy_detail(sid: str, vid: str):
        from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        g = _drpy_gate()
        if g:
            return g
        src = _drpy_src(sid)
        if not src:
            return JSONResponse({"code": 404, "msg": "未知 JS 源"}, status_code=404)
        try:
            det = await asyncio.to_thread(_drpy.detail, providers._drpy_site(src), vid)
            eps = _drpy.parse_episodes(det)
            return JSONResponse({"code": 0, "msg": "",
                                 "data": {"vod": det, "episodes": eps}})
        except Exception as exc:  # noqa: BLE001
            _log.debug("drpy_detail failed: sid=%s vid=%s", sid, vid, exc_info=True)
            return JSONResponse({"code": 500, "msg": str(exc)[:200], "data": None})

    @router.get("/v/api/ext/drpy/play")
    async def drpy_play(sid: str, vid: str, flag: str = ""):
        from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        g = _drpy_gate()
        if g:
            return g
        src = _drpy_src(sid)
        if not src:
            return JSONResponse({"code": 404, "msg": "未知 JS 源"}, status_code=404)
        try:
            res = await asyncio.to_thread(_drpy.play, providers._drpy_site(src), flag, vid)
            return JSONResponse({"code": 0, "msg": "", "data": res})
        except Exception as exc:  # noqa: BLE001
            _log.debug("drpy_play failed: sid=%s vid=%s", sid, vid, exc_info=True)
            return JSONResponse({"code": 500, "msg": str(exc)[:200], "data": None})

    @router.get("/v/api/ext/drpy/remote")
    async def drpy_remote_list():
        from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        return JSONResponse({"code": 0, "msg": "",
                             "data": {"available": _drpy.available(),
                                      "sites": await asyncio.to_thread(_drpy.remote_status)}})

    @router.post("/v/api/ext/drpy/remote-toggle")
    async def drpy_remote_toggle(request: Request):
        from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        try:
            body = await request.json()
        except Exception:
            _log.debug("drpy_remote_toggle failed", exc_info=True)
            body = {}
        key, on = str(body.get("key", "")), bool(body.get("enabled"))
        ok = await asyncio.to_thread(_drpy.set_remote_enabled, key, on)
        if not ok:
            return JSONResponse(
                {"code": 409, "msg": "规则脚本未就绪，无法启用（可先重试下载）"},
                status_code=409)
        await asyncio.to_thread(config.load)
        try:
            import providers as _prov
            _prov.forget_drpy_source("drpy-sub-" + key)
        except (ImportError, AttributeError, TypeError, ValueError):
            _log.debug("forget drpy browse failed", exc_info=True)
        return JSONResponse({"code": 0, "msg": "", "data": {"key": key, "enabled": on}})

    @router.post("/v/api/ext/drpy/remote-remove")
    async def drpy_remote_remove(request: Request):
        from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        try:
            body = await request.json()
        except Exception:
            _log.debug("drpy_remote_remove failed", exc_info=True)
            body = {}
        key = str(body.get("key", ""))
        if not key or not await asyncio.to_thread(_drpy.remove_remote, key):
            return JSONResponse({"code": 404, "msg": "未知远程 JS 源"}, status_code=404)
        await asyncio.to_thread(config.load)
        try:
            import providers as _prov
            _prov.forget_drpy_source("drpy-sub-" + key)
        except (ImportError, AttributeError, TypeError, ValueError):
            _log.debug("forget drpy browse failed", exc_info=True)
        return JSONResponse({"code": 0, "msg": "", "data": {"key": key}})

    @router.post("/v/api/ext/drpy/remote-retry")
    async def drpy_remote_retry(request: Request):
        from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        try:
            body = await request.json()
        except Exception:
            _log.debug("drpy_remote_retry failed", exc_info=True)
            body = {}
        key = str(body.get("key", ""))
        res = await asyncio.to_thread(_drpy.retry_remote_script, key)
        if not res.get("ok"):
            return JSONResponse({"code": 502, "msg": res.get("error", "下载失败")},
                                status_code=502)
        return JSONResponse({"code": 0, "msg": "", "data": res})
# <<< PRIVATE:DRPY




# ---------------- 在线源健康画像（成功率/延迟，自动降权，通用能力） ----------------
@router.get("/v/api/ext/source-health")
async def source_health():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    snap = sourcehealth.snapshot()
    # 按健康等级、成功率、延迟排序输出，便于管理页展示
    rows = sorted(
        snap.values(),
        key=lambda s: (s.get("grade", 1),
                       -s.get("success_rate", 0),
                       s.get("avg_latency", 99)))
    return JSONResponse({"code": 0, "data": {"sources": rows}})


@router.post("/v/api/ext/source-health/reset")
async def source_health_reset(request: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        body = await request.json()
    except Exception:
        _log.debug("source_health_reset failed", exc_info=True)
        body = {}
    await asyncio.to_thread(sourcehealth.reset, (body or {}).get("key"))
    return JSONResponse({"code": 0})


# ---------------- 本片线路预测（linepredict）：海报预热→本片最快线→秒播 ----------------
# 上游 v0.2.68/69 移植。reset 只清预测缓存，不动竞速最快线记忆；
# 状态里的 chart_bindings 为 chartbind 持久化绑定计数。
@router.get("/v/api/ext/linepredict")
async def linepredict_status():
    """返回当前已预测的本片最快线数与在途预热数（调试/管理页用）。"""
    from app import app, config, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return JSONResponse({"code": 0, "data": {
        "remembered": linepredict.count(),
        "inflight": linepredict.inflight_count(),
        "recent": [dict(r, title=(store.get_title_by_guid(r.get("og", "")) or {}
                                  ).get("title", r.get("og", "")[:12]))
                   for r in linepredict.snapshot(40)],
        "config": {
            "enabled": bool(config.read("linepredict_enabled",True)),
            "max_lines": int(config.read("linepredict_max_lines",2) or 2),
            "ttl_min": int(config.read("linepredict_ttl_min",30) or 30),
            "zero_race": bool(config.read("linepredict_zero_race",True)),
            "browse_probe": bool(config.read("browse_probe",True)),            "prewarm_mode": str(config.read("prewarm_mode","realtime")),
            "chart_bindings": chartbind.bind_store.status()}}})


@router.post("/v/api/ext/linepredict/config")
async def linepredict_config(request: Request):
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    patch = {}
    if "enabled" in body:
        patch["linepredict_enabled"] = bool(body["enabled"])
    if "max_lines" in body:
        try:
            patch["linepredict_max_lines"] = min(3, max(1, int(body["max_lines"])))
        except (TypeError, ValueError):
            pass
    if "ttl_min" in body:
        # 管理页开关新增：预测缓存有效期（分钟），与已有 enabled/max_lines 同端点。
        try:
            patch["linepredict_ttl_min"] = min(120, max(5, int(body["ttl_min"])))
        except (TypeError, ValueError):
            pass
    if "zero_race" in body:
        # 零竞速直出开关：关时恢复旧行为（预测线只作竞速候选排序种子）。
        patch["linepredict_zero_race"] = bool(body["zero_race"])
    if "browse_probe" in body:
        patch["browse_probe"] = bool(body["browse_probe"])
    if patch:
        await config.save_async(patch)
    return JSONResponse({"code": 0, "data": patch})


@router.post("/v/api/ext/linepredict/reset")
async def linepredict_reset():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    await asyncio.to_thread(linepredict.reset)
    return JSONResponse({"code": 0})
