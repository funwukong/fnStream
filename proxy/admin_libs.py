"""版本更新/虚拟库/账号 ACL 域（阶段 3 从 admin_api.py 拆出）。"""
from __future__ import annotations

import asyncio
import json

from fastapi import APIRouter, Depends, Request

import catalog as catalogmod
import charts as chartmod
import fnusers as fnusersmod
import updater
import vlibs as vlibsmod
from admin_common import _require_admin_write
from catalog import catalog
from fnlog import get_logger
from t4_browser import LIB_GUID as T4_LIB_GUID
from t4_browser import LIB_TITLE as T4_LIB_TITLE

_log = get_logger("app")

router = APIRouter(dependencies=[Depends(_require_admin_write)])


# --------------------------------------------------------------- 版本更新
@router.get("/v/api/ext/update/check")
async def ext_update_check(request: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    force = request.query_params.get("force") in ("1", "true", "yes")
    return await updater.check(force=force)


@router.get("/v/api/ext/update/status")
async def ext_update_status(request: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return updater.status()


@router.post("/v/api/ext/update/now")
async def ext_update_now(request: Request):
    # 仅管理台显式触发；下载校验后交给 fnOS 应用中心正规升级（会短暂重启服务）。
    # P0-2：鉴权由路由级写接口门统一负责（须带有效管理令牌），旧的
    # x-fnmedia-admin 自定义头是可伪造的静态值，不再作为凭证。
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        body = await request.json()
    except Exception:
        _log.debug("ext_update_now failed", exc_info=True)
        body = {}
    if body.get("confirm") is not True:
        return JSONResponse({"code": 403,
                             "msg": "需要在管理页显式确认后才能执行更新"},
                            status_code=403)
    return await updater.start_update()


@router.post("/v/api/ext/source/priority")
async def ext_source_priority(request: Request):
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    mapping = body.get("priority") if isinstance(body.get("priority"), dict) else body
    ok, msg = await asyncio.to_thread(
        config.set_source_priority,
        mapping if isinstance(mapping, dict) else {})
    if "prefer_quality_source" in body:
        await config.save_async(
            {"prefer_quality_source": bool(body["prefer_quality_source"])})
    return {"code": 0 if ok else 400, "msg": msg,
            "data": {"source_priority": config.source_priorities()}}


def _virtual_lib_list() -> list[dict]:
    """供管理台展示的虚拟媒体库清单（全部注入库），含显隐与排序。"""
    from app import CATALOG_LIB_GUIDS, CHART_LIB_GUIDS, catalog_enabled, chart_cache, charts_enabled, config, standalone_lib_guid, standalone_lib_name, standalone_sources_active, t4_browser  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    out = []
    out.append({"guid": T4_LIB_GUID, "key": vlibsmod.K_T4, "title": T4_LIB_TITLE,
                "kind": "t4", "group": "t4", "enabled": bool(t4_browser.sources()),
                "count": len(t4_browser.sources())})
    for cat, title, _c in chartmod.CHART_CATEGORIES:
        out.append({"guid": CHART_LIB_GUIDS[cat],
                    "key": vlibsmod.make_key(vlibsmod.K_CHART, cat),
                    "title": title, "kind": "chart",
                    "group": "hot", "enabled": charts_enabled(),
                    "count": len(chart_cache.items(cat))})
    for cat, title, _c in catalogmod.visible_categories():
        is_welfare = cat in catalogmod.WELFARE_CATS
        available = catalog.available(cat)
        out.append({"guid": CATALOG_LIB_GUIDS[cat],
                    "key": vlibsmod.make_key(vlibsmod.K_CATALOG, cat),
                    "title": title, "kind": "catalog",
                    "group": "catalog",
                    "enabled": available and (catalogmod._welfare_on() if is_welfare else catalog_enabled()),
                    "count": catalog.total(cat) if available else 0,
                    # 建库中只在路由重建真正进行时显示；扫描完成后仍无路由
                    # 说明当前启用的资源站没有该类目，前端要显示“暂无可用分类”
                    # 而不是永远转圈的“建库中…”。
                    "building": bool(getattr(catalog, "_refreshing", False)),
                    "scanned": bool(getattr(catalog, "_updated", 0))})
    for s in standalone_sources_active():
        _is_db = str(s.get("kind") or "") == "dblib"
        _count = int(s.get("db_count") or 0) if _is_db else 0
        out.append({"guid": standalone_lib_guid(s["id"]),
                    "key": vlibsmod.make_key(vlibsmod.K_STANDALONE, s["id"]),
                    "title": standalone_lib_name(s), "kind": "standalone",
                    "group": "standalone",
                    "enabled": True if _is_db else
                    catalog.standalone_available(s["id"]),
                    "count": _count})
    # >>> PRIVATE:CATVOD
    try:
        import xlib
        from app import _xlib_active_cats  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        for cat in _xlib_active_cats():
            out.append({"guid": xlib.lib_guid(cat["id"]),
                        "key": vlibsmod.make_key(vlibsmod.K_XLIB, cat["id"]),
                        "title": cat["title"], "kind": "xlib",
                        "group": "xlib", "enabled": True, "count": 0})
    except Exception:
        _log.debug("_virtual_lib_list failed", exc_info=True)
        pass
    # <<< PRIVATE:CATVOD
    # 红果已移除：虚拟库清单不再含红果卡。
    hidden = vlibsmod.hidden_libs()
    pinned = config.pinned_lib_guids()
    order = vlibsmod.lib_order()
    for d in out:
        d["hidden"] = d["key"] in hidden
        d["pinned"] = d["guid"] in pinned
        try:
            d["order"] = order.index(d["key"])
        except ValueError:
            d["order"] = -1
    return out


@router.get("/v/api/ext/libs")
async def ext_libs(request: Request):
    from app import app, catalog_enabled, charts_enabled, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return {"code": 0, "msg": "", "data": {
        "hot_enabled": charts_enabled(),
        "catalog_enabled": catalog_enabled(),
        "libs": _virtual_lib_list(),
        "placement": vlibsmod.lib_placement_default(),
        "anchor": vlibsmod.lib_anchor(),
        "order": vlibsmod.lib_order()}}


@router.post("/v/api/ext/lib/pin")
async def ext_lib_pin(request: Request):
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    guid = str(body.get("guid") or "")
    on = bool(body.get("pinned"))
    ok, msg = await asyncio.to_thread(config.set_lib_pinned, guid, on)
    return {"code": 0 if ok else 400, "msg": msg,
            "data": {"pinned_libs": sorted(config.pinned_lib_guids())}}


@router.get("/v/api/ext/accounts")
async def ext_accounts(request: Request):
    """子账号列表（从飞牛官方数据库只读读取）+ 每个账号的允许库列表。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    accounts = fnusersmod.list_users()
    out = []
    for a in accounts:
        allowed = vlibsmod.account_allowlist(a["guid"])
        # fnusers 给的是 name，管理页按 username 读，这里补齐
        out.append({**a, "username": a.get("name") or a["guid"],
                    "allowed": allowed, "configured": allowed is not None})
    return {"code": 0, "msg": "", "data": {"accounts": out,
                                           "acl_default_visible": vlibsmod.acl_default_visible(),
                                           "acl_default_online": vlibsmod.acl_default_online()}}


@router.post("/v/api/ext/account/acl")
async def ext_account_acl(request: Request):
    """设置某账号允许看到的虚拟库（allow: [库键, ...]，空列表=不允许看任何
    虚拟库；不传/传 null=取消限制，改回默认：fail-open 下默认可见）。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json() if request.headers.get("content-type", "").startswith("application/json") else {}
    ok, msg = await asyncio.to_thread(
        vlibsmod.set_account_acl, body.get("guid"), body.get("allow", None))
    return {"code": 0 if ok else 1, "msg": msg}


@router.post("/v/api/ext/account/defaults")
async def ext_account_defaults(request: Request):
    """设置未配置账号的默认可见性（acl_default_visible / acl_default_online）。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json() if request.headers.get("content-type", "").startswith("application/json") else {}
    # 只 patch 改动的两键：旧写法整份 get() 深拷贝再 save(cfg) 全键回写，
    # 既贵又会把并发期间的其它改动用旧快照覆盖回去。
    patch = {}
    if "acl_default_visible" in body:
        patch["acl_default_visible"] = bool(body["acl_default_visible"])
    if "acl_default_online" in body:
        patch["acl_default_online"] = bool(body["acl_default_online"])
    if patch:
        await config.save_async(patch)
    return {"code": 0, "msg": "ok"}


@router.get("/v/api/ext/local-libs")
async def ext_local_libs(request: Request):
    """返回官方本地库的 guid/name 列表（供“after”锚点选择）。"""
    from app import _all_virtual_lib_guids, app, up_client  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    libs = []
    try:
        client = up_client(request)
        r = await client.get("http://localhost/v/api/v1/mediadb/list")
        data = r.json()
        vlib_guids = _all_virtual_lib_guids()
        for d in (data.get("data") or []):
            if d.get("guid") in vlib_guids:
                continue
            libs.append({"guid": d.get("guid"),
                         "name": d.get("name") or d.get("mdb_name")})
    except Exception:
        _log.debug("ext_local_libs failed", exc_info=True)
        pass
    return {"code": 0, "msg": "", "data": {"libs": libs}}


@router.post("/v/api/ext/lib/visibility")
async def ext_lib_visibility(request: Request):
    """设置某个虚拟媒体库的全局显隐（管理员级，不分账号）。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json() if request.headers.get("content-type", "").startswith("application/json") else {}
    ok, msg = await asyncio.to_thread(
        vlibsmod.set_hidden, body.get("key"),
        bool(body.get("hidden", False)))
    return {"code": 0 if ok else 1, "msg": msg}


@router.post("/v/api/ext/lib/order")
async def ext_lib_order(request: Request):
    """保存虚拟媒体库自定义顺序（order: [库键, ...]）和相对本地库位置
    （placement: front/back/after；after 时可带 anchor 本地库 guid）。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json() if request.headers.get("content-type", "").startswith("application/json") else {}
    ok, msg = await asyncio.to_thread(
        vlibsmod.set_order, body.get("order"), body.get("placement"),
        body.get("anchor"))
    return {"code": 0 if ok else 1, "msg": msg}
