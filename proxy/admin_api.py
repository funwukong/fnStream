#!/usr/bin/env python3
"""管理 API（/v/api/ext/* 管理端点）。

P2 拆分：从 proxy/app.py 抽出（行为零变化）。本模块不得反向依赖 app.py
的运行时单例；与 app.py 共享的名字在各函数内经 ``from app import ...``
延迟导入（避免循环导入，同时保留测试对 appmod.<name> 的 patch 点）。
"""
from __future__ import annotations

from fastapi.responses import HTMLResponse
from fastapi.responses import JSONResponse
from fastapi.responses import RedirectResponse
from fastapi import Depends
from fastapi import Request
from fastapi import Response
from fastapi.responses import StreamingResponse
from t4_browser import LIB_GUID as T4_LIB_GUID
from t4_browser import LIB_TITLE as T4_LIB_TITLE
import admin_auth as admin_authmod
import asyncio
import base64
import gzip
import hashlib
import os
from catalog import catalog
import catalog as catalogmod
import config as cfgmod
import chartbind
import charts as chartmod
import domain_heal as domain_heal_mod
import features
import fnusers as fnusersmod
from follow import follow_list
import hgdj as hgdjmod
import hongguo_engine
from hot import hot_cache
import httpx
import inject as inj
import json
import linepredict
import live as livemod
from store import make_guid
from store import media_guid
import metadata as metadata_mod
import netutil
import os
import providers
import re
import resume_diag as resume_diagmod
import sourcehealth
import threading
import time
import updater
import urllib.parse
import vlibs as vlibsmod

from fnlog import get_logger

_log = get_logger("app")  # 与 app._log 同一 logger 对象

from fastapi import APIRouter

from admin_common import (AdminDenied, _ADMIN_LOGIN_LIMITER,
                          _SESSION_COOKIE, _SESSION_PATH,
                          _admin_client_key, _admin_limiter_from_config,
                          _admin_token_from_request, _require_admin,
                          _require_admin_write, _set_session,
                          admin_denied_response)
from admin_common import (PLUGIN_PERMISSIONS, _heal_fetch, _plugin_ack_gate,
                          _sync_guoapp_live_source)

admin_router = APIRouter(dependencies=[Depends(_require_admin_write)])

# 阶段 3 按域拆分：缓存管理域路由（admin_cache）挂到同一 admin_router
# 依赖链下；名字重导出保持 app.py / 测试的 import 面不变。
import admin_cache as _admin_cache_mod
import admin_token as _admin_token_mod
import admin_status as _admin_status_mod
import admin_continue as _admin_continue_mod
import admin_libs as _admin_libs_mod
import admin_config as _admin_config_mod
import admin_source as _admin_source_mod
import admin_idj as _admin_idj_mod
import admin_import as _admin_import_mod
import admin_misc as _admin_misc_mod
import admin_pan as _admin_pan_mod
import admin_health as _admin_health_mod
import admin_dblib as _admin_dblib_mod
import admin_sourcepool as _admin_sourcepool_mod
import admin_device as _admin_device_mod
import admin_fongmi as _admin_fongmi_mod
from admin_device import (ext_device_accounts, ext_device_code,  # noqa: F401
                          ext_device_devices, ext_device_pair,
                          ext_device_revoke)
from admin_misc import (_admin_page_assets, admin_page, linepredict_config,
                        linepredict_reset, linepredict_status, source_health,
                        source_health_reset)
# >>> PRIVATE:CATVOD
from admin_misc import catvod_credentials_get, catvod_credentials_save, xlib_play  # noqa: F401
# <<< PRIVATE:CATVOD
from admin_pan import (_json_body, _pan_cookie, _pan_list, _pan_logout,
                       _pan_m3u8_absolutize, _pan_mod, _pan_poll,
                       _pan_qr_start, _pan_resolve, _pan_stream, pan_ali_cookie,
                       pan_ali_cred, pan_ali_list, pan_ali_logout, pan_ali_play,
                       pan_ali_qr_poll, pan_ali_qr_start, pan_ali_resolve,
                       pan_cache_clear, pan_cookie, pan_detect, pan_list,
                       pan_logout, pan_page, pan_play, pan_qr_poll, pan_qr_start,
                       pan_resolve, pan_status, pan_uc_cookie, pan_uc_list,
                       pan_uc_logout, pan_uc_play, pan_uc_qr_poll, pan_uc_qr_start,
                       pan_uc_resolve, pansou_share, pansou_status)
from admin_import import (ext_adfilter_replace_rules, ext_adfilter_status,
                          ext_adfilter_toggle, ext_import_subscription,
                          ext_import_tvbox, ext_source_import_file,
                          ext_source_update, ext_subscriptions_list,
                          ext_subscriptions_refresh_days,
                          ext_subscriptions_refresh_now)
# >>> PRIVATE:IDJ
from admin_idj import (_FAILED_RETEST_DELAY_S, _delete_failed_probe_results,
                       _forget_deleted_idj_sources, _probe_snapshot,
                       _run_guoapp_probe, _run_idj_probe,
                       _schedule_failed_retest, ext_guoapp_check_updates,
                       ext_guoapp_health_probe, ext_guoapp_install,
                       ext_guoapp_remove, ext_guoapp_status,
                       ext_guoapp_subscription, ext_guoapp_toggle,
                       ext_idj_bulk_toggle, ext_idj_dedupe,
                       ext_idj_health_probe, ext_idj_remote_remove,
                       ext_idj_remote_toggle, ext_idj_standalone_clear,
                       ext_idj_status, ext_idj_subscription_remove,
                       ext_idj_subscription_update, ext_import_idj,
                       ext_sub_bulk)
# <<< PRIVATE:IDJ
from admin_source import (_is_pure_cms, _schedule_routes_refresh,
                          ext_source_add,
                          ext_source_delete, ext_source_diagnose,
                          ext_source_export, ext_source_health_check,
                          ext_source_loose, ext_source_probe_cancel,
                          ext_source_probe_start, ext_source_probe_status,
                          ext_source_refresh, ext_source_restore,
                          ext_source_standalone, ext_source_test,
                          ext_source_test_all, ext_t4_diagnose)
# >>> PRIVATE:ADULT
from admin_source import ext_source_adult  # noqa: F401
# <<< PRIVATE:ADULT
from admin_config import (ext_config_restore, ext_config_restore_preview,
                          ext_get_config, ext_junk_keywords, ext_online,
                          ext_reset_config, ext_reset_subscriptions,
                          ext_set_config,
                          ext_set_source_proxy, ext_set_subscription_proxy)
from admin_libs import (_virtual_lib_list, ext_account_acl,
                        ext_account_defaults, ext_accounts, ext_lib_order,
                        ext_lib_pin, ext_lib_visibility, ext_libs,
                        ext_local_libs, ext_source_priority,
                        ext_update_check, ext_update_now, ext_update_status)
from admin_continue import (ext_continue, ext_favorite_enrich,
                            ext_follow_check, ext_follow_list,
                            ext_follow_set, ext_source_heal,
                            ext_source_health, ext_source_health_reset)
from admin_status import (_acceptance_events, _features_snapshot,
                          _seg_direct_hits, _sidecar_stats,
                          ext_acceptance_clear, ext_acceptance_report,
                          ext_acceptance_start,
                          ext_cache_auto_clear_status, ext_diag_resume,
                          ext_install_check, ext_source_quality, ext_status)
from admin_token import (ext_admin_login, ext_admin_token_custom,
                         ext_admin_token_reveal, ext_admin_token_rotate,
                         ext_admin_token_status,
                         ext_config_export)
from admin_dblib import (ext_dblib_browse, ext_dblib_list,  # noqa: F401
                         ext_dblib_remove, ext_dblib_toggle,
                         ext_dblib_update, ext_dblib_upload)
from admin_cache import (_cache_sizes, _memory_cache_status,
                         ext_cache_clear, ext_cache_memory,
                         ext_cache_status, ext_titles_cache,
                         ext_titles_cache_clear)


@admin_router.get("/v/api/ext/whoami")
async def ext_whoami(request: Request):
    """回显当前请求被判定为哪种客户端，供在出问题的设备上打开管理台自检。"""
    from app import _client_of, app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    cl = _client_of(request)
    return {"code": 0, "msg": "", "data": {
        "kind": cl.kind, "label": cl.label, "is_tv": cl.is_tv,
        "is_mobile": cl.is_mobile, "is_web": cl.is_web,
        "strict_card": cl.strict_card,
        "ua": request.headers.get("user-agent", "")}}


@admin_router.get("/v/api/ext/live")
async def ext_live(request: Request):
    """实时播放诊断：各端最近请求、当前播放会话、转发来源与错误。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return {"code": 0, "msg": "", "data": livemod.snapshot()}


@admin_router.post("/v/api/ext/live/clear")
async def ext_live_clear(request: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    livemod.reset()
    return {"code": 0, "msg": "", "data": True}

# 缓存管理域（admin_cache）：在此位置挂载保持路由表顺序不变。
admin_router.include_router(_admin_cache_mod.router)
admin_router.include_router(_admin_token_mod.router)
admin_router.include_router(_admin_status_mod.router)
admin_router.include_router(_admin_continue_mod.router)
admin_router.include_router(_admin_libs_mod.router)


@admin_router.post("/v/api/ext/hot/refresh")
async def ext_hot_refresh(request: Request):
    from app import app, chart_cache, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    await chart_cache.refresh(force=True)
    try:
        if catalog.routes_stale():
            await asyncio.wait_for(
                catalog.refresh_routes(config.enabled_sources()), timeout=catalogmod.REFRESH_WAIT_TIMEOUT)
    except Exception:
        _log.debug("ext_hot_refresh failed", exc_info=True)
        pass
    return {"code": 0, "msg": "", "data": chart_cache.status()}


@admin_router.get("/v/api/ext/stats/library-checkup")
async def ext_library_checkup():
    """媒体库体检：各库可用/总量/子类、源启用与熔断。红果已移除。"""
    libs = []
    for cat, title, _mdb in catalogmod.CATALOG_CATEGORIES:
        libs.append({"cat": cat, "title": title,
                     "available": bool(catalog.available(cat)),
                     "total": catalog.total(cat),
                     "genres": len(catalog.subgenres(cat))})
    srcs = cfgmod.config.all_sources()
    return {"code": 0, "msg": "", "data": {
        "libraries": libs,
        "sources_total": len(srcs),
        "sources_enabled": sum(1 for x in srcs if x.get("enabled")),
        "hongguo": {"disabled": True, "enabled": False,
                    "running": False},
        "hgdj_refresh": hgdjmod.refresh_status()}}


@admin_router.get("/v/api/ext/stats/viewing")
async def ext_viewing_stats(days: int = 30):
    import history as historymod
    return {"code": 0, "msg": "", "data": historymod.viewing_stats(max(1, min(days, 365)))}


def _hgdj_removed() -> dict:
    """红果已移除的统一响应（旧前端/脚本调用时明确告知，不启动引擎）。"""
    return {"code": 400, "msg": "红果模块已移除",
            "data": {"disabled": True, "enabled": False}}


@admin_router.post("/v/api/ext/hgdj/diagnose")
async def ext_hgdj_diagnose(request: Request):
    """红果已移除：不再做环境检测、不启动引擎。"""
    return _hgdj_removed()


@admin_router.post("/v/api/ext/hgdj/install-node")
async def ext_hgdj_install_node(request: Request):
    """红果已移除：不再补装 Node。"""
    return _hgdj_removed()


@admin_router.post("/v/api/ext/hgdj/refresh")
async def ext_hgdj_refresh(request: Request):
    """红果已移除：不再建库。"""
    return _hgdj_removed()


@admin_router.get("/v/api/ext/zhibo/status")
async def ext_zhibo_status():
    """直播频道状态：开关/频道数/订阅状态（只读）。"""
    import zhibo as _zb
    _sync_guoapp_live_source()
    return {"code": 0, "msg": "", "data": _zb.status()}


@admin_router.post("/v/api/ext/zhibo/config")
async def ext_zhibo_config(request: Request):
    """直播开关/隐藏失效/播放方式（写端点，管理令牌由 admin_router 依赖守门）。"""
    import zhibo as _zb
    try:
        body = await request.json()
    except (ValueError, TypeError):
        _log.debug("ext_zhibo_config body parse failed", exc_info=True)
        body = {}
    patch = {}
    if isinstance(body, dict) and "enabled" in body:
        patch["zhibo_enabled"] = bool(body["enabled"])
    if isinstance(body, dict) and "hide_dead" in body:
        patch["zhibo_hide_dead"] = bool(body["hide_dead"])
    if isinstance(body, dict) and "direct" in body:
        patch["zhibo_direct"] = bool(body["direct"])
    if isinstance(body, dict) and "ua" in body:
        # 全局 UA：去首尾空白与换行（防 header 注入），清空=不用。
        patch["zhibo_ua"] = str(body["ua"] or "").strip() \
            .replace("\r", "").replace("\n", "")[:512]
    if isinstance(body, dict) and "ua_auto_proxy" in body:
        patch["zhibo_ua_auto_proxy"] = bool(body["ua_auto_proxy"])
    if isinstance(body, dict) and "auto_refresh" in body:
        patch["zhibo_auto_refresh"] = bool(body["auto_refresh"])
    if isinstance(body, dict) and "probe_enabled" in body:
        patch["zhibo_probe_enabled"] = bool(body["probe_enabled"])
        # 亲手勾/取消即记 optin，存量默认开不再冒充已勾选。
        patch["zhibo_probe_optin"] = True
    if isinstance(body, dict) and "probe_interval_hours" in body:
        try:
            patch["zhibo_probe_interval_hours"] = max(
                1, min(72, int(body["probe_interval_hours"])))
        except (TypeError, ValueError):
            _log.debug("zhibo probe interval parse failed", exc_info=True)
    if isinstance(body, dict) and any(
            isinstance(body.get(k), list) for k in
            ("selected_categories", "hidden_categories", "categories")):
        # 勾选后显示：新管理台发 selected_categories（勾选的
        # 实际分组，""=订阅未分组）+ present_categories（全部
        # 勾选框）；旧客户端发 hidden_categories（未勾清单）或
        # categories（勾选清单）同样翻译为勾选集。未呈现的
        # 存量勾选保留，hidden/固定类双写供回退旧包。
        _zb._ensure_groups_migrated()
        present = body.get("present_categories")
        present = present[:4096] if isinstance(present, list) else None
        if isinstance(body.get("selected_categories"), list):
            submitted = body["selected_categories"][:4096]
        elif isinstance(body.get("categories"), list):
            submitted = body["categories"][:4096]
            if present is None:
                present, _c = _zb._live_category_counts(
                    _zb._pool_snapshot()["rows"],
                    hide_dead=_zb.hide_dead())
                present = list(present) + list(submitted)
        else:
            if present is None:
                present, _c = _zb._live_category_counts(
                    _zb._pool_snapshot()["rows"],
                    hide_dead=_zb.hide_dead())
            hidden_norms = _zb._hidden_norms(
                body["hidden_categories"][:4096])
            submitted = [x for x in present
                         if _zb._category_norm(x) not in hidden_norms]
        selected, hidden = _zb.merge_selected_save(submitted, present)
        patch["zhibo_selected_categories"] = selected
        patch["zhibo_groups_v3_migrated"] = True
        patch["zhibo_hidden_categories"] = hidden
        patch["zhibo_categories"] = _zb.legacy_fixed_categories(selected)
        patch["zhibo_categories_v2"] = True
    if patch:
        await cfgmod.config.save_async(patch)
    return {"code": 0, "msg": "", "data": _zb.status()}


@admin_router.post("/v/api/ext/zhibo/refresh")
async def ext_zhibo_refresh(request: Request):
    """手动刷新全部自定义直播订阅（失败保留旧数据）。"""
    import zhibo as _zb
    data = await asyncio.to_thread(_zb.fetch_and_cache)
    _schedule_zhibo_probe("manual-refresh")
    return {"code": 0, "msg": "", "data": data}


async def _zhibo_body(request: Request) -> dict:
    try:
        body = await request.json()
    except (ValueError, TypeError):
        _log.debug("zhibo subscription body parse failed", exc_info=True)
        body = {}
    return body if isinstance(body, dict) else {}


@admin_router.post("/v/api/ext/zhibo/subscription/add")
async def ext_zhibo_subscription_add(request: Request):
    """添加自定义直播订阅（json/m3u/txt 自动识别，立即拉取一次）。"""
    import zhibo as _zb
    body = await _zhibo_body(request)
    try:
        data = await asyncio.to_thread(
            _zb.add_subscription, str(body.get("url") or ""))
    except ValueError as exc:
        return {"code": 400, "msg": str(exc), "data": _zb.status()}
    _schedule_zhibo_probe("subscription-added")
    return {"code": 0, "msg": "", "data": data}


@admin_router.post("/v/api/ext/zhibo/subscription/toggle")
async def ext_zhibo_subscription_toggle(request: Request):
    """启停单个自定义直播订阅。"""
    import zhibo as _zb
    body = await _zhibo_body(request)
    try:
        data = await asyncio.to_thread(
            _zb.set_subscription_enabled,
            str(body.get("id") or ""), bool(body.get("enabled")))
    except ValueError as exc:
        return {"code": 400, "msg": str(exc), "data": _zb.status()}
    if bool(body.get("enabled")):
        _schedule_zhibo_probe("subscription-enabled")
    return {"code": 0, "msg": "", "data": data}


@admin_router.post("/v/api/ext/zhibo/subscription/remove")
async def ext_zhibo_subscription_remove(request: Request):
    """删除单个自定义直播订阅（含其落盘数据）。"""
    import zhibo as _zb
    body = await _zhibo_body(request)
    try:
        data = await asyncio.to_thread(
            _zb.remove_subscription, str(body.get("id") or ""))
    except ValueError as exc:
        return {"code": 400, "msg": str(exc), "data": _zb.status()}
    return {"code": 0, "msg": "", "data": data}


@admin_router.post("/v/api/ext/zhibo/subscription/refresh")
async def ext_zhibo_subscription_refresh(request: Request):
    """刷新单个（带 id）或全部自定义直播订阅，失败保留旧数据。"""
    import zhibo as _zb
    body = await _zhibo_body(request)
    await asyncio.to_thread(
        _zb.refresh_subscriptions, None, str(body.get("id") or ""))
    _schedule_zhibo_probe("subscription-refreshed")
    return {"code": 0, "msg": "", "data": _zb.status()}

def _schedule_zhibo_probe(reason: str) -> None:
    """订阅成功后调度 NAS 测活一轮（失败只记日志不挡订阅结果）。"""
    try:
        import zhibo_probe as _zp
        _zp.schedule(reason)
    except (ImportError, RuntimeError):
        _log.debug("zhibo probe schedule failed", exc_info=True)


@admin_router.post("/v/api/ext/zhibo/probe")
async def ext_zhibo_probe(request: Request):
    """手动立即测活一轮（异步跑，状态看 zhibo/status.probe）。"""
    import zhibo as _zb
    import zhibo_probe as _zp
    started = _zp.schedule("manual", manual=True)
    return {"code": 0, "msg": "", "data": {
        "started": started, "probe": _zb.probe_status()}}


@admin_router.get("/v/api/ext/zhibo/tv/channels")
async def ext_zhibo_tv_channels(request: Request):
    """TV 直播列表（管理令牌路）：稳定顺序+每频道多条活线。

    设备路走 /v/api/ext/device/zhibo/channels（配对令牌）。
    线路 URL 属订阅内容，管理路显式验管理令牌，不走只读放行。
    """
    await _require_admin(request)
    import zhibo as _zb
    return {"code": 0, "msg": "", "data": _zb.tv_channels()}


@admin_router.get("/v/api/ext/device/zhibo/channels")
async def ext_device_zhibo_channels(request: Request):
    """TV 直播列表（设备配对路）：中间件已验设备令牌并注入身份。"""
    if not getattr(request.state, "is_device_request", False):
        return JSONResponse({"code": 401, "msg": "设备令牌无效或已撤销",
                             "data": None}, status_code=401)
    import zhibo as _zb
    return {"code": 0, "msg": "", "data": _zb.tv_channels()}


# 配置域（admin_config）：在此位置挂载保持路由表顺序不变。
admin_router.include_router(_admin_config_mod.router)


# 源管理域（admin_source）：在此位置挂载保持路由表顺序不变。
admin_router.include_router(_admin_source_mod.router)


# idj/guoapp 域（admin_idj）：在此位置挂载保持路由表顺序不变。
admin_router.include_router(_admin_idj_mod.router)


# 导入/订阅/adfilter 域（admin_import）：在此位置挂载保持路由表顺序不变。
admin_router.include_router(_admin_import_mod.router)

# 管理页/catvod/健康/linepredict 域与网盘域：在此位置挂载保持路由表顺序不变。
admin_router.include_router(_admin_misc_mod.router)
admin_router.include_router(_admin_pan_mod.router)
admin_router.include_router(_admin_health_mod.router)
# 本地 .db 独立库域（admin_dblib）：上传/启停/删除/改名/浏览。
admin_router.include_router(_admin_dblib_mod.router)
# 源池域（admin_sourcepool，新增模块）：统一源表/体检/聚合/双池/导出。
admin_router.include_router(_admin_sourcepool_mod.router)
# 设备配对域（admin_device）：配对换令牌 + 管理端点（显式令牌门）。
admin_router.include_router(_admin_device_mod.router)
# FongMi 插件路线域（admin_fongmi）：配置/直播/EPG 出口+合并。
admin_router.include_router(_admin_fongmi_mod.router)
