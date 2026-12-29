"""扩展状态与诊断域（阶段 3 从 admin_api.py 拆出）。

自动清缓存状态、源质量、装机验收、扩展状态、续播诊断。
"""
from __future__ import annotations

import json
import os
import time

from fastapi import APIRouter, Depends, Request

import config as cfgmod
import features
import healthcheck
import hgdj as hgdjmod
import hongguo_engine
import linepredict
import live as livemod
import netutil
import providers
import resume_diag as resume_diagmod
import sourcehealth
import statejson
from admin_common import _require_admin_write
from catalog import catalog
from fnlog import get_logger
from hot import hot_cache

_log = get_logger("app")

router = APIRouter(dependencies=[Depends(_require_admin_write)])


# ------------------------------------------------------- 扩展状态与诊断管理 API


@router.get("/v/api/ext/cache/auto-clear")
async def ext_cache_auto_clear_status():
    """自动定时清理状态：开关/间隔/上次与下次运行时间（供管理页显示）。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    enabled = bool(config.read("auto_cache_clear_enabled", True))
    interval = max(1, min(72, int(config.read("auto_cache_clear_hours", 6))))
    last = getattr(app.state, "auto_cache_last_run", None)
    next_at = getattr(app.state, "auto_cache_next_run", None)
    return {"code": 0, "data": {
        "enabled": enabled, "interval_hours": interval,
        "last_run_at": last, "next_run_at": next_at}}


# 质量标签判级的最低样本数：低于此值一律「未知」（样本不足不足以判断质量）。
MIN_QUALITY_SAMPLES = 2


@router.get("/v/api/ext/source-quality")
async def ext_source_quality():
    """源质量标签：把实测画像（健康档/延迟/成功率）映射成用户可读标签与分数。

    纯内存读取，零网络。分数 0~100：健康档 50 分起，延迟与成功率线性加减。
    """
    from app import config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    overrides = config.read("source_priority") or {}
    pinned = {str(x) for x in (config.read("source_pinned", []) or [])}
    tags_map = config.read("source_tags", {}) or {}
    if not isinstance(tags_map, dict):
        tags_map = {}
    snap = sourcehealth.snapshot()
    now = time.time()
    out = []
    for src in config.all_sources():
        sid = str(src.get("id") or "")
        st = snap.get(sid) or {}
        grade = st.get("grade")
        n = st.get("samples", 0) or 0
        rate = st.get("success_rate")
        lat = st.get("avg_latency")
        # 样本门槛：只探过 1 次的源（大量启用源只在浏览/搜索时被打过一次，
        # 一次失败就熔断，画像 n=1 却会被误标「易失效」）不足以判质量。
        # 宁可标「未知」也不误导用户去停用一个其实能用的源。
        if grade is None or n < MIN_QUALITY_SAMPLES:
            label, score, cls = "未知", None, "muted"
        else:
            score = max(0, min(100, int(
                50 + (30 if grade == 0 else 10 if grade == 1 else 0)
                + (rate or 0) * 20 - min(20, (lat or 0) * 4))))
            if grade == 3:
                label, cls = "易失效", "bad"
            elif grade == 2 or (rate is not None and rate < 0.8):
                label, cls = "偶发卡顿", "bad"
            elif (lat or 0) > 1.5:
                label, cls = "偶发卡顿", "wait"
            elif score >= 80:
                label, cls = "流畅", "ok"
            else:
                label, cls = "可用", "wait"
        pr = providers.source_priority({"id": sid}, overrides)
        _tags = tags_map.get(sid)
        out.append({"id": sid, "name": src.get("name") or sid,
                    "label": label, "score": score, "cls": cls,
                    "grade": grade, "samples": n,
                    "success_rate": rate, "avg_latency": lat,
                    "last_ok": st.get("last_ok") or 0,
                    "dead_until": st.get("dead_until") or 0,
                    "dead_count": st.get("dead_count") or 0,
                    "priority": pr,
                    "enabled": bool(src.get("enabled")),
                    # 资源站列表扩展字段（旧字段不变）：status 与
                    # healthcheck.classify_source 同口径，筛选/清理
                    # 死源前端直接用，不再自己拼判级。
                    "status": healthcheck.classify_source(
                        src, st or None, now),
                    "fails": int(st.get("fails") or 0),
                    "last_fail": st.get("last_fail") or 0,
                    "last_fail_reason": str(
                        st.get("last_fail_reason") or ""),
                    "pinned": sid in pinned,
                    "tags": ([str(t) for t in _tags]
                             if isinstance(_tags, list) else [])})
    return {"code": 0, "data": {"sources": out}}


def _seg_direct_hits() -> int:
    """分片 302 直连累计命中数（hls_race 进程内计数，取不到返回 0）。"""
    try:
        import hls_race as _hr
        return int(getattr(_hr, "_SEG_DIRECT_HITS", 0) or 0)
    except Exception:  # noqa: BLE001
        _log.debug("seg direct hits read failed", exc_info=True)
        return 0


def _features_snapshot() -> dict:
    """优化开关快照：验收报告里直接看得到各优化是否生效（只读、零网络）。

    汇总线预测/浏览探活/零竞速直出/分片直连/海报镜像/海报磁盘六项，
    供远程排障时确认「功能到底开没开、有没有真的命中」。
    """
    from app import config  # noqa: E402,F401 延迟导入
    import linepredict
    mirror_pairs = 0
    mirror_hits = 0
    try:
        import adfilter as _af
        mirror_pairs = len(_af._mirror_pairs())
        mirror_hits = int(getattr(_af, "MIRROR_HITS", 0) or 0)
    except Exception:
        # 镜像统计只是报告附加信息，取不到就不显示（不影响验收判定）
        _log.debug("features snapshot mirror stats failed", exc_info=True)
    return {
        "linepredict": {
            "enabled": bool(config.read("linepredict_enabled", True)),
            "browse_probe": bool(config.read("browse_probe", True)),
            "zero_race": bool(config.read("linepredict_zero_race", True)),
            "max_lines": int(config.read("linepredict_max_lines", 3) or 3),
            "remembered": linepredict.count(),
        },
        "seg_direct": {
            "enabled": bool(config.read("seg_direct_enabled", False)),
            "hosts": len(config.read("seg_direct_hosts", []) or []),
            "effective": bool(config.read("seg_direct_hosts", []) or []),
            "direct_hits": _seg_direct_hits(),
        },
        "playlist_ttl": {
            "vod": int(config.read("playlist_ttl_vod", 600) or 600),
            "live": int(config.read("playlist_ttl_live", 120) or 120),
            "is_default": (int(config.read("playlist_ttl_vod", 600) or 600) == 600
                           and int(config.read("playlist_ttl_live", 120) or 120) == 120),
        },
        "poster_mirror": {"pairs": mirror_pairs, "hits": mirror_hits},
        "poster_disk": {
            "enabled": bool(config.read("poster_disk_cache_mb", 512)),
            "max_mb": int(config.read("poster_disk_cache_mb", 512) or 0),
        },
    }


@router.get("/v/api/ext/install-check")
async def ext_install_check(request: Request):
    """装机后一次性验收：构建戳、配置/缓存可读、核心路由、后台任务、源健康。

    只读、零网络：全部是进程内状态自检，用于真机安装后确认接管链路完整。
    """
    from app import (BUILD_LABEL, _background_task_snapshot, app, config,
                     store)
    def _all_route_paths(routes):
        # include_router 的子路由是惰性 _IncludedRouter，展开 original_router。
        paths = set()
        for route in routes:
            if getattr(route, "path", None):
                paths.add(route.path)
            sub = getattr(route, "original_router", None)
            if sub is not None:
                paths |= _all_route_paths(sub.routes)
        return paths
    route_paths = _all_route_paths(app.routes)
    required_routes = (
        "/_ext/healthz", "/v/api/v1/search/list", "/v/api/v1/mediadb/list",
        "/v/api/v1/play/info", "/v/api/v1/play/play",
        "/v/api/v1/stream/list", "/v/api/ext/status", "/v/api/ext/live",
        "/v/api/ext/cache", "/v/api/ext/source-health", "/v/online-admin",
    )
    missing = [path for path in required_routes if path not in route_paths]
    checks = {
        # 构建戳单独作为“提示项”：源码直跑时没有 build_info.py（值 dev），
        # 属正常开发场景，不该让整份验收判失败；装包后这里会显示版本+提交+时间。
        "build_label": {"ok": bool(BUILD_LABEL and BUILD_LABEL != "dev"),
                        "value": BUILD_LABEL, "advisory": True},
        "extension_enabled": {"ok": True,
                              "value": config.read("extension_enabled", True)},
        "config_readable": {"ok": isinstance(config.get(), dict)},
        "store_readable": {"ok": isinstance(store._titles, dict),
                           "cached_titles": len(store._titles)},
        "sources": {"total": len(config.all_sources()),
                    "enabled": len(config.enabled_sources())},
        "required_routes": {"ok": not missing, "missing": missing},
        "background_tasks": {"running": _background_task_snapshot(
            getattr(app.state, "background_tasks", set()))},
        "source_health": {"sources": len(sourcehealth.snapshot())},
        "features": {"ok": True, "advisory": True,
                     "value": _features_snapshot()},
    }
    passed = all(check.get("ok", True) for name, check in checks.items()
                 if not check.get("advisory"))
    return {"ok": passed, "build": BUILD_LABEL,
            "auth_mode": config.read("admin_auth_mode", "off"),
            "checks": checks,
            "client_acceptance": ["首页加载", "搜索", "详情/选集", "起播",
                                  "拖动进度", "续播"]}


def _acceptance_events() -> list[dict]:
    """本次播放验收会话内的事件（未开始会话时返回空）。"""
    tag = livemod.acceptance_session()
    if not tag:
        return []
    snapshot = livemod.snapshot()
    return [event for device in snapshot.get("devices", [])
            for event in device.get("events", [])
            if event.get("acceptance_session") == tag]


@router.post("/v/api/ext/install-check/acceptance/start")
async def ext_acceptance_start(request: Request):
    """开始一次播放验收：清空实时记录并打会话标记，后续事件归入本次验收。"""
    body = {}
    try:
        if request.headers.get("content-type", "").startswith("application/json"):
            body = await request.json()
    except Exception:  # noqa: BLE001
        _log.debug("ext_acceptance_start bad body", exc_info=True)
    livemod.reset()
    tag = livemod.start_acceptance_session(str((body or {}).get("tag") or ""))
    return {"code": 0, "data": {"session": tag, "steps": [
        "首页加载", "搜索", "详情/选集", "起播", "拖动进度", "续播"]}}


@router.post("/v/api/ext/install-check/acceptance/clear")
async def ext_acceptance_clear(request: Request):
    """结束验收：清掉会话标记与实时记录。"""
    livemod.clear_acceptance_session()
    livemod.reset()
    return {"code": 0, "data": True}


@router.get("/v/api/ext/install-check/report")
async def ext_acceptance_report(request: Request):
    """导出验收报告（JSON）：装机自检 + 源健康 + 本次会话播放事件。"""
    from app import (BUILD_LABEL, _background_task_snapshot, app, config,
                     store)
    snapshot = livemod.snapshot()
    events = _acceptance_events()
    return {"ok": True, "generated_at": time.time(), "build": BUILD_LABEL,
            "session": livemod.acceptance_session(),
            "install": {"auth_mode": config.read("admin_auth_mode", "off"),
                        "extension_enabled": config.read("extension_enabled", True),
                        "cached_titles": len(store._titles),
                        "sources_total": len(config.all_sources()),
                        "sources_enabled": len(config.enabled_sources()),
                        "background_tasks": _background_task_snapshot(
                            getattr(app.state, "background_tasks", set())),
                        "features": _features_snapshot()},
            "source_health": sourcehealth.snapshot(),
            "live": {"devices": snapshot.get("devices", []),
                     "acceptance_events": events},
            "steps": ["首页加载", "搜索", "详情/选集", "起播", "拖动进度", "续播"]}


def _sidecar_stats() -> dict:
    """drpy sidecar 状态；公开构建已剥离 drpy.py，import 不到时返回
    不可用标记而不是让 status 接口 500（2026-12-16 公开版修复）。"""
    try:
        return __import__("drpy").sidecar_stats()
    except (ImportError, AttributeError):
        _log.debug("drpy sidecar unavailable (public build?)", exc_info=True)
        return {"available": False}


@router.get("/v/api/ext/status")
async def ext_status(request: Request, catalog_only: bool = False):
    from app import BUILD_LABEL, _background_task_history, _background_task_snapshot, _catalog_poster_metrics, app, chart_cache, config, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    from config_export import redact
    from app import _BACKGROUND_TASKS
    warm = getattr(app.state, "startup_warm", None)
    progress = {
        "startup_prewarm": warm is not None and not warm.done(),
        "catalog_prewarm": getattr(app.state, "catalog_prewarm", False),
        "hgdj_refresh": hgdjmod.refresh_status(),
        "catalog": {**catalog.status(), "refreshing": catalog._refreshing},
    }
    if catalog_only:
        return {"ok": True, **progress, "config": {
            "catalog_library_enabled": config.read("catalog_library_enabled", True)}}
    overrides = config.read("source_priority") or {}
    priorities = {s["id"]: providers.source_priority(s, overrides)
                  for s in config.all_sources()}
    # P1-A5：fail-open 显性告警——身份识别失败时虚拟库默认全部可见，
    # 静默放开。status 里直接给出 DB 健康与当前默认，管理页据此告警；
    # 一键收紧走 ext_set_config 把 acl_default_visible/acl_default_online
    # 设 False（已有开关，无需新接口）。
    try:
        import fnusers as _fnusers
        _id_health = _fnusers.identity_health()
    except Exception:
        _log.debug("ext_status identity_health failed", exc_info=True)
        _id_health = {"db_ok": False, "known_users": 0,
                      "reason": "身份模块加载失败"}
    _fail_open = bool(config.read("acl_default_visible", True)) or \
        bool(config.read("acl_default_online", True))
    return {"ok": True,
            "build": BUILD_LABEL,
            "legacy_migration": cfgmod.migration_status(),
            # 批D-9a：状态文件损坏隔离告警（复用 status，不新增路由）
            "state_corrupt_alerts": statejson.corrupt_alerts(
                [cfgmod._STATE.parent,
                 cfgmod._STATE.parent / "guoapp",
                 cfgmod._STATE.parent / "idj" / "sub",
                 cfgmod._STATE.parent / "hongguo"]),
            "identity": _id_health,
            **progress,
            "fail_open_warning": (
                "身份识别不可用，虚拟库/在线搜索按 fail-open 默认全部可见"
                if not _id_health.get("db_ok") and _fail_open else ""),
            "fail_open_defaults": {
                "acl_default_visible": bool(config.read("acl_default_visible", True)),
                "acl_default_online": bool(config.read("acl_default_online", True))},
            # P0-3：状态接口须脱敏后返回。旧实现只排除 admin_token 一个键，
            # 仍会泄露宽限期内的旧令牌 admin_token_previous 与带账号密码的
            # 代理 URL（update_proxy/subscription_proxy/source_proxy）。
            "config": redact(config.get()),
            "source_priority": priorities,
            "cached_titles": len(store._titles),
            "hot": hot_cache.status(),
            "charts": chart_cache.status(),
            "background_tasks": _background_task_snapshot(
                getattr(app.state, "background_tasks", _BACKGROUND_TASKS)),
            "background_task_history": _background_task_history(),
            "search_metrics": providers.search_metrics_snapshot(),
            "catalog_poster_metrics": _catalog_poster_metrics(),
            "pansou_metrics": __import__("pansou")._pansou_metrics_snapshot(),
            "tmdb": {"enabled": bool(config.read("tmdb_enabled", False)),
                     "api_key_configured": bool(os.environ.get("TMDB_API_KEY") or config.read("tmdb_api_key", "")),
                     "language": config.read("tmdb_language", "zh-CN"),
                     "timeout": config.read("tmdb_timeout", 5)},
            "sidecar": _sidecar_stats(),
            "memguard": __import__("memguard").describe(),
            # 海报计数器（命中/排队/熔断/占位原因）+ 搜索长驻池计数
            "poster": __import__("poster_proxy").poster_counters(),
            "device_pairing": __import__(
                "device_pairing").device_diag(),
            "mediadb_list": __import__(
                "mediadb_list").mediadb_diag(),
            "source_pools": netutil.pooled_stats(),
            "seg_prefetch": __import__("segprefetch").info(),
            # 红果已移除：状态只报 disabled，不探引擎/不报旧库数。
            "hgdj": {"enabled": False, "disabled": True,
                     "embedded": False, "library_total": 0,
                     "engine": hongguo_engine.status()}}


@router.get("/v/api/ext/poster-diagnostics")
async def ext_poster_diagnostics():
    """海报诊断（只读 GET）：计数器/最近失败 host·原因·状态码/
    代理模式与是否配代理/熔断中 host，管理台卡片截图回传用。
    不含代理地址与完整海报 URL。"""
    import poster_proxy
    import poster_serve
    data = poster_proxy.poster_diagnostics()
    try:
        import dblib as _dblib
        from app import config as _cfg
        data["dblib_libs"] = _dblib.poster_diag_libs(_cfg)
    except (ImportError, AttributeError, RuntimeError, ValueError):
        data["dblib_libs"] = []
    data["refill"] = {"pending": len(poster_serve._POSTER_REFILLING),
                      "concurrency": poster_serve._POSTER_REFILL_CONCURRENCY,
                      "budget_s": poster_serve._POSTER_REFILL_BUDGET_S}
    return {"code": 0, "msg": "", "data": data}


@router.get("/v/api/ext/diag/resume")
async def ext_diag_resume(request: Request, guid: str = ""):
    """续播诊断（只读，内存）：最近 20 条续播事件 + 指定 guid 在各分区里的记录。

    用法：真机播 30 秒退出、重进一次，再打开本端点，把 JSON 发回排查。
    只含 guid / 分区键 / ts / duration / updated_at，不含任何 token 或凭证原文。
    lookup 按 guid 与归一化后的 guid 两个键查（文件夹/线路卡 guid 上报的
    进度落在归一化后的标题/集键上）；给定 guid 能解析出规范键时，也查
    该规范键下的记录（跨线命中的那条，不用自己拼 canon:… 键）。
    """
    from app import _normalize_history_guid, app, history  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    g = (guid or "").strip()
    keys = []
    if g:
        keys = [g]
        norm = _normalize_history_guid(g)
        if norm and norm != g:
            keys.append(norm)
    return {"code": 0, "msg": "", "data": {
        "events": resume_diagmod.events(),
        "lookup": resume_diagmod.lookup(history, keys) if g else {}}}
