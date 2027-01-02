"""配置域（阶段 3 从 admin_api.py 拆出）。

在线资源查询、配置恢复/重置/读取/写入、订阅代理、垃圾词、源代理。
ext_set_config 是配置白名单与校验的大本营，整块迁移、逻辑不变。
"""
from __future__ import annotations

import asyncio
import json
import time

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse

import catalog as catalogmod
import charts as chartmod
import config as cfgmod
import httpx
import linepredict
import netutil
from admin_common import (_require_admin_write, _sync_guoapp_live_source,
                          clean_source_id_list, clean_source_tags)
from catalog import catalog
from fnlog import get_logger

_log = get_logger("app")

router = APIRouter(dependencies=[Depends(_require_admin_write)])


@router.get("/v/api/ext/online")
async def ext_online(q: str = "", limit: int = 200):
    from app import app, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    items = []
    for g, b in store._titles.items():
        items.append({
            "guid": g, "title": b.get("title"), "year": b.get("year"),
            "area": b.get("area"), "remarks": b.get("remarks"),
            "score": b.get("score"), "provider": b.get("online_id", "").split(":")[0],
            "episodes": sum(len(e) for e in b.get("lines", {}).values()),
            "poster": b.get("poster"),
        })
    items.sort(key=lambda x: x.get("year") or "", reverse=True)
    if q:
        items = [x for x in items if q.lower() in (x["title"] or "").lower()]
    return {"code": 0, "data": items[:limit]}


@router.post("/v/api/ext/config/restore-preview")
async def ext_config_restore_preview(request: Request):
    from app import config  # noqa: E402
    from config_export import preview_restore
    try:
        body = await request.json()
    except ValueError:  # JSONDecodeError/UnicodeDecodeError 均为 ValueError 子类
        return JSONResponse({"code": 400, "msg": "无效JSON"}, status_code=400)
    return {"code": 0, "msg": "", "data": preview_restore(config, body)}


@router.post("/v/api/ext/config/restore")
async def ext_config_restore(request: Request):
    from app import (_agg_cache_clear, _AGG_CACHE, _search_cache, _schedule_routes_refresh,
                     app, chart_cache, catalog, config)  # noqa: E402
    from config_export import apply_restore
    try:
        body = await request.json()
    except ValueError:  # JSONDecodeError/UnicodeDecodeError 均为 ValueError 子类
        return JSONResponse({"code": 400, "msg": "无效JSON"}, status_code=400)
    data = await asyncio.to_thread(
        apply_restore, config, body.get("document") or body,
        confirm=body.get("confirm") is True)
    if data.get("ok") and data.get("applied"):
        _agg_cache_clear()
        try:
            chart_cache.reset()
            catalog.reset()
        except Exception:
            _log.debug("config restore cache reset failed", exc_info=True)
        _schedule_routes_refresh()
        from config_health import check as check_config_health
        data["cache_reset"] = True
        data["health"] = check_config_health(config, catalog, app)
    return {"code": 0 if data.get("ok") else 400, "msg": "", "data": data}


def _clear_runtime_caches() -> dict:
    """reset 统一清理（第 11 项）：聚合搜索/海量库/item 列表/
    mediadb 列表四处运行缓存一并失效，避免重置后旧源结果经
    SWR/短缓存继续出墙。只清可重建缓存，不动历史/收藏/标题池。
    直播缓存由 zhibo.reset_subscriptions 自清（订阅重置路径）。
    单项失败不拖垮其余项，逐项记日志并在返回值里标明。"""
    done: dict = {}
    try:
        from app import _agg_cache_clear
        _agg_cache_clear()
        done["agg"] = True
    except (ImportError, AttributeError, RuntimeError, TypeError,
            ValueError):
        _log.debug("reset agg cache clear failed", exc_info=True)
        done["agg"] = False
    try:
        catalog.reset()
        done["catalog"] = True
    except (AttributeError, RuntimeError, TypeError, ValueError,
            OSError):
        _log.debug("reset catalog cache failed", exc_info=True)
        done["catalog"] = False
    try:
        import item_routes as _item_routes
        _item_routes._ITEM_LIST_CACHE.clear()
        done["item"] = True
    except (ImportError, AttributeError, RuntimeError, TypeError,
            ValueError):
        _log.debug("reset item cache clear failed", exc_info=True)
        done["item"] = False
    try:
        import mediadb_list as _mediadb_list
        _mediadb_list._invalidate_mediadb_list_cache()
        done["mediadb"] = True
    except (ImportError, AttributeError, RuntimeError, TypeError,
            ValueError):
        _log.debug("reset mediadb cache clear failed", exc_info=True)
        done["mediadb"] = False
    return done


@router.post("/v/api/ext/config/reset")
async def ext_reset_config():
    """一键重置：清空所有设置与资源站列表（内置源可用「恢复内置」找回）。

    重置后统一清运行缓存（第 11 项，含 catalog.reset）：旧设置/
    旧源的分类路由与列表缓存不残留，路由后台按内置源重建。"""
    from app import _schedule_routes_refresh, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        ok, msg = await asyncio.to_thread(config.reset_all)
    except Exception as exc:  # noqa: BLE001
        _log.debug("config reset failed", exc_info=True)
        return JSONResponse({"code": 500, "msg": str(exc)[:200]})
    if not ok:
        return JSONResponse({"code": 500, "msg": msg})
    caches = _clear_runtime_caches()
    try:
        _schedule_routes_refresh()
    except (AttributeError, RuntimeError, TypeError, ValueError):
        _log.debug("config reset routes refresh failed", exc_info=True)
    return JSONResponse({"code": 0, "msg": "",
                         "data": {"reset": True, "caches": caches}})


def _reset_subscriptions_sync(config) -> dict:
    """一键重置订阅数据本体（线程内同步执行）。

    只清订阅/插件/独立库/直播订阅，保留管理令牌、账号授权
    （lib_acl 等）、TMDB Key、去广告订阅（ad_rules.json）与其余
    设置。.db 独立库是用户上传文件，重置默认保留：源行快照后
    在重置后原样恢复，state/dblib 文件不动。
    """
    detail: dict = {}
    before_sources = config.all_sources()
    dblib_rows = [dict(s) for s in before_sources
                  if str(s.get("kind") or "") == "dblib"]
    ok, msg = config.reset_subscriptions()
    if not ok:
        raise RuntimeError(msg or "config reset failed")
    detail["dblib_kept"] = len(dblib_rows)
    # 被删源集合 = 重置前源 id - 重置后保留 id（内置 + .db）；
    # 其 store briefs 在下方统一清（第 11 项）。
    kept_ids = {str(s.get("id") or "") for s in config.all_sources()}
    deleted_ids = {str(s.get("id") or "") for s in before_sources} \
        - kept_ids - {""}
    detail["sources_removed"] = len(deleted_ids)
    # 插件注册表/脚本/订阅记录（idj+guoapp 本体）。优先用模块
    # 自带 reset 接口；没有时按旧实现同口径清其状态文件（注册表
    # 置空+孤儿脚本清理+订阅/健康记录置空、guoapp 目录与未装
    # 检测记录置空），不改 idj.py/guoapp.py。
    try:
        import idj as _idjmod
        fn = getattr(_idjmod, "reset_all_plugins", None)
        if callable(fn):
            detail["idj"] = fn()
        else:
            n = len(_idjmod._read_registry())
            _idjmod._write_registry({})
            _idjmod._prune_orphan_scripts({})
            for path, data in ((_idjmod._subs_path(),
                                {"subscriptions": []}),
                               (_idjmod._health_path(), {})):
                _idjmod._atomic_write_json(path, data)
            with _idjmod._HEALTH_LOCK:
                _idjmod._HEALTH_CACHE = {}
                _idjmod._HEALTH_WRITTEN_AT.clear()
            detail["idj"] = {"plugins_cleared": n}
    except (ImportError, OSError, RuntimeError, AttributeError,
            TypeError, ValueError):
        _log.debug("reset idj failed", exc_info=True)
        detail["idj"] = {"error": "清理失败，见日志"}
    try:
        import guoapp as _guo
        fn = getattr(_guo, "reset_catalog", None)
        if callable(fn):
            detail["guoapp"] = fn()
        else:
            from pathlib import Path as _Path
            with _guo._LOCK:
                _guo._write_catalog({"subs": {}})
                health = _Path(_guo._catalog_health_path())
                health.parent.mkdir(parents=True, exist_ok=True)
                tmp = health.with_suffix(".tmp")
                tmp.write_text("{}", encoding="utf-8")
                tmp.replace(health)
            detail["guoapp"] = {"catalog_cleared": True}
    except (ImportError, OSError, RuntimeError, AttributeError,
            TypeError, ValueError):
        _log.debug("reset guoapp failed", exc_info=True)
        detail["guoapp"] = {"error": "清理失败，见日志"}
    try:
        import zhibo as _zb
        detail["zhibo"] = _zb.reset_subscriptions()
    except (ImportError, OSError, RuntimeError, AttributeError,
            TypeError, ValueError):
        _log.debug("reset zhibo failed", exc_info=True)
        detail["zhibo"] = {"error": "清理失败，见日志"}
    # 修 bug「一键重置漏清CMS订阅注册表」：state/subscriptions.json
    # 不清，后台刷新会把清掉的 CMS 源自动导回来。去广告订阅
    # （ad_rules.json）是保留项，不在此列。
    try:
        import subscriptions as _subsmod
        detail["cms_subscriptions"] = _subsmod.reset_all()
    except (ImportError, OSError, RuntimeError, AttributeError,
            TypeError, ValueError):
        _log.debug("reset cms subscriptions failed", exc_info=True)
        detail["cms_subscriptions"] = {"error": "清理失败，见日志"}
    # 被删源的 store briefs 一并清（第 11 项）：不清则旧源影片
    # 仍经标题池出搜索/详情/播放，聚合 brief 里的被删源线路
    # 同样剥掉。直播订阅已清，provider=zhibo 的频道 brief 同清
    # （内置直播源行保留，频道数据已随 zhibo 重置失效）。
    # 历史/收藏记录不动，重新订阅后同 guid 自然接回进度。
    try:
        from store import store as _store
        purge_ids = set(deleted_ids) | {"zhibo"}
        fn = getattr(_store, "forget_providers", None)
        if callable(fn):
            detail["store_briefs_removed"] = fn(purge_ids)
        else:
            detail["store_briefs_removed"] = sum(
                _store.forget_provider(pid) for pid in purge_ids)
    except (ImportError, OSError, RuntimeError, AttributeError,
            TypeError, ValueError):
        _log.debug("reset store briefs failed", exc_info=True)
        detail["store_briefs_removed"] = {"error": "清理失败，见日志"}
    return detail


@router.post("/v/api/ext/config/reset-subscriptions")
async def ext_reset_subscriptions(request: Request):
    """一键重置订阅数据：只清订阅/插件/独立库/直播订阅，保留管理
    令牌、账号授权、TMDB Key、去广告订阅与用户上传的 .db 独立库。
    须带 confirm=true（管理台二次确认后发送），防误触。"""
    from app import _schedule_routes_refresh, config  # noqa: E402
    try:
        body = await request.json()
    except (ValueError, RuntimeError):
        _log.debug("reset-subscriptions body parse failed", exc_info=True)
        body = {}
    if not isinstance(body, dict) or body.get("confirm") is not True:
        return JSONResponse({"code": 400,
                             "msg": "需要二次确认（confirm=true）"})
    try:
        detail = await asyncio.to_thread(
            _reset_subscriptions_sync, config)
        # agg/catalog/item/mediadb 统一清（第 11 项）；直播缓存
        # 已在 sync 内由 zhibo.reset_subscriptions 自清。
        detail["caches"] = _clear_runtime_caches()
        _schedule_routes_refresh()
    except Exception as exc:  # noqa: BLE001
        _log.debug("reset subscriptions failed", exc_info=True)
        return JSONResponse({"code": 500, "msg": str(exc)[:200]})
    return JSONResponse({"code": 0, "msg": "",
                         "data": {"reset": True, "detail": detail}})


# 管理页回显用的配置键（只读标量，不含令牌/来源等敏感项）
_CONFIG_ECHO_KEYS = (
    "cache_budget_profile", "agg_cache_mb", "playlist_cache_mb",
    "hls_reg_cache_mb", "poster_cache_mb", "item_list_cache_mb",
    "seg_tee_cache_mb", "chartbind_cache_mb", "seg_prefetch_cache_mb",
    "mediadb_list_cache_mb", "poster_disk_cache_mb",
    "allow_private_sources", "private_source_hosts",
)


@router.get("/v/api/ext/config")
async def ext_get_config(request: Request):
    """读管理页回显用的配置（只回只读标量键）。"""
    from app import config  # noqa: E402,F401 延迟导入：避免循环导入
    # 只回显几个标量键：逐键 read，免整份配置深拷贝（config.get）。
    _missing = object()
    return {"code": 0, "msg": "", "data": {
        k: v for k in _CONFIG_ECHO_KEYS
        if (v := config.read(k, _missing)) is not _missing}}


@router.post("/v/api/ext/config")
async def ext_set_config(request: Request):
    from app import HOT_DEFAULT_TITLE, _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache, app, chart_cache, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    allowed = {
        "extension_enabled",
        "max_per_keyword", "filter_junk", "junk_keywords", "online_first",
        "hot_library_enabled", "hot_library_title", "hot_limit",
        "hot_per_source", "hot_pages_per_source", "hot_refresh_interval",
        "catalog_library_enabled",
        "standalone_cat_libs_enabled", "standalone_cat_libs_max",
        "t4_library_enabled",
        "welfare_library_enabled",
        # 红果已移除：hgdj_* 不在白名单，旧前端提交时进 ignored_keys。
        "prefer_quality_source",
        "line_fastest", "line_fastest_max", "line_fastest_timeout",
        "line_fastest_prefer", "line_autofail", "fixed_line_direct",
        "linepredict_zero_race",  # 可信预测零竞速直出开关（默认开）
        "mid_playback_switch",  # 播放中静默换线开关（默认开）
        "browse_probe",  # 浏览时探活开关（默认开，关掉恢复旧行为）
        "poster_speed_badge",  # 海报速度角标开关（默认开）
        "seg_direct_enabled", "seg_direct_hosts",  # 分片 CDN 直连绕行
        "allow_private_sources", "private_source_hosts",  # 局域网自建源白名单
        "skip_intro_enabled", "skip_intro_seconds",  # 跳过片头（默认关/0）
        "skip_outro_enabled", "skip_outro_seconds",  # 跳过片尾（默认关/0）
        "main_ready_budget",  # 慢线起播预算（秒），实时读取，改后即时生效
        "folder_bind_wait",  # 二级目录冷片绑定等待预算（秒），默认 8.0，夹取 [0, 25]
        "prewarm_mode",
        "pan_cache_cleanup_enabled", "pan_cache_ttl_hours",
        "pan_cache_ttl_days",
        "pansou_enabled", "pansou_url", "pansou_cloud_types",
        "pansou_src", "pansou_timeout", "pansou_limit",
        "update_proxy",
        "updater_include_prerelease",
        # 内存缓存预算：档位 + 九个 MB 键（批C 统一账），改后实时生效
        "cache_budget_profile", "agg_cache_mb", "playlist_cache_mb",
        "hls_reg_cache_mb", "poster_cache_mb", "item_list_cache_mb",
        "seg_tee_cache_mb", "chartbind_cache_mb",
        "seg_prefetch_cache_mb", "mediadb_list_cache_mb",
        "poster_disk_cache_mb",
        "poster_mirror_hosts",  # 海报防盗链镜像对
        "source_sort_mode",  # 源排序模式 auto/user
        "playlist_ttl_vod", "playlist_ttl_live",  # 播放清单缓存 TTL（秒）
        "auto_cache_clear_enabled",  # 运行缓存自动定时清理
        "auto_cache_clear_hours",  # 自动清理间隔（小时）
        "source_user_order",  # 用户拖拽顺序（source_id 列表）
        "source_pinned",  # 资源站置顶（source_id 列表，顺序即置顶内顺序）
        "source_tags",  # 每源标签 {source_id: [标签...]}
        # 高级设置（原无 UI 的开关，管理页高级设置卡）
        "follow_enabled", "source_health_enabled", "domain_heal_enabled",
        "metadata_enabled", "related_enabled",
        "tmdb_enabled", "tmdb_language", "tmdb_timeout", "tmdb_api_key",
    }
    # >>> PRIVATE:CATVOD
    allowed.add("pan_lib_enabled")
    # <<< PRIVATE:CATVOD
    patch = {k: v for k, v in body.items() if k in allowed}
    for _bk in ("follow_enabled", "source_health_enabled",
                "domain_heal_enabled", "metadata_enabled",
                "related_enabled", "tmdb_enabled",
                "updater_include_prerelease"):
        if _bk in patch:
            patch[_bk] = bool(patch[_bk])
    if "tmdb_api_key" in patch:
        _k = str(patch["tmdb_api_key"] or "").strip()
        if _k:
            patch["tmdb_api_key"] = _k
            # 保存非空 Key 自动启用（填了 Key 还要再开开关是
            # 「补全没生效」主因）；同请求显式关则尊重显式值。
            if "tmdb_enabled" not in patch:
                patch["tmdb_enabled"] = True
        else:
            # Key 框不回填，空提交不覆盖已存 Key。
            patch.pop("tmdb_api_key", None)
    if "tmdb_language" in patch:
        patch["tmdb_language"] = str(patch["tmdb_language"] or "zh-CN").strip()[:16] or "zh-CN"
    if "tmdb_timeout" in patch:
        try:
            patch["tmdb_timeout"] = max(1, min(30, int(float(patch["tmdb_timeout"]))))
        except (TypeError, ValueError):
            patch.pop("tmdb_timeout", None)
    if "extension_enabled" in patch:
        patch["extension_enabled"] = bool(patch["extension_enabled"])
    if "prewarm_mode" in patch:
        # 只允许两种预热方式，非法值回退默认 realtime（方案A）
        patch["prewarm_mode"] = "persist" if str(patch["prewarm_mode"]) == "persist" else "realtime"
    if "hot_library_title" in patch:
        patch["hot_library_title"] = str(patch["hot_library_title"]).strip()[:20] or HOT_DEFAULT_TITLE
    # 非法 hot_* 输入直接 500 的防护（P1-B13）：四处 int() 原先无 try，
    # 传 "abc" 会抛错且本次全部合法键一并失败。非法值剔除并记入
    # ignored_keys 回显，其余合法键照常保存。
    _dropped: list[str] = []
    if "hot_limit" in patch:
        try:
            patch["hot_limit"] = max(60, min(800, int(patch["hot_limit"])))
        except (TypeError, ValueError):
            _dropped.append("hot_limit")
            patch.pop("hot_limit", None)
    if "hot_per_source" in patch:
        try:
            patch["hot_per_source"] = max(20, min(240, int(patch["hot_per_source"])))
        except (TypeError, ValueError):
            _dropped.append("hot_per_source")
            patch.pop("hot_per_source", None)
    if "hot_pages_per_source" in patch:
        try:
            patch["hot_pages_per_source"] = max(1, min(10, int(patch["hot_pages_per_source"])))
        except (TypeError, ValueError):
            _dropped.append("hot_pages_per_source")
            patch.pop("hot_pages_per_source", None)
    if "hot_refresh_interval" in patch:
        try:
            patch["hot_refresh_interval"] = max(1 * 3600, min(24 * 3600,
                                                              int(patch["hot_refresh_interval"])))
        except (TypeError, ValueError):
            _dropped.append("hot_refresh_interval")
            patch.pop("hot_refresh_interval", None)
    if "main_ready_budget" in patch:
        # 实时读取 + 夹取 [0.8, 2.8]：非法值回落 2.4（见 config.clamp_main_ready_budget）
        patch["main_ready_budget"] = cfgmod.clamp_main_ready_budget(
            patch["main_ready_budget"])
    if "folder_bind_wait" in patch:
        try:
            patch["folder_bind_wait"] = max(
                0.0, min(25.0, float(patch["folder_bind_wait"])))
        except (TypeError, ValueError):
            patch.pop("folder_bind_wait", None)
    if "update_proxy" in patch:
        _pok, _pmsg, _pval = netutil.validate_proxy_url(
            str(patch["update_proxy"] or ""))
        if not _pok:
            return JSONResponse({"code": 400, "msg": _pmsg},
                                status_code=400)
        patch["update_proxy"] = _pval
    if "pan_cache_ttl_hours" in patch:
        try:
            # 允许 1 小时 ~ 30 天（与上游钳制一致）
            patch["pan_cache_ttl_hours"] = max(
                1, min(720, int(float(patch["pan_cache_ttl_hours"]))))
        except (TypeError, ValueError):
            patch.pop("pan_cache_ttl_hours", None)
    for _ttl_key, _lo, _hi, _dflt in (
            ("playlist_ttl_vod", 60, 3600, 600),
            ("playlist_ttl_live", 30, 600, 120)):
        if _ttl_key in patch:
            try:
                patch[_ttl_key] = max(_lo, min(_hi, int(float(patch[_ttl_key]))))
            except (TypeError, ValueError):
                patch[_ttl_key] = _dflt
    if "auto_cache_clear_enabled" in patch:
        patch["auto_cache_clear_enabled"] = bool(patch["auto_cache_clear_enabled"])
    if "auto_cache_clear_hours" in patch:
        try:
            patch["auto_cache_clear_hours"] = max(
                1, min(72, int(patch["auto_cache_clear_hours"])))
        except (TypeError, ValueError):
            patch.pop("auto_cache_clear_hours", None)
    if "source_sort_mode" in patch:
        mode = str(patch["source_sort_mode"] or "auto").strip().lower()
        patch["source_sort_mode"] = mode if mode in ("auto", "user") else "auto"
    if "source_user_order" in patch:
        order_raw = patch["source_user_order"]
        ids: list[str] = []
        if isinstance(order_raw, list):
            known = {str(x.get("id") or "") for x in config.all_sources()}
            for sid in order_raw[:500]:
                sid_s = str(sid or "").strip()
                if sid_s in known and sid_s not in ids:
                    ids.append(sid_s)
        patch["source_user_order"] = ids
    if "source_pinned" in patch or "source_tags" in patch:
        _known_ids = {str(x.get("id") or "") for x in config.all_sources()}
        if "source_pinned" in patch:
            patch["source_pinned"] = clean_source_id_list(
                patch["source_pinned"], _known_ids, limit=500)
        if "source_tags" in patch:
            patch["source_tags"] = clean_source_tags(
                patch["source_tags"], _known_ids)
    if "poster_mirror_hosts" in patch:
        pairs = []
        raw_pairs = patch["poster_mirror_hosts"]
        if not isinstance(raw_pairs, list):
            raw_pairs = []
        for item in raw_pairs[:50]:
            if isinstance(item, (list, tuple)) and len(item) == 2:
                src = str(item[0] or "").strip().lower()
                cdn = str(item[1] or "").strip()
                if src and cdn and "://" not in src and "://" not in cdn:
                    pairs.append([src, cdn])
        patch["poster_mirror_hosts"] = pairs
    if "pan_cache_cleanup_enabled" in patch:
        patch["pan_cache_cleanup_enabled"] = bool(
            patch["pan_cache_cleanup_enabled"])
    if "seg_direct_enabled" in patch:
        patch["seg_direct_enabled"] = bool(patch["seg_direct_enabled"])
    if "seg_direct_hosts" in patch:
        _raw = patch["seg_direct_hosts"]
        if isinstance(_raw, str):
            _raw = _raw.replace("\n", ",").split(",")
        _hosts = []
        for _it in (_raw or []):
            _h = str(_it or "").strip().lower().lstrip(".")
            if _h and "/" not in _h and _h not in _hosts:
                _hosts.append(_h[:120])
        patch["seg_direct_hosts"] = _hosts[:64]
    if "allow_private_sources" in patch:
        patch["allow_private_sources"] = bool(
            patch["allow_private_sources"])
    if "private_source_hosts" in patch:
        # 私网白名单条目：主机名/IP/CIDR（CIDR 含 /，与 seg_direct
        # 不同不能滤掉）；带协议/路径/空白的条目丢弃，封顶 64。
        _raw = patch["private_source_hosts"]
        if isinstance(_raw, str):
            _raw = _raw.replace("\n", ",").split(",")
        _hosts = []
        for _it in (_raw or []):
            _h = str(_it or "").strip().lower()
            _h = _h.removeprefix("*.").lstrip(".")
            if (_h and "://" not in _h and " " not in _h
                    and _h.count("/") <= 1 and _h not in _hosts):
                _hosts.append(_h[:120])
        patch["private_source_hosts"] = _hosts[:64]
    if "cache_budget_profile" in patch:
        # 只允许预置档位/custom/auto；非法值回落 standard（不突然缩水）
        _profile = str(patch["cache_budget_profile"] or "").strip().lower()
        patch["cache_budget_profile"] = (
            _profile if _profile in cfgmod.CACHE_BUDGET_PROFILES
            or _profile in ("custom", "auto") else "standard")
    for _mb_key in cfgmod.CACHE_BUDGET_KEYS:
        if _mb_key in patch:
            patch[_mb_key] = cfgmod.clamp_cache_budget_mb(
                patch[_mb_key],
                cfgmod.CACHE_BUDGET_PROFILES["standard"][_mb_key])
    if "poster_disk_cache_mb" in patch:
        try:
            # 0 = 关闭磁盘缓存；上限 4096MB
            patch["poster_disk_cache_mb"] = max(
                0, min(4096, int(float(patch["poster_disk_cache_mb"]))))
        except (TypeError, ValueError):
            patch.pop("poster_disk_cache_mb", None)
    if "pansou_enabled" in patch:
        patch["pansou_enabled"] = bool(patch["pansou_enabled"])
    if "filter_junk" in patch:
        patch["filter_junk"] = bool(patch["filter_junk"])
    if "online_first" in patch:
        patch["online_first"] = bool(patch["online_first"])
    if "hot_library_enabled" in patch:
        patch["hot_library_enabled"] = bool(patch["hot_library_enabled"])
    if "catalog_library_enabled" in patch:
        patch["catalog_library_enabled"] = bool(
            patch["catalog_library_enabled"])
    if "standalone_cat_libs_enabled" in patch:
        patch["standalone_cat_libs_enabled"] = bool(
            patch["standalone_cat_libs_enabled"])
    if "standalone_cat_libs_max" in patch:
        try:
            patch["standalone_cat_libs_max"] = max(
                1, min(200, int(float(patch["standalone_cat_libs_max"]))))
        except (TypeError, ValueError):
            patch.pop("standalone_cat_libs_max", None)
    if "t4_library_enabled" in patch:
        patch["t4_library_enabled"] = bool(patch["t4_library_enabled"])
    if "welfare_library_enabled" in patch:
        patch["welfare_library_enabled"] = bool(patch["welfare_library_enabled"])
    if "extension_enabled" in patch:
        patch["extension_enabled"] = bool(patch["extension_enabled"])
    if "prefer_quality_source" in patch:
        patch["prefer_quality_source"] = bool(patch["prefer_quality_source"])
    if "line_fastest" in patch:
        patch["line_fastest"] = bool(patch["line_fastest"])
    if "line_autofail" in patch:
        patch["line_autofail"] = bool(patch["line_autofail"])
    if "fixed_line_direct" in patch:
        patch["fixed_line_direct"] = bool(patch["fixed_line_direct"])
    if "poster_speed_badge" in patch:
        patch["poster_speed_badge"] = bool(patch["poster_speed_badge"])
    if "pan_lib_enabled" in patch:
        patch["pan_lib_enabled"] = bool(patch["pan_lib_enabled"])
    if "mid_playback_switch" in patch:
        patch["mid_playback_switch"] = bool(patch["mid_playback_switch"])
    if "linepredict_zero_race" in patch:
        patch["linepredict_zero_race"] = bool(patch["linepredict_zero_race"])
    if "browse_probe" in patch:
        patch["browse_probe"] = bool(patch["browse_probe"])
    if "skip_intro_enabled" in patch:
        patch["skip_intro_enabled"] = bool(patch["skip_intro_enabled"])
    if "skip_outro_enabled" in patch:
        patch["skip_outro_enabled"] = bool(patch["skip_outro_enabled"])
    if "skip_intro_seconds" in patch:
        patch["skip_intro_seconds"] = cfgmod.clamp_skip_seconds(
            patch["skip_intro_seconds"])
    if "skip_outro_seconds" in patch:
        patch["skip_outro_seconds"] = cfgmod.clamp_skip_seconds(
            patch["skip_outro_seconds"])
    sources_changed = False
    _dblib_purge_ids = set()
    if "sources" in body and isinstance(body["sources"], list):
        cur = {s["id"]: s for s in config.all_sources()}
        for ch in body["sources"]:
            sid = ch.get("id")
            if sid in cur:
                if isinstance(ch.get("enabled"), bool) and \
                        cur[sid].get("enabled") != ch["enabled"]:
                    cur[sid]["enabled"] = ch["enabled"]
                    sources_changed = True
                if isinstance(ch.get("standalone"), bool) and \
                        bool(cur[sid].get("standalone")) != ch["standalone"]:
                    cur[sid]["standalone"] = ch["standalone"] and cur[sid].get("kind") != "t4"
                    sources_changed = True
                if isinstance(ch.get("loose_filter"), bool):
                    cur[sid]["loose_filter"] = ch["loose_filter"]
                if isinstance(ch.get("adult"), bool):
                    _new_adult = ch["adult"] and bool(cur[sid].get("standalone"))
                    if str(cur[sid].get("kind") or "") == "dblib" and \
                            bool(cur[sid].get("adult")) != _new_adult:
                        _dblib_purge_ids.add(str(sid))
                    cur[sid]["adult"] = _new_adult
                # 修 bug「资源站页停用 .db 不清存量 brief」：批量
                # 保存停用后旧 brief/直连仍可播；成人标记变化同理。
                if str(cur[sid].get("kind") or "") == "dblib" and \
                        isinstance(ch.get("enabled"), bool) and \
                        ch["enabled"] is False:
                    _dblib_purge_ids.add(str(sid))
        patch["sources"] = list(cur.values())
    # 回显被忽略的键（P1-B5）：不在 allowed 集里的 body 键、非法 hot_*
    # 被剔除的键、save() 丢弃的未知键，避免“保存成功但不生效”的假象。
    _ignored = sorted({k for k in body.keys() if k not in allowed and k != "sources"}
                      | set(_dropped))
    _save_result = await config.save_async(patch)
    if _dblib_purge_ids:
        try:
            from store import store as _store
            await asyncio.to_thread(
                _store.forget_providers, _dblib_purge_ids)
        except (ImportError, AttributeError, RuntimeError, ValueError):
            _log.debug("config dblib purge brief failed", exc_info=True)
    if sources_changed:
        # 资源站页启停 idj/guoapp 已装源：同步 registry 启用位与
        # 「新」标记，避免与订阅安装列表状态分叉（两处管理同一批源）。
        try:
            import idj as _idjmod
            # 间接落盘（registry+config 两写/源）整批移出事件
            # 循环：原逐源直调，批量启停 fsync 全压循环（复核确证）
            def _sync_idj_enabled():
                for _sid, _row in cur.items():
                    if str(_row.get("kind") or "") == "idj":
                        _idjmod.set_remote_enabled(
                            str(_row.get("_script_key") or str(_sid)[4:]),
                            bool(_row.get("enabled")))
                _sync_guoapp_live_source()
            await asyncio.to_thread(_sync_idj_enabled)
        except (ImportError, OSError, RuntimeError):
            _log.debug("config sources idj sync failed", exc_info=True)
    if isinstance(_save_result, dict):
        _ignored = sorted(set(_ignored) | set(_save_result.get("ignored") or []))
    _agg_cache_clear()
    if patch.get("extension_enabled") is True:
        # 开启后要重建分类路由并刷新榜单，两者都是网络操作（单次最长 90s/60s）。
        # 不能放在请求路径里同步等待：管理页按钮会挂到两分半、超时后前端误判失败。
        # 这里只做微秒级的内存清理，网络刷新交给后台任务（与 _schedule_routes_refresh 同款）。
        try:
            catalog.reset()
        except Exception:
            _log.debug("extension reset failed", exc_info=True)

        async def _reload_extension_data() -> None:
            try:
                await asyncio.wait_for(
                    catalog.refresh_routes(config.enabled_sources()), timeout=catalogmod.REFRESH_WAIT_TIMEOUT)
            except Exception:
                _log.info("extension routes reload incomplete", exc_info=True)
            try:
                await asyncio.wait_for(
                    chart_cache.refresh(force=True),
                    timeout=chartmod.REFRESH_TIMEOUT)
            except Exception:
                _log.info("extension charts reload incomplete", exc_info=True)
            _log.info("extension data reload finished")

        try:
            asyncio.create_task(_reload_extension_data())
        except Exception:
            _log.debug("extension reload schedule failed", exc_info=True)
    # 方案B 开关切换：即时启用/停用冠军线记忆持久化
    if "prewarm_mode" in patch:
        try:
            linepredict.set_persist(patch["prewarm_mode"] == "persist")
        except Exception:
            _log.debug("ext_set_config failed", exc_info=True)
            pass
    if sources_changed or "welfare_library_enabled" in patch:
        # 扩展库独立开关切换 → 立即重建分类路由（开=补建 ADULT 池，关=清掉），
        # 否则打开开关后扩展库卡要等下次路由过期才出现。
        _schedule_routes_refresh()
    if "welfare_library_enabled" in patch:
        # 福利库开关保存后立即出卡/消失：清 mediadb
        # list+sum 短缓存（缓存键已含该开关，此为同秒兜底）。
        try:
            import mediadb_list as _mediadb_list
            _mediadb_list._invalidate_mediadb_list_cache()
        except (ImportError, AttributeError):
            _log.debug("welfare mediadb cache invalidate failed",
                       exc_info=True)
    if "welfare_library_enabled" in patch:
        # 源池成人分流库随福利开关即时启用/停用（关=不分流不显示），
        # 不等 60 秒周期同步；失败只记日志，周期同步仍会兜底。
        try:
            import sourcepool as _pool
            await asyncio.to_thread(_pool.sync_category_libs, config)
        except (ImportError, AttributeError, OSError, RuntimeError,
                TypeError, ValueError):
            _log.debug("poolcat adult lib sync failed", exc_info=True)
    return {"code": 0, "msg": "saved", "ignored_keys": _ignored}


def _probe_subscription_proxy(px: str) -> tuple[bool, str]:
    """同步探测订阅代理连通性（调用方经 asyncio.to_thread 移出 loop）。

    同步 httpx.Client 最长阻塞 12s：原先直接在 async 路由里跑，探测
    期间整个事件循环停摆（播放/搜索全卡）。探测目标是固定官方域名，
    严格校验 TLS：代理重签证书时明确报 TLS 失败而不是误报连通。
    """
    try:
        with httpx.Client(trust_env=False, verify=True, timeout=12,
                          proxy=px) as cli:
            rr = cli.get("https://www.gstatic.com/generate_204")
            return rr.status_code in (200, 204), f"HTTP {rr.status_code}"
    except Exception as exc:  # noqa: BLE001
        _log.debug("ext_set_subscription_proxy failed", exc_info=True)
        if "certificate" in str(exc).lower() or "ssl" in str(exc).lower():
            return False, "TLS 校验失败：代理可能重签了证书，未按连通处理"
        return False, f"{type(exc).__name__}: {str(exc)[:100]}"


@router.post("/v/api/ext/subscription-proxy")
async def ext_set_subscription_proxy(request: Request):
    """设置/清空「仅拉取订阅资源」的代理（订阅配置/spider jar/DRPY脚本）。

    播放、搜索、CMS 探测不走此代理。body: {"proxy":"http(s)://user:pass@host:port"或"socks5h://host:port"或""}
    会即时保存并用该代理探测一次（拉一个轻量 URL），返回连通结果。
    """
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    px = str(body.get("proxy", "") or "").strip()
    ok, msg = await asyncio.to_thread(config.set_subscription_proxy, px)
    if not ok:
        return JSONResponse({"code": 400, "msg": msg}, status_code=400)
    # 实测连通：经该代理拉一个小资源（默认 GitHub generate_204），失败也保存但提示
    test_ok, test_msg = False, ""
    import subfetch
    if px:
        # 同步探测移出事件循环（最长 12s）；失败也保存、仅提示。
        test_ok, test_msg = await asyncio.to_thread(
            _probe_subscription_proxy, px)
    return {"code": 0, "msg": "",
            "data": {"proxy": subfetch.subscription_proxy(),
                     "test_ok": (True if not px else test_ok),
                     "test_msg": ("直连（未设置代理）" if not px else test_msg)}}


@router.post("/v/api/ext/junk-keywords")
async def ext_junk_keywords(request: Request):
    from app import _agg_cache_clear, _AGG_CACHE, _search_cache, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    if body.get("reset"):
        kws = await asyncio.to_thread(config.reset_junk_keywords)
    else:
        kws = await asyncio.to_thread(
            config.set_junk_keywords, body.get("keywords", []))
    _agg_cache_clear()
    return {"code": 0, "msg": "saved", "data": {"junk_keywords": kws}}


@router.post("/v/api/ext/source-proxy")
async def ext_set_source_proxy(request: Request):
    """设置/清空「访问资源站取源」专用代理（搜索/分类/测速/解析；视频流仍直连）。

    issue #30：部分运营商直连资源站超时/被墙。保存后即时用该代理对一个内置源做
    一次轻量测速，返回连通结果（失败也保存，由用户自行决定）。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    px = str(body.get("proxy", "") or "").strip()
    ok, msg = await asyncio.to_thread(config.set_source_proxy, px)
    if not ok:
        return JSONResponse({"code": 400, "msg": msg}, status_code=400)
    # 代理模式：off/on/auto（缺省保持不变）
    if body.get("mode") is not None:
        mok, mmsg = await asyncio.to_thread(
            config.set_source_proxy_mode, str(body.get("mode")))
        if not mok:
            return JSONResponse({"code": 400, "msg": mmsg}, status_code=400)
    mode = config.source_proxy_mode()
    # 切换模式或改代理时，清空 auto 学习到的"需代理主机"，避免旧判断残留
    netutil.clear_proxy_hosts()
    # 长驻池按模式+代理地址分键，新配置走新池；旧池立即失效关闭，
    # 不等淘汰，避免旧代理连接被误复用。
    await netutil.invalidate_pooled_clients()
    test_ok, test_msg = False, ""
    if px:
        try:
            import time as _t
            src = next((s for s in config.enabled_sources()
                        if s.get("api", "").startswith("http")), None)
            api = (src or {}).get("api", "")
            t0 = _t.monotonic()
            async with netutil.async_client(timeout=10.0, px=px) as cli:
                rr = await cli.get(api, params={"ac": "list", "pg": 1},
                                   headers={"User-Agent": "Mozilla/5.0"})
            ms = int((_t.monotonic() - t0) * 1000)
            test_ok = rr.status_code == 200
            test_msg = f"{(src or {}).get('name', api[:30])} HTTP {rr.status_code} / {ms}ms"
        except Exception as exc:  # noqa: BLE001
            _log.debug("ext_set_source_proxy failed", exc_info=True)
            test_msg = f"{type(exc).__name__}: {str(exc)[:100]}"
    return {"code": 0, "msg": "",
            "data": {"proxy": netutil.source_proxy(),
                     "mode": mode,
                     "test_ok": (True if not px else test_ok),
                     "test_msg": ("直连（未设置代理）" if not px else test_msg)}}


