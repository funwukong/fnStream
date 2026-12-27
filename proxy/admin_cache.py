"""缓存管理域（阶段 3 从 admin_api.py 拆出）。

titles 缓存、各类可清缓存的体积/清理、内存缓存状态。
鉴权走 admin_common 的写接口门，与 admin_api 同一依赖链。
"""
from __future__ import annotations

import asyncio
import threading
import time

from fastapi import APIRouter, Depends, Request

import charts as chartmod
import config as cfgmod
import sourcehealth
from catalog import catalog
from admin_common import _require_admin_write
from fnlog import get_logger

_log = get_logger("app")

router = APIRouter(dependencies=[Depends(_require_admin_write)])


# ---------------- 缓存管理（移植上游 v0.2.54） ----------------
@router.get("/v/api/ext/titles-cache")
async def ext_titles_cache(request: Request):
    """在线资源缓存 titles.db 的条数/字节（管理页性能卡，issue #42）。
    文件超过配置字节上限时，顺手调度一次后台裁剪落盘（重启后打开管理页即自动瘦身）。"""
    from app import app, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        p = store._db_path()
        size = p.stat().st_size if p.exists() else 0
    except Exception:
        _log.debug("ext_titles_cache failed", exc_info=True)
        size = 0
    with store._lock:
        entries = len(store._titles)
        dirty = bool(store._dirty)
    try:
        import store as _storemod
        _, max_bytes, _ = _storemod._cache_cfg()
        if max_bytes > 0 and size > max_bytes and not dirty:
            with store._lock:
                store._dirty = True
            store._schedule_flush()
    except Exception:
        _log.debug("ext_titles_cache failed", exc_info=True)
        pass
    return {"code": 0, "entries": entries, "bytes": size, "dirty": dirty}


@router.post("/v/api/ext/titles-cache/clear")
async def ext_titles_cache_clear(request: Request):
    """清空在线资源缓存并重启服务（慢盘用户搜索退化时一键回到冷态，issue #42）。"""
    from app import app, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        # clear_all 等在飞 flush 后再清删，防复活（store.clear_all）
        await asyncio.to_thread(store.clear_all)
    except Exception as exc:
        _log.debug("ext_titles_cache_clear failed", exc_info=True)
        return {"code": 5000, "msg": f"清空失败：{exc}"}

    def _restart():
        import os
        time.sleep(1.2)
        os.system("systemctl restart fnstream >/dev/null 2>&1 &")

    threading.Thread(target=_restart, daemon=True).start()
    return {"code": 0, "msg": "已清空，服务重启中"}


def _cache_sizes() -> dict:
    """各类可清缓存的体积/条数（管理页缓存管理卡）。"""
    from app import _AGG_BYTES_TOTAL, _agg_cache_clear, _search_cache, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    out = {}
    try:
        p = store._db_path()
        out["titles"] = {"bytes": p.stat().st_size if p.exists() else 0,
                         "entries": len(store._titles), "label": "在线资源缓存"}
    except Exception:
        _log.debug("_cache_sizes failed", exc_info=True)
        out["titles"] = {"bytes": 0, "entries": 0, "label": "在线资源缓存"}
    try:
        cp = chartmod.STATE
        out["charts"] = {"bytes": cp.stat().st_size if cp.exists() else 0,
                         "label": "热门榜单缓存"}
    except Exception:
        _log.debug("_cache_sizes failed", exc_info=True)
        out["charts"] = {"bytes": 0, "label": "热门榜单缓存"}
    with catalog._lock:
        out["catalog"] = {"routes": len(catalog._routes),
                          "pages": len(catalog._page_cache),
                          "label": "海量库分类/分页缓存"}
    try:
        out["search"] = {"entries": len(_search_cache), "bytes": _AGG_BYTES_TOTAL,
                         "label": "搜索结果内存缓存"}
    except Exception:
        _log.debug("_cache_sizes failed", exc_info=True)
        out["search"] = {"entries": 0, "bytes": 0, "label": "搜索结果内存缓存"}
    try:
        import pansou as _pansou
        out["pansou"] = {"search_entries": len(_pansou._PANSOU_SEARCH_CACHE),
                          "states": len(_pansou._PANSOU_STATE),
                          "snapshots": len(_pansou._PANSOU_MAN_SNAP),
                          "label": "PanSou运行缓存"}
    except Exception:
        _log.debug("_cache_sizes failed", exc_info=True)
        out["pansou"] = {"search_entries": 0, "states": 0,
                          "snapshots": 0, "label": "PanSou运行缓存"}
    try:
        out["health"] = {"entries": len(sourcehealth.snapshot())
                         if hasattr(sourcehealth, "snapshot") else 0,
                         "label": "源健康画像"}
    except Exception:
        _log.debug("_cache_sizes failed", exc_info=True)
        out["health"] = {"entries": 0, "label": "源健康画像"}
    return out


@router.get("/v/api/ext/cache")
async def ext_cache_status(request: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return {"code": 0, "data": _cache_sizes()}


def _memory_cache_status() -> dict:
    """九类内存缓存的实时占用/预算（管理页「内存缓存」卡）。

    批C（优化6）：budgets_mb/usage 扩展 item_list/seg_tee/
    chartbind/seg_prefetch/mediadb_list 五项（原四项字段不变，
    向后兼容加字段）；profile 为配置原值，resolved_profile 为
    auto 解析后的实际档位，pool_limits 为当前档位新建池池宽。"""
    out = {"profile": str(cfgmod.config.read("cache_budget_profile", "standard")
                          or "standard"),
           "resolved_profile": cfgmod.cache_budget_profile(),
           "budgets_mb": {}, "usage": {},
           "pool_limits": {name: cfgmod.pool_limits(name)
                           for name in ("ext", "source", "poster")}}
    for k in cfgmod.CACHE_BUDGET_KEYS:
        out["budgets_mb"][k] = cfgmod.cache_budget_mb(k)
    try:
        import hls_race as _hls  # noqa: E402 延迟导入：避免循环导入
        import app as _app       # noqa: E402,F401
        out["usage"]["agg_cache_mb"] = round(
            _app._AGG_BYTES_TOTAL / (1024 * 1024), 2)
        out["usage"]["playlist_cache_mb"] = round(
            _hls._PLAYLIST_BYTES / (1024 * 1024), 2)
        out["usage"]["hls_reg_cache_mb"] = round(
            _hls._HLS_REG_BYTES / (1024 * 1024), 2)
        import poster_proxy as _pp_bytes
        out["usage"]["poster_cache_mb"] = round(
            _pp_bytes._POSTER_OK_BYTES / (1024 * 1024), 2)
        # 新五项占用：只读已加载模块（未加载即无缓存，不为展示
        # 去导入拉起依赖链），单项失败不拖垮整卡。
        import sys as _sys
        _ir = _sys.modules.get("item_routes")
        if _ir is not None:
            out["usage"]["item_list_cache_mb"] = round(
                _ir._item_list_cache_bytes() / (1024 * 1024), 2)
        _probe = _sys.modules.get("probe")
        if _probe is not None:
            out["usage"]["seg_tee_cache_mb"] = round(
                _probe._SEG_TEE_TOTAL_BYTES / (1024 * 1024), 2)
        _cb = _sys.modules.get("chartbind")
        if _cb is not None:
            out["usage"]["chartbind_cache_mb"] = round(
                _cb.bind_store.status()["bytes"] / (1024 * 1024), 2)
        _sp = _sys.modules.get("segprefetch")
        if _sp is not None:
            out["usage"]["seg_prefetch_cache_mb"] = round(
                _sp.info()["cached_bytes"] / (1024 * 1024), 2)
        _ml = _sys.modules.get("mediadb_list")
        if _ml is not None:
            out["usage"]["mediadb_list_cache_mb"] = round(
                _ml._mediadb_list_cache_bytes() / (1024 * 1024), 2)
    except Exception:
        _log.debug("_memory_cache_status failed", exc_info=True)
    # 进程 RSS（Linux）：给用户一个"整机现在吃了多少"的参照
    try:
        with open("/proc/self/status", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    out["rss_mb"] = round(int(line.split()[1]) / 1024, 1)
                    break
    except (OSError, ValueError, IndexError):
        _log.debug("_memory_cache_status rss failed", exc_info=True)
    return out


@router.get("/v/api/ext/cache/memory")
async def ext_cache_memory(request: Request):
    return {"code": 0, "msg": "", "data": _memory_cache_status()}


@router.post("/v/api/ext/cache/clear")
async def ext_cache_clear(request: Request):
    """一键清除指定缓存。targets: search/charts/catalog/titles/health 的子集；
    省略或 ["all"] 清前四项（health 默认保留，避免冷启动选源退化）。"""
    from app import _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache, app, chart_cache, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    targets = body.get("targets")
    if not targets or targets == ["all"]:
        targets = ["search", "charts", "catalog", "titles"]
    targets = {str(t) for t in targets}
    done, need_restart = [], False
    if "search" in targets:
        _agg_cache_clear(); done.append("search")
    if "charts" in targets:
        try:
            chart_cache.reset(); done.append("charts")
        except Exception:
            _log.debug("ext_cache_clear failed", exc_info=True)
            pass
    if "catalog" in targets:
        try:
            catalog.reset(); done.append("catalog")
            _schedule_routes_refresh()
        except Exception:
            _log.debug("ext_cache_clear failed", exc_info=True)
            pass
    if "health" in targets:
        try:
            await asyncio.to_thread(sourcehealth.reset); done.append("health")
        except Exception:
            _log.debug("ext_cache_clear failed", exc_info=True)
            pass
    if "titles" in targets:
        need_restart = True
        done.append("titles")

        def _clear_titles_restart():
            from app import store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
            import os
            try:
                store.clear_all()
            except Exception:
                _log.debug("_clear_titles_restart failed", exc_info=True)
                pass
            time.sleep(1.0)
            os.system("systemctl restart fnstream >/dev/null 2>&1 &")

        threading.Thread(target=_clear_titles_restart, daemon=True).start()
    return {"code": 0, "data": {"cleared": done, "restart": need_restart},
            "msg": "已清除：" + "、".join(done) + ("，服务重启中" if need_restart else "")}
