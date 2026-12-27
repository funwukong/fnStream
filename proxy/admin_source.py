"""源管理域（阶段 3 从 admin_api.py 拆出）。

源增删/独立库/宽松过滤/成人开关/恢复/刷新/诊断/测试/体检/探活/导出，
及路由重建调度 _schedule_routes_refresh（app 经 admin_api 重导出）。
"""
from __future__ import annotations

import asyncio
import json
import time
from urllib.parse import urlsplit

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, StreamingResponse

import features
import healthcheck
import providers
import sourcehealth
from admin_common import (_require_admin, _require_admin_write,
                          _sync_guoapp_live_source)
from catalog import catalog
from fnlog import get_logger

_log = get_logger("app")

router = APIRouter(dependencies=[Depends(_require_admin_write)])


_ROUTES_REFRESH_PENDING = False
_ROUTES_REFRESH_RUNNING = False


def _schedule_routes_refresh():
    """防抖合并建库调度：连续 install/toggle/import 只置 pending，
    单 runner 尾随防抖 3s（上限 15s）后跑一轮，跑完仍 pending
    且签名不符再补一轮。旧实现每次调用各起任务，轮内再有变化
    必然整轮重跑（真机 9 次 install → 3 轮全量建库）。"""
    global _ROUTES_REFRESH_PENDING, _ROUTES_REFRESH_RUNNING
    _ROUTES_REFRESH_PENDING = True
    if _ROUTES_REFRESH_RUNNING:
        return
    _ROUTES_REFRESH_RUNNING = True
    async def _runner():
        global _ROUTES_REFRESH_PENDING, _ROUTES_REFRESH_RUNNING
        try:
            waited = 0.0
            while _ROUTES_REFRESH_PENDING and waited < 15.0:
                _ROUTES_REFRESH_PENDING = False
                await asyncio.sleep(3.0)
                waited += 3.0
            await _run_after_current()
            while _ROUTES_REFRESH_PENDING:
                _ROUTES_REFRESH_PENDING = False
                await _run_after_current()
        finally:
            _ROUTES_REFRESH_RUNNING = False
    async def _run_after_current():
        # 刷新进行中时不能丢事件：连续“关→开”切换若把“开”丢掉，
        # 关状态的重建会先落地且再无重建，扩展库卡永远回不来。
        #
        # refresh_routes 自带单飞：并发时本次调用会搭上正在跑的那轮，返回的
        # 是**旧配置**的结果。旧实现等待 180s 后直接放弃，大库刷新超过 3 分钟
        # 时这次开关切换就永久丢了（只能等 6h 路由过期）。改为：调用后比对
        # 内存路由签名与当前配置，不一致就补跑，最多 3 轮。
        from app import config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        for attempt in range(3):
            try:
                await catalog.refresh_routes(config.enabled_sources())
            except Exception:  # noqa: BLE001
                _log.info("scheduled routes refresh incomplete (attempt %s)",
                          attempt + 1, exc_info=True)
            if catalog.state_matches(config.enabled_sources()):
                return
        _log.warning("scheduled routes refresh still stale after 3 attempts; "
                     "next refresh will retry")

    try:
        asyncio.create_task(_runner())
    except Exception:
        _ROUTES_REFRESH_RUNNING = False
        _log.debug("_schedule_routes_refresh failed", exc_info=True)
        pass


@router.post("/v/api/ext/source/add")
async def ext_source_add(request: Request):
    from app import _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    ok, info = await asyncio.to_thread(
        config.add_source, body.get("name", ""), body.get("api", ""),
        bool(body.get("enabled", True)), bool(body.get("standalone", False)))
    if not ok:
        return JSONResponse({"code": 400, "msg": info}, status_code=400)
    _agg_cache_clear()
    if body.get("standalone"):
        _schedule_routes_refresh()
    return {"code": 0, "msg": "added", "data": {"id": info}}


@router.post("/v/api/ext/source/standalone")
async def ext_source_standalone(request: Request):
    from app import _schedule_routes_refresh, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    sid = body.get("id", "")
    on = bool(body.get("standalone"))
    target = next((s for s in config.all_sources() if s["id"] == sid), None)
    # >>> PRIVATE:DDUO
    if features.DDUO and target and target.get("xsrc") and target.get("kind") != "idj":
        return JSONResponse({"code": 400, "msg": "多多影视为非标准源，不支持独立媒体库"},
                            status_code=400)
    # <<< PRIVATE:DDUO
    ok, info = await asyncio.to_thread(config.set_standalone, sid, on)
    if not ok:
        return JSONResponse({"code": 404, "msg": info}, status_code=404)
    if on:
        # 管理台设独立库即启用：独立库卡只认 enabled 源，idj 新导入
        # 默认不启用时只勾独立库会出现「设了却没库/打开无数据」。
        # 只在用户勾选动作联动，不改 config.set_standalone 本身
        # （升版/去重等内部标志转移不能被自动启用污染）。取消独立
        # 库不联动停用。
        await asyncio.to_thread(config.set_source_enabled, sid, True)
    if on and target and str(target.get("kind") or "") == "idj":
        # registry 启用位同步，避免统一列表与独立库状态分叉
        # （guoapp zhibo 直播源同理）。
        try:
            import idj as _idjmod
            await asyncio.to_thread(
                _idjmod.set_remote_enabled, str(sid)[4:], True)
            await asyncio.to_thread(_sync_guoapp_live_source)
        except (ImportError, OSError, RuntimeError):
            _log.debug("standalone enable sync failed: %s", sid,
                       exc_info=True)
    _schedule_routes_refresh()
    return {"code": 0, "msg": "ok"}


@router.post("/v/api/ext/source/loose-filter")
async def ext_source_loose(request: Request):
    from app import _schedule_routes_refresh, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    sid = body.get("id", "")
    on = bool(body.get("loose_filter"))
    ok, info = await asyncio.to_thread(config.set_loose_filter, sid, on)
    if not ok:
        return JSONResponse({"code": 404, "msg": info}, status_code=404)
    # 放宽规则变化要清掉该源作用域的页缓存，旧的过滤结果才不会残留
    try:
        with catalog._lock:
            stale = [k for k in catalog._page_cache if k[0] == sid]
        for k in stale:
            catalog._page_cache.pop(k, None)
            for buf in (catalog._dense, catalog._seen_guids,
                        catalog._scanned_page, catalog._dense_count):
                buf.pop(catalog._scope_key(sid, k[1]), None)
    except Exception:
        _log.debug("ext_source_loose failed", exc_info=True)
        pass
    _schedule_routes_refresh()
    return {"code": 0, "msg": "ok"}


# >>> PRIVATE:ADULT
@router.post("/v/api/ext/source/adult")
async def ext_source_adult(request: Request):
    from app import _schedule_routes_refresh, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    sid = body.get("id", "")
    on = bool(body.get("adult"))
    target = next((s for s in config.all_sources() if s["id"] == sid), None)
    if not target:
        return JSONResponse({"code": 404, "msg": "源不存在"}, status_code=404)
    if on and not target.get("standalone"):
        return JSONResponse({"code": 400, "msg": "请先把该源设为独立媒体库"}, status_code=400)
    ok, info = await asyncio.to_thread(config.set_adult, sid, on)
    if not ok:
        return JSONResponse({"code": 404, "msg": info}, status_code=404)
    if str(target.get("kind") or "") == "dblib" and \
            bool(target.get("adult")) != on:
        # 修 bug「资源站页改 .db 成人标记不清存量 brief」：隔离
        # 口径变了旧 brief 仍按旧标记出搜索；purge 后冷详情本地
        # 反查重建，续播不断链（同 dblib 专用 update 口径）。
        try:
            from store import store as _store
            await asyncio.to_thread(_store.forget_provider, str(sid))
        except (ImportError, AttributeError, RuntimeError, ValueError):
            _log.debug("source adult forget brief failed", exc_info=True)
    _schedule_routes_refresh()
    return {"code": 0, "msg": "ok"}
# <<< PRIVATE:ADULT


@router.post("/v/api/ext/source/delete")
async def ext_source_delete(request: Request):
    from app import _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    ok, info = await asyncio.to_thread(config.remove_source,
                                        body.get("id", ""))
    if not ok:
        return JSONResponse({"code": 404, "msg": info}, status_code=404)
    # 修 bug「通用源管理删除不清存量 brief」：资源站页删除 .db
    # （及任意源）后旧 brief/合并线仍可播、直连仍给原地址；
    # 同 dblib 专用删除口径清 brief 与合并线。
    try:
        from store import store as _store
        await asyncio.to_thread(
            _store.forget_provider, str(body.get("id") or ""))
    except (ImportError, AttributeError, RuntimeError, ValueError):
        _log.debug("source delete forget brief failed", exc_info=True)
    _sync_guoapp_live_source()
    _agg_cache_clear()
    _schedule_routes_refresh()
    return {"code": 0, "msg": "deleted"}


@router.post("/v/api/ext/source/restore")
async def ext_source_restore(request: Request):
    from app import _agg_cache_clear, _AGG_CACHE, _search_cache, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    await asyncio.to_thread(config.restore_builtin)
    _agg_cache_clear()
    return {"code": 0, "msg": "restored"}


@router.post("/v/api/ext/source/refresh")
async def ext_source_refresh(request: Request):
    """刷新站点列表：重建分类路由 + 清空搜索/聚合缓存，返回最新健康画像。

    用途：用户批量改启用/停用、改接口地址、或发现「海量片库」分类不对时，
    不必重启插件——一次调用把派生数据全部对齐到当前配置。

    body:
      scope   "routes"（默认，只重建路由）/ "all"（再清搜索缓存+重载配置）
      probe   bool，为 True 时顺带并发探活所有已启用源（较慢，默认 False）

    返回：
      sources      当前源列表（id/name/api/enabled/standalone/kind/priority）
      counts       total / enabled / standalone
      health       每个源的健康等级（0 健康 / 1 慢 / 2 高失败率 / 3 冷却中）
      routes       catalog 重建结果（分类数、耗时）
      elapsed_ms   整体耗时
    """
    from app import _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache, app, config  # noqa: E402,F401
    t0 = time.perf_counter()
    try:
        body = await request.json()
    except ValueError:  # 无效/空 JSON 体按空 dict 处理
        body = {}
    if not isinstance(body, dict):
        body = {}
    scope = str(body.get("scope") or "routes").lower()
    do_probe = bool(body.get("probe"))

    # 1) 强制重载配置文件：用户在容器外手改了 config.json 也能生效。
    if scope == "all":
        try:
            await asyncio.to_thread(config.load)
        except Exception:  # noqa: BLE001
            _log.debug("refresh: config.load failed", exc_info=True)

    # 2) 清缓存：配置变了，旧的搜索结果/聚合结果一律不再可信。
    cleared = {}
    try:
        _agg_cache_clear()
        cleared["search"] = True
    except Exception:  # noqa: BLE001
        cleared["search"] = False
    try:
        _agg_cache_clear()
        cleared["agg"] = True
    except Exception:  # noqa: BLE001
        cleared["agg"] = False

    # 3) 重建分类路由（海量片库按站点分类深翻要用）。
    #    这一步要拉每个 CMS 源的分类表 + 每类探一个代表叶子，站点多时会
    #    跑很久（18 个源实测约 6s，几百个源更久）。用户点「刷新」通常只想
    #    让列表/缓存对齐，不该被网络拖着等，所以给个短超时：超时就先返回，
    #    后台继续跑完（catalog 内部有 _refreshing 去重，不会叠加多轮）。
    routes_info: dict = {}
    refresh_timeout = 3.0
    try:
        refresh_timeout = float(body.get("routes_timeout") or 3.0)
    except (TypeError, ValueError):
        pass
    refresh_timeout = max(0.0, min(60.0, refresh_timeout))
    try:
        routes_info = await asyncio.wait_for(
            catalog.refresh_routes(config.enabled_sources(), manual=True),
            timeout=refresh_timeout) or {}
    except asyncio.TimeoutError:
        # 后台补跑：这里不能直接 await，起个任务就走。
        routes_info = {"pending": True, "timeout_s": refresh_timeout}
        _schedule_routes_refresh()
    except Exception as exc:  # noqa: BLE001
        _log.debug("refresh: refresh_routes failed", exc_info=True)
        routes_info = {"error": f"{type(exc).__name__}: {exc}"[:200]}

    # 4) 可选：并发探活（复用现有探活实现，慢，默认关）。
    if do_probe:
        try:
            await source_probe.start(config.enabled_sources(), limit=0)
            await asyncio.wait_for(source_probe.wait(), timeout=120)
        except Exception:  # noqa: BLE001
            _log.debug("refresh: probe failed", exc_info=True)

    # 5) 汇总：源列表 + 健康画像。
    sources = config.all_sources()
    overrides = config.read("source_priority") or {}
    snap = {}
    try:
        snap = sourcehealth.snapshot()
    except Exception:  # noqa: BLE001
        _log.debug("refresh: health snapshot failed", exc_info=True)
    out_sources = []
    for s in sources:
        st = snap.get(s.get("id") or "") or {}
        out_sources.append({
            "id": s.get("id"), "name": s.get("name"), "api": s.get("api"),
            "enabled": bool(s.get("enabled")),
            "standalone": bool(s.get("standalone")),
            "kind": s.get("kind") or "cms",
            "builtin": bool(s.get("builtin")),
            "priority": providers.source_priority(s, overrides),
            "grade": st.get("grade"),
            "samples": st.get("samples", 0),
            "success_rate": st.get("success_rate"),
            "avg_latency": st.get("avg_latency"),
        })
    return {"code": 0, "msg": "", "data": {
        "sources": out_sources,
        "counts": {
            "total": len(out_sources),
            "enabled": sum(1 for s in out_sources if s["enabled"]),
            "standalone": sum(1 for s in out_sources if s["standalone"]),
        },
        "health": snap,
        "routes": routes_info,
        "cleared": cleared,
        "elapsed_ms": int((time.perf_counter() - t0) * 1000),
    }}


@router.post("/v/api/ext/source/diagnose")
async def ext_source_diagnose(request: Request):
    from app import config  # noqa: E402
    from source_diagnostics import diagnose_cms
    body = await request.json()
    sid = body.get("id")
    src = next((s for s in config.all_sources() if s.get("id") == sid), None)
    if src is None:
        src = {"id": sid or "custom", "name": body.get("name") or "custom",
               "api": body.get("api") or ""}
    if not src.get("api"):
        return JSONResponse({"code": 400, "msg": "缺少 api"}, status_code=400)
    data = await diagnose_cms(src, str(body.get("keyword") or "庆余年")[:80])
    return {"code": 0, "msg": "", "data": data}


@router.post("/v/api/ext/t4/diagnose")
async def ext_t4_diagnose(request: Request):
    from app import ext_client, t4_service, config  # noqa: E402
    from t4_diagnostics import diagnose
    body = await request.json()
    sid = str(body.get("id") or "")
    source = next((s for s in config.all_sources()
                   if s.get("id") == sid and s.get("kind") == "t4"), None)
    if source is None:
        return JSONResponse({"code": 404, "msg": "T4源不存在"}, status_code=404)
    data = await diagnose(t4_service, ext_client(request), source,
                          str(body.get("guid") or ""))
    return {"code": 0, "msg": "", "data": data}


@router.post("/v/api/ext/source/test")
async def ext_source_test(request: Request):
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    api = (body.get("api") or "").strip()
    sid = body.get("id")
    src = next((s for s in config.all_sources() if s["id"] == sid), None)
    if not api and sid:
        if not src:
            return JSONResponse({"code": 404, "msg": "源不存在"}, status_code=404)
        api = src["api"]
    keyword = (body.get("keyword") or "庆余年").strip()
    # >>> PRIVATE:IDJ
    # 资源站页测 idj/guoapp 已装源：走插件健康检测（search/home），
    # 不能拿 idj:// 地址当 CMS 接口探（必失败误报）。失败不删除。
    if src and str(src.get("kind") or "") == "idj":
        import idj as _idjmod
        key = str(src.get("_script_key") or str(sid or "")[4:])
        probe = await asyncio.to_thread(_idjmod.health_probe, [key])
        row = (probe.get("results") or [{}])[0]
        return {"code": 0, "msg": "", "data": {
            "id": sid, "ok": bool(row.get("ok")),
            "elapsed_ms": int(row.get("ms") or 0),
            "count": int(row.get("count") or 0),
            "error": str(row.get("error") or ""),
            "reason": str(row.get("reason") or "")}}
    # <<< PRIVATE:IDJ
    # >>> PRIVATE:DDUO
    if features.DDUO:
        xsrc = next((s for s in config.all_sources() if s.get("xsrc")
                     and (s["id"] == sid or (not sid and s["api"] == api))), None)
        if xsrc:
            result = await providers.dduo_probe_source(xsrc, keyword=keyword)
            return {"code": 0, "msg": "", "data": result}
    # <<< PRIVATE:DDUO
    result = await providers.probe_source(api, keyword=keyword, source=src)
    return {"code": 0, "msg": "", "data": result}


@router.post("/v/api/ext/source/test-all")
async def ext_source_test_all(request: Request):
    """并发探测全部源，返回 [{id,name,...result}]。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    sem = asyncio.Semaphore(4)  # 有界并发（移植上游 beta.4，B10）

    async def one(s):
        async with sem:
            # >>> PRIVATE:IDJ
            if str(s.get("kind") or "") == "idj":
                import idj as _idjmod
                key = str(s.get("_script_key") or str(s["id"])[4:])
                probe = await asyncio.to_thread(
                    _idjmod.health_probe, [key])
                row = (probe.get("results") or [{}])[0]
                r = {"ok": bool(row.get("ok")),
                     "elapsed_ms": int(row.get("ms") or 0),
                     "count": int(row.get("count") or 0),
                     "error": str(row.get("error") or ""),
                     "reason": str(row.get("reason") or "")}
                r.update(id=s["id"], name=s["name"],
                         enabled=bool(s.get("enabled")),
                         builtin=bool(s.get("builtin")))
                return r
            # <<< PRIVATE:IDJ
            r = await providers.probe_source(s["api"], source=s)
            # >>> PRIVATE:DDUO
            if features.DDUO and s.get("xsrc"):
                r = await providers.dduo_probe_source(s)
            # <<< PRIVATE:DDUO
            r.update(id=s["id"], name=s["name"], enabled=bool(s.get("enabled")),
                     builtin=bool(s.get("builtin")))
            return r
    results = await asyncio.gather(*[one(s) for s in config.all_sources()],
                                   return_exceptions=True)
    out = [r for r in results if isinstance(r, dict)]
    return {"code": 0, "msg": "", "data": out}


# ---------------- CMS 源批量体检（移植上游 v0.2.71） ----------------
@router.post("/v/api/ext/source/health-check")
async def ext_source_health_check(request: Request):
    """用常见热门关键词批量检测纯 CMS 资源站有效性。

    任一热门词搜到结果即有效；全部搜不到才判失效，并把失效源写入源健康画像
    （record False 累积触发熔断），起播/竞速自动跳过。仅检测纯苹果 CMS 源，
    爬虫/小雅等专有源不走此检测。"""
    from app import _source_health_enabled, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        body = await request.json()
    except Exception:
        _log.debug("ext_source_health_check failed", exc_info=True)
        body = {}
    # 限制并发，避免一次性打爆源站
    try:
        concurrency = max(1, min(8, int(body.get("concurrency") or 4)))
    except (TypeError, ValueError):
        concurrency = 4
    # 2026-11-13：源健康检查同样覆盖【全部源】（原来只挑纯 CMS，
    # spider/drpy/t4/catvod 全被跳过 → 那些源的健康画像永远是空的）。
    targets = list(config.all_sources())
    sem = asyncio.Semaphore(concurrency)

    async def one(s):
        from app import _source_health_enabled  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        async with sem:
            try:
                r = await providers.probe_any_source(s)
            except Exception as exc:  # noqa: BLE001
                _log.debug("one failed", exc_info=True)
                # 网络层失败不代表站点失效，返回 None 表示「未定论」，
                # 否则一次 DNS 抖动就会把成批源报成 dead 并自动禁用。
                net = providers._is_net_layer_error(exc)
                r = {"alive": None if net else False, "ok": not net, "status": 0,
                     "elapsed_ms": 0, "count": 0, "sample": "",
                     "error": type(exc).__name__, "hit": "", "tried": [],
                     "reason": ("网络层失败，未定论" if net
                                else f"探测异常：{type(exc).__name__}")}
            sk = sourcehealth.source_key_of(s.get("id"), s) or s.get("id", "")
            # 回写源健康：仅明确的有效/失效才累计；可访问但无基准热门命中
            # （alive=None）不进入播放熔断，避免误伤小众正常源（上游 B11）。
            if sk and _source_health_enabled() \
                    and r.get("alive") is not None:
                sourcehealth.record(
                    sk, bool(r.get("alive")),
                    (r.get("elapsed_ms") or 0) / 1000.0,
                    reason=(str(r.get("reason") or "")
                            or str(r.get("error") or "")))
            # 公开构建剥离 AUTOHEAL/RISK 块后恒为 False，初始化必须在块外，
            # 否则下方 return 引用未定义变量（2026-12-16 公开版修复）。
            auto_disabled = False
            # >>> PRIVATE:AUTOHEAL 探活失败自动禁用（2026-11-13）
            # 只有在【明确判定失效】（alive is False，接口可达但搜不到任何结果）
            # 时才自动禁用；alive=None（不可达/无运行时）不动，避免误禁。
            if body.get("auto_disable", True) and r.get("alive") is False:
                try:
                    if await asyncio.to_thread(
                            config.set_source_enabled,
                            str(s.get("id")), False):
                        auto_disabled = True
                        _log.info("auto disable dead source id=%s",
                                  s.get("id"))
                except Exception:  # noqa: BLE001
                    _log.debug("auto disable failed", exc_info=True)
            # <<< PRIVATE:AUTOHEAL
            # >>> PRIVATE:RISK 风险源自动禁用（2026-11-13）
            # CMS/TVBox 源导入路径没有 risk 字段（只有爬虫源有），这里用同一
            # 套关键词兜底判定；风险源即便探活通过也禁用，避免拖慢聚合或在
            # 缺登录态时报错。
            if body.get("auto_disable_risk", True) and not auto_disabled:
                try:
                    if providers.source_is_risky(s):
                        if await asyncio.to_thread(
                                config.set_source_enabled,
                                str(s.get("id")), False):
                            auto_disabled = True
                            _log.info("auto disable risky source id=%s",
                                      s.get("id"))
                except Exception:  # noqa: BLE001
                    _log.debug("risk disable failed", exc_info=True)
            # <<< PRIVATE:RISK
            return {
                "id": s.get("id"), "name": s.get("name", ""),
                # alive 三态：True 可用 / False 失效 / None 未定论（网络层失败）
                "alive": r.get("alive"), "hit": r.get("hit", ""),
                "tried": r.get("tried", []), "count": r.get("count", 0),
                "elapsed_ms": r.get("elapsed_ms", 0),
                "status": r.get("status", 0), "error": r.get("error", ""),
                "reason": r.get("reason", ""),
                "dead": sourcehealth.is_dead(sk) if sk else False,
                "auto_disabled": auto_disabled,
            }

    results = await asyncio.gather(*[one(s) for s in targets])
    # 三态统计：alive=True 才算可用，alive=None 单列「未定论」，不混进失效。
    alive_n = sum(1 for r in results if r["alive"] is True)
    unknown_n = sum(1 for r in results if r["alive"] is None)
    disabled_n = sum(1 for r in results if r.get("auto_disabled"))
    return {"code": 0, "msg": "", "data": {
        "total": len(results), "alive": alive_n,
        "dead": len(results) - alive_n - unknown_n,
        "unknown": unknown_n,
        "auto_disabled": disabled_n,
        "keywords": list(providers.PROBE_HOT_KEYWORDS),
        "results": results}}


# ---------------- CMS 源批量探活（移植上游 beta.3，B9） ----------------
@router.post("/v/api/ext/source/probe/start")
async def ext_source_probe_start(request: Request):
    """启动可取消的 CMS 源批量探活（默认并发 4，实时进度）。"""
    from app import _managed_task, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    import source_probe as _probe
    try:
        body = await request.json()
    except Exception:
        _log.debug("ext_source_probe_start failed", exc_info=True)
        body = {}
    if not isinstance(body, dict):
        body = {}
    try:
        concurrency = max(1, min(8, int(body.get("concurrency") or 4)))
    except (TypeError, ValueError):
        concurrency = 4
    # 选中测活 {ids:[...]}：只测选中源（按 ids 顺序，未知 id 忽略），
    # disable_sink=None 绝不删除/停用——用户勾选复测不该有副作用，
    # 清理死源走 /source/cleanup-dead 显式确认。ids 为空 400。
    if "ids" in body:
        raw_ids = body.get("ids")
        if not isinstance(raw_ids, list):
            return JSONResponse({"code": 400, "msg": "ids 须为数组"},
                                status_code=400)
        wanted: list[str] = []
        for sid in raw_ids:
            sid_s = str(sid or "").strip()
            if sid_s and sid_s not in wanted:
                wanted.append(sid_s)
        if not wanted:
            return JSONResponse({"code": 400, "msg": "ids 为空"},
                                status_code=400)
        by_id = {str(s.get("id") or ""): s
                 for s in config.all_sources()}
        targets = [by_id[sid] for sid in wanted if sid in by_id]
        return {"code": 0, "msg": "", "data": await _probe.start(
            targets, concurrency=concurrency, limit=0,
            disable_sink=None)}
    # scope=all 全源探活（默认，含已禁用源）；scope=suspect 只探「疑似失效」
    # （从未成功且样本 >= 3）—— 2026-11-27 P2：全源探活 175 个源太慢且健康源
    # 白探一遍；复活探测只打死源，成功即画像归零自动复活（源站换域名恢复的
    # 情况下不用等 1 小时退避窗口）。复活探测不删源：失败只推进退避级别。
    scope = str(body.get("scope") or "all").strip().lower()
    if scope == "suspect":
        snap = sourcehealth.snapshot()
        suspects = {k for k, v in snap.items()
                    if (v.get("samples") or 0) >= 3
                    and not (v.get("last_ok") or 0)}
        targets = [s for s in config.all_sources()
                   if str(s.get("id") or "") in suspects]
        return {"code": 0, "msg": "", "data": await _probe.start(
            targets, concurrency=concurrency, limit=0,
            disable_sink=None)}
    # 2026-11-13：探活覆盖【全部源】（含已禁用），不只纯 CMS ——
    # 原实现只挑 _is_pure_cms，spider/drpy/t4/catvod/xsrc 全被跳过，
    # 用户看到的「探活不全」即此。已禁用源也探，便于发现恢复可用的源。
    targets = list(config.all_sources())

    def _disable(sid: str) -> None:
        """探活判定失效/危险 → 直接从源列表删除（用户要求删而非禁）。

        sink 是同步签名（source_probe 在事件循环里同步调用），
        remove_source 的落盘（_persist fsync）不能堵循环：改托管
        后台任务走 to_thread。探活结果的 removed 标记本就是乐观
        置位（删除失败也置 True），语义不变；删除在后台落盘
        （config _LOCK 保序），失败记日志。无运行中事件循环时
        （同步上下文直调）退回同步删除。"""
        if not sid:
            return
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            config.remove_source(sid)
            return
        task = _managed_task(asyncio.to_thread(config.remove_source, sid),
                             name="probe-disable-remove")

        def _log_failure(done):
            if not done.cancelled() and done.exception() is not None:
                _log.debug("probe disable remove failed: id=%s", sid,
                           exc_info=done.exception())

        task.add_done_callback(_log_failure)

    return {"code": 0, "msg": "", "data": await _probe.start(
        targets, concurrency=concurrency, limit=0,
        disable_sink=_disable)}


@router.get("/v/api/ext/source/probe/status")
async def ext_source_probe_status():
    """批量探活实时进度（700ms 轮询；已完成结果保留）。"""
    import source_probe as _probe
    return {"code": 0, "msg": "", "data": _probe.status()}


@router.post("/v/api/ext/source/probe/cancel")
async def ext_source_probe_cancel():
    """中止批量探活（已完成结果保留）。"""
    import source_probe as _probe
    return {"code": 0, "msg": "", "data": _probe.cancel()}


def _cleanup_dead_sync(config, ids) -> dict:
    """清理死源同步本体（调用方走 to_thread，落盘不占事件循环）。

    ids 为列表：停用其中仍启用的源（未知/已停用进 skipped）；
    ids 为 None：按 healthcheck.classify_source 口径算死源停用。
    只停用不删除：内置源停用即隐藏、可恢复，自定义源保留配置。
    返回 {done:[id], skipped:[id], dead:[{id,name,builtin}]}，
    dead 为本次实际停用源的明细（前端二次确认后展示结果）。"""
    sources = config.all_sources()
    by_id = {str(s.get("id") or ""): s for s in sources}
    skipped: list[str] = []
    if ids is not None:
        targets = []
        seen: set[str] = set()
        for sid in ids:
            sid_s = str(sid or "").strip()
            if not sid_s or sid_s in seen:
                continue
            seen.add(sid_s)
            src = by_id.get(sid_s)
            if src is None or not src.get("enabled"):
                skipped.append(sid_s)
            else:
                targets.append(src)
    else:
        snap = sourcehealth.snapshot()
        now = time.time()
        targets = [s for s in sources
                   if healthcheck.classify_source(
                       s, snap.get(str(s.get("id") or "")), now) == "dead"]
    target_ids = [str(s.get("id") or "") for s in targets]
    result = healthcheck.disable_dead_sources(target_ids)
    done = result.get("done") or []
    skipped.extend(result.get("skipped") or [])
    dead = [{"id": str(s.get("id") or ""),
             "name": s.get("name") or str(s.get("id") or ""),
             "builtin": bool(s.get("builtin"))}
            for s in targets if str(s.get("id") or "") in set(done)]
    return {"done": done, "skipped": skipped, "dead": dead}


@router.post("/v/api/ext/source/cleanup-dead")
async def ext_source_cleanup_dead(request: Request):
    """一键清理死源（只停用不删除，二次确认在前端）。

    body {ids:[...]} 停用选中启用源；无 ids 按 healthcheck 口径
    算死源停用；ids=[] 视为无选中、不动任何源（防误清全量）。
    停用后清聚合缓存并调度路由刷新。"""
    from app import _agg_cache_clear, config  # noqa: E402,F401 延迟导入
    try:
        body = await request.json()
    except (ValueError, TypeError):
        body = {}
    if not isinstance(body, dict):
        body = {}
    ids = body.get("ids") if "ids" in body else None
    if ids is not None and not isinstance(ids, list):
        return JSONResponse({"code": 400, "msg": "ids 须为数组"},
                            status_code=400)
    result = await asyncio.to_thread(
        _cleanup_dead_sync, config,
        [str(i) for i in ids][:500] if ids is not None else None)
    if result["done"]:
        _agg_cache_clear()
        _schedule_routes_refresh()
    return {"code": 0, "msg": "ok", "data": result}


def _normalize_api(api: str) -> tuple[str, str] | None:
    """api 规范化 → (exact_key, host_key)，非 http(s)/无 host 返回 None。

    scheme/host 小写、去默认端口、去尾斜杠；path 大小写与 query
    保留（采集 token 不同不算完全重复）。host_key 只含 host[:端口]，
    同 host 不同 scheme/path 归同一疑似组。"""
    raw = str(api or "").strip()
    if not raw.lower().startswith(("http://", "https://")):
        return None
    try:
        parts = urlsplit(raw)
        port = parts.port
    except ValueError:
        return None
    host = (parts.hostname or "").lower()
    if not host:
        return None
    scheme = parts.scheme.lower()
    if (scheme == "http" and port == 80) or \
            (scheme == "https" and port == 443):
        port = None
    host_key = host if port is None else f"{host}:{port}"
    path = (parts.path or "").rstrip("/")
    exact = f"{scheme}://{host_key}{path}"
    if parts.query:
        exact += f"?{parts.query}"
    return exact, host_key


def duplicate_groups(sources: list[dict],
                     grades: dict | None = None) -> list[dict]:
    """重复源检测（纯函数，只提示不自动合并/停用）。

    exact 组：规范化 api 完全相同；host 组：同 host 但存在不同
    path（疑似同一站点的多条入口，含 exact 成员）。keep 优先：
    启用 > 健康 grade 低（未知按 1.5，介于慢与高失败率之间）>
    列表序。返回 [{key,kind,ids,names,apis,keep_id,disable_ids}]，
    exact 组在前、组内与组间均按首次出现序。"""
    rows = []
    for idx, s in enumerate(sources or []):
        norm = _normalize_api(str(s.get("api") or ""))
        if norm is None:
            continue
        sid = str(s.get("id") or "")
        grade = (grades or {}).get(sid, s.get("grade"))
        rows.append({"idx": idx, "id": sid,
                     "name": s.get("name") or sid,
                     "api": str(s.get("api") or ""),
                     "enabled": bool(s.get("enabled")),
                     "grade": grade, "exact": norm[0], "host": norm[1]})

    def _keep(members: list[dict]) -> dict:
        def rank(r):
            g = r["grade"]
            g = float(g) if isinstance(g, (int, float)) else 1.5
            return (0 if r["enabled"] else 1, g, r["idx"])
        return min(members, key=rank)

    def _group(key: str, kind: str, members: list[dict]) -> dict:
        keep = _keep(members)
        return {"key": key, "kind": kind,
                "ids": [r["id"] for r in members],
                "names": [r["name"] for r in members],
                "apis": [r["api"] for r in members],
                "keep_id": keep["id"],
                "disable_ids": [r["id"] for r in members
                                if r["id"] != keep["id"]]}

    exact_map: dict[str, list[dict]] = {}
    host_map: dict[str, list[dict]] = {}
    for r in rows:
        exact_map.setdefault(r["exact"], []).append(r)
        host_map.setdefault(r["host"], []).append(r)
    groups = [_group(key, "exact", members)
              for key, members in exact_map.items() if len(members) > 1]
    for key, members in host_map.items():
        # 同 host 只有同一 exact 入口时已由 exact 组覆盖，不重复报
        if len({r["exact"] for r in members}) > 1:
            groups.append(_group(key, "host", members))
    return groups


@router.post("/v/api/ext/source/duplicates")
async def ext_source_duplicates(request: Request):
    """重复源检测：exact 完全重复 + 同 host 疑似组，只提示不合并。"""
    from app import config  # noqa: E402,F401 延迟导入
    snap = sourcehealth.snapshot()
    grades = {sid: st.get("grade") for sid, st in snap.items()}
    groups = duplicate_groups(config.all_sources(), grades)
    return {"code": 0, "msg": "", "data": {"groups": groups}}


def _is_pure_cms(s: dict) -> bool:
    """纯苹果 CMS 源（非 jar 爬虫 / 小雅 / dduo / DRPY / T4）。
    移植上游 v0.2.69/71（CMS 源导入/导出、批量体检共用）。"""
    if s.get("spider_src") or s.get("catvod") \
            or s.get("xsrc") or s.get("drpy") or s.get("t4"):
        return False
    if str(s.get("id", "")).startswith(("spider-", "drpy-", "t4-")):
        return False
    return bool(str(s.get("api", "")).startswith(("http://", "https://")))


# ---------------- CMS 源导入 / 导出（移植上游 v0.2.69） ----------------
@router.get("/v/api/ext/source/export",
                  dependencies=[Depends(_require_admin)])
async def ext_source_export():
    """导出纯 CMS 源为可移植 JSON（只含名称/接口/启用/独立库/非过滤等通用字段，
    不含 id/内置标记，便于跨设备导入；jar/小雅等不属本页范围）。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    out = []
    idj = []
    for s in config.all_sources():
        if str(s.get("kind") or "") == "idj":
            idj.append({k: s.get(k) for k in (
                "id", "name", "api", "kind", "enabled", "standalone",
                "_script_key", "type", "adult", "permissions", "settings")
                if k in s})
            continue
        if not _is_pure_cms(s):
            continue
        out.append({
            "name": s.get("name", ""), "api": s.get("api", ""),
            "enabled": bool(s.get("enabled", True)),
            "standalone": bool(s.get("standalone", False)),
            "loose_filter": bool(s.get("loose_filter", False)),
        })
    scripts: dict[str, str] = {}
    if idj:
        try:
            import idj as _idjmod
            # export_payload 读 registry + 逐脚本读文件 base64（同步 IO）：
            # 移出事件循环，插件多时不卡播放/搜索。
            idj, scripts = await asyncio.to_thread(
                _idjmod.export_payload, idj)
        except Exception:  # noqa: BLE001
            _log.debug("source export: idj payload failed", exc_info=True)
    # source_meta：置顶/标签/拖拽序/排序模式/优先级随备份走，
    # 导入时按已知 id 过滤应用（自定义 id 由 api 哈希派生、
    # 内置/idj id 稳定，跨设备可对上）。
    source_meta = {
        "pinned": list(config.read("source_pinned", []) or []),
        "tags": dict(config.read("source_tags", {}) or {}),
        "user_order": list(config.read("source_user_order", []) or []),
        "sort_mode": str(config.read("source_sort_mode", "auto")
                         or "auto"),
        "priority": dict(config.read("source_priority", {}) or {}),
    }
    return {"code": 0, "msg": "", "data": {
        "version": 3, "sources": out, "idj_sources": idj,
        "idj_scripts": scripts, "source_meta": source_meta}}


