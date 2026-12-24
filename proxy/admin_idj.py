"""idj/guoapp 插件域（阶段 3 从 admin_api.py 拆出）。

整个域在 PRIVATE:IDJ 标记内：公开构建剥离后只剩空 router，
admin_api 的名字重导出同步剥离，include 照常工作。
"""
from __future__ import annotations

import asyncio
import json
import threading

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse

import config as cfgmod
import providers
import sourcehealth
from admin_common import (_plugin_ack_gate, _require_admin_write,
                          _sync_guoapp_live_source)
from catalog import catalog
from fnlog import get_logger

_log = get_logger("app")

router = APIRouter(dependencies=[Depends(_require_admin_write)])

# >>> PRIVATE:IDJ

@router.post("/v/api/ext/source/import-idj")
async def ext_import_idj(request: Request):
    """导入 idj1 插件订阅或 .idjplugin 整包。"""
    from app import _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache
    import idj as idjmod
    body = await request.json()
    gate = _plugin_ack_gate(body)
    if gate is not None:
        return gate
    try:
        if body.get("url"):
            res = await asyncio.to_thread(
                idjmod.import_subscription, str(body["url"]).strip())
        elif body.get("text"):
            text = str(body["text"])
            if text.lstrip().startswith("{"):
                obj = idjmod._loads_json(text, "粘贴/上传内容")
                if isinstance(obj, dict) and "plugins" in obj:
                    res = await asyncio.to_thread(
                        idjmod.import_subscription, "", text=text)
                else:
                    # 文件上传时带文件名，manifest 无 name 时作显示名兜底
                    res = {"items": await asyncio.to_thread(
                        idjmod.import_bundle, text,
                        str(body.get("name") or "").strip()[:60])}
            else:
                res = await asyncio.to_thread(
                    idjmod.import_subscription, "", text=text)
        else:
            return JSONResponse({"code": 400, "msg": "需提供 url 或 text"}, status_code=400)
        rows = idjmod.remote_sources()
        result = await asyncio.to_thread(
            cfgmod.config.import_idj_sources, rows)
        _agg_cache_clear(); _schedule_routes_refresh()
        return {"code": 0, "msg": "", "data": {"import": res, "sources": result}}
    except Exception as exc:
        _log.debug("ext_import_idj failed", exc_info=True)
        return JSONResponse({"code": 502, "msg": f"idj 导入失败：{type(exc).__name__}: {exc}"}, status_code=502)


def _probe_snapshot():
    from app import app
    return dict(getattr(app.state, "idj_probe_status", {"state": "idle"}))


@router.get("/v/api/ext/idj/status")
async def ext_idj_status(probe_only: bool = False):
    """已安装 idj1 插件列表（含未启用）+ 已保存订阅源，供管理页展示。"""
    if probe_only:
        return {"code": 0, "msg": "", "data": {"probe": _probe_snapshot()}}
    import idj as _idjmod
    plugins = _idjmod.remote_status()
    return {"code": 0, "msg": "", "data": {
        "probe": _probe_snapshot(),
        "plugins": plugins,
        "subscriptions": _idjmod.subscriptions(),
        "standalone_count": sum(1 for p in plugins if p.get("standalone")),
    }}


@router.post("/v/api/ext/idj/subscription-update")
async def ext_idj_subscription_update(request: Request):
    """一键更新已保存的订阅源（body.url 指定单个，空则全部）。"""
    from app import _agg_cache_clear, _schedule_routes_refresh
    import idj as idjmod
    body = await request.json() or {}
    url = str(body.get("url") or "").strip()
    urls = [url] if url else [s["url"] for s in idjmod.subscriptions()]
    if not urls:
        return JSONResponse(
            {"code": 400, "msg": "没有已保存的订阅源，先按 URL 导入一次"},
            status_code=400)
    results = []
    for u in urls:
        try:
            res = await asyncio.to_thread(idjmod.import_subscription, u)
            results.append({"url": u, "ok": True, "import": res})
        except Exception as exc:  # noqa: BLE001 单个订阅失败不影响其余
            _log.debug("ext_idj_subscription_update failed: %s", u,
                       exc_info=True)
            results.append({"url": u, "ok": False, "error": str(exc)[:200]})
    rows = idjmod.remote_sources()
    result = await asyncio.to_thread(
        cfgmod.config.import_idj_sources, rows)
    _agg_cache_clear(); _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": {"results": results,
                                           "sources": result}}


@router.post("/v/api/ext/idj/subscription-remove")
async def ext_idj_subscription_remove(request: Request):
    """删除一条订阅源记录（不删已装插件）。"""
    body = await request.json() or {}
    import idj as _idjmod
    if not await asyncio.to_thread(
            _idjmod.remove_subscription, str(body.get("url") or "")):
        return JSONResponse({"code": 400, "msg": "未知订阅源"},
                            status_code=400)
    return {"code": 0, "msg": "", "data": {"ok": True}}


@router.post("/v/api/ext/idj/bulk-toggle")
async def ext_idj_bulk_toggle(request: Request):
    """批量启停：{keys:[...], enabled} 或 {scope:"unhealthy", enabled:false}。"""
    body = await request.json() or {}
    import idj as _idjmod
    if str(body.get("scope") or "") == "unhealthy":
        keys = _idjmod.unhealthy_keys()
    else:
        keys = [str(k) for k in (body.get("keys") or []) if str(k or "")]
    if not keys:
        return {"code": 0, "msg": "", "data": {"done": 0, "failed": []}}
    data = await asyncio.to_thread(
        _idjmod.bulk_set_enabled, keys, bool(body.get("enabled")))
    from app import _schedule_routes_refresh  # noqa: E402
    _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": data}


def _forget_deleted_idj_sources(keys) -> None:
    """已删 idj/guoapp 源的缓存/计数同步清理（自动删与手动删共用）。"""
    keys = [str(k) for k in keys if str(k or "")]
    if not keys:
        return
    _sync_guoapp_live_source()
    for key in keys:
        providers.forget_idj_source(f"idj-{key}")
        catalog.forget_source(f"idj-{key}")
        sourcehealth.reset(f"idj:{key}")
    try:
        from play_proxy import clear_idj_resolved_cache
        clear_idj_resolved_cache()
    except ImportError:
        _log.debug("deleted source play cache clear failed", exc_info=True)
    try:
        from app import _agg_cache_clear, _schedule_routes_refresh
        _agg_cache_clear(); _schedule_routes_refresh()
    except (ImportError, RuntimeError):
        _log.debug("deleted source refresh failed", exc_info=True)


async def _delete_failed_probe_results(result: dict) -> dict:
    """健康探测后自动删除真失败源（idj 单独/一键、guoapp 同口径）。

    修 bug「idj健康检查失败插件残留难管理」：判定严谨区分——
    只删本次实测真失败（异常非拥堵/超时、或 search/home 0 条）
    且删除时复核仍已装+已启用的源；健康正常、sidecar 拥堵/超时
    （transient）、未启用、未安装、预算跳过一律保留并给出原因，
    管理台可见删了哪些/保留原因。删除同步清理：registry/脚本/
    健康记录/config 源行（含独立库标记）由 remove_remote 清，
    这里再清独立库 home/深翻缓存、catalog 合并/分类缓存、搜索
    聚合缓存、播放解析缓存、源健康画像，并同步 zhibo 托管直播
    订阅与分类路由刷新（独立库卡/计数随之消失）。
    """
    import idj as idjmod
    results = [dict(r) for r in (result.get("results") or [])]
    candidates = [r for r in results
                  if not r.get("ok") and not r.get("transient")
                  and str(r.get("key") or "")]
    status_map: dict = {}
    status_error = False
    if candidates:
        try:
            rows = await asyncio.to_thread(idjmod.remote_status)
            status_map = {str(row.get("key") or ""): row for row in rows}
        except (OSError, RuntimeError, ValueError, TypeError):
            _log.debug("probe delete status read failed", exc_info=True)
            status_error = True
    deleted: list[str] = []
    deleted_keys: list[str] = []
    retained: list[dict] = []
    for r in results:
        key = str(r.get("key") or "")
        name = str(r.get("name") or key)
        r["deleted"] = False
        if r.get("ok"):
            r["retain_reason"] = "健康正常"
            continue
        if r.get("transient"):
            reason = "拥堵或超时，未删除"
        elif not key:
            reason = "未安装，未删除"
        elif status_error:
            reason = "状态读取失败，未删除"
        elif key not in status_map:
            reason = "未安装，未删除"
        elif not status_map[key].get("enabled"):
            reason = "未启用，未删除"
        elif await asyncio.to_thread(idjmod.remove_remote, key):
            r["deleted"] = True
            r["retain_reason"] = ""
            deleted.append(name)
            deleted_keys.append(key)
            continue
        else:
            reason = "删除失败（可能已被删除）"
        r["retain_reason"] = reason
        retained.append({"key": key, "name": name, "reason": reason,
                         "error": str(r.get("error") or "")})
    skipped_details = result.get("skipped_details")
    if isinstance(skipped_details, list) and skipped_details:
        for d in skipped_details:
            if isinstance(d, dict):
                retained.append({
                    "key": str(d.get("key") or d.get("id") or ""),
                    "name": str(d.get("name") or d.get("key")
                                or d.get("id") or ""),
                    "reason": str(d.get("reason") or "跳过，未删除"),
                    "error": ""})
    else:
        for skipped_key in result.get("skipped") or []:
            retained.append({"key": str(skipped_key),
                             "name": str(skipped_key),
                             "reason": "跳过，未删除", "error": ""})
    if deleted_keys:
        _forget_deleted_idj_sources(deleted_keys)
    _log.info("健康测试自动删除失败源 %d 个: %s；保留 %d 个: %s",
              len(deleted), "、".join(deleted), len(retained),
              "、".join(f"{x['name']}（{x['reason']}）" for x in retained))
    return dict(result, results=results, deleted=deleted,
                deleted_keys=deleted_keys,
                deleted_count=len(deleted), retained=retained,
                retained_count=len(retained))


_FAILED_RETEST_DELAY_S = 3600.0


def _schedule_failed_retest(keys, delay: float | None = None) -> int:
    """失败源 10 分钟后自动复测一次（恢复后排序自动排回前面）。

    同 key 已有待复测不重复排；复测只探测不删除。进程重启后
    health.json 里的 next_retest_at 仍在，下次一键测试会重新排。
    """
    keys = [str(k) for k in (keys or []) if str(k or "")]
    if not keys:
        return 0
    try:
        from app import app, _managed_task
    except ImportError:
        _log.debug("failed retest schedule unavailable", exc_info=True)
        return 0
    pending = getattr(app.state, "failed_retest_pending", None)
    if pending is None:
        pending = set()
        app.state.failed_retest_pending = pending
    todo = [k for k in keys if k not in pending]
    if not todo:
        return 0
    pending.update(todo)
    wait = _FAILED_RETEST_DELAY_S if delay is None else float(delay)

    async def _retest():
        try:
            await asyncio.sleep(wait)
            import idj as _idjmod
            result = await asyncio.to_thread(
                _idjmod.health_probe, todo, budget=300.0)
            _log.info("失败源自动复测完成: 正常 %d 失败 %d（%s）",
                      result.get("ok_count", 0),
                      result.get("fail_count", 0), "、".join(todo))
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 复测失败只记日志不影响前台
            _log.debug("failed retest run failed", exc_info=True)
        finally:
            pending.difference_update(todo)

    _managed_task(_retest(), name="idj-failed-retest")
    return len(todo)


async def _run_idj_probe(keys, status, delete_failed: bool = False,
                         include_uninstalled: bool = False):
    import idj as idjmod
    loop = asyncio.get_running_loop()
    stop = threading.Event()

    def update(done, total):
        if status["state"] == "running":
            status.update(done=done, total=total)

    def progress(done, total):
        if not stop.is_set():
            loop.call_soon_threadsafe(update, done, total)

    try:
        # 一键测试（keys 空）：idj+guoapp 已装全测，并行测未安装
        # guoapp 目录模块（manifest 可达，不安装）；默认不删除
        # （2026-12-17 池田改口径：失败排最后不删除），仅显式
        # delete_failed=true 走旧自动删除。预算给足探完全部。
        budget = 600.0 if not keys else 180.0
        if include_uninstalled and not keys:
            import guoapp as _guo
            result, catalog = await asyncio.gather(
                asyncio.to_thread(idjmod.health_probe, keys,
                                  progress=progress, stop=stop,
                                  budget=budget),
                asyncio.to_thread(_guo.catalog_probe))
            result = dict(result)
            result["results"] = list(result.get("results") or []) + \
                list(catalog.get("results") or [])
            result["ok_count"] = result.get("ok_count", 0) + \
                catalog.get("ok_count", 0)
            result["fail_count"] = result.get("fail_count", 0) + \
                catalog.get("fail_count", 0)
            result["uninstalled_count"] = len(catalog.get("results") or [])
        else:
            result = await asyncio.to_thread(
                idjmod.health_probe, keys, progress=progress, stop=stop,
                budget=budget)
        done = result["ok_count"] + result["fail_count"]
        skipped = len(result["skipped"])
        status.update(state="completed", done=done, total=done + skipped,
                      ok_count=result["ok_count"], fail_count=result["fail_count"],
                      skipped_count=skipped,
                      uninstalled_count=result.get("uninstalled_count", 0))
        if delete_failed:
            result = await _delete_failed_probe_results(result)
            status.update(deleted_count=result["deleted_count"],
                          deleted=result["deleted"],
                          retained=result["retained"],
                          retained_count=result["retained_count"])
        # 失败已装源排自动复测（10 分钟后一次，恢复排回前面）。
        failed_keys = [str(r.get("key") or "")
                       for r in (result.get("results") or [])
                       if not r.get("ok") and r.get("key")
                       and not r.get("deleted")]
        status["retest_scheduled"] = _schedule_failed_retest(failed_keys)
        return result
    except asyncio.CancelledError:
        status["state"] = "cancelled"
        raise
    finally:
        stop.set()
        if status["state"] == "running":
            status["state"] = "failed"


@router.post("/v/api/ext/idj/health-probe")
async def ext_idj_health_probe(request: Request):
    """健康探测：单独测与一键测试同口径，默认不删除。

    2026-12-17 池田改口径：失败排最后不删除（覆盖此前真失败
    自动删除）；仅显式 delete_failed=true 才走旧删除判定。
    include_uninstalled=true 且一键（keys 空）时并行测未安装
    guoapp 目录模块。background=true 异步跑并轮询 status。
    """
    from app import app, _managed_task
    body = await request.json() or {}
    keys = [str(k) for k in (body.get("keys") or []) if str(k or "")] or None
    delete_failed = body.get("delete_failed") is True
    include_uninstalled = body.get("include_uninstalled") is True
    task = getattr(app.state, "idj_probe_task", None)
    if task is None or task.done():
        status = {"state": "running", "done": 0, "total": 0}
        app.state.idj_probe_status = status
        app.state.idj_probe_keys = keys
        app.state.idj_probe_delete = delete_failed
        app.state.idj_probe_uninstalled = include_uninstalled
        task = _managed_task(
            _run_idj_probe(keys, status, delete_failed,
                           include_uninstalled),
            name="idj-health-probe")
        app.state.idj_probe_task = task
    elif app.state.idj_probe_keys != keys or \
            bool(getattr(app.state, "idj_probe_delete", False)) != delete_failed or \
            bool(getattr(app.state, "idj_probe_uninstalled", False)) != include_uninstalled:
        return JSONResponse({"code": 409, "msg": "另一批插件正在探测"}, status_code=409)
    data = _probe_snapshot() if body.get("background") is True else await asyncio.shield(task)
    return {"code": 0, "msg": "", "data": data}


@router.post("/v/api/ext/idj/dedupe")
async def ext_idj_dedupe():
    """清理同插件 id 的重复份（旧版升版遗留），每组保留一份。"""
    import idj as _idjmod
    data = await asyncio.to_thread(_idjmod.dedupe_existing)
    from app import _schedule_routes_refresh  # noqa: E402
    _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": data}


@router.post("/v/api/ext/idj/standalone-clear")
async def ext_idj_standalone_clear():
    """一键取消全部 idj 独立库标记。"""
    import idj as _idjmod
    data = await asyncio.to_thread(_idjmod.clear_standalone)
    from app import _schedule_routes_refresh  # noqa: E402
    _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": data}


@router.post("/v/api/ext/idj/remote-toggle")
async def ext_idj_remote_toggle(request: Request):
    body = await request.json() or {}
    import idj as _idjmod
    if not await asyncio.to_thread(
            _idjmod.set_remote_enabled, str(body.get("key") or ""),
            bool(body.get("enabled"))):
        return JSONResponse({"code": 400, "msg": "未知插件或脚本未就绪"}, status_code=400)
    _sync_guoapp_live_source()
    from app import _schedule_routes_refresh  # noqa: E402
    _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": {"ok": True}}


@router.post("/v/api/ext/idj/remote-remove")
async def ext_idj_remote_remove(request: Request):
    body = await request.json() or {}
    import idj as _idjmod
    key = str(body.get("key") or "")
    if not await asyncio.to_thread(_idjmod.remove_remote, key):
        return JSONResponse({"code": 400, "msg": "未知插件"}, status_code=400)
    _forget_deleted_idj_sources([key])
    return {"code": 0, "msg": "", "data": {"ok": True}}


@router.get("/v/api/ext/guoapp/status")
async def ext_guoapp_status():
    """guoapp 模块目录 + 已装状态（订阅只拉目录，不自动全装）。"""
    import guoapp as _guo
    return {"code": 0, "msg": "", "data": _guo.status()}


@router.post("/v/api/ext/guoapp/subscription")
async def ext_guoapp_subscription(request: Request):
    """添加/刷新 guoapp 订阅目录（body.url 空则用默认索引）。"""
    body = await request.json() or {}
    import guoapp as _guo
    try:
        data = await asyncio.to_thread(
            _guo.fetch_subscription, str(body.get("url") or ""))
    except (ValueError, OSError, RuntimeError) as exc:
        _log.debug("ext_guoapp_subscription failed", exc_info=True)
        return JSONResponse(
            {"code": 502, "msg": f"guoapp 订阅拉取失败：{exc}"},
            status_code=502)
    return {"code": 0, "msg": "", "data": data}


@router.post("/v/api/ext/guoapp/install")
async def ext_guoapp_install(request: Request):
    """勾选安装：{ids:[...]}，只装勾选的模块。"""
    body = await request.json() or {}
    gate = _plugin_ack_gate(body)
    if gate is not None:
        return gate
    ids = [str(x) for x in (body.get("ids") or []) if str(x or "")]
    if not ids:
        return JSONResponse({"code": 400, "msg": "先勾选要安装的模块"},
                            status_code=400)
    import guoapp as _guo
    try:
        data = await asyncio.to_thread(_guo.install, ids)
    except Exception as exc:  # noqa: BLE001 安装失败必须明确回给前端，不能 500 静默
        _log.debug("ext_guoapp_install failed", exc_info=True)
        return JSONResponse(
            {"code": 502, "msg": f"guoapp 模块安装失败：{exc}"},
            status_code=502)
    from app import _agg_cache_clear, _schedule_routes_refresh  # noqa: E402
    _agg_cache_clear(); _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": data}


@router.post("/v/api/ext/guoapp/toggle")
async def ext_guoapp_toggle(request: Request):
    body = await request.json() or {}
    import guoapp as _guo
    if not await asyncio.to_thread(
            _guo.set_enabled, str(body.get("id") or ""),
            bool(body.get("enabled"))):
        return JSONResponse({"code": 400, "msg": "模块未安装"},
                            status_code=400)
    from app import _schedule_routes_refresh  # noqa: E402
    _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": {"ok": True}}


@router.post("/v/api/ext/guoapp/remove")
async def ext_guoapp_remove(request: Request):
    body = await request.json() or {}
    import guoapp as _guo
    mid = str(body.get("id") or "")
    key = str((_guo._installed().get(mid) or {}).get("key") or "")
    if not await asyncio.to_thread(_guo.uninstall, mid):
        return JSONResponse({"code": 400, "msg": "模块未安装"},
                            status_code=400)
    _forget_deleted_idj_sources([key])
    return {"code": 0, "msg": "", "data": {"ok": True}}


@router.post("/v/api/ext/guoapp/check-updates")
async def ext_guoapp_check_updates():
    """手动检测更新（自动检测每 24 小时一轮，已装有新版自动更新）。"""
    import guoapp as _guo
    try:
        data = await asyncio.to_thread(_guo.check_updates)
    except Exception as exc:  # noqa: BLE001 失败明确回给前端
        _log.debug("ext_guoapp_check_updates failed", exc_info=True)
        return JSONResponse(
            {"code": 502, "msg": f"guoapp 检测更新失败：{exc}"},
            status_code=502)
    from app import _agg_cache_clear, _schedule_routes_refresh  # noqa: E402
    _agg_cache_clear(); _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": data}


async def _run_guoapp_probe(ids, delete_failed: bool = False):
    import guoapp as _guo
    result = await asyncio.to_thread(_guo.health_probe, ids)
    if delete_failed:
        result = await _delete_failed_probe_results(result)
    failed_keys = [str(r.get("key") or "")
                   for r in (result.get("results") or [])
                   if not r.get("ok") and r.get("key")
                   and not r.get("deleted")]
    result = dict(result)
    result["retest_scheduled"] = _schedule_failed_retest(failed_keys)
    return result


@router.post("/v/api/ext/guoapp/health-probe")
async def ext_guoapp_health_probe(request: Request):
    """guoapp 健康检测：已装跑 home，未装测 manifest 可达（不安装）。

    body.ids 可指定模块，空则检测全部已装。与 idj 同口径默认
    不删除（失败排最后）；仅显式 delete_failed=true 走旧删除。
    """
    body = await request.json() or {}
    ids = [str(x) for x in (body.get("ids") or []) if str(x or "")] or None
    delete_failed = body.get("delete_failed") is True
    from app import app, _managed_task
    # 单飞：同批 ids+删除口径并发请求合并到同一探测任务（日志中
    # 重复点击叠加多轮全量探测）；不同批次在跑时回 409。
    task = getattr(app.state, "guoapp_probe_task", None)
    if task is None or task.done():
        app.state.guoapp_probe_ids = ids
        app.state.guoapp_probe_delete = delete_failed
        task = _managed_task(_run_guoapp_probe(ids, delete_failed),
                             name="guoapp-health-probe")
        app.state.guoapp_probe_task = task
    elif getattr(app.state, "guoapp_probe_ids", None) != ids or \
            bool(getattr(app.state, "guoapp_probe_delete", False)) \
            != delete_failed:
        return JSONResponse({"code": 409, "msg": "另一批模块正在检测"},
                            status_code=409)
    try:
        data = await asyncio.shield(task)
    except Exception as exc:  # noqa: BLE001 失败明确回给前端
        _log.debug("ext_guoapp_health_probe failed", exc_info=True)
        return JSONResponse(
            {"code": 502, "msg": f"guoapp 健康检测失败：{exc}"},
            status_code=502)
    return {"code": 0, "msg": "", "data": data}


@router.post("/v/api/ext/sub/bulk")
async def ext_sub_bulk(request: Request):
    """订阅安装列表批量操作：启用/停用/删除/设独立库/取消独立库。

    items=[{kind:"idj"|"guoapp", key, guo_id}]，只作用已安装项；
    未安装项计入 failed 明示，不静默。删除同步清缓存（同手动删）。
    """
    body = await request.json() or {}
    action = str(body.get("action") or "")
    items = [x for x in (body.get("items") or []) if isinstance(x, dict)]
    if action not in ("enable", "disable", "delete",
                      "standalone", "unstandalone"):
        return JSONResponse({"code": 400, "msg": "未知批量操作"},
                            status_code=400)
    import guoapp as _guo
    import idj as _idjmod
    done, failed, deleted_keys = 0, [], []
    for item in items:
        kind = str(item.get("kind") or "idj")
        key = str(item.get("key") or "")
        guo_id = str(item.get("guo_id") or "")
        name = str(item.get("name") or guo_id or key)
        try:
            if action in ("enable", "disable"):
                on = action == "enable"
                ok = await asyncio.to_thread(
                    _guo.set_enabled, guo_id, on) \
                    if kind == "guoapp" and guo_id else \
                    await asyncio.to_thread(
                        _idjmod.set_remote_enabled, key, on)
            elif action == "delete":
                if kind == "guoapp" and guo_id:
                    key = str((_guo._installed().get(guo_id) or {})
                              .get("key") or key)
                    ok = await asyncio.to_thread(_guo.uninstall, guo_id)
                else:
                    ok = await asyncio.to_thread(
                        _idjmod.remove_remote, key)
                if ok and key:
                    deleted_keys.append(key)
            else:  # standalone / unstandalone
                if not key:
                    ok = False
                else:
                    on = action == "standalone"
                    ok, _info = await asyncio.to_thread(
                        cfgmod.config.set_standalone, "idj-" + key, on)
                    if ok and on:  # 设独立库自动启用（同单项口径）
                        await asyncio.to_thread(
                            _idjmod.set_remote_enabled, key, True)
            if ok:
                done += 1
            else:
                failed.append({"name": name, "error": "未安装或操作失败"})
        except (OSError, RuntimeError, ValueError, TypeError) as exc:
            _log.debug("sub bulk failed: %s %s", action, name,
                       exc_info=True)
            failed.append({"name": name, "error": str(exc)[:120]})
    if deleted_keys:
        _forget_deleted_idj_sources(deleted_keys)
    _sync_guoapp_live_source()
    from app import _schedule_routes_refresh  # noqa: E402
    _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": {
        "action": action, "done": done, "failed": failed}}

# <<< PRIVATE:IDJ
