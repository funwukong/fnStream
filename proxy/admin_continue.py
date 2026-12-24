"""继续观看/追剧/源健康/收藏域（阶段 3 从 admin_api.py 拆出）。"""
from __future__ import annotations

import asyncio
import json

from fastapi import APIRouter, Depends, Request

import domain_heal as domain_heal_mod
import metadata as metadata_mod
import sourcehealth
from admin_common import _heal_fetch, _require_admin_write
from fnlog import get_logger
from follow import follow_list

_log = get_logger("app")

router = APIRouter(dependencies=[Depends(_require_admin_write)])


# --------------------------------------------------------------- P2：继续观看 / 追剧 / 源健康 / 收藏元数据
@router.get("/v/api/ext/continue")
async def ext_continue(request: Request, limit: int = 20):
    """继续观看：未看完的记录，按最近观看倒序，带 progress。

    P0-3 按库过滤：先取全量（history 按账号分区，每账号上限 500 条）
    再按归属库过滤、最后截到 limit——权限收回后旧记录不再展示；
    若直接在 limit 内过滤，“前 limit 条全被隐藏时”可见的旧记录就
    永远翻不出来。无归属 brief（缓存已淘汰）的记录不再展示，与
    play/list 的口径一致。
    """
    from app import _brief_viewable, _chart_extra_keys, _viewer_ctx, app, chart_cache, history, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    out = []
    for rec in history.continue_watching(limit=500):
        ig = rec.get("item_guid", "")
        brief = store.get_title_by_guid(ig)
        if brief is None:
            ep = store.get_episode(ig) or {}
            brief = store.get_title_by_guid(ep.get("online_guid", "")) or None
        if brief is None:
            continue
        extra = _chart_extra_keys(ig) if chart_cache.is_chart_guid(ig) \
            else None
        if not _brief_viewable(request, brief, extra_keys=extra, _ctx=_viewer_ctx(request)):
            continue
        out.append(rec)
    return {"code": 0, "msg": "", "data": out[:max(1, int(limit))]}


@router.get("/v/api/ext/follow")
async def ext_follow_list(request: Request):
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    if not config.read("follow_enabled",True):
        return {"code": 0, "msg": "", "data": []}
    return {"code": 0, "msg": "", "data": follow_list.list()}


@router.post("/v/api/ext/follow")
async def ext_follow_set(request: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json() if request.headers.get("content-type", "").startswith("application/json") else {}
    guid, title = (body.get("guid") or ""), (body.get("title") or "")
    if body.get("action") == "unfollow":
        return {"code": 0, "msg": "", "data": follow_list.unfollow(guid)}
    if not guid:
        return {"code": 1, "msg": "guid required", "data": False}
    return {"code": 0, "msg": "", "data": follow_list.follow(
        guid, title, int(body.get("episodes", 0) or 0))}


@router.post("/v/api/ext/follow/check")
async def ext_follow_check(request: Request):
    """追剧提醒：body {counts: {guid: 当前总集数}}，返回有更新的条目。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json() if request.headers.get("content-type", "").startswith("application/json") else {}
    counts = body.get("counts") or {}
    return {"code": 0, "msg": "", "data": follow_list.check_updates(
        {str(k): int(v) for k, v in counts.items()})}


@router.get("/v/api/ext/source-health")
async def ext_source_health(request: Request):
    """源健康快照：成功率 / 延迟 / 连续失败 / 死亡冷却，供管理页标红降级源。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return {"code": 0, "msg": "", "data": sourcehealth.snapshot()}


@router.post("/v/api/ext/source-health/reset")
async def ext_source_health_reset(request: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json() if request.headers.get("content-type", "").startswith("application/json") else {}
    await asyncio.to_thread(sourcehealth.reset, body.get("key") or None)
    return {"code": 0, "msg": "", "data": True}


@router.post("/v/api/ext/source/heal")
async def ext_source_heal(request: Request):
    """域名自愈：对一个源依次试备用域名，返回第一个返回正常内容的 API 地址。"""
    from app import _domain_heal_enabled, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json() if request.headers.get("content-type", "").startswith("application/json") else {}
    sid = body.get("id") or ""
    src = next((s for s in config.all_sources() if s.get("id") == sid), None)
    if not src:
        return {"code": 1, "msg": "source not found", "data": None}
    if not _domain_heal_enabled():
        # 域名自愈开关关闭：不试备用域名、不换域名，直接返回空结果。
        return {"code": 0, "msg": "domain heal disabled", "data": None}
    backups = (config.read("source_domain_backups") or {}).get(sid, [])
    allow_insecure = body.get("allow_insecure_tls") is True
    insecure_used = []

    def _fetch(url: str):
        status, text, insecure = _heal_fetch(url, allow_insecure)
        if insecure:
            insecure_used.append(url)
        return status, text

    # fetch 是同步 httpx.Client（单个候选最长阻塞 12s、候选可多个）。
    # 必须放线程池跑，否则整个事件循环被卡住，期间所有请求（包括播放）停摆。
    healed = await asyncio.to_thread(
        domain_heal_mod.heal, src["api"], ext=body.get("ext", ""),
        backups=backups, fetch=_fetch)
    return {"code": 0, "msg": "", "data": healed,
            "tls_insecure": bool(insecure_used)}


def _enrich_favorites(recs: list[dict], cands: list[dict]) -> list[dict]:
    """同步补全收藏元数据（调用方经 asyncio.to_thread 移出 loop）。

    enrich_brief 对每条收藏扫全部候选并逐个 normalize_title，
    O(收藏×候选) 纯 CPU：原先在 async 路由里跑，收藏/缓存多时
    卡事件循环数百毫秒起。cands 的 dict 拷贝也一并在此做。
    """
    cands = [dict(b) for b in cands]
    out = []
    for r in recs:
        brief = {"title": r.get("title", ""), "year": r.get("year", ""),
                 "area": "", "score": "", "overview": "",
                 "poster": r.get("poster", ""),
                 "actor": "", "director": ""}
        out.append({**r, **{k: v for k, v in
                            metadata_mod.enrich_brief(brief, cands).items()
                            if k in ("year", "area", "score",
                                     "overview", "poster") and v}})
    return out


@router.post("/v/api/ext/favorite/enrich")
async def ext_favorite_enrich(request: Request):
    """收藏元数据补全：用同名其他源的条目补齐收藏记录的空字段，不改已有值。"""
    # P0-3：与 favorite/list 同口径——先按账号分区 + 按库过滤再补全，
    # 否则未过滤的原始记录会经此端点漏回给无权账号。
    from app import _favorite_viewable, _viewer_ctx, app, config, marks, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    recs = [r for r in marks.favorite_records()
            if _favorite_viewable(request, r, _ctx=_viewer_ctx(request))]
    if not config.read("metadata_enabled",True):
        return {"code": 0, "msg": "", "data": recs}
    # 候选：当前已缓存的全部标题 brief。只在 loop 里快照引用列表
    # （防 dict 边迭代边变），拷贝 + 补全的 CPU 活移线程。
    cands = []
    try:
        cands = list(store._titles.values()) if hasattr(store, "_titles") else []
    except Exception:
        _log.debug("ext_favorite_enrich failed", exc_info=True)
        cands = []
    out = await asyncio.to_thread(_enrich_favorites, recs, cands)
    return {"code": 0, "msg": "", "data": out}
