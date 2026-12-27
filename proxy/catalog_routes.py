"""Catalog 路由刷新（阶段 3 从 catalog.py 拆出，mixin）。

分类表拉取、路由构建/持久化/刷新。状态仍在 Catalog 实例上。
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import tempfile
import threading
import time
from pathlib import Path

import httpx

import fastjson
import statejson
import features
import netutil
import providers
from catalog_defs import (
    _log,
    PAGE_SIZE,
    HTTP_TIMEOUT,
    CATALOG_GUIDS,
    CATALOG_DEFS,
    CATALOG_CATEGORIES,
    AGG_SCOPE,
    CATS,
    SUBCAT_SEP,
    _GENERIC_GENRES,
    _GENRE_ORDER,
    _FINE_SYNONYMS,
    _KEEP_PIAN,
    _GENRE_WORDS,
    _split_subcat,
    _genre_key,
    visible_categories,
    _ANIME_KW,
    _VARIETY_KW,
    _DOC_KW,
    _UHD_KW,
    _UHD_TITLE_KW,
    is_uhd_title,
    _SHORT_KW,
    _AI_COMIC_KW,
    _AI_ADULT_KW,
    _AI_ADULT_CANDIDATES,
    _AI_ADULT_STRONG_KW,
    _AI_ADULT_WEAK_KW,
    _AI_ADULT_DERIVED_MIN_HITS,
    _AI_ADULT_DERIVED_MIN_RATIO,
    _AI_ADULT_EXPLICIT_ENOUGH,
    AI_ADULT_IDJ_MAX_PAGES,
    AI_ADULT_IDJ_HEALTH_COOLDOWN,
    AI_ADULT_PAGE_BUDGET,
    AI_ADULT_IDJ_CALL_TIMEOUT,
    _AI_ADULT_IDJ_TYPE_ID,
    _is_adult_shortdrama_source,
    _ai_adult_health_snapshot,
    ai_adult_synthetic_routes,
    _merge_ai_adult_routes,
    _TED_KW,
    _SPORTS_KW,
    _LIVE_KW,
    _KIDS_KW,
    _EDUCATION_KW,
    _OPERA_KW,
    _MUSIC_KW,
    _OVERSEAS_KW,
    _ADULT_KW,
    _JP_ADULT_KW,
    _EUROPE_ADULT_KW,
    _DOMESTIC_KW,
    _BAN_ADULT,
    _BAN_NOISE,
    _BAN_CATEGORIES,
    _MOVIE_KW,
    _TV_KW,
    _EXCLUDE_KW,
    _REDLINE_KW,
    _NEUTRAL_KW,
    _norm_cat,
    _norm_in,
    _is_banned,
    _banned_block,
    _ai_adult_candidate_priority,
    _ai_adult_item_pass,
    _ai_adult_probe_hits,
    ADULT_CAT,
    AI_ADULT_CAT,
    JP_ADULT_CAT,
    DOMESTIC_CAT,
    EUROPE_ADULT_CAT,
    WELFARE_CATS,
    SUBCAT_CATS,
    _welfare_on,
    is_redline,
    catalog_title,
    catalog_mdb,
    classify,
    filter_category_list,
    classify_source_class,
    welfare_cat_hit,
    resolve_leaf_cat,
    _fetch_class_list,
    _NON_CMS_KINDS,
    _is_non_cms_source,
    _fetch_category_page,
    revalidate_route_classes)
from fnlog import get_logger
from typing import Any

_log = get_logger("catalog")


async def _gather_partial(coros, timeout):
    """有界等待一批协程：超时只取消未完成的，已完成结果保留。

    旧实现 wait_for(gather(...)) 超时后整批结果被丢弃（first=[None]*n），
    慢源拖满 150s 时连已探通的分类（如 ai_adult）也一起没了。
    返回 (results, timed_out)：results 与 coros 等长，未完成/异常为 None。
    """
    tasks = [asyncio.ensure_future(c) for c in coros]
    if not tasks:
        return [], False
    done, pending = await asyncio.wait(tasks, timeout=timeout)
    timed_out = bool(pending)
    for t in pending:
        t.cancel()
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)
    out = []
    for t in tasks:
        if t in done and not t.cancelled() and t.exception() is None:
            out.append(t.result())
        else:
            out.append(None)
    return out, timed_out


# 每个大类最多可浏览的页数（页数×20=条数）。250 页 ≈ 5000 部。
MAX_PAGES = 250
# P1-17：分类深翻有界并发度。一批最多同时在途这么多页；CMS 源多为
# 慢源/共享带宽，并发度取 4 既能把逐页等待折叠，又不至于冲垮源站。
DEEP_FETCH_CONCURRENCY = 4
# 内存工人 3：路由探测有界并发。首轮每个 (源,类) 只探首选叶子，源多
# 时约 100 路突发；信号量 12 把在途探测压到有界范围，慢源不再互相
# 挤占连接，也不放大对源站的请求压力（只限流，不多发请求）。
PROBE_CONCURRENCY = 3  # 建库探测并发下调（载入慢优化）：前台优先，死源冷却跳过补回轮次时长
# 内存工人 3：单源独立库交错 merged 缓存 TTL。页缓存本身 10 分钟，
# merged 只取 60s：同一浏览会话内翻页直接切片，深翻不再每次从 0
# 重建 O(offset) 合并；路由刷新/_updated 变化时立即失效，不靠 TTL。
# 死源冷却（载入慢优化，fix7 修正判定口径）：
# 整轮探测零成功、且 >=_DEAD_FAIL_MIN 个**不同 cat** 网络失败/
# 请求超时，下一轮直接跳过探测（保留旧路由，partial 口径），
# 冷却指数退避 30min 起封顶 6h；任一成功清零。不删源、不停用。
# 旧口径按叶子失败次数累计：单 cat 首选+rescue 三叶全失败就
# 凑满 4 次误冷整源；空结果（源有响应只是该类无内容）与网络
# 失败混算；预算取消排队中未发出的探测也可能被误记。现在：
# - 网络失败 / 请求超时 / 空结果 / 预算取消分开计数；
# - 判定只看不同 cat 的网络失败∪超时（空/取消不触发冷却，
#   取消多半是本轮预算/信号量排队，与源死活无关）；
# - 冷却键带 api 指纹：改 api 后旧冷却自动失效（改源清冷却）；
# - 手动刷新走 refresh_routes(manual=True) 或
#   clear_dead_source_cooldown() 显式清（定时 force 不清，
#   否则 6h 定时重建会把指数退避每轮清零）。
_DEAD_SOURCE: dict[str, dict] = {}
_DEAD_SOURCE_MAX = 2048
_DEAD_FAIL_MIN = 4
_DEAD_COOLDOWN_S = 1800.0
_DEAD_COOLDOWN_CAP_S = 6 * 3600.0
# probe 顺序轮转游标：每轮建库前移，尾部源不再永远排在
# 150s 总时限之外被取消（防饿死，见 _rotate_probe_order）。
_PROBE_ROTATION = 0


def _api_fingerprint(api) -> str:
    """api 归一指纹：改地址即换指纹，旧冷却不跟随新地址。"""
    norm = str(api or "").strip().rstrip("/").lower()
    if not norm:
        return ""
    return hashlib.sha256(norm.encode("utf-8")).hexdigest()[:12]


def _dead_source_key(sid: str, api=None) -> str:
    return f"{sid}\x00{_api_fingerprint(api)}"


def _dead_source_cooling(sid: str, now: float | None = None,
                         api=None) -> bool:
    """api 给定时只认该 api 指纹的冷却；不给则任一指纹命中
    （旧调用/旧测试口径）。"""
    now = time.monotonic() if now is None else now
    if api is not None:
        ent = _DEAD_SOURCE.get(_dead_source_key(str(sid), api))
        return bool(ent) and now < ent.get("until", 0.0)
    prefix = f"{sid}\x00"
    return any(k.startswith(prefix) and now < ent.get("until", 0.0)
               for k, ent in _DEAD_SOURCE.items())


def clear_dead_source_cooldown(sid: str | None = None,
                               api=None) -> int:
    """手动刷新/改源清冷却。sid=None 清全部；给 sid 清该源
    全部指纹；再给 api 只清该指纹。返回清除条数。

    集成点（本次文件范围外，见报告）：管理端手动刷新传
    refresh_routes(..., manual=True)；改源保存后可直接调本函数。
    """
    if sid is None:
        n = len(_DEAD_SOURCE)
        _DEAD_SOURCE.clear()
        return n
    if api is not None:
        return 1 if _DEAD_SOURCE.pop(
            _dead_source_key(str(sid), api), None) else 0
    prefix = f"{sid}\x00"
    keys = [k for k in _DEAD_SOURCE if k.startswith(prefix)]
    for k in keys:
        _DEAD_SOURCE.pop(k, None)
    return len(keys)


def _dead_source_prune_stale(cms_sources: list[dict]) -> int:
    """改源/删源/停用自动清：当前 CMS 源里不存在的 sid、或
    api 指纹已变的条目直接丢弃（新 api 不背旧冷却）。"""
    live = {str(s.get("id") or ""): _api_fingerprint(s.get("api"))
            for s in cms_sources if isinstance(s, dict)}
    stale = []
    for key in _DEAD_SOURCE:
        sid, _, fp = key.partition("\x00")
        if live.get(sid) != fp:
            stale.append(key)
    for key in stale:
        _DEAD_SOURCE.pop(key, None)
    return len(stale)


def _dead_round_record(api=None) -> dict:
    """一轮探测的单源记账（probe_one 逐次填，整轮判定）。"""
    return {"ok": 0, "net_cats": set(), "timeout_cats": set(),
            "empty_cats": set(), "cancelled": 0, "api": api}


def _dead_source_note_round(results: dict) -> None:
    """整轮结束记账。results: sid -> 记账 dict（新口径）或
    [ok, fail]（旧口径，fail 按网络失败次数兼容判定）。

    零成功条件保留：ok>0 直接清该源该指纹冷却。触发冷却须
    不同 cat 的（网络失败∪超时）>= _DEAD_FAIL_MIN；空结果与
    取消单独记入条目供诊断，不触发。
    """
    now = time.monotonic()
    for sid, rec in results.items():
        sid = str(sid)
        if isinstance(rec, dict):
            ok = int(rec.get("ok") or 0)
            net = set(rec.get("net_cats") or ())
            tmo = set(rec.get("timeout_cats") or ())
            empty = set(rec.get("empty_cats") or ())
            cancelled = int(rec.get("cancelled") or 0)
            api = rec.get("api")
            fail_cats = net | tmo
            fail_n = len(fail_cats)
        else:
            ok, fail_n = int(rec[0]), int(rec[1])
            net, tmo, empty, cancelled, api = set(), set(), set(), 0, None
            fail_cats = set()
        key = _dead_source_key(sid, api)
        if ok > 0:
            _DEAD_SOURCE.pop(key, None)
            continue
        if fail_n < _DEAD_FAIL_MIN:
            continue
        ent = _DEAD_SOURCE.get(key) or {"rounds": 0}
        ent["rounds"] = int(ent.get("rounds") or 0) + 1
        cooldown = min(_DEAD_COOLDOWN_CAP_S,
                       _DEAD_COOLDOWN_S * (2 ** (ent["rounds"] - 1)))
        ent.update({"until": now + cooldown, "sid": sid,
                    "api_fp": _api_fingerprint(api),
                    "net_cats": sorted(net), "timeout_cats": sorted(tmo),
                    "empty_cats": sorted(empty),
                    "cancelled": cancelled})
        _DEAD_SOURCE.pop(key, None)
        _DEAD_SOURCE[key] = ent
        while len(_DEAD_SOURCE) > _DEAD_SOURCE_MAX:
            _DEAD_SOURCE.pop(next(iter(_DEAD_SOURCE)), None)
        _log.info("catalog dead source cooldown %.0fs sid=%s rounds=%d "
                  "net_cats=%d timeout_cats=%d empty_cats=%d cancelled=%d",
                  cooldown, sid, ent["rounds"], len(net), len(tmo),
                  len(empty), cancelled)


def _rotate_probe_order(order: list[tuple[str, str]],
                        welfare_cats) -> list[tuple[str, str]]:
    """probe 顺序：福利类优先组内/组外分别按源轮转交错。

    旧顺序按源分组：排在前面的源占满信号量与 150s 总时限，
    尾部源每轮都被预算取消、永远探不到（且取消曾被误记失败）。
    现在每轮游标前移一位源序，组内按源 round-robin 交错
    （每源先探一个 cat 再轮下一源），任一源的第一个 cat 都
    能在总时限内轮到；福利优先口径不变。
    """
    global _PROBE_ROTATION
    if len(order) <= 1:
        return list(order)
    welfare = set(welfare_cats or ())
    out: list[tuple[str, str]] = []
    for want_welfare in (True, False):
        by_sid: dict[str, list[tuple[str, str]]] = {}
        for key in order:
            if (key[1] in welfare) == want_welfare:
                by_sid.setdefault(key[0], []).append(key)
        sids = list(by_sid)
        if len(sids) > 1:
            shift = _PROBE_ROTATION % len(sids)
            sids = sids[shift:] + sids[:shift]
        idx = 0
        while True:
            progressed = False
            for sid in sids:
                cats = by_sid[sid]
                if idx < len(cats):
                    out.append(cats[idx])
                    progressed = True
            if not progressed:
                break
            idx += 1
    _PROBE_ROTATION += 1
    return out

STANDALONE_MERGED_TTL = 60.0
# Retain only a bounded prefix per standalone scope. A deep request still
# returns its full window from the local build, but does not pin an unbounded
# merged list until TTL expiry.
_STANDALONE_MERGED_MAX = 5000
CLASS_REFRESH = 6 * 3600
PAGE_TTL = 10 * 60
ROUTE_STATE = Path(__file__).resolve().parent.parent / "state" / "catalog_routes.json"
ROUTE_STATE_TTL = 6 * 3600
# 密集缓冲快照：冷启动后首窗直接命中，不用等跨源翻页。
# 测试用临时目录隔离（FNM_STATE_DIR），绝不读写真实 state/。
DENSE_STATE = Path(__file__).resolve().parent.parent / "state" / "catalog_dense.json"
CATALOG_SCHEMA_VERSION = 7  # v7: ai_adult 合成 idj/guoapp 路由，旧路由/dense 作废重建
# 空页（多为慢源抖动超时）只短缓存，避免该页被长时间冻结
EMPTY_TTL = 15
# 建库（refresh_routes）预算统一定义（单处）：各阶段串行执行，
# 最坏总时长 = 分类表 + 首轮探测 + rescue + ai_adult 派生探测。
# 调用方只等状态（REFRESH_WAIT_TIMEOUT / REFRESH_FULL_WAIT_TIMEOUT），
# 等待超时不取消 owner 任务，建库在后台跑完（见 refresh_routes）。
REFRESH_CLASS_LIST_TIMEOUT = 60.0   # 全部源分类表请求总时限（此前无上限）
REFRESH_PROBE_TIMEOUT = 150.0       # 首轮 (源,类) 代表叶子探测总时限
REFRESH_RESCUE_TIMEOUT = 90.0       # rescue 轮总时限
REFRESH_RESCUE_LEAF_TIMEOUT = 60.0  # 单个 (源,类) rescue 叶子探测时限
REFRESH_DERIVED_TIMEOUT = 60.0      # ai_adult 派生候选探测总时限
REFRESH_TOTAL_BUDGET = (REFRESH_CLASS_LIST_TIMEOUT + REFRESH_PROBE_TIMEOUT
                        + REFRESH_RESCUE_TIMEOUT + REFRESH_DERIVED_TIMEOUT)
# 调用方等待预算：只等状态、不取消 owner。短等 90s（启动/热刷新/管理页），
# 全等给总预算 + 落盘/调度余量（定时清理重建）。
REFRESH_WAIT_TIMEOUT = 90.0
REFRESH_FULL_WAIT_TIMEOUT = REFRESH_TOTAL_BUDGET + 120.0


def _log_background_task(task: asyncio.Task) -> None:
    """读取后台任务结果，避免异常变成未回收的 Task exception。"""
    try:
        task.result()
    except asyncio.CancelledError:
        return
    except Exception:
        _log.warning("catalog background task failed", exc_info=True)



def _build_routes_tail(*, probed, derived_routes, synthetic_routes,
                       fallbacks, classes_snap, old_routes, sources,
                       standalone_sids, probe_partial, welfare_on,
                       scope_key, route_signature, cms_route_signature):
    """建库尾部纯计算（routes_for_scope + 旧路由保留 + 种子自愈）。

    原实现全在事件循环同步跑：聚合每类扫一遍 probed 全表、每
    独立源每类扫一遍该源分类表、旧路由保留判定每条扫一遍叶子
    ——源数百时单轮尾部数十万次 dict 访问，周期性 lag ~450ms。
    现预分组索引（probed 按类、叶子按 (源,类)、源叶子类集/
    候选集、种子按类）把总复杂度降到 O(叶子+路由)，且整段由
    调用方 asyncio.to_thread 执行，不占事件循环。判定口径与
    原 routes_for_scope/_route_alive/保留/种子逻辑逐条一致，
    含排序稳定性（分组保持原插入序）与日志。
    返回 (new_routes, agg, leaf_counts, near_names,
    route_signature, cms_signature)。
    """
    cats = list(dict.fromkeys(
        CATS + (list(WELFARE_CATS) if welfare_on else [])))
    src_ids = {str(s.get("id") or "") for s in sources}
    sources_by_id: dict[str, dict] = {}
    for s in sources:
        sources_by_id.setdefault(str(s.get("id") or ""), s)
    probed_by_cat: dict[str, list[dict]] = {}
    for (cat, _sid), route in probed.items():
        probed_by_cat.setdefault(cat, []).append(route)
    derived_by_sid: dict[str, list[dict]] = {}
    for r in derived_routes:
        derived_by_sid.setdefault(str(r.get("source_id")), []).append(r)
    classes_by_sid_cat: dict[tuple[str, str], list[dict]] = {}
    cats_by_sid: dict[str, set] = {}
    candidate_tids_by_sid: dict[str, set] = {}
    leaf_counts: dict[str, int] = {}
    # 候选叶子集只在旧路由里真有派生路由时才需要（route_alive
    # 派生分支）；逐叶 _norm_cat 归一是尾部热点，无派生旧路由
    # 时整段跳过。需要时按叶子名记忆化（同名叶子跨源大量重复）。
    need_candidate = any(
        r.get("derived") for routes in old_routes.values() for r in routes)
    candidate_by_name: dict[str, bool] = {}
    for sid, leaves in classes_snap.items():
        sid_cats = cats_by_sid.setdefault(sid, set())
        cand_tids = candidate_tids_by_sid.setdefault(sid, set())
        for cl in leaves:
            cat = cl.get("cat")
            if cat:
                classes_by_sid_cat.setdefault((sid, cat), []).append(cl)
                sid_cats.add(cat)
                leaf_counts[str(cat)] = leaf_counts.get(str(cat), 0) + 1
            if need_candidate:
                name = str(cl.get("type_name") or "")
                is_cand = candidate_by_name.get(name)
                if is_cand is None:
                    is_cand = candidate_by_name[name] = \
                        _ai_adult_candidate_priority(name) is not None
                if is_cand:
                    cand_tids.add(str(cl.get("type_id")))
    # 种子路由按类预分组，顺序与原实现一致：_src_ids 集合序 ×
    # 该源叶子序；只存 (sid, 叶子) 引用，需要时才物化前 20 条。
    seed_by_cat: dict[str, list[tuple[str, dict]]] = {}
    for sid in src_ids:
        for cl in classes_snap.get(sid, []):
            if cl.get("cat"):
                seed_by_cat.setdefault(cl["cat"], []).append((sid, cl))

    def routes_for_scope(scope: str) -> dict[str, list[dict]]:
        out: dict[str, list[dict]] = {}
        # 福利分类由 welfare_library_enabled 独立开关控制：
        # 开关开 → 聚合与单源独立库都纳入 ADULT 池；开关关 → 一律不建。
        for cat in cats:
            if scope == AGG_SCOPE:
                rs = list(probed_by_cat.get(cat) or [])
                rs.sort(key=lambda r: -(r.get("pagecount") or 0))
                if cat == AI_ADULT_CAT:
                    # 显式 CMS → 合成 idj/guoapp → 派生 CMS，
                    # 同 (源,叶子) 去重；福利关时 synthetic 为空、
                    # 且 ai_adult 不在 cats 里，整库不建。
                    rs = _merge_ai_adult_routes(
                        rs + derived_routes, synthetic_routes)
                # 聚合：首选最深的源，并附带其余可深翻源做回退
                out[cat] = rs
            else:
                # 单源独立库：不依赖建库探测是否成功——直接纳入该类下
                # 全部叶子（探测到页数的排前面，未探测到的用 MAX_PAGES
                # 兜底），取页时并发抓取合并、天然容错慢/超时叶子。
                by_id = {}
                seed = []
                hit = probed.get((cat, scope))
                if hit:
                    seed.append(hit)
                seed.extend(fallbacks.get((scope, cat), []))
                for r in seed:
                    by_id[r["type_id"]] = r
                for cl in classes_by_sid_cat.get((scope, cat), []):
                    if cl["type_id"] not in by_id:
                        by_id[cl["type_id"]] = {
                            "source_id": scope,
                            "type_id": cl["type_id"],
                            "type_name": cl["type_name"],
                            "pagecount": MAX_PAGES}
                rs = list(by_id.values())
                rs.sort(key=lambda r: -(r.get("pagecount") or 0))
                if cat == AI_ADULT_CAT and derived_routes:
                    # 单源独立库同样带该源的派生路由（排在显式
                    # 叶子之后），否则聚合库有内容、独立库为空。
                    rs = rs + [r for r in derived_by_sid.get(scope, [])
                               if r["type_id"] not in by_id]
                out[cat] = rs
        return out

    def route_alive(route: dict, cat: str) -> bool:
        """旧路由的叶子是否还在分类表里（保留判定）。

        派生路由的叶子归原库（adult/shortdrama/ai_comic），
        分类表里没有 ai_adult 叶子——按候选叶子 type_id 还在
        判定，否则派生路由一遇探测失败就被丢弃且无法自愈。
        """
        if cat == AI_ADULT_CAT and route.get("kind") == "idj":
            # 合成路由无 CMS 分类表：源仍启用且仍是成人短剧
            # 插件即保留（probe partial 不丢批）；停用/删除/
            # 改成非成人则不保留，正常下架。健康冷却由动态
            # 入选判定，落盘底稿保留不等于当前入选。
            src = sources_by_id.get(str(route.get("source_id") or ""))
            return bool(src and src.get("enabled", True)
                        and _is_adult_shortdrama_source(src))
        sid = str(route.get("source_id") or "")
        if cat in cats_by_sid.get(sid, ()):
            return True
        if cat == AI_ADULT_CAT and route.get("derived"):
            return str(route.get("type_id")) in \
                candidate_tids_by_sid.get(sid, ())
        return False

    new_routes: dict[str, list[dict]] = {}
    agg = routes_for_scope(AGG_SCOPE)
    # 瞬时探测失败保留旧路由：红果引擎启动等高负载时刻触发的
    # 重建里，某源分类页超时/空页会让整类（如 ai_adult）路由
    # 被替换为空并落盘，前端显示「暂无可用分类」。旧路由的源
    # 仍在启用列表且分类表里仍有该类叶子时保留旧路由；
    # 源被停用/分类真消失时不保留，正常下架。
    for cat, rs in agg.items():
        if rs and probe_partial:
            # probe 超时 partial：已探到的不丢，未探到的旧路由
            # （源仍启用且分类叶子仍在）合并保留，不让一次超时
            # 把 ai_adult 等库的路由整批缩水；下轮探通自然换新。
            have_rs = {(str(r.get("source_id") or ""),
                        str(r.get("type_id"))) for r in rs}
            kept = [r for r in old_routes.get(scope_key(AGG_SCOPE, cat), [])
                    if str(r.get("source_id") or "") in src_ids
                    and (str(r.get("source_id") or ""),
                         str(r.get("type_id"))) not in have_rs
                    and route_alive(r, cat)]
            if kept:
                _log.info("catalog routes retained on probe "
                          "partial: cat=%s kept=%d", cat, len(kept))
                rs = (_merge_ai_adult_routes(
                    rs + kept, synthetic_routes)
                    if cat == AI_ADULT_CAT else rs + kept)
        if not rs:
            old = [r for r in old_routes.get(scope_key(AGG_SCOPE, cat), [])
                   if str(r.get("source_id") or "") in src_ids
                   and route_alive(r, cat)]
            if old:
                _log.info("catalog route retained on probe failure: "
                          "cat=%s routes=%d", cat, len(old))
                rs = old
            else:
                # 自愈：旧路由此前已被清空落盘时 retained 无从保留；
                # 分类表里仍有该类叶子就用叶子种子路由（同单源独立
                # 库策略），取页时容错慢叶子，库先恢复可用，
                # 下轮探测成功后换真实页数路由。
                seed = seed_by_cat.get(cat) or []
                if seed:
                    _log.info("catalog route seeded from classes: "
                              "cat=%s routes=%d", cat, len(seed))
                    rs = [{"source_id": sid, "type_id": cl["type_id"],
                           "type_name": cl["type_name"],
                           "pagecount": MAX_PAGES}
                          for sid, cl in seed[:20]]
        new_routes[scope_key(AGG_SCOPE, cat)] = rs
    for sid in standalone_sids:
        for cat, rs in routes_for_scope(sid).items():
            if not rs and cat == AI_ADULT_CAT:
                # 派生探测本轮失败时保留旧派生路由（候选叶子
                # 还在），与聚合保留同口径，不整库闪空。
                rs = [r for r in old_routes.get(scope_key(sid, cat), [])
                      if r.get("derived") and route_alive(r, cat)]
            if rs:
                new_routes[scope_key(sid, cat)] = rs
    near_names: list[str] | None = None
    if welfare_on and not leaf_counts.get(AI_ADULT_CAT) \
            and not new_routes.get(scope_key(AGG_SCOPE, AI_ADULT_CAT)):
        # 先按叶子名去重再筛关键词：同名叶子跨源大量重复，
        # 结果与逐叶扫描后取集合完全一致，扫描量降到唯一名数。
        near_names = sorted(
            name for name in {
                str(cl.get("type_name") or "")
                for leaves in classes_snap.values() for cl in leaves}
            if any(k in name.lower()
                   for k in ("ai", "成人", "擦边", "擦邊",
                             "伦理", "情色")))
    return (new_routes, agg, leaf_counts, near_names,
            route_signature(sources), cms_route_signature(sources))


class RouteRefreshMixin:
    # -------------------------------------------------- 分类表 / 路由
    @staticmethod
    def _route_signature(sources: list[dict]) -> str:
        rows = []
        for src in sources:
            if _is_adult_shortdrama_source(src):
                # 合成路由源进签名：启停/安装/删除成人插件后旧路由
                # 快照失效重建，不等 6 小时（健康状态不进签名，
                # 冷却恢复走动态入选，不触发全量重探）。
                rows.append(("idj", str(src.get("id") or ""),
                             str(src.get("engine") or "idj"),
                             bool(src.get("enabled", True))))
                continue
            if _is_non_cms_source(src):
                continue
            rows.append(("cms", str(src.get("id") or ""),
                         str(src.get("api") or ""), bool(src.get("adult"))))
        # Include category/routing policy so a classification update cannot reuse
        # a snapshot created by an older taxonomy.
        policy = {
            "schema": CATALOG_SCHEMA_VERSION,
            "welfare": _welfare_on(),
            "categories": list(CATALOG_DEFS.items()),
            "welfare_categories": list(WELFARE_CATS),
        }
        return json.dumps({"sources": sorted(rows), "policy": policy},
                          ensure_ascii=False, separators=(",", ":"))

    @staticmethod
    def _cms_route_signature(sources: list[dict]) -> str:
        """仅 CMS 拓扑+分类策略的签名（不含 idj/guoapp 合成源）。

        合成路由浏览时动态合并（_routes_for），成人插件安装/启停/
        删除不改变任何 CMS 分类表与探测结果；把它们混进全量签名会
        让每次插件变化都触发全部 CMS 源重拉分类+重探（真机日志
        10 分钟 8 轮建库、5 轮纯因 synthetic 变化）。拆开后合成-only
        变化走快路径零网络。"""
        rows = [("cms", str(src.get("id") or ""),
                 str(src.get("api") or ""), bool(src.get("adult")))
                for src in sources
                if not _is_adult_shortdrama_source(src)
                and not _is_non_cms_source(src)]
        policy = {
            "schema": CATALOG_SCHEMA_VERSION,
            "welfare": _welfare_on(),
            "categories": list(CATALOG_DEFS.items()),
            "welfare_categories": list(WELFARE_CATS),
        }
        return json.dumps({"sources": sorted(rows), "policy": policy},
                          ensure_ascii=False, separators=(",", ":"))

    @staticmethod
    def _read_route_state_file() -> dict | None:
        try:
            if (not ROUTE_STATE.exists()
                    or time.time() - ROUTE_STATE.stat().st_mtime > ROUTE_STATE_TTL):
                return None
            raw = statejson.read_json(ROUTE_STATE, None, want_dict=True)
            return raw if isinstance(raw, dict) else None
        except (OSError, ValueError, TypeError):
            _log.debug("catalog route state file read failed", exc_info=True)
            return None

    async def _load_route_state(self, sources: list[dict]) -> bool:
        signature = self._route_signature(sources)
        with self._lock:
            if self._route_state_loaded:
                return (bool(self._routes)
                        and self._route_state_signature == signature
                        and time.time() - self._updated <= ROUTE_STATE_TTL)
            # In-memory state always wins over disk, but is valid only for the
            # configuration that produced it.
            if self._classes or self._routes:
                self._route_state_loaded = True
                self._route_state_signature = signature
                return False
            self._route_state_loaded = True
            self._route_state_signature = signature
            generation = self._cache_generation
        raw = await asyncio.to_thread(self._read_route_state_file)
        if raw is None or raw.get("schema") != CATALOG_SCHEMA_VERSION:
            return False
        if raw.get("signature") != signature:
            # 仅合成源变化（cms 签名一致）：盘上 CMS 路由仍有效，
            # 载入作基底后由 owner 快路径只更新合成底稿，不全量重探。
            if raw.get("cms_signature") != self._cms_route_signature(sources):
                return False
        classes = raw.get("classes") or {}
        routes = raw.get("routes") or {}
        if not isinstance(classes, dict) or not isinstance(routes, dict):
            return False
        # 路由状态里的叶子按**当时的**关键词表归类；升级后关键词表可能演进
        # （如新增/调整海外·动漫判定），旧盘态会把动漫类目一直错挂在海外剧集
        # （真机串分类根因）。这里逐叶子复算并**就地改写**不一致的条目，
        # 修完顺手落盘；不再整份作废触发全量重探（大库升级后每次启动都要
        # 重探一轮，且短剧叶子因父类信息未落盘会永远判不一致）。
        _t0 = time.perf_counter()
        try:
            # 逐叶子复算移出事件循环（_source_by_id 已走索引，
            # 线程安全）；classes 是本轮独占的盘态 dict。
            fixed, dropped = await asyncio.to_thread(
                revalidate_route_classes, classes, self._source_by_id)
        except Exception:  # noqa: BLE001
            _log.debug("route state revalidate failed", exc_info=True)
            fixed = dropped = 0
        _elapsed_ms = (time.perf_counter() - _t0) * 1000.0
        repaired = bool(fixed or dropped)
        if repaired:
            _log.info("route state repaired: %d reclassified, %d dropped (%.1fms)",
                      fixed, dropped, _elapsed_ms)
        else:
            _log.debug("route state revalidated: %.1fms", _elapsed_ms)
        with self._lock:
            if generation != self._cache_generation or not self._route_state_loaded:
                return False
            self._classes = classes
            self._routes = routes
            self._updated = float(raw.get("updated") or time.time())
            self._route_state_signature = signature
            self._cms_signature = self._cms_route_signature(sources)
        _log.info("catalog routes restored from disk: %d routes", len(routes))
        if repaired:
            # 修好的盘态写回去，下次启动不用再复算一遍。
            await self._persist_route_state(sources, generation)
        return bool(routes)

    @staticmethod
    def _write_route_state(data: dict) -> None:
        try:
            statejson.atomic_write_json(ROUTE_STATE, data,
                                        separators=(",", ":"))
        except Exception:
            _log.debug("catalog route state persist failed", exc_info=True)

    async def _persist_route_state(self, sources: list[dict],
                                   generation: int | None = None) -> None:
        # 锁内只取列表引用快照 + 序号，签名计算与逐叶子/路由
        # dict 拷贝（数万条）连同写盘全在线程里，不占事件循环
        # （原快照构建在 loop 内同步跑，是建库尾部 lag 一部分）。
        with self._lock:
            if generation is not None and generation != self._cache_generation:
                return
            self._route_state_sequence += 1
            sequence = self._route_state_sequence
            classes_refs = {k: list(v) for k, v in self._classes.items()}
            routes_refs = {k: list(v) for k, v in self._routes.items()}
            updated = self._updated
        await asyncio.to_thread(
            self._build_and_write_route_state, sources, generation,
            sequence, classes_refs, routes_refs, updated)

    def _build_and_write_route_state(self, sources, generation, sequence,
                                     classes_refs, routes_refs,
                                     updated) -> None:
        data = {"schema": CATALOG_SCHEMA_VERSION,
                "sequence": sequence,
                "signature": self._route_signature(sources),
                "cms_signature": self._cms_route_signature(sources),
                "updated": updated,
                "classes": {k: [dict(item) for item in items]
                            for k, items in classes_refs.items()},
                "routes": {k: [dict(item) for item in items]
                           for k, items in routes_refs.items()}}
        self._write_route_state_if_current(data, generation, sequence)

    def _write_route_state_if_current(self, data: dict,
                                      generation: int | None,
                                      sequence: int) -> None:
        with self._route_state_lock:
            with self._lock:
                if generation is not None and generation != self._cache_generation:
                    return
                if sequence != self._route_state_sequence:
                    return
            self._write_route_state(data)

    async def refresh_routes(self, sources: list[dict],
                             force: bool = False,
                             manual: bool = False) -> dict[str, Any]:
        """建库入口：owner 在独立任务里跑，调用方只 shield 等状态。

        建库各阶段串行最坏 REFRESH_TOTAL_BUDGET（360s），远超调用方
        90s 等待预算。旧实现 owner 就是第一个调用方本身，wait_for 到点
        把 owner 一并取消，建库永远跑不完（follower 的 shield 只护
        follower）。现在首个调用方只负责点火 owner 任务，所有调用方
        （含首个）都 shield 等它：等待超时/调用方取消只放弃等待，
        owner 在后台跑完并落盘；并发调用搭同一轮（单飞不变）。

        manual=True（管理端手动刷新）：先清本次源的死源冷却，
        让被冷却的源立刻重探；搭上在跑的轮次也清（该轮后续
        probe_one 检查时即生效）。定时 force 重建不要传 manual，
        否则指数退避每轮被清零、死源每轮烧满探测预算。
        """
        if manual:
            for _s in sources or []:
                if isinstance(_s, dict) and _s.get("id"):
                    clear_dead_source_cooldown(str(_s["id"]))
        task = self._refresh_task
        if task is None or task.done():
            self._refreshing = True
            task = self._create_background_task(
                self._refresh_routes_guarded(sources, force),
                name="catalog-refresh-routes")
            self._refresh_task = task
        return await asyncio.shield(task)

    async def _refresh_routes_guarded(self, sources: list[dict],
                                      force: bool) -> dict[str, Any]:
        # owner 失败不把异常抛给每个等待者（旧 follower 语义：拿到
        # 当前状态）；旧路由保留继续服务，下一轮刷新重试。
        try:
            return await self._refresh_routes_owner(sources, force)
        except Exception:
            _log.warning("catalog refresh_routes failed", exc_info=True)
            return self.status()

    async def _refresh_routes_owner(self, sources: list[dict],
                                    force: bool = False) -> dict[str, Any]:
        # 只有苹果 CMS 源能走分类表深翻；T4 与 spider/drpy/catvod/xsrc
        # 均非 CMS 协议（spider:// 等），当成 CMS 请求只会报 UnsupportedProtocol
        # 且独立库恒为空，故在入口一并排除。
        # Snapshot source fields once: callers may reload config while probing runs.
        # sources 保留全量（含 idj 合成路由源，供签名/合成判定）；
        # CMS 分类探测只走 cms_sources。
        sources = [dict(s) for s in sources]
        with self._lock:
            # 源重新出现（重装）解除删除墓碑，缓存可正常回写。
            self._forgotten_sources.difference_update(
                str(s.get("id") or "") for s in sources)
        cms_sources = [s for s in sources if not _is_non_cms_source(s)]
        # 改源清冷却：api 指纹变了/源已删停用的冷却条目丢弃，
        # 新地址不背旧冷却；同 api 未变条目保留退避。
        _dead_source_prune_stale(cms_sources)
        synthetic_routes = ai_adult_synthetic_routes(sources)
        _class_timed_out = False
        try:
            # force=True：不走盘上路由的快速恢复（定时清理/手动重建时用），
            # 直接全量重探；失败时旧路由仍留在内存里继续服务，绝不先清空。
            if not force and await self._load_route_state(sources):
                return self.status()
            generation = self._cache_generation
            _t_refresh0 = time.monotonic()
            # 合成-only 快路径：CMS 拓扑未变且已有路由时，成人插件
            # 安装/启停/删除只更新 ai_adult 合成底稿并落盘，零网络
            # （浏览侧本就动态合并，行为不变）；不刷新 _updated，
            # CMS 新鲜度口径不变。福利开关在 cms 签名 policy 内，
            # 开关变化不会误走快路径。
            if (not force and self._routes
                    and self._cms_signature is not None
                    and self._cms_signature
                    == self._cms_route_signature(sources)
                    and time.time() - self._updated <= ROUTE_STATE_TTL):
                _src_ids = {str(x.get("id") or "") for x in sources}
                with self._lock:
                    _key = self._scope_key(AGG_SCOPE, AI_ADULT_CAT)
                    _cms_routes = [r for r in self._routes.get(_key, [])
                                   if r.get("kind") != "idj"]
                    if _welfare_on():
                        self._routes[_key] = _merge_ai_adult_routes(
                            _cms_routes, synthetic_routes)
                    # 修剪已删除源的 standalone 作用域键，防复活。
                    for _k in [k for k in self._routes
                               if ":" in k
                               and k.split(":", 1)[0] != AGG_SCOPE
                               and k.split(":", 1)[0] not in _src_ids]:
                        self._routes.pop(_k, None)
                    self._route_state_signature = \
                        self._route_signature(sources)
                await self._persist_route_state(sources, generation)
                _log.info("catalog routes synthetic-only update: "
                          "synthetic=%d (no CMS reprobe)",
                          len(synthetic_routes))
                return self.status()
            # 上游同位置走 netutil.async_client（按代理模式直连/走代理/自动切代理），
            # 与本文件 _load_page 的两处用法一致。
            async with netutil.async_client(
                    timeout=HTTP_TIMEOUT) as client:
                _cls_sem = asyncio.Semaphore(4)

                async def _load_cls(s):
                    async with _cls_sem:
                        await self._load_source_classes(client, s)

                # 分类表总时限：此前 gather 无上限，154 源 × 信号量 4 ×
                # 单请求 12s 最坏数分钟且无界（慢源 DNS/连接阶段更久）。
                # 超时只取消未完成的，已拉到的分类表保留；未拉到的源
                # 沿用旧分类表（_load_source_classes 失败保留口径），
                # 并按 partial 合并保留旧路由，不整批缩水。
                _cls_res, _class_timed_out = await _gather_partial(
                    [_load_cls(s) for s in cms_sources],
                    timeout=REFRESH_CLASS_LIST_TIMEOUT)
                if _class_timed_out:
                    _log.warning(
                        "catalog class list timeout after %.0fs, "
                        "partial classes (%d sources)",
                        REFRESH_CLASS_LIST_TIMEOUT, len(cms_sources))

            # 每个源每类先探测一个代表性叶子；首选超时/空时，回退探测该类下
            # 其它叶子，选能连通且页数最多的（部分私有源个别分类响应很慢）。
            # all_by_cat[(sid,cat)] = [cl,...]，首个为首选。
            all_by_cat: dict[tuple[str, str], list[dict]] = {}
            order: list[tuple[str, str]] = []
            # 只探当前启用源：已停用源的旧分类表不得复活其路由。
            _cur_ids = {str(s.get("id") or "") for s in cms_sources}
            with self._lock:
                for _sid in [k for k in self._classes if k not in _cur_ids]:
                    self._classes.pop(_sid, None)
                _classes_items = list(self._classes.items())
            for sid, classes in _classes_items:
                per_cat: dict[str, list[dict]] = {}
                for cl in classes:
                    cat = cl.get("cat")
                    if cat:
                        per_cat.setdefault(cat, []).append(cl)
                for cat, cls in per_cat.items():
                    key = (sid, cat)
                    all_by_cat[key] = cls
                    order.append(key)
            # 福利类优先 + 按源轮转交错：福利类先探（慢源排队时
            # ai_adult 不被总时限截掉），组内每源轮流探一个 cat
            # 且源序每轮前移，尾部源不再永远被预算取消（防饿死）。
            order = _rotate_probe_order(order, WELFARE_CATS)
            probed: dict[tuple[str, str], dict] = {}
            # 轮内首屏缓存：derived 候选叶子常刚被 round1/rescue 探过，
            # 复用同一页判定，零陈旧、省一次回源。
            _first_page: dict[tuple[str, str], tuple[list, int]] = {}
            # ai_adult 派生路由（候选叶子逐条过滤后建，见下方探测段）
            derived_routes: list[dict] = []

            _api_by_sid = {str(s.get("id") or ""): s.get("api")
                           for s in cms_sources}
            probe_sem = asyncio.Semaphore(PROBE_CONCURRENCY)
            _probe_round: dict[str, dict] = {}
            _probe_skipped_dead = [0]

            async with netutil.async_client(
                    timeout=HTTP_TIMEOUT) as client:
                async def probe_one(sid, cat, cl):
                    # 探测有界并发：首轮 + rescue 共用同一信号量，约 100 路
                    # (源,类) 探测突发变为最多 PROBE_CONCURRENCY 路在途。
                    # 死源冷却中（按当前 api 指纹判）：不回源直接失败
                    # 口径，旧路由靠 partial 保留，不缩水；跳过不记账，
                    # 不会把冷却自我续期。
                    if _dead_source_cooling(sid, api=_api_by_sid.get(str(sid))):
                        _probe_skipped_dead[0] += 1
                        return {"_probe_failed": True, "_dead_cooldown": True}
                    _rec = _probe_round.setdefault(
                        str(sid),
                        _dead_round_record(_api_by_sid.get(str(sid))))
                    try:
                        async with probe_sem:
                            source = self._source_by_id(sid)
                            if not source:
                                return None
                            # 源在探测期间被改 api：记账指纹跟随实际
                            # 请求的 api，不把新地址失败记到旧指纹。
                            _rec["api"] = source.get("api")
                            try:
                                _lst, pc = await _fetch_category_page(
                                    client, source, cl["type_id"], 1)
                            except (httpx.TimeoutException, TimeoutError):
                                # 请求超时单独计数（不同 cat 判定，
                                # 与网络失败合并触发、日志分开）。
                                _rec["timeout_cats"].add(cat)
                                _log.debug("probe_one timeout: sid=%s cat=%s",
                                           sid, cat, exc_info=True)
                                return {"_probe_failed": True}
                            except Exception:
                                _rec["net_cats"].add(cat)
                                _log.debug("probe_one failed: sid=%s",
                                           sid, exc_info=True)
                                return {"_probe_failed": True}
                            _first_page[(sid, str(cl["type_id"]))] = (_lst, pc)
                            if not _lst:
                                # 空结果：源有响应、该类无内容，与网络
                                # 失败分开，不触发死源冷却。
                                _rec["empty_cats"].add(cat)
                                return {"_probe_failed": True}
                            _rec["ok"] += 1
                            return {"source_id": sid,
                                    "type_id": cl["type_id"],
                                    "type_name": cl["type_name"],
                                    "pagecount": int(pc or 0)}
                    except asyncio.CancelledError:
                        # 预算总时限取消（多半还在信号量排队、请求
                        # 未发出）：单独计数不触发冷却，必须上抛。
                        _rec["cancelled"] += 1
                        raise

                # 第一轮：每个 (源,类) 只探首选（总时限 150s，超时用已探结果建库，
                # 不让管理页长期停在“建库中”）
                first, _timed_out = await _gather_partial(
                    [probe_one(sid, cat, all_by_cat[(sid, cat)][0])
                     for sid, cat in order],
                     timeout=REFRESH_PROBE_TIMEOUT)
                _probe_partial = bool(_timed_out) or _class_timed_out
                if _timed_out:
                    _log.warning("catalog probe round1 timeout, partial routes")
                missing: list[tuple[str, str]] = []
                _tried_failed: set[tuple[str, str]] = set()
                for (sid, cat), res in zip(order, first):
                    if isinstance(res, dict) and not res.get("_probe_failed"):
                        probed[(cat, sid)] = res
                    else:
                        missing.append((sid, cat))
                        if isinstance(res, dict):
                            _tried_failed.add((sid, cat))

                # 第二轮：对首轮失败/空的(源,类)，并发尝试其余叶子，取页数最多者
                async def rescue(sid, cat):
                    # 首叶已探且失败/空：不再重试同一叶（旧实现再吃
                    # 一次 12s 超时，是探测阶段恒定 ~25s 的主因）；
                    # 首叶没轮到（round1 总时限取消）才含首叶。
                    _all = all_by_cat[(sid, cat)]
                    cls = (_all[1:4] if (sid, cat) in _tried_failed
                           else _all[:4])
                    if not cls:
                        return
                    res, _to = await _gather_partial(
                        [probe_one(sid, cat, cl) for cl in cls],
                        timeout=REFRESH_RESCUE_LEAF_TIMEOUT)
                    ok = [r for r in res if isinstance(r, dict)
                          and not r.get("_probe_failed")]
                    if ok:
                        ok.sort(key=lambda r: -(r.get("pagecount") or 0))
                        probed[(cat, sid)] = ok[0]
                        # 记录备用叶子，供翻页超时/空页时同类并发竞速回退
                        self._fallbacks[(sid, cat)] = ok[1:7]
                _res, _timed_out = await _gather_partial(
                    [rescue(s, c) for s, c in missing],
                    timeout=REFRESH_RESCUE_TIMEOUT)
                _dead_source_note_round(_probe_round)
                if _probe_skipped_dead[0]:
                    _probe_partial = True
                    _log.info("catalog probe skipped %d dead-cooldown probes",
                              _probe_skipped_dead[0])
                _probe_partial = _probe_partial or bool(_timed_out)
                if _timed_out:
                    _log.warning("catalog probe rescue timeout, partial routes")

                # ai_adult 派生路由：显式路由不足时，探候选叶子
                # （擦边短剧/AI短剧/AI漫剧）第一页，按标题/备注成人
                # 信号逐条过滤，命中足够才建派生路由。显式路由排在
                # 派生前面（见 routes_for_scope），派生只作补充/兜底；
                # 候选整类不进 ai_adult，叶子原归属不变。
                _explicit_ai = [r for (c2, _s), r in probed.items()
                                if c2 == AI_ADULT_CAT]
                if _welfare_on() and len(_explicit_ai) < _AI_ADULT_EXPLICIT_ENOUGH:
                    # 每优先级配额，避免擦边叶子占满名额、AI短剧/漫剧
                    # 根本探不到；同优先级内成人叶子多的源优先。
                    _quota = {0: 12, 1: 8, 2: 8}
                    _cand: list[tuple[int, str, dict]] = []
                    for _sid, _cls in _classes_items:
                        if _sid not in _cur_ids:
                            continue
                        _adult_n = sum(1 for cl in _cls
                                       if cl.get("cat") in WELFARE_CATS)
                        for cl in _cls:
                            _prio = _ai_adult_candidate_priority(
                                str(cl.get("type_name") or ""))
                            if _prio is None:
                                continue
                            _cand.append((_prio, _sid, cl, _adult_n))
                    _cand.sort(key=lambda x: (x[0], -x[3], x[1]))
                    _picked: list[tuple[int, str, dict]] = []
                    _used: dict[int, int] = {}
                    for _prio, _sid, _cl, _n in _cand:
                        if _used.get(_prio, 0) >= _quota.get(_prio, 0):
                            continue
                        _used[_prio] = _used.get(_prio, 0) + 1
                        _picked.append((_prio, _sid, _cl))

                    async def probe_candidate(prio, sid, cl):
                        async with probe_sem:
                            source = self._source_by_id(sid)
                            if not source:
                                return None
                            _cached = _first_page.get((sid, str(cl["type_id"])))
                            if _cached is not None:
                                _lst, pc = _cached
                            else:
                                try:
                                    _lst, pc = await _fetch_category_page(
                                        client, source, cl["type_id"], 1)
                                except Exception:
                                    _log.debug("ai_adult candidate probe failed: "
                                               "sid=%s", sid, exc_info=True)
                                    return None
                            hits, sample = _ai_adult_probe_hits(
                                _lst, str(cl.get("type_name") or ""))
                            if (hits < _AI_ADULT_DERIVED_MIN_HITS
                                    or not sample
                                    or hits / sample < _AI_ADULT_DERIVED_MIN_RATIO):
                                return None
                            pc = int(pc or 0)
                            # est_total 按第一页命中率折算，不拿候选类
                            # 整类页数×20 报虚数；页数未知时只报已
                            # 探到的命中数（保守，不虚报）。
                            est = (int(round(min(pc, MAX_PAGES) * PAGE_SIZE
                                             * hits / sample))
                                   if pc > 0 else hits)
                            return {"source_id": sid,
                                    "type_id": cl["type_id"],
                                    "type_name": cl["type_name"],
                                    "pagecount": pc,
                                    "derived": True,
                                    "derived_from": cl["type_name"],
                                    "derived_hits": hits,
                                    "derived_sample": sample,
                                    "est_total": max(est, hits),
                                    "_prio": prio}

                    _dres, _dto = await _gather_partial(
                        [probe_candidate(p, s, cl) for p, s, cl in _picked],
                        timeout=REFRESH_DERIVED_TIMEOUT)
                    if _dto:
                        _probe_partial = True
                        _log.warning("ai_adult candidate probe timeout, "
                                     "partial derived routes")
                    _ok = [r for r in _dres if isinstance(r, dict)]
                    # 命中多、命中率高、优先级高的排前面；每源最多
                    # 两条派生路由，聚合回退不被单源占满。
                    _ok.sort(key=lambda r: (-r["derived_hits"],
                                            -(r["derived_hits"]
                                              / max(1, r["derived_sample"])),
                                            r["_prio"]))
                    _per_src: dict[str, int] = {}
                    for r in _ok:
                        if _per_src.get(r["source_id"], 0) >= 2:
                            continue
                        _per_src[r["source_id"]] = \
                            _per_src.get(r["source_id"], 0) + 1
                        r.pop("_prio", None)
                        derived_routes.append(r)
                        if len(derived_routes) >= 10:
                            break
                    _log.info(
                        "ai_adult derived routes: explicit=%d probed=%d "
                        "derived=%d %s",
                        len(_explicit_ai), len(_picked),
                        len(derived_routes),
                        [(r["source_id"], r["type_name"],
                          r["derived_hits"], r["derived_sample"])
                         for r in derived_routes])

            # 尾部纯计算移出事件循环 + 预分组索引（见
            # _build_routes_tail）：原 routes_for_scope/旧路由
            # 保留/种子自愈全同步扫是周期性 lag ~450ms 主因。
            # 锁内只取引用快照，计算在线程里跑；standalone
            # 作用域只算一次，尾部与预热共用（原算两遍）。
            _standalone_sids = self.standalone_scopes()
            with self._lock:
                _old_routes = {k: list(v) for k, v in self._routes.items()}
                _classes_snap = {k: list(v) for k, v in self._classes.items()}
                _fallbacks_snap = dict(self._fallbacks)
            (new_routes, agg, _leaf_counts, _near,
             _route_sig, _cms_sig) = await asyncio.to_thread(
                _build_routes_tail,
                probed=probed, derived_routes=derived_routes,
                synthetic_routes=synthetic_routes,
                fallbacks=_fallbacks_snap, classes_snap=_classes_snap,
                old_routes=_old_routes, sources=sources,
                standalone_sids=_standalone_sids,
                probe_partial=_probe_partial, welfare_on=_welfare_on(),
                scope_key=self._scope_key,
                route_signature=self._route_signature,
                cms_route_signature=self._cms_route_signature)
            with self._lock:
                if generation != self._cache_generation:
                    return self.status()
                # 清理已不再需要的作用域缓冲
                valid_keys = set(new_routes.keys())
                self._routes = new_routes
                self._route_state_signature = _route_sig
                self._cms_signature = _cms_sig
                # 路由换代：子类页数是按旧路由探出来的，一并作废，下次翻页重填。
                self._subcat_pc.clear()
                for d in (self._seen_guids, self._dense, self._scanned_page):
                    for k in list(d.keys()):
                        if k not in valid_keys:
                            d.pop(k, None)
                self._updated = time.time()
            await self._persist_route_state(sources, generation)
            # 重建完成日志：每类叶子/路由数一眼定位空库（此前成功路径
            # 无日志，刷新后无法确认重建结果）。
            _log.info("catalog refresh stages: total_ms=%d "
                      "cms_sources=%d probed=%d missing=%d",
                      int((time.monotonic() - _t_refresh0) * 1000),
                      len(cms_sources), len(probed), len(missing))
            _log.info(
                "catalog routes refreshed: %s",
                {c: {"leaves": _leaf_counts.get(c, 0),
                     "routes": len(new_routes.get(
                         self._scope_key(AGG_SCOPE, c), []))}
                 for c in agg})
            if _welfare_on():
                _log.info("ai_adult synthetic routes: %d %s",
                          len(synthetic_routes),
                          [(r["source_id"], r.get("engine"))
                           for r in synthetic_routes])
            if _near is not None:
                # ai_adult 0 叶子且派生也没建出路由的诊断：列出各源
                # 分类表里带 ai/成人/擦边/伦理/情色 的近似类目名，
                # 一眼看出是词表没覆盖、候选命中不足还是源根本没有
                # 相关分类（不猜、不放宽判定）。派生已建库时不报警。
                _log.warning(
                    "ai_adult leaves=0; near-miss category names: %s",
                    _near[:30])
            # 预热判定等价于 available(c, sid) 逐类查（单源作用域
            # 路由即 new_routes、uhd 借 movie/dense、ai_adult 借
            # dense），直接查表不再逐源逐类走 _routes_for 拷贝。
            _warm_cats = list(dict.fromkeys(
                CATS + (list(WELFARE_CATS) if _welfare_on() else [])))
            with self._lock:
                _dense_keys = {k for k, v in self._dense.items() if v}
            warm_scopes = [
                sid for sid in _standalone_sids
                if any(new_routes.get(self._scope_key(sid, c))
                       or (c == "uhd" and (
                           new_routes.get(self._scope_key(sid, "movie"))
                           or self._scope_key(sid, "uhd") in _dense_keys))
                       or (c == AI_ADULT_CAT
                           and self._scope_key(sid, c) in _dense_keys)
                       for c in _warm_cats)]
            for sid in warm_scopes:
                old = self._standalone_warm_tasks.get(sid)
                if old is not None and not old.done():
                    continue
                task = self._create_background_task(self.warm_standalone(sid),
                                                  name=f"catalog-warm-{sid}")
                self._standalone_warm_tasks[sid] = task
                task.add_done_callback(_log_background_task)
                task.add_done_callback(
                    lambda done, sid=sid: self._standalone_warm_tasks.pop(sid, None))
            # 4K 派生预热：源没有 4K 分类时，后台先翻电影页把 4K 片抄进
            # uhd 密集列表——库卡才有海报、首次点开才有内容；只在 uhd
            # 还是空的时候跑一次（密集列表在路由刷新时保留，不会反复跑）。
            if (not self._routes.get(self._scope_key(AGG_SCOPE, "uhd"))
                    and self._routes.get(self._scope_key(AGG_SCOPE, "movie"))
                    and not self._dense.get(self._scope_key(AGG_SCOPE, "uhd"))):
                task = self._create_background_task(self.get_window("uhd", 0, 40), name="catalog-warm-uhd")
                task.add_done_callback(_log_background_task)
        finally:
            result = self.status()
            # 只清自己这一轮：reset/新一轮已接管时不误清新 owner 状态。
            if self._refresh_task is asyncio.current_task():
                self._refresh_task = None
                self._refreshing = False
        return result

    async def _load_source_classes(self, client: httpx.AsyncClient, source: dict):
        # 非 http(s) api（如 drpy://x.js）不是 CMS 接口，直接跳过：交给
        # _fetch_class_list 会把 "drpy://..." 当 URL 请求，httpx 报
        # UnsupportedProtocol。
        api = str(source.get("api") or "")
        if not api.lower().startswith(("http://", "https://")):
            _log.info("_load_source_classes skipped non-http source: id=%s",
                      source.get("id"))
            return
        try:
            cls = filter_category_list(await _fetch_class_list(client, source))
        except (httpx.HTTPError, TimeoutError, OSError, ValueError, TypeError):
            _log.debug("_load_source_classes failed: source=%s", source, exc_info=True)
            # 瞬时失败保留旧分类表：清空会让该源全部类别路由在本次
            # 重建中消失（如红果启动高负载时成人源超时 → ai_adult 没了）。
            with self._lock:
                if self._classes.get(source["id"]):
                    _log.info("catalog classes retained on fetch failure: "
                              "source=%s", source.get("id"))
                    return
            cls = []
        if not cls:
            with self._lock:
                if self._classes.get(source["id"]):
                    _log.info("catalog classes retained on empty fetch: "
                              "source=%s", source.get("id"))
                    return
        # 只取叶子子类：苹果CMS 的父类（电影片/连续剧…）不聚合子类、只有零星条目，
        # 真正可深翻的是动作片/国产剧这类子分类。
        parent_ids = {str(x.get("type_id")) for x in cls}
        pids_with_child = {str(x.get("type_pid") or "0") for x in cls
                           if str(x.get("type_pid") or "0") not in ("", "0")}
        norm = []
        adult_allowed = bool(source.get("adult"))
        # Explicit short-drama parent categories are authoritative for child
        # leaves whose names (e.g. 都市/逆袭) carry no type signal themselves.
        parent_cat = {str(x.get("type_id")): classify_source_class(
            str(x.get("type_name") or ""), adult_allowed) for x in cls}
        # 显式命中福利关键词的父类 pid：只有这些父类的福利归属可被子类继承。
        parent_explicit_welfare = {
            str(x.get("type_id"))
            for x in cls
            if welfare_cat_hit(str(x.get("type_name") or "")) is not None}
        for x in cls:
            try:
                tid = x.get("type_id")
                pid = str(x.get("type_pid") or "0")
                name = str(x.get("type_name") or "")
                cat = resolve_leaf_cat(name, pid, parent_cat, adult_allowed,
                                       parent_explicit_welfare)
                if tid is None or cat is None:
                    continue
                is_leaf = pid != "0" or str(tid) not in pids_with_child
                if not is_leaf:
                    continue
                leaf = {"type_id": tid, "type_name": name,
                        "type_pid": pid, "cat": cat}
                # 记录父类继承来源，供 revalidate 区分“真继承”与“错分类”：
                # 叶子自身无显式福利命中、且 cat 与父类一致时才是继承。
                if (cat in WELFARE_CATS and welfare_cat_hit(name) is None
                        and parent_cat.get(pid) == cat):
                    leaf["inherited_from"] = cat
                norm.append(leaf)
            except Exception:
                _log.debug("_load_source_classes failed: source=%s", source, exc_info=True)
                continue
        _near_miss = sorted({
            str(x.get("type_name") or "") for x in cls
            if any(k in str(x.get("type_name") or "").lower()
                   for k in ("ai", "成人", "擦边", "擦邊", "伦理", "情色"))
            and resolve_leaf_cat(
                str(x.get("type_name") or ""),
                str(x.get("type_pid") or "0"),
                parent_cat, adult_allowed,
                parent_explicit_welfare) != AI_ADULT_CAT})
        if _near_miss and _welfare_on():
            _log.info("ai_adult near-miss categories: source=%s names=%s",
                      source.get("id"), _near_miss[:20])
        with self._lock:
            self._classes[source["id"]] = norm
