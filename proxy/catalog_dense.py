"""Catalog dense/窗口（阶段 3 从 catalog.py 拆出，mixin）。

dense 密集缓冲、窗口/分页取数、brief 构建、单源独立库窗口。
状态仍在 Catalog 实例上。
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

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
from catalog_routes import (CATALOG_SCHEMA_VERSION, DEEP_FETCH_CONCURRENCY,
                            DENSE_STATE, EMPTY_TTL, MAX_PAGES, PAGE_TTL,
                            STANDALONE_MERGED_TTL, _STANDALONE_MERGED_MAX,
                            _gather_partial, _log_background_task)
from fnlog import get_logger
from search_rank import TitleIndex
from store import make_guid

_log = get_logger("catalog")

_PAGE_CACHE_MAX = 500      # 页缓存总页数（每页 ≤20 条 brief，500 页约万条量级）
# 全局取页并发上限：此前只有单窗内 4 页/单源叶子 10 并发，多库多类
# 同时打开时叠成上百路 TLS+JSON 把事件循环占满（真机 2026-12-20
# 20:19 探活连败、item/list 分钟级）。所有 get_page 的实际拉取共用
# 这一道门，排队在后台慢慢填缓存，前台有界等待先回已物化条目。
_PAGE_LOAD_LIMIT = 8
# 独立库交错流取数纪律（旧日志冻结根因①）：旧版每类都取满 end 条
# 且全类并发，16 类 × end=72 过取 16 倍（1152 条 brief 构建+
# remember），与前台抢 loop/连接池。每类只取配额
# ceil(end/类数)+余量、类并发封顶 3；去重/空类导致 merged 不足
# end 时只对未耗尽类扩额补取（页缓存命中，不重复打源站）。
_STANDALONE_CAT_CONCURRENCY = 3
# 分片合并（根因③）：_append_unique/_merge_standalone_duplicates
# 在 loop 上逐片处理、片间 sleep(0) 让出，单片约 200 条 brief 的
# 内容键/标题归一计算不再整段占满事件循环。
_MERGE_CHUNK = 200
_page_load_sem: asyncio.Semaphore | None = None
_page_load_sem_loop = None


def _page_load_gate() -> asyncio.Semaphore:
    global _page_load_sem, _page_load_sem_loop
    loop = asyncio.get_running_loop()
    if _page_load_sem is None or _page_load_sem_loop is not loop:
        _page_load_sem = asyncio.Semaphore(_PAGE_LOAD_LIMIT)
        _page_load_sem_loop = loop
    return _page_load_sem


def _monotonic() -> float:
    return time.monotonic()


def _mem_cap(key: str, fallback: int) -> int:
    """小内存档位收紧上限（memguard）；normal 档与历史值一致。"""
    try:
        import memguard
        val = int(memguard.budget(key, fallback))
        return min(fallback, val) if val > 0 else fallback
    except (ImportError, TypeError, ValueError):
        _log.debug("catalog mem cap failed", exc_info=True)
        return fallback


# 失效判定口径（修 bug「停用/失效插件影片停在库卡不能播放」+
# 「失效插件独立库仍出片」）：只有非瞬态真失败算失效——空数据/
# 解析失败/403 拦截。超时与队列拥堵是慢源/调度问题，不算失效、
# 不移除影片；从未探测的也不算。idj.invalid_keys（A 组）落地后
# 优先用它；未落地时按同一口径从健康记录派生，合并后自动切换。
_INVALID_REASONS = frozenset({"空数据", "解析失败", "403 拦截"})


def _invalid_plugin_keys() -> set[str]:
    try:
        import idj as _idjmod
        # 零拷贝直扫健康表：health_snapshot()/invalid_keys() 每调都把
        # 整表逐行 dict 拷贝（插件数百时与 all_sources 拷贝叠加成
        # 每页固定开销）。_read_health 返回同一 dict 对象、行替换
        # 写入，这里只读判定，口径与 invalid_keys() 完全一致，
        # 健康恢复下一调立即反映（不进 TTL 缓存）。
        read_health = getattr(_idjmod, "_read_health", None)
        if callable(read_health):
            out = set()
            for k, v in (read_health() or {}).items():
                if not isinstance(v, dict) or v.get("ok") is not False:
                    continue
                reason = str(v.get("reason")
                             or _idjmod.failure_reason(v.get("error") or ""))
                if reason in _INVALID_REASONS:
                    out.add(str(k))
            return out
        fn = getattr(_idjmod, "invalid_keys", None)
        if callable(fn):
            return {str(k) for k in fn()}
        out = set()
        for k, v in (_idjmod.health_snapshot() or {}).items():
            if not isinstance(v, dict) or v.get("ok") is not False:
                continue
            reason = str(v.get("reason")
                         or _idjmod.failure_reason(v.get("error") or ""))
            if reason in _INVALID_REASONS:
                out.add(str(k))
        return out
    except (ImportError, OSError, RuntimeError, AttributeError,
            TypeError, ValueError):
        _log.debug("invalid plugin keys failed", exc_info=True)
        return set()


# 源快照缓存（载入慢优化）：all_sources() 每调把全部源逐行浅拷贝，
# _source_by_id 探测/翻页每调再线性找、blocked_source_ids 每页全扫
# ——源数百上千时这是每请求固定税。按 (config 对象, revision,
# sources 列表对象, 长度) 缓存一份 id 索引 + 停用集合：配置写操作
# 走 save/_persist 必 bump revision 且换 _cfg/sources 对象，手动改
# config.json 靠 maybe_reload（1s 节流 stat）发现后同样 bump；
# 原地替换 _cfg["sources"] 靠列表对象身份失效。无 revision 的替身
# 对象不缓存、走旧路径保正确。缓存持有 sources 列表引用防 id 复用
# 串号（只留一份旧列表，量级与配置本身相同）。
_SRC_SNAP_CACHE: tuple | None = None
_SRC_SNAP_LOCK = threading.Lock()


def _source_snapshot():
    """(id->源行拷贝, 停用 id frozenset)；不可缓存时返回 None。

    索引行是 all_sources() 的浅拷贝（与旧 _source_by_id 返回同形）；
    调用方不得原地改索引行（_source_by_id 返回再拷贝一份）。
    重复 id 首行胜出，与旧 next() 线性找口径一致；停用集合口径
    与旧 blocked_source_ids 的 config 部分一致（all_sources 已滤
    pyspider 源，不额外纳入）。
    """
    global _SRC_SNAP_CACHE
    try:
        from config import config as _cfg
    except (ImportError, AttributeError, RuntimeError):
        _log.debug("source snapshot config import failed", exc_info=True)
        return None
    try:
        maybe_reload = getattr(_cfg, "maybe_reload", None)
        if callable(maybe_reload):
            maybe_reload()
        rev = getattr(_cfg, "revision", None)
        raw = getattr(_cfg, "_cfg", None)
        raw_sources = raw.get("sources") if isinstance(raw, dict) else None
        if rev is None or not isinstance(raw_sources, list):
            return None
        cached = _SRC_SNAP_CACHE
        if cached is not None and cached[0] is _cfg \
                and cached[1] == rev and cached[2] is raw_sources \
                and cached[3] == len(raw_sources):
            return cached[4], cached[5]
        rows = _cfg.all_sources()
        index: dict = {}
        disabled: set[str] = set()
        for s in rows:
            if not isinstance(s, dict):
                continue
            sid = s.get("id")
            try:
                if sid not in index:
                    index[sid] = s
            except TypeError:
                _log.debug("source snapshot unhashable id", exc_info=True)
            if not s.get("enabled", True):
                disabled.add(str(sid or ""))
        disabled.discard("")
        snap = (index, frozenset(disabled))
        with _SRC_SNAP_LOCK:
            _SRC_SNAP_CACHE = (_cfg, rev, raw_sources,
                               len(raw_sources), snap[0], snap[1])
        return snap
    except (ImportError, OSError, RuntimeError, AttributeError,
            TypeError, ValueError):
        _log.debug("source snapshot failed", exc_info=True)
        return None


def blocked_source_ids() -> set[str]:
    """停用或失效插件的源 id 集合（影片应从库中移除）。

    停用立即生效；失效只认非瞬态真失败，超时慢源不移除。
    重新启用或健康恢复后不在集合内，缓存影片自动恢复显示
    （只过滤读侧，缓存不删）。
    停用部分走 revision 源快照缓存（配置一改即失效），失效部分
    每调零拷贝直扫健康表（恢复立即反映），不再每页全拷贝源表。
    """
    snap = _source_snapshot()
    if snap is not None:
        blocked = set(snap[1])
    else:
        blocked = set()
        try:
            from config import config as _cfg
            for s in _cfg.all_sources():
                if not s.get("enabled", True):
                    blocked.add(str(s.get("id") or ""))
        except (ImportError, OSError, RuntimeError, AttributeError,
                TypeError, ValueError):
            _log.debug("blocked_source_ids config failed", exc_info=True)
    for key in _invalid_plugin_keys():
        blocked.add("idj-" + key)
    blocked.discard("")
    return blocked


def _brief_visible(brief: dict, blocked: set[str]) -> bool:
    sid = str(brief.get("catalog_source")
              or (brief.get("catalog_route") or {}).get("source") or "")
    return not sid or sid not in blocked


def filter_blocked_briefs(briefs: list[dict],
                          blocked: set[str] | None = None) -> list[dict]:
    if blocked is None:
        blocked = blocked_source_ids()
    if not blocked:
        return list(briefs)
    return [b for b in briefs if _brief_visible(b, blocked)]


def count_visible_briefs(briefs, blocked=None, cap: int = 0) -> int:
    """可见条目计数（不建新列表；cap>0 时数满即停）。"""
    if blocked is None:
        blocked = blocked_source_ids()
    if not blocked:
        return min(len(briefs), cap) if cap else len(briefs)
    n = 0
    for b in briefs:
        if _brief_visible(b, blocked):
            n += 1
            if cap and n >= cap:
                break
    return n


def take_visible_briefs(briefs, limit: int, blocked=None) -> list[dict]:
    """取前 limit 条可见条目，取满即停（不全量过滤 dense）。"""
    if limit <= 0:
        return []
    if blocked is None:
        blocked = blocked_source_ids()
    if not blocked:
        return list(briefs[:max(0, limit)])
    out = []
    for b in briefs:
        if _brief_visible(b, blocked):
            out.append(b)
            if len(out) >= limit:
                break
    return out


def visible_window(briefs, offset: int, limit: int,
                   blocked=None) -> tuple[list[dict], bool]:
    """可见窗口单遍切片：返回 (rows, 是否已攒满一窗)。

    无 blocked 直接 list 切片 O(limit)，不再整表拷贝再切；有
    blocked 单遍扫描、攒满 offset+limit 条可见即停，不先建
    offset+limit 长的中间列表再切片。攒不满说明已扫到表尾
    （调用方据此深翻补齐），与旧 count+take 两遍口径一致。
    """
    offset = max(0, int(offset))
    limit = max(0, int(limit))
    if limit <= 0:
        return [], True
    if blocked is None:
        blocked = blocked_source_ids()
    if not blocked:
        rows = list(briefs[offset:offset + limit])
        return rows, len(rows) >= limit
    rows = []
    seen_visible = 0
    end = offset + limit
    for b in briefs:
        if not _brief_visible(b, blocked):
            continue
        if seen_visible >= offset:
            rows.append(b)
            if len(rows) >= limit:
                return rows, True
        seen_visible += 1
        if seen_visible >= end:
            break
    return rows, len(rows) >= limit


class DenseWindowMixin:
    async def _fetch_pages(self, scope: str, cat: str,
                         pages: list[int],
                         need: int = 0) -> list[tuple[int, list[dict]]]:
        """P1-17：有界并发取一批 CMS 页，返回 [(页号, rows)]，按页号升序。

        并发只发生在取页层：信号量把同时在途的 get_page 控制在
        DEEP_FETCH_CONCURRENCY 以内；get_page/_load_page 内部的
        3 轮重试与 (16, 10, 8) 三档超时回退原样不动。
        任一页失败（get_page 本身已吞异常返 []；此处再防非常规抛错）
        只记该页为空，不丢同批其它页；调用方按页号顺序合并，去重、
        空页容忍与游标语义与串行逐页完全一致。
        """
        sem = asyncio.Semaphore(DEEP_FETCH_CONCURRENCY)

        async def bound(pg: int) -> tuple[int, list[dict]]:
            async with sem:
                try:
                    # need 只对 ai_adult 合并页有意义，其余分类保持
                    # 原调用形状（测试桩/旧调用方签名不变）。
                    if cat == AI_ADULT_CAT:
                        rows = await self.get_page(cat, pg, scope, need=need)
                    else:
                        rows = await self.get_page(cat, pg, scope)
                except (httpx.HTTPError, TimeoutError, OSError, ValueError, TypeError):
                    _log.debug("bound failed: scope=%s cat=%s page=%s",
                               scope, cat, pg, exc_info=True)
                    return pg, []
                return pg, rows if isinstance(rows, list) else []

        results = await asyncio.gather(
            *[bound(pg) for pg in pages], return_exceptions=True)
        out: list[tuple[int, list[dict]]] = []
        for pg, res in zip(pages, results):
            if isinstance(res, tuple) and len(res) == 2:
                out.append(res)
            else:
                out.append((pg, []))
        return out

    @staticmethod
    def _content_key(brief: dict) -> tuple | None:
        """仅在标题、明确年份、类型均可确认时跨来源合并展示卡片。

        不剥离季数、版本或标点，不把未知年份当成同一年；guid 和
        播放线路保持原样，来源记录仍由 store 保存。
        """
        title = str(brief.get("title") or "").strip().casefold()
        year = str(brief.get("year") or "").strip()
        kind = classify(str(brief.get("type_name") or ""))
        if not kind:
            kind = brief.get("catalog_cat")
        if kind == "uhd":  # 画质不能判断电影/剧集身份
            return None
        if (not title or len(year) != 4 or not year.isascii()
                or not year.isdigit() or not 1800 <= int(year) <= 2199 or not kind):
            return None
        return title, year, kind

    @staticmethod
    def _merge_brief_lines(kept: dict, dup: dict) -> None:
        """把重复条目的线路并入保留卡（详情/播放里切换），不丢线。

        同名线路冲突且集表不同时改名 source::line 保留两条；集表
        相同（同一线路重复出现）跳过。缺失的海报/年份/备注顺手补。
        """
        lines = kept.setdefault("lines", {})
        for name, eps in (dup.get("lines") or {}).items():
            if name not in lines:
                lines[name] = eps
            elif lines[name] != eps:
                src = str(dup.get("catalog_source") or
                          (dup.get("online_id") or "").split(":", 1)[0]
                          or "line")
                alt = f"{src}::{name}"
                n = 2
                while alt in lines and lines[alt] != eps:
                    alt = f"{src}::{name} ({n})"
                    n += 1
                lines.setdefault(alt, eps)
        for f in ("poster", "year", "remarks", "overview"):
            if not kept.get(f) and dup.get(f):
                kept[f] = dup[f]
        # 被合并条目的源 vod_id 保留进 origins：分类库 brief 集数
        # 不足时 detail 懒加载可依次打各源补全（issue#25 P0-1）。
        _loc = dict(kept.get("locator") or {})
        _origins = list(_loc.get("origins") or [])
        for _b in (kept, dup):
            _oid = str(_b.get("online_id") or "")
            if ":" in _oid:
                _o = {"source_id": _oid.split(":", 1)[0],
                      "vod_id": _oid.split(":", 1)[1]}
                if _o not in _origins:
                    _origins.append(_o)
        if _origins:
            _loc["origins"] = _origins[:6]
            kept["locator"] = _loc
        # 海报多候选：保留卡死链时同名他源好图不能丢，海报代理
        # 主图失败依次试候选（限 4 张防 token 膨胀）。
        cands = []
        for src in (kept, dup):
            for c in [src.get("poster")] + list(
                    src.get("poster_candidates") or []):
                c = str(c or "").strip()
                if c.startswith("http") and c not in cands:
                    cands.append(c)
        if len(cands) > 1:
            kept["poster_candidates"] = cands[:4]

    @classmethod
    def _append_unique(cls, rows: list[dict], dense: list[dict], seen: set,
                       content: set | None = None,
                       state: dict | None = None) -> int:
        """去重追加。content 为调用方增量维护的内容键集合（P1-C8）：
        传了就直接用，不再每次重建全量去重集合；不传则按旧逻辑重建
        （一次性合并的临时列表用）。内容键重复时把对方线路并入保留
        卡，不再整卡丢弃丢线（修 bug「独立库双线路重复显示」）。
        state 为分片调用的跨片状态（content/by_key），异步分片版
        传同一 dict 逐片调用，语义与整批一次调用完全一致。"""
        if state is not None:
            content = state.get("content")
            if content is None:
                content = {key for b in dense
                           if (key := cls._content_key(b)) is not None}
                state["content"] = content
            by_key = state.get("by_key")
        else:
            if content is None:
                content = {key for b in dense
                           if (key := cls._content_key(b)) is not None}
            by_key = None
        added = 0
        for brief in rows:
            guid = brief.get("guid")
            key = cls._content_key(brief)
            if guid and guid in seen:
                continue
            if guid:
                seen.add(guid)
            if key is not None and key in content:
                if by_key is None:
                    by_key = {}
                    for b in dense:
                        k = cls._content_key(b)
                        if k is not None and k not in by_key:
                            by_key[k] = b
                kept = by_key.get(key)
                if kept is not None and kept is not brief:
                    cls._merge_brief_lines(kept, brief)
                continue
            if key is not None:
                content.add(key)
                if by_key is not None:
                    by_key.setdefault(key, brief)
            dense.append(brief)
            added += 1
        if state is not None:
            state["by_key"] = by_key
        return added

    @classmethod
    async def _append_unique_async(cls, rows: list[dict],
                                   dense: list[dict], seen: set,
                                   content: set | None = None) -> int:
        """_append_unique 分片版：大批合并片间让出事件循环。"""
        if len(rows) <= _MERGE_CHUNK:
            return cls._append_unique(rows, dense, seen, content)
        state: dict = {}
        if content is not None:
            state["content"] = content
        added = 0
        for i in range(0, len(rows), _MERGE_CHUNK):
            added += cls._append_unique(
                rows[i:i + _MERGE_CHUNK], dense, seen, state=state)
            await asyncio.sleep(0)
        return added

    @classmethod
    def _merge_standalone_duplicates(cls, rows: list[dict],
                                     state: dict | None = None) -> list[dict]:
        """独立库单源内重复合并：同名（归一）+ 年份不冲突 + 类型
        不冲突（uhd/未知为通配）视为同一条目多线路，合并为一张卡、
        线路并入保留卡。年份都明确且不同（翻拍）或类型明确不同
        （电影 vs 剧集）不合并。"""
        def norm_title(b):
            return re.sub(r"[\s\W_]+", "", str(b.get("title") or ""),
                          flags=re.UNICODE).casefold()

        def valid_year(b):
            y = str(b.get("year") or "").strip()
            return y if len(y) == 4 and y.isdigit() else ""

        def kind_of(b):
            k = classify(str(b.get("type_name") or "")) or b.get("catalog_cat")
            return None if k in (None, "uhd") else k

        if state is not None:
            out = state.setdefault("out", [])
            by_title = state.setdefault("by_title", {})
        else:
            out = []
            by_title = {}
        for brief in rows:
            title = norm_title(brief)
            kept = None
            if title:
                yb, kb = valid_year(brief), kind_of(brief)
                for cand in by_title.get(title, ()):
                    # 年份/类型现算：合并会给保留卡补年份，缓存会过期
                    ya, ka = valid_year(cand), kind_of(cand)
                    if ya and yb and ya != yb:
                        continue
                    if ka and kb and ka != kb:
                        continue
                    kept = cand
                    break
            if kept is None:
                out.append(brief)
                if title:
                    by_title.setdefault(title, []).append(brief)
            elif kept is not brief:
                cls._merge_brief_lines(kept, brief)
        return out

    @classmethod
    async def _merge_standalone_duplicates_async(
            cls, rows: list[dict]) -> list[dict]:
        """_merge_standalone_duplicates 分片版：片间让出事件循环。"""
        if len(rows) <= _MERGE_CHUNK:
            return cls._merge_standalone_duplicates(rows)
        state: dict = {}
        out: list[dict] = []
        for i in range(0, len(rows), _MERGE_CHUNK):
            out = cls._merge_standalone_duplicates(
                rows[i:i + _MERGE_CHUNK], state=state)
            await asyncio.sleep(0)
        return out

    # -------------------------------------------------- dense 快照
    def _dense_path_obj(self) -> Path:
        env = os.environ.get("FNM_STATE_DIR")
        if env:
            return Path(env) / "catalog_dense.json"
        return DENSE_STATE

    def _dense_path(self) -> str:
        return str(self._dense_path_obj())

    def _save_dense(self, generation=None) -> None:
        """密集缓冲快照（每类前 44 条）：冷重启首窗秒回，不必等跨源翻页。"""
        # P2-24：调度合并标志——连续滚动 20 页原先排 20 个 2 秒后全量
        # 快照写盘；现只保留一个待触发的调度，写完才允许再排。
        self._dense_save_scheduled = False
        # reset 后旧 Timer 不得把已删快照写回（generation 守卫）。
        if generation is not None and generation != self._cache_generation:
            return
        try:
            with self._lock:
                if generation is not None and \
                        generation != self._cache_generation:
                    return
                snap = {k: v[:44] for k, v in list(self._dense.items())[:80] if v}
                cur = dict(self._scanned_page)
            path = self._dense_path_obj()
            statejson.atomic_write_bytes(
                path, fastjson.dumps_bytes(
                    {"schema": CATALOG_SCHEMA_VERSION, "dense": snap,
                     "scanned": cur}))
        except Exception:
            _log.debug("catalog dense save failed", exc_info=True)

    def _load_dense(self) -> None:
        try:
            with open(self._dense_path(), "rb") as f:
                _raw = f.read()
            try:
                data = fastjson.loads(_raw)
            except ValueError:
                if _raw.strip():
                    statejson.quarantine_corrupt(
                        self._dense_path(), "dense 快照损坏")
                raise
            if data.get("schema") != CATALOG_SCHEMA_VERSION:
                return
            dense = data.get("dense") or {}
            scanned = data.get("scanned") or {}
            for k, v in dense.items():
                if not isinstance(v, list) or not v:
                    continue
                self._dense[k] = v
                self._dense_count[k] = len(v)
                self._seen_guids[k] = {b.get("guid") for b in v
                                       if isinstance(b, dict) and b.get("guid")}
                self._dense_content[k] = {
                    key for b in v
                    if isinstance(b, dict)
                    and (key := self._content_key(b)) is not None}
                try:
                    self._scanned_page[k] = int(scanned.get(k) or 1)
                except (TypeError, ValueError):
                    self._scanned_page[k] = 1
        except Exception:
            _log.debug("catalog dense load failed", exc_info=True)

    # -------------------------------------------------- 页级抓取
    async def _extend_dense(self, scope: str, cat: str, need_count: int) -> int:
        """顺序翻页直到去重后的累计条目数达到 need_count（或翻到该源末页）。

        P1-17：按 DEEP_FETCH_CONCURRENCY 分批并发取页，批内按页号顺序
        合并——每页的去重、游标前移、空页计数与串行版逐页体完全一致。
        达到 need / 空页到限时停下：批次里已取到但未处理到的页只留在
        _page_cache，不并入 dense、不前移游标，下次接着翻时从缓存取，
        不重复请求。"""
        generation = self._cache_generation
        sk = self._scope_key(scope, cat)
        pc = self.pagecount(cat, scope)
        seen = self._seen_guids.setdefault(sk, set())
        dense = self._dense.setdefault(sk, [])
        pg = self._scanned_page.get(sk, 0) + 1
        if not dense and pg > 1:
            # 游标中毒自愈：dense 仍空却已翻过第 1 页（首翻全超时/
            # 路由换代保留旧游标），从第 1 页重翻，否则永远翻空页、
            # 打开无数据。页缓存空结果只有 EMPTY_TTL，不会 hammer。
            pg = 1
            self._scanned_page[sk] = 0
        empty_streak = 0
        # 4K 回退是借电影页过滤，4K 片稀疏时连续多页都可能 0 新增，
        # 空页容忍放宽到 10 页，别翻两页就断。ai_adult 派生路由同理
        # 是借候选页逐条过滤，命中稀疏时放宽到 6 页；显式路由不变。
        ai_routes = self._routes_for(scope, cat) \
            if cat == AI_ADULT_CAT else []
        has_synthetic = any(r.get("kind") == "idj" for r in ai_routes)
        if cat == "uhd":
            streak_limit = 10
        elif cat == AI_ADULT_CAT and any(
                r.get("derived") for r in ai_routes):
            streak_limit = 6
        else:
            streak_limit = 3
        while len(dense) < need_count and pg <= pc:
            # ai_adult 合成页逐页串行：sidecar 本就串行，并发 4 页
            # 只会排队堵锁、首屏等满 4 页才返回；逐页取、攒够即停，
            # 首屏有界等待内部分返回。
            batch_n = 1 if has_synthetic else DEEP_FETCH_CONCURRENCY
            batch = list(range(pg, min(pg + batch_n, pc + 1)))
            if cat == AI_ADULT_CAT:
                pages = await self._fetch_pages(
                    scope, cat, batch,
                    need=max(0, need_count - len(dense)))
            else:
                pages = await self._fetch_pages(scope, cat, batch)
            if generation != self._cache_generation:
                return 0
            stopped = False
            for pg_i, rows in pages:
                added = await self._append_unique_async(
                    rows, dense, seen,
                    self._dense_content.setdefault(sk, set()))
                if added:
                    # 只有真正取到新增才把游标前移，慢源抖动的空页下次可重试
                    self._scanned_page[sk] = pg_i
                    empty_streak = 0
                else:
                    # 连续多页空（超时/末页）才停止，容忍慢源的偶发抖动
                    empty_streak += 1
                    if empty_streak >= streak_limit:
                        # 空页不越界前移游标：dense 仍空时首翻全超时
                        # 后下次打开必须能重翻第 1 页（真机打开无数据
                        # 根因）；ai_adult 合成/派生页空多为插件/源
                        # 抖动，同样不越过空页，冷却/恢复后重翻该页。
                        # 其余分类已有物化时保持旧语义防末页反复翻。
                        if dense and cat != AI_ADULT_CAT:
                            self._scanned_page[sk] = pg_i
                        stopped = True
                        break
                pg = pg_i + 1
                if len(dense) >= need_count:
                    stopped = True
                    break
            if stopped:
                break
        self._dense_count[sk] = len(dense)
        self._enforce_dense_limits_locked(keep_sk=sk)
        # P2-24：合并调度——已有一个待触发的快照时不再重复排。
        if not getattr(self, "_dense_save_scheduled", False):
            self._dense_save_scheduled = True
            try:
                # 写盘移出事件循环：dense 快照全量 json.dump 在 loop 里
                # 会卡住所有请求（单 worker）。Timer 线程执行，_save_dense
                # 内部已用锁取快照。
                import threading as _threading
                _t = _threading.Timer(2.0, self._save_dense,
                                      args=(generation,))
                _t.daemon = True
                _t.start()
            except Exception:
                _log.debug("catalog dense save schedule failed", exc_info=True)
                self._dense_save_scheduled = False
        return len(dense)

    async def get_window(self, cat: str, offset: int, limit: int,
                         scope: str = AGG_SCOPE) -> list[dict]:
        """按“去重后的全局偏移”取一窗 brief，自动顺序跨 CMS 页，密集无重复。

        调用方可能用 wait_for/shield 加等待上限：超时取消后同一 (scope, cat)
        的下一次请求必须能接着翻，而不是把游标/空页计数半途改坏。
        """
        # P2-17：二级分类已整体下线（SUBCAT_CATS=frozenset()），入口显式
        # 拒绝含 SUBCAT_SEP 的 cat，不让旧客户端的二级键走到深翻路径。
        if isinstance(cat, str) and SUBCAT_SEP in cat:
            return []
        offset = max(0, int(offset))
        limit = max(1, min(int(limit), 100))
        sk = self._scope_key(scope, cat)
        generation = self._cache_generation
        # 注意：不要在这里 setdefault 建键——reset() 之后会把 _dense 清空，
        # 这里新建的空键会让 reset 语义（_dense == {}）失效。
        # 停用/失效源影片不进聚合/独立库卡（缓存保留，恢复后自动
        # 显示）；过滤后不够一窗就继续深翻补齐，不留空洞。慢源
        # 超时不在 blocked 内，不误杀。
        blocked = blocked_source_ids()
        if scope != AGG_SCOPE and scope in blocked:
            return []
        need = offset + limit
        # 热路径单遍：已物化够一窗直接切片返回（无 blocked 时
        # O(limit) 切片，有 blocked 扫到窗尾即停），不再整表
        # list 拷贝 + count/take 两遍扫描。同步扫描段无 await，
        # dense 引用在事件循环内不会被并发改写，无需拷贝快照。
        rows, full = visible_window(
            self._dense.get(sk) or [], offset, limit, blocked)
        for _round in range(4):
            if full:
                break
            before = len(self._dense.get(sk) or [])
            # 同一 (scope, cat) 单飞：网页端超时后继续刷新、TV/App
            # 同时进库时，不要让两个协程同时写 dense 状态。
            async with self._window_lock(sk):
                cur = self._dense.get(sk) or []
                visible = count_visible_briefs(cur, blocked, cap=need)
                if visible < need:
                    await self._extend_dense(
                        scope, cat, need + (len(cur) - visible))
            if len(self._dense.get(sk) or []) <= before:
                break  # 深翻无新增（到顶/源空），不再空转
            rows, full = visible_window(
                self._dense.get(sk) or [], offset, limit, blocked)
        if not full:
            # 深翻无新增/轮次耗尽：按当前 dense 再切一次，收下
            # 等锁期间其它任务补进来的条目（与旧实现尾部重切同口径）。
            rows, full = visible_window(
                self._dense.get(sk) or [], offset, limit, blocked)
        if generation != self._cache_generation:
            return []
        # 预取触发面扩宽（issue#25 P0-1）：分类库窗口集数不足的
        # 条目后台补 detail（限量 8、全局门控不阻塞出墙）。
        try:
            _srcs = []
            for _b in rows:
                _sid = str(_b.get("catalog_source")
                           or str(_b.get("online_id") or "")
                           .split(":", 1)[0])
                _s = self._source_by_id(_sid) if _sid else None
                if _s and _s not in _srcs:
                    _srcs.append(_s)
            if _srcs:
                providers.schedule_hot_detail_prewarm(
                    rows, _srcs, limit=8)
        except (AttributeError, TypeError, ValueError, RuntimeError):
            _log.debug("catalog detail prefetch schedule failed",
                       exc_info=True)
        return rows

    def _window_lock(self, sk: str) -> asyncio.Lock:
        lock = self._window_locks.get(sk)
        if lock is None:
            lock = self._window_locks[sk] = asyncio.Lock()
        return lock

    async def _tmdb_poster_fill(self, briefs: list[dict]) -> None:
        """电影/4K 类后台 TMDB 海报补全（限量 8 张/页、不阻塞出墙）。

        只补无海报条目，成人分类不进此路（include_adult 不全局开）；
        相似度校验在 tmdb_client 内，配不上不补。补到后写回 brief
        并追加候选，下次打开/翻页即有图。"""
        try:
            import os as _os
            from config import config as _cfg
            if not _cfg.read("tmdb_enabled", False):
                return
            key = _os.environ.get("TMDB_API_KEY", "") or _cfg.read(
                "tmdb_api_key", "")
            if not key:
                return
            import tmdb_client as _tmdb
            todo = [b for b in briefs
                    if not str(b.get("poster") or "").strip()
                    and b.get("title")][:8]
            for b in todo:
                meta = await _tmdb.lookup(
                    b.get("title", ""), b.get("year") or "",
                    kind="movie", api_key=key,
                    language=_cfg.read("tmdb_language", "zh-CN"),
                    timeout=float(_cfg.read("tmdb_timeout", 5)),
                    api_base=_cfg.read(
                        "tmdb_api_base", "https://api.themoviedb.org/3"))
                if meta and meta.get("poster"):
                    b["poster"] = meta["poster"]
                    cands = list(b.get("poster_candidates") or [])
                    if meta["poster"] not in cands:
                        b["poster_candidates"] = (
                            [meta["poster"]] + cands)[:4]
        except Exception:
            _log.debug("tmdb poster fill failed", exc_info=True)

    async def get_page(self, cat: str, page: int, scope: str = AGG_SCOPE,
                       need: int = 0) -> list[dict]:
        """取某作用域某大类第 page 页（1 起）的可播放 brief 列表（已入库）。"""
        # P2-17：同 get_window，二级键入口直接拒绝。
        if isinstance(cat, str) and SUBCAT_SEP in cat:
            return []
        page = max(1, int(page))
        if page > MAX_PAGES:
            return []
        key = (scope, cat, page)
        generation = self._cache_generation
        # blocked 单次快照：命中/未命中共用同一份，不在 catalog
        # lock 内重算、两次快照也不会不一致。
        blocked = frozenset(blocked_source_ids())
        with self._lock:
            hit = self._page_cache.get(key)
            if hit:
                ts, data, ttl = hit
                if _monotonic() - ts < ttl:
                    if scope != AGG_SCOPE and scope in blocked:
                        return []
                    return filter_blocked_briefs(list(data), blocked)
                self._page_cache.pop(key, None)
            fut = self._inflight.get(key)
            if fut is not None and fut.get_loop() is not asyncio.get_running_loop():
                # 旧事件循环残留的 future（循环已关闭、拉取任务已取消）：
                # 丢弃重建，否则新循环里等一个永远不会完成的 future。
                fut = None
                self._inflight.pop(key, None)
        if fut is None:
            fut = asyncio.get_running_loop().create_future()
            with self._lock:
                self._inflight[key] = fut

            async def work():
                try:
                    # need 只对 ai_adult 合并页有意义，其余保持原形状。
                    async with _page_load_gate():
                        if cat == AI_ADULT_CAT:
                            briefs = await self._load_page(
                                scope, cat, page, need=need)
                        else:
                            briefs = await self._load_page(scope, cat, page)
                    with self._lock:
                        if generation != self._cache_generation:
                            if not fut.done():
                                fut.set_result([])
                            return
                        # 空结果只短缓存，避免慢源一次抖动把该页冻结 10 分钟
                        ttl = EMPTY_TTL if not briefs else PAGE_TTL
                        self._page_cache[key] = (_monotonic(), briefs, ttl)
                        # 页缓存总页数上限：按插入序删最旧页（可重新拉取）
                        while len(self._page_cache) > _mem_cap(
                                "page_items", _PAGE_CACHE_MAX):
                            self._page_cache.pop(
                                next(iter(self._page_cache)), None)
                    if cat in ("movie", "uhd") and briefs:
                        asyncio.create_task(
                            self._tmdb_poster_fill(briefs))
                    if not fut.done():
                        fut.set_result(briefs)
                except asyncio.CancelledError:
                    # 拉取任务被取消：先给等它的人一个空结果再重抛，
                    # 别把 key 永远挂在 _inflight 让后来的人等死。
                    if not fut.done():
                        fut.set_result([])
                    raise
                except Exception:
                    _log.debug("work failed", exc_info=True)
                    if not fut.done():
                        fut.set_result([])
                finally:
                    with self._lock:
                        if self._inflight.get(key) is fut:
                            self._inflight.pop(key, None)

            asyncio.create_task(work())
        briefs = await asyncio.shield(fut)
        if scope != AGG_SCOPE and scope in blocked:
            return []
        return filter_blocked_briefs(list(briefs or []), blocked)

    def cached_page_posters(self, cat: str, n: int = 8,
                            scope: str = AGG_SCOPE) -> list[str]:
        """纯本地、零网络：从已缓存的首页/密集列表取海报，供媒体库卡片秒回。"""
        out: list[str] = []
        blocked = frozenset(blocked_source_ids())
        seen: set = set()

        def _take(briefs) -> bool:
            for b in briefs:
                if blocked and not _brief_visible(b, blocked):
                    continue
                p = b.get("poster") or ""
                if p and p not in seen:
                    seen.add(p)
                    out.append(p)
                    if len(out) >= n:
                        return True
            return False

        with self._lock:
            # 优先已翻好的去重密集列表（最新），其次首页缓存。
            # 不整表拷贝/过滤：dense 攒满 n 张即停（热路径只扫
            # 头部），不够才建 guid 集补首页缓存的新条目。
            dense = self._dense.get(self._scope_key(scope, cat)) or []
            if _take(dense):
                return out
            hit = self._page_cache.get((scope, cat, 1))
            if hit and _monotonic() - hit[0] < hit[2]:
                seen_g = {b.get("guid") for b in dense}
                _take([b for b in hit[1]
                       if b.get("guid") not in seen_g])
        return out

    @staticmethod
    def _slim_ep_dicts(sources: dict) -> dict:
        """目录 brief 逐集瘦身（根因②）：集 dict 只留非空字段。

        Episode.__dict__ 每集十余字段、多数为空/False；目录页数百
        brief × 数十集 × 多线路时，空字段占内存与序列化大头。
        消费者一律 .get 读可选集字段（已核查），缺失与空等价；
        title/url/direct 恒保留。"""
        return {name: [{k: v for k, v in e.__dict__.items()
                        if v or k in ("title", "url", "direct")}
                       for e in eps]
                for name, eps in sources.items()}

    def _briefs_from_vods_pure(self, vods: list, source: dict, route: dict,
                               scope: str, cat: str) -> list[dict]:
        """vod → brief 纯构建（无共享状态副作用，可进线程）。

        旧版在事件循环上整页构建：400 vod × 40 集 × 3 线实测
        loop lag 257ms（冻结帮凶③）。uhd 派生抄写是共享 dense
        副作用，拆到 _apply_uhd_derived 在 loop 上分片做。"""
        from config import config as _cfg
        from inject import slim_brief
        briefs = []
        for v in vods:
            try:
                t = providers._map_vod(v, source)
            except Exception:
                _log.debug("_briefs_from_vods failed: source=%s", source, exc_info=True)
                continue
            if not t or not t.title:
                continue
            playable = [e for line in t.sources.values() for e in line
                        if e.direct or e.resolve]
            if not playable:
                continue
            # 硬红线（任何模式都不放行）：涉未成年/非自愿，标题或备注命中即丢。
            if is_redline(t.title, t.remarks):
                continue
            # 私有源放宽：单源作用域且该源开启 loose_filter 时，
            # 跳过标题/备注噪音过滤；硬红线与常规分类红线仍在。
            loose = (scope != AGG_SCOPE and bool(source.get("loose_filter")))
            if not loose and _cfg.is_junk(t.title, t.remarks):
                continue
            # 4K 库只收带画质信号的片（见 _load_page 的 uhd 回退路由）。
            if cat == "uhd" and not is_uhd_title(t.title, t.remarks):
                continue
            # ai_adult 派生路由逐条过滤：候选叶子（擦边短剧/AI短剧/
            # AI漫剧）整类不进库，只有标题/备注带足够成人信号的
            # 条目进；显式 ai_adult 路由整类可信，不做此过滤。
            # loose_filter 只免噪音过滤，不免派生信号门槛。
            if (cat == AI_ADULT_CAT and route.get("derived")
                    and not _ai_adult_item_pass(
                        t.title, t.remarks,
                        str(route.get("derived_from")
                            or route.get("type_name") or ""))):
                continue
            briefs.append(slim_brief({
                "guid": make_guid(t),
                "online_id": t.online_id, "title": t.title,
                "type_name": t.type_name, "year": t.year,
                "poster": t.poster, "overview": t.overview,
                "remarks": t.remarks, "score": t.score,
                "actor": t.actor, "director": t.director, "area": t.area,
                "lines": self._slim_ep_dicts(t.sources),
                "catalog_cat": cat, "catalog_scope": scope,
                "catalog_source": route["source_id"],
                # P0-6：来源分类路由（与 catalog_* 同源，供 libfilter
                # 并集归属；聚合搜索 brief 由 app 层补同一形状字段）。
                "catalog_route": {"source": source["id"],
                                  "type_id": route["type_id"], "cat": cat},
            }))
        return briefs

    def _uhd_derived_rows(self, briefs: list, scope: str,
                          cat: str) -> list[dict]:
        if cat == "uhd" or not briefs:
            return []
        return [{**b, "catalog_cat": "uhd",
                 "catalog_route": {**b["catalog_route"], "cat": "uhd"}}
                for b in briefs
                if is_uhd_title(b["title"], b.get("remarks", ""))]

    def _apply_uhd_derived(self, briefs: list, scope: str,
                           cat: str) -> None:
        # 派生 4K：浏览电影/剧集等分类时，带 4K 画质信号的片顺手抄一份进
        # 同作用域的 uhd 密集列表——源分类名里没有“4K”时 4K 库也能有内容。
        rows = self._uhd_derived_rows(briefs, scope, cat)
        if not rows:
            return
        uhd_sk = self._scope_key(scope, "uhd")
        uhd_seen = self._seen_guids.setdefault(uhd_sk, set())
        uhd_dense = self._dense.setdefault(uhd_sk, [])
        self._append_unique(
            rows, uhd_dense, uhd_seen,
            self._dense_content.setdefault(uhd_sk, set()))
        # uhd 追加也走淘汰（P1-C8）：原先只 _extend_dense 调淘汰，
        # uhd 派生追加可绕过上限独自膨胀。
        self._enforce_dense_limits_locked(keep_sk=uhd_sk)
        self._dense_count[uhd_sk] = len(uhd_dense)

    async def _apply_uhd_derived_async(self, briefs: list, scope: str,
                                       cat: str) -> None:
        rows = self._uhd_derived_rows(briefs, scope, cat)
        if not rows:
            return
        uhd_sk = self._scope_key(scope, "uhd")
        uhd_seen = self._seen_guids.setdefault(uhd_sk, set())
        uhd_dense = self._dense.setdefault(uhd_sk, [])
        await self._append_unique_async(
            rows, uhd_dense, uhd_seen,
            self._dense_content.setdefault(uhd_sk, set()))
        self._enforce_dense_limits_locked(keep_sk=uhd_sk)
        self._dense_count[uhd_sk] = len(uhd_dense)

    def _briefs_from_vods(self, vods: list, source: dict, route: dict,
                          scope: str, cat: str) -> list[dict]:
        briefs = self._briefs_from_vods_pure(vods, source, route, scope, cat)
        self._apply_uhd_derived(briefs, scope, cat)
        return briefs

    async def _briefs_from_vods_async(self, vods: list, source: dict,
                                      route: dict, scope: str,
                                      cat: str) -> list[dict]:
        """loop 安全版：纯构建移线程，uhd 副作用回 loop 分片。"""
        if len(vods) <= 40:
            return self._briefs_from_vods(vods, source, route, scope, cat)
        # 分片进线程：整批一线程仍靠 GIL 与 loop 抢 CPU，片间
        # sleep(1ms) 给 loop 留出处理前台请求的窗口。
        briefs: list[dict] = []
        for i in range(0, len(vods), 100):
            briefs.extend(await asyncio.to_thread(
                self._briefs_from_vods_pure,
                vods[i:i + 100], source, route, scope, cat))
            await asyncio.sleep(0.001)
        await self._apply_uhd_derived_async(briefs, scope, cat)
        return briefs

    def _briefs_from_idj_rows(self, rows: list, source: dict,
                              route: dict, scope: str) -> list[dict]:
        """插件 items → ai_adult brief（locator 保留，详情/播放走 idj 链）。

        type_name 统一「成人短剧」：libfilter 靠显式福利类型守住
        ai_adult 归属门，不让插件条目串进普通短剧库。红线/噪音
        过滤与 CMS 同口径。"""
        from config import config as _cfg
        briefs = []
        for row in rows or []:
            try:
                t = providers._idj_map_item(source, row)
            except (ValueError, TypeError, KeyError, AttributeError):
                _log.debug("_briefs_from_idj_rows failed: source=%s",
                           source.get("id"), exc_info=True)
                continue
            if not t or not t.title:
                continue
            if is_redline(t.title, t.remarks):
                continue
            if _cfg.is_junk(t.title, t.remarks):
                continue
            briefs.append({
                "guid": make_guid(t),
                "online_id": t.online_id, "title": t.title,
                "type_name": "成人短剧", "year": t.year,
                "poster": t.poster, "overview": t.overview,
                "remarks": t.remarks, "score": t.score,
                "actor": t.actor, "director": t.director, "area": t.area,
                "duration": int(t.duration or 0),
                "lines": self._slim_ep_dicts(t.sources),
                "locator": dict(t.locator or {}),
                "catalog_cat": AI_ADULT_CAT, "catalog_scope": scope,
                "catalog_source": route["source_id"],
                "catalog_route": {"source": source["id"],
                                  "type_id": _AI_ADULT_IDJ_TYPE_ID,
                                  "cat": AI_ADULT_CAT},
            })
        return briefs

    async def _fetch_idj_route_page(self, route: dict, page: int,
                                    timeout: float,
                                    scope: str = AGG_SCOPE) -> list[dict]:
        """单个合成路由一页：home=第 1 页，category 深翻至多 12 页。

        guoapp 模块同走 kind=idj 运行时桥（engine=guoapp，sidecar
        分流 guoapp_host，信封已在 idj._call 解包）。单插件失败抛
        给调用方跳过，不拖垮整批。"""
        if page > AI_ADULT_IDJ_MAX_PAGES:
            return []
        source = self._source_by_id(route["source_id"])
        if not source or not source.get("enabled", True) \
                or not _is_adult_shortdrama_source(source):
            return []
        import idj as _idjmod
        timeout = max(0.4, float(timeout))

        async def _call(fn, *args):
            fut = netutil.spawn_blocking_source(fn, *args, name="idj-catalog")
            # 宽限只给 0.3s：旧 +2s 让单插件 overshoot 页预算，
            # app 层 6s 窗口先超时回陈旧 dense（日志撞顶集群）。
            return await asyncio.wait_for(asyncio.shield(fut),
                                          timeout=timeout + 0.3)

        if page <= 1:
            res = await _call(_idjmod.home, source, timeout)
            cats = []
            if isinstance(res, dict):
                for c in res.get("categories") or []:
                    if isinstance(c, dict) and str(c.get("id") or ""):
                        cats.append(str(c["id"]))
            if cats and source["id"] not in self._forgotten_sources:
                self._idj_categories[source["id"]] = (_monotonic(), cats)
        else:
            cached = self._idj_categories.get(source["id"])
            cat_id = cached[1][0] if cached and cached[1] else ""
            if not cat_id and str(source.get("engine") or "idj") != "guoapp":
                # 没翻过第 1 页就深翻：先 home 拿分类表（失败则用
                # 空分类试 category，不因拿不到分类表整插件放弃）。
                try:
                    home_res = await _call(_idjmod.home, source,
                                           max(0.4, timeout / 2))
                    if isinstance(home_res, dict):
                        cats = [str(c["id"]) for c in
                                home_res.get("categories") or []
                                if isinstance(c, dict)
                                and str(c.get("id") or "")]
                        if cats and source["id"] not in \
                                self._forgotten_sources:
                            self._idj_categories[source["id"]] = (
                                _monotonic(), cats)
                            cat_id = cats[0]
                except (RuntimeError, ValueError, OSError, TimeoutError):
                    _log.debug("idj catalog home for categories failed: %s",
                               source.get("id"), exc_info=True)
            res = await _call(_idjmod.category, source, cat_id, page,
                              None, timeout)
        rows = (res.get("items") or []) if isinstance(res, dict) \
            else (res or [])
        rows = rows if isinstance(rows, list) else []
        if len(rows) > 40:
            return await asyncio.to_thread(
                self._briefs_from_idj_rows, rows, source, route, scope)
        return self._briefs_from_idj_rows(rows, source, route, scope)

    async def _load_ai_adult_page(self, scope: str, page: int, need: int,
                                  routes: list[dict],
                                  generation: int) -> list[dict]:
        """ai_adult 合并页：CMS 显式/派生 + 合成插件同页合并去重。

        取页预算内部分返回：CMS 先行（快），插件按健康序轮转逐个
        取（sidecar 串行不并发竞速），攒够 need 提前收手，单插件
        失败/超时跳过。预算外插件由后续页轮转覆盖。"""
        from store import store
        deadline = _monotonic() + AI_ADULT_PAGE_BUDGET
        briefs: list[dict] = []
        seen: set[str] = set()

        def _extend(rows: list[dict]) -> int:
            added = 0
            for b in rows:
                g = b.get("guid")
                if g and g in seen:
                    continue
                if g:
                    seen.add(g)
                briefs.append(b)
                added += 1
            return added

        cms_routes = [r for r in routes if r.get("kind") != "idj"][:4]
        if cms_routes:
            async with netutil.async_client(
                    timeout=HTTP_TIMEOUT) as client:
                for route in cms_routes:
                    remaining = deadline - _monotonic()
                    if remaining < 0.4:
                        break
                    source = self._source_by_id(route["source_id"])
                    if not source:
                        continue
                    try:
                        vods, _pc = await _fetch_category_page(
                            client, source, route["type_id"], page,
                            timeout=min(HTTP_TIMEOUT, remaining))
                    except (httpx.HTTPError, TimeoutError, OSError,
                            ValueError, TypeError):
                        _log.debug("ai_adult cms page failed: %s",
                                   route.get("source_id"), exc_info=True)
                        continue
                    if generation != self._cache_generation:
                        return []
                    if _extend(await self._briefs_from_vods_async(
                            vods, source, route, scope, AI_ADULT_CAT)):
                        break
        synthetic = [r for r in routes if r.get("kind") == "idj"]
        if synthetic and page <= AI_ADULT_IDJ_MAX_PAGES:
            # 轮转起点随页推进：预算内只取前几个插件时，后续页
            # 覆盖其余插件，聚合量靠多页累积而非首屏全等。
            start = ((page - 1) * 2) % len(synthetic)
            ordered = synthetic[start:] + synthetic[:start]
            target = max(int(need or 0), PAGE_SIZE)
            syn_added = 0
            for route in ordered:
                if syn_added and len(briefs) >= target:
                    break
                remaining = deadline - _monotonic()
                if remaining < 0.4:
                    _log.info("ai_adult page budget exhausted: page=%d "
                              "briefs=%d", page, len(briefs))
                    break
                try:
                    rows = await self._fetch_idj_route_page(
                        route, page,
                        timeout=min(AI_ADULT_IDJ_CALL_TIMEOUT, remaining),
                        scope=scope)
                except (RuntimeError, ValueError, OSError, TimeoutError,
                        TypeError, KeyError):
                    # 单插件失败跳过（健康已由 idj._call 记录，冷却
                    # 期内动态剔除、到期恢复），不拖垮整批。
                    _log.debug("ai_adult idj page failed: %s page=%d",
                               route.get("source_id"), page, exc_info=True)
                    continue
                if generation != self._cache_generation:
                    return []
                syn_added += _extend(rows)
        if briefs:
            _log.info("ai_adult page merged: page=%d briefs=%d "
                      "cms_routes=%d synthetic=%d",
                      page, len(briefs), len(cms_routes), len(synthetic))
            return await asyncio.to_thread(store.remember_merged, briefs)
        return []

    async def _load_page(self, scope: str, cat: str, page: int,
                         need: int = 0) -> list[dict]:
        from store import store
        generation = self._cache_generation
        # 虚拟分类键（大类 + 子类）只影响路由选择与缓存键；下面的分类语义
        # （4K 画质过滤、catalog_cat 落库）一律用 base_cat。
        base_cat, genre = _split_subcat(cat)
        if genre:
            routes = self._subcat_routes(scope, base_cat, genre)
        elif scope == AGG_SCOPE and base_cat == AI_ADULT_CAT:
            # 聚合 ai_adult 合并页（CMS+合成插件），不走首选回退。
            routes = self._routes_for(scope, cat)
            if not routes:
                return []
            return await self._load_ai_adult_page(
                scope, page, need, routes, generation)
        else:
            routes = self._routes_for(scope, cat)
            if not routes and base_cat == "uhd":
                # 源没有“4K”分类名：借电影分类翻页，片名画质信号过滤在
                # _briefs_from_vods 里做（cat 仍是 uhd，只留真 4K）。
                routes = self._uhd_fallback_routes(scope)
        if scope == AGG_SCOPE:
            routes = routes[:4]
        if not routes:
            return []

        async def fetch_one(client, route, timeout):
            source = self._source_by_id(route["source_id"])
            if not source:
                return None
            try:
                vods, pc = await _fetch_category_page(
                    client, source, route["type_id"], page, timeout=timeout)
            except Exception:
                _log.debug("fetch_one failed", exc_info=True)
                return None
            if not vods:
                return None
            return source, route, vods, int(pc or 0)

        # 单源独立库：把该类下全部叶子的同一页并发抓取后“合并去重”，
        # 而不是竞速只取一个——慢/不稳的私有源单页常超时，合并所有叶子
        # 才能保证条目完整。首轮给较长超时，全空再重试两轮。
        if scope != AGG_SCOPE and len(routes) > 1:
            sem = asyncio.Semaphore(4)

            async def once(timeout):
                # 上游 v1.0.0 做法：深翻经 netutil.async_client（按代理模式
                # 直连/走代理/自动切代理），与 providers.py 已有用法一致。
                # 证书校验开启（与 providers.py 的 CMS 抓取一致；用户源
                # API 与搜索/详情走同一批主机，不应在此处单独关校验）。
                async with netutil.async_client(
                        timeout=HTTP_TIMEOUT) as client:
                    async def bound(r):
                        async with sem:
                            return await fetch_one(client, r, timeout)
                    results = await asyncio.gather(
                        *[bound(r) for r in routes],
                        return_exceptions=True)
                if generation != self._cache_generation:
                    return []
                merged: list[dict] = []
                seen_g: set[str] = set()
                for res in results:
                    if not isinstance(res, tuple):
                        continue
                    source, route, vods, _pc = res
                    for b in await self._briefs_from_vods_async(
                            vods, source, route, scope, base_cat):
                        g = b.get("guid")
                        if g and g not in seen_g:
                            seen_g.add(g)
                            merged.append(b)
                return merged

            for attempt, tmo in enumerate((16.0, 10.0, 8.0)):
                briefs = await once(tmo)
                if generation != self._cache_generation:
                    return []
                if briefs:
                    return await asyncio.to_thread(store.remember_merged, briefs)
            return []

        # 跨源聚合：串行回退（不同源结果应一致，并发会无谓翻倍请求）
        # 证书校验开启，理由同上（与 providers.py 的 CMS 抓取一致）。
        async with netutil.async_client(timeout=HTTP_TIMEOUT) as client:
            for route in routes:
                got = await fetch_one(client, route, HTTP_TIMEOUT)
                if generation != self._cache_generation:
                    return []
                if not got:
                    continue
                source, _route, vods, _pc = got
                if genre and _pc:
                    # 回填子类真实页数：total() 立刻从 MAX_PAGES 收紧到源站
                    # 实际页数，前端不会对着空页无限滚动。
                    self._subcat_pc[(scope, base_cat, _genre_key(genre))] = _pc
                briefs = await self._briefs_from_vods_async(
                    vods, source, route, scope, base_cat)
                if briefs:
                    return await asyncio.to_thread(store.remember_merged, briefs)
        return []

    async def warm_standalone(self, scope: str):
        """建库后后台预热独立库各分类首页，缓解慢源首屏空白。

        修 bug「打开影视卡死崩溃-建库后独立库预热无界并发」：
        全局同时最多2个作用域预热、每作用域内最多4类并行，
        其余排队等待（预热可迟到，不与前台打开影视抢资源）。
        """
        try:
            if scope == "hongguo" or features.hongguo_source_blocked(
                    self._source_by_id(scope) or {}):
                return  # 红果已移除：预热跳过（作用域被 mock 注入也拦）
            loop = asyncio.get_running_loop()
            if (self._standalone_warm_sem is None
                    or self._standalone_warm_sem_loop is not loop):
                self._standalone_warm_sem = asyncio.Semaphore(2)
                self._standalone_warm_sem_loop = loop
            async with self._standalone_warm_sem:
                src = self._source_by_id(scope)
                pool = list(dict.fromkeys(CATS + list(WELFARE_CATS))) if (_welfare_on() and src and src.get("adult")) else CATS
                # 预热纪律（冻结根因④）：每作用域类并发 2（旧 4，
                # 叠加 2 作用域=8 路取页）；前台忙超时直接跳过
                # 本类预热（锦上添花，下轮再试），不排队挤前台。
                page_sem = asyncio.Semaphore(2)

                async def _warm_page(cat):
                    try:
                        import foreground as _fg
                        if not await _fg.wait_idle(timeout=10.0):
                            return []
                    except (ImportError, RuntimeError):
                        _log.debug("foreground gate unavailable",
                                   exc_info=True)
                    async with page_sem:
                        return await self.get_page(cat, 1, scope)

                await asyncio.gather(
                    *[_warm_page(c) for c in pool
                      if self.available(c, scope)],
                    return_exceptions=True)
        except Exception:
            _log.debug("warm_standalone failed", exc_info=True)
            pass

    async def _source_cat_window(self, scope: str, cat: str,
                                 offset: int, limit: int) -> list[dict]:
        """单源某类窗口：每页 = 该类下全部叶子同页合并去重（首页约数百条）。

        顺序取合并大页直到攒够 offset+limit；容忍慢源偶发的整页空（重试到
        连续 3 个空页才认为到底），避免一次抖动就把分页永久截断。

        P1-17：按 DEEP_FETCH_CONCURRENCY 分批并发取页，批内按页号顺序
        合并；任一页失败只记该页为空，不丢同批其它页。
        """
        generation = self._cache_generation
        out: list[dict] = []
        seen: set[str] = set()
        pg = 1
        empty_streak = 0
        while len(out) < offset + limit and pg <= MAX_PAGES and empty_streak < 3:
            batch = list(range(pg, min(pg + DEEP_FETCH_CONCURRENCY,
                                       MAX_PAGES + 1)))
            pages = await self._fetch_pages(scope, cat, batch)
            if generation != self._cache_generation:
                return []
            stopped = False
            for pg_i, rows in pages:
                added = await self._append_unique_async(rows, out, seen)
                if added:
                    empty_streak = 0
                else:
                    empty_streak += 1
                pg = pg_i + 1
                if len(out) >= offset + limit or empty_streak >= 3:
                    stopped = True
                    break
            if stopped:
                break
        merged = await self._merge_standalone_duplicates_async(out)
        return merged[offset:offset + limit]

    # --------------------------------------- 单源独立库：跨四类交错窗口
    def _standalone_detail_hook(self, scope: str, rows: list) -> None:
        """窗口条目后台补 detail（vod_play_url/选集），不阻塞首屏。"""
        try:
            src = self._source_by_id(scope)
            if src and rows:
                providers.schedule_detail_prefetch(src, rows)
        except (AttributeError, TypeError, ValueError, RuntimeError):
            _log.debug("standalone detail hook failed", exc_info=True)

    def _standalone_snapshot_restore(self, scope: str,
                                     cats: list) -> dict | None:
        """重启恢复 CMS 独立库交错流快照（进程内只读一次盘）。

        分类集合与当前路由不一致时不恢复（源分类变了，旧流会串类）；
        损坏/版本不符由 standalone_snapshot 层降级为空。
        """
        if scope in self._forgotten_sources:
            return None  # 已删源快照不复活
        streams = getattr(self, "_standalone_snapshot_streams", None)
        if streams is not None and getattr(
                self, "_standalone_snapshot_generation", None) \
                != self._cache_generation:
            # reset() 后旧快照作废（清缓存语义），本进程不再恢复。
            streams = {}
            self._standalone_snapshot_streams = streams
            self._standalone_snapshot_generation = \
                self._cache_generation
        if streams is None:
            try:
                import standalone_snapshot as _snap
                streams = _snap.load_streams()
            except (ImportError, OSError, ValueError, RuntimeError):
                _log.debug("standalone snapshot restore failed",
                           exc_info=True)
                streams = {}
            self._standalone_snapshot_streams = streams
            self._standalone_snapshot_generation = \
                self._cache_generation
        stream = streams.get(f"cms:{scope}")
        if not isinstance(stream, dict) \
                or stream.get("kind") != "cms-merged":
            return None
        saved_cats = tuple(str(c.get("id") or "")
                            for c in stream.get("cats") or []
                            if isinstance(c, dict))
        if saved_cats != tuple(cats):
            return None
        merged = [b for b in stream.get("titles") or []
                  if isinstance(b, dict) and b.get("title")]
        if not merged:
            return None
        return {"merged": merged,
                "total": int(stream.get("total") or len(merged)),
                "cats": tuple(cats), "updated": self._updated,
                "built_at": time.time(), "restored": True}

    def _standalone_snapshot_save(self, scope: str, cats: list,
                                  merged: list, total: int) -> None:
        """交错流落盘（合并调度在 providers 同款 3 秒防抖之外，
        这里直接排一个延迟任务，连续翻页只写一次）。"""
        if getattr(self, "_standalone_snapshot_pending", False):
            return
        self._standalone_snapshot_pending = True
        _generation = self._cache_generation
        payload = {
            f"cms:{scope}": {
                "kind": "cms-merged", "source_id": scope,
                "titles": list(merged[:220]),
                "cats": [{"id": c, "name": c, "page": 1,
                          "done": False} for c in cats],
                "exhausted": False, "total": int(total or 0),
                "saved_at": time.time(),
            }}

        async def _write():
            try:
                await asyncio.sleep(3.0)
                if _generation != self._cache_generation:
                    return
                import standalone_snapshot as _snap
                await asyncio.to_thread(_snap.save_streams, payload)
            except asyncio.CancelledError:
                raise
            except (ImportError, OSError, ValueError, RuntimeError):
                _log.debug("standalone snapshot save failed",
                           exc_info=True)
            finally:
                self._standalone_snapshot_pending = False

        try:
            asyncio.get_running_loop().create_task(
                _write(), name="standalone-snapshot-save")
        except RuntimeError:
            _log.debug("standalone snapshot save without loop")
            self._standalone_snapshot_pending = False

    async def _build_standalone_merged(self, scope: str, cats: list,
                                       end: int, generation: int):
        """交错流构建本体（前台构建与快照后台重建共用）。

        取数纪律（冻结根因①）：每类只取配额
        ceil(end/类数)+余量（余量=max(4, 配额/4)），类并发封顶
        _STANDALONE_CAT_CONCURRENCY；旧版每类取满 end 且全类
        并发，16 类过取 16 倍。去重/空类使 merged 不足 end 时，
        只对返回满配额（未耗尽）的类扩额补取，扩额走页缓存
        不重复打源站；全部耗尽或配额达 end 即停，merged 语义
        与旧版一致（交错顺序/去重不变，只是少取用不上的尾部）。
        """
        n = max(1, len(cats))
        quota = -(-end // n)
        quota += max(4, quota // 4)
        quota = min(quota, end)
        sem = asyncio.Semaphore(_STANDALONE_CAT_CONCURRENCY)
        per: list[list[dict]] = [[] for _ in cats]
        fetched_ok: list[bool] = [False] * len(cats)

        async def _fetch_cat(idx: int, want: int) -> None:
            async with sem:
                try:
                    rows = await self._source_cat_window(
                        scope, cats[idx], 0, want)
                except (httpx.HTTPError, TimeoutError, OSError,
                        ValueError, TypeError, RuntimeError):
                    _log.debug("standalone cat window failed: %s %s",
                               scope, cats[idx], exc_info=True)
                    return
            if isinstance(rows, list):
                per[idx] = rows
                fetched_ok[idx] = True

        async def _merge_now() -> list[dict]:
            merged: list[dict] = []
            seen: set[str] = set()
            maxlen = max((len(x) for x in per), default=0)
            interleaved = [arr[i] for i in range(maxlen)
                           for arr in per if i < len(arr)]
            await self._append_unique_async(interleaved, merged, seen)
            return await self._merge_standalone_duplicates_async(merged)

        await asyncio.gather(
            *[_fetch_cat(i, quota) for i in range(len(cats))])
        merged = await _merge_now()
        while len(merged) < end and quota < end:
            # 未耗尽类 = 返回满配额；扩额翻倍补取，耗尽类不重打。
            live = [i for i in range(len(cats))
                    if fetched_ok[i] and len(per[i]) >= quota]
            if not live:
                break
            quota = min(end, max(quota + 1, quota * 2))
            await asyncio.gather(*[_fetch_cat(i, quota) for i in live])
            merged = await _merge_now()
        total = sum(self.total(c, scope)
                    for c, ok in zip(cats, fetched_ok) if ok)
        with self._lock:
            if generation != self._cache_generation or \
                    scope in self._forgotten_sources:
                return [], 0
            cached_merged = merged[:_STANDALONE_MERGED_MAX]
            self._standalone_cache[scope] = {
                "merged": cached_merged, "total": total,
                "cats": tuple(cats), "updated": self._updated,
                "built_at": time.time()}
        if merged:
            self._standalone_snapshot_save(scope, cats, merged, total)
        return merged, total

    async def standalone_window(self, scope: str, offset: int,
                                limit: int) -> tuple[list[dict], int]:
        """单源独立库：把该源的电影/剧/动漫/综艺按轮次交错成一条“最近更新”流。

        返回 (brief 列表, 估算 total)。四类各取 offset..offset+limit 的窗，
        再按排名轮次合并去重，最后按全局 offset 切片。

        内存工人 3：交错 merged 结果按 scope 缓存。同一浏览会话内翻页
        （offset 增大、但仍在已缓存 merged 覆盖范围内）直接切片返回，
        不再每次从 0 重建 O(offset) 合并、重复调 _source_cat_window。
        失效：TTL 60s、路由刷新（_updated 变化）、分类集合变化、reset()；
        请求超出已缓存 merged 长度时按新 end 重建一次并更新缓存。
        合并顺序/去重逻辑与旧版完全一致，只是不重复算。

        缓存预取主线：重启后内存缓存为空时先直读落盘快照出墙、
        后台重建刷新；窗口条目后台补 detail（不阻塞首屏）。
        """
        if scope in blocked_source_ids():
            return [], 0  # 停用/失效插件独立库不显示影片
        src = self._source_by_id(scope)
        pool = list(dict.fromkeys(CATS + list(WELFARE_CATS))) if (_welfare_on() and src and src.get("adult")) else CATS
        cats = [c for c in pool if self.available(c, scope)]
        if not cats:
            return [], 0
        offset = max(0, int(offset))
        limit = max(1, int(limit))
        end = offset + limit
        try:
            import detail_prefetch as _dp
            _dp.note_foreground()
        except (ImportError, AttributeError):
            _log.debug("detail prefetch foreground note failed",
                       exc_info=True)
        with self._lock:
            entry = self._standalone_cache.get(scope)
            updated = self._updated
            generation = self._cache_generation
        if (entry is not None
                and entry.get("cats") == tuple(cats)
                and entry.get("updated") == updated
                and time.time() - entry.get("built_at", 0) < STANDALONE_MERGED_TTL
                and len(entry.get("merged") or []) >= end):
            rows = list(entry["merged"][offset:end])
            self._standalone_detail_hook(scope, rows)
            return rows, entry["total"]
        if entry is None:
            restored = self._standalone_snapshot_restore(scope, cats)
            if restored is not None \
                    and len(restored["merged"]) >= end:
                with self._lock:
                    self._standalone_cache[scope] = restored
                # 后台重建刷新（单飞经 _standalone_inflight，
                # 与前台构建同登记表，不叠加深翻）。
                self._schedule_standalone_rebuild(
                    scope, cats, max(end, 72), generation)
                rows = list(restored["merged"][offset:end])
                self._standalone_detail_hook(scope, rows)
                return rows, restored["total"]
        with self._lock:
            inflight = self._standalone_inflight.get(scope)
            if inflight is None:
                inflight = asyncio.get_running_loop().create_future()
                inflight.add_done_callback(
                    lambda f: None if f.cancelled() else f.exception())
                self._standalone_inflight[scope] = inflight
                owner = True
            else:
                owner = False
        if not owner:
            merged, total = await asyncio.shield(inflight)
            rows = list(merged[offset:offset + limit])
            self._standalone_detail_hook(scope, rows)
            return rows, total
        try:
            merged, total = await self._build_standalone_merged(
                scope, cats, end, generation)
            with self._lock:
                if not inflight.done():
                    inflight.set_result((merged, total))
            rows = list(merged[offset:offset + limit])
            self._standalone_detail_hook(scope, rows)
            return rows, total
        except BaseException as exc:
            with self._lock:
                if not inflight.done():
                    inflight.set_exception(exc)
            raise
        finally:
            with self._lock:
                if self._standalone_inflight.get(scope) is inflight:
                    self._standalone_inflight.pop(scope, None)

    def _schedule_standalone_rebuild(self, scope: str, cats: list,
                                     end: int, generation: int) -> None:
        """快照直读后的后台重建：登记进 _standalone_inflight 单飞。"""
        with self._lock:
            if scope in self._standalone_inflight:
                return
            inflight = asyncio.get_running_loop().create_future()
            inflight.add_done_callback(
                lambda f: None if f.cancelled() else f.exception())
            self._standalone_inflight[scope] = inflight

        async def _run():
            try:
                merged, total = await self._build_standalone_merged(
                    scope, cats, end, generation)
                if not inflight.done():
                    inflight.set_result((merged, total))
            except asyncio.CancelledError:
                if not inflight.done():
                    inflight.cancel()
                raise
            except (OSError, RuntimeError, ValueError, TypeError,
                    TimeoutError):
                _log.debug("standalone snapshot rebuild failed: %s",
                           scope, exc_info=True)
                if not inflight.done():
                    inflight.set_result(([], 0))
            finally:
                with self._lock:
                    if self._standalone_inflight.get(scope) is inflight:
                        self._standalone_inflight.pop(scope, None)

        asyncio.get_running_loop().create_task(
            _run(), name="standalone-snapshot-rebuild")

    async def standalone_window_cat(self, scope: str, cat,
                                    offset: int, limit: int
                                    ) -> tuple[list[dict], int]:
        """按大类取单源独立库窗口（indie/URL 导入预留接口）。

        cat 为 catalog 大类名（movie/tv/anime/.../福利类）；
        None/"" 等价 standalone_window 整库交错流。返回
        (brief 列表, 估算 total)，窗口条目同样后台补 detail。
        """
        offset = max(0, int(offset))
        limit = max(1, int(limit))
        if not cat:
            return await self.standalone_window(scope, offset, limit)
        cat = str(cat)
        if isinstance(cat, str) and SUBCAT_SEP in cat:
            return [], 0
        if scope in blocked_source_ids():
            return [], 0  # 停用/失效插件独立库不显示影片
        if not self.available(cat, scope):
            return [], 0
        rows = await self._source_cat_window(scope, cat, offset, limit)
        self._standalone_detail_hook(scope, rows)
        return rows, self.total(cat, scope)


    async def ensure_source_routes(self, source: dict) -> bool:
        """单源快速建路由：新源（如红果）不必等全量重探 154 个源。

        只拉该源分类表，按叶子直接建独立库路由（与 routes_for_scope
        单源分支同语义：不依赖探测成功，页数 MAX_PAGES 兜底）。
        """
        sid = str(source.get("id") or "")
        if not sid or features.hongguo_source_blocked(source) \
                or _is_non_cms_source(source):
            return False
        if self.standalone_available(sid):
            return True
        async with netutil.async_client(timeout=HTTP_TIMEOUT) as client:
            await self._load_source_classes(client, source)
        cats = list(dict.fromkeys(
            CATS + (list(WELFARE_CATS) if _welfare_on() else [])))
        with self._lock:
            for cat in cats:
                rs = [{"source_id": sid, "type_id": cl["type_id"],
                       "type_name": cl["type_name"], "pagecount": 40}
                      for cl in self._classes.get(sid, [])
                      if cl.get("cat") == cat]
                if rs:
                    self._routes[self._scope_key(sid, cat)] = rs
        return self.standalone_available(sid)

    def standalone_available(self, scope: str) -> bool:
        src = self._source_by_id(scope)
        pool = list(dict.fromkeys(CATS + list(WELFARE_CATS))) if (_welfare_on() and src and src.get("adult")) else CATS
        return any(self.available(c, scope) for c in pool)


