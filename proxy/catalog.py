#!/usr/bin/env python3
"""海量分类片库（方案 C）：直接按资源站苹果 CMS 分类深翻。

与豆瓣“热榜”（charts.py，精选 ~160 部、点击才搜源）不同，这里面向“无限浏览”：
- 启动/定时拉取各资源站的分类表 ac=list，把所有子分类按名称归并为
  movie / tv / anime / variety 四个标准大类；
- 每个大类选一个“规范源”（可深翻、页数多、稳定），浏览时按页直连
  ac=detail&t=<子类id>&pg=N，每页 20 条且自带播放地址，点开即可播，无需再搜索；
- 页级短 TTL 内存缓存 + 单 flight；规范源某页失败自动回退到备选源；
- 条目 guid 绑定 (源, vod_id)，brief 入库后复用既有详情/选集/播放/续播链。
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import tempfile
import threading
import time
from typing import Any
from pathlib import Path

import httpx

import fastjson
import features
import netutil
import providers
from store import make_guid

from catalog_dense import (_PAGE_CACHE_MAX, DenseWindowMixin,
                           _source_snapshot, blocked_source_ids,
                           count_visible_briefs, filter_blocked_briefs,
                           take_visible_briefs)
from catalog_routes import (CATALOG_SCHEMA_VERSION, CLASS_REFRESH,
                            DEEP_FETCH_CONCURRENCY, DENSE_STATE, EMPTY_TTL,
                            MAX_PAGES, PAGE_TTL, PROBE_CONCURRENCY,
                            REFRESH_CLASS_LIST_TIMEOUT, REFRESH_DERIVED_TIMEOUT,
                            REFRESH_FULL_WAIT_TIMEOUT, REFRESH_PROBE_TIMEOUT,
                            REFRESH_RESCUE_LEAF_TIMEOUT, REFRESH_RESCUE_TIMEOUT,
                            REFRESH_TOTAL_BUDGET, REFRESH_WAIT_TIMEOUT,
                            ROUTE_STATE, ROUTE_STATE_TTL, STANDALONE_MERGED_TTL,
                            RouteRefreshMixin, _STANDALONE_MERGED_MAX,
                            _gather_partial, _log_background_task)
from catalog_defs import (HTTP_TIMEOUT, PAGE_SIZE,
    CATALOG_GUIDS,
    REMOVED_CATALOG_GUIDS,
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

try:
    from fnlog import get_logger
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("catalog")


def _monotonic() -> float:
    """页缓存 TTL 用单调钟：墙钟可能被 NTP 回拨，单调钟不受影响。
    只用于内存缓存时间戳；落盘的 _updated/built_at 仍用墙钟。"""
    return time.monotonic()


# 缓存上限（memory-caches 批）：淘汰的都是可再生的分页/去重派生内容，
# 删后下次浏览重新翻页，不动用户数据。
_DENSE_TOTAL_MAX = 50000  # dense 去重列表全作用域总条数（10 作用域 × 5000；
# 实测 10 大类 × 5000 条重 brief 时 _dense 13.7MB + _seen_guids 9.2MB，
# 5 万条总量约 23MB 级，可控）
_DENSE_PER_SCOPE_MAX = 5000  # 单作用域上限（P1-C8）：仅聚合作用域活跃时
# 单作用域可达约 10 万条，总量上限形同虚设；单作用域超限即按类淘汰。


def _mem_cap(key: str, fallback: int) -> int:
    """小内存档位收紧上限（memguard）；normal 档与历史值一致。"""
    try:
        import memguard
        val = int(memguard.budget(key, fallback))
        return min(fallback, val) if val > 0 else fallback
    except (ImportError, TypeError, ValueError):
        _log.debug("catalog mem cap failed", exc_info=True)
        return fallback


class Catalog(RouteRefreshMixin, DenseWindowMixin):
    def __init__(self):
        self._lock = threading.RLock()
        # source_id -> [ {type_id, type_name, type_pid, cat} ]
        self._classes: dict[str, list[dict]] = {}
        # "scope:cat" -> [ {source_id, type_id, type_name, pagecount?} ]（首选在最前）
        # scope 为 AGG_SCOPE（跨源聚合）或某个 source_id（单源独立媒体库）。
        self._routes: dict[str, list[dict]] = {}
        self._updated = 0.0
        self._refreshing = False
        # 建库 owner 任务：调用方 shield 等它，等待超时/取消不取消 owner。
        self._refresh_task: asyncio.Task | None = None
        # key = (scope, cat, page)
        self._page_cache: dict[tuple, tuple[float, list[dict]]] = {}
        self._inflight: dict[tuple, asyncio.Future] = {}
        # "scope:cat" -> 去重缓冲（资源站分页会重复个别 vod）
        self._seen_guids: dict[str, set[str]] = {}
        self._dense: dict[str, list[dict]] = {}
        # scope_key -> (dense 长度, TitleIndex)：dense 只追加，长度即版本
        self._dense_index: dict[str, tuple[int, object]] = {}
        # "scope:cat" -> 内容键去重集合（P1-C8）：_append_unique 原先每次
        # 重建全量去重集合（O(n) 每页），现增量维护；与 _seen_guids 同步清理。
        self._dense_content: dict[str, set] = {}
        self._scanned_page: dict[str, int] = {}
        self._dense_count: dict[str, int] = {}
        # "scope:cat" -> get_window 单飞锁（见 get_window 的 _window_lock）
        self._window_locks: dict[str, asyncio.Lock] = {}
        # (sid, cat) -> [备用叶子 route...]（首选分类探测失败时 rescue 得到）
        self._fallbacks: dict[tuple[str, str], list[dict]] = {}
        # 内存工人 3：单源独立库交错 merged 缓存。
        # scope -> {merged, total, cats, updated, built_at}；失效见
        # standalone_window（TTL / 路由刷新 / reset）。
        self._standalone_cache: dict[str, dict] = {}
        self._standalone_inflight: dict[str, asyncio.Future] = {}
        self._standalone_warm_tasks: dict[str, asyncio.Task] = {}
        # 修 bug「打开影视卡死崩溃-建库后独立库预热无界并发」：
        # warm_standalone 原先每作用域 gather 全部类、多作用域并行，
        # 建库一完成就几十路 get_page 叠加抢事件循环/sidecar。
        self._standalone_warm_sem = None
        self._standalone_warm_sem_loop = None
        self._task_registrar = None
        self._cache_generation = 0
        self._route_state_loaded = False
        self._route_state_signature: str | None = None
        self._cms_signature: str | None = None
        self._route_state_sequence = 0
        self._route_state_lock = threading.Lock()
        # (scope, cat, 子类归一化名) -> 该子类在源站的实际页数（首次翻页后回填，
        # 供 total() 给出可滚动的真实上界；未回填前按 MAX_PAGES 兜底）。
        self._subcat_pc: dict[tuple[str, str, str], int] = {}
        # 合成路由插件分类表缓存：source_id -> (ts, [category_id...])，
        # home 返回 categories 后供 category 深翻复用，不必每页先 home。
        self._idj_categories: dict[str, tuple[float, list[str]]] = {}
        # 已删除源墓碑：forget_source 后在飞独立库/分类构建不回写
        # 缓存防复活；源重新出现在 refresh_routes 入参时解除。
        self._forgotten_sources: set[str] = set()
        # 载入慢优化缓存（指纹+短 TTL，见 total/routes_stale/
        # _routes_for）：routes_stale 每页全扫分类表、total 逐类
        # 扫 dense/合成源，周期性 lag 的主要来源。
        self._synthetic_cache: tuple | None = None
        self._total_cache: dict[tuple, tuple] = {}
        self._routes_stale_cache: tuple | None = None
        # 快照回填必须在 _dense/_dense_count/_seen_guids/_scanned_page 初始化之后。
        self._load_dense()

    # 移植上游 v0.2.54（缓存管理）：清空海量库分类路由/分页/聚合缓冲
    # （管理页一键清缓存），下次浏览海量库时重新探测分类并深翻。
    # fork 适配：上游无 _fallbacks 字段，这里一并清空，避免残留备用路由
    # 与已清空的路由表不一致。
    def reset(self) -> None:
        with self._lock:
            self._classes.clear()
            self._routes.clear()
            self._updated = 0.0
            self._page_cache.clear()
            self._inflight.clear()
            self._seen_guids.clear()
            self._dense.clear()
            self._dense_index.clear()
            self._dense_content.clear()
            self._scanned_page.clear()
            self._dense_count.clear()
            self._window_locks.clear()
            self._fallbacks.clear()
            self._subcat_pc.clear()
            self._idj_categories.clear()
            self._standalone_cache.clear()
            self._guid_index = None
            self._guid_index_fp = None
            self._forgotten_sources.clear()
            self._synthetic_cache = None
            self._total_cache.clear()
            self._routes_stale_cache = None
            for task in self._standalone_warm_tasks.values():
                task.cancel()
            self._standalone_warm_tasks.clear()
            for fut in self._standalone_inflight.values():
                if not fut.done():
                    fut.cancel()
            self._standalone_inflight.clear()
            self._route_state_loaded = False
            self._route_state_signature = None
            self._cms_signature = None
            self._route_state_sequence += 1
            self._cache_generation += 1
        try:
            from catalog_routes import clear_dead_source_cooldown
            clear_dead_source_cooldown()
        except Exception:
            _log.debug("catalog reset dead cooldown clear failed",
                       exc_info=True)
        # Serialize deletion with an in-progress atomic snapshot write. Acquiring
        # this lock after releasing _lock avoids holding the catalog lock on I/O.
        with self._route_state_lock:
            try:
                ROUTE_STATE.unlink()
            except FileNotFoundError:
                pass
            except OSError:
                _log.debug("catalog route state remove failed", exc_info=True)
        try:
            self._dense_path_obj().unlink()
        except FileNotFoundError:
            pass
        except OSError:
            _log.debug("catalog dense state remove failed", exc_info=True)

    def forget_source(self, source_id: str) -> int:
        """删除源后同步清独立库合并缓存/插件分类表/预热任务。

        修 bug「idj健康检查失败插件残留难管理」：config 行删掉后
        standalone merged 缓存与分类表仍残留，计数/翻页可能读到
        旧数据。墓碑防在飞构建回写；路由刷新由调用方调度，
        refresh_routes 见到源重新出现时解除墓碑。
        """
        sid = str(source_id or "")
        if not sid:
            return 0
        n = 0
        with self._lock:
            self._forgotten_sources.add(sid)
            if self._idj_categories.pop(sid, None) is not None:
                n += 1
            if self._standalone_cache.pop(sid, None) is not None:
                n += 1
            task = self._standalone_warm_tasks.pop(sid, None)
            if task is not None and not task.done():
                task.cancel()
                n += 1
        return n

    @staticmethod
    def _scope_key(scope: str, cat: str) -> str:
        return f"{scope}:{cat}"

    def _routes_for(self, scope: str, cat: str) -> list[dict]:
        """某作用域某类当前路由。ai_adult 聚合额外动态合并合成路由：
        启停/删除/健康冷却到期立即反映，不等下轮全量重建；落盘的
        旧合成路由只作 probe partial 保留底稿，入选以动态判定为准。"""
        with self._lock:
            stored = list(self._routes.get(self._scope_key(scope, cat)) or [])
        if scope != AGG_SCOPE or cat != AI_ADULT_CAT:
            return stored
        cms = [r for r in stored if r.get("kind") != "idj"]
        return _merge_ai_adult_routes(cms, self._synthetic_routes_cached())

    def _synthetic_routes_cached(self) -> list[dict]:
        """ai_adult 合成路由短缓存：原每调 all_sources 全拷贝 +
        健康表拷贝扫描，total/pagecount/status/取页逐次付费。
        config revision 入键（启停/安装/删除立即失效），健康
        冷却到期靠 2s TTL 反映（动态入选延迟 ≤2s，口径不变）。
        返回列表拷贝，防调用方改动污染缓存。"""
        rev = None
        raw_sources = None
        try:
            from config import config as _cfg
            maybe_reload = getattr(_cfg, "maybe_reload", None)
            if callable(maybe_reload):
                maybe_reload()
            rev = getattr(_cfg, "revision", None)
            raw = getattr(_cfg, "_cfg", None)
            if isinstance(raw, dict):
                raw_sources = raw.get("sources")
        except (ImportError, AttributeError, RuntimeError, OSError):
            _log.debug("synthetic routes config failed", exc_info=True)
        now = _monotonic()
        cached = getattr(self, "_synthetic_cache", None)
        # sources 列表对象身份入键：原地替换 _cfg["sources"]
        # （不经 save、不 bump revision）同样立即失效。
        if cached is not None and cached[0] == rev \
                and cached[1] is raw_sources \
                and cached[2] == _welfare_on() and now < cached[3]:
            return list(cached[4])
        routes = ai_adult_synthetic_routes()
        self._synthetic_cache = (rev, raw_sources, _welfare_on(),
                                 now + 2.0, routes)
        return list(routes)

    @staticmethod
    def _ai_adult_est_total(routes: list[dict]) -> int:
        """ai_adult 聚合估算总数：CMS（显式页数或派生折算）+ 合成 est。

        合成每插件按深翻上限 12 页 × 20 估算，是上界估计而非实测
        条数；已物化 dense 更大时 total() 以物化量为准。"""
        explicit = [r for r in routes
                    if not r.get("derived") and r.get("kind") != "idj"]
        derived = [r for r in routes if r.get("derived")]
        synthetic = [r for r in routes if r.get("kind") == "idj"]
        if explicit:
            pc = int(explicit[0].get("pagecount") or 0)
            cms_est = (min(pc, MAX_PAGES) if pc > 0 else MAX_PAGES) * PAGE_SIZE
        elif derived:
            cms_est = int(derived[0].get("est_total") or 0)
        else:
            cms_est = 0
        return cms_est + sum(int(r.get("est_total") or 0)
                             for r in synthetic)

    def _enforce_dense_limits_locked(self, keep_sk: str | None = None) -> None:
        """dense 总量超限时整作用域淘汰最旧分类（keep_sk 除外：正在浏览的
        作用域不动）。按作用域整删，不动作用域内条目——dense 按全局偏移
        索引，删中间条目会错位 get_window 的偏移；删整作用域只会让该分类
        下次重新翻页。
        单作用域上限（P1-C8）：单个作用域独自超限时也淘汰——从队首删最旧
        条目（保留最近的 _DENSE_PER_SCOPE_MAX 条），偏移会整体前移，
        客户端下次翻页按新长度重算窗口；不淘汰则单作用域可达 10 万条，
        总量上限形同虚设。"""
        with self._lock:
            # P2：单作用域上限与总量上限都在循环外算一次——旧实现在每个
            # 作用域内都 import memguard 并重算 budget（每次都要走 tier()/
            # limit_mb() 与 os.environ 扫描），作用域多时是纯重复开销。
            # 单作用域上限随档位缩放（normal 与历史 5000 一致）；
            # 不取 _DENSE_TOTAL_MAX 作 fallback，避免与总量淘汰语义耦合。
            try:
                import memguard as _mg
                _per = min(_DENSE_PER_SCOPE_MAX,
                           max(500, int(_mg.budget(
                               "dense_items", _DENSE_TOTAL_MAX)) // 10))
            except (ImportError, TypeError, ValueError):
                _log.debug("dense per-scope cap failed", exc_info=True)
                _per = _DENSE_PER_SCOPE_MAX
            _total_cap = _mem_cap("dense_items", _DENSE_TOTAL_MAX)
            # 先按单作用域上限修剪（keep_sk 正在浏览，也修剪其最旧条目，
            # 但保留当前窗口之后的条目不被删——窗口外的旧条目才可删）。
            for sk in list(self._dense.keys()):
                dense = self._dense[sk]
                if len(dense) > _per:
                    excess = len(dense) - _per
                    dropped = dense[:excess]
                    del dense[:excess]
                    _seen = self._seen_guids.get(sk)
                    if _seen is not None:
                        for b in dropped:
                            if isinstance(b, dict) and b.get("guid"):
                                _seen.discard(b["guid"])
                    _content = self._dense_content.get(sk)
                    if _content is not None:
                        for b in dropped:
                            if isinstance(b, dict):
                                _k = self._content_key(b)
                                if _k is not None:
                                    _content.discard(_k)
                    self._dense_count[sk] = len(dense)
            total = sum(len(v) for v in self._dense.values())
            while total > _total_cap:
                victim = next((sk for sk in self._dense if sk != keep_sk),
                              None)
                if victim is None:
                    break
                total -= len(self._dense.pop(victim, []))
                self._seen_guids.pop(victim, None)
                self._scanned_page.pop(victim, None)
                self._dense_count.pop(victim, None)
                self._dense_content.pop(victim, None)

    def trim_memory(self, level: int = 1) -> dict:
        """memguard 回调：只裁可重建的页缓存/dense 作用域，不动路由。"""
        dropped_pages = 0
        with self._lock:
            cap = _mem_cap("page_items", _PAGE_CACHE_MAX)
            if level >= 2:
                cap = max(20, cap // 2)
            while len(self._page_cache) > cap:
                self._page_cache.pop(next(iter(self._page_cache)), None)
                dropped_pages += 1
        before = sum(len(v) for v in self._dense.values())
        self._enforce_dense_limits_locked()
        if level >= 2:
            # 激进档：dense 总量压到档位上限一半（整作用域淘汰最旧）。
            with self._lock:
                cap_total = _mem_cap("dense_items", _DENSE_TOTAL_MAX) // 2
                total = sum(len(v) for v in self._dense.values())
                while total > cap_total and len(self._dense) > 1:
                    victim = next(iter(self._dense))
                    total -= len(self._dense.pop(victim, []))
                    self._seen_guids.pop(victim, None)
                    self._scanned_page.pop(victim, None)
                    self._dense_count.pop(victim, None)
                    self._dense_content.pop(victim, None)
        after = sum(len(v) for v in self._dense.values())
        return {"pages": dropped_pages, "dense_dropped": before - after,
                "dense": after}

    def set_task_registrar(self, registrar) -> None:
        """Set optional application task registrar: registrar(coro, *, name)."""
        self._task_registrar = registrar

    def _create_background_task(self, coro, *, name: str) -> asyncio.Task:
        if self._task_registrar is not None:
            return self._task_registrar(coro, name=name)
        task = asyncio.create_task(coro, name=name)
        task.add_done_callback(_log_background_task)
        return task

    def standalone_scopes(self) -> list[str]:
        """当前需要独立成库的源 id（来源配置中的 standalone 标记）。"""
        try:
            # 红果已移除：存量红果源不进独立作用域（不建路由/不预热）；
            # idj/guoapp 红果插件（idj-hongguo）不受影响。
            # 走 revision 源快照索引（插入序=源表序），不再每调
            # all_sources 全拷贝；不可缓存时退回旧路径。
            blocked = blocked_source_ids()
            snap = _source_snapshot()
            if snap is not None:
                rows = snap[0].values()
            else:
                from config import config
                rows = config.all_sources()
            return [s["id"] for s in rows
                    if s.get("standalone") and s.get("enabled", True)
                    and s["id"] not in blocked
                    and not features.hongguo_source_blocked(s)]
        except Exception:
            _log.debug("standalone_scopes failed", exc_info=True)
            return []

    def _source_by_id(self, sid: str) -> dict | None:
        # revision 源 id 索引 O(1) 查找：原每探测/每页 all_sources
        # 全拷贝 + 线性找，源数百时探测轮次里重复付费数百次。
        # 返回拷贝防调用方改动污染索引；不可缓存（无 revision
        # 替身）退回旧线性路径保正确。
        try:
            snap = _source_snapshot()
            if snap is not None:
                row = snap[0].get(sid)
                return dict(row) if row is not None else None
            from config import config
            return next((s for s in config.all_sources() if s["id"] == sid), None)
        except Exception:
            _log.debug("_source_by_id failed: sid=%s", sid, exc_info=True)
            return None

    def cat_for_source_type(self, source_id: str, type_id) -> str | None:
        """(source_id, type_id) → 该源分类路由的 cat；路由未加载/无匹配返回 None。

        供聚合搜索 brief 补 ``catalog_route`` 用：搜索返回的 vod 自带
        type_id，与建库时抓到的分类表（``_classes``）同一 id 空间；
        cat 由建库时的 ``classify_source_class`` 定，与分类库路由一致。
        """
        if not source_id or type_id is None or str(type_id) == "":
            return None
        tid = str(type_id)
        with self._lock:
            for cl in self._classes.get(source_id, []) or []:
                if str(cl.get("type_id")) == tid:
                    cat = cl.get("cat") or None
                    # 电视直播模块已切除：存量 live 路由不补 catalog_route。
                    return None if cat == "live" else cat
        return None

    def status(self) -> dict[str, Any]:
        with self._lock:
            cats = list(CATALOG_CATEGORIES)
            if _welfare_on():
                cats.extend((cat, catalog_title(cat), catalog_mdb(cat))
                            for cat in WELFARE_CATS)

            def _cat_status(cat: str) -> dict[str, Any]:
                routes = self._routes_for(AGG_SCOPE, cat)
                first = routes[0] if routes else {}
                if cat == AI_ADULT_CAT:
                    # 状态页数按 total 同口径折算（显式/派生/合成
                    # est 求和），不拿派生候选整类页数充数。
                    est = self._ai_adult_est_total(routes)
                    pc = -(-est // PAGE_SIZE) if est > 0 else 0
                else:
                    pc = min(int(first.get("pagecount") or 0), MAX_PAGES)
                return {"routes": len(routes),
                        "source": first.get("source_id", ""),
                        "type_name": first.get("type_name", ""),
                        "pagecount": pc}

            return {
                "updated_at": int(self._updated),
                "categories": {cat: _cat_status(cat)
                               for cat, _, _ in dict.fromkeys(cats)},
            }

    def state_matches(self, sources: list[dict]) -> bool:
        """内存路由是否已按 ``sources`` 当前配置建立（配置/福利开关签名一致）。

        供管理页在“开关切换撞上一次并发刷新”时判断是否需要补跑。
        """
        try:
            sig = self._route_signature(sources)
        except Exception:  # noqa: BLE001
            _log.debug("state_matches signature failed", exc_info=True)
            return False
        with self._lock:
            return self._route_state_signature == sig

    def _uhd_fallback_routes(self, scope: str) -> list[dict]:
        """4K 回退路由：源没有“4K”分类名时，借电影分类的路由翻页，
        再由 _briefs_from_vods 按片名画质信号过滤出真 4K。"""
        with self._lock:
            return list(self._routes.get(self._scope_key(scope, "movie")) or [])

    def subgenres(self, cat: str, scope: str = AGG_SCOPE,
                  limit: int = 12) -> list[str]:
        """某大类下的二级子类名（各源分类表叶子按名字归并），供二级库卡。

        纯本地、零网络：只读已加载的分类表 ``_classes``。名字按“覆盖源数”
        降序、再按 _GENRE_ORDER 的常用顺序排，最多 limit 个。没有子类
        （如派生 4K 库）返回 []，调用方据此不注入二级卡片。
        """
        base, _genre = _split_subcat(cat)
        with self._lock:
            sids = (list(self._classes.keys()) if scope == AGG_SCOPE
                    else [scope])
            counts: dict[str, int] = {}
            names: dict[str, str] = {}
            for sid in sids:
                seen: set[str] = set()
                for cl in self._classes.get(sid) or []:
                    if cl.get("cat") != base:
                        continue
                    name = str(cl.get("type_name") or "").strip()
                    gk = _genre_key(name)
                    if not name or not gk or gk in seen:
                        continue
                    seen.add(gk)
                    counts[gk] = counts.get(gk, 0) + 1
                    names.setdefault(gk, name)
        # 只保留“像子类”的名字：2~6 字，且不是大类自身的名字/别名。
        skip = {_genre_key(catalog_title(base)), _genre_key(base)} | _GENERIC_GENRES
        items = [(gk, nm) for gk, nm in names.items()
                 if 2 <= len(gk) <= 6 and gk not in skip]
        if not items:
            return []

        def _rank(item: tuple[str, str]) -> tuple[int, int, str]:
            gk = item[0]
            pos = next((i for i, k in enumerate(_GENRE_ORDER) if k in gk),
                       len(_GENRE_ORDER))
            return (pos, -counts.get(gk, 0), gk)

        items.sort(key=_rank)
        return [nm for _gk, nm in items[:max(1, int(limit))]]

    def _subcat_routes(self, scope: str, cat: str, genre: str) -> list[dict]:
        """子类路由：从分类表叶子直接构造，聚合作用域每源取一条。

        不走 ``_routes``（那里每个 (源,大类) 只留探测到的代表叶子），
        否则大部分子类会“查无路由”。页数优先用探测结果，未知按 0，
        由 _load_page 首次抓取时回填（见 _subcat_pc）。
        """
        gk = _genre_key(genre)
        if not gk:
            return []
        out: list[dict] = []
        with self._lock:
            sids = (list(self._classes.keys()) if scope == AGG_SCOPE
                    else [scope])
            probed: dict[tuple[str, str], int] = {}
            for r in self._routes.get(self._scope_key(scope, cat)) or []:
                probed[(str(r.get("source_id")), str(r.get("type_id")))] = \
                    int(r.get("pagecount") or 0)
            for sid in sids:
                best = None
                for cl in self._classes.get(sid) or []:
                    if cl.get("cat") != cat:
                        continue
                    if _genre_key(str(cl.get("type_name") or "")) != gk:
                        continue
                    pc = probed.get((sid, str(cl.get("type_id"))), 0)
                    if best is None or pc > best["pagecount"]:
                        best = {"source_id": sid, "type_id": cl["type_id"],
                                "type_name": cl["type_name"],
                                "pagecount": pc}
                if best is not None:
                    out.append(best)
        out.sort(key=lambda r: -int(r.get("pagecount") or 0))
        return out

    def available(self, cat: str, scope: str = AGG_SCOPE) -> bool:
        base, genre = _split_subcat(cat)
        if genre:
            return bool(self._subcat_routes(scope, base, genre))
        if self._routes_for(scope, cat):
            return True
        with self._lock:
            # 4K：没有 4K 分类名、但有电影路由时也可派生；或已从浏览中抄到 4K 片。
            if cat == "uhd":
                if self._routes.get(self._scope_key(scope, "movie")):
                    return True
                return bool(self._dense.get(self._scope_key(scope, "uhd")))
            # ai_adult 降级：probe 超时把路由暂时清空时，
            # 已物化 dense 仍可打开出缓存首屏（福利开关仍由 app 层门控）。
            if cat == AI_ADULT_CAT:
                return bool(self._dense.get(
                    self._scope_key(scope, AI_ADULT_CAT)))
            return False

    def find_brief_by_guid(self, guid: str) -> dict | None:
        """纯本地、零网络：在已缓存的密集列表/分页里按 guid 反查目录片 brief。

        供二级线路墙对“海量库冷片”（非 chart、尚未 remember 进 store）按需
        落库使用；找不到返回 None（调用方再走搜索绑定或返回空）。
        _page_cache 同时兼容早期 (ts, briefs) 与当前 (ts, briefs, ttl) 记录。
        """
        if not guid:
            return None
        # guid 索引缓存（冻结根因⑦）：旧版每次全扫 dense+page_cache
        # （5 万条级、锁内拷贝全部列表），二级线路墙/榜单绑定
        # 连发时反复占 loop。现按池指纹（每池长度/对象身份/首尾
        # guid，O(池数)）失效重建 guid→brief 索引，命中/未命中
        # 均 O(1)；指纹看不见的同长替换靠 5s TTL 兜底。索引
        # 重建在锁外做，锁内只取列表引用快照与指纹。
        now = _monotonic()
        with self._lock:
            dense_items = list(self._dense.items())
            page_items = list(self._page_cache.items())
            generation = getattr(self, "_cache_generation", 0)
            index = getattr(self, "_guid_index", None)
            index_fp = getattr(self, "_guid_index_fp", None)
            index_at = getattr(self, "_guid_index_at", 0.0)
        def _pool_fp(items, is_page):
            out = []
            for k, v in items:
                rows = v[1] if is_page else v
                out.append((str(k), len(rows), id(rows),
                            rows[0].get("guid") if rows else "",
                            rows[-1].get("guid") if rows else ""))
            return tuple(out)
        fp = (generation, _pool_fp(dense_items, False),
              _pool_fp(page_items, True))
        if index is not None and index_fp == fp and now - index_at < 5.0:
            return index.get(guid)
        pools = [list(v) for _k, v in dense_items]
        pools += [list(e[1]) for _k, e in page_items]
        fresh: dict[str, dict] = {}
        for briefs in pools:
            for b in briefs:
                g = b.get("guid")
                if g and g not in fresh:
                    fresh[g] = b
        if len(fresh) <= 150000:
            with self._lock:
                self._guid_index = fresh
                self._guid_index_fp = fp
                self._guid_index_at = now
        return fresh.get(guid)

    def _count_fingerprint(self, cat: str, scope: str) -> tuple:
        """total/pagecount 缓存指纹（O(1)，ai_adult O(路由数)）。

        路由列表对象身份+长度+首/尾路由页数（ai_adult 全部路由
        页数/est，est 求和口径需要）、dense 对象身份+长度、
        子类回填页数、福利开关、ai_adult 合成入选源序、uhd/
        ai_adult 的 blocked 集合（dense_count 口径）。任一变化
        立即失效；指纹看不见的原地改动（brief 换源等）靠 2s
        TTL 兜底反映。
        """
        base, genre = _split_subcat(cat)
        sk = self._scope_key(scope, cat)
        with self._lock:
            routes = self._routes.get(sk)
            movie = self._routes.get(self._scope_key(scope, "movie"))
            dense = self._dense.get(sk)
            subcat_pc = self._subcat_pc.get(
                (scope, base, _genre_key(genre))) if genre else None
        def _route_sig(rs):
            if not rs:
                return None
            first, last = rs[0], rs[-1]
            return (id(rs), len(rs),
                    first.get("source_id"), first.get("pagecount"),
                    first.get("est_total"), bool(first.get("derived")),
                    last.get("source_id"), last.get("pagecount"))
        ai_sig = None
        synthetic_sig = None
        if cat == AI_ADULT_CAT and not genre:
            if routes:
                ai_sig = tuple(
                    (r.get("source_id"), r.get("pagecount"),
                     r.get("est_total"), bool(r.get("derived")),
                     r.get("kind")) for r in routes)
            if scope == AGG_SCOPE:
                synthetic_sig = tuple(
                    r.get("source_id")
                    for r in self._synthetic_routes_cached())
        blocked_sig = None
        if not genre and cat in ("uhd", AI_ADULT_CAT):
            blocked_sig = frozenset(blocked_source_ids())
        return (_route_sig(routes), _route_sig(movie), ai_sig,
                synthetic_sig, blocked_sig,
                (id(dense), len(dense)) if dense is not None else None,
                subcat_pc, _welfare_on())

    def _cached_count(self, kind: str, cat: str, scope: str,
                      compute) -> int:
        """total/pagecount 结果缓存：指纹命中且未过 2s TTL 直接
        返回，逐类逐页重复调用不再扫 dense/合成源/路由。"""
        fingerprint = self._count_fingerprint(cat, scope)
        cache = getattr(self, "_total_cache", None)
        if cache is None:
            cache = self._total_cache = {}
        key = (kind, cat, scope)
        now = _monotonic()
        hit = cache.get(key)
        if hit is not None and hit[1] == fingerprint and now < hit[0]:
            return hit[2]
        value = compute(cat, scope)
        if len(cache) > 4096:
            cache.clear()
        cache[key] = (now + 2.0, fingerprint, value)
        return value

    def pagecount(self, cat: str, scope: str = AGG_SCOPE) -> int:
        return self._cached_count(
            "pagecount", cat, scope, self._pagecount_uncached)

    def _pagecount_uncached(self, cat: str, scope: str = AGG_SCOPE) -> int:
        base, genre = _split_subcat(cat)
        if genre:
            gk = _genre_key(genre)
            with self._lock:
                pc = int(self._subcat_pc.get((scope, base, gk)) or 0)
            if pc:
                return min(pc, MAX_PAGES)
            # 还没翻过该子类：先按 MAX_PAGES 让 _extend_dense 有上界可翻，
            # 首次抓取成功后 _load_page 回填真实页数，total() 随之收紧。
            return MAX_PAGES
        routes = self._routes_for(scope, cat)
        if not routes and cat == "uhd":
            routes = self._routes_for(scope, "movie")
        if not routes:
            return 0
        if cat == AI_ADULT_CAT and scope == AGG_SCOPE:
            # 合并翻页上界取各路最大页数：合成至多 12 页，CMS
            # 显式/派生更深时继续翻 CMS；显式页数未知按 MAX 兜底。
            pcs = []
            for r in routes:
                pc_r = int(r.get("pagecount") or 0)
                if pc_r <= 0 and not r.get("derived") \
                        and r.get("kind") != "idj":
                    return MAX_PAGES
                pcs.append(pc_r)
            return min(max(pcs), MAX_PAGES) if pcs else 0
        with self._lock:
            pc = int(routes[0].get("pagecount") or 0)
            # 部分源 ac=detail 返回了 list 但缺 pagecount（0）：探测已证明
            # 该分类有内容，按未知页数给 MAX_PAGES 上界（与子类/单源未探测
            # 叶子同策略），避免 total()=0 被前端当成空库而一直“建库中”。
            if pc <= 0:
                return MAX_PAGES
            return min(pc, MAX_PAGES)

    def dense_count(self, cat: str, scope: str = AGG_SCOPE) -> int:
        """已实际找到并去重的可见条目数（停用/失效源影片不计）。"""
        # 不整表拷贝：count_visible 无 blocked 时 O(1) 取长，
        # 有 blocked 时同步扫描段无 await，引用不会被并发改写。
        return count_visible_briefs(
            self._dense.get(self._scope_key(scope, cat)) or [])

    def cached_dense(self, cat: str, limit: int = 40,
                     scope: str = AGG_SCOPE) -> list[dict]:
        """纯本地、零网络：取某大类已物化的去重密集列表前 limit 条。

        只返回已在内存里的 brief（浏览分类时由 _extend_dense 填入），
        未物化的分类返回 []，不触发任何网络拉取。供详情页关联作品冷启动
        兜底用：新装/未浏览时已浏览池为空，靠它补候选。
        """
        return take_visible_briefs(
            self._dense.get(self._scope_key(scope, cat)) or [],
            max(0, int(limit)))

    def search_dense(self, cat: str, keyword: str, limit: int = 40,
                     scope: str = AGG_SCOPE) -> list[dict]:
        """在已物化 dense 里按标题搜索（倒排索引，零网络）。

        索引按 (scope_key, dense 长度) 缓存：dense 只追加不清零
        （reset 除外，已同步清索引），长度变化即重建。
        """
        import search_rank
        key = self._scope_key(scope, cat)
        with self._lock:
            dense_ref = self._dense.get(key) or []
            dense_len = len(dense_ref)
            cached = self._dense_index.get(key)
            # 索引命中不整表拷贝；只有重建时才取快照。
            dense = list(dense_ref) if (
                cached is None or cached[0] != dense_len) else dense_ref
        if cached is None or cached[0] != len(dense):
            # TitleIndex 构建 50k 条约 250ms：锁外构建，避免持
            # catalog 锁阻塞事件循环上其它请求；并发重复构建无害，
            # 写回时只认更长（更新）的索引。
            cached = (len(dense), search_rank.TitleIndex(dense))
            with self._lock:
                cur = self._dense_index.get(key)
                if cur is None or cur[0] <= cached[0]:
                    self._dense_index[key] = cached
                else:
                    cached = cur
        index = cached[1]
        # top-k 截断前置：limit 进索引剪枝，常见词不再全量打分排序后切片。
        # 停用/失效源影片不进搜索：有 blocked 时多取候选再过滤补齐，
        # 慢源（超时）不在 blocked 内不误杀。
        limit = max(0, int(limit))
        blocked = blocked_source_ids()
        if scope != AGG_SCOPE and scope in blocked:
            return []
        if not blocked:
            return index.search(keyword, limit=limit)
        # 逐步扩大 top-k：有任一停用源就全量搜索再过滤会让常见词
        # 退化为全 dense 打分；可见数够或候选耗尽即停。
        k = max(limit * 2, limit + 16)
        while True:
            hits = index.search(keyword, limit=k)
            visible = filter_blocked_briefs(hits, blocked)
            if len(visible) >= limit or len(hits) < k \
                    or k >= len(dense):
                return visible[:limit]
            k = min(len(dense), k * 4)

    def dense_fingerprint(self, scope: str = AGG_SCOPE) -> tuple[int, ...]:
        """各大类 dense 长度元组（纯本地、零网络）：详情关联缓存的
        dense 侧指纹。dense 只追加不清零（reset 除外），长度变化即
        代表候选池变化；与 store.titles_version 一起作缓存失效依据。"""
        with self._lock:
            return tuple(len(self._dense.get(self._scope_key(scope, c)) or [])
                         for c in CATS)

    def total(self, cat: str, scope: str = AGG_SCOPE) -> int:
        return self._cached_count(
            "total", cat, scope, self._total_uncached)

    def _total_uncached(self, cat: str, scope: str = AGG_SCOPE) -> int:
        # 用规范源页数估算 total；最后一页条数未知，前端以空页自然停止。
        # 例外：4K 没有原生路由时是派生库，电影页数 × 20 是虚数——源备注里
        # 没有 4K 信号时库是空的，却报几十条，前端会一直翻空页转圈；
        # 只报实际找到的数，没找到就是 0。
        base, genre = _split_subcat(cat)
        if genre:
            # 子类页数未知时按 MAX_PAGES 给上界（与单源未探测叶子同策略），
            # 首次翻页后收紧为真实页数；不按 dense_count 报，否则前端会
            # 认为只有一页而停止滚动。
            return self.pagecount(cat, scope) * PAGE_SIZE
        if cat == "uhd" and not self._routes.get(self._scope_key(scope, cat)):
            return self.dense_count(cat, scope)
        if cat == AI_ADULT_CAT:
            routes = self._routes_for(scope, cat)
            if scope == AGG_SCOPE:
                # CMS 显式/派生 + 合成 idj/guoapp est 求和（见
                # _ai_adult_est_total）；已物化量更大时以物化量为准，
                # 路由被暂时清空时只报已物化数、不报虚数。
                return max(self._ai_adult_est_total(routes),
                           self.dense_count(cat, scope))
            if routes and routes[0].get("derived"):
                # 单源独立库合并翻全部派生路由，est 求和。
                est = sum(int(r.get("est_total") or 0) for r in routes
                          if r.get("derived"))
                return max(est, self.dense_count(cat, scope))
            return max(self.pagecount(cat, scope) * PAGE_SIZE,
                       self.dense_count(cat, scope))
        return self.pagecount(cat, scope) * PAGE_SIZE

    def routes_stale(self, sources=None) -> bool:
        if (not self._updated) or (time.time() - self._updated) >= CLASS_REFRESH:
            return True
        # 新登记的源（如红果 CMS 源）不在路由表里：不等 6h，立即重探。
        if sources:
            known = set(self._classes.keys())
            for src in sources:
                sid = str(src.get("id") or "")
                if sid and sid not in known and not _is_non_cms_source(src):
                    return True
        # 自愈：分类表有叶子但无路由（如 ai_adult 被清空落盘）且距
        # 上次刷新 >10 分钟，判 stale 触发重建，不等 6 小时。
        if self._updated and (time.time() - self._updated) > 600:
            # 贵分支结果缓存（指纹+5s TTL）：原每页全扫分类表
            # （源数百×叶子数十，ai 候选逐叶归一）+ 合成源全扫，
            # 是周期性 lag 主因。指纹含分类/路由表对象身份与
            # 规模、_updated、福利开关、入参源语义字段；任一
            # 变化立即重算，健康冷却等指纹外变化 ≤5s 反映
            # （本分支本就 >600s 门控，判定口径不变）。
            with self._lock:
                fingerprint = (
                    self._updated, id(self._classes), len(self._classes),
                    sum(len(v) for v in self._classes.values()),
                    id(self._routes), len(self._routes),
                    sum(len(v) for v in self._routes.values()),
                    _welfare_on(),
                    None if sources is None else tuple(
                        (str(s.get("id") or ""), s.get("kind"),
                         bool(s.get("enabled", True)),
                         bool(s.get("adult")), s.get("engine"),
                         s.get("_script_key"))
                        for s in sources if isinstance(s, dict)))
            now = _monotonic()
            cached = getattr(self, "_routes_stale_cache", None)
            if cached is not None and cached[1] == fingerprint \
                    and now < cached[0]:
                return cached[2]
            result = self._routes_stale_slow(sources)
            self._routes_stale_cache = (now + 5.0, fingerprint, result)
            return result
        return False

    def _routes_stale_slow(self, sources=None) -> bool:
        """routes_stale 的 >600s 自愈判定本体（全扫分类表）。"""
        cats = list(CATS) + (list(WELFARE_CATS) if _welfare_on() else [])
        with self._lock:
            have = {cl.get("cat") for cls in self._classes.values()
                    for cl in cls}
            routed = {c for c in cats
                      if self._routes.get(self._scope_key(AGG_SCOPE, c))}
            # ai_adult 派生自愈：无显式叶子时 have 里没有
            # ai_adult，上面的判定看不见它；有候选叶子却无路由
            # （派生探测超时/失败）同样判 stale，10 分钟后重探，
            # 不等 6 小时。候选命中真不足时也会周期重探，属
            # 已知代价（每轮至多 28 个第一页请求）。
            # 按唯一叶子名判候选（同名跨源重复，逐叶归一是热点），
            # 判定结果与逐叶扫描一致。
            ai_candidate = _welfare_on() and any(
                _ai_adult_candidate_priority(name) is not None
                for name in {str(cl.get("type_name") or "")
                             for cls in self._classes.values()
                             for cl in cls})
        if (have & set(cats)) - routed:
            return True
        if ai_candidate and AI_ADULT_CAT not in routed:
            return True
        # 合成入选变化（新装/启停/健康冷却到期恢复）与落盘路由
        # 不一致时判 stale 重建落盘；动态入选已先行生效，这里
        # 只负责把底稿追平，不让健康抖动触发高频全量重探
        # （已由 >600s 门控）。
        if _welfare_on():
            want = {r["source_id"]
                    for r in ai_adult_synthetic_routes(sources)}
            with self._lock:
                have_syn = {str(r.get("source_id") or "")
                            for r in self._routes.get(
                                self._scope_key(AGG_SCOPE,
                                                AI_ADULT_CAT)) or []
                            if r.get("kind") == "idj"}
            if want != have_syn:
                return True
        return False


catalog = Catalog()
