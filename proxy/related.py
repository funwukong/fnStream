#!/usr/bin/env python3
"""详情页“关联作品”：从已收录的在线片库里给当前片名找关联作品。

只用本地已有的数据（store 里已物化的 brief，即用户浏览过的分类/搜索
结果），不调任何外部接口、不编造片名。关联度按同系列 > 同分类 >
同类型名 > 同地区/同年份/同演员/导演打分，取前 12 个，同名只留一个。

结果以 inj.search_item 的卡片形态返回，由调用方挂在详情响应的
"recommendations" 字段上。该字段名是按“官方详情响应常嵌套相关推荐
数组”这一公开观察（fnos-desktop 作者的注释）推断的，未在官方文档
里核实；飞牛客户端是否渲染，以真机实测为准。

冷启动：related_for 只看已浏览池（store._titles），新装/未浏览时池子
是空的。related_for_with_dense 在入选不足时把分类 dense（catalog 已
物化的去重 brief，纯本地、零网络）并入同一池再统一打分；打分、门槛、
上限、海报要求与 related_for 完全一致。

性能（万级标题池）：旧实现对全池逐条精确打分（每条重算 brief 的
系列 key/演员集、import inject、fnos_type 扫线路），10k 池约 120ms、
30k 约 400ms，且在事件循环内执行，dense 兜底还要把主池再扫一遍。
现改为两阶段：

1. 预筛（全池、廉价）：brief 侧信号只算一次；候选只做 dict 取值与
   字符串比较。同系列先用 ``title.startswith(系列key)`` 挡掉绝大多数
   （系列 key 相等必然以其为前缀，见 _prescreen 注释），命中才做
   归一化精确判定；同演员先用子串挡，命中才拆集求交。预筛分 =
   精确分 - 同类型(+8) + 8，即真实分的上界，误差至多 8 分。
2. 精确打分（有界）：预筛入围者按（预筛分， 评分）取前
   _FULL_SCORE_CAP 条再补同类型分、同名去重、排序。cap 远大于
   limit=12，被截掉的候选预筛分已低于 cap 名开外，真实分至多
   再差 8 分，不影响头部推荐质量。
3. 预算熔断：预筛分片扫描，每 _CHUNK 条查一次截止时间，超
   _SCAN_BUDGET_S 即停，用已扫部分出结果（病态大池不拖详情）。
4. dense 单遍：主池只扫一次，入选不足时只补扫 dense 里主池没有的
   guid，合并去重，不再整池重扫。

调用方（play_proxy._attach_related_async）负责把打分放进 to_thread，
事件循环内只做缓存查询。
"""
from __future__ import annotations

import heapq
import re
import time

from metadata import normalize_title

try:
    from fnlog import get_logger
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("related")

DEFAULT_LIMIT = 12
# 入选门槛：光“同类型”(+8)或“同地区”(+8)不够，必须至少有一项
# 实信号（同分类 25 / 同类型名 12 / 同系列 60 / 同演员 10 叠加后达标）。
MIN_SCORE = 20

# 大池预筛后进入精确打分（同类型判定+同名去重）的候选上限。
_FULL_SCORE_CAP = 800
# 单次预筛扫描的时间预算（秒）：超限熔断，用已扫部分出结果。
_SCAN_BUDGET_S = 0.25
# 预筛分片大小：每片查一次预算截止时间。
_CHUNK = 1024

# 续集/系列后缀：片名归一化后，再去掉末尾的“2/II/第二部/第2季”等，
# 得到系列 key（如“狂飙2”“狂飙第二部”都归到“狂飙”）。
_SEQUEL_SUFFIX = re.compile(
    r"(?:第?[0-9一二三四五六七八九十]+[部季集篇]|"
    r"[IVX]+|[0-9]+|第[0-9一二三四五六七八九十]+季)\s*$"
)
_NAME_SPLIT = re.compile(r"[,，、/／|｜;；\s]+")


def _family_key(title: str) -> str:
    """系列 key：归一化片名再去续集后缀。"""
    t = normalize_title(title)
    return _SEQUEL_SUFFIX.sub("", t).strip() or t


def _names(s: str) -> set[str]:
    return {x for x in _NAME_SPLIT.split(s or "") if len(x) >= 2}


def _year(v) -> int:
    try:
        y = int(str(v or "")[:4])
    except (TypeError, ValueError):
        return 0
    return y if 1900 <= y <= 2100 else 0


def _float_score(v) -> float:
    try:
        return float(v or 0)
    except (TypeError, ValueError):
        return 0.0


class _Ctx:
    """brief 侧打分信号，整池只算一次（旧实现每候选重算一遍）。"""

    __slots__ = ("guid", "family", "cat", "type_name", "area", "year",
                 "actors", "director", "fnos", "year_cache")

    def __init__(self, brief: dict):
        self.guid = brief.get("guid")
        self.family = _family_key(brief.get("title", ""))
        self.cat = brief.get("catalog_cat")
        self.type_name = brief.get("type_name")
        self.area = brief.get("area")
        self.year = _year(brief.get("year"))
        self.actors = _names(brief.get("actor", ""))
        self.director = brief.get("director")
        # 候选年份原值 -> 是否邻近 brief 年份：池中年份取值很少，
        # memo 后免每候选 str 切片+int 解析。
        self.year_cache: dict = {}
        # 同类型（电影/剧集）判定要 import inject 并扫 brief 线路，
        # 整池只做一次；失败则全池都不给这 8 分（与旧逐条 try 一致，
        # 但旧实现 import 失败时会每候选重试一遍 import）。
        try:
            import inject as _inj
            self.fnos = _inj.fnos_type(brief)
        except (ImportError, AttributeError, TypeError, KeyError,
                ValueError):
            _log.debug("fnos_type(brief) failed", exc_info=True)
            self.fnos = None


def _prescreen(ctx: _Ctx, cand: dict, title: str) -> int:
    """廉价预筛分 = 精确分去掉同类型(+8) 再 +8，即真实分上界。

    除同类型外每项都与精确打分同值：
    - 同系列：系列 key 相等 ⇒ 归一化片名 = 系列key + 续集后缀；
      normalize_title 只去尾部括号/后缀、不动前缀，故原片名必然以
      系列 key 开头。startswith 挡掉绝大多数，命中才归一化精确判定，
      无漏判（片名带前缀杂质的候选旧实现也算不出同系列）。
    - 同演员：共享演员名必然是候选 actor 串的子串，子串全不命中
      即 0 分，命中才拆集求交。
    """
    family, cat = ctx.family, ctx.cat
    type_name, area = ctx.type_name, ctx.area
    actors, director = ctx.actors, ctx.director
    s = 8  # 同类型上界，精确阶段再按 fnos_type 结算
    if title.startswith(family) and _family_key(title) == family:
        s += 60
    if cat and cand.get("catalog_cat") == cat:
        s += 25
    if type_name and cand.get("type_name") == type_name:
        s += 12
    if area and cand.get("area") == area:
        s += 8
    if ctx.year:
        raw = cand.get("year")
        near = ctx.year_cache.get(raw)
        if near is None:
            y = _year(raw)
            near = bool(y and abs(ctx.year - y) <= 1)
            ctx.year_cache[raw] = near
        if near:
            s += 5
    if actors:
        actor = cand.get("actor") or ""
        if actor:
            for a in actors:
                if a in actor:
                    s += min(20, 10 * len(actors & _names(actor)))
                    break
    if director and cand.get("director") == director:
        s += 10
    return s


def _exact(ctx: _Ctx, cand: dict, prescreen: int) -> int:
    """预筛分结算同类型(+8)：同类型保留，不同类型扣掉上界那 8 分。"""
    if ctx.fnos is None:
        return prescreen - 8
    try:
        import inject as _inj
        if _inj.fnos_type(cand) == ctx.fnos:
            return prescreen
    except (ImportError, AttributeError, TypeError, KeyError,
            ValueError):
        _log.debug("fnos_type(cand) failed", exc_info=True)
    return prescreen - 8


def _score(brief: dict, cand: dict) -> int:
    """关联度分数。brief=当前片，cand=候选（兼容入口，内部走预筛+结算）。"""
    ctx = _Ctx(brief)
    title = (cand.get("title") or "").strip()
    return _exact(ctx, cand, _prescreen(ctx, cand, title))


# ---------------- 按 guid 缓存 ----------------
# 详情关联每次对全部 store._titles 逐条打分，万级池百毫秒级。
# 同一详情被反复打开时结果基本不变，故按 brief 指纹缓存最终结果。
# 旧缓存键含 titles_version 精确值 + dense 长度元组 + 池/dense 精确
# 长度：浏览/入库一动就全失效，命中率很低。现放宽为分桶：
# - pool_version 按池规模分桶：桶宽 = max(1, 池规模//1000)。小池
#   （<1000）桶宽 1，入库即失效、保持精确；万级池容忍约 0.1% 量级
#   的代际变化，头部 12 条推荐不受这点新入库影响。
# - 池/dense 规模按 2 的幂分桶（bit_length），规模翻倍才失效。
# - dense 不再用各分类长度元组，只看总规模分桶。
# TTL 600s 兜底分桶容忍的陈旧（最坏 10 分钟），也兜“指纹相同但
# 内容被换掉”的极端情况。显式失效仍走 invalidate_related_cache()。
_RELATED_CACHE_MAX = 256
_RELATED_CACHE_TTL = 600.0
_related_cache: dict[tuple, tuple[float, list[dict]]] = {}
_related_cache_stats = {"hits": 0, "misses": 0, "truncated": 0}


def _brief_signature(brief: dict) -> tuple:
    return (
        brief.get("guid", ""),
        normalize_title(brief.get("title", "") or ""),
        brief.get("catalog_cat", ""),
        brief.get("type_name", ""),
        brief.get("area", ""),
        _year(brief.get("year")),
        brief.get("actor", ""),
        brief.get("director", ""),
    )


def _size_bucket(n) -> int:
    """规模分桶：0 或 2 的幂档位（bit_length），翻倍才换桶。"""
    n = int(n or 0)
    return 0 if n <= 0 else n.bit_length()


def _version_bucket(pool_version, pool_len) -> int:
    """池代际分桶：桶宽随池规模放大，小池精确、大池容忍少量入库。"""
    width = max(1, int(pool_len or 0) // 1000)
    return int(pool_version or 0) // width


def _related_key(brief, pool_version, dense_fingerprint, limit,
                 pool_len, dense_len) -> tuple:
    # dense 总规模口径：优先 dense_len，未给时用指纹元组求和。
    # 调用方 lookup/store 须用同一口径（play_proxy 两处都传
    # sum(dense_fingerprint())），分桶后口径小差异不影响命中。
    dense_total = int(dense_len or 0) or sum(dense_fingerprint or ())
    return (_brief_signature(brief),
            _version_bucket(pool_version, pool_len),
            _size_bucket(pool_len), _size_bucket(dense_total),
            max(1, int(limit)))


def related_cache_stats() -> dict:
    return dict(_related_cache_stats)


def invalidate_related_cache() -> None:
    _related_cache.clear()


def related_cache_lookup(brief: dict, pool_version: int = 0,
                         dense_fingerprint=(), limit: int = DEFAULT_LIMIT,
                         pool_len: int = 0, dense_len: int = 0) -> list | None:
    """缓存命中返回结果副本；未命中/过期返回 None（调用方自行重算并 store）。"""
    if not brief or not brief.get("guid"):
        return None
    key = _related_key(brief, pool_version, dense_fingerprint, limit,
                       pool_len, dense_len)
    hit = _related_cache.get(key)
    if hit is None:
        return None
    ts, items = hit
    if time.monotonic() - ts >= _RELATED_CACHE_TTL:
        _related_cache.pop(key, None)
        return None
    _related_cache_stats["hits"] += 1
    return list(items)


def related_cache_store(brief: dict, items: list, pool_version: int = 0,
                        dense_fingerprint=(), limit: int = DEFAULT_LIMIT,
                        pool_len: int = 0, dense_len: int = 0) -> None:
    if not brief or not brief.get("guid"):
        return
    key = _related_key(brief, pool_version, dense_fingerprint, limit,
                       pool_len, dense_len)
    if len(_related_cache) >= _RELATED_CACHE_MAX and key not in _related_cache:
        _related_cache.pop(next(iter(_related_cache)))
    _related_cache[key] = (time.monotonic(), list(items or []))


def _sized_or_list(pool):
    """有 len 的池（list/dict_values 等）原样返回、不拷贝；
    无 len 的迭代器才物化成 list。返回 (pool, len)。"""
    if pool is None:
        return [], 0
    try:
        return pool, len(pool)
    except TypeError:
        items = list(pool)
        return items, len(items)


def related_for_cached(brief: dict, pool, dense_pool=None,
                       pool_version: int = 0, dense_fingerprint=(),
                       limit: int = DEFAULT_LIMIT) -> list[dict]:
    """related_for / related_for_with_dense 的缓存包装：命中不扫描全池。

    不再预先 list() 拷贝 pool/dense（旧实现命中也全拷贝）；pool 须在
    调用期间稳定，跨线程调用方应传快照（play_proxy 即如此）。
    """
    if not brief or not brief.get("guid"):
        return []
    pool, pool_len = _sized_or_list(pool)
    dense, dense_len = _sized_or_list(dense_pool)
    items = related_cache_lookup(
        brief, pool_version=pool_version, dense_fingerprint=dense_fingerprint,
        limit=limit, pool_len=pool_len, dense_len=dense_len)
    if items is not None:
        return items
    _related_cache_stats["misses"] += 1
    if dense_len:
        items = related_for_with_dense(brief, pool, dense, limit=limit)
    else:
        items = related_for(brief, pool, limit=limit)
    related_cache_store(
        brief, items, pool_version=pool_version,
        dense_fingerprint=dense_fingerprint, limit=limit,
        pool_len=pool_len, dense_len=dense_len)
    return list(items)


def _scan(ctx: _Ctx, pool, best: dict, *, deadline: float, cap: int,
          seen: set | None = None) -> None:
    """预筛扫描 pool，精确打分后并入 best（归一化片名 -> (分, brief)）。

    seen 非 None 时：池中 guid 先登记进 seen，已在 seen 里的候选跳过
    （dense 补扫时主池已有的 guid 不重复算，dense 内部也去重）。
    预算熔断：每 _CHUNK 条查一次 deadline，超限即停（已扫部分有效）。
    """
    scored: list[tuple[int, dict]] = []
    n = 0
    for cand in pool or []:
        n += 1
        if n % _CHUNK == 0 and time.monotonic() >= deadline:
            _related_cache_stats["truncated"] += 1
            break
        if not isinstance(cand, dict):
            continue
        guid = cand.get("guid")
        if seen is not None:
            if guid in seen:
                continue
            seen.add(guid)
        if guid == ctx.guid:
            continue
        title = (cand.get("title") or "").strip()
        if not title or not (cand.get("poster") or "").strip():
            continue
        ub = _prescreen(ctx, cand, title)
        if ub >= MIN_SCORE:  # 精确分 <= ub，ub 不达标必然不入选
            scored.append((ub, cand))
    if len(scored) > cap:
        _related_cache_stats["truncated"] += 1
        # 按（预筛分， 评分）留前 cap：与最终排序口径一致地截断，
        # 同预筛分时高评分优先，不让池序决定头部候选去留。
        scored = heapq.nlargest(
            cap, scored,
            key=lambda p: (p[0], _float_score(p[1].get("score"))))
    for ub, cand in scored:
        sc = _exact(ctx, cand, ub)
        if sc < MIN_SCORE:
            continue
        key = normalize_title((cand.get("title") or "").strip())
        prev = best.get(key)
        if prev is None or sc > prev[0]:
            best[key] = (sc, cand)


def _ranked(best: dict, limit: int) -> list[dict]:
    ranked = sorted(
        best.values(),
        key=lambda p: (-p[0], -_float_score(p[1].get("score")),
                       p[1].get("title", "")),
    )
    return [c for _, c in ranked[:max(1, limit)]]


def related_for(brief: dict, pool, limit: int = DEFAULT_LIMIT, *,
                budget_s: float | None = None,
                cap: int | None = None) -> list[dict]:
    """给 brief 找关联作品，返回 brief 列表（已按关联度排好序）。

    pool 是已收录的 brief 可迭代对象（如 store._titles.values() 的
    快照）。排除自身；同名（归一化后）只留分数最高的一个；无海报的
    不入选。大池走预筛+上限+预算熔断（见模块 docstring），
    budget_s/cap 仅供测试与调参覆盖。
    """
    if not brief or not brief.get("guid"):
        return []
    ctx = _Ctx(brief)
    deadline = time.monotonic() + (
        _SCAN_BUDGET_S if budget_s is None else max(0.0, budget_s))
    best: dict[str, tuple[int, dict]] = {}
    _scan(ctx, pool, best, deadline=deadline,
          cap=_FULL_SCORE_CAP if cap is None else max(1, cap))
    return _ranked(best, limit)


def related_for_with_dense(brief: dict, pool, dense_pool=None,
                           limit: int = DEFAULT_LIMIT, *,
                           budget_s: float | None = None,
                           cap: int | None = None) -> list[dict]:
    """关联作品（含冷启动兜底）：先按 pool（已浏览）打分；入选不足 limit
    时，再补扫 dense_pool（分类 dense 已物化的 brief，纯本地、零网络）
    中主池没有的 guid，合并统一排序、统一截断。主池只扫一遍（旧实现
    合并后整池重扫）。

    dense_pool 可传可调用对象（返回 brief 可迭代对象）：仅在入选不足
    时才调用，调用方借此避免主池已满时白拼 dense 列表。
    触发条件是入选不足（池子为空/过小，或池内无匹配），不是池子大小
    本身；打分、MIN_SCORE、limit 上限、必须有海报、同名去重规则与
    related_for 完全一致；pool 与 dense_pool 里同一 guid 只算一次。
    """
    if not brief or not brief.get("guid"):
        return []
    ctx = _Ctx(brief)
    deadline = time.monotonic() + (
        _SCAN_BUDGET_S if budget_s is None else max(0.0, budget_s))
    cap = _FULL_SCORE_CAP if cap is None else max(1, cap)
    best: dict[str, tuple[int, dict]] = {}
    seen: set = set()
    _scan(ctx, pool, best, deadline=deadline, cap=cap, seen=seen)
    if len(best) >= limit or not dense_pool:
        return _ranked(best, limit)
    dense = dense_pool() if callable(dense_pool) else dense_pool
    if dense:
        _scan(ctx, dense, best, deadline=deadline, cap=cap, seen=seen)
    return _ranked(best, limit)
