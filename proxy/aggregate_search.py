"""聚合搜索（阶段 3 从 app.py 拆出）。"""
from __future__ import annotations

import asyncio
import time

from fastapi import Request

from fnlog import get_logger
from viewer_acl import CATALOG_LIB_GUIDS, CHART_LIB_GUIDS, HOT_LIB_GUIDS

_log = get_logger("app")


class _AppProxy:
    """经 app 模块全局解析（测试 patch app.config 等仍生效）。"""

    def __init__(self, name):
        object.__setattr__(self, "_name", name)

    def _target(self):
        import app as _app
        return getattr(_app, object.__getattribute__(self, "_name"))

    def __getattr__(self, item):
        return getattr(self._target(), item)

    def __call__(self, *a, **kw):
        return self._target()(*a, **kw)

    def __float__(self):
        return float(self._target())

    def __int__(self):
        return int(self._target())

    def __add__(self, other):
        return self._target() + other

    def __radd__(self, other):
        return other + self._target()

    def __sub__(self, other):
        return self._target() - other

    def __rsub__(self, other):
        return other - self._target()

    def __mul__(self, other):
        return self._target() * other

    def __rmul__(self, other):
        return other * self._target()

    def __lt__(self, other):
        return self._target() < other

    def __le__(self, other):
        return self._target() <= other

    def __gt__(self, other):
        return self._target() > other

    def __ge__(self, other):
        return self._target() >= other

    def __eq__(self, other):
        return self._target() == other

    def __hash__(self):
        return hash(self._target())

    def __contains__(self, item):
        return item in self._target()

    def __getitem__(self, item):
        return self._target()[item]

    def __setitem__(self, item, value):
        self._target()[item] = value

    def __delitem__(self, item):
        del self._target()[item]

    def __iter__(self):
        return iter(self._target())

    def __len__(self):
        return len(self._target())

    def __bool__(self):
        return bool(self._target())

    def __str__(self):
        return str(self._target())

    def __repr__(self):
        return repr(self._target())

    def __format__(self, spec):
        return format(self._target(), spec)



# 单条聚合结果的字节估算：真实采样（P1-C9）。原先遍历 2000 节点后
# 截断外推，注释自认最坏 897MB、128MB 上限可能不触发。
# 现取前 5 条 brief 实测 JSON 长度求均值 × 总条数；空结果记 64B。
# 估算只用于淘汰决策，不要求精确，但量级须真实。
AGG_CACHE_EMPTY_TTL = _AppProxy("AGG_CACHE_EMPTY_TTL")
AGG_CACHE_TTL = _AppProxy("AGG_CACHE_TTL")
_AGGREGATE_SEARCH_BUDGET = _AppProxy("_AGGREGATE_SEARCH_BUDGET")
_AGG_BYTES = _AppProxy("_AGG_BYTES")
_AGG_CACHE = _AppProxy("_AGG_CACHE")
_AGG_CACHE_MAX = _AppProxy("_AGG_CACHE_MAX")
_AGG_INFLIGHT = _AppProxy("_AGG_INFLIGHT")
_SEARCH_RESCUE_BUDGET = _AppProxy("_SEARCH_RESCUE_BUDGET")
_SEARCH_RESCUE_MIN = _AppProxy("_SEARCH_RESCUE_MIN")
_brief_line_flags = _AppProxy("_brief_line_flags")
_has_title_match = _AppProxy("_has_title_match")
_match_rank = _AppProxy("_match_rank")
_merge_briefs = _AppProxy("_merge_briefs")
_monotonic = _AppProxy("_monotonic")
_norm_title = _AppProxy("_norm_title")
_rank_briefs = _AppProxy("_rank_briefs")
_viewer_ctx = _AppProxy("_viewer_ctx")
catalog = _AppProxy("catalog")
catalogmod = _AppProxy("catalogmod")
cfgmod = _AppProxy("cfgmod")
config = _AppProxy("config")
features = _AppProxy("features")
import httpx
inj = _AppProxy("inj")
libfiltermod = _AppProxy("libfiltermod")
providers = _AppProxy("providers")
import re
sourcehealth = _AppProxy("sourcehealth")
store = _AppProxy("store")
t4_browser = _AppProxy("t4_browser")

_AGG_BYTES_TOTAL = 0

# 字节估算的硬上限：json.dumps 对深嵌套结构在 Python 3.11 会
# RecursionError（CI test_agg_entry_bytes_bounded），且全量序列化
# 本身无界。改显式栈迭代估算，深度/节点/字节任一超限即提前返回，
# 正常 brief（深度个位数、节点数百）估算值与原 json 长度基本一致。
_AGG_EST_MAX_DEPTH = 64
_AGG_EST_MAX_NODES = 20000
_AGG_EST_MAX_BYTES = 4 * 1024 * 1024
# 单容器子项超此数只采样前 _AGG_EST_SAMPLE 个外推，避免展开本身无界
_AGG_EST_MAX_CHILDREN = 2048
_AGG_EST_SAMPLE = 256


def _agg_est_scalar_bytes(obj) -> int:
    """标量的 JSON 长度估算；不可序列化类型抛 TypeError（同 json）。"""
    if obj is None:
        return 4
    if obj is True:
        return 4
    if obj is False:
        return 5
    if isinstance(obj, str):
        # ensure_ascii=False 语义：按字符数计，引号/反斜杠转义各 +1；
        # 超长字符串不扫描转义（反正已超字节上限，调用方立即返回）
        if len(obj) > _AGG_EST_MAX_BYTES:
            return len(obj) + 2
        return len(obj) + 2 + obj.count('"') + obj.count("\\")
    if isinstance(obj, int):
        # 不做 str() 转换（超大 int 在 3.11 有位数上限会抛错且慢）
        return max(1, int(obj.bit_length() * 0.30103) + 1) + (obj < 0)
    if isinstance(obj, float):
        return len(repr(obj))
    raise TypeError(f"not JSON serializable: {type(obj).__name__}")


def _agg_est_bytes(obj) -> int:
    """有界迭代估算 obj 的 JSON 长度（显式栈，不递归）。

    超深度：该子树按 64 占位截断；单容器子项过多：采样外推；
    超节点：按已访问均值外推栈中剩余节点；超字节：立即返回
    当前值。循环引用抛 ValueError、不可序列化类型抛 TypeError，
    与原 json.dumps 失败语义一致。
    """
    total = 0
    visited = 0
    path: set[int] = set()  # 当前路径上的容器 id，查循环引用
    # 栈元素 (obj, depth, kind, scale)：kind 0=节点 1=exit（移出
    # path）2=采样外推（scale=(剩余子项数, 采样数, 采样前 total)）
    stack = [(obj, 0, 0, None)]
    while stack:
        cur, depth, kind, scale = stack.pop()
        if kind == 1:
            path.discard(id(cur))
            continue
        if kind == 2:
            remaining, sampled, base = scale
            total += (total - base) * remaining // sampled
            if total > _AGG_EST_MAX_BYTES:
                return total
            continue
        visited += 1
        if visited > _AGG_EST_MAX_NODES:
            avg = total / max(1, visited - 1)
            pending = sum(1 for item in stack if item[2] == 0)
            return int(total + avg * pending) + 64
        if isinstance(cur, (dict, list, tuple)):
            if depth > _AGG_EST_MAX_DEPTH:
                total += 64
                continue
            cid = id(cur)
            if cid in path:
                raise ValueError("Circular reference detected")
            path.add(cid)
            stack.append((cur, depth, 1, None))
            total += 2  # {} / []
            n = len(cur)
            sampled = n if n <= _AGG_EST_MAX_CHILDREN else _AGG_EST_SAMPLE
            if sampled < n:
                stack.append((None, depth, 2, (n - sampled, sampled, total)))
            if isinstance(cur, dict):
                for i, (k, v) in enumerate(cur.items()):
                    if i >= sampled:
                        break
                    if isinstance(k, str):
                        total += _agg_est_scalar_bytes(k) + 2  # ": "
                    elif k is None or isinstance(k, (bool, int, float)):
                        total += _agg_est_scalar_bytes(k) + 4  # 引号+": "
                    else:
                        raise TypeError(
                            f"keys must be str/int/float/bool/None: "
                            f"{type(k).__name__}")
                    total += 2  # ", " 分隔（末项多计，估算略偏大）
                    stack.append((v, depth + 1, 0, None))
            else:
                total += 2 * sampled
                stack.extend((v, depth + 1, 0, None)
                             for v in cur[:sampled])
        else:
            total += _agg_est_scalar_bytes(cur)
        if total > _AGG_EST_MAX_BYTES:
            return total
    return total


def _agg_entry_bytes(result) -> int:
    if not result:
        return 64
    if isinstance(result, dict):
        try:
            return _agg_est_bytes(result)
        except (TypeError, ValueError):
            return 64
    n = len(result)
    sample = result[:5]
    total = 0
    for b in sample:
        try:
            total += _agg_est_bytes(b)
        except (TypeError, ValueError):
            total += 64
    avg = total / max(1, len(sample))
    return int(avg * n) + 64


def _agg_cache_clear() -> None:
    """清空聚合缓存并同步清字节记账（P1-C9）：原先多处直接 clear()
    后不重建记账，管理页缓存统计不可信。所有清空都走这里。"""
    global _AGG_BYTES_TOTAL
    _AGG_CACHE.clear()
    _AGG_BYTES.clear()
    _AGG_BYTES_TOTAL = 0


def _agg_cache_drop(cache_key: str) -> None:
    """删一条聚合缓存，并同步扣减字节记账。"""
    global _AGG_BYTES_TOTAL
    if _AGG_CACHE.pop(cache_key, None) is not None:
        _AGG_BYTES_TOTAL = max(0, _AGG_BYTES_TOTAL - _AGG_BYTES.pop(cache_key, 0))


def _rebuild_agg_bytes() -> None:
    """外部直接改动 _AGG_CACHE（如管理端 clear）后重建字节记账。"""
    global _AGG_BYTES_TOTAL
    _AGG_BYTES.clear()
    total = 0
    for k, (_ts, val) in _AGG_CACHE.items():
        s = _agg_entry_bytes(val)
        _AGG_BYTES[k] = s
        total += s
    _AGG_BYTES_TOTAL = total


def _agg_cache_put(cache_key: str, result: list) -> None:
    """有界写聚合缓存：条数 800 + 字节 128MB 双上限，真 LRU。

    dict 按插入序：新条天然在队尾；超限从队首删最旧。单条超限时保留该条。
    淘汰是分摊 O(1)：每条目最多被 pop 一次，写路径不做全表排序/扫描。"""
    global _AGG_BYTES_TOTAL
    _AGG_CACHE[cache_key] = (_monotonic(), result)
    if cache_key in _AGG_BYTES:
        _AGG_BYTES_TOTAL -= _AGG_BYTES[cache_key]
    s = _agg_entry_bytes(result)
    _AGG_BYTES[cache_key] = s
    _AGG_BYTES_TOTAL += s
    if len(_AGG_BYTES) != len(_AGG_CACHE):
        _rebuild_agg_bytes()  # 外部直接改过缓存：重建记账（含本条）
    # 字节预算实时读配置（管理页切档位立即生效），条数上限仍是硬上限。
    budget = cfgmod.cache_budget_bytes("agg_cache_mb")
    while (len(_AGG_CACHE) > _AGG_CACHE_MAX
           or _AGG_BYTES_TOTAL > budget) \
            and len(_AGG_CACHE) > 1:
        _agg_cache_drop(next(iter(_AGG_CACHE)))
# 旧名字保留为同一对象的别名（不产生第二层存储）：既有测试、管理端点
# （缓存计数/清空）仍引用 _search_cache / _search_inflight。
_search_cache = _AGG_CACHE
_search_inflight = _AGG_INFLIGHT


def trim_search_caches(level: int = 1) -> int:
    """memguard 回调：只裁可重算的搜索聚合缓存（过期先清、超档位条数
    上限丢最旧一半），不动播放清单/线路记忆/在途请求。"""
    dropped = 0
    now = _monotonic()
    for key, (ts, _val) in list(_AGG_CACHE.items()):
        ttl = AGG_CACHE_TTL if _val else AGG_CACHE_EMPTY_TTL
        if now - float(ts) >= ttl:
            _agg_cache_drop(key)
            dropped += 1
    try:
        import memguard as _mg
        cap = int(_mg.budget("agg_items", _AGG_CACHE_MAX))
    except (ImportError, TypeError, ValueError):
        _log.debug("agg cap failed", exc_info=True)
        cap = _AGG_CACHE_MAX
    if level >= 2:
        cap = max(20, cap // 2)
    while len(_AGG_CACHE) > cap:
        _agg_cache_drop(next(iter(_AGG_CACHE)))
        dropped += 1
    return dropped
T4_STREAM_READY_BUDGET = 8.0
async def _aggregate_briefs(keyword: str, maxn: int | None = None,
                            fast_only: bool = False,
                            timeout: float | None = None,
                            *, include_t4: bool = True,
                            refresh: bool = False,
                            visible=None, viewer_key: str = "",
                            early_min_wait: float | None = None,
                            early_min_results: int | None = None,
                            exclude_fast: bool = False) -> list[dict]:
    """聚合搜索所有启用源 → 跨源合并 → 去噪/去无直链 → brief 列表（已入库）。

    结果进绑定聚合缓存池（按 片名·fast·t4 区分），TTL 内同片名的多次绑定/回源/
    搜索复用同一份聚合结果，并以单飞去重并发扇出，不重复拉取所有源。
    refresh=True 用于绑定搜索的网络重试：必须绕过缓存与旧在途任务，否则一次
    偶发空结果会被当成“无源”持续复用。

    visible/viewer_key（P0-1 早返回按可见数计）：visible 是按查看者判定的
    ``OnlineTitle -> bool`` 回调，透传给 search_all 做早返回决策；带
    visible 的聚合结果可能因提前取消慢源而比无约束聚合少标题（缓存的是
    未过滤 brief，但聚合本身已被该查看者的早返回截断），故缓存键须按
    viewer_key 分账号——否则受限账号先搜会把截断结果留给管理员。
    不带 visible 时 viewer_key 为空，缓存键与旧行为完全一致。
    """
    cache_key = f"{keyword}\x00{int(bool(fast_only))}\x00{int(bool(include_t4))}"
    if exclude_fast:
        # 慢源补搜只含慢源，与完整聚合是两份结果，必须分开缓存。
        cache_key += "\x00x"
    if viewer_key:
        cache_key += f"\x00{viewer_key}"
    loop = asyncio.get_running_loop()
    _hit = None if refresh else _AGG_CACHE.get(cache_key)
    if _hit:
        # 空结果短 TTL：假阴性 20s 后即可重搜，非空仍 180s
        _ttl = AGG_CACHE_TTL if _hit[1] else AGG_CACHE_EMPTY_TTL
        if (_monotonic() - _hit[0]) < _ttl:
            # 真 LRU：命中即移到队尾（pop 后重插，O(1)），下次超限先淘汰别人
            _AGG_CACHE[cache_key] = _AGG_CACHE.pop(cache_key)
            return [dict(b) for b in _hit[1]]
        _agg_cache_drop(cache_key)  # 过期命中立即删，不再占名额/字节
    _fut = None if refresh else _AGG_INFLIGHT.get(cache_key)
    if _fut is not None and not _fut.done():
        try:
            # shield：等待者被取消（客户端断开）不能连带取消 leader
            # 的 future，否则其他等待者无故吃 CancelledError。
            return [dict(b) for b in await asyncio.shield(_fut)]
        except asyncio.CancelledError:
            # 上一次扇出的 leader 被取消：自己重试，不把取消异常抛给请求。
            _log.debug("_aggregate_briefs leader cancelled", exc_info=True)
        except Exception:
            _log.debug("_aggregate_briefs failed", exc_info=True)
            pass  # 前次扇出失败则自己重试
    fut = loop.create_future()
    # 无等待者时 leader 失败/被取消也会 set_exception；先挂回调取走
    # 异常，免得事件循环刷 "Future exception was never retrieved"
    # （真机日志 aggregate leader cancelled 即此）。等待者 await 仍
    # 能拿到同一异常，回调只负责标记已检索。
    fut.add_done_callback(
        lambda f: None if f.cancelled() else f.exception())
    _AGG_INFLIGHT[cache_key] = fut
    try:
        result = await _AppProxy("__aggregate_briefs_inner")(
            keyword, maxn, fast_only, timeout, include_t4=include_t4,
            visible=visible, early_min_wait=early_min_wait,
            early_min_results=early_min_results, exclude_fast=exclude_fast)
        # 入库只在 __aggregate_briefs_inner 末尾做一次（remember_merged
        # 返回值即 result）；旧实现这里再 remember 一遍，同一批 brief
        # 重复走索引/脏标记。缓存命中路径不入库（首次聚合已入库）。
        _agg_cache_put(cache_key, result)
        if not fut.done():
            fut.set_result(result)
        return [dict(b) for b in result]
    except BaseException as exc:
        # CancelledError 继承 BaseException（不是 Exception），leader 被
        # wait_for 取消时若不兜底，等待者会永久挂起（同片名再也搜不出）。
        # set_exception 不接受 CancelledError，非 Exception 一律转普通异常；
        # 不能用 fut.cancel()：等待侧的 except Exception 捕不到 CancelledError，
        # 异常会穿透到请求协程。
        _log.debug("_aggregate_briefs failed", exc_info=True)
        if not fut.done():
            fut.set_exception(exc if isinstance(exc, Exception)
                              else RuntimeError("aggregate leader cancelled"))
        raise
    finally:
        _AGG_INFLIGHT.pop(cache_key, None)


async def __aggregate_briefs_inner(keyword: str, maxn: int | None = None,
                                   fast_only: bool = False,
                                   timeout: float | None = None,
                                   *, include_t4: bool = True,
                                   visible=None,
                                   early_min_wait: float | None = None,
                                   early_min_results: int | None = None,
                                   exclude_fast: bool = False) -> list[dict]:
    """聚合搜索所有启用源 → 跨源合并 → 去噪/去无直链 → brief 列表（已入库）。
    fast_only=True 时只查秒回的标准 CMS 直链源（跳过 spider/drpy 等慢源），供播放
    失败时快速回源，避免被 redroid 慢源拖到网关超时。
    visible：按查看者判定的 OnlineTitle 可见回调，透传给 search_all，
    只影响早返回决策，不改聚合与过滤分层。"""
    # 可选特性源不进入全局搜索（公开构建下该开关恒关，等价于不过滤）。
    sources = [s for s in config.enabled_sources()
               if not (features.ADULT and s.get("adult"))
               and not features.pyspider_source_blocked(s)
               and (include_t4 or s.get("kind") != "t4")]
    if fast_only:
        sources = [s for s in sources
                   if not s.get("spider_src")
                   and not str(s.get("id", "")).startswith(("spider-", "drpy-"))
                   and s.get("api")
                   and s.get("id") not in ("dduo", "xiaoya")]
    elif exclude_fast:
        # 补搜轮：只留快源过滤掉的那些（spider/drpy/T4/无 api 源），
        # 不重复请求快源，剩余预算全部留给慢源。
        sources = [s for s in sources
                   if s.get("spider_src")
                   or str(s.get("id", "")).startswith(("spider-", "drpy-"))
                   or not s.get("api")
                   or s.get("id") in ("dduo", "xiaoya")]
    # 总预算：此前只在有 T4 源时传 5.0s，无 T4 时 budget=None，search_all
    # 等全部源完成——最慢源（CMS 12s / 爬虫 25s 单源超时）拖死
    # 全局搜索，外层 wait_for 到点还会把已拿到的部分结果一并丢掉。现在无
    # 显式 timeout 时一律给 5.0s 兜底（与 T4 路径同值），早返回/总预算逻辑
    # 仍在 search_all 内，不动 fast_only 过滤与 T4 交错调度。
    # 预算只传一个参数：显式 timeout 即总预算，否则用 5.0s 兜底。
    # （旧写法 budget=None if timeout is not None else ... 是死三元：
    # search_all 内又会把 None 还原成 timeout。）
    budget = timeout if timeout is not None else _AGGREGATE_SEARCH_BUDGET
    titles = await providers.search_all(keyword, sources, budget=budget,
                                        visible=visible,
                                        early_min_wait=early_min_wait,
                                        early_min_results=early_min_results)
    if maxn is None:
        maxn = int(config.read("max_per_keyword",12))
    # 跨源同名合并：同 规范化片名+年份 聚成一个条目，每个来源各成一条
    # 播放线路（供播放器「切换线路」）；过滤解说/预告/无直链。
    loose_ids = {s["id"] for s in sources if s.get("loose_filter")}
    # T4 search cards intentionally have no episode list. Never merge them by name.
    # T4 与普通源一次遍历分流（此前 remote / titles 各全量扫一遍）。
    remote = []
    rest = []
    for t in titles:
        if t.locator.get("kind") == "t4":
            if (not catalogmod.is_redline(t.title, t.remarks)
                    and (t.provider in loose_ids
                         or not config.is_junk(t.title, t.remarks))):
                remote.append(inj.brief_of(t))
        else:
            rest.append(t)
    titles = rest
    groups: dict[tuple, dict] = {}

    # 预筛可分组标题，并统计每个规范片名的年份（爬虫源常缺年份）。
    # 归并规则：年份缺失的结果并入同规范片名“有年份且出现最多”的组，
    # 避免慢源因缺年份单独成组、导致无法作为该影片的可切换线路。
    # 每标题每线路的可播集数只算一遍（按线路分组的 {线路名: [可播集]}），
    # 归并循环直接复用，不再对每条线路重算一次。
    cand: list = []
    year_votes: dict[str, dict[str, int]] = {}
    for t in titles:
        try:
            if catalogmod.is_redline(t.title, t.remarks):
                continue
        except Exception:
            _log.debug("__aggregate_briefs_inner failed", exc_info=True)
            pass
        if t.provider not in loose_ids and config.is_junk(t.title, t.remarks):
            continue
        playable_by_line = {}
        for lname, eps in t.sources.items():
            # idj 搜索条目只有占位集（direct=False, idj=True，详情懒加载
            # 后才换真实分集）：不放行则 idj 结果在聚合层 100% 被丢，
            # 同名 CMS 条目也合并不到 idj 附加线路。占位集进候选即可，
            # 点开走 locator 懒加载 detail；idj 不竞速定规不变。
            # 存量 pyspider 标记集（模块已移除）不可播：即使
            # direct=True 也不进候选线路，优雅降级不报错。
            play = [e for e in eps
                    if not getattr(e, "pyspider", False)
                    and (e.direct or e.resolve or e.idj)]
            if play:
                playable_by_line[lname] = play
        if not playable_by_line:
            continue
        nt = _norm_title(t.title)
        cand.append((t, nt, playable_by_line))
        if t.year:
            year_votes.setdefault(nt, {})
            year_votes[nt][t.year] = year_votes[nt].get(t.year, 0) + 1

    def _group_key_for(ntitle: str, year: str) -> tuple:
        if year:
            return (ntitle, year)
        votes = year_votes.get(ntitle)
        if votes:
            best_year = max(votes, key=votes.get)
            return (ntitle, best_year)
        return (ntitle, year)

    for t, nt, playable_by_line in cand:
        key = _group_key_for(nt, t.year)
        g = groups.get(key)
        if g is None:
            g = {"rep": t, "lines": {}, "origins": []}
            groups[key] = g
        # 各源 vod_id 保留进 brief locator.origins：聚合 brief 只剩
        # rep 的 online_id 时，CMS detail 懒加载只能打 rep 一源，
        # rep 集数不足/挂了就无从补全（issue#25 P0-1）。
        _origin = {"source_id": t.provider, "vod_id": str(t.vod_id)}
        if _origin not in g["origins"]:
            g["origins"].append(_origin)
        for lname, play in playable_by_line.items():
            lkey = f"{t.provider}::{lname}"
            # 同 key 保留直链更多（更优）者；否则集数更多者
            cur = g["lines"].get(lkey)
            nd_new = sum(1 for e in play if e.direct)
            nd_cur = sum(1 for e in (cur or []) if e.get("direct"))
            if cur is None or nd_new > nd_cur or \
                    (nd_new == nd_cur and len(play) > len(cur)):
                # 新写入不再带 pyspider 字段（标记集已在上面过滤）
                g["lines"][lkey] = [
                    {k: v for k, v in e.__dict__.items()
                     if k != "pyspider"} for e in play]
    # 排序：热门资源优先高质量源（源质量权重），同权重再按可播直链总数（跨线路）降序；
    # 开启「自动优选」时叠加实测健康度（死亡/高失败率/慢源排后，上游 v0.2.47）。
    prefer_q = bool(config.read("prefer_quality_source",True))
    auto_best = bool(config.read("auto_best_source",True))
    overrides = config.read("source_priority") or {}
    _now_h = time.time()
    # 用户拖拽排序（source_sort_mode=user）：order 序号作为最优先键；
    # 未列出的源拿 len(order) 兜底，仍按实测健康度排在已列源之后。
    user_mode = config.read("source_sort_mode", "auto") == "user"
    user_order = {sid: i for i, sid in
                  enumerate(config.read("source_user_order", []) or [])}
    # 置顶源（source_pinned）：auto/user 两模式都最优先，在拖拽序
    # 之前，置顶内部按 source_pinned 顺序（序号小在前）。
    pinned_order = {sid: i for i, sid in
                    enumerate(config.read("source_pinned", []) or [])}

    def _group_key(g) -> tuple:
        pin_pos = pinned_order.get(g["rep"].provider)
        if pin_pos is not None:
            # 前缀档位压过一切旧键；-pin_pos 使置顶首位排最前
            # （整体 reverse 排序），旧键只作同档兜底。
            return (1, -pin_pos) + _base_group_key(g)
        return (0, 0) + _base_group_key(g)

    def _base_group_key(g) -> tuple:
        lines_n = sum(len(v) for v in g["lines"].values())
        if not prefer_q:
            base = (0, lines_n)
        else:
            pr = providers.source_priority({"id": g["rep"].provider}, overrides)
            base = (pr, lines_n)
        if auto_best:
            # 用该标题首个线路对应的源 key 取健康权重；不健康源的组整体下沉
            any_line = next(iter(g["lines"].keys()), "")
            sk = sourcehealth.source_key_of(any_line)
            grade, avg_lat, fail = sourcehealth.weight(sk, _now_h) if sk else (1, 5.0, 1.0)
            # 把健康档放在质量权重之后、直链数之前：高质量死源也不会排到健康源前太多
            key = (base[0], -grade, lines_n, -fail, -avg_lat)
            if user_mode:
                # user 模式：拖拽序首位最优先（-pos，整体 reverse）；未列出的源追加一个大序号 +
                # 健康档，保证它们仍按实测质量排在已列源之后
                pos = user_order.get(g["rep"].provider)
                if pos is None:
                    return (-1, len(user_order) + key[0], -grade, lines_n,
                            -fail, -avg_lat)
                return (0, -pos, lines_n)
            return key
        if user_mode:
            pos = user_order.get(g["rep"].provider)
            if pos is not None:
                return (0, -pos, lines_n)
            return (-1,) + base
        return base

    ordered = sorted(groups.values(), key=_group_key, reverse=True)[:maxn]
    briefs = []
    for g in ordered:
        brief = inj.brief_of(g["rep"])
        brief["lines"] = g["lines"]
        # P0-6：聚合搜索 brief 补来源分类路由，供 libfilter 归属扩展分类库。
        # type_id 来自搜索 vod（providers._map_vod 保留），cat 由 catalog
        # 路由表反查；路由未加载/无匹配时 cat 为 ""，libfilter 回退到
        # 类型名映射（旧行为，旧缓存无此字段亦然）。
        try:
            _route_cat = catalog.cat_for_source_type(
                g["rep"].provider, getattr(g["rep"], "type_id", "") or "")
        except Exception:
            _log.debug("__aggregate_briefs_inner failed", exc_info=True)
            _route_cat = None
        brief["catalog_route"] = {
            "source": g["rep"].provider,
            "type_id": str(getattr(g["rep"], "type_id", "") or ""),
            "cat": _route_cat or "",
        }
        if g.get("origins"):
            _loc = dict(brief.get("locator") or {})
            _loc["origins"] = g["origins"][:6]
            brief["locator"] = _loc
        # 预算海报角标：网盘资源名 + 最优线路健康等级（搜索/媒体库海报通用）
        try:
            _pl, _hg, _ = _brief_line_flags(brief)
            brief["_pan"] = _pl
            brief["_health"] = _hg
        except Exception:  # noqa: BLE001
            _log.debug("__aggregate_briefs_inner failed", exc_info=True)
            pass
        briefs.append(brief)
    remembered = await asyncio.to_thread(store.remember_merged, (remote + briefs)[:maxn])
    # 预取触发面扩宽（issue#25 P0-1）：聚合搜索结果集数不足的
    # 条目后台补 detail（限量 6、全局门控），点开详情时大概率
    # 已补全；同步懒加载仍是兜底，不依赖预取命中。
    try:
        providers.schedule_hot_detail_prewarm(
            remembered, sources, limit=6)
    except (AttributeError, TypeError, ValueError, RuntimeError):
        _log.debug("aggregate detail prefetch schedule failed",
                   exc_info=True)
    return remembered


async def online_search(keyword: str, client: httpx.AsyncClient,
                        timeout: float | None = None,
                        fast_only: bool = True,
                        request: Request | None = None,
                        rescue: bool = True) -> list:
    """在线搜索：聚合 brief → 按查看者可打开的库过滤 → 建卡。

    过滤是独立的一层（libfilter.filter_briefs），不改 search_all /
    _aggregate_briefs。缓存与单飞只有聚合层一层（见 _AGG_CACHE）：
    它存的是**未过滤的 brief**，同一关键词可能被不同账号先后搜到，
    缓存卡片会把先搜者的可见范围漏给后搜者，故每次返回时都按当前
    request 重新过滤、重新建卡；查看者上下文（_ViewerCtx）每请求一个。
    request 为 None（无查看者上下文）时全部隐藏（与身份默认无关）。

    早返回按可见数计（P0-1）：把按查看者判定的可见回调传给
    _aggregate_briefs/search_all，快源先回的隐藏库标题不再触发早返回
    取消慢源。带回调的聚合可能被该查看者的早返回截断，故搜索缓存与
    聚合缓存的键都按查看者分（viewer_key：已知账号用 guid，未知用
    "unknown"）；request 为 None 时不传回调、不分键，行为与旧版一致。
    """
    # 全局搜索框走 fast_only：只查秒回的标准 CMS 直链源（上游 v0.2.43）。
    # 若带上 真机源（spider/drpy），它们争抢设备、单源可能
    # 长时间不返回，而搜索预算很短，会导致整个在线搜索结果为空。
    # P0-1 统一化：可见回调与 viewer_key 都取自每请求 _ViewerCtx（一次
    # 身份解析 + memo 判定），不再逐次 fnusers.resolve / _viewer_can_open_key；
    # 语义与 failclosed 原实现一致：request 为 None 时不传回调、不分键。
    ctx = _viewer_ctx(request)
    visible = None
    viewer_key = ""
    if request is not None:
        viewer_key = ctx.user.get("guid") if ctx.user.get("known") else "unknown"

        def visible(title, _ctx=ctx):
            try:
                # 只判归属不建完整 brief（每条到达标题都判，见
                # libfilter.title_visible）；判定口径与 brief_of 后
                # brief_visible 一致，成人源排除口径不变。
                return libfiltermod.title_visible(title, _ctx.can_open_key)
            except Exception:
                _log.debug("visible failed: title=%s", title, exc_info=True)
                return False
    loop = asyncio.get_running_loop()
    started = loop.time()
    budget = float(timeout) if timeout else _AGGREGATE_SEARCH_BUDGET
    briefs = await _AppProxy("_aggregate_briefs")(
        keyword, fast_only=fast_only, timeout=timeout,
        visible=visible, viewer_key=viewer_key)
    # 精确召回补搜（只在整词且快源没命中时跑）：输入完整剧名时，快源常先
    # 回一堆“同首字/同类型”的条目并触发早返回，把真正有这部剧的慢源取消。
    # 这里用剩余预算补一轮“只查慢源”，合并后按匹配档位排序；正常命中不
    # 触发，搜索延迟、缓存与并发压力都不变。
    if rescue and fast_only and not _has_title_match(briefs, keyword, 1):
        left = budget - (loop.time() - started) - 0.2
        left = min(left, _SEARCH_RESCUE_BUDGET)
        if left >= _SEARCH_RESCUE_MIN:
            try:
                extra = await _AppProxy("_aggregate_briefs")(
                    keyword, fast_only=False, timeout=left,
                    visible=visible, viewer_key=viewer_key,
                    exclude_fast=True)
            except asyncio.CancelledError:
                raise
            except Exception:
                _log.debug("online_search rescue failed", exc_info=True)
                extra = []
            if extra:
                briefs = _merge_briefs(briefs, extra)
    briefs = _rank_briefs(briefs, keyword)
    return [_search_card(b) for b in libfiltermod.filter_briefs(
        briefs, ctx.can_open_key)]


def _search_card(brief: dict) -> dict:
    """brief → 搜索卡片（T4 走 media_card，其余走 inj.search_item）。"""
    if brief.get("locator", {}).get("kind") == "t4":
        return t4_browser.media_card(brief)
    return inj.search_item(brief)


def _card_title(card: dict) -> str:
    """搜索卡片标题 → 原始片名（去掉【在线】前缀与备注/角标后缀）。"""
    t = str(card.get("title") or "")
    if t.startswith(inj.ONLINE_TAG):
        t = t[len(inj.ONLINE_TAG):]
    return t.split(" ·", 1)[0]


def _cards_have_match(cards: list[dict], q: str, max_rank: int = 1) -> bool:
    return any(_match_rank(_card_title(c), q) <= max_rank for c in cards)


def _augment_cached_titles(q: str, cards: list[dict],
                           request: Request | None) -> list[dict]:
    """原生搜索漏召回兜底：从已缓存的在线标题池补同名/包含条目。

    只读内存标题池（≤4000 条，零网络），按当前查看者的库权限过滤，按 guid
    去重后排在在线结果之前。仅在“整词搜索且现有结果没有同名/包含命中”时
    调用，正常搜索完全不触发。
    """
    try:
        ctx = _viewer_ctx(request)
        briefs = store.search_titles(q, limit=40)
        if not briefs:
            return cards
        briefs = libfiltermod.filter_briefs(briefs, ctx.can_open_key)
        seen = {c.get("guid") for c in cards}
        extra = [_search_card(b) for b in _rank_briefs(briefs, q)
                 if b.get("guid") not in seen]
        return extra + cards if extra else cards
    except Exception:
        _log.debug("cached title fallback failed", exc_info=True)
        return cards


_CJK_RE = re.compile(r"[一-鿿]")
# 纯汉字查询（不含标点/空格/字母数字）：用于判断“单个汉字”这种首字联想输入。
_CJK_ONLY_RE = re.compile(r"^[一-鿿]+$")
# 拼音输入碎片：含音节分隔符 ' 或 ’（gan、gang't、gang'tie'xia）
_PINYIN_SEP_RE = re.compile(r"['’]")


def _query_kind(q: str) -> str:
    """搜索词形态：empty / fragment / full。

    fragment = 输入法未上屏的拼音碎片、**单个汉字**、单个字符。这类查询
    只可能是本地首字联想：对它们做在线聚合既搜不到东西，又会按每次按键
    扇出 8 路请求，把用户真正输完整剧名的那一次挤到超时——真机上表现为
    “输入完整剧名找不到，只出来第一个字的联想结果”。整词（full）才在线。
    """
    q = (q or "").strip()
    if not q:
        return "empty"
    if _PINYIN_SEP_RE.search(q):
        return "fragment"
    if _CJK_ONLY_RE.match(q):
        # 2 字及以上才可能是完整片名（活着/英雄/无极/色戒…）；单字只做本地。
        return "full" if len(q) >= 2 else "fragment"
    if len(q) < 2:
        return "fragment"
    if " " in q:
        return "full" if len(q) >= 4 else "fragment"
    # 纯单词：4 个字母起就按英文/片名处理（JOJO、Bleach 这类短标题很常见）
    return "full" if len(q) >= 4 else "fragment"
