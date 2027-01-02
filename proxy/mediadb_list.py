"""mediadb 列表（阶段 3 从 app.py 拆出）。

虚拟库卡片构建、mediadb/list 与 mdb 详情、sum 统计。
路由注册仍在 app.py（保持路由表顺序）。
"""
from __future__ import annotations

import asyncio
import copy
import hashlib
import re
import time

from fastapi import Request
from fastapi.responses import JSONResponse, Response

import catalog as catalogmod
import standalone_libs as _standalone_libs
import fastjson
from fnlog import get_logger
from viewer_acl import (_viewer_can_open_lib,                         _MEDIADB_CFG_KEYS, _MEDIADB_LIST_CACHE,
                                                _MEDIADB_REFRESHING,
                        _MEDIADB_REFRESH_FAIL,                         CATALOG_LIB_GUIDS, CHART_LIB_GUIDS, HOT_LEGACY_GUID,
                        HOT_LIB_GUIDS, _viewer_can_open_key, _viewer_ctx)

_log = get_logger("app")


def _pool_catalog_counts() -> dict:
    """源池分流到现有虚拟库卡的条数 {catalog大类: n}。"""
    try:
        import sourcepool as _pool
        return _pool.catalog_pool_counts()
    except (ImportError, AttributeError, TypeError, ValueError,
            OSError, RuntimeError):
        _log.debug("pool catalog counts failed", exc_info=True)
        return {}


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


def _app_name(name):
    def _f(*a, **kw):
        import app as _app
        return getattr(_app, name)(*a, **kw)
    return _f



_chart_kick_last = float("-inf")  # monotonic 可能是开机后小值，不能用 0

_MEDIADB_CARD_BUDGET_S = _AppProxy("_MEDIADB_CARD_BUDGET_S")
_MEDIADB_LIST_CACHE_MAX = _AppProxy("_MEDIADB_LIST_CACHE_MAX")
_MEDIADB_LIST_CACHE_STALE_S = _AppProxy("_MEDIADB_LIST_CACHE_STALE_S")
_MEDIADB_LIST_CACHE_TTL_S = _AppProxy("_MEDIADB_LIST_CACHE_TTL_S")
_MEDIADB_REFRESH_FAIL_COOLDOWN_S = _AppProxy("_MEDIADB_REFRESH_FAIL_COOLDOWN_S")
_CHART_KICK_COOLDOWN_S = _AppProxy("_CHART_KICK_COOLDOWN_S")
config = _AppProxy("config")
catalog = _AppProxy("catalog")
chart_cache = _AppProxy("chart_cache")
chartmod = _AppProxy("chartmod")
fnusersmod = _AppProxy("fnusersmod")
hgdjmod = _AppProxy("hgdjmod")
inj = _AppProxy("inj")
providers = _AppProxy("providers")
t4_browser = _AppProxy("t4_browser")
vlibsmod = _AppProxy("vlibsmod")
CATALOG_GUID_CAT = _AppProxy("CATALOG_GUID_CAT")
CHART_GUID_CAT = _AppProxy("CHART_GUID_CAT")
HOT_GUID_CAT = _AppProxy("HOT_GUID_CAT")
T4_LIB_GUID = _AppProxy("T4_LIB_GUID")
_CATALOG_WINDOW_WAIT = _AppProxy("_CATALOG_WINDOW_WAIT")

_all_virtual_lib_guids = _app_name("_all_virtual_lib_guids")
_catalog_card_posters = _app_name("_catalog_card_posters")
_client_of = _app_name("_client_of")
_dedupe_media_cards = _app_name("_dedupe_media_cards")
_hongguo_standalone_count = _app_name("_hongguo_standalone_count")
_json_from_upstream = _app_name("_json_from_upstream")
_managed_task = _app_name("_managed_task")
_register_background_task = _app_name("_register_background_task")
_sampled_log = _app_name("_sampled_log")
_schedule_catalog_card_warm = _app_name("_schedule_catalog_card_warm")
_schedule_routes_refresh = _app_name("_schedule_routes_refresh")
_xlib_active_cats = _app_name("_xlib_active_cats")
_xlib_cat = _app_name("_xlib_cat")
_zhibo_briefs = _app_name("_zhibo_briefs")
any_virtual_lib_enabled = _app_name("any_virtual_lib_enabled")
catalog_enabled = _app_name("catalog_enabled")
charts_enabled = _app_name("charts_enabled")
forward_upstream = _app_name("forward_upstream")
hgdj_enabled = _app_name("hgdj_enabled")
is_hot_guid = _app_name("is_hot_guid")
standalone_lib_guid = _app_name("standalone_lib_guid")
standalone_lib_name = _app_name("standalone_lib_name")
standalone_source_of = _app_name("standalone_source_of")
standalone_sources_active = _app_name("standalone_sources_active")


def _can_open_lib_or_cat(request, guid) -> bool:
    """库可见判定：分类库 guid 按父独立库判定（共用稳定库键）。

    viewer_acl 查表已登记分类 guid，这里再按父库 guid 显式判定
    一次（双保险），隐藏/无权限的父库分类卡一律不露。
    """
    cat = _standalone_libs.standalone_cat_of(guid or "")
    if cat:
        return _viewer_can_open_lib(
            request, standalone_lib_guid(cat[0]))
    return _viewer_can_open_lib(request, guid)


# 第 9 项指纹缓存：sources 指纹按 (config 对象, revision) 复用，
# revision 不变热路径不再 O(源数) 拼键（all_sources 每行浅拷贝
# + repr 全源）；blocked 指纹短 TTL 复用（失效插件集合变化不经
# config revision，库卡计数/海报受其影响，15s 内反映）。
_MEDIADB_SOURCES_FP_CACHE: tuple | None = None
_MEDIADB_BLOCKED_FP_CACHE: tuple | None = None
_MEDIADB_BLOCKED_FP_TTL_S = 15.0


def _mediadb_sources_fingerprint(cfg_obj) -> str:
    """源列表语义指纹：revision 不变复用；无 revision 的替身
    对象不缓存、每次重算保正确。"""
    global _MEDIADB_SOURCES_FP_CACHE
    rev = getattr(cfg_obj, "revision", None)
    cached = _MEDIADB_SOURCES_FP_CACHE
    if rev is not None and cached is not None \
            and cached[0] is cfg_obj and cached[1] == rev:
        return cached[2]
    rows = tuple(
        (s.get("id"), s.get("name"), s.get("kind"), s.get("engine"),
         bool(s.get("enabled")), bool(s.get("standalone")),
         bool(s.get("adult")), s.get("api"))
        for s in (config.all_sources() or []) if isinstance(s, dict))
    fp = hashlib.sha256(repr(rows).encode("utf-8")).hexdigest()[:16]
    if rev is not None:
        _MEDIADB_SOURCES_FP_CACHE = (cfg_obj, rev, fp)
    return fp


def _mediadb_blocked_fingerprint() -> str:
    """停用/失效源集合指纹（15s TTL 复用，口径同 item_routes）。"""
    global _MEDIADB_BLOCKED_FP_CACHE
    now = time.monotonic()
    cached = _MEDIADB_BLOCKED_FP_CACHE
    if cached is not None and now - cached[0] < _MEDIADB_BLOCKED_FP_TTL_S:
        return cached[1]
    try:
        blocked = catalogmod.blocked_source_ids() or set()
        fp = hashlib.sha256(
            "\n".join(sorted(str(b) for b in blocked))
            .encode("utf-8")).hexdigest()[:16]
    except (AttributeError, TypeError, ValueError, RuntimeError,
            OSError, ImportError):
        _log.debug("mediadb blocked fingerprint failed", exc_info=True)
        fp = ""
    _MEDIADB_BLOCKED_FP_CACHE = (now, fp)
    return fp


def _mediadb_list_cache_key(viewer: dict) -> tuple:
    """短缓存键：账号 scope + 配置代际 + 相关配置指纹。

    账号 scope 必须区分到人：已知账号按 guid+管理员标记，未知身份
    统一一档（account_can_see 对未知身份只看默认开关，与具体是谁
    无关，同档共享不串号）。ACL 只取本账号那一条进指纹，别人改
    授权不误伤本账号缓存。
    relevant 配置每请求新鲜读+规范化哈希（兜住不经 save 的内存
    改动）；sources/blocked 指纹按 revision/TTL 复用（第 9 项）。
    """
    viewer = viewer or {}
    guid = str(viewer.get("guid") or "")
    if viewer.get("known") and guid:
        scope = ("known", guid, bool(viewer.get("is_admin")))
    else:
        scope = ("unknown",)
    try:
        config.maybe_reload()
    except (AttributeError, TypeError, ValueError, OSError):
        _log.debug("mediadb cache key maybe_reload failed", exc_info=True)
    # 同步 CPU 移出热路径：不再 config.get() 整份深拷贝，只读相关键；
    # all_sources 只在 sources 指纹重算时（revision 变化）才走。
    try:
        _keys = tuple(_MEDIADB_CFG_KEYS) + (
            "standalone_cat_libs_enabled", "standalone_cat_libs_max",
            "lib_acl")
        _vals = config.read_many(*_keys)
        cfg = dict(zip(_keys, _vals))
    except (AttributeError, TypeError, ValueError):
        _log.debug("mediadb cache key config read failed", exc_info=True)
        cfg = {}
    relevant = {k: cfg.get(k) for k in _MEDIADB_CFG_KEYS}
    for _k in ("standalone_cat_libs_enabled", "standalone_cat_libs_max"):
        relevant[_k] = cfg.get(_k)
    acl = cfg.get("lib_acl") if isinstance(cfg.get("lib_acl"), dict) else {}
    relevant["lib_acl_viewer"] = acl.get(guid) if scope[0] == "known" else None
    try:
        import app as _app
        cfg_obj = _app.config
    except (ImportError, AttributeError):
        _log.debug("mediadb cache key config obj failed", exc_info=True)
        cfg_obj = config
    try:
        sources_fp = _mediadb_sources_fingerprint(cfg_obj)
    except (AttributeError, TypeError, ValueError):
        _log.debug("mediadb cache key sources fp failed", exc_info=True)
        sources_fp = ""
    # 指纹哈希走固定键序元组 repr：省 json.dumps(sort_keys) 的
    # 排序/转义开销（每请求热路径）；值序变化只多一次重建，不串键。
    _ordered = tuple(_MEDIADB_CFG_KEYS) + (
        "standalone_cat_libs_enabled", "standalone_cat_libs_max",
        "lib_acl_viewer")
    # 只查已加载模块：未加载说明本进程还没导入/切池，代际恒 0，
    # 不为缓存键在首页热路径首请 import 源池（实测 +0.1s）。
    import sys as _sys
    _pool = _sys.modules.get("sourcepool")
    pool_gen = _pool.pool_generation() if _pool is not None else 0
    fingerprint = hashlib.sha256(repr((
        tuple(relevant.get(k) for k in _ordered),
        sources_fp, _mediadb_blocked_fingerprint(), pool_gen,
    )).encode("utf-8")).hexdigest()[:16]
    return (scope, getattr(cfg_obj, "revision", None), fingerprint)


# 虚拟库卡已知扁平键集（_card/t4 library 卡 + sort_num）。
_MEDIADB_CARD_FLAT_KEYS = frozenset({
    "guid", "title", "poster", "posters", "category", "view_type",
    "poster_type", "refresh_disabled", "sort_num"})


def _copy_mediadb_built(value):
    """虚拟库卡片结构隔离拷贝（替代整份 JSON roundtrip 深拷贝）。

    built 形态固定：顶层 dict + pinned/rest 卡片列表，卡片为扁平
    dict（posters 列表为唯一容器值，t4 卡同形）。逐卡浅拷贝 +
    posters 拷贝即可隔离合并/调用方改动，不做全文 JSON 往返。
    形态意外（非 dict/卡片非 dict）回退整份深拷贝保正确。
    """
    if not isinstance(value, dict):
        return fastjson.deepcopy(value)
    out = dict(value)
    for field in ("pinned", "rest"):
        cards = value.get(field)
        if not isinstance(cards, list):
            continue
        copied = []
        for card in cards:
            if not isinstance(card, dict):
                return fastjson.deepcopy(value)
            new_card = dict(card)
            if set(card) <= _MEDIADB_CARD_FLAT_KEYS:
                # 已知扁平卡快速路径：唯一容器值 posters 拷一份。
                # （逐键 isinstance 扫描实测比 orjson roundtrip 还慢，
                # 必须走这条才有收益；未知键卡走下方通用路径。）
                posters = card.get("posters")
                if isinstance(posters, list):
                    new_card["posters"] = list(posters)
            else:
                for k, v in card.items():
                    if isinstance(v, list):
                        new_card[k] = [dict(x) if isinstance(x, dict)
                                       else x for x in v]
                    elif isinstance(v, dict):
                        new_card[k] = dict(v)
            copied.append(new_card)
        out[field] = copied
    return out


# mediadb/sum 计数短缓存 + 单飞：缓存的是 ACL 过滤前的虚拟库
# 计数（guid→n、total_added、cat_plan、guid→稳定库键），与
# 查看者无关可跨账号共享；hidden 过滤每请求在缓存外按当前
# 账号快照执行，绝不串号。TTL 内 catalog 路由/dense、榜单、
# 脚本已缓存数变化最多延迟 TTL 反映（计数本就是估算口径）；
# 配置/源/开关变化靠键内 revision+指纹+开关快照立即失效。
_MEDIADB_SUM_CACHE_TTL_S = 10.0
_MEDIADB_SUM_CACHE_MAX = 16
_MEDIADB_SUM_CACHE: dict[tuple, tuple] = {}
_MEDIADB_SUM_INFLIGHT: dict[tuple, asyncio.Task] = {}
# mediadb/list 冷缓存构造单飞（Issue #31：两个飞牛影视同时打开
# 各自全量构造虚拟库卡，海报/独立库预暖翻倍，弱 NAS 上卡死/闪退）。
# 同缓存键并发只构造一次，其余搭车等同一结果（隔离拷贝后返回）。
_MEDIADB_BUILD_INFLIGHT: dict[tuple, asyncio.Task] = {}
_MEDIADB_BUILD_SEM: tuple | None = None  # (loop, Semaphore(1)) 限峰
_MEDIADB_SUM_GENERATION = 0  # 主动失效代际：失效前起飞的计算不回填

# mediadb/list 字节上限（批C 优化6）：此前只有 64 条条数上限，
# 每条是整份虚拟库卡片 dict，条数封顶不等于内存封顶。现走统一
# 预算表 mediadb_list_cache_mb（standard 16MB / low 8MB / tiny
# 8MB），条目字节用结构估算（不做 JSON 序列化，put 路径便宜），
# 超限按 LRU（get/put 触碰挪队尾）淘汰最旧；单条本身超预算时
# 保留该条（首页缓存不能因一条大就永远冷算）。
_MEDIADB_LIST_CACHE_MAX_BYTES = 16 * 1024 * 1024  # standard 回落值


def _mediadb_list_cache_max_bytes() -> int:
    try:
        import config as _cfg
        return _cfg.cache_budget_bytes("mediadb_list_cache_mb")
    except (ImportError, AttributeError, TypeError, ValueError):
        _log.debug("mediadb budget read failed", exc_info=True)
        return _MEDIADB_LIST_CACHE_MAX_BYTES


def _mediadb_entry_bytes(value) -> int:
    """卡片结构估算字节：字符串按 UTF-8 近似（len*2 覆盖中文
    3 字节与 ASCII 1 字节的平均偏保守口径）+ 容器/标量固定开销。
    只作淘汰比较，不要求与真实 RSS 精确对账。"""
    total = 64
    stack = [value]
    seen = 0
    while stack and seen < 20000:
        item = stack.pop()
        seen += 1
        if isinstance(item, dict):
            total += 64 + 32 * len(item)
            for k, v in item.items():
                total += len(str(k)) * 2 + 16
                stack.append(v)
        elif isinstance(item, (list, tuple)):
            total += 56 + 16 * len(item)
            stack.extend(item)
        elif isinstance(item, str):
            total += 49 + len(item) * 2
        elif isinstance(item, (bytes, bytearray)):
            total += 33 + len(item)
        else:
            total += 32
    return total


def _mediadb_list_cache_bytes() -> int:
    """当前占用估算字节（管理台内存状态展示用）。"""
    return sum(_mediadb_entry_bytes(v[1])
               for v in list(_MEDIADB_LIST_CACHE.values())
               if len(v) > 1)


def _mediadb_list_cache_get(key: tuple) -> dict | None:
    hit = _MEDIADB_LIST_CACHE.get(key)
    if hit is None:
        return None
    ts, value = hit
    age = time.monotonic() - ts
    if age >= _MEDIADB_LIST_CACHE_TTL_S:
        # 过期：stale 窗口内保留旧值供 SWR 先回旧，超窗才删
        if age >= (_MEDIADB_LIST_CACHE_TTL_S
                   + _MEDIADB_LIST_CACHE_STALE_S):
            _MEDIADB_LIST_CACHE.pop(key, None)
        return None
    # LRU 触碰：命中挪队尾，字节淘汰先丢久未用的账号/视图。
    _MEDIADB_LIST_CACHE[key] = _MEDIADB_LIST_CACHE.pop(key)
    # 隔离拷贝出缓存：合并步骤与调用方不得改到缓存里的卡片。
    return _copy_mediadb_built(value)


def _mediadb_list_cache_get_stale(key: tuple) -> dict | None:
    """SWR 读：过期但仍在 stale 窗口内返回旧值（隔离拷贝），否则 None。

    新鲜命中仍走 _mediadb_list_cache_get；本函数只供过期先回旧。"""
    hit = _MEDIADB_LIST_CACHE.get(key)
    if hit is None:
        return None
    ts, value = hit
    if time.monotonic() - ts >= (_MEDIADB_LIST_CACHE_TTL_S
                                 + _MEDIADB_LIST_CACHE_STALE_S):
        _MEDIADB_LIST_CACHE.pop(key, None)
        return None
    _MEDIADB_LIST_CACHE[key] = _MEDIADB_LIST_CACHE.pop(key)
    return _copy_mediadb_built(value)


def _mediadb_list_cache_put(key: tuple, value: dict) -> None:
    now = time.monotonic()
    expired = [k for k, (ts, _v) in _MEDIADB_LIST_CACHE.items()
               if now - ts >= (_MEDIADB_LIST_CACHE_TTL_S
                               + _MEDIADB_LIST_CACHE_STALE_S)]
    for k in expired:
        _MEDIADB_LIST_CACHE.pop(k, None)
    _MEDIADB_LIST_CACHE.pop(key, None)  # 重写挪队尾（LRU）
    _MEDIADB_LIST_CACHE[key] = (now, _copy_mediadb_built(value))
    # 条数 64 + 估算字节预算双上限，超限 LRU 淘汰最旧；保留
    # 至少一条（单条超预算不清空，见预算注释）。
    budget = _mediadb_list_cache_max_bytes()
    sizes = {k: _mediadb_entry_bytes(v[1])
             for k, v in _MEDIADB_LIST_CACHE.items() if len(v) > 1}
    total = sum(sizes.values())
    while len(_MEDIADB_LIST_CACHE) > 1 and (
            len(_MEDIADB_LIST_CACHE) > _MEDIADB_LIST_CACHE_MAX
            or total > budget):
        old_key = next(iter(_MEDIADB_LIST_CACHE))
        _MEDIADB_LIST_CACHE.pop(old_key, None)
        total -= sizes.pop(old_key, 0)


def _invalidate_mediadb_sum_cache() -> None:
    """主动失效 sum 计数缓存（在飞计算完成后不再回填）。"""
    global _MEDIADB_SUM_GENERATION
    _MEDIADB_SUM_GENERATION += 1
    _MEDIADB_SUM_CACHE.clear()


def _invalidate_mediadb_list_cache() -> None:
    """主动失效短缓存（配置写操作已靠 revision 入键失效，此为兜底入口）。

    sum 计数缓存一并失效：配置写后计数口径可能已变，不等 TTL。"""
    _MEDIADB_LIST_CACHE.clear()
    _invalidate_mediadb_sum_cache()


async def _build_mediadb_cards_singleflight(request, viewer: dict,
                                            key: tuple) -> dict:
    """同键并发构造合并为一次（Issue #31 双开闪退）。

    首个请求起飞构造并回填缓存；并发同键请求 shield 等同一
    任务（任一客户端断开不取消构造），各自拿隔离拷贝，合并
    步骤改卡不互相污染。构造失败原样抛出给全部等待者，
    不缓存错误，下次请求可重试。"""
    task = _MEDIADB_BUILD_INFLIGHT.get(key)
    if task is None:
        async def _build():
            # 不同账号双开也串行构造限峰（单次预算 0.8s，
            # 排队最长约一个预算，不翻倍打海报/预暖）。
            global _MEDIADB_BUILD_SEM
            loop = asyncio.get_running_loop()
            if _MEDIADB_BUILD_SEM is None \
                    or _MEDIADB_BUILD_SEM[0] is not loop:
                _MEDIADB_BUILD_SEM = (loop, asyncio.Semaphore(1))
            async with _MEDIADB_BUILD_SEM[1]:
                built = await _app_name(
                    "_build_mediadb_virtual_cards")(request, viewer)
            _mediadb_list_cache_put(key, built)
            return built
        task = asyncio.ensure_future(_build())
        _MEDIADB_BUILD_INFLIGHT[key] = task
        task.add_done_callback(
            lambda _t, k=key: _MEDIADB_BUILD_INFLIGHT.pop(k, None))
    return _copy_mediadb_built(await asyncio.shield(task))


def _schedule_mediadb_refresh(request, viewer: dict, key: tuple) -> bool:
    """SWR 后台刷新：同键单飞，构造成功回填缓存，失败保留旧值。

    request 只被构造路径读 headers 做 ACL 判定，响应后对象仍可读；
    viewer 是已解析的账号 dict。返回是否真的起飞。"""
    if key in _MEDIADB_REFRESHING:
        return False
    _fail_ts = _MEDIADB_REFRESH_FAIL.get(key)
    if (_fail_ts is not None and time.monotonic() - _fail_ts
            < _MEDIADB_REFRESH_FAIL_COOLDOWN_S):
        return False
    _MEDIADB_REFRESHING.add(key)

    async def _refresh():
        try:
            await _build_mediadb_cards_singleflight(request, viewer, key)
            _MEDIADB_REFRESH_FAIL.pop(key, None)
        except (RuntimeError, ValueError, KeyError, TypeError, OSError):
            _MEDIADB_REFRESH_FAIL[key] = time.monotonic()
            while len(_MEDIADB_REFRESH_FAIL) > 512:
                _MEDIADB_REFRESH_FAIL.pop(
                    next(iter(_MEDIADB_REFRESH_FAIL)), None)
            _log.debug("mediadb swr refresh failed", exc_info=True)
        finally:
            _MEDIADB_REFRESHING.discard(key)

    try:
        task = _managed_task(_refresh(), name="mediadb-swr-refresh")
    except RuntimeError:
        _MEDIADB_REFRESHING.discard(key)
        _log.debug("mediadb swr schedule failed", exc_info=True)
        return False

    def _done(done):
        _MEDIADB_REFRESHING.discard(key)
        if not done.cancelled() and done.exception() is not None:
            _log.debug("mediadb swr refresh error: %s", done.exception())

    task.add_done_callback(_done)
    return True


def _kick_chart_refresh_background() -> bool:
    """榜单空缓存时后台刷新一次（不在请求路径等待）。

    chart_cache.refresh 本身单飞；这里再加 60s 冷却，刷新持续失败
    时不让每次进首页都去打豆瓣。返回是否真的触发了。
    """
    global _chart_kick_last
    refresh = getattr(chart_cache, "refresh", None)
    if not callable(refresh) or getattr(chart_cache, "_refreshing", False):
        return False
    now = time.monotonic()
    if now - _chart_kick_last < _CHART_KICK_COOLDOWN_S:
        return False
    _chart_kick_last = now
    _managed_task(refresh(force=True), name="charts-refresh:mediadb")
    return True


def _is_script_lib(s: dict) -> bool:
    return str(s.get("kind") or "") in ("idj", "drpy") \
        or bool(s.get("drpy"))


def _is_drpy_lib(s: dict) -> bool:
    return str(s.get("kind") or "") == "drpy" or bool(s.get("drpy"))


async def _standalone_card_posters(src: dict, deadline: float) -> list[str]:
    """单个独立库的海报：类内串行早停（凑满 8 张即停，保住原有
    网络量），但每类都带统一 deadline——原先这里漏传 deadline，
    每类可再等 1.2s，多个独立库串行时无上限。"""
    scope = src["id"]
    ps: list[str] = []
    try:
        scope_cats = list(catalogmod.CATALOG_CATEGORIES)
        if catalogmod._welfare_on() and src.get("adult"):
            scope_cats.extend((c, catalogmod.catalog_title(c),
                               catalogmod.catalog_mdb(c))
                              for c in catalogmod.WELFARE_CATS)
        for cat, _title, _mdb in scope_cats:
            if time.monotonic() >= deadline:
                _schedule_catalog_card_warm(cat, scope)
                break
            if not catalog.available(cat, scope):
                continue
            for poster in await _catalog_card_posters(
                    cat, scope=scope, limit=8, deadline=deadline):
                if poster not in ps:
                    ps.append(poster)
                if len(ps) >= 8:
                    break
            if len(ps) >= 8:
                break
    except Exception:
        _log.debug("mediadb_list standalone poster lookup failed: scope=%s",
                   scope, exc_info=True)
    return [inj._poster(p) for p in ps]


async def _run_card_poster_jobs(jobs: list, deadline: float) -> list:
    """并行跑全部海报任务，统一 deadline 封顶。

    jobs 为 (卡片 dict, 协程, 任务名) 列表，结果直接填回卡片的
    poster/posters。预算内没跑完的任务不取消：转后台继续补缓存
    并登记，本次先出空海报卡。单个任务异常只空它自己的卡。
    """
    if not jobs:
        return []
    tasks = [asyncio.ensure_future(coro) for _card, coro, _name in jobs]
    # 至少给 100ms：同步构造已吃掉预算时，缓存命中型海报任务
    # 一跑就回（_catalog_card_posters 先查缓存再看 deadline），
    # 不能误杀成空卡；冷任务则在预算点转后台。
    timeout = max(deadline - time.monotonic(), 0.1)
    try:
        done, pending = await asyncio.wait(tasks, timeout=timeout)
    except BaseException:
        for (card, _coro, name), task in zip(jobs, tasks):
            if not task.done():
                _register_background_task(task, name=name)
        raise
    for (card, _coro, name), task in zip(jobs, tasks):
        if task in pending:
            _register_background_task(task, name=name)
            _log.debug("mediadb card poster over budget, background fill: %s",
                       name)
            continue
        if task.cancelled():
            continue
        exc = task.exception()
        if exc is not None:
            _log.debug("mediadb card poster job failed: %s", name,
                       exc_info=exc)
            continue
        ps = task.result() or []
        card["poster"] = ps[0] if ps else ""
        card["posters"] = ps
    return tasks


def _sync_card_posters_batch(jobs: list) -> list:
    """同步海报批量取数（一次 to_thread 算完，禁止逐卡往返）。

    jobs 为 (卡片, 源行, 分类或 None)；分类非空走
    standalone_cat_posters，None 且 dblib 走 dblib.posters，
    zhibo 走 _zhibo_briefs（整批只取一次）。返回与 jobs 同序的
    原始海报引用列表（inj._poster 由调用方在 loop 内统一过）。
    单卡失败只空它自己（此前一卡抛错整页构造失败回退上游）。
    """
    out: list[list] = []
    zhibo_ps = None
    for _card, src, cat in jobs:
        try:
            if cat is not None:
                out.append(list(
                    _standalone_libs.standalone_cat_posters(src, cat, 8)))
            elif str(src.get("kind") or "") == "dblib":
                import dblib as _dblib
                out.append(list(_dblib.posters(src, 8)))
            elif str(src.get("kind") or "") == "poolcat":
                import sourcepool as _pool
                _items, _n = _pool.cat_lib_window(src, 0, 8)
                out.append([t.poster for t in _items if t.poster])
            else:  # zhibo 混合卡
                if zhibo_ps is None:
                    zhibo_ps = [b["poster"] for b in _zhibo_briefs()
                                if b.get("poster")][:8]
                out.append(list(zhibo_ps))
        except (AttributeError, TypeError, ValueError, KeyError,
                OSError, RuntimeError, ImportError):
            _log.debug("mediadb sync card poster batch failed: %s/%s",
                       src.get("id"), cat, exc_info=True)
            out.append([])
    return out


async def _run_sync_card_poster_jobs(jobs: list, deadline: float) -> None:
    """批量同步海报移入一个工作线程，统一 deadline 封顶。

    此前脚本/dblib 分类卡逐卡 await to_thread：80 独立库拆卡
    时上百次串行线程往返且无预算封顶，list 构造被拖长。现整批
    一次 to_thread；预算内未完转后台丢弃结果、本次空海报出卡
    （同 _run_card_poster_jobs 口径，下次刷新命中缓存）。"""
    if not jobs:
        return
    task = asyncio.ensure_future(
        asyncio.to_thread(_sync_card_posters_batch, jobs))
    timeout = max(deadline - time.monotonic(), 0.1)
    try:
        done, pending = await asyncio.wait({task}, timeout=timeout)
    except asyncio.CancelledError:
        if not task.done():
            _register_background_task(task, name="mediadb-sync-posters")
        raise
    if task in pending:
        _register_background_task(task, name="mediadb-sync-posters")
        _log.debug("mediadb sync card posters over budget, empty cards")
        return
    if task.cancelled():
        return
    exc = task.exception()
    if exc is not None:
        _log.debug("mediadb sync card poster batch failed", exc_info=exc)
        return
    for (card, _src, _cat), raw in zip(jobs, task.result() or []):
        ps = [inj._poster(p) for p in raw if p]
        card["poster"] = ps[0] if ps else ""
        card["posters"] = ps


async def _build_mediadb_virtual_cards(request: Request, viewer: dict) -> dict:
    """构造虚拟库卡片（不含官方本地库）：并行海报 + ACL 过滤 +
    自定义排序 + 置顶分组。返回可直接进短缓存的结构。

    卡片顺序/置顶/ACL/红果计数/ai_adult 自愈/直播库注入与原串行
    实现一致，只改海报获取的并发与预算、榜单刷新移出请求路径。
    """
    poster_jobs: list[tuple[dict, object, str]] = []
    try:
        return await _build_mediadb_virtual_cards_inner(
            request, viewer, poster_jobs)
    except BaseException:
        # 构造中途抛错：未启动的海报协程直接关掉，不留 unawaited 警告；
        # 已启动的任务由 _run_card_poster_jobs 转后台登记，不在此列。
        for _card, coro, _name in poster_jobs:
            coro.close()
        raise


async def _build_mediadb_virtual_cards_inner(request: Request, viewer: dict,
                                             poster_jobs: list) -> dict:
    deadline = time.monotonic() + _MEDIADB_CARD_BUDGET_S
    standalone = standalone_sources_active()
    # 按分类建库计划（默认关恒空）：{sid: [cat]}，超上限源回退混合卡。
    cat_plan, _cat_dropped = _standalone_libs.standalone_cat_plan(standalone)
    inserts: list[dict] = []
    # 脚本/dblib 分类卡与 dblib/zhibo 混合卡的同步海报：先收集
    # 占位卡，整批一次 to_thread 填充（见 _run_sync_card_poster_jobs）。
    sync_poster_jobs: list = []

    def _card(guid, title, category):
        card = {"guid": guid, "title": title, "poster": "", "posters": [],
                "category": category, "view_type": 0, "poster_type": 0,
                "refresh_disabled": True}
        inserts.append(card)
        return card

    if t4_browser.sources() and _viewer_can_open_lib(request, T4_LIB_GUID):
        inserts.append(t4_browser.library())
    # 1) 豆瓣真实榜单四库（独立开关 hot_library_enabled）。
    # 只用缓存出卡：冷缓存空海报先出、后台刷新补（原先请求路径
    # 有界等 5s，首页被榜单刷新拖住；App 刷新/下次进首页即有海报）。
    if charts_enabled():
        chart_empty = False
        for cat, _t, _c in chartmod.CHART_CATEGORIES:
            items = chart_cache.items(cat)
            if not items:
                chart_empty = True
            ps = []
            for it in items:
                p = inj._poster(it.get("cover") or "")
                if p:
                    ps.append(p)
                if len(ps) >= 8:
                    break
            # App/TV 首页卡片使用上游兼容的 /online/<token>.jpg。
            ps = [q for q in ps if q.startswith("/online/")]
            card = _card(CHART_LIB_GUIDS[cat], chartmod.chart_cat_title(cat),
                         chartmod.chart_cat_mdb(cat))
            card["poster"] = ps[0] if ps else ""
            card["posters"] = ps
        if chart_empty:
            _kick_chart_refresh_background()
    # 2) 海量分类片库（资源站深翻）；仅在已建立分类路由时展示。
    # 海报并行取、统一预算：缓存命中秒回，冷类有界预热、超时空卡
    # 后台补，绝不让某个慢源拖住整页（TV/App 对该接口超时敏感）。
    _pool_counts = await asyncio.to_thread(_pool_catalog_counts)
    if catalog_enabled() and any(
            catalog.available(c) or _pool_counts.get(c)
            for c, _, _ in catalogmod.CATALOG_CATEGORIES):
        for cat, _t, _c in catalogmod.CATALOG_CATEGORIES:
            if not catalog.available(cat) and not _pool_counts.get(cat):
                continue
            card = _card(CATALOG_LIB_GUIDS[cat],
                         catalogmod.catalog_title(cat),
                         catalogmod.catalog_mdb(cat))
            poster_jobs.append((card, _catalog_card_posters(
                cat, limit=8, deadline=deadline),
                f"mediadb-card-poster:catalog:{cat}"))
    # 福利卡库仅在总开关打开时显示，与普通分类共用同一并行预算。
    if catalogmod._welfare_on():
        for _cat, _title, _mdb in catalogmod.visible_categories():
            if _cat not in catalogmod.WELFARE_CATS or not (
                    catalog.available(_cat) or _pool_counts.get(_cat)):
                continue
            card = _card(CATALOG_LIB_GUIDS[_cat], _title, _mdb)
            poster_jobs.append((card, _catalog_card_posters(
                _cat, limit=8, deadline=deadline),
                f"mediadb-card-poster:catalog:{_cat}"))
    # 3) 单源独立媒体库（用户在管理页为某个源勾选“作为独立媒体库”）
    for s in standalone:
        scope = s["id"]
        if scope in cat_plan:
            # 按分类建库：一分类一张卡替代混合卡。CMS 海报走该
            # 分类单源作用域缓存/有界预热，与海量分类卡同一并行
            # 预算；脚本源不阻塞库列表，后台预暖 home+深翻，海报
            # 只取该分类已缓存条目（不串混合流），下次刷新命中。
            if _is_script_lib(s):
                if _is_drpy_lib(s):
                    _managed_task(providers.drpy_home_warm(
                        s, deep_target=providers.DRPY_PREWARM_TARGET),
                        name=f"script-warm:{scope}")
                else:
                    _managed_task(providers.idj_home_warm(
                        s, deep_target=providers.IDJ_PREWARM_DEEP_TARGET),
                        name=f"idj-warm:{scope}")
            for cat in cat_plan[scope]:
                card = _card(
                    _standalone_libs.standalone_cat_lib_guid(scope, cat),
                    _standalone_libs.standalone_cat_lib_name(s, cat),
                    _standalone_libs.standalone_cat_mdb(s, cat))
                if _is_script_lib(s) or str(s.get("kind") or "") == "dblib":
                    sync_poster_jobs.append((card, s, cat))
                else:
                    poster_jobs.append((card, _catalog_card_posters(
                        cat, scope=scope, limit=8, deadline=deadline),
                        f"mediadb-card-poster:standalone-cat:{scope}:{cat}"))
            continue
        if str(s.get("kind") or "") in ("dblib", "zhibo"):
            card = _card(standalone_lib_guid(scope), standalone_lib_name(s),
                         "Mix")
            sync_poster_jobs.append((card, s, None))
            continue
        if _is_script_lib(s):
            # idj/drpy 独立库首屏不阻塞库列表：立即出卡，后台预暖
            # home+深翻（缓存+单飞），海报取已缓存首屏，下次刷新命中。
            if _is_drpy_lib(s):
                _managed_task(providers.drpy_home_warm(
                    s, deep_target=providers.DRPY_PREWARM_TARGET),
                    name=f"script-warm:{scope}")
                _ps = [inj._poster(x) for x in
                       providers.drpy_cached_posters(s)]
            else:
                _managed_task(providers.idj_home_warm(s, deep_target=providers.IDJ_PREWARM_DEEP_TARGET),
                              name=f"idj-warm:{scope}")
                _ps = []
            _c = _card(standalone_lib_guid(scope), standalone_lib_name(s), "Mix")
            _c["poster"] = _ps[0] if _ps else ""
            _c["posters"] = _ps
            continue
        if not catalog.standalone_available(scope):
            # 用户显式启用的独立库不能因重启或一次路由探测失败而消失；
            # 后台重建路由，当前先展示空海报卡片。
            if catalog.routes_stale(config.enabled_sources()) \
                    and not catalog._refreshing:
                _schedule_routes_refresh()
        card = _card(standalone_lib_guid(scope), standalone_lib_name(s),
                     "Mix")
        poster_jobs.append((card, _standalone_card_posters(s, deadline),
                            f"mediadb-card-poster:standalone:{scope}"))

    # 同步海报整批填充（一次线程往返 + deadline 封顶）。
    await _run_sync_card_poster_jobs(sync_poster_jobs, deadline)

    # 4) 小雅分类媒体库（电影/剧集/综艺/动漫/纪录片/短剧 各一张卡片）
    # >>> PRIVATE:CATVOD
    try:
        import xlib
        for cat in _xlib_active_cats():
            lib = xlib.library
            # 严禁在“媒体库卡片列表”接口触发任何建库：App 首页即调用本接口，
            # 对每个分类 ensure_build 会导致 6 个分类同时并发全盘扫描，刷爆小雅
            # 并推高网盘风控。建库只在用户真正点进某分类列表时增量进行。
            _, total = lib.page(cat["id"], 0, 1)
            # 海报墙：取已索引且已补海报的前若干张（无则留空，后台补全）
            ps = []
            items, _n = lib.page(cat["id"], 0, 40)
            for it in items:
                p = (lib.poster_of(it["id"]) or {}).get("poster")
                if p and p not in ps:
                    ps.append(inj._poster(p))
                if len(ps) >= 8:
                    break
            card = _card(xlib.lib_guid(cat["id"]), cat["title"], cat["mdb"])
            card["poster"] = ps[0] if ps else ""
            card["posters"] = ps
    except Exception as exc:
        _log.warning("inject xlib libs failed: %s", exc)
    # <<< PRIVATE:CATVOD

    # 6) 红果剧场虚拟库：已移除（hgdj_enabled 恒 False），
    # 列表路径不再 kick_refresh，避免每轮扫残留进程。
    if hgdj_enabled() and hgdjmod.total() > 0:
        ps = [q for q in hgdjmod.cached_posters(8)
              if q.startswith("/online/")]
        card = _card(hgdjmod.lib_guid(), hgdjmod.HGDJ_LIB_NAME, "TV")
        card["poster"] = ps[0] if ps else ""
        card["posters"] = ps

    # 全部海报任务并行跑，统一预算封顶（见 _run_card_poster_jobs）。
    jobs = list(poster_jobs)
    poster_jobs.clear()
    await _run_card_poster_jobs(jobs, deadline)

    # —— 统一：为每张虚拟库建立 guid→稳定库键 映射（供显隐/授权/排序）——
    guid2key: dict[str, str] = {T4_LIB_GUID: vlibsmod.K_T4}
    for cat, g in CHART_LIB_GUIDS.items():
        guid2key[g] = vlibsmod.make_key(vlibsmod.K_CHART, cat)
    for cat, g in CATALOG_LIB_GUIDS.items():
        guid2key[g] = vlibsmod.make_key(vlibsmod.K_CATALOG, cat)
    for s in standalone:
        guid2key[standalone_lib_guid(s["id"])] = vlibsmod.make_key(
            vlibsmod.K_STANDALONE, s["id"])
        # 分类卡与父库共用稳定库键：隐藏/授权/排序沿用父库逻辑。
        for cat in cat_plan.get(s["id"], []):
            guid2key[_standalone_libs.standalone_cat_lib_guid(
                s["id"], cat)] = guid2key[standalone_lib_guid(s["id"])]
    # >>> PRIVATE:CATVOD
    try:
        import xlib
        for cat in _xlib_active_cats():
            guid2key[xlib.lib_guid(cat["id"])] = vlibsmod.make_key(
                vlibsmod.K_XLIB, cat["id"])
    except Exception:
        _log.debug("mediadb_list failed", exc_info=True)
        pass
    # <<< PRIVATE:CATVOD

    # 1) 过滤“管理员隐藏”与“当前账号无权限”的库。快照一次
    # 判定全部卡：account_can_see 每调一次整份 config 深拷贝，
    # 200 卡即 200 次深拷贝冻 loop；ViewerContext.can_see 与其
    # 语义一致（account_can_see 本身即建快照后调 can_see）。
    _snap = vlibsmod.ViewerContext.for_user(viewer)
    visible = []
    for d in inserts:
        key = guid2key.get(d["guid"], "")
        if key and not _snap.can_see(key):
            continue
        visible.append(d)

    # 2) 虚拟库之间按自定义顺序排列（未列出的保持原有次序追加在后）
    order_index = {k: i for i, k in enumerate(vlibsmod.lib_order())}

    def _ko(d):
        return order_index.get(guid2key.get(d["guid"], ""), 10_000_000)

    indexed = [d for d in visible if _ko(d) < 10_000_000]
    tail = [d for d in visible if _ko(d) >= 10_000_000]
    indexed.sort(key=_ko)
    visible = indexed + tail

    # 3) 置顶分组与 sort_num（与本地库的相对位置在合并时按 placement 插）
    pinned_set = config.pinned_lib_guids()
    pinned = [d for d in visible if d["guid"] in pinned_set]
    rest = [d for d in visible if d["guid"] not in pinned_set]
    placement = vlibsmod.lib_placement_default()
    for i, d in enumerate(pinned):
        d["sort_num"] = 20_000_000 - i
    if placement == "back":
        for d in rest:
            d["sort_num"] = 0
    else:  # front / after
        for i, d in enumerate(rest):
            d["sort_num"] = 10_000_000 - i
    return {"pinned": pinned, "rest": rest, "placement": placement,
            "anchor": vlibsmod.lib_anchor(), "inserted": len(inserts)}



# mediadb/list 官方上游段预算与陈旧缓存（修 bug「mediadb/list
# 间歇 8 秒超时」）：此前先无预算透传官方（上游 client 超时
# 120s），官方忙/冷时整接口挂住，客户端 8s 连接超时连发重试
# 放大拥塞；虚拟库段本已有短缓存/SWR/单飞。现官方段同账号
# 单飞 + 3s 预算，超时先回上次成功本地库列表（陈旧 ≤300s）
# + 虚拟库，后台上游任务继续跑完回填缓存；无陈旧则只回
# 虚拟库（既有官方失败兜底口径）。未知身份不缓存不单飞，
# 防识别失败时跨账号串本地库列表。
_MEDIADB_UPSTREAM_BUDGET_S = 3.0
_MEDIADB_UPSTREAM_STALE_S = 300.0
_MEDIADB_UPSTREAM_CACHE: dict[tuple, tuple[float, dict]] = {}
_MEDIADB_UPSTREAM_INFLIGHT: dict[tuple, asyncio.Task] = {}
_mediadb_diag = {"upstream_ok": 0, "upstream_timeout": 0,
                 "upstream_stale_hit": 0, "upstream_singleflight_join": 0,
                 "upstream_last_ms": 0, "upstream_max_ms": 0}


def mediadb_diag() -> dict:
    """mediadb/list 上游段诊断（脱敏计数/耗时，无账号信息）。"""
    return {**_mediadb_diag,
            "upstream_budget_s": _MEDIADB_UPSTREAM_BUDGET_S,
            "upstream_cached_scopes": len(_MEDIADB_UPSTREAM_CACHE)}


def _mediadb_scope(viewer: dict) -> tuple | None:
    guid = str((viewer or {}).get("guid") or "")
    if (viewer or {}).get("known") and guid:
        return ("known", guid, bool(viewer.get("is_admin")))
    return None


async def _mediadb_upstream_payload(request, viewer: dict):
    """取官方 mediadb/list payload（预算/单飞/陈旧缓存见上）。

    返回 payload dict 或 None（官方失败且无陈旧，调用方走
    虚拟库兜底）。"""
    scope = _mediadb_scope(viewer)

    async def _fetch():
        started = time.monotonic()
        upstream = await forward_upstream(request)
        payload = await _json_from_upstream(upstream)
        ms = int((time.monotonic() - started) * 1000)
        _mediadb_diag["upstream_last_ms"] = ms
        _mediadb_diag["upstream_max_ms"] = max(
            _mediadb_diag["upstream_max_ms"], ms)
        if isinstance(payload, dict) and payload.get("code") == 0 \
                and isinstance(payload.get("data"), list):
            _mediadb_diag["upstream_ok"] += 1
            if scope is not None:
                if len(_MEDIADB_UPSTREAM_CACHE) > 64:
                    _MEDIADB_UPSTREAM_CACHE.clear()
                _MEDIADB_UPSTREAM_CACHE[scope] = (
                    time.monotonic(), copy.deepcopy(payload))
        return payload

    if scope is None:
        try:
            return await asyncio.wait_for(
                _fetch(), timeout=_MEDIADB_UPSTREAM_BUDGET_S)
        except asyncio.TimeoutError:
            _mediadb_diag["upstream_timeout"] += 1
            return None
    task = _MEDIADB_UPSTREAM_INFLIGHT.get(scope)
    if task is None:
        task = asyncio.ensure_future(_fetch())
        _MEDIADB_UPSTREAM_INFLIGHT[scope] = task
        task.add_done_callback(
            lambda _t, k=scope: _MEDIADB_UPSTREAM_INFLIGHT.pop(k, None))
    else:
        _mediadb_diag["upstream_singleflight_join"] += 1
    try:
        return await asyncio.wait_for(
            asyncio.shield(task), timeout=_MEDIADB_UPSTREAM_BUDGET_S)
    except asyncio.TimeoutError:
        _mediadb_diag["upstream_timeout"] += 1
        hit = _MEDIADB_UPSTREAM_CACHE.get(scope)
        if hit is not None and \
                time.monotonic() - hit[0] < _MEDIADB_UPSTREAM_STALE_S:
            _mediadb_diag["upstream_stale_hit"] += 1
            _log.warning(
                "mediadb/list upstream over %.1fs budget, "
                "serving stale local libs age=%.0fs",
                _MEDIADB_UPSTREAM_BUDGET_S,
                time.monotonic() - hit[0])
            return copy.deepcopy(hit[1])
        _log.warning(
            "mediadb/list upstream over %.1fs budget, no stale cache",
            _MEDIADB_UPSTREAM_BUDGET_S)
        return None
    except Exception:
        _log.debug("mediadb upstream fetch failed", exc_info=True)
        hit = _MEDIADB_UPSTREAM_CACHE.get(scope)
        if hit is not None and \
                time.monotonic() - hit[0] < _MEDIADB_UPSTREAM_STALE_S:
            _mediadb_diag["upstream_stale_hit"] += 1
            return copy.deepcopy(hit[1])
        return None

async def mediadb_list_impl(request: Request):
    # 热门四库与海量四库各有独立开关；两类都关时才完全不注入（单源独立库
    # 仍应展示，故这里只判断“聚合四库”开关）。
    if not any_virtual_lib_enabled():
        return await forward_upstream(request)
    # 当前账号（用于按账号显隐；识别失败按默认开关处理，管理员始终可见）
    viewer = fnusersmod.resolve(request)
    # 官方段带预算/单飞/陈旧缓存（见 _mediadb_upstream_payload），
    # 不再无预算等官方 120s 超时拖住整接口。
    payload = await _mediadb_upstream_payload(request, viewer)
    dbs = payload.get("data") if payload else None
    vlib_guids = _all_virtual_lib_guids()
    # 官方该接口偶发鉴权/抖动失败（TV 端会整体“加载失败”）。只要拿到过有效列表，
    # 或本次列表为空，都用本地虚拟库补全；官方失败则只返回我们的虚拟库，不把错误透传给 App。
    if isinstance(dbs, list) and any(d.get("guid") in vlib_guids for d in dbs):
        # 上游里残留的虚拟库：只按当前账号显隐过滤后直接返回（不重建、不重排）。
        kept = [d for d in dbs
                if (d.get("guid") not in vlib_guids
                    and not _standalone_libs.standalone_cat_of(
                        d.get("guid") or ""))
                or _can_open_lib_or_cat(request, d.get("guid"))]
        if len(kept) != len(dbs):
            payload["data"] = kept
        return JSONResponse(payload)
    if not isinstance(dbs, list):
        if not (payload and payload.get("code") == 0):
            dbs = []  # 官方失败：以我们的虚拟库兜底
        else:
            return JSONResponse(payload)
    try:
        # 短缓存只缓存虚拟库构造结果（按账号 scope 分键），官方本地库
        # 列表每请求新鲜合并，官方个人数据不进缓存、不会串号。
        cache_key = _mediadb_list_cache_key(viewer)
        built = _mediadb_list_cache_get(cache_key)
        if built is None:
            # SWR（⑦）：过期 30s 内先回旧卡片、后台单飞刷新，
            # 本请求不等构造；无旧值/超窗才同步构造。
            built = _mediadb_list_cache_get_stale(cache_key)
            if built is not None:
                _schedule_mediadb_refresh(request, viewer, cache_key)
            else:
                # 冷缓存单飞：双开同键只构造一次（Issue #31），
                # 构造成功才入缓存，异常走下方兜底、错误不缓存。
                built = await _build_mediadb_cards_singleflight(
                    request, viewer, cache_key)
        pinned, rest = built["pinned"], built["rest"]
        placement = built["placement"]
        # 置顶与相对本地库的位置：front=之前；back=之后；after=插到指定本地库之后。
        # 置顶库（pinned_libs）插到列表最前并给较大 sort_num；未置顶的虚拟库仍排在
        # 官方本地库之前（front 时），但置于置顶组之后。客户端按返回顺序/ sort_num 展示。
        if placement == "back":
            dbs.extend(pinned + rest)
        elif placement == "after":
            anchor = built["anchor"]
            pos = next((i for i, d in enumerate(dbs)
                        if d.get("guid") == anchor), -1)
            block = pinned + rest
            if pos >= 0:
                for d in reversed(block):
                    dbs.insert(pos + 1, d)
            else:
                # 锚点库不存在（被删/改名）→ 兜底放到本地库之后
                dbs.extend(block)
        else:  # front
            dbs[0:0] = rest
            dbs[0:0] = pinned
        if not isinstance(payload, dict):
            payload = {"code": 0, "msg": "", "data": []}
        dbs = _dedupe_media_cards(dbs)
        # 官方该接口失败时我们用虚拟库兜底，必须把整体码改为成功，否则 App 直接报错
        if payload.get("code") != 0:
            payload["code"] = 0
            payload["msg"] = ""
        payload["data"] = dbs
        # TV 诊断：记录是哪端、注入了几个虚拟库、上游状态。TV 端“有时不显示”
        # 时看这条日志就能区分：是上游失败、注入抛错，还是 TV 根本没调到这里。
        # 高频：每 100 次采样 1 条 info，其余记 debug（upstream_code 到这里恒为 0，
        # 见上方的失败兜底改码，诊断价值已有限）。
        _emit = _log.info if _sampled_log("mediadb_list") else _log.debug
        _emit("mediadb/list client=%s inserted=%d upstream_code=%s total=%d",
              _client_of(request).kind, built["inserted"],
              payload.get("code") if isinstance(payload, dict) else "?",
              len(dbs))
        return JSONResponse(payload)
    except Exception as exc:
        _log.warning("inject virtual mediadb failed: client=%s err=%s",
                     _client_of(request).kind, exc)
        if isinstance(payload, dict):
            return JSONResponse(payload)
        return JSONResponse({"code": 0, "msg": "", "data": []})


async def mdb_detail_impl(guid: str, request: Request):
    """App（Flutter）打开媒体库前会用 /mdb/<guid> 校验库是否存在。

    网页版不调此接口，所以此前仅网页能打开虚拟库；这里为 8 个虚拟库返回与
    官方同构的库元数据，否则官方后端返回 code=-6，App 提示「此媒体库不存在」。
    """
    # —— 媒体库可见权限 ——：无权看到的库按不存在处理，直接回 -6，不暴露该库存在。
    # T4 选片库也在虚拟库集合里，同样受限。分类库按父独立库判定。
    if not _can_open_lib_or_cat(request, guid):
        return JSONResponse({"code": -6, "msg": "此媒体库不存在", "data": None})

    if guid == T4_LIB_GUID:
        return JSONResponse({"code": 0, "msg": "", "data": t4_browser.library(detail=True)})
    async def posters_for(items: list[str], n: int = 8) -> list[str]:
        ps = []
        for cover in items:
            p = inj._poster(cover)
            if p:
                ps.append(p)
            if len(ps) >= n:
                break
        return ps

    vguid = None
    if guid in CHART_GUID_CAT:
        cat = CHART_GUID_CAT[guid]
        try:
            posters = await posters_for([it.get("cover") or ""
                                         for it in chart_cache.items(cat)])
        except Exception:
            _log.debug("mdb_detail failed: guid=%s", guid, exc_info=True)
            posters = []
        payload = {
            "guid": guid,
            "name": chartmod.chart_cat_title(cat),
            "category": chartmod.chart_cat_mdb(cat),
            "dir_list": [], "lan": "zh-CN", "auto_scrap_subtitle": 0,
            "include_adult": False, "subtitle_lan": "zh-CN",
            "poster": posters[0] if posters else "",
            "poster_type": 0, "posters": posters,
            "view_type": 0, "last_update_time": 0, "sort_num": 0,
            "auto_progress_thumb": 0, "skip_filesize": 0,
            "prefer_local_nfo": 0, "refresh_disabled": True,
        }
        return JSONResponse({"code": 0, "msg": "", "data": payload})

    if guid in CATALOG_GUID_CAT:
        cat = CATALOG_GUID_CAT[guid]
        posters = []
        try:
            if catalog.available(cat):
                posters = [inj._poster(p)
                           for p in catalog.cached_page_posters(cat, 8)]
        except Exception:
            _log.debug("mdb_detail failed: guid=%s", guid, exc_info=True)
            posters = []
        payload = {
            "guid": guid,
            "name": catalogmod.catalog_title(cat),
            "category": catalogmod.catalog_mdb(cat),
            "dir_list": [], "lan": "zh-CN", "auto_scrap_subtitle": 0,
            "include_adult": False, "subtitle_lan": "zh-CN",
            "poster": posters[0] if posters else "",
            "poster_type": 0, "posters": posters,
            "view_type": 0, "last_update_time": 0, "sort_num": 0,
            "auto_progress_thumb": 0, "skip_filesize": 0,
            "prefer_local_nfo": 0, "refresh_disabled": True,
        }
        return JSONResponse({"code": 0, "msg": "", "data": payload})


    # 红果短剧伪媒体库元数据
    if guid == hgdjmod.lib_guid() and hgdj_enabled():
        covers = hgdjmod.cached_posters(12)
        n = hgdjmod.total()
        payload = {
            "guid": guid,
            "name": hgdjmod.HGDJ_LIB_NAME,
            "category": "TV",
            "dir_list": [], "lan": "zh-CN", "auto_scrap_subtitle": 0,
            "include_adult": False, "subtitle_lan": "zh-CN",
            "poster": covers[0] if covers else "",
            "poster_type": 0, "posters": covers,
            "view_type": 0, "last_update_time": 0, "sort_num": 0,
            "auto_progress_thumb": 0, "skip_filesize": 0,
            "prefer_local_nfo": 0, "refresh_disabled": True,
        }
        return JSONResponse({"code": 0, "msg": "", "data": payload})


    # 独立库分类库（按分类建库）：父源仍是启用独立库才出元数据；
    # 开关关掉后旧卡直达仍可解析，避免孤儿卡报错（ACL 已按父库把关）。
    cat_lib = _standalone_libs.standalone_cat_of(guid)
    if cat_lib:
        sid, cat = cat_lib
        src = next((s for s in standalone_sources_active()
                    if s["id"] == sid), None)
        if src is not None:
            posters = [inj._poster(p) for p in
                       await asyncio.to_thread(
                           _standalone_libs.standalone_cat_posters,
                           src, cat, 8) if p]
            payload = {
                "guid": guid,
                "name": _standalone_libs.standalone_cat_lib_name(src, cat),
                "category": _standalone_libs.standalone_cat_mdb(src, cat),
                "dir_list": [], "lan": "zh-CN", "auto_scrap_subtitle": 0,
                "include_adult": False, "subtitle_lan": "zh-CN",
                "poster": posters[0] if posters else "",
                "poster_type": 0, "posters": posters,
                "view_type": 0, "last_update_time": 0, "sort_num": 0,
                "auto_progress_thumb": 0, "skip_filesize": 0,
                "prefer_local_nfo": 0, "refresh_disabled": True,
            }
            return JSONResponse({"code": 0, "msg": "", "data": payload})

    # 单源独立媒体库
    sscope = standalone_source_of(guid)
    if sscope and any(s["id"] == sscope for s in standalone_sources_active()):
        src = next((s for s in standalone_sources_active()
                    if s["id"] == sscope), {}) or next(
            (s for s in config.all_sources() if s["id"] == sscope), {})
        if str(src.get("kind") or "") == "dblib":
            import dblib as _dblib
            posters = [inj._poster(x) for x in await asyncio.to_thread(
                _dblib.posters, src, 8) if x]
            payload = {
                "guid": guid, "name": standalone_lib_name(src),
                "category": "Mix", "dir_list": [], "lan": "zh-CN",
                "auto_scrap_subtitle": 0, "include_adult": False,
                "subtitle_lan": "zh-CN",
                "poster": posters[0] if posters else "",
                "poster_type": 0, "posters": posters, "view_type": 0,
                "last_update_time": 0, "sort_num": 0,
                "auto_progress_thumb": 0, "skip_filesize": 0,
                "prefer_local_nfo": 0, "refresh_disabled": True,
            }
            return JSONResponse({"code": 0, "msg": "", "data": payload})
        if str(src.get("kind") or "") == "zhibo":
            posters = [inj._poster(b["poster"]) for b in await asyncio.to_thread(_zhibo_briefs)
                       if b.get("poster")][:8]
            payload = {
                "guid": guid, "name": standalone_lib_name(src),
                "category": "Mix", "dir_list": [], "lan": "zh-CN",
                "auto_scrap_subtitle": 0, "include_adult": False,
                "subtitle_lan": "zh-CN", "poster": posters[0] if posters else "",
                "poster_type": 0, "posters": posters, "view_type": 0,
                "last_update_time": 0, "sort_num": 0,
                "auto_progress_thumb": 0, "skip_filesize": 0,
                "prefer_local_nfo": 0, "refresh_disabled": True,
            }
            return JSONResponse({"code": 0, "msg": "", "data": payload})
        if str(src.get("kind") or "") == "poolcat":
            import sourcepool as _pool
            _items, _n = await asyncio.to_thread(
                _pool.cat_lib_window, src, 0, 8)
            posters = [inj._poster(t.poster) for t in _items
                       if t.poster][:8]
            payload = {
                "guid": guid, "name": standalone_lib_name(src),
                "category": "Mix", "dir_list": [], "lan": "zh-CN",
                "auto_scrap_subtitle": 0, "include_adult": False,
                "subtitle_lan": "zh-CN",
                "poster": posters[0] if posters else "",
                "poster_type": 0, "posters": posters, "view_type": 0,
                "last_update_time": 0, "sort_num": 0,
                "auto_progress_thumb": 0, "skip_filesize": 0,
                "prefer_local_nfo": 0, "refresh_disabled": True,
            }
            return JSONResponse({"code": 0, "msg": "", "data": payload})
        if _is_script_lib(src):
            try:
                if _is_drpy_lib(src):
                    titles, _n = await providers.drpy_standalone_window(
                        src, 0, 12, wait=_CATALOG_WINDOW_WAIT)
                else:
                    titles = await providers.idj_home_quick(
                        src, limit=12, wait=_CATALOG_WINDOW_WAIT)
                posters = [inj._poster(t.poster) for t in titles if t.poster][:8]
            except (AttributeError, KeyError, TypeError, ValueError):
                _log.debug("idj home posters failed", exc_info=True)
                posters = []
            payload = {
                "guid": guid, "name": standalone_lib_name(src),
                "category": "Mix", "dir_list": [], "lan": "zh-CN",
                "auto_scrap_subtitle": 0, "include_adult": False,
                "subtitle_lan": "zh-CN", "poster": posters[0] if posters else "",
                "poster_type": 0, "posters": posters, "view_type": 0,
                "last_update_time": 0, "sort_num": 0,
                "auto_progress_thumb": 0, "skip_filesize": 0,
                "prefer_local_nfo": 0, "refresh_disabled": True,
            }
            return JSONResponse({"code": 0, "msg": "", "data": payload})
        posters = []
        try:
            ps: list[str] = []
            for cat in list(catalogmod.CATALOG_CATEGORIES):
                if catalog.available(cat, sscope):
                    for p in catalog.cached_page_posters(cat, 8, sscope):
                        if p not in ps:
                            ps.append(p)
                    if len(ps) >= 8:
                        break
            posters = [inj._poster(p) for p in ps[:8]]
        except Exception:
            _log.debug("mdb_detail failed: guid=%s", guid, exc_info=True)
            posters = []
        payload = {
            "guid": guid, "name": standalone_lib_name(src),
            "category": "Mix",
            "dir_list": [], "lan": "zh-CN", "auto_scrap_subtitle": 0,
            "include_adult": False, "subtitle_lan": "zh-CN",
            "poster": posters[0] if posters else "",
            "poster_type": 0, "posters": posters,
            "view_type": 0, "last_update_time": 0, "sort_num": 0,
            "auto_progress_thumb": 0, "skip_filesize": 0,
            "prefer_local_nfo": 0, "refresh_disabled": True,
        }
        return JSONResponse({"code": 0, "msg": "", "data": payload})

    # 小雅分类媒体库
    # >>> PRIVATE:CATVOD
    xcat = _xlib_cat(guid)
    if xcat:
        import xlib
        xlib.library.ensure_build(xcat["id"])
        ps: list[str] = []
        items, _n = xlib.library.page(xcat["id"], 0, 40)
        for it in items:
            p = (xlib.library.poster_of(it["id"]) or {}).get("poster")
            if p and p not in ps:
                ps.append(inj._poster(p))
            if len(ps) >= 8:
                break
        payload = {
            "guid": guid, "name": xcat["title"], "category": xcat["mdb"],
            "dir_list": [], "lan": "zh-CN", "auto_scrap_subtitle": 0,
            "include_adult": False, "subtitle_lan": "zh-CN",
            "poster": ps[0] if ps else "",
            "poster_type": 0, "posters": ps,
            "view_type": 0, "last_update_time": 0, "sort_num": 0,
            "auto_progress_thumb": 0, "skip_filesize": 0,
            "prefer_local_nfo": 0, "refresh_disabled": True,
        }
        return JSONResponse({"code": 0, "msg": "", "data": payload})
    # <<< PRIVATE:CATVOD

    # 兼容旧热门库 guid
    if is_hot_guid(guid):
        cat = HOT_GUID_CAT.get(guid) or ("tv" if guid == HOT_LEGACY_GUID else "movie")
        return JSONResponse({"code": 0, "msg": "", "data": {
            "guid": guid, "name": chartmod.chart_cat_title(cat),
            "category": chartmod.chart_cat_mdb(cat),
            "dir_list": [], "lan": "zh-CN", "auto_scrap_subtitle": 0,
            "include_adult": False, "subtitle_lan": "zh-CN",
            "poster": "", "poster_type": 0, "posters": [],
            "view_type": 0, "last_update_time": 0, "sort_num": 0,
            "auto_progress_thumb": 0, "skip_filesize": 0,
            "prefer_local_nfo": 0, "refresh_disabled": True}})

    return await forward_upstream(request)


def _sum_counts_sync(standalone, charts_on, catalog_on, welfare_on,
                     t4_count):
    """虚拟库计数批量同步计算（整体移入一个工作线程执行）。

    返回 (counts, total_added, cat_plan, guid_keys, warms)：
    counts 为 ACL 过滤前 guid→n（n>0 才入，与原逐项写 payload
    口径一致），guid_keys 为 guid→稳定库键（缓存外 ACL 过滤
    用，分类卡与父库同键），warms 为需在 loop 内点火预暖的
    脚本源行。计数口径与原实现逐项一致，只改执行方式：此前
    逐源逐分类串行 await to_thread + 大量 catalog.total 在
    loop 内同步扫（dense_count 还逐次扫 dense/blocked），
    200 源/80 独立库压测 sum p50 12.8s 冻 loop。
    """
    counts: dict[str, int] = {}
    guid_keys: dict[str, str] = {}
    total_added = 0
    warms: list[dict] = []

    def _add(guid, n, key):
        nonlocal total_added
        n = int(n or 0)
        if n:
            counts[guid] = n
            guid_keys[guid] = key
            total_added += n

    if t4_count:
        _add(T4_LIB_GUID, t4_count, vlibsmod.K_T4)
    if charts_on:
        for cat, _t, _c in chartmod.CHART_CATEGORIES:
            _add(CHART_LIB_GUIDS[cat], len(chart_cache.items(cat)),
                 vlibsmod.make_key(vlibsmod.K_CHART, cat))
    _pool_counts = _pool_catalog_counts()
    if catalog_on:
        for cat, _t, _c in catalogmod.CATALOG_CATEGORIES:
            if catalog.available(cat) or _pool_counts.get(cat):
                _add(CATALOG_LIB_GUIDS[cat],
                     (catalog.total(cat) if catalog.available(cat) else 0)
                     + _pool_counts.get(cat, 0),
                     vlibsmod.make_key(vlibsmod.K_CATALOG, cat))
    # 扩展库独立开关自己的计数（独立于海量主开关）；源池成人
    # 只在福利开关开时并入成人虚拟库（counts 已门控）。
    if welfare_on:
        for _wcat in catalogmod.WELFARE_CATS:
            if catalog.available(_wcat) or _pool_counts.get(_wcat):
                _add(CATALOG_LIB_GUIDS[_wcat],
                     (catalog.total(_wcat)
                      if catalog.available(_wcat) else 0)
                     + _pool_counts.get(_wcat, 0),
                     vlibsmod.make_key(vlibsmod.K_CATALOG, _wcat))
    cat_plan, _cat_dropped = _standalone_libs.standalone_cat_plan(
        standalone)
    for s in standalone:
        scope = s["id"]
        key = vlibsmod.make_key(vlibsmod.K_STANDALONE, scope)
        if scope in cat_plan:
            # 按分类建库计数与卡片同一计划：CMS 报单源作用域
            # 总数，脚本源报该分类已物化数并后台预暖（同混合库
            # sum 口径，冷缓存下次 sum 命中）。
            if _is_script_lib(s):
                warms.append(s)
            cats = cat_plan[scope]
            for cat, n in zip(cats, _standalone_libs.
                              standalone_cat_counts_batch(
                                  [(s, c) for c in cats])):
                _add(_standalone_libs.standalone_cat_lib_guid(scope, cat),
                     n, key)
            continue
        if str(s.get("kind") or "") == "dblib":
            import dblib as _dblib
            _add(standalone_lib_guid(scope), _dblib.count(s), key)
            continue
        if str(s.get("kind") or "") == "zhibo":
            import zhibo as _zb
            _add(standalone_lib_guid(scope), _zb.total(), key)
            continue
        if str(s.get("kind") or "") == "poolcat":
            import sourcepool as _pool
            _add(standalone_lib_guid(scope), _pool.cat_lib_count(s), key)
            continue
        if _is_script_lib(s):
            # idj/drpy 独立库计数走 home 缓存：此前只认 catalog
            # 路由，独立库 sum 恒缺失，库卡显 0/无计数像没数据。
            # 缓存冷时后台预暖，下次 sum 命中。
            warms.append(s)
            if _is_drpy_lib(s):
                n = providers.drpy_cached_count(s)
            else:
                n = providers.idj_home_cached_count(s)
            _add(standalone_lib_guid(scope), n, key)
            continue
        if scope == "hongguo":
            # 红果计数只报实际数（引擎片单/已物化），不报
            # catalog 占位 10000；为 0 时不写计数，点入照常深翻。
            _add(standalone_lib_guid(scope),
                 _hongguo_standalone_count(), key)
            continue
        if catalog.standalone_available(scope):
            pool = list(catalogmod.CATALOG_CATEGORIES)
            if welfare_on and s.get("adult"):
                pool = pool + [(c, "", "") for c in catalogmod.WELFARE_CATS]
            _add(standalone_lib_guid(scope),
                 sum(catalog.total(c, scope) for c, _, _ in pool), key)
    # >>> PRIVATE:CATVOD
    try:
        import xlib
        for cat in _xlib_active_cats():
            _, n = xlib.library.page(cat["id"], 0, 1)
            _add(xlib.lib_guid(cat["id"]), n,
                 vlibsmod.make_key(vlibsmod.K_XLIB, cat["id"]))
    except Exception:
        _log.debug("mediadb_sum failed", exc_info=True)
        pass
    # <<< PRIVATE:CATVOD
    return counts, total_added, cat_plan, guid_keys, warms


def _mediadb_sum_cache_key(standalone, charts_on, catalog_on,
                           welfare_on, t4_count) -> tuple:
    """sum 计数缓存键：配置代际/源指纹/失效集 + 开关快照 +
    独立库集合指纹。与查看者无关（ACL 在缓存外过滤）。"""
    try:
        import app as _app
        cfg_obj = _app.config
    except (ImportError, AttributeError):
        _log.debug("mediadb sum cache key config obj failed",
                   exc_info=True)
        cfg_obj = config
    try:
        sources_fp = _mediadb_sources_fingerprint(cfg_obj)
    except (AttributeError, TypeError, ValueError):
        _log.debug("mediadb sum cache key sources fp failed",
                   exc_info=True)
        sources_fp = ""

    def _src_fp(s):
        db_cats = tuple(
            (str(row[0]), row[1] if len(row) > 1 else None)
            for row in (s.get("db_categories") or [])
            if isinstance(row, (list, tuple)) and row)
        return (str(s.get("id") or ""), str(s.get("kind") or ""),
                bool(s.get("adult")), bool(s.get("drpy")), db_cats)

    return (
        getattr(cfg_obj, "revision", None), sources_fp,
        _mediadb_blocked_fingerprint(),
        bool(charts_on), bool(catalog_on), bool(welfare_on),
        _standalone_libs.standalone_cat_libs_enabled(),
        _standalone_libs.standalone_cat_libs_max(),
        int(t4_count or 0),
        tuple(_src_fp(s) for s in standalone),
    )


async def _mediadb_sum_counts(key, standalone, charts_on, catalog_on,
                              welfare_on, t4_count):
    """取 sum 计数（短 TTL 缓存 + 同键单飞）。

    返回 (counts, total_added, cat_plan, guid_keys)，均为缓存
    共享对象，调用方只读（合并进 payload 时逐项写入，不改
    缓存本体）。计算失败不入缓存、异常透传全部等待者，下次
    请求重试。脚本预暖只在真正计算那次点火（缓存命中不重复
    点火，warm 本身有缓存+单飞，TTL 后重算再点火补数）。"""
    hit = _MEDIADB_SUM_CACHE.get(key)
    if hit is not None and time.monotonic() - hit[0] \
            < _MEDIADB_SUM_CACHE_TTL_S:
        return hit[1]
    task = _MEDIADB_SUM_INFLIGHT.get(key)
    if task is not None and task.done():
        # 已结束但回调未清（或失败）：不复用旧结果/旧异常。
        _MEDIADB_SUM_INFLIGHT.pop(key, None)
        task = None
    if task is None:
        generation = _MEDIADB_SUM_GENERATION

        async def _compute():
            counts, total_added, cat_plan, guid_keys, warms = \
                await asyncio.to_thread(
                    _sum_counts_sync, standalone, charts_on,
                    catalog_on, welfare_on, t4_count)
            for s in warms:
                scope = s["id"]
                if _is_drpy_lib(s):
                    _managed_task(providers.drpy_home_warm(
                        s, deep_target=providers.DRPY_PREWARM_TARGET),
                        name=f"script-warm:{scope}")
                else:
                    _managed_task(providers.idj_home_warm(
                        s, deep_target=providers.IDJ_PREWARM_DEEP_TARGET),
                        name=f"idj-warm:{scope}")
            result = (counts, total_added, cat_plan, guid_keys)
            if generation == _MEDIADB_SUM_GENERATION:
                now = time.monotonic()
                expired = [k for k, (ts, _v)
                           in _MEDIADB_SUM_CACHE.items()
                           if now - ts >= _MEDIADB_SUM_CACHE_TTL_S]
                for k in expired:
                    _MEDIADB_SUM_CACHE.pop(k, None)
                _MEDIADB_SUM_CACHE[key] = (now, result)
                while len(_MEDIADB_SUM_CACHE) > _MEDIADB_SUM_CACHE_MAX:
                    _MEDIADB_SUM_CACHE.pop(
                        next(iter(_MEDIADB_SUM_CACHE)), None)
            return result

        task = asyncio.ensure_future(_compute())
        _MEDIADB_SUM_INFLIGHT[key] = task

        def _done(done, _key=key, _task=task):
            if _MEDIADB_SUM_INFLIGHT.get(_key) is _task:
                _MEDIADB_SUM_INFLIGHT.pop(_key, None)
            if not done.cancelled() and done.exception() is not None:
                _log.debug("mediadb sum compute failed: %s",
                           done.exception())

        task.add_done_callback(_done)
    return await asyncio.shield(task)


def _sum_hidden_guids(request, data: dict, guid_keys: dict) -> set:
    """payload 内当前账号无权看的虚拟库 guid 集（缓存外 ACL）。

    只判 payload 里实际出现的 guid（此前判全部虚拟库 guid：
    200 源时数千 guid 逐个 _viewer_can_open_lib，每次
    account_can_see 整份 config 深拷贝，是 sum 冻 loop 另一
    主因）。真实请求走 ViewerContext 快照一次判定：guid→键
    优先用计数时登记的 guid_keys（分类卡与父库同键，一源一
    判），上游残留 guid 经每请求 _ViewerCtx 查表反查键；
    语义与 _viewer_can_open_lib 一致（非虚拟库恒可见）。
    request 为 None（无查看者上下文/单测桩）保持原判定入口
    逐 guid 判（含分类卡按父库双保险由 guid_keys 同键覆盖，
    这里对计数 guid 直接判自身、上游 guid 同样判自身）。"""
    if request is None:
        # 分类计数按父库 guid 判定（原双保险口径），同父只判一次；
        # 上游残留分类 guid 经反查同样按父库判。
        decisions: dict[str, bool] = {}
        hidden = set()
        for guid in data:
            if guid == "total":
                continue
            check = guid
            key = guid_keys.get(guid) or ""
            kind, _, ident = key.partition(":")
            if kind == vlibsmod.K_STANDALONE and ident:
                check = standalone_lib_guid(ident)
            elif guid not in guid_keys:
                cat = _standalone_libs.standalone_cat_of(guid)
                if cat:
                    check = standalone_lib_guid(cat[0])
            if check not in decisions:
                decisions[check] = _viewer_can_open_lib(request, check)
            if not decisions[check]:
                hidden.add(guid)
        return hidden
    ctx = _viewer_ctx(request)
    snap = vlibsmod.ViewerContext.for_user(ctx.user)
    hidden = set()
    for guid in data:
        if guid == "total":
            continue
        key = guid_keys.get(guid)
        if key is None:
            key = ctx.vkey_for_guid(guid)
        if key and not snap.can_see(key):
            hidden.add(guid)
    return hidden


async def mediadb_sum_impl(request: Request):
    upstream = await forward_upstream(request)
    if not any_virtual_lib_enabled():
        return upstream
    payload = await _json_from_upstream(upstream)
    if not payload or not isinstance(payload.get("data"), dict):
        return upstream
    # 开关/独立库集合在 loop 内快照一次（进缓存键，防开关或
    # 源集合变化后 TTL 内串旧计数）；重计数整体移工作线程。
    standalone = standalone_sources_active()
    charts_on = charts_enabled()
    catalog_on = catalog_enabled()
    welfare_on = catalogmod._welfare_on()
    t4_count = len(t4_browser.sources() or [])
    key = _mediadb_sum_cache_key(standalone, charts_on, catalog_on,
                                 welfare_on, t4_count)
    counts, total_added, _cat_plan, guid_keys = \
        await _mediadb_sum_counts(key, standalone, charts_on,
                                  catalog_on, welfare_on, t4_count)
    for guid, n in counts.items():
        payload["data"][guid] = n
    # 红果短剧计数（缺省关闭；未载入则为 0）
    if total_added:
        payload["data"]["total"] = int(payload["data"].get("total", 0)) + total_added
    # —— 媒体库可见权限 ——：无权看到的库不露计数（上游数据里若有也一并去掉）。
    # ACL 在计数缓存外每请求判定，缓存跨账号共享不串号。
    hidden = _sum_hidden_guids(request, payload["data"], guid_keys)
    if hidden:
        removed = 0
        for g in hidden:
            v = payload["data"].pop(g, None)
            if isinstance(v, int):
                removed += v
        if removed and "total" in payload["data"]:
            try:
                payload["data"]["total"] = max(0, int(payload["data"]["total"]) - removed)
            except (TypeError, ValueError):
                pass
    return JSONResponse(payload)

# P2 拆分：本段亦已移入 proxy/lib_inject.py（重导出见上）。


# ------------------------------------------------- 二级线路海报墙（移植上游 v1.0.0）
# 上游：proxy/app.py _line_folder_guid / _vod_line_card / _vod_line_detail /
# _vod_line_folder（v1.0.0）。fork 适配点（冻结约束，见 _seeded_media_target）：
# 线路身份只作“选集不串线 + 竞速优先种子”，绝不固定单线、绝不跳过竞速。
# 上游的 _fixed_line=True（play_link 去 auto=1、_pick_episode 优先直出）与
# 冻结的竞速/first-success-wins/吞吐打分/最快线记忆冲突，本移植不搬那一部分。
