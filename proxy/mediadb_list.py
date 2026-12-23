"""mediadb 列表（阶段 3 从 app.py 拆出）。

虚拟库卡片构建、mediadb/list 与 mdb 详情、sum 统计。
路由注册仍在 app.py（保持路由表顺序）。
"""
from __future__ import annotations

import asyncio
import copy
import hashlib
import json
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


def _mediadb_list_cache_key(viewer: dict) -> tuple:
    """短缓存键：账号 scope + 配置代际 + 相关配置指纹。

    账号 scope 必须区分到人：已知账号按 guid+管理员标记，未知身份
    统一一档（account_can_see 对未知身份只看默认开关，与具体是谁
    无关，同档共享不串号）。ACL 只取本账号那一条进指纹，别人改
    授权不误伤本账号缓存。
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
    # 同步 CPU 移出热路径：不再 config.get() 整份深拷贝，只读相关键
    # + all_sources 浅拷贝行（指纹语义不变）。
    try:
        _keys = tuple(_MEDIADB_CFG_KEYS) + (
            "standalone_cat_libs_enabled", "standalone_cat_libs_max",
            "lib_acl")
        _vals = config.read_many(*_keys)
        cfg = dict(zip(_keys, _vals))
        _sources = config.all_sources() or []
    except (AttributeError, TypeError, ValueError):
        _log.debug("mediadb cache key config read failed", exc_info=True)
        cfg = {}
        _sources = []
    relevant = {k: cfg.get(k) for k in _MEDIADB_CFG_KEYS}
    for _k in ("standalone_cat_libs_enabled", "standalone_cat_libs_max"):
        relevant[_k] = cfg.get(_k)
    acl = cfg.get("lib_acl") if isinstance(cfg.get("lib_acl"), dict) else {}
    relevant["lib_acl_viewer"] = acl.get(guid) if scope[0] == "known" else None
    sources = tuple(
        (s.get("id"), s.get("name"), s.get("kind"), bool(s.get("enabled")),
         bool(s.get("standalone")), bool(s.get("adult")), s.get("api"))
        for s in _sources if isinstance(s, dict))
    fingerprint = hashlib.sha256(
        repr((relevant, sources)).encode("utf-8")).hexdigest()[:16]
    return (scope, getattr(config, "revision", None), fingerprint)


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
    # 深拷贝出缓存：合并步骤与调用方不得改到缓存里的卡片。
    return fastjson.deepcopy(value)


def _mediadb_list_cache_get_stale(key: tuple) -> dict | None:
    """SWR 读：过期但仍在 stale 窗口内返回旧值（深拷贝），否则 None。

    新鲜命中仍走 _mediadb_list_cache_get；本函数只供过期先回旧。"""
    hit = _MEDIADB_LIST_CACHE.get(key)
    if hit is None:
        return None
    ts, value = hit
    if time.monotonic() - ts >= (_MEDIADB_LIST_CACHE_TTL_S
                                 + _MEDIADB_LIST_CACHE_STALE_S):
        _MEDIADB_LIST_CACHE.pop(key, None)
        return None
    return fastjson.deepcopy(value)


def _mediadb_list_cache_put(key: tuple, value: dict) -> None:
    now = time.monotonic()
    expired = [k for k, (ts, _v) in _MEDIADB_LIST_CACHE.items()
               if now - ts >= (_MEDIADB_LIST_CACHE_TTL_S
                               + _MEDIADB_LIST_CACHE_STALE_S)]
    for k in expired:
        _MEDIADB_LIST_CACHE.pop(k, None)
    _MEDIADB_LIST_CACHE[key] = (now, fastjson.deepcopy(value))
    while len(_MEDIADB_LIST_CACHE) > _MEDIADB_LIST_CACHE_MAX:
        _MEDIADB_LIST_CACHE.pop(next(iter(_MEDIADB_LIST_CACHE)), None)


def _invalidate_mediadb_list_cache() -> None:
    """主动失效短缓存（配置写操作已靠 revision 入键失效，此为兜底入口）。"""
    _MEDIADB_LIST_CACHE.clear()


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
            built = await _app_name("_build_mediadb_virtual_cards")(request, viewer)
            _mediadb_list_cache_put(key, built)
            _MEDIADB_REFRESH_FAIL.pop(key, None)
        except (RuntimeError, ValueError, KeyError, TypeError, OSError):
            _MEDIADB_REFRESH_FAIL[key] = time.monotonic()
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
    if catalog_enabled() and any(catalog.available(c)
                                 for c, _, _ in catalogmod.CATALOG_CATEGORIES):
        for cat, _t, _c in catalogmod.CATALOG_CATEGORIES:
            if not catalog.available(cat):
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
            if _cat not in catalogmod.WELFARE_CATS \
                    or not catalog.available(_cat):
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
                    ps = [inj._poster(p) for p in
                          await asyncio.to_thread(
                              _standalone_libs.standalone_cat_posters,
                              s, cat, 8) if p]
                    card["poster"] = ps[0] if ps else ""
                    card["posters"] = ps
                else:
                    poster_jobs.append((card, _catalog_card_posters(
                        cat, scope=scope, limit=8, deadline=deadline),
                        f"mediadb-card-poster:standalone-cat:{scope}:{cat}"))
            continue
        if str(s.get("kind") or "") == "dblib":
            import dblib as _dblib
            ps = [inj._poster(x) for x in await asyncio.to_thread(
                _dblib.posters, s, 8) if x]
            card = _card(standalone_lib_guid(scope), standalone_lib_name(s),
                         "Mix")
            card["poster"] = ps[0] if ps else ""
            card["posters"] = ps
            continue
        if str(s.get("kind") or "") == "zhibo":
            briefs = await asyncio.to_thread(_zhibo_briefs)
            ps = [inj._poster(b["poster"]) for b in briefs
                  if b.get("poster")][:8]
            card = _card(standalone_lib_guid(scope), standalone_lib_name(s),
                         "Mix")
            card["poster"] = ps[0] if ps else ""
            card["posters"] = ps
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

    # 1) 过滤“管理员隐藏”与“当前账号无权限”的库
    visible = []
    for d in inserts:
        key = guid2key.get(d["guid"], "")
        if key and not vlibsmod.account_can_see(viewer, key):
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


async def mediadb_list_impl(request: Request):
    upstream = await forward_upstream(request)
    # 热门四库与海量四库各有独立开关；两类都关时才完全不注入（单源独立库
    # 仍应展示，故这里只判断“聚合四库”开关）。
    if not any_virtual_lib_enabled():
        return upstream
    # 当前账号（用于按账号显隐；识别失败按默认开关处理，管理员始终可见）
    viewer = fnusersmod.resolve(request)
    payload = await _json_from_upstream(upstream)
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
        return upstream
    if not isinstance(dbs, list):
        if not (payload and payload.get("code") == 0):
            dbs = []  # 官方失败：以我们的虚拟库兜底
        else:
            return upstream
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
                built = await _app_name("_build_mediadb_virtual_cards")(request, viewer)
                # 构造成功才入缓存：异常走下方兜底返回上游，错误不缓存。
                _mediadb_list_cache_put(cache_key, built)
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
        return upstream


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
        src = next((s for s in config.all_sources() if s["id"] == sscope), {})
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


async def mediadb_sum_impl(request: Request):
    upstream = await forward_upstream(request)
    if not any_virtual_lib_enabled():
        return upstream
    payload = await _json_from_upstream(upstream)
    if not payload or not isinstance(payload.get("data"), dict):
        return upstream
    total_added = 0
    if t4_browser.sources():
        count = len(t4_browser.sources())
        payload["data"][T4_LIB_GUID] = count
        total_added += count
    if charts_enabled():
        for cat, _t, _c in chartmod.CHART_CATEGORIES:
            n = len(chart_cache.items(cat))
            if n:
                payload["data"][CHART_LIB_GUIDS[cat]] = n
                total_added += n
    if catalog_enabled():
        for cat, _t, _c in catalogmod.CATALOG_CATEGORIES:
            if catalog.available(cat):
                n = catalog.total(cat)
                if n:
                    payload["data"][CATALOG_LIB_GUIDS[cat]] = n
                    total_added += n
    # 扩展库独立开关自己的计数（独立于海量主开关）
    for _wcat in catalogmod.WELFARE_CATS:
        if catalogmod._welfare_on() and catalog.available(_wcat):
            n = catalog.total(_wcat)
            if n:
                payload["data"][CATALOG_LIB_GUIDS[_wcat]] = n
                total_added += n
    _standalone_active = standalone_sources_active()
    cat_plan, _cat_dropped = _standalone_libs.standalone_cat_plan(
        _standalone_active)
    for s in _standalone_active:
        scope = s["id"]
        if scope in cat_plan:
            # 按分类建库计数与卡片同一计划：CMS 报单源作用域
            # 总数，脚本源报该分类已物化数并后台预暖（同混合库
            # sum 口径，冷缓存下次 sum 命中）。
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
                n = await asyncio.to_thread(
                    _standalone_libs.standalone_cat_count, s, cat)
                if n:
                    payload["data"][_standalone_libs.standalone_cat_lib_guid(
                        scope, cat)] = n
                    total_added += n
            continue
        if str(s.get("kind") or "") == "dblib":
            import dblib as _dblib
            n = await asyncio.to_thread(_dblib.count, s)
            if n:
                payload["data"][standalone_lib_guid(scope)] = n
                total_added += n
            continue
        if str(s.get("kind") or "") == "zhibo":
            import zhibo as _zb
            n = _zb.total()
            if n:
                payload["data"][standalone_lib_guid(scope)] = n
                total_added += n
            continue
        if _is_script_lib(s):
            # idj/drpy 独立库计数走 home 缓存：此前只认 catalog
            # 路由，独立库 sum 恒缺失，库卡显 0/无计数像没数据。
            # 缓存冷时后台预暖，下次 sum 命中。
            if _is_drpy_lib(s):
                n = providers.drpy_cached_count(s)
                _managed_task(providers.drpy_home_warm(
                    s, deep_target=providers.DRPY_PREWARM_TARGET),
                    name=f"script-warm:{scope}")
            else:
                n = providers.idj_home_cached_count(s)
                _managed_task(providers.idj_home_warm(s, deep_target=providers.IDJ_PREWARM_DEEP_TARGET),
                              name=f"idj-warm:{scope}")
            if n:
                payload["data"][standalone_lib_guid(scope)] = n
                total_added += n
            continue
        if scope == "hongguo":
            # 红果计数只报实际数（引擎片单/已物化），不报
            # catalog 占位 10000；为 0 时不写计数，点入照常深翻。
            n = _hongguo_standalone_count()
            if n:
                payload["data"][standalone_lib_guid(scope)] = n
                total_added += n
            continue
        if catalog.standalone_available(scope):
            pool = list(catalogmod.CATALOG_CATEGORIES)
            if catalogmod._welfare_on() and s.get("adult"):
                pool = pool + [(c, "", "") for c in catalogmod.WELFARE_CATS]
            n = sum(catalog.total(c, scope) for c, _, _ in pool)
            if n:
                payload["data"][standalone_lib_guid(scope)] = n
                total_added += n
    # >>> PRIVATE:CATVOD
    try:
        import xlib
        for cat in _xlib_active_cats():
            _, n = xlib.library.page(cat["id"], 0, 1)
            if n:
                payload["data"][xlib.lib_guid(cat["id"])] = n
                total_added += n
    except Exception:
        _log.debug("mediadb_sum failed", exc_info=True)
        pass
    # <<< PRIVATE:CATVOD
    # 红果短剧计数（缺省关闭；未载入则为 0）
    if total_added:
        payload["data"]["total"] = int(payload["data"].get("total", 0)) + total_added
    # —— 媒体库可见权限 ——：无权看到的库不露计数（上游数据里若有也一并去掉）。
    hidden = {g for g in _all_virtual_lib_guids()
              if not _viewer_can_open_lib(request, g)}
    # 分类库 guid 已在 _all_virtual_lib_guids 内；再按父库判定
    # 补一遍计划内分类（双保险），无权账号不露分类计数。
    for _sid, _cats in cat_plan.items():
        if not _viewer_can_open_lib(request, standalone_lib_guid(_sid)):
            hidden.update(_standalone_libs.standalone_cat_lib_guid(_sid, c)
                          for c in _cats)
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
