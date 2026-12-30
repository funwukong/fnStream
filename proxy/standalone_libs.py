"""standalone/zhibo 库（阶段 3 从 app.py 拆出）。"""
from __future__ import annotations

import asyncio
import hashlib
import json
import time

from fastapi import Request

from fnlog import get_logger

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



_STANDALONE_PREFIX = _AppProxy("_STANDALONE_PREFIX")
_managed_task = _AppProxy("_managed_task")
catalog = _AppProxy("catalog")
catalogmod = _AppProxy("catalogmod")
config = _AppProxy("config")
features = _AppProxy("features")
hgdjmod = _AppProxy("hgdjmod")
import httpx
inj = _AppProxy("inj")
providers = _AppProxy("providers")
store = _AppProxy("store")
t4_browser = _AppProxy("t4_browser")
import threading

def standalone_lib_guid(source_id: str) -> str:
    return hashlib.md5((_STANDALONE_PREFIX + source_id).encode()).hexdigest()


def standalone_source_of(lib_guid: str, _ctx=None) -> str | None:
    """库 guid 反查 source_id；非独立库返回 None。

    传 ``_ctx``（每请求 ``_ViewerCtx``）时走一次建成的查表；不传时
    保持原有逐源扫描。按分类建库的分类库 guid 同样反查到父源
    （ACL/隐藏/播放归属沿用父独立库）；分类本身用
    ``standalone_cat_of`` 取，列表分支须先判分类库再判父库，
    否则分类库会显示父库的混合流。
    """
    if _ctx is not None:
        sid = _ctx._standalone_map().get(lib_guid)
        if sid:
            return sid
        cat = standalone_cat_of(lib_guid)
        return cat[0] if cat else None
    if not lib_guid:
        return None
    try:
        for s in config.all_sources():
            if standalone_lib_guid(s["id"]) == lib_guid:
                return s["id"]
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        # 源配置读取失败（文件损坏/权限）不能让列表接口 500；按非独立库处理，
        # 后续虚拟库分支仍可正常出数。
        _log.debug("standalone_source_of failed: guid=%s", lib_guid,
                   exc_info=True)
        return None
    cat = standalone_cat_of(lib_guid)
    return cat[0] if cat else None


# —— 独立库按分类建库（第 6 项）：一个分类一张库卡，默认关 ——
# 开关开时独立源的混合卡被该源各分类卡替代：CMS 认已建分类路由
# 的大类，脚本源（idj/drpy）认 providers 已缓存的原生分类表
# （非阻塞只读缓存，缓存为空/路由未建/直播保持混合卡不消失，
# 预暖后下次刷新再拆卡）；分类卡与父库共用稳定库键
# standalone:<sid>，显隐/授权/排序沿用父库逻辑，不新增 ACL 键。
# 全局卡数上限防卡片爆炸：超限的源整源回退混合卡（不做半截
# 分类，内容入口不丢）。列表取窗 CMS 走 catalog 单源分类窗、
# 脚本源走 providers.standalone_window_cat 原生分类窗。
_STANDALONE_CAT_LIBS_MAX_DEFAULT = 60
_STANDALONE_CAT_LIBS_MAX_CAP = 200
_cat_guid_cache: dict = {"ids": None, "map": {}}


def standalone_cat_libs_enabled() -> bool:
    try:
        return bool(config.read("standalone_cat_libs_enabled", False))
    except (AttributeError, TypeError, ValueError):
        _log.debug("standalone_cat_libs_enabled failed", exc_info=True)
        return False


def standalone_cat_libs_max() -> int:
    try:
        n = int(config.read("standalone_cat_libs_max",
                            _STANDALONE_CAT_LIBS_MAX_DEFAULT))
    except (AttributeError, TypeError, ValueError):
        _log.debug("standalone_cat_libs_max failed", exc_info=True)
        n = _STANDALONE_CAT_LIBS_MAX_DEFAULT
    return max(1, min(_STANDALONE_CAT_LIBS_MAX_CAP, n))


def standalone_cat_lib_guid(source_id: str, cat: str) -> str:
    return hashlib.md5(
        (_STANDALONE_PREFIX + source_id + ":cat:" + cat).encode()
    ).hexdigest()


def _standalone_known_cats() -> list[str]:
    cats = [c for c, _t, _m in catalogmod.CATALOG_CATEGORIES]
    cats += [c for c in catalogmod.WELFARE_CATS if c not in cats]
    return cats


def _is_script_standalone(src: dict) -> bool:
    return str(src.get("kind") or "") in ("idj", "drpy") \
        or bool(src.get("drpy"))


def _script_cached_cats(src: dict,
                        include_windows: bool = False) -> list[dict]:
    """脚本源已缓存原生分类表（非阻塞；providers 异常降级空表）。"""
    try:
        rows = providers.standalone_cached_categories(
            src, include_windows=include_windows)
    except (AttributeError, TypeError, ValueError, KeyError,
            OSError, RuntimeError):
        _log.debug("script cached cats failed: %s", src.get("id"),
                   exc_info=True)
        return []
    return [r for r in rows or [] if isinstance(r, dict) and r.get("id")]


def _standalone_all_cats(src: dict) -> list[str]:
    """某源可反查的全部 cat：catalog 大类 + 脚本原生分类（含已取窗）。

    大类对脚本源也登记：原生 id 恰为 movie 等时缓存未就绪也能
    反查旧卡；其余原生 id 靠分类缓存枚举（md5 不可逆）。
    """
    cats = _standalone_known_cats()
    if str(src.get("kind") or "") == "dblib":
        # 本地 .db 原生分类（type_name）：导入时已统计进 config 行，
        # 这里只读行内缓存不查库（每请求 ACL 查表都会走到）。
        for row in src.get("db_categories") or []:
            if isinstance(row, (list, tuple)) and row:
                cid = str(row[0])
                if cid not in cats:
                    cats.append(cid)
    if _is_script_standalone(src):
        for row in _script_cached_cats(src, include_windows=True):
            cid = str(row["id"])
            if cid not in cats:
                cats.append(cid)
    return cats


def standalone_cat_of(lib_guid: str) -> tuple[str, str] | None:
    """分类库 guid → (source_id, cat)；非分类库返回 None。

    guid 是纯函数派生，反查表按源 id 集合 + 脚本分类缓存指纹
    缓存（源增删/分类表就绪才重建），与分类路由/开关无关：
    开关关掉后旧卡直达仍可解析（父库 ACL 照常把关），不产生
    孤儿 guid 报错。脚本原生分类未进缓存前其 guid 不可反查，
    调用方按非分类库透传，预暖后自动可解析。
    """
    if not lib_guid:
        return None
    try:
        sources = [s for s in config.all_sources() if s.get("id")]
    except (AttributeError, TypeError, ValueError, OSError):
        _log.debug("standalone_cat_of sources failed", exc_info=True)
        return None
    per_source = [(str(s["id"]), tuple(_standalone_all_cats(s)))
                  for s in sources]
    key = tuple(per_source)
    if _cat_guid_cache["ids"] != key:
        table = {}
        for sid, cats in per_source:
            for cat in cats:
                table[standalone_cat_lib_guid(sid, cat)] = (sid, cat)
        _cat_guid_cache.update({"ids": key, "map": table})
    return _cat_guid_cache["map"].get(lib_guid)


def standalone_cat_guids(source_id: str,
                         src: dict | None = None) -> list[tuple[str, str]]:
    """某源全部可反查分类的 (cat, guid)（与路由/开关无关）。

    供 viewer_acl 查表与 lib_inject 虚拟库集合接线：分类 guid
    全部登记，ACL 才能按父库键判定、sum 隐藏集才完整。调用方
    已有源行时传 src，避免逐源重复 all_sources 扫描。
    """
    if src is None:
        try:
            src = next((s for s in config.all_sources()
                        if str(s.get("id") or "") == str(source_id)),
                       {"id": source_id})
        except (AttributeError, TypeError, ValueError, OSError):
            _log.debug("standalone_cat_guids source failed: %s",
                       source_id, exc_info=True)
            src = {"id": source_id}
    return [(cat, standalone_cat_lib_guid(str(source_id), cat))
            for cat in _standalone_all_cats(src)]


def _is_cms_standalone(src: dict) -> bool:
    """与 providers._source_kind_of 同口径的纯 CMS 判定（不改 providers）。"""
    kind = str(src.get("kind") or "").strip().lower()
    if kind in ("t4", "catvod", "drpy", "spider", "dduo", "idj", "zhibo",
                "dblib"):
        return False
    if src.get("spider_src") or src.get("drpy") or src.get("catvod") \
            or src.get("xsrc"):
        return False
    return str(src.get("api") or "").startswith(("http://", "https://"))


def standalone_cat_candidates(src: dict) -> list[str]:
    """该源可建分类库的分类。

    CMS：分类路由已建才算，福利类需福利开+源 adult。脚本源：
    providers 已缓存原生分类表（非阻塞只读，空表回 [] 保持
    混合卡，预暖后下次刷新拆卡）；原生分类与父库同显隐，
    不另加福利门控（父混合卡本就可见）。直播/其它源不拆。
    """
    scope = str(src.get("id") or "")
    if not scope:
        return []
    if str(src.get("kind") or "") == "dblib":
        return [str(row[0]) for row in (src.get("db_categories") or [])
                if isinstance(row, (list, tuple)) and row]
    if _is_script_standalone(src):
        return [str(r["id"]) for r in _script_cached_cats(src)]
    if not _is_cms_standalone(src):
        return []
    cats = [c for c, _t, _m in catalogmod.CATALOG_CATEGORIES
            if catalog.available(c, scope)]
    if catalogmod._welfare_on() and src.get("adult"):
        cats += [c for c in catalogmod.WELFARE_CATS
                 if catalog.available(c, scope)]
    return cats


def standalone_cat_plan(sources: list[dict]) -> tuple[dict, int]:
    """分类卡分配计划：{source_id: [cat, ...]} 与因上限回退的源数。

    开关关时恒空。按 sources 顺序整源分配：某源分类数超过剩余
    额度时该源回退混合卡并继续看后面的源（小源仍可建），不做
    半截分类。卡片与 sum 计数共用本计划，口径一致。
    """
    if not standalone_cat_libs_enabled():
        return {}, 0
    budget = standalone_cat_libs_max()
    plan: dict[str, list[str]] = {}
    dropped = 0
    for src in sources:
        cats = standalone_cat_candidates(src)
        if not cats:
            continue
        if len(cats) > budget:
            dropped += 1
            continue
        plan[str(src["id"])] = cats
        budget -= len(cats)
    if dropped:
        _log.info("standalone cat libs cap: dropped %d source(s) "
                  "back to mixed card (max=%d)",
                  dropped, standalone_cat_libs_max())
    return plan, dropped


def standalone_cat_lib_name(src: dict, cat: str) -> str:
    base = standalone_lib_name(src)
    title = ""
    if str(src.get("kind") or "") == "dblib":
        title = str(cat)
    elif _is_script_standalone(src):
        # 原生分类名优先（id 恰为 movie 时也不冒充 catalog 大类）；
        # 缓存未就绪时回退大类名/id 本身，旧卡不显「片库」。
        for row in _script_cached_cats(src, include_windows=True):
            if str(row["id"]) == str(cat):
                title = str(row.get("name") or "")
                break
        if not title:
            title = catalogmod.catalog_title(cat) \
                if cat in _standalone_known_cats() else str(cat)
    else:
        title = catalogmod.catalog_title(cat)
    if base.startswith("🔞") and title.startswith("🔞"):
        title = title[len("🔞"):]
    return base + "·" + title


def standalone_cat_mdb(src: dict, cat: str) -> str:
    """分类库 mdb_category：CMS 大类按 catalog 口径，脚本原生 Mix。"""
    if _is_script_standalone(src) or str(src.get("kind") or "") == "dblib":
        return "Mix"
    return catalogmod.catalog_mdb(cat)


def _titles_to_briefs(titles) -> list[dict]:
    """脚本源 OnlineTitle → brief 并落 store（同脚本混合库分支）。"""
    return store.remember_merged([inj.brief_of(t) for t in titles or []])


async def standalone_cat_window(src: dict, cat: str, offset: int,
                                limit: int,
                                wait: float = 6.0) -> tuple[list[dict], int]:
    """分类库窗口取数，返回 (brief 列表, total)。

    CMS 复用 catalog 单源作用域分类窗（与海量库同链，路由未建
    先有界 ensure_source_routes）；脚本源走
    providers.standalone_window_cat 原生分类窗，条目转 brief
    落 store。调用方负责有界等待（wait_for/shield，同 catalog
    分支口径），wait 同步传给脚本窗内层有界等待；条目 brief
    与父独立库同形，详情/选集/播放走既有链路。
    """
    scope = str(src.get("id") or "")
    if str(src.get("kind") or "") == "dblib":
        import dblib as _dblib
        titles, total = await asyncio.to_thread(
            _dblib.window, src, offset, limit, category=cat)
        briefs = await asyncio.to_thread(_titles_to_briefs, titles)
        return briefs, int(total or 0)
    if _is_script_standalone(src):
        titles, total = await providers.standalone_window_cat(
            src, cat, offset, limit, wait=wait)
        briefs = await asyncio.to_thread(_titles_to_briefs, titles)
        return briefs, int(total or 0)
    if cat in catalogmod.WELFARE_CATS and not (
            catalogmod._welfare_on() and src.get("adult")):
        # 福利关/源未标 adult 时旧卡直达不露内容，也不触发探测。
        return [], 0
    if not catalog.available(cat, scope):
        try:
            await asyncio.wait_for(
                asyncio.shield(_managed_task(
                    catalog.ensure_source_routes(src),
                    name=f"standalone-cat-routes:{scope}")),
                timeout=max(0.1, float(wait)))
        except (asyncio.TimeoutError, TimeoutError, httpx.HTTPError,
                OSError, ValueError, RuntimeError, AttributeError,
                TypeError):
            _log.debug("standalone cat ensure routes failed: %s/%s",
                       scope, cat, exc_info=True)
    briefs = await catalog.get_window(cat, offset, limit, scope)
    return briefs, catalog.total(cat, scope)


def standalone_cat_cached(src: dict, cat: str, offset: int,
                          limit: int) -> tuple[list[dict], int]:
    """分类窗超时/失败降级：已物化条目切片 + total（零网络）。

    CMS 降级 catalog.cached_dense 单源作用域；脚本源降级
    providers 已缓存分类窗/带标记条目。同步函数，调用方按需
    to_thread（脚本 brief 落 store 有锁 IO）。
    """
    scope = str(src.get("id") or "")
    offset = max(0, int(offset))
    limit = max(1, int(limit))
    if str(src.get("kind") or "") == "dblib":
        import dblib as _dblib
        titles, total = _dblib.window(src, offset, limit, category=cat)
        return _titles_to_briefs(titles), int(total or 0)
    if _is_script_standalone(src):
        titles, total = providers.standalone_cached_cat_window(
            src, cat, offset, limit)
        return _titles_to_briefs(titles), int(total or 0)
    briefs = catalog.cached_dense(
        cat, offset + limit, scope)[offset:offset + limit]
    return briefs, catalog.total(cat, scope)


def standalone_cat_count(src: dict, cat: str) -> int:
    """分类已物化/估算条数（sum/详情根计数，零网络不触发取数）。"""
    if str(src.get("kind") or "") == "dblib":
        for row in src.get("db_categories") or []:
            if isinstance(row, (list, tuple)) and len(row) >= 2 \
                    and str(row[0]) == str(cat):
                return int(row[1])
        return 0
    if _is_script_standalone(src):
        try:
            return int(providers.standalone_cached_cat_count(src, cat))
        except (AttributeError, TypeError, ValueError, KeyError,
                OSError, RuntimeError):
            _log.debug("standalone cat count failed: %s/%s",
                       src.get("id"), cat, exc_info=True)
            return 0
    return int(catalog.total(cat, str(src.get("id") or "")) or 0)


def standalone_cat_counts_batch(pairs) -> list[int]:
    """批量分类计数（mediadb/sum 一次 to_thread 算完用）。

    pairs 为 [(src, cat), ...]，返回与入参同序的计数列表，口径
    与逐个 standalone_cat_count 完全一致。单个源/分类计数抛错
    只记 0 不拖垮整批（脚本源分支原本就这样降级，CMS/dblib
    分支此前会让整个 sum 失败，现统一隔离）。
    同步函数：调用方整体移入一个工作线程，禁止逐项 to_thread
    串行往返（200 源压测时逐源逐类 await 是 sum 冻 loop 主因）。
    """
    out: list[int] = []
    for src, cat in pairs:
        try:
            out.append(int(standalone_cat_count(src, cat) or 0))
        except (AttributeError, TypeError, ValueError, KeyError,
                OSError, RuntimeError):
            _log.debug("standalone cat count batch failed: %s/%s",
                       src.get("id") if isinstance(src, dict) else "?",
                       cat, exc_info=True)
            out.append(0)
    return out


def standalone_cat_posters(src: dict, cat: str,
                           limit: int = 8) -> list[str]:
    """分类卡海报（原始 URL 列表，调用方过 inj._poster）。

    CMS 取单源作用域已缓存页海报；脚本源只取该分类已缓存
    条目海报，不串混合流。零网络，冷缓存回 [] 后台预暖补。
    """
    if str(src.get("kind") or "") == "dblib":
        import dblib as _dblib
        titles, _total = _dblib.window(src, 0, limit, category=cat)
        return [_dblib.title_poster_ref(src, t)
                for t in titles][:limit]
    if _is_script_standalone(src):
        try:
            return list(providers.standalone_cached_cat_posters(
                src, cat, limit))
        except (AttributeError, TypeError, ValueError, KeyError,
                OSError, RuntimeError):
            _log.debug("standalone cat posters failed: %s/%s",
                       src.get("id"), cat, exc_info=True)
            return []
    try:
        return list(catalog.cached_page_posters(
            cat, limit, str(src.get("id") or "")))
    except (AttributeError, TypeError, ValueError, KeyError):
        _log.debug("standalone cat posters failed: %s/%s",
                   src.get("id"), cat, exc_info=True)
        return []


# HGDJ（红果短剧）：库根节点可收藏与否由 is_hgdj_series 判定；供 mediadb/mdb/item
# 分支与 play_play 用。
def hgdj_enabled() -> bool:
    # 修 bug「红果模块很卡」：红果模块整体移除
    # （features.HONGGUO=False），虚拟库/详情/搜索/播放入口全关。
    return False


def _hongguo_standalone_count() -> int:
    """红果独立库实际条数，绝不报 catalog 占位估算。

    红果 resolver 分类页不报 pagecount，catalog.total 按
    MAX_PAGES 兜底（250 页×20×2 类=10000 虚数）。引擎片单已
    载入时报实际片单数；未载入（引擎关/冷启动）报已物化
    dense 条数，未物化为 0——库卡显 0/无计数也比 10000 虚数
    强，用户点进去列表照常深翻物化。
    """
    if not features.HONGGUO:
        return 0  # 红果已移除：计数恒 0，不 kick、不读 dense
    n = hgdjmod.total()
    if n > 0:
        return n
    if hgdjmod.enabled():
        hgdjmod.kick_refresh()
    return sum(catalog.dense_count(c, "hongguo")
               for c, _t, _m in catalogmod.CATALOG_CATEGORIES)






def standalone_sources_active() -> list[dict]:
    # 红果已移除：存量配置回流的红果源（id/kind=hongguo 或 api 含
    # hongguo_web/18821）不进独立库；idj/guoapp 红果插件不受影响。
    # Python Spider 已移除：存量 py 源（enabled_sources 已过滤，
    # 这里再拦一层）不进独立库，数据文件保留不删。
    # poolcat 分类勾选「独立库」时 standalone=True 出独立库卡，
    # 未勾选 standalone=False 不进这里（只分流虚拟库）。
    out = [s for s in config.enabled_sources()
           if s.get("standalone")
           and not features.hongguo_source_blocked(s)
           and not features.pyspider_source_blocked(s)]
    # 修 bug「失效插件独立库仍出片」：仍启用但失效（非瞬态真失败：
    # 空数据/解析失败/403）的 idj/guoapp 独立库与停用同口径消失
    # ——库卡、浏览入口、计数都不出；超时慢源不算失效不误杀，
    # 健康恢复后自动回来。两种引擎同走 kind=idj + 同一健康注册
    # 表，一并覆盖。缓存不删，恢复即显示。.db 库不走插件健康，
    # 仅停用时由 enabled_sources 排除。
    try:
        blocked = catalogmod.blocked_source_ids()
    except (AttributeError, TypeError, ValueError, RuntimeError):
        _log.debug("standalone invalid filter failed", exc_info=True)
        blocked = set()
    if blocked:
        out = [s for s in out
               if str(s.get("kind") or "") != "idj"
               or str(s.get("id") or "") not in blocked]
    # 源池分流库：空分类不出空卡；成人库沿用现有成人开关门控。
    if any(s.get("kind") == "poolcat" for s in out):
        try:
            import sourcepool as _pool
            counts = _pool.cat_lib_counts()
            adult_on = _pool.adult_lib_on()
            out = [s for s in out if s.get("kind") != "poolcat" or (
                counts.get(str(s.get("pool_cat") or ""), 0) > 0
                and (str(s.get("pool_cat") or "") != "adult"
                     or adult_on))]
        except (ImportError, AttributeError, TypeError, ValueError,
                OSError):
            _log.debug("poolcat standalone filter failed", exc_info=True)
            out = [s for s in out if s.get("kind") != "poolcat"]
    # 直播无内置频道：关闭或无可用自定义订阅频道时不显示空库卡片。
    if any(s.get("kind") == "zhibo" for s in out):
        show = False
        if bool(config.read("zhibo_enabled", True)):
            try:
                import zhibo as _zb
                _sync_guoapp_live_source()
                show = _zb.total() > 0
            except (ImportError, AttributeError, TypeError, ValueError):
                _log.debug("zhibo visibility check failed", exc_info=True)
        if not show:
            out = [s for s in out if s.get("kind") != "zhibo"]
    return out


async def _catalog_card_posters(cat: str, *, scope: str = catalogmod.AGG_SCOPE,
                                limit: int = 8, wait: float = 1.2,
                                deadline: float | None = None) -> list[str]:
    """Use cached posters first, with one bounded first-page warm on cold start."""
    started = time.monotonic()
    with _CATALOG_POSTER_METRICS_LOCK:
        _CATALOG_POSTER_METRICS["requests"] += 1
    posters = catalog.cached_page_posters(cat, limit, scope)
    if posters:
        with _CATALOG_POSTER_METRICS_LOCK:
            _CATALOG_POSTER_METRICS["cache_hits"] += 1
            _CATALOG_POSTER_METRICS["wait_ms_total"] += (time.monotonic()-started)*1000
        return [inj._poster(p) for p in posters if p]
    if scope == catalogmod.AGG_SCOPE:
        # 源池分流进现有虚拟库卡：无 catalog 路由时海报取源池段
        try:
            import sourcepool as _pool
            ps = _pool.catalog_pool_posters(cat, limit)
            if ps:
                return [inj._poster(p) for p in ps if p]
        except (ImportError, AttributeError, TypeError, ValueError,
                OSError, RuntimeError):
            _log.debug("pool catalog posters failed: %s", cat,
                       exc_info=True)
    if not catalog.available(cat, scope):
        return []
    with _CATALOG_POSTER_METRICS_LOCK:
        _CATALOG_POSTER_METRICS["warm_attempts"] += 1
    remaining = max(0.0, deadline - time.monotonic()) if deadline is not None else wait
    if remaining <= 0:
        _schedule_catalog_card_warm(cat, scope)
        return []
    try:
        rows = await asyncio.wait_for(catalog.get_page(cat, 1, scope),
                                      timeout=min(wait, remaining))
    except asyncio.TimeoutError:
        with _CATALOG_POSTER_METRICS_LOCK:
            _CATALOG_POSTER_METRICS["warm_timeout"] += 1
        _log.debug("catalog card poster warm timeout: cat=%s scope=%s", cat, scope)
        _schedule_catalog_card_warm(cat, scope)
        return []
    except (httpx.HTTPError, OSError, ValueError, TypeError):
        with _CATALOG_POSTER_METRICS_LOCK:
            _CATALOG_POSTER_METRICS["warm_failed"] += 1
        _log.debug("catalog card poster warm failed: cat=%s scope=%s",
                   cat, scope, exc_info=True)
        return []
    out, seen = [], set()
    for row in rows:
        poster = str(row.get("poster") or "")
        if poster and poster not in seen:
            seen.add(poster)
            out.append(inj._poster(poster))
            if len(out) >= limit:
                break
    with _CATALOG_POSTER_METRICS_LOCK:
        _CATALOG_POSTER_METRICS["warm_success"] += 1
        _CATALOG_POSTER_METRICS["wait_ms_total"] += (time.monotonic()-started)*1000
    return out


_CATALOG_CARD_WARM: set[tuple[str, str]] = set()
_CATALOG_POSTER_METRICS = {
    "requests": 0, "cache_hits": 0, "warm_attempts": 0,
    "warm_success": 0, "warm_timeout": 0, "warm_failed": 0,
    "wait_ms_total": 0.0,
}
_CATALOG_POSTER_METRICS_LOCK = threading.Lock()


def _catalog_poster_metrics(reset: bool = False) -> dict:
    with _CATALOG_POSTER_METRICS_LOCK:
        data = dict(_CATALOG_POSTER_METRICS)
        data["avg_wait_ms"] = round(
            data["wait_ms_total"] / max(1, data["requests"]), 1)
        if reset:
            for key in _CATALOG_POSTER_METRICS:
                _CATALOG_POSTER_METRICS[key] = 0
        return data


def _schedule_catalog_card_warm(cat: str, scope: str) -> None:
    # 建库探测/红果刷新进行中错峰：卡片预热只是锦上添花，叠加会
    # 抢慢源连接与事件循环（真机卡顿统计：poster-load 与 warm 并行）。
    if getattr(catalog, "_refreshing", False):
        return
    key = (scope, cat)
    if key in _CATALOG_CARD_WARM:
        return
    _CATALOG_CARD_WARM.add(key)
    async def warm():
        try:
            await catalog.get_page(cat, 1, scope)
        except Exception:
            _log.debug("catalog card background warm failed", exc_info=True)
        finally:
            _CATALOG_CARD_WARM.discard(key)
    _managed_task(warm(), name=f"catalog-card-warm:{scope}:{cat}")


def standalone_lib_name(src: dict) -> str:
    base = "📡" + (src.get("name") or src.get("id") or "")
    # >>> PRIVATE:ADULT
    # 图标严格版（池田拍板）：idj/guoapp 仅 manifest 显式
    # adult=true 才带 🔞；订阅标注/手动开关/存量无记录一律不带。
    # 图标与 adult 业务值解耦，搜索隔离仍看 adult 不受影响。
    # CMS 独立库保留用户手动标记限制级带图标。
    adult = bool(src.get("adult"))
    if features.ADULT and str(src.get("kind") or "") == "idj":
        # 修 bug「adult存量config行manifest_adult不自愈」读侧：注册表
        # 有此插件时以注册表三态为准（config 行残留旧 true 不再误带
        # 图标，不必等重装）；孤儿行回退 config 行 manifest_adult。
        adult = src.get("manifest_adult") is True
        try:
            import idj as _idjmod
            _key = str(src.get("_script_key")
                       or str(src.get("id") or "")[4:])
            _exists, _state = _idjmod.manifest_adult_state(_key)
            if _exists:
                adult = _state is True
            elif not adult:
                adult = _idjmod.content_adult_for_key(_key) is True
        except Exception:
            _log.debug("standalone_lib_name manifest adult state failed",
                       exc_info=True)
    if features.ADULT and adult:
        return "🔞" + base
    # <<< PRIVATE:ADULT
    return base


# —— zhibo 直播频道：隔离独立库（不进影视/分类/榜单/全局搜索）——
def _sync_guoapp_live_source() -> None:
    """存量已装 guoapp zhibo 自动补登记直播库托管订阅（不拉取）。

    公开构建无 guoapp.py 时 ImportError 静默跳过；同步本身只读写
    配置/注册表，无变化不落盘，可在列表/打开直播库时放心调用。
    """
    try:
        import guoapp as _guo
        _guo.sync_live_source()
    except (ImportError, AttributeError, TypeError, ValueError,
            OSError, RuntimeError):
        _log.debug("guoapp zhibo live sync failed", exc_info=True)


def _zhibo_active() -> bool:
    try:
        import zhibo as _zb
        # 不走 standalone_sources_active：无数据时库卡隐藏，
        # 但仍需允许后台拉取用户订阅。
        return _zb.enabled() and any(
            s.get("kind") == "zhibo" and s.get("standalone")
            for s in config.enabled_sources())
    except (ImportError, AttributeError, TypeError, ValueError):
        _log.debug("_zhibo_active failed", exc_info=True)
        return False


# briefs 版本缓存：键同 providers.zhibo_titles（数据版本/订阅/
# enabled/hide_dead/categories/全局UA/direct/ua_auto_proxy/
# overview 分钟）。命中时不重建 titles、不再 remember_titles
# 持锁逐条深比较+重建索引；刷新到期检查每次仍照常做。
_ZHIBO_BRIEFS_LOCK = threading.Lock()
_ZHIBO_BRIEFS_CACHE: dict = {"key": None, "briefs": [], "store_refs": ()}


def _copy_zhibo_brief(brief: dict) -> dict:
    """brief 隔离拷贝：顶层/lines/集 dict/locator 改动不污染缓存与 store。"""
    out = dict(brief)
    lines = brief.get("lines")
    if isinstance(lines, dict):
        out["lines"] = {name: [dict(ep) for ep in eps]
                        for name, eps in lines.items()}
    locator = brief.get("locator")
    if isinstance(locator, dict):
        out["locator"] = dict(locator)
        if isinstance(out["locator"].get("origins"), list):
            out["locator"]["origins"] = list(out["locator"]["origins"])
    if isinstance(brief.get("ep_durations"), dict):
        out["ep_durations"] = dict(brief["ep_durations"])
    return out


def _zhibo_briefs() -> list[dict]:
    """频道 brief 列表（落 store，播放/收藏走现有链路）。无数据时后台拉取。

    全失效频道被隐藏时 titles 也为空，但已有缓存数据就不反复触发
    刷新（等定时/手动刷新）。同版本重复调用走 briefs 缓存，
    只做刷新到期检查与隔离拷贝。
    """
    import zhibo as _zb
    _sync_guoapp_live_source()
    with _ZHIBO_BRIEFS_LOCK:
        key = _zb.titles_cache_key()
        cached = _ZHIBO_BRIEFS_CACHE
        # store 里的 brief 被剪枝/清空/替换时缓存不能独活：逐条
        # 身份校验（O(频道数) 字典查找），失效则重新 remember。
        if cached["key"] == key and all(
                store.get_title_by_guid(b["guid"]) is ref
                for b, ref in zip(cached["briefs"],
                                  cached["store_refs"])):
            briefs = cached["briefs"]
        else:
            titles = providers.zhibo_titles()
            if titles:
                remembered = store.remember_titles(titles)
                briefs = [_copy_zhibo_brief(b) for b in remembered]
                store_refs = tuple(remembered)
            else:
                briefs, store_refs = [], ()
            _ZHIBO_BRIEFS_CACHE.update(
                {"key": key, "briefs": briefs, "store_refs": store_refs})
    if not briefs:
        if not _zb.has_cached_data() or _zb.subscriptions_due():
            _zhibo_kick_refresh()
        return []
    if _zb.subscriptions_missing_data() or (
            _zb.auto_refresh() and _zb.subscriptions_due()):
        _zhibo_kick_refresh()
    # 打开直播库也触发有界台标预热（60s 冷却+限量单飞在 zhibo/
    # poster_proxy 内），冷启动首屏不再整墙现抓占位。
    try:
        _zb._schedule_logo_prewarm()
    except (AttributeError, RuntimeError, ValueError):
        _log.debug("zhibo logo prewarm on open failed", exc_info=True)
    return [_copy_zhibo_brief(b) for b in briefs]


_ZHIBO_REFRESHING = False


def _zhibo_kick_refresh() -> None:
    global _ZHIBO_REFRESHING
    if _ZHIBO_REFRESHING or not _zhibo_active():
        return
    _ZHIBO_REFRESHING = True

    async def _run():
        global _ZHIBO_REFRESHING
        try:
            import zhibo as _zb
            await asyncio.to_thread(_zb.fetch_and_cache, due_only=True)
            import zhibo_probe as _zp
            _zp.schedule("subscription-refreshed")
        except (OSError, ValueError, RuntimeError):
            _log.debug("zhibo refresh failed", exc_info=True)
        finally:
            _ZHIBO_REFRESHING = False

    _managed_task(_run(), name="zhibo-refresh")


# —— 网盘分享链接识别（原寄生在 guard_native.py，2026-11-12 上游同步去 guard
# 时迁入 proxy/panmatch.py；与上游逐字一致，fork 网盘链路共用）——
from panmatch import _PAN_LINKSTART_RE, _PAN_PROVIDERS, _pan_match

# —— PanSou 手动线（2026-11-12 上游同步第 3 批；上游公开仓只有存根契约，
# 状态机是 fork 自研，见 proxy/pansou.py。公开构建剥离 pan*.py 后
# _pansou_available() 为 False，播放链路按无网盘线走）——
from pansou import (
    _PANSOU_MAN_SNAP,
    _pansou_snapshot,
    PANSOU_LABEL,
    PANSOU_LINE,
    _is_pansou_line_name,
    _pansou_available,
    _pansou_is_user_pick,
    _pansou_login_qr_png,
    _pansou_manual_arm,
    _pansou_manual_kick,
    _pansou_manual_state,
    _pansou_manual_target,
    _pansou_mark_real_play,
    _pansou_mark_user_pick,
    _pansou_real_played,
    _pansou_clear_user_pick,
    _pansou_reset,
)


class _PanUnsupported(Exception):
    """请求的网盘家尚未接入转存/播放驱动（admin_api._pan_mod 在对应
    pan 模块缺失时抛出，见 pan.py / panuc.py 的同名异常）。"""


# >>> PRIVATE:CATVOD
# —— 小雅（AList）分类媒体库：按网盘目录建立多张独立库卡片 ——
def _xlib_on() -> bool:
    try:
        return bool(config.read("pan_lib_enabled",True))
    except Exception:
        _log.debug("_xlib_on failed", exc_info=True)
        return False


def _xlib_active_cats() -> list[dict]:
    """可展示的小雅大类（需已配置小雅凭证）。"""
    if not _xlib_on():
        return []
    try:
        import xlib
        if not xlib.library.available():
            return []
        # 不在进媒体库时全量扫描小雅：仅列出分类。用户打开某分类时由对应列表接口
        # 调 ensure_build 增量构建该分类（只读 fs/list 条目名，不触发转存）。
        return [xlib.cat_by_id(c[0]) for c in xlib.CATEGORIES]
    except Exception:
        _log.debug("_xlib_active_cats failed", exc_info=True)
        return []


def _xlib_cat(lib_guid: str) -> dict | None:
    if not _xlib_on():
        return None
    try:
        import xlib
        for c in xlib.CATEGORIES:
            if xlib.lib_guid(c[0]) == lib_guid:
                return xlib.cat_by_id(c[0])
    except Exception:
        _log.debug("_xlib_cat failed: lib_guid=%s", lib_guid, exc_info=True)
        return None
    return None


# <<< PRIVATE:CATVOD


def charts_enabled() -> bool:
    return bool(config.read("hot_library_enabled",True))


def catalog_enabled() -> bool:
    """海量四库独立开关（与热门榜单互不影响）。"""
    return bool(config.read("catalog_library_enabled",True))


def any_virtual_lib_enabled() -> bool:
    if charts_enabled() or catalog_enabled() or hgdj_enabled() or t4_browser.sources():
        return True
    return False
