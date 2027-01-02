"""查看者 ACL（阶段 3 从 app.py 拆出）。

每请求查看者上下文、库可见性判定、在线目标/收藏可见性。
"""
from __future__ import annotations

import inspect
import re
import time

from fastapi import Request
from fastapi.responses import JSONResponse

import catalog as catalogmod
import standalone_libs as _standalone_libs
from lib_inject import _canonical_lib_guid
from t4_browser import LIB_GUID as T4_LIB_GUID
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


config = _AppProxy("config")
features = _AppProxy("features")
store = _AppProxy("store")
fnusersmod = _AppProxy("fnusersmod")
vlibsmod = _AppProxy("vlibsmod")
libfiltermod = _AppProxy("libfiltermod")
hgdjmod = _AppProxy("hgdjmod")
chart_cache = _AppProxy("chart_cache")


HOT_LIB_GUIDS: dict[str, str] = {
    "movie":   "f4f27c311388d90f658670995a7fddb8",
    "tv":      "2a6937a71b652ea061a68456a72e69a8",
    "anime":   "5036a366ecfc047b4732b6bc2a39c3d8",
    "variety": "61d5d026ae7390a9f333b5d3a43ef5ff",
}
HOT_LEGACY_GUID = "a110c1a0b1a04000900010000000f001"
CHART_LIB_GUIDS: dict[str, str] = {
    "movie":   "0b10d767319eb8cab9d99373ede48d0a",
    "tv":      "9e75c8f2616bd01851911eea649db367",
    "anime":   "18372cada44b72c305343c2bfcc026f0",
    "variety": "cb606d5f699560c630c97f7acc84f75b",
}
CATALOG_LIB_GUIDS: dict[str, str] = dict(catalogmod.CATALOG_GUIDS)
_LINE_FOLDER_PREFIX = "fnmedia-line-folder:"
_LINE_ITEM_PREFIX = "fnmedia-line-item:"
_LINE_SEASON_PREFIX = "fnmedia-line-season:"
_CAT_FOLDER_PREFIX = "fnmedia-cat-folder:"


# 以下符号仍定义在 app.py（后续拆分再迁），调用时延迟导入避免循环。
def standalone_lib_guid(source_id):
    from app import standalone_lib_guid as _f
    return _f(source_id)


def standalone_source_of(lib_guid, _ctx=None):
    from app import standalone_source_of as _f
    return _f(lib_guid, _ctx)


def _xlib_active_cats():
    from app import _xlib_active_cats as _f
    return _f()


def _parse_line_item_guid(guid):
    from app import _parse_line_item_guid as _f
    return _f(guid)


def chart_guid_by_media(mg):
    from app import chart_guid_by_media as _f
    return _f(mg)


class _T4BrowserProxy:
    def __getattr__(self, name):
        from app import t4_browser
        return getattr(t4_browser, name)


t4_browser = _T4BrowserProxy()


class _ViewerCtx:
    """每请求一个查看者上下文：身份解析一次、源反查表建一次、每键判定记一次。

    解决搜索过滤链每请求重复深拷贝/全源扫描：
    - ``fnusers.resolve`` 原先每键调一次，现每请求一次；
    - ``standalone_source_of`` 原先每键全源线性扫描，
      现一次 ``config.all_sources()`` 建成 ``{guid: sid}`` 表，查表 O(1)；
    - ``xlib`` 反查表同样懒建一次（公开构建下恒空）；
    - 每键判定结果按 key/guid 记 memo：同一请求内同一库只走一次
      ``vlibs.account_can_see``；
    - ``vlibs.ViewerContext`` 配置快照每请求懒建一份、整请求复用：
      不同库键的判定经 ``account_can_see(..., _ctx=快照)`` 共享，
      不再每键 read_many 一次。

    判定语义不重写：最终仍走 ``vlibs.account_can_see``（可打桩的既有
    语义缝；打桩函数不接受 ``_ctx`` 时自动退回两参调用）与既有的
    键→guid→键往返校验；本对象只做缓存。
    挂在 ``request.state._fnmedia_viewer_ctx`` 上复用（见 ``_viewer_ctx``）；
    无 ``request.state`` 的调用方每次新建，正确性不受影响。
    第 1、3 项组的新代码可直接拿本对象当每请求上下文（与 vlibs
    ``ViewerContext`` 快照同一形态：一次快照、整请求复用）。
    """

    __slots__ = ("request", "_user", "_viewer", "_standalone_by_guid",
                 "_xlib_by_guid", "_key_memo",
                 "_lib_memo", "_vkey_memo")

    def __init__(self, request):
        self.request = request
        self._user = None
        self._viewer = None
        self._standalone_by_guid = None
        self._xlib_by_guid = None
        self._key_memo = {}
        self._lib_memo = {}
        self._vkey_memo = {}

    @property
    def user(self):
        """当前账号（每请求只解析一次）。"""
        if self._user is None:
            try:
                self._user = fnusersmod.resolve(self.request)
            except Exception:
                _log.debug("user failed", exc_info=True)
                self._user = {"known": False, "guid": "", "name": "",
                              "is_admin": False, "token": ""}
        return self._user

    @property
    def viewer(self):
        """vlibs 配置快照（每请求懒建一份，整请求复用）。"""
        if self._viewer is None:
            self._viewer = vlibsmod.ViewerContext.for_user(self.user)
        return self._viewer

    def _can_see(self, key):
        """经 account_can_see 判定，复用本请求快照。

        打桩替换的 account_can_see 若不接受 _ctx 参数，退回两参
        调用（既有语义缝不破），且不白建快照。
        """
        fn = vlibsmod.account_can_see
        try:
            params = inspect.signature(fn).parameters
        except (TypeError, ValueError):
            params = {}
        if "_ctx" in params or any(
                p.kind is inspect.Parameter.VAR_KEYWORD
                for p in params.values()):
            return fn(self.user, key, _ctx=self.viewer)
        return fn(self.user, key)

    def _standalone_map(self):
        """库 guid → source_id（一次全源扫描建成）。

        按分类建库的分类 guid 一并登记到父源：ACL 按父独立库键
        判定（隐藏/无权限父库则分类库全隐），不新增 ACL 键。
        """
        if self._standalone_by_guid is None:
            try:
                table = {}
                for s in config.all_sources():
                    sid = s["id"]
                    table[standalone_lib_guid(sid)] = sid
                    for _cat, guid in _standalone_libs. \
                            standalone_cat_guids(sid, s):
                        table[guid] = sid
                self._standalone_by_guid = table
            except Exception:
                _log.debug("_standalone_map failed", exc_info=True)
                self._standalone_by_guid = {}
        return self._standalone_by_guid

    def _xlib_map(self):
        """库 guid → xlib 库键（一次建成；公开构建下恒空）。"""
        if self._xlib_by_guid is None:
            self._xlib_by_guid = {}
            # >>> PRIVATE:CATVOD
            try:
                import xlib
                for cat in _xlib_active_cats():
                    self._xlib_by_guid[xlib.lib_guid(cat["id"])] = \
                        vlibsmod.make_key(vlibsmod.K_XLIB, cat["id"])
            except Exception:
                _log.debug("_xlib_map failed", exc_info=True)
                pass
            # <<< PRIVATE:CATVOD
        return self._xlib_by_guid

    def vkey_for_guid(self, guid):
        """虚拟库 guid → 稳定库键（查表版 _vkey_for_guid，带 memo）。"""
        if not guid:
            return None
        # 媒体库根 guid 是固定常量：先查表，避免任何配置读取
        # （配置异常时 _vkey_for_guid_uncached 会抛错，把列表接口打成 500）。
        if guid in CHART_LIB_GUIDS.values() or \
                guid in CATALOG_LIB_GUIDS.values() or \
                guid == T4_LIB_GUID or \
                guid in (HOT_LEGACY_GUID, *HOT_LIB_GUIDS.values()):
            key = vlibsmod.key_of_guid(_canonical_lib_guid(guid))
            if key:
                self._vkey_memo[guid] = key
                return key
        if guid in self._vkey_memo:
            return self._vkey_memo[guid]
        # 文件夹/线路复合 guid 是插件自造前缀，不可能是虚拟库根，
        # 直接放行，省掉整条配置反查链（红果集 guid 同理，但其库根
        # 仍是虚拟库，必须留在下面的反查里）。
        if guid.startswith((_LINE_FOLDER_PREFIX, _LINE_ITEM_PREFIX,
                            _LINE_SEASON_PREFIX, _CAT_FOLDER_PREFIX,
                            "hgdj-ep:", "hgdj-season:", "hgdj-mg:")):
            self._vkey_memo[guid] = None
            return None
        try:
            key = self._vkey_for_guid_uncached(guid)
        except Exception:  # noqa: BLE001
            # 反查表构建失败（源配置缺失/损坏）不能让整个列表接口 500：
            # 按“非虚拟库”放行，与 fail-open 默认一致。
            _log.debug("vkey_for_guid failed: guid=%s", guid, exc_info=True)
            key = None
        self._vkey_memo[guid] = key
        return key

    def _vkey_for_guid_uncached(self, guid):
        try:
            if t4_browser.node(guid):
                return vlibsmod.K_T4
        except Exception:
            _log.debug("_vkey_for_guid_uncached failed: guid=%s", guid, exc_info=True)
            pass
        k = vlibsmod.key_of_guid(_canonical_lib_guid(guid))
        if k:
            return k
        sid = self._standalone_map().get(guid)
        if sid:
            return vlibsmod.make_key(vlibsmod.K_STANDALONE, sid)
        xk = self._xlib_map().get(guid)
        if xk:
            return xk
        return None

    def can_open_lib(self, guid):
        """当前账号是否允许打开该库 guid（非虚拟库恒 True；带 memo）。

        无请求上下文（request 为 None）时拒绝全部，与身份默认无关：
        这是“没有查看者”而非“身份未知”，fail-open 的默认直通只对
        真实请求里的未知身份生效。
        """
        if self.request is None:
            return False
        if guid in self._lib_memo:
            return self._lib_memo[guid]
        key = self.vkey_for_guid(guid)
        ok = True if not key else self._can_see(key)
        self._lib_memo[guid] = ok
        return ok

    def can_open_key(self, key):
        """当前账号是否允许打开该稳定库键（带 memo）。"""
        if key in self._key_memo:
            return self._key_memo[key]
        ok = self._can_open_key_uncached(key)
        self._key_memo[key] = ok
        return ok

    def _can_open_key_uncached(self, key):
        if not key:
            return False
        guid = _lib_guid_for_key(key)
        if not guid:
            return False
        if self.vkey_for_guid(guid) != key:
            return False
        return self.can_open_lib(guid)

def _viewer_ctx(request):
    """取/建本次请求的 ``_ViewerCtx``（挂 ``request.state``，失败则每次新建）。

    ``request`` 为 None 时返回一个未知身份的临时上下文（fail-closed，
    不缓存、不抛错）。
    """
    if request is None:
        return _ViewerCtx(None)
    try:
        ctx = getattr(request.state, "_fnmedia_viewer_ctx", None)
    except Exception:
        _log.debug("_viewer_ctx failed", exc_info=True)
        ctx = None
    if ctx is None:
        ctx = _ViewerCtx(request)
        try:
            request.state._fnmedia_viewer_ctx = ctx
        except Exception:
            _log.debug("_viewer_ctx failed", exc_info=True)
            pass
    return ctx


def _vkey_for_guid(guid: str, _ctx=None) -> str | None:
    """虚拟库 guid → 稳定库键（含动态库现场反查）；非虚拟库返回 None。

    上游 _vkey_for_guid 的本 fork 版：固定 guid 走 vlibs.key_of_guid；
    独立源/小雅/红果按现场遍历反查；T4 内部节点（标题/季/集）
    按 T4 选片库计；旧热门 guid 先归一化到当前榜单库。

    传 ``_ctx``（每请求 ``_ViewerCtx``）时走查表 + memo，不再每调一次
    全源扫描；不传时保持原有逐项反查（供无请求上下文的调用方）。
    """
    if _ctx is not None:
        return _ctx.vkey_for_guid(guid)
    if not guid:
        return None
    try:
        if t4_browser.node(guid):
            return vlibsmod.K_T4
    except Exception:
        _log.debug("_vkey_for_guid failed: guid=%s", guid, exc_info=True)
        pass
    k = vlibsmod.key_of_guid(_canonical_lib_guid(guid))
    if k:
        return k
    sid = standalone_source_of(guid)
    if sid:
        return vlibsmod.make_key(vlibsmod.K_STANDALONE, sid)
    # >>> PRIVATE:CATVOD
    try:
        import xlib
        for cat in _xlib_active_cats():
            if xlib.lib_guid(cat["id"]) == guid:
                return vlibsmod.make_key(vlibsmod.K_XLIB, cat["id"])
    except Exception:
        _log.debug("_vkey_for_guid failed: guid=%s", guid, exc_info=True)
        pass
    # <<< PRIVATE:CATVOD
    return None


def _viewer_can_open_lib(request: Request, guid: str) -> bool:
    """当前账号是否允许打开该虚拟库（隐藏/无权限返回 False）。非虚拟库恒 True。

    fail-open 默认：识别不出身份的会话按 acl_default_visible 处理
    （默认 True=可见）；管理员始终可见；已识别但未配置账号按
    acl_default_visible（默认 True=可见）。想改回“未配置账号默认隐藏”，
    把配置 acl_default_visible 改为 False（管理页子账号授权里可改）。
    无请求上下文（request 为 None）时拒绝全部，与身份默认无关。

    身份解析与键判定由每请求 ``_ViewerCtx`` 缓存（同一请求内同一库
    只算一次），语义与原实现一致。
    """
    return _viewer_ctx(request).can_open_lib(guid)


def _lib_guid_for_key(key: str) -> str | None:
    """稳定库键 → 库 guid（_viewer_can_open_key 的入参）。无法映射返回 None。

    xlib 键不在此列：搜索 brief 不产生 xlib 键（小雅标题不走聚合搜索，
    详情在 item_detail 里直接拿库 guid 调 _viewer_can_open_lib）。
    """
    if not key or not isinstance(key, str):
        return None
    if key == vlibsmod.K_T4:
        return T4_LIB_GUID

    if key == vlibsmod.K_HGDJ:
        try:
            return hgdjmod.lib_guid()
        except Exception:
            _log.debug("_lib_guid_for_key failed", exc_info=True)
            return None
    kind, _, ident = key.partition(":")
    if kind == vlibsmod.K_CHART:
        return CHART_LIB_GUIDS.get(ident)
    if kind == vlibsmod.K_CATALOG:
        return CATALOG_LIB_GUIDS.get(ident)
    if kind == vlibsmod.K_STANDALONE and ident:
        return standalone_lib_guid(ident)
    return None


def _viewer_can_open_key(request: Request | None, key: str) -> bool:
    """当前账号是否允许打开该稳定库键（搜索/详情按库过滤用）。

    身份逻辑不重写：键→guid 后走既有的 _viewer_can_open_lib（它再调
    vlibs.account_can_see + fnusers.resolve），语义与 fail-open 保持一致
    （未知身份→按默认开关放行，未配置账号→按默认开关放行，
    已配置账号→只看白名单，管理员→全看；具体默认值见 vlibs）。
    键非法、映射不到 guid、或往返校验（guid→键）不一致时一律拒绝；
    request 为 None（无查看者上下文）时拒绝全部。
    判定由每请求 ``_ViewerCtx`` 缓存，语义与原实现一致。
    """
    if request is None or not key:
        return False
    return _viewer_ctx(request).can_open_key(key)


def _brief_viewable(request: Request | None, brief: dict,
                    extra_keys=None, _ctx=None) -> bool:
    """标题 brief 对当前查看者是否可见（详情拒绝的判定点）。

    任一归属库（见 libfilter.brief_lib_keys）可打开即放行；无法映射
    （无归属库）则拒绝。extra_keys：详情入口处才有的另一扇门，如榜单
    详情的 chart:<cat>。request 为 None 时拒绝全部。
    判定走每请求 ``_ViewerCtx``（身份/反查/memo 一次建成，整 brief 复用）。
    """
    ctx = _ctx if _ctx is not None else (
        _viewer_ctx(request) if request is not None else None)
    if ctx is None:
        return False
    keys = libfiltermod.brief_lib_keys(brief)
    if extra_keys:
        keys |= set(extra_keys)
    if not keys:
        return False
    return any(ctx.can_open_key(k) for k in keys)


def _denied_lib_response(status_code: int = 200):
    """按库拒绝的标准体：与详情/媒体库的 -6 一致。JSON 接口用默认 200，
    字节流/分片类路由传 403（播放器按 HTTP 状态判定失败）。"""
    return JSONResponse({"code": -6, "msg": "此媒体库不存在", "data": None},
                        status_code=status_code)


def _chart_extra_keys(chart_guid: str) -> set:
    """榜单 guid → 其榜单库的另一扇门（详情里 chart-bound 分支同款）。"""
    if not chart_guid:
        return set()
    meta = chart_cache.get_guid(chart_guid) or {}
    return {vlibsmod.make_key(vlibsmod.K_CHART, meta.get("cat", "tv"))}


def _chart_key_open(request: Request, chart_guid: str, _ctx=None) -> bool:
    """榜单库那扇门是否对当前查看者打开（未绑定榜单片的播放链守门用）。

    判定走每请求 ``_ViewerCtx``（调用方传 ``_ctx``；不传时按 request
    取缓存的上下文，不重复解析身份）。"""
    if not chart_guid:
        return False
    ctx = _ctx if _ctx is not None else _viewer_ctx(request)
    return ctx.can_open_key(
        vlibsmod.make_key(
            vlibsmod.K_CHART,
            (chart_cache.get_guid(chart_guid) or {}).get("cat", "tv")))


def _online_guid_viewable(request: Request, guid: str, _ctx=None):
    """在线标题 / 集 / 季 / 线路卡 guid 对当前查看者是否可见（播放链守门）。

    返回 True（可见）/ False（已知在线标题但打不开任一归属库）/
    None（不是在线标题，或父标题已被 store 淘汰——调用方走原有逻辑；
    与 item_detail 的季/集节点处理一致：淘汰后拒绝会误伤断点续播类直达，
    且淘汰后 store 里已无可播目标，播放链本身也走不到取流）。
    判定走每请求 ``_ViewerCtx``（调用方传 ``_ctx``）。"""
    if not guid:
        return None
    og = ""
    parsed = _parse_line_item_guid(guid)
    if parsed:
        og = parsed[0]
    if not og:
        ep = store.get_episode(guid)
        if ep:
            og = ep.get("online_guid") or ""
    if not og:
        season = store.get_season(guid)
        if season:
            og = season.get("online_guid") or ""
    brief = store.get_title_by_guid(og) if og \
        else store.get_title_by_guid(guid)
    if brief is None:
        return None
    extra = _chart_extra_keys(guid) if chart_cache.is_chart_guid(guid) \
        else None
    return _brief_viewable(request, brief, extra_keys=extra, _ctx=_ctx)


def _online_target_viewable(request: Request, target: dict, mg: str = "",
                            _ctx=None):
    """已解析的播放目标（media_guid 链）对当前查看者是否可见。

    返回 True / False / None（目标无归属标题，如未绑定榜单片——调用方
    走原有逻辑，绑定完成后的 preset/main 再由 _pick_episode 目标复核）。
    判定走每请求 ``_ViewerCtx``（调用方传 ``_ctx``）。
    """
    if not target:
        return None
    og = target.get("online_guid") or ""
    brief = store.get_title_by_guid(og) if og else None
    if brief is None:
        return None
    extra = None
    cg = chart_guid_by_media(mg) if mg else ""
    if cg:
        extra = _chart_extra_keys(cg)
    return _brief_viewable(request, brief, extra_keys=extra, _ctx=_ctx)


def _favorite_viewable(request: Request, rec: dict, _ctx=None) -> bool:
    """一条收藏记录对当前查看者是否可见（收藏夹按库过滤）。

    优先用 live brief 判定（线路变化后仍准确）；brief 已被 store 淘汰
    时用收藏时存下的归属库键（rec["libs"]）兜底；两者都没有时隐藏
    （fail-closed）。榜单收藏额外认榜单库那扇门，与详情一致。
    判定走每请求 ``_ViewerCtx``（调用方传 ``_ctx``）。
    """
    ctx = _ctx if _ctx is not None else _viewer_ctx(request)
    guid = (rec or {}).get("guid", "")
    if not guid:
        return False
    brief = store.get_title_by_guid(guid)
    if brief is None:
        ep = store.get_episode(guid) or {}
        brief = store.get_title_by_guid(ep.get("online_guid", "")) or None
    if brief is not None:
        extra = _chart_extra_keys(guid) \
            if chart_cache.is_chart_guid(guid) else None
        return _brief_viewable(request, brief, extra_keys=extra, _ctx=ctx)
    if chart_cache.is_chart_guid(guid):
        return any(ctx.can_open_key(k)
                   for k in _chart_extra_keys(guid))
    stored = (rec or {}).get("libs") or []
    if stored:
        return any(isinstance(k, str) and ctx.can_open_key(k)
                   for k in stored)
    return False


# ------------------------------------------------------------------
# mediadb/list 性能：库卡海报并行构造 + 统一预算 + 虚拟库短缓存。
#
# 背景（真机日志）：30+ 张虚拟库卡原先串行构造，每类 await 海报；
# 分类段有 2s deadline、独立库段无 deadline、榜单冷缓存还要在请求
# 路径里等最多 5s 刷新，首页库列表被拖到数秒。现在：
# 1) 各类海报并行 gather，统一 800ms 预算；超时出空海报卡，
#    在跑的海报任务转后台继续补缓存（_register_background_task 登记，
#    catalog.get_page 本身单飞+shield，后台补完下次刷新即命中）；
# 2) 只缓存「虚拟库构造结果」（已按账号 ACL 过滤/排序/置顶的卡片），
#    官方透传部分每请求新鲜取、绝不进缓存，避免官方个人数据串号；
#    缓存键含账号 scope + 配置代际 revision + 相关配置指纹，
#    管理台改显隐/排序/源启停等写操作走 config.save → revision 自增
#    → 键变化即失效（指纹再兜住不经 save 的内存改动）；
# 3) 榜单冷缓存不在请求路径等刷新：只用现有缓存出卡，空榜时后台
#    触发一次刷新（单飞 + 60s 冷却，防失败时反复打豆瓣）。
_MEDIADB_CARD_BUDGET_S = 0.8
_MEDIADB_LIST_CACHE_TTL_S = 30.0  # 载入慢优化：5s 新鲜期太短，配置靠 revision 入键失效
# SWR（全面分析第一批⑦）：新鲜期 5s 直回；过期后 30s 内先回旧卡片、
# 后台单飞刷新（下次请求即新），首页不再每 5s 有一请求同步等构造；
# 超过 stale 窗口才同步构造。配置变更靠 revision 入键立即换键，
# 旧键 stale 不会被误用，SWR 不延迟配置生效。
_MEDIADB_LIST_CACHE_STALE_S = 120.0
_MEDIADB_LIST_CACHE_MAX = 64
_MEDIADB_LIST_CACHE: dict[tuple, tuple[float, dict]] = {}
_MEDIADB_REFRESHING: set[tuple] = set()  # 后台刷新单飞键集
# 修 bug「mediadb SWR刷新失败无冷却反复构造」：失败后同键60s内
# 不再后台刷新，避免构造快速失败时每次库列表请求都重起一轮。
_MEDIADB_REFRESH_FAIL: dict[tuple, float] = {}
_MEDIADB_REFRESH_FAIL_COOLDOWN_S = 60.0
_CHART_KICK_COOLDOWN_S = 60.0

# 影响虚拟库卡片集合/顺序/显隐的配置键（进短缓存键指纹）。
_MEDIADB_CFG_KEYS = (
    "hot_library_enabled", "catalog_library_enabled",
    "welfare_library_enabled", "pan_lib_enabled", "zhibo_enabled",
    "t4_library_enabled",
    "lib_hidden", "lib_order", "lib_placement", "lib_anchor",
    "acl_default_visible", "pinned_libs",
    "zhibo_subscriptions", "zhibo_categories",
    "zhibo_hidden_categories", "zhibo_selected_categories",
    "zhibo_groups_v3_migrated",
    "zhibo_hide_dead", "zhibo_direct", "zhibo_ua",
    "zhibo_ua_auto_proxy", "zhibo_auto_refresh",
)
