# -*- coding: utf-8 -*-
"""虚拟媒体库统一管理：显示开关、排序、子账号可见授权。

上游 yujian0815/fnmedia-ext 的 vlibs 设计，本 fork 移植版。
设计要点
--------
- 每张虚拟库有一个与 guid 解耦的**稳定库键 key**（如 ``chart:movie``、
  ``standalone:baofeng``、``xlib:movie``），配置里按 key 存
  显隐 / 排序 / 授权，库 guid 算法调整也不影响用户设置。
- guid 派生与 app.py 中既有定义保持一致，保证老链接/收藏不失效。
- 账号识别（谁在看）在 ``fnusers.py``；本模块只回答“这个账号能不能看到这张库”。

与上游的差别（仅此处）：
- CATALOG_LIB_GUIDS 按本 fork 的 16 个分类（含 documentary/uhd/shortdrama/
  overseas/ai_comic/ted/adult/sports/live/kids/opera/music），guid 与 app.py 完全一致；
- 多一个 K_HGDJ = "hgdj"（红果短剧库，guid 是 fork 特有的 "on"+md5 形式，
  由 app.py 的 _vkey_for_guid 现场反查，不进 key_of_guid）。
"""
from __future__ import annotations

import hashlib

from config import config
import features
import catalog as catalogmod

try:
    from fnlog import get_logger
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("vlibs")

# —— 与 app.py 完全一致的固定 guid ——（勿改，改了旧入口会失效）
CHART_LIB_GUIDS = {
    "movie":   "0b10d767319eb8cab9d99373ede48d0a",
    "tv":      "9e75c8f2616bd01851911eea649db367",
    "anime":   "18372cada44b72c305343c2bfcc026f0",
    "variety": "cb606d5f699560c630c97f7acc84f75b",
}
CATALOG_LIB_GUIDS = dict(catalogmod.CATALOG_GUIDS)
CHART_CAT_LABEL = {"movie": "电影榜", "tv": "剧集榜", "anime": "动漫榜", "variety": "综艺榜"}
CATALOG_CAT_LABEL = {
    "movie": "电影", "tv": "剧集", "anime": "动漫", "variety": "综艺",
    "documentary": "纪录片", "uhd": "4K影视", "shortdrama": "热门短剧",
    "overseas": "海外剧集", "ai_comic": "AI漫剧", "ted": "教育",
    "adult": "扩展资源",
    "jp_adult": "日韩成人", "domestic": "国产系列", "europe_adult": "欧美专区",
    "ai_adult": "AI成人短剧",
    "sports": "体育节目", "live": "直播视频", "kids": "少儿",
    "opera": "戏曲", "music": "音乐MV",
}

_STANDALONE_PREFIX = "fnmedia-standalone:"
_XLIB_LIB_PREFIX = "fnmedia-xlib:"
_T4_GUID = hashlib.md5(b"fnmedia-t4-browse").hexdigest()
# 与 hgdj.HGDJ_LIB_GUID 同式（此处不 import hgdj，避免循环依赖）。
_HGDJ_GUID = "on" + hashlib.md5(b"fnv-hgdj-lib").hexdigest()[:30]

# 库类型（固定/组开关）与 key 前缀
K_CHART = "chart"        # 豆瓣真实榜单四库
K_CATALOG = "catalog"    # 海量分类库
K_STANDALONE = "standalone"
K_XLIB = "xlib"
K_T4 = "t4"
K_HGDJ = "hgdj"          # 本 fork 扩展：红果短剧库

# 限制级分类：子账号/未知身份默认不勾选、不可见（管理员默认全开；
# 管理员可在账号 ACL 里显式勾选放行某个子账号）。
RESTRICTED_CATS = frozenset(
    {"adult", "jp_adult", "domestic", "europe_adult", "ai_adult"})


def is_restricted_key(key: str) -> bool:
    return (isinstance(key, str) and key.startswith("catalog:")
            and key.split(":", 1)[1] in RESTRICTED_CATS)


def standalone_guid(source_id: str) -> str:
    return hashlib.md5((_STANDALONE_PREFIX + source_id).encode()).hexdigest()


def xlib_guid(cat_id: str) -> str:
    return hashlib.md5((_XLIB_LIB_PREFIX + cat_id).encode()).hexdigest()


def make_key(kind: str, ident: str = "") -> str:
    return f"{kind}:{ident}" if ident else kind


def key_of_guid(guid: str) -> str | None:
    """guid 反查稳定库键；非虚拟库返回 None。动态库需要现场遍历（见 app.py 的 _vkey_for_guid）。"""
    if not guid:
        return None
    if guid == _T4_GUID:
        return K_T4
    if guid == _HGDJ_GUID:
        return K_HGDJ
    for cat, g in CHART_LIB_GUIDS.items():
        if g == guid:
            return make_key(K_CHART, cat)
    for cat, g in CATALOG_LIB_GUIDS.items():
        if g == guid:
            return make_key(K_CATALOG, cat)
    return None


def normalize_key(key) -> str:
    """校验库键形状：合法返回原键，否则返回 ""。

    固定键：t4 / hgdj；chart:/catalog: 后缀须是已知分类；
    standalone:/xlib: 后缀是动态标识，非空即合法。
    """
    if not isinstance(key, str) or not key:
        return ""
    if key in (K_T4, K_HGDJ):
        return key
    kind, sep, ident = key.partition(":")
    if not sep or not ident:
        return ""
    if kind == K_CHART and ident in CHART_LIB_GUIDS:
        return key
    if kind == K_CATALOG and ident in CATALOG_LIB_GUIDS:
        return key
    if kind in (K_STANDALONE, K_XLIB):
        return key
    return ""


# --------------------------------------------------------------- 显示开关

def hidden_libs() -> set[str]:
    """管理员手动隐藏的库键集合。"""
    try:
        return set(config.read("lib_hidden",[]) or [])
    except Exception:
        _log.debug("hidden_libs failed", exc_info=True)
        return set()


def set_hidden(key: str, hidden: bool) -> tuple[bool, str]:
    """设置某库的全局显隐（管理员级，不分账号）。非法库键拒绝。"""
    if not normalize_key(key):
        return False, "库键非法"
    cur = set(config.read("lib_hidden",[]) or [])
    (cur.add if hidden else cur.discard)(key)
    _update({"lib_hidden": sorted(cur)})
    return True, "ok"


def _update(patch: dict) -> None:
    """复用 config 持久化入口。"""
    config.save(patch)


# --------------------------------------------------------------- 排序

# placement: "front" 全部本地库之前 | "back" 全部本地库之后 |
#            "after-local:<本地库guid>" 插到指定本地库之后
def lib_order() -> list[str]:
    """虚拟库的自定义相对顺序（库键数组）。未列入的库按默认顺序追加在后。"""
    try:
        return list(config.read("lib_order",[]) or [])
    except Exception:
        _log.debug("lib_order failed", exc_info=True)
        return []


def lib_placement_default() -> str:
    return str(config.read("lib_placement","front"))  # front/back/after


def lib_anchor() -> str:
    return str(config.read("lib_anchor","") or "")


def order_index(key: str) -> int:
    try:
        return lib_order().index(key)
    except ValueError:
        return 10_000_000  # 未自定义的排到已定义之后


def set_order(keys, placement=None, anchor=None) -> tuple[bool, str]:
    """保存虚拟库自定义顺序与相对本地库位置。

    keys 须是列表：非法键会被丢弃、重复去重、上限 500；placement 仅接受
    front/back/after；anchor 为本地库 guid（""=清除）。只传 keys 时仅改顺序。
    """
    if not isinstance(keys, list):
        return False, "order 非法"
    clean = []
    for k in keys:
        nk = normalize_key(k)
        if nk and nk not in clean:
            clean.append(nk)
    patch = {"lib_order": clean[:500]}
    if placement is not None:
        if placement not in ("front", "back", "after"):
            return False, "placement 非法"
        patch["lib_placement"] = placement
    if anchor is not None:
        if not isinstance(anchor, str):
            return False, "anchor 非法"
        patch["lib_anchor"] = anchor
    _update(patch)
    return True, "ok"


def sort_keys(keys: list[str]) -> list[str]:
    """按自定义顺序排序；未列出的库保持稳定地追加在后。

    顺序表只读一次、建成索引后复用：此前每次比较都调两次
    ``order_index``（每次都深拷贝全配置），排序 n 个键要 O(n log n)
    次全量拷贝。
    """
    order = lib_order()
    idx = {k: i for i, k in enumerate(order)}
    pos = {k: i for i, k in enumerate(keys)}
    return sorted(keys, key=lambda k: (idx[k] if k in idx
                                       else 10_000_000 + pos[k]))


# --------------------------------------------------------------- 子账号授权

def _acl() -> dict:
    try:
        return dict(config.read("lib_acl",{}) or {})
    except Exception:
        _log.debug("_acl failed", exc_info=True)
        return {}


def set_account_acl(user_guid: str, allowed_keys: list[str] | None) -> tuple[bool, str]:
    """设置某账号允许观看的库；None=删除其单独配置（回到默认）。

    allowed_keys 须是列表：非法键会被丢弃，"__online__" 标记保留（决定
    该账号能否用在线搜索）。非法 guid 或非列表拒绝。
    """
    if not isinstance(user_guid, str) or not user_guid:
        return False, "guid 非法"
    if allowed_keys is None:
        acl = _acl()
        acl.pop(user_guid, None)
        _update({"lib_acl": acl})
        return True, "ok"
    if not isinstance(allowed_keys, list):
        return False, "allow 非法"
    clean = sorted({k for k in allowed_keys
                    if k == "__online__" or normalize_key(k)})[:1000]
    acl = _acl()
    acl[user_guid] = clean
    _update({"lib_acl": acl})
    return True, "ok"


def get_account_acl(user_guid: str):
    """返回该账号配置；None 表示未单独配置（走默认）。"""
    return _acl().get(user_guid)


def account_allowlist(user_guid: str):
    """get_account_acl 的别名：供管理端读取某账号的允许库列表。"""
    return get_account_acl(user_guid)


def acl_default_visible() -> bool:
    """未配置账号默认能否看到虚拟库（True=可见，fail-open 默认）。"""
    try:
        return bool(config.read("acl_default_visible",True))
    except Exception:
        _log.debug("acl_default_visible failed", exc_info=True)
        return True


def acl_default_online() -> bool:
    """未配置账号默认能否用在线搜索（True=允许，fail-open 默认）。"""
    try:
        return bool(config.read("acl_default_online",True))
    except Exception:
        _log.debug("acl_default_online failed", exc_info=True)
        return True


# --------------------------------------------------------------- 每请求快照

_MISSING = object()  # read_many 缺键哨兵：与显式 None 区分（旧 get 语义）


class ViewerContext:
    """单请求查看者快照：一次 ``config.read_many`` 拿到显隐/授权/默认开关。

    此前 ``account_can_see`` 每调一次要走 ``hidden_libs`` + ``_acl`` +
    ``acl_default_*`` 三次全量 JSON 深拷贝（还持锁）；一次搜索 12 条
    brief、每条多扇门，累计 70–100 次深拷贝。快照只读四键（不再
    ``config.get()`` 整份深拷贝），整次搜索/详情过滤复用同一份：
    viewer_acl 的每请求 ``_ViewerCtx`` 懒建一份并经
    ``account_can_see(..., _ctx=快照)`` 传入，同一请求内多个库键
    只建一次快照。

    旧入口 ``account_can_see`` / ``account_online_allowed`` 不传快照时
    现建一份（单次调用一次 read_many）。fail-open 语义与原
    ``account_can_see`` 完全一致。
    """

    __slots__ = ("user", "hidden", "acl", "default_visible", "default_online")

    def __init__(self, user, hidden=frozenset(), acl=None,
                 default_visible=True, default_online=True):
        self.user = user or {}
        self.hidden = frozenset(hidden or ())
        self.acl = dict(acl or {})
        self.default_visible = bool(default_visible)
        self.default_online = bool(default_online)

    @classmethod
    def for_user(cls, user):
        """从当前配置建一份快照（一次 read_many 只读四键）。

        read_many 在 config.get 被打桩时走兼容慢路径（恰好一次 get），
        读到的值与旧实现一致；正常路径只深拷贝 lib_hidden/lib_acl
        两个容器，不再整份配置 JSON 往返。
        """
        try:
            hidden, acl, dv, do = config.read_many(
                "lib_hidden", "lib_acl",
                "acl_default_visible", "acl_default_online",
                default=_MISSING)
        except Exception:
            _log.debug("for_user failed: user=%s", user, exc_info=True)
            hidden, acl, dv, do = [], {}, True, True
        return cls(
            user,
            hidden=set(hidden or []) if hidden is not _MISSING else set(),
            acl=dict(acl or {}) if acl is not _MISSING else {},
            # 缺键按 fail-open 默认 True；显式 False/None 与旧 get 一致。
            default_visible=True if dv is _MISSING else bool(dv),
            default_online=True if do is _MISSING else bool(do),
        )

    def can_see(self, key: str) -> bool:
        """快照版 account_can_see：不读配置，语义与之一致。"""
        if not key:
            return True
        if key in self.hidden:
            return False
        user = self.user
        if user and user.get("is_admin"):
            return True
        if not user or not user.get("known"):
            # 未知身份按子账号默认：一般库按默认开关，限制级不放行。
            return self.default_visible and not is_restricted_key(key)
        allow = self.acl.get(user.get("guid", ""))
        if allow is None:
            return self.default_visible and not is_restricted_key(key)
        return key in allow

    def can_see_any(self, keys) -> bool:
        """任一库键可见即 True（空集=不可见：无归属库的标题不放行）。"""
        return any(self.can_see(k) for k in (keys or ()))

    def online_allowed(self) -> bool:
        """快照版 account_online_allowed：不读配置，语义与之一致。"""
        user = self.user
        if not user or not user.get("known"):
            return self.default_online
        if user.get("is_admin"):
            return True
        allow = self.acl.get(user.get("guid", ""))
        if allow is None:
            return self.default_online
        return "__online__" in allow


def _snapshot_for(user, _ctx):
    """复用调用方每请求快照（身份须一致），否则现建一份。"""
    if isinstance(_ctx, ViewerContext) and _ctx.user == (user or {}):
        return _ctx
    return ViewerContext.for_user(user)


def account_can_see(user: dict, key: str, _ctx=None) -> bool:
    """该账号能否看到某虚拟库（fail-open）。

    - 识别不出身份（known=False）→ 按 acl_default_visible 处理（默认 True=可见）
    - 管理员 → 始终可见
    - 已配置账号 → 仅允许列表内可见
    - 已识别但未配置账号 → 默认 acl_default_visible（默认 True=可见）
    - 任何被管理员全局隐藏的库对所有人不可见（含管理员自己的飞牛列表，
      管理页仍可重新打开）。

    实现走 ``ViewerContext`` 快照：传 ``_ctx``（每请求快照）时零配置
    读取复用，不传时单次调用一次 read_many（此前是 hidden/_acl/default
    三次全量深拷贝）。
    """
    return _snapshot_for(user, _ctx).can_see(key)


def account_online_allowed(user: dict, _ctx=None) -> bool:
    """该账号能否使用在线搜索 / 在线片源（家长可只给孩子开本地授权库）。

    fail-open：识别不出身份（known=False）→ 按 acl_default_online 处理
    （默认 True=允许）；管理员始终允许；已识别但未配置账号走
    acl_default_online（默认 True）。
    实现走 ``ViewerContext`` 快照（传 ``_ctx`` 复用，不传现建一份）。
    """
    return _snapshot_for(user, _ctx).online_allowed()
