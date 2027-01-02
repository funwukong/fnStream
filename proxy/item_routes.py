"""item 列表/详情（阶段 3 从 app.py 拆出）。

线路文件夹/卡片、item/list、search/list、item 详情、季/集列表、t4 播放。
路由注册仍在 app.py（保持路由表顺序）。
"""
from __future__ import annotations

import asyncio
import base64
import copy
import hashlib
import json
import os
import re
import time
import urllib.parse

from fastapi import Request
from fastapi.responses import JSONResponse, RedirectResponse, Response

import catalog as catalogmod
import foreground as _foreground
import standalone_libs as _standalone_libs
from fnlog import get_logger
from t4_browser import LIB_GUID as T4_LIB_GUID, LIB_TITLE as T4_LIB_TITLE
from viewer_acl import (_CAT_FOLDER_PREFIX, _LINE_FOLDER_PREFIX,
                        _LINE_ITEM_PREFIX, _LINE_SEASON_PREFIX,
                                                                                                _vkey_for_guid)

_log = get_logger("app")

ONLINE_PREFIX = "/v/media/online"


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


CATALOG_GUID_CAT = _AppProxy("CATALOG_GUID_CAT")
CHART_GUID_CAT = _AppProxy("CHART_GUID_CAT")
CHART_LIB_GUIDS = _AppProxy("CHART_LIB_GUIDS")
HOT_GUID_CAT = _AppProxy("HOT_GUID_CAT")
HOT_LEGACY_GUID = _AppProxy("HOT_LEGACY_GUID")
HOT_LIB_GUIDS = _AppProxy("HOT_LIB_GUIDS")
PANSOU_LABEL = _AppProxy("PANSOU_LABEL")
_CATALOG_WINDOW_WAIT = _AppProxy("_CATALOG_WINDOW_WAIT")
_AI_ADULT_WINDOW_WAIT = _AppProxy("_AI_ADULT_WINDOW_WAIT")
_live_browse_enter = _AppProxy("_live_browse_enter")
_live_browse_leave = _AppProxy("_live_browse_leave")
_live_browse_is_active = _AppProxy("_live_browse_is_active")
_CHART_DETAIL_WAIT = _AppProxy("_CHART_DETAIL_WAIT")
_CHART_FAILED_TS = _AppProxy("_CHART_FAILED_TS")
_CHART_FAILED_TTL = _AppProxy("_CHART_FAILED_TTL")
_FOLDER_BIND_FUT = _AppProxy("_FOLDER_BIND_FUT")
_IDJ_DETAIL_WAIT = _AppProxy("_IDJ_DETAIL_WAIT")
_PENDING_MEDIA_CHART = _AppProxy("_PENDING_MEDIA_CHART")
_T4_DETAIL_WAIT = _AppProxy("_T4_DETAIL_WAIT")
_XLIB_EP_MAP = _AppProxy("_XLIB_EP_MAP")
_augment_cached_titles = _AppProxy("_augment_cached_titles")
_brief_speed_badge = _AppProxy("_brief_speed_badge")
_cards_have_match = _AppProxy("_cards_have_match")
_catalog_card = _AppProxy("_catalog_card")
_catalog_filter = _AppProxy("_catalog_filter")
_catalog_subcat_detail = _AppProxy("_catalog_subcat_detail")
_catalog_subcat_list = _AppProxy("_catalog_subcat_list")
_chart_rows_all = _AppProxy("_chart_rows_all")
_client_of = _AppProxy("_client_of")
_empty_item_list_payload = _AppProxy("_empty_item_list_payload")
_folder_title_hint = _AppProxy("_folder_title_hint")
_hongguo_standalone_count = _AppProxy("_hongguo_standalone_count")
_is_pansou_line_name = _AppProxy("_is_pansou_line_name")
_keep_window_task = _AppProxy("_keep_window_task")
_line_speed_badge = _AppProxy("_line_speed_badge")
_managed_task = _AppProxy("_managed_task")
_monotonic = _AppProxy("_monotonic")
_page_args = _AppProxy("_page_args")
_pansou_manual_target = _AppProxy("_pansou_manual_target")
_pansou_mark_user_pick = _AppProxy("_pansou_mark_user_pick")
_schedule_browse_probe = _AppProxy("_schedule_browse_probe")
_should_online = _AppProxy("_should_online")
_xlib_browse_rows = _AppProxy("_xlib_browse_rows")
_xlib_cat = _AppProxy("_xlib_cat")
_xlib_ep_guid = _AppProxy("_xlib_ep_guid")
_xlib_files_for = _AppProxy("_xlib_files_for")
_xlib_on = _AppProxy("_xlib_on")
_xlib_register_media = _AppProxy("_xlib_register_media")
_xlib_season_guid = _AppProxy("_xlib_season_guid")
_zhibo_briefs = _AppProxy("_zhibo_briefs")
_brief_viewable = _AppProxy("_brief_viewable")
_chart_key_open = _AppProxy("_chart_key_open")
_denied_lib_response = _AppProxy("_denied_lib_response")
_favorite_viewable = _AppProxy("_favorite_viewable")
_online_guid_viewable = _AppProxy("_online_guid_viewable")
_online_target_viewable = _AppProxy("_online_target_viewable")
_viewer_can_open_key = _AppProxy("_viewer_can_open_key")
_viewer_can_open_lib = _AppProxy("_viewer_can_open_lib")
_viewer_ctx = _AppProxy("_viewer_ctx")
_vkey_for_guid = _AppProxy("_vkey_for_guid")
catalog = _AppProxy("catalog")
catalog_enabled = _AppProxy("catalog_enabled")
chart_cache = _AppProxy("chart_cache")
chart_card = _AppProxy("chart_card")
chart_guid_by_media = _AppProxy("chart_guid_by_media")
chartmod = _AppProxy("chartmod")
charts_enabled = _AppProxy("charts_enabled")
clientmod = _AppProxy("clientmod")
config = _AppProxy("config")
ensure_folder_bound = _AppProxy("ensure_folder_bound")
ep_media_guid = _AppProxy("ep_media_guid")
ep_video_guid = _AppProxy("ep_video_guid")
episode_guid = _AppProxy("episode_guid")
ext_client = _AppProxy("ext_client")
fnusersmod = _AppProxy("fnusersmod")
forward_upstream = _AppProxy("forward_upstream")
hgdj_enabled = _AppProxy("hgdj_enabled")
hgdjmod = _AppProxy("hgdjmod")
histmod = _AppProxy("histmod")
history = _AppProxy("history")
inj = _AppProxy("inj")
is_hot_guid = _AppProxy("is_hot_guid")
make_guid = _AppProxy("make_guid")
media_guid = _AppProxy("media_guid")
online_search = _AppProxy("online_search")
prefetch_folder_binding = _AppProxy("prefetch_folder_binding")
providers = _AppProxy("providers")
resume_diagmod = _AppProxy("resume_diagmod")
season_guid = _AppProxy("season_guid")
standalone_lib_guid = _AppProxy("standalone_lib_guid")
standalone_lib_name = _AppProxy("standalone_lib_name")
standalone_source_of = _AppProxy("standalone_source_of")
standalone_sources_active = _AppProxy("standalone_sources_active")
start_resolve_chart = _AppProxy("start_resolve_chart")
store = _AppProxy("store")
t4 = _AppProxy("t4")
t4_browser = _AppProxy("t4_browser")
t4_media = _AppProxy("t4_media")
t4_service = _AppProxy("t4_service")
video_guid = _AppProxy("video_guid")
vlibsmod = _AppProxy("vlibsmod")


_PROVIDER_CN = _AppProxy("_PROVIDER_CN")
_apply_marks = _AppProxy("_apply_marks")
_attach_play_duration = _AppProxy("_attach_play_duration")
_attach_related = _AppProxy("_attach_related")
_history_from_snapshot = _AppProxy("_history_from_snapshot")
_t4_selected_target = _AppProxy("_t4_selected_target")
vg_for = _AppProxy("vg_for")


# P0：ai_adult 聚合首屏要跨 CMS + idj/guoapp 合成路由，冷启动常越过 6s
# 窗口；给它更短的有界等待（仍受 _CATALOG_WINDOW_WAIT 上限与测试 patch 约束），
# 超时回已物化缓存并在后台继续翻页，避免把网页端拖到网关超时。
# 默认值由 app 以 _AI_ADULT_WINDOW_WAIT 再导出；本模块经 _AppProxy
# 实时读 app 上的值，patch appmod._CATALOG_WINDOW_WAIT /
# appmod._AI_ADULT_WINDOW_WAIT 均生效。
_AI_ADULT_WINDOW_WAIT_DEFAULT = 3.0


def _catalog_window_wait(cat: str) -> float:
    """分类首屏等待预算（秒）；实时读 app 模块变量以兼容测试 patch。"""
    try:
        wait = float(_CATALOG_WINDOW_WAIT)
    except (AttributeError, TypeError, ValueError):
        _log.debug("catalog window wait read failed", exc_info=True)
        wait = 6.0
    if cat == catalogmod.AI_ADULT_CAT:
        try:
            ai_wait = float(_AI_ADULT_WINDOW_WAIT)
        except (AttributeError, TypeError, ValueError):
            _log.debug("ai_adult window wait read failed", exc_info=True)
            ai_wait = _AI_ADULT_WINDOW_WAIT_DEFAULT
        return min(wait, ai_wait)
    return wait


def _line_season_guid(og: str, line: str, season: int = 1) -> str:
    raw = f"{og}|{line}|{int(season or 1)}".encode("utf-8")
    return _LINE_SEASON_PREFIX + base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _parse_line_season_guid(guid: str) -> tuple[str, str, int] | None:
    if not isinstance(guid, str) or not guid.startswith(_LINE_SEASON_PREFIX):
        return None
    try:
        token = guid[len(_LINE_SEASON_PREFIX):]
        token += "=" * (-len(token) % 4)
        # 线路名可含 "|"：og 无 "|"、季号在尾，首尾切分而非全切
        og, rest = base64.urlsafe_b64decode(token.encode()).decode().split("|", 1)
        line, season = rest.rsplit("|", 1)
        return og, line, int(season or 1)
    except (ValueError, AttributeError):
        _log.debug("_parse_line_season_guid failed: guid=%s", guid, exc_info=True)
        return None


def _line_folder_guid(og: str) -> str:
    if isinstance(og, str) and og.startswith(_LINE_FOLDER_PREFIX):
        return og  # 幂等，避免多次包装
    return _LINE_FOLDER_PREFIX + og


def _parse_line_folder_guid(guid: str) -> str | None:
    if isinstance(guid, str) and guid.startswith(_LINE_FOLDER_PREFIX):
        return guid[len(_LINE_FOLDER_PREFIX):]
    return None


# ---------------------------------------------------------------- 二级分类库卡
# 一级海量库（🎞海量电影…）首页顶部先给一排“二级分类卡”：动作片 / 爱情片 /
# 国产剧 / 美剧 …；点进去是该子类的海报墙。机制与上面的“线路文件夹”相同：
# Directory 卡片 + 专用 guid 前缀，客户端用 parent_guid 回到 item/list。
# 子类完全来自已加载的资源站分类表，不新增任何建库/探测请求。


def _cat_folder_guid(cat: str, genre: str) -> str:
    raw = f"{cat}|{genre}".encode("utf-8")
    return _CAT_FOLDER_PREFIX + base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _parse_cat_folder_guid(guid: str) -> tuple[str, str] | None:
    if not isinstance(guid, str) or not guid.startswith(_CAT_FOLDER_PREFIX):
        return None
    try:
        token = guid[len(_CAT_FOLDER_PREFIX):]
        # P2-17：客户端 base64 的 genre 不做白名单/长度校验。先限 token
        # 长度（防超大输入），解码后再限 cat/genre 长度与字符集。
        if len(token) > 512:
            return None
        token += "=" * (-len(token) % 4)
        cat, genre = base64.urlsafe_b64decode(token.encode()).decode().split("|", 1)
        if len(cat) > 64 or len(genre) > 64:
            return None
        if not re.fullmatch(r"[\w\- ]+", cat) or not re.fullmatch(r"[\w\- ]+", genre):
            return None
        return cat, genre
    except Exception:
        _log.debug("_parse_cat_folder_guid failed", exc_info=True)
        return None


def _line_item_guid(og: str, line: str, index: int = 0) -> str:
    raw = f"{og}|{line}|{int(index or 0)}".encode("utf-8")
    return _LINE_ITEM_PREFIX + base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _parse_line_item_guid(guid: str) -> tuple[str, str, int] | None:
    if not isinstance(guid, str) or not guid.startswith(_LINE_ITEM_PREFIX):
        return None
    try:
        token = guid[len(_LINE_ITEM_PREFIX):]
        token += "=" * (-len(token) % 4)
        # 线路名可含 "|"：og 无 "|"、集号在尾，首尾切分而非全切
        og, rest = base64.urlsafe_b64decode(token.encode()).decode().split("|", 1)
        line, index = rest.rsplit("|", 1)
        return og, line, int(index or 0)
    except (ValueError, AttributeError):
        _log.debug("_parse_line_item_guid failed: guid=%s", guid, exc_info=True)
        return None


def _vod_directory_card(row: dict) -> dict:
    """一级影片卡改为文件夹；进入后陈列该片线路海报，不展开季集。"""
    row["type"] = "Directory"
    row["guid"] = _line_folder_guid(row["guid"])
    row["can_play"] = 0
    row["play_item_guid"] = ""
    row["play_error"] = ""
    row["ancestor_category"] = "Mix"
    # 纯目录身份：文件夹节点不承载文件/视频信息。此前保留 video_guid/path/
    # file_name/runtime 时，网页端会先按“视频”身份解析（拿 video_guid 找详情、
    # 按 file_name 拼播放），解析不到就整页报错；TV/App 会回落成目录。
    # 与 T4 目录节点保持一致：这些字段一律留空。
    row["path"] = ""
    row["file_name"] = ""
    row["video_guid"] = ""
    row["runtime"] = 0
    row["number_of_episodes"] = 0
    row["number_of_seasons"] = 0
    row["local_number_of_episodes"] = 0
    row["local_number_of_seasons"] = 0
    row["season_number"] = 0
    row["episode_number"] = 0
    return row


def _vod_resume_index(brief: dict) -> int:
    if not inj.is_tv(brief):
        return 0
    try:
        ep_guids = store.tv_episode_guids(brief.get("guid", ""), regular_only=True)
        target_eg, _ = history.resume_for_title(brief.get("guid", ""), ep_guids)
        ep = store.get_episode(target_eg) if target_eg else None
        return int((ep or {}).get("index", 0) or 0)
    except (AttributeError, KeyError, TypeError, ValueError):
        return 0


def _provider_display(provider: str) -> str:
    """资源站 id → 播放器里显示的名字（上游 v1.0.0 原样搬）。

    优先用用户在资源站里设置的名称（自定义源 id 形如 custom_xxxx，否则会直接
    露出技术 id），再回退内置中文名表，最后才用原始 id。
    """
    try:
        s = next((x for x in config.all_sources() if x.get("id") == provider), None)
        if s and str(s.get("name") or "").strip():
            return str(s["name"]).strip()
    except Exception:
        _log.debug("_provider_display failed", exc_info=True)
        pass
    return _PROVIDER_CN.get(provider, provider)


def _vod_pansou_card(brief: dict, line: str, index: int, parent: str) -> dict:
    """二级线路墙网盘高清卡：虚拟手动线，不在 store，没有按线集数。

    点卡即手切意图（_seeded_media_target 登记 user_pick），起播走
    preset?line=PanSou → 占位分片 kick 搜索/转存。"""
    og = brief["guid"]
    title = brief.get("title", "")
    row = inj.detail_item(brief)
    item_guid = _line_item_guid(og, line, index)
    folder_guid = _line_folder_guid(og)
    is_tv = inj.is_tv(brief)
    try:
        ep_count = len(store.list_episodes(og, "")) if is_tv else 0
    except Exception:
        _log.debug("_vod_pansou_card failed", exc_info=True)
        ep_count = int(row.get("number_of_episodes") or 0)
    if is_tv:
        row.update({"type": "TV", "number_of_seasons": 1,
                    "number_of_episodes": ep_count})
    else:
        row.update({"type": "Movie", "number_of_seasons": 0,
                    "number_of_episodes": 0,
                    "local_number_of_episodes": 0,
                    "local_number_of_seasons": 0})
    row.update({
        "guid": item_guid,
        "poster": row.get("posters") or "",
        "title": f"{PANSOU_LABEL}｜{title}",
        "can_play": 1,
        "play_item_guid": item_guid,
        "parent_guid": folder_guid,
        "parent_title": title,
        "ancestor_guid": folder_guid,
        "ancestor_name": title,
        "ancestor_category": row.get("type"),
        "local_number_of_episodes": 0,
        "local_number_of_seasons": 0,
        "overview": "来源：PanSou 网盘高清（手动线）\n"
                    "点击后手动粘贴网盘分享链接转存播放；未登录时播放画面"
                    "出扫码二维码，扫码后自动继续。\n\n" + (brief.get("overview") or ""),
    })
    return _apply_marks(row)


def _is_script_lib(s: dict) -> bool:
    return str(s.get("kind") or "") in ("idj", "drpy") \
        or bool(s.get("drpy"))


def _is_drpy_lib(s: dict) -> bool:
    return str(s.get("kind") or "") == "drpy" or bool(s.get("drpy"))


def _line_source_key(brief: dict, target: dict) -> str:
    """线路所属来源身份：合并 brief 线名带 provider:: 前缀；独立库
    单源 brief 线名是裸线路名（如 4K/1080P 清晰度线），来源身份在
    play_from（idj）/locator/online_id/catalog_source 里。按线名
    分组会把同一条目的两条线路拆成两张重复卡（修 bug「独立库
    双线路重复显示」），必须按来源分组、每来源一张卡，线路在
    详情/播放里切换。"""
    line = str(target.get("line") or "")
    if "::" in line:
        return line.split("::", 1)[0]
    pf = str(target.get("play_from") or "")
    if pf:
        # play_from="<源id>:<flag线名>"（py/drpy detail）：来源身份
        # 只取源 id，否则每条线路拆成一张重复卡
        return pf.split(":", 1)[0] if ":" in pf else pf
    loc = brief.get("locator") or {}
    if loc.get("source_id"):
        return str(loc["source_id"])
    if brief.get("catalog_source"):
        return str(brief["catalog_source"])
    oid = str(brief.get("online_id") or "")
    if ":" in oid:
        return oid.split(":", 1)[0]
    return line


def _vod_line_card(brief: dict, line: str, index: int, parent: str) -> dict:
    og = brief["guid"]
    provider = _line_source_key(brief, {"line": line})
    source = _provider_display(provider)
    title = brief.get("title", "")
    row = inj.detail_item(brief)
    item_guid = _line_item_guid(og, line, index)
    folder_guid = _line_folder_guid(og)
    is_tv = inj.is_tv(brief)
    if is_tv:
        try:
            ep_count = len(store.list_episodes(og, line))
        except Exception:
            _log.debug("_vod_line_card failed: line=%s", line, exc_info=True)
            ep_count = int(row.get("number_of_episodes") or 0)
        row.update({
            "type": "TV",
            "number_of_seasons": 1,
            "number_of_episodes": ep_count,
        })
    else:
        row.update({
            "type": "Movie",
            "number_of_seasons": 0,
            "number_of_episodes": 0,
            "local_number_of_episodes": 0,
            "local_number_of_seasons": 0,
        })
    # 线路墙单线卡：角标取该线自己的实测速度（不是全片最大值）。
    lsb = _line_speed_badge(line)
    row.update({
        "guid": item_guid,
        "poster": row.get("posters") or "",
        "title": f"{source}｜{title}" + (f" ·{lsb}" if lsb else ""),
        "can_play": 1,
        "play_item_guid": item_guid,
        "parent_guid": folder_guid,
        "parent_title": title,
        "ancestor_guid": folder_guid,
        "ancestor_name": title,
        "ancestor_category": row.get("type"),
        "local_number_of_episodes": 0,
        "local_number_of_seasons": 0,
        "overview": f"来源：{source}\n点击以该线路为优先种子起播，仍走竞速选最快线。\n\n"
                    + (brief.get("overview") or ""),
    })
    return _apply_marks(row)


def _seeded_media_target(mg: str, request: Request | None = None) -> dict | None:
    """线路卡 guid -> 该线路的播放目标（选集身份），但只是竞速种子，不是固定线。

    上游 v1.0.0 的 _fixed_media_target 在此返回 _fixed_line=True，调用方据此
    去掉 auto=1、跳过竞速——与冻结的竞速/最快线记忆冲突，不搬。
    这里只标记 _line_seed：调用方（play/play、media/range、stream）仍按
    auto=1 起播走竞速，种子只决定“播哪条线的第几集”、并在竞速候选排序里
    作最后一级 tiebreak；绝不改 _race_fastest / _race_candidates 的
    吞吐打分与最快线记忆主导顺序。
    """
    parsed = _parse_line_item_guid(mg)
    if not parsed:
        return None
    og, line, index = parsed
    if request is not None:
        try:
            index = int(request.query_params.get("index", index) or index)
        except (TypeError, ValueError):
            pass
    brief = store.get_title_by_guid(og)
    if not brief:
        return None
    # PanSou 网盘高清是虚拟手动线（不在 store）：点线路墙卡即手切意图，
    # 直接登记并返回手动 target，不解析、不测速。
    if _is_pansou_line_name(line):
        _pansou_mark_user_pick(mg)
        is_tv = inj.is_tv(brief)
        return dict(_pansou_manual_target(index), online_guid=og,
                    title=brief.get("title", ""),
                    ep_guid=episode_guid(og, "", index) if is_tv else "",
                    kind="episode" if is_tv else "title", _line_seed=line)
    line, index = _normalize_line_index(og, line, index)
    target = store.resolve_episode(og, line, index)
    if not target:
        return None
    is_tv = inj.is_tv(brief)
    return dict(target, online_guid=og, title=brief.get("title", ""),
                ep_guid=episode_guid(og, "", index) if is_tv else "",
                kind="episode" if is_tv else "title", _line_seed=line)


def _vod_folder_detail(guid: str, client) -> JSONResponse | None:
    """仅专用文件夹 guid 返回目录；原影片详情与播放身份保持不变。"""
    og = _parse_line_folder_guid(guid)
    if not og:
        return None
    brief = store.get_title_by_guid(og)
    if brief:
        row = inj.detail_item(brief)
    else:
        item = chart_cache.get_guid(og)
        if item:
            row = chart_card(item)
        else:
            # 三级回退：catalog 分类页的 brief（零网络）。修复「文件夹不存在」：
            # 冷片绑定未完成且不是榜单片时，旧逻辑直接返回 None，详情落到
            # 官方后端被判 guid 不存在，Web 端弹「文件夹不存在/可能被删除」。
            cb = catalog.find_brief_by_guid(og)
            if cb is None:
                return None
            row = inj.detail_item(dict(cb, guid=og))
    row["guid"] = _line_folder_guid(og)
    row = _vod_directory_card(row)
    return JSONResponse({"code": 0, "msg": "", "data":
                         clientmod.normalize_detail(row, client)})


async def _vod_line_detail(guid: str, client) -> JSONResponse | None:
    parsed = _parse_line_item_guid(guid)
    if not parsed:
        return None
    og, line, index = parsed
    # 线路卡详情是选集墙入口：idj/drpy 占位 brief 未加载 detail
    # 时先懒加载（有界等待），否则卡片 type=Movie、集数 0，客户端
    # 不再请求 season/episode，表现为能播第一集但没可选集数。
    brief = await _ensure_title_detail(og)
    if not brief:
        return None
    if _is_pansou_line_name(line):
        row = _vod_pansou_card(brief, line, index, og)
    else:
        row = _vod_line_card(brief, line, index, og)
    return JSONResponse({"code": 0, "msg": "", "data":
                         clientmod.normalize_detail(row, client)})


async def _ensure_idj_folder_detail(parent: str) -> dict | None:
    """idj/guoapp 占位条目进线路墙前先懒加载真实分集。

    合成/独立库条目落 store 时只有占位线路（direct=False），
    target_lines 会把它过滤掉，线路墙恒空（真机「有显示、点开
    无数据」）。详情/季集路由早已调 _load_idj_detail，唯独线路
    文件夹漏了。store 无此条目但 catalog dense 有带 locator 的
    brief（重启后）时先落 store 再加载，不走按片名搜索绑定。
    等待有界（detail 预算 12s，含池排队）：超时后台单飞继续，
    下次打开命中。旧 6s 在多源深翻池繁忙时必超时，线路卡以
    Movie/占位集返回，选集墙不出现、播放走占位 token。
    非 idj 条目返回 None，调用方走原绑定链路。.db 条目例外：
    本地库 brief 本身即完整详情（线路/选集齐全、无需懒加载），
    冷重建后直接返回——旧实现重建落 store 后被 kind 门丢弃
    返回 None，冷态详情/线路墙/播放全断（修 bug「.db没播放
    详情页-冷重建被丢弃」）。
    """
    brief = store.get_title_by_guid(parent)
    if not brief:
        # .db 冷 guid（brief 被淘汰/落盘防抖内重启/历史直达）：
        # 扫本地库反查重建，否则详情/线路墙/播放全断只能重浏览。
        try:
            import dblib as _dblib
            _t = await asyncio.to_thread(
                _dblib.find_by_guid, parent, config.all_sources())
            if _t is None:
                _t = await asyncio.to_thread(
                    _dblib.find_by_derived_guid, parent,
                    config.all_sources())
            if _t is not None:
                await asyncio.to_thread(store.remember_titles, [_t])
                # 剧集卡成员行旧 guid 直达时 brief 落在整剧 guid 下
                brief = store.get_title_by_guid(parent) or \
                    store.get_title_by_guid(make_guid(_t))
        except (OSError, RuntimeError, ValueError, TypeError, KeyError):
            _log.debug("dblib cold brief rebuild failed: %s", parent,
                       exc_info=True)
    if not brief:
        cb = catalog.find_brief_by_guid(parent)
        if cb and (cb.get("locator") or {}).get("kind") in ("idj", "drpy"):
            await asyncio.to_thread(
                store.remember_merged, [dict(cb, guid=parent)])
            brief = store.get_title_by_guid(parent)
    if not brief:
        return None
    if (brief.get("locator") or {}).get("kind") == "dblib":
        return brief
    if (brief.get("locator") or {}).get("kind") not in ("idj", "drpy"):
        return None
    if not (brief.get("locator") or {}).get("loaded_at"):
        try:
            await asyncio.wait_for(_app_name("_load_idj_detail")(parent),
                                   timeout=float(_IDJ_DETAIL_WAIT) + 5)
        except Exception:
            _log.debug("idj folder detail load pending: guid=%s",
                       parent, exc_info=True)
        brief = store.get_title_by_guid(parent) or brief
    return brief


async def _ensure_title_detail(guid: str) -> dict | None:
    """详情/季/集路由统一懒加载兜底（issue#25 P0-1）。

    idj/drpy 未加载走 _load_idj_detail；CMS brief 集数不足走
    providers.ensure_brief_detail 同步补 detail（有界等待，超时
    后台继续）。此前 CMS 只靠后台预取，聚合搜索/分类库不排预取
    时选集墙恒只有 brief 的 1 集。返回最新 brief（或 None）。
    """
    brief = store.get_title_by_guid(guid)
    if not brief:
        brief = await _ensure_idj_folder_detail(guid)
    if not brief:
        return None
    kind = str((brief.get("locator") or {}).get("kind") or "")
    if kind == "dblib":
        return brief  # 本地库详情完整，不走 CMS 补 detail
    if kind in ("idj", "drpy"):
        if not (brief.get("locator") or {}).get("loaded_at"):
            await _app_name("_load_idj_detail")(guid)
            brief = store.get_title_by_guid(guid) or brief
        return brief
    try:
        if providers.title_needs_detail(brief):
            wait = float(os.environ.get(
                "FNMEDIA_CMS_DETAIL_WAIT", "6") or 6)
            await providers.ensure_brief_detail(
                brief, config.all_sources(), timeout=wait)
            brief = store.get_title_by_guid(guid) or brief
    except (OSError, ValueError, TypeError, RuntimeError,
            AttributeError, KeyError):
        _log.debug("cms detail lazy load failed: guid=%s", guid,
                   exc_info=True)
    return brief


def _normalize_line_index(og: str, line: str, index: int) -> tuple[str, int]:
    """(线,集) 组合校验（issue#27）：指定线集数短于请求集时换到
    有该集的最长线（集身份不变）；集号超出全部线路时钳到末集。
    避免生成索引里不存在的 media_guid 组合落官方。"""
    brief = store.get_title_by_guid(og)
    if not brief or _is_pansou_line_name(line):
        return line, max(0, int(index or 0))
    lines = brief.get("lines", {}) or {}
    counts = {ln: len(store._playable_eps(eps))
              for ln, eps in lines.items()}
    counts = {ln: n for ln, n in counts.items() if n > 0}
    if not counts:
        return line, max(0, int(index or 0))
    index = max(0, int(index or 0))
    if counts.get(line, 0) > index:
        return line, index
    longest = max(counts, key=lambda ln: counts[ln])
    if counts[longest] > index:
        return longest, index
    return longest, counts[longest] - 1


def _log_play_miss(entry: str, guid: str, reason: str) -> None:
    """播放链解析 miss 落上游前记一条可观测日志（issue#27）：
    入口/guid 类型/og/线/集/brief 与集索引命中情况，凭日志定性。
    只记身份与计数，不记 URL/标题。"""
    try:
        parsed = _parse_line_item_guid(guid or "")
        if parsed:
            og, line, index = parsed
            kind = "line_item"
        else:
            og, line, index = guid or "", "", -1
            kind = "title_or_ep"
            ep = store.get_episode(guid) if guid else None
            if ep:
                og, index, kind = ep.get("online_guid", ""), ep.get("index", -1), "episode"
            else:
                target = store.resolve_media_guid(guid) if guid else None
                if target:
                    og = target.get("online_guid", "")
                    line, index = target.get("line", ""), target.get("index", -1)
                    kind = "media"
        brief = store.get_title_by_guid(og) if og else None
        ep_hit = bool(brief and index is not None and index >= 0
                      and store.get_episode(episode_guid(og, "", int(index))))
        lines_n = {ln: len(store._playable_eps(eps))
                   for ln, eps in (brief or {}).get("lines", {}).items()} \
            if brief else {}
        _log.warning(
            "play miss entry=%s reason=%s kind=%s guid=%s og=%s line=%s "
            "index=%s brief=%s ep_index_hit=%s playable_lines=%s",
            entry, reason, kind, guid, og, line, index,
            bool(brief), ep_hit, lines_n)
    except (AttributeError, TypeError, ValueError, KeyError):
        _log.debug("play miss log failed", exc_info=True)


async def _ensure_playable_detail(guid: str) -> dict | None:
    """播放三入口（play/info、stream/list、play/play）懒加载兜底
    （issue#27）：guid 能定位到标题且集解析不到/详情未补时，先有界
    _ensure_title_detail 再让调用方重试；已可播直接返回不等待，
    不给正常起播加延迟。定位不到标题（未知 media guid）返回 None。"""
    if not guid:
        return None
    parsed = _parse_line_item_guid(guid)
    if parsed:
        og, line, index = parsed
        brief = store.get_title_by_guid(og)
        # resolve_episode 会钳集号，不能只看它非空：请求集必须
        # 真在集索引里（或电影单集可播）才算已加载。
        if brief and store.resolve_episode(og, line, index) \
                and (not inj.is_tv(brief)
                     or store.get_episode(episode_guid(og, "", index))):
            return brief
        return await _ensure_title_detail(og)
    ep = store.get_episode(guid)
    if ep:
        return store.get_title_by_guid(ep.get("online_guid", ""))
    brief = store.get_title_by_guid(guid)
    if brief:
        if inj.is_tv(brief) and not store.tv_episode_guids(
                guid, regular_only=True):
            return await _ensure_title_detail(guid) or brief
        try:
            if providers.title_needs_detail(brief):
                return await _ensure_title_detail(guid) or brief
        except (AttributeError, TypeError, ValueError, KeyError):
            _log.debug("playable detail check failed", exc_info=True)
        return brief
    target = store.resolve_media_guid(guid)
    if target:
        return store.get_title_by_guid(target.get("online_guid", ""))
    # 冷标题 guid（重启/淘汰/历史直达）：.db 本地反查重建，
    # 否则 play/info、stream/list 冷态恒 404 没播放详情页。
    return await _ensure_title_detail(guid)


def _pending_chart_put(mg: str, guid: str) -> None:
    """_PENDING_MEDIA_CHART 有界写（上限 1000，淘汰最旧）。"""
    _PENDING_MEDIA_CHART[mg] = guid
    while len(_PENDING_MEDIA_CHART) > 1000:
        _PENDING_MEDIA_CHART.pop(next(iter(_PENDING_MEDIA_CHART)), None)


async def _vod_line_folder(parent: str, body: dict, client) -> JSONResponse:
    """二级线路海报墙：整片/整剧按线路直接播放，不展示每集。

    文件夹打开必须快速返回：已有绑定立即出线路；未绑定只给极短等待，后台单飞继续
    绑定，下一次轮询/重进即可显示完整线路，避免二级菜单卡 8 秒。
    """
    # 强制刷新指令（上游 beta.2）：body 带 refresh=1/force=1 时清除该 guid 的
    # 绑定缓存与在途任务，重新触发全网搜索绑定。用于「刷出空白/加载中」时手动
    # 强制刷新出资源。
    _force = str(body.get("refresh") or body.get("force") or "") in ("1", "true", "yes")
    lib = (body.get("ancestor_guid") or "").strip()
    lib_cat = CATALOG_GUID_CAT.get(lib)
    _idj_brief = None
    if lib_cat is not None and not _force:
        # idj/guoapp 合成条目已有占位线路落 store，下面的空墙判定
        # 会误以为已绑定而放行到恒空的线路墙；先懒加载真实分集。
        _idj_brief = await _app_name("_ensure_idj_folder_detail")(parent)
    if lib_cat is not None and not _force and not _idj_brief:
        # 海量库首屏由二次请求把整批影片包装成线路文件夹（guid 里已带原片 guid）。
        # 首次进入时原片可能还没落 store：同步等待按片名绑定最多 8s，网页端网关
        # 等不到就回“网络异常”。这里先返回同构空墙，绑定转后台单飞，下次刷新即出线路。
        _bound = store.get_title_by_guid(parent)
        if not (_bound and _bound.get("lines")):
            prefetch_folder_binding(_line_folder_guid(parent))
            title = (_folder_title_hint(parent)
                     or (catalog.find_brief_by_guid(parent) or {}).get("title")
                     or "")
            return JSONResponse({"code": 0, "msg": "", "data":
                                 _empty_item_list_payload(
                                     title or "线路", "Movie", parent)})
    if _force:
        try:
            store._titles.pop(parent, None)
            store._orig.pop(parent, None)
            store._rebuild_index()
            _FOLDER_BIND_FUT.pop(parent, None)
        except (TypeError, ValueError, KeyError, AttributeError, IndexError):
            _log.debug("_vod_line_folder force refresh failed", exc_info=True)
            pass
    brief = _idj_brief or store.get_title_by_guid(parent)
    if brief and (brief.get("locator") or {}).get("kind") in ("idj", "drpy") \
            and not (brief.get("locator") or {}).get("loaded_at"):
        brief = await _app_name("_ensure_idj_folder_detail")(parent) or brief
    if not brief:
        brief = await _app_name("_ensure_idj_folder_detail")(parent)
    if not brief:
        # 冷片（榜单 chart 或海量分类 catalog，均可能尚未落库）：进入二级目录即
        # 主动按片名快速搜索并在本次请求内短等待绑定，命中后直接列出可播线路，
        # 无需用户手动下拉刷新。单飞去重，第二次进入复用在途/已落库结果。
        # 等待预算读配置 folder_bind_wait（默认 8.0 秒）。
        brief = await ensure_folder_bound(parent)
        if not brief:
            # fork 无上游的 _CHART_FAIL_LEVEL：只清短冷却，避免重进被冷却挡住持续空目录。
            _CHART_FAILED_TS.pop(parent, None)
    title = (brief or chart_cache.get_guid(parent) or
             catalog.find_brief_by_guid(parent) or {}).get("title", "")
    if not brief:
        # 未命中：返回空列表让客户端继续显示「加载中」并自动重试；后台绑定
        # （单飞 + 全源兜底）命中后，客户端重试/重进即出真实线路。
        # 不塞占位卡——can_play=None 会被 TV 严格模型解析为「无数据/加载失败」。
        return JSONResponse({"code": 0, "msg": "", "data": {
            "mdb_name": title or "线路", "mdb_category": "Movie", "top_dir": "",
            "dir": parent, "total": 0, "list": [], "jump_list": None}})
    index = _vod_resume_index(brief)
    lines = store.target_lines({"online_guid": parent, "index": index})
    # 同一资源站常有“解析线 + m3u8直放线”两种技术线路。二级海报墙按来源聚合，
    # 每个来源只展示一张卡，优先 m3u8/直放线；解析线仍可进入播放后的线路菜单。
    source_rows: dict[str, dict] = {}
    for t in lines:
        line = t.get("line")
        if not line:
            continue
        provider = _line_source_key(brief, t)
        old = source_rows.get(provider)
        if old is None:
            source_rows[provider] = t
            continue
        old_direct = bool(old.get("m3u8") or not old.get("resolve"))
        new_direct = bool(t.get("m3u8") or not t.get("resolve"))
        if new_direct and not old_direct:
            source_rows[provider] = t
    rows = [_vod_line_card(brief, t["line"], index, parent)
            for t in source_rows.values() if t.get("line")]
    # 不在【海报下方/二级线路墙】展示网盘高清入口：该入口点进去会提示无权
    # 访问（网盘线是虚拟手动线，不在 store、无按线集数）。网盘高清仅保留在
    # 播放页的线路菜单里（见 _line_choices），由用户手动切换或作为兜底自动切换。
    rows = clientmod.normalize_cards(rows, client)
    # 电视剧线路墙仍归入 TV，保证客户端加载剧集模型与选集入口。
    mdb_category = "TV" if inj.is_tv(brief) else "Movie"
    if not rows and (brief.get("locator") or {}).get("kind") in ("idj", "drpy") \
            and not (brief.get("locator") or {}).get("loaded_at"):
        # detail 还没加载完（后台单飞继续）：明示加载中而非裸
        # 「无数据」，用户稍后刷新/重进即出线路。
        return JSONResponse({"code": 0,
                             "msg": "详情加载中，请稍后刷新", "data": {
            "mdb_name": f"{brief.get('title', '')} · 加载中，请稍后刷新",
            "mdb_category": mdb_category, "top_dir": "", "dir": parent,
            "total": 0, "list": [], "jump_list": None}})
    return JSONResponse({"code": 0, "msg": "", "data": {
        "mdb_name": f"{brief.get('title', '')} · {len(rows)}条线路",
        "mdb_category": mdb_category, "top_dir": "", "dir": parent,
        "total": len(rows), "list": rows, "jump_list": None}})


def _mirror_item_ts(info: dict) -> dict:
    """续播位置与起播时长同时写进嵌套 item（上游 _ensure_resume_duration）。

    客户端起播定位用 ``ts > duration ? duration : ts``：item.duration=0
    会把有效 ts 钳成 0。ts>0 且 item.duration 仍为 0 时给 duration=ts+60
    兜底；真实时长（_attach_play_duration 的 CMS vod_duration / HLS
    EXTINF 求和）绝不被兜底覆盖——兜底只在 duration 仍为 0 时生效，且
    调用点上 _attach 在后时会以真实时长覆盖兜底值。Web 读外层 ts，
    App/TV（Flutter）严格模型读 item.ts / item.watched_ts；三处续播点
    必须一致，否则移动端拿到 item.ts=0 会从头播放。只在调用方已算出真实
    ts 后调用；榜单骨架分支（ts=0）不调。
    """
    try:
        ts = int(float(info.get("ts") or 0))
        item = info.get("item")
        if isinstance(item, dict) and ts > 0:
            dur = int(float(item.get("duration") or 0))
            if dur <= 0:
                # 留出余量，避免边界相等仍被判定 ts > duration
                item["duration"] = ts + 60
            # Web 读外层 ts；App/TV（Flutter）严格模型读 item.ts / item.watched_ts。
            item["ts"] = ts
            item["watched_ts"] = ts
            _dur = int(float(item.get("duration") or 0))
            if _dur > 0:
                item["runtime"] = max(1, int(_dur / 60))
    except (TypeError, ValueError):
        pass
    return info


# 上游同名：_ensure_resume_duration 即 _mirror_item_ts 的完整语义。
_ensure_resume_duration = _mirror_item_ts


def _diag_play_info(guid: str, info: dict) -> dict:
    """续播诊断钩子：play/info 返回前记一条事件；诊断失败绝不影响播放。"""
    try:
        resume_diagmod.note_info(guid, info)
    except Exception:
        _log.debug("_diag_play_info failed: guid=%s", guid, exc_info=True)
        pass
    return info


def _diag_record_canon_key(ig: str) -> str | None:
    """play/record 诊断用的规范键：优先取刚存下的 history 记录里的
    canon_key 字段；没有（未存入 history，如透传上游）时用
    history.canonical_key_for_guid 对 guid 现算；算不到返回 None。
    只读诊断，失败返回 None，绝不影响播放。"""
    try:
        rec = history.get(ig)
        if isinstance(rec, dict) and rec.get("canon_key"):
            return str(rec["canon_key"])
    except Exception:
        _log.debug("_diag_record_canon_key failed", exc_info=True)
        pass
    try:
        return histmod.canonical_key_for_guid(ig)
    except Exception:
        _log.debug("_diag_record_canon_key failed", exc_info=True)
        return None


def _vod_play_info_from_snapshot(og: str, line: str, index: int,
                                 client) -> JSONResponse | None:
    """store 淘汰后，用历史快照为固定线路卡重建 play/info。

    快照按基础集 guid 存了当前集线路；这里尊重请求里显式的 line/index，
    只借快照里的 brief 元数据与 ts，不回注 store，避免污染完整缓存。
    移植上游 beta.3；fork 适配：续播点走 _mirror_item_ts（即上游
    _ensure_resume_duration）+ _attach_play_duration（真实时长）。
    """
    try:
        eg = episode_guid(og, "", index)
        rec = history.get(eg) or history.get(og)
        if not rec:
            rec = history.latest_episode_record(og)
        if not rec:
            return None
        brief, snap_ep = _history_from_snapshot(rec)
        if not brief or not snap_ep:
            return None
        snap_ep = dict(snap_ep)
        snap_ep["index"] = index
        snap_ep["ep_guid"] = eg
        snap_ep["season"] = snap_ep.get("season") or 1
        snap_ep["season_guid"] = season_guid(og, int(snap_ep.get("season") or 1))
        # 能从快照重建出 snap_ep（带集序号）即按剧集 Episode 处理；不能依赖
        # is_tv(brief)，因为快照只含当前集线路，_ep_count 会把连载剧误判成电影。
        if snap_ep.get("index") is not None:
            info = inj.episode_play_info(snap_ep)
            info["type"] = "Episode"
            info["guid"] = eg
            info["media_guid"] = ep_media_guid(eg, line)
            info["video_guid"] = ep_video_guid(eg, line)
            witem = info.get("item") or {}
            witem["guid"] = _line_item_guid(og, line, index)
            witem["parent_guid"] = _line_season_guid(
                og, line, int(snap_ep.get("season") or 1))
            witem["media_guid"] = ep_media_guid(eg, line)
            witem["video_guid"] = ep_video_guid(eg, line)
            info["ts"] = rec.get("ts", 0)
        else:
            info = inj.play_info(brief)
            info["media_guid"] = ep_media_guid(og, line)
            info["video_guid"] = ep_video_guid(og, line)
            info["ts"] = rec.get("ts", 0)
        _mirror_item_ts(info)
        _attach_play_duration(info, ep=snap_ep, brief=brief)
        info = _diag_play_info(eg, info)
        return JSONResponse({"code": 0, "msg": "", "data":
                             clientmod.normalize_detail(info, client)})
    except Exception:
        _log.info("fixed-line snapshot fallback failed", exc_info=True)
        return None


def _vod_play_info(guid: str, client) -> JSONResponse | None:
    parsed = _parse_line_item_guid(guid)
    if not parsed:
        return None
    og, line, index = parsed
    line, index = _normalize_line_index(og, line, index)
    brief = store.get_title_by_guid(og)
    if not brief:
        return _vod_play_info_from_snapshot(og, line, index, client)
    # 必须尊重请求中显式编码的集 index：线路卡已用 _vod_resume_index 生成默认
    # 续播卡，而 episode/list 的每一集与原生自动连播的“下一集”都有明确 guid。
    # 不能再拿 latest_episode_record 覆盖它，否则手动选集和连播都会退回最近观看集。
    # （移植上游 beta.4：旧的 latest_episode_record 覆盖逻辑已删除；其余
    # _finished 守卫——如 _online_play_info 里的——保留不动。）
    # （抄上游 v1.1.0 app.py:3847-3849：PanSou 虚拟手动线不在 store，
    # 用其专用 target，不做普通集解析。）
    is_pansou = _is_pansou_line_name(line)
    if is_pansou:
        target = _pansou_manual_target(index)
    else:
        target = store.resolve_episode(og, line, index)
        if not target:
            return _vod_play_info_from_snapshot(og, line, index, client)
    is_tv = inj.is_tv(brief)
    eg = episode_guid(og, "", index)
    base_guid = eg if is_tv else og
    ep = None
    if is_tv:
        ep = store.get_episode(eg)
        if not ep:
            return _vod_play_info_from_snapshot(og, line, index, client)
        info = inj.episode_play_info(ep)
    else:
        info = inj.play_info(brief)
    info["guid"] = base_guid
    # TVBox/VOD：点击即播当前续播集，但保留TV模型以显示选集入口。
    info["type"] = "TV" if is_tv else "Movie"
    info["media_guid"] = ep_media_guid(eg, line)
    info["video_guid"] = ep_video_guid(eg, line)
    item = inj.detail_item(brief)
    # （抄上游 v1.1.0 app.py:3893-3895：手动线按全局集索引计集数，
    # 来源显示固定网盘标签；普通线保持 fork 原有按线统计与来源显示。）
    if is_pansou:
        ep_count = len(store.tv_episode_guids(og, regular_only=True)) if is_tv else 0
        source_label = PANSOU_LABEL
        play_note = "指定线路直接播放，不自动竞速。"
    else:
        ep_count = len(store.list_episodes(og, line)) if is_tv else 0
        source_label = _provider_display(line.split('::', 1)[0])
        play_note = "以该线路为优先种子起播，仍走竞速选最快线。"
    item.update({
        "guid": base_guid,
        "type": "TV" if is_tv else "Movie",
        "can_play": 1,
        "play_item_guid": base_guid,
        "parent_guid": og,
        "parent_title": brief.get("title", ""),
        "number_of_episodes": ep_count,
        "number_of_seasons": 1 if is_tv else 0,
        "local_number_of_episodes": 0,
        "local_number_of_seasons": 0,
        "overview": f"来源：{source_label}\n{play_note}\n\n{brief.get('overview') or ''}",
    })
    info["item"] = item
    # 续播位置：优先该集自己的记录；第 1 集没有集记录时回填标题记录的位置
    #（客户端以标题/季/文件夹 guid 上报进度时落到标题键上，见 history.position）。
    info["ts"] = history.position(base_guid, og, is_first=(index == 0))
    _mirror_item_ts(info)
    # 真实时长：顶层 duration 与 item.duration 两处都给（见 _attach_play_duration）。
    _attach_play_duration(info, ep=ep, brief=brief)
    info = _diag_play_info(guid, info)
    return JSONResponse({"code": 0, "msg": "", "data":
                         clientmod.normalize_detail(info, client)})


def _normalize_history_guid(guid: str) -> str:
    """把带线路/文件夹身份的复合 guid 归一化为基础影片/集 guid，保证历史、收藏、已看
    都按原片身份记录，不按资源站拆分；非复合 guid 原样返回。

    文件夹卡（首页/热门/分类/榜单的 _vod_directory_card，guid 为
    fnmedia-line-folder:<og>）与线路季卡（fnmedia-line-season:…）本身不是
    可播身份：前者归一化到所属标题，后者同样归一化到所属标题——否则
    play/record 与收藏/已看端点在 store 里查不到它们，会把进度/收藏
    直接透传给官方后端丢掉（官方回 -6，客户端提示失败）。
    """
    if not isinstance(guid, str):
        return guid or ""
    folder_og = _parse_line_folder_guid(guid)
    if folder_og:
        return folder_og
    parsed = _parse_line_item_guid(guid)
    if parsed:
        og, _line, index = parsed
        brief = store.get_title_by_guid(og)
        if brief and inj.is_tv(brief):
            return episode_guid(og, "", index)
        return og
    season = _parse_line_season_guid(guid)
    if season:
        return season[0]
    # 已知标题/集 guid 直接返回：列表逐行 _apply_marks 都走这里，
    # 此前无条件落到 resolve_media_guid 冷 miss 全扫 _ep_index，
    # 43 源时 96 行同步段超 90s 冻死事件循环被看门狗杀（真机日志）。
    if store.get_title_by_guid(guid) or store.get_episode(guid):
        return guid
    # 普通季卡 guid（season_guid hash，turbo 借鉴 5）：反查所属标题。
    if True:
        try:
            meta = store.get_season(guid)
        except (AttributeError, TypeError, ValueError, KeyError):
            meta = None
        if meta and meta.get("online_guid"):
            return meta["online_guid"]
    # media/video guid（play/info 返回给播放器的那两个 hash guid）：
    # 客户端上报进度/收藏/已看时 item_guid 可能直接用它们。hash 不可逆推，
    # 只能查 store 的反查索引：标题级（"t:"）归一化到标题 guid；集级
    # （"e:"）归一化到集 guid——但电影按标题续播，集级也归一化到标题，
    # 否则进度落在集键上、电影重开时按标题查不到。查不到的原样返回，
    # 调用方守门仍会把它透传给官方，不误吞本地官方条目的上报。
    target = store.resolve_media_guid(guid)
    if target:
        if target.get("kind") == "title":
            return target.get("online_guid") or guid
        brief = store.get_title_by_guid(target.get("online_guid", ""))
        if brief is not None and not inj.is_tv(brief):
            return target.get("online_guid") or guid
        return target.get("ep_guid") or guid
    return guid


def _record_item_guid(body: dict) -> str:
    """play/record 一次上报的本地身份：body 里 item_guid / video_guid /
    media_guid 三个字段，任何一个能解析到本地影片/集就算。

    集身份优先于标题身份：客户端以标题 guid 作 item_guid、却在
    video/media 字段里带上当集 video guid 时（如第 4 集），进度属于
    该集；只落到标题的话，标题记录只回填第 1 集，第 4 集进度就丢了。
    三个字段都解析不到时回退到归一化后的 item_guid（调用方守门透传）。
    榜单骨架是例外：play/info 已返回标题级 media/video guid，但绑定
    尚未完成、标题还没进 store；此时按榜单 guid 记下，绑定后同一 guid
    即标题 guid，续播仍能接上。
    """
    cands: list[str] = []
    raw = [body.get(k) for k in
           ("item_guid", "guid", "video_guid", "media_guid", "parent_guid")]
    for v in raw:
        if isinstance(v, str) and v:
            n = _normalize_history_guid(v)
            if n and n not in cands:
                cands.append(n)
    for n in cands:
        if store.get_episode(n):
            return n
    for n in cands:
        brief = store.get_title_by_guid(n)
        if not brief:
            continue
        if inj.is_tv(brief):
            # turbo 借鉴 3：目录/季卡 guid 上报时反查真实集写入。
            # 显式集号字段优先；否则目录类上报落到该剧最近未看完
            # 的集级记录那一集（正在播的那集），不落标题键只回填第1集。
            idx = None
            for k in ("episode_index", "index"):
                if isinstance(body.get(k), int) and body[k] >= 0:
                    idx = body[k]; break
            if idx is None:
                for k in ("episode_number", "episode"):
                    if isinstance(body.get(k), int) and body[k] >= 1:
                        idx = body[k] - 1; break
            is_directory = any(
                isinstance(v, str) and v and v != n and
                _normalize_history_guid(v) == n for v in raw)
            if idx is None and is_directory:
                try:
                    rec = history.latest_episode_record(n)
                except (AttributeError, TypeError, ValueError, KeyError):
                    rec = None
                snap = (rec or {}).get("snapshot") or {}
                if rec and not history._finished(rec) \
                        and snap.get("_ep_index") is not None:
                    idx = int(snap["_ep_index"])
            if idx is not None:
                eg = episode_guid(n, "", idx)
                if store.get_episode(eg):
                    return eg
        return n
    for key in ("video_guid", "media_guid"):
        v = body.get(key)
        if isinstance(v, str) and v:
            cg = chart_guid_by_media(v)
            if cg:
                return cg
    return cands[0] if cands else ""

def _resolve_play_guid(guid: str) -> str:
    """播放载荷 guid 兼容（turbo 借鉴 5）：季卡/目录卡/media/video
    guid 归一到标题/集 guid；线路卡保留（带线+集序号语义）；
    未知 guid 原样返回（调用方透传官方，不误吞本地条目）。"""
    if not isinstance(guid, str) or not guid:
        return ""
    if _parse_line_item_guid(guid):
        return guid
    return _normalize_history_guid(guid)


def _play_payload_guid(body: dict) -> str:
    """从播放请求 body 提取可播 guid，兼容 4 种载荷形态：
    仅 item_guid / guid 字段 / 仅 media|video_guid（本地反查）/
    季卡·目录卡 guid。集身份优先于标题身份。"""
    if not isinstance(body, dict):
        return ""
    cands: list[str] = []
    for k in ("item_guid", "guid", "media_guid", "video_guid",
              "parent_guid"):
        v = body.get(k)
        if isinstance(v, str) and v:
            n = _resolve_play_guid(v)
            if n and n not in cands:
                cands.append(n)
    for n in cands:
        if _parse_line_item_guid(n) or store.get_episode(n):
            return n
    for n in cands:
        if store.get_title_by_guid(n) or chart_cache.is_chart_guid(n):
            return n
    return cands[0] if cands else ""


# ---- item/list 请求合并 + 短缓存 ----
# 真机日志：同一 item/list 连发 3 次各 4.5s（客户端重试重复打源站）。
# 同 viewer + 同参数并发只执行一次。分级 TTL（第 6 项）：正常结果
# 120s 新鲜 + 再 120s stale-while-revalidate（先回旧、后台单飞
# 刷新）；空结果只缓存 12s（慢源一次抖动不把空墙冻结两分钟）；
# 错误结果（非 200 / code!=0 的 JSON）只缓存 3s 吸收客户端连发
# 重试，不长期喂错误。SWR 后台刷新失败（异常/错误/空结果覆盖
# 旧好结果时）记 45s 冷却，冷却内只回旧结果不再后台打源。
# 旧 20s TTL 比真机单请求耗时 22s 还短，缓存永远冷算（载入慢优化）。
_ITEM_LIST_TTL_S = 120.0
_ITEM_LIST_EMPTY_TTL_S = 12.0
_ITEM_LIST_ERROR_TTL_S = 3.0
_ITEM_LIST_REFRESH_FAIL_COOLDOWN_S = 45.0
_ITEM_LIST_CACHE_MAX = 128
# standard 档旧上限（回落值）；实际预算走统一预算表
# item_list_cache_mb（批C 优化6：low 16MB / tiny 8MB 收紧）。
_ITEM_LIST_CACHE_MAX_BYTES = 32 * 1024 * 1024


def _item_list_cache_max_bytes() -> int:
    try:
        import config as _cfg
        return _cfg.cache_budget_bytes("item_list_cache_mb")
    except (ImportError, AttributeError, TypeError, ValueError):
        _log.debug("item_list budget read failed", exc_info=True)
        return _ITEM_LIST_CACHE_MAX_BYTES


def _item_list_cache_bytes() -> int:
    """当前占用字节（管理台内存状态展示用）。"""
    return sum(len(v[1]) for v in list(_ITEM_LIST_CACHE.values())
               if len(v) > 1 and isinstance(v[1], (bytes, bytearray)))
# 条目形状 (ts, body, kind, status)；kind ∈ normal/empty/error。
# 旧两元组 (ts, body) 读侧按 normal/200 兼容（memguard 只读 v[0]）。
_ITEM_LIST_CACHE: dict = {}
_ITEM_LIST_INFLIGHT: dict = {}
_ITEM_LIST_WAITERS: dict = {}
_ITEM_LIST_REFRESH_FAIL: dict = {}
# 第 9 项指纹缓存：sources 指纹按 (config 对象, revision) 复用，
# revision 不变热路径不再 O(源数) 拼键；blocked 指纹短 TTL 复用
# （失效插件集合变化不经 config revision，15s 内反映，远小于
# 列表 TTL）；marks 版本用落盘文件 mtime/size（收藏/已看每次
# 变更都落盘，O(1) stat，不扫记录）。
_SOURCES_FP_CACHE: tuple | None = None
_BLOCKED_FP_CACHE: tuple | None = None
_BLOCKED_FP_TTL_S = 15.0


def _client_key(client) -> tuple:
    """client 只取语义字段入键：UA 原文（版本号/机型）不进键，
    同端不同 UA 版本共享缓存；严格卡片开关等影响输出形态的
    字段保留。字符串替身（测试）原样入键。"""
    if isinstance(client, str):
        return ("str", client)
    kind = getattr(client, "kind", None)
    if kind is None:
        return ("str", str(client))
    return (str(kind), bool(getattr(client, "is_tv", False)),
            bool(getattr(client, "is_mobile", False)),
            bool(getattr(client, "is_web", False)),
            bool(getattr(client, "strict_card", False)))


def _canonical_params_key(method: str, raw: bytes) -> str:
    """请求参数规范化后哈希：JSON 键序/空白/转义差异、GET query
    参数顺序差异不再各占一份缓存。解析不了按原文哈希（与内层
    解析失败走空 body 的语义不冲突：不同原文不同键，只少命中）。"""
    raw = raw or b""
    try:
        if method == "GET":
            pairs = sorted(urllib.parse.parse_qsl(
                raw.decode("utf-8", "replace"), keep_blank_values=True))
            canon = json.dumps(pairs, ensure_ascii=False,
                               separators=(",", ":")).encode("utf-8")
        else:
            canon = json.dumps(json.loads(raw or b"{}"),
                               ensure_ascii=False, sort_keys=True,
                               separators=(",", ":")).encode("utf-8")
    except (ValueError, TypeError):
        canon = raw
    return hashlib.sha256(canon).hexdigest()


def _sources_fingerprint(cfg) -> str:
    """源列表语义指纹：(config 对象, revision) 不变直接复用，
    热路径零源扫描；revision 变化（任何 config 写操作）重算一次。
    无 revision 的替身对象不缓存、每次重算保正确。"""
    global _SOURCES_FP_CACHE
    rev = getattr(cfg, "revision", None)
    cached = _SOURCES_FP_CACHE
    if rev is not None and cached is not None \
            and cached[0] is cfg and cached[1] == rev:
        return cached[2]
    rows = tuple(
        (x.get("id"), x.get("api"), x.get("name"), x.get("kind"),
         x.get("engine"), bool(x.get("enabled")),
         bool(x.get("standalone")), bool(x.get("adult")))
        for x in (cfg.all_sources() or []) if isinstance(x, dict))
    fp = hashlib.sha256(repr(rows).encode("utf-8")).hexdigest()[:16]
    if rev is not None:
        _SOURCES_FP_CACHE = (cfg, rev, fp)
    return fp


def _blocked_fingerprint() -> str:
    """停用/失效源集合指纹（15s TTL 复用）：停用源已由 sources
    指纹覆盖，这里主要兜失效插件（健康状态变化不 bump config
    revision）；短 TTL 让热路径不每请求扫源+拷贝健康表。"""
    global _BLOCKED_FP_CACHE
    now = time.monotonic()
    cached = _BLOCKED_FP_CACHE
    if cached is not None and now - cached[0] < _BLOCKED_FP_TTL_S:
        return cached[1]
    try:
        blocked = catalogmod.blocked_source_ids() or set()
        fp = hashlib.sha256(
            "\n".join(sorted(str(b) for b in blocked))
            .encode("utf-8")).hexdigest()[:16]
    except (AttributeError, TypeError, ValueError, RuntimeError,
            OSError, ImportError):
        _log.debug("item_list blocked fingerprint failed", exc_info=True)
        fp = ""
    _BLOCKED_FP_CACHE = (now, fp)
    return fp


def _marks_version(_app) -> tuple:
    """收藏/已看版本：marks.json 的 (mtime_ns, size)。每次收藏/
    已看变更都原子落盘，版本随之变化，星标不再被列表缓存冻结；
    文件不存在（从未标记）为 (0, 0)。"""
    try:
        st = os.stat(_app.marksmod._STATE)
        return (st.st_mtime_ns, st.st_size)
    except FileNotFoundError:
        return (0, 0)
    except (AttributeError, TypeError, ValueError, OSError):
        _log.debug("item_list marks version failed", exc_info=True)
        return (0, 0)


def _item_list_key(request, raw: bytes):
    try:
        from viewer_acl import _viewer_ctx
        user = _viewer_ctx(request).user or {}
        # viewer scope 保留到人（guid+管理员标记），防 ACL 串号；
        # 未知身份统一一档（只看默认开关，与具体是谁无关）。
        viewer = (str(user.get("guid") or ""), bool(user.get("is_admin"))) \
            if user.get("known") else ("unknown", False)
    except (AttributeError, TypeError, ValueError, KeyError):
        _log.debug("item_list key viewer failed", exc_info=True)
        viewer = ("unknown", False)
    try:
        client = _client_key(_client_of(request))
    except (AttributeError, TypeError, ValueError):
        _log.debug("item_list key client failed", exc_info=True)
        client = ("str", "")
    # 配置代际 + 标题池代际 + sources/blocked/marks 指纹入键：
    # 改源/改配置/入库/源失效/收藏变更后旧缓存自动失效，
    # 不会把改之前的列表继续喂给用户（也防跨场景串结果）。
    try:
        import app as _app
        cfg = _app.config
        # 手动改 config.json 靠 maybe_reload 发现（内部 1s 节流
        # stat）；不调它 revision 永远不变、指纹复用会喂旧列表。
        maybe_reload = getattr(cfg, "maybe_reload", None)
        if callable(maybe_reload):
            maybe_reload()
        gen = (getattr(cfg, "revision", None),
               getattr(_app.store, "titles_version", None),
               _sources_fingerprint(cfg),
               _blocked_fingerprint(),
               _marks_version(_app),
               id(getattr(_app, "t4_browser", None)), id(_app.store))
    except (AttributeError, TypeError, ValueError, ImportError, OSError):
        _log.debug("item_list key gen failed", exc_info=True)
        gen = (None, None)
    return (request.method, viewer, client, gen,
            _canonical_params_key(request.method, raw))


_DBLIB_TMDB_INFLIGHT: set = set()


async def _dblib_tmdb_poster_fill(briefs: list[dict]) -> None:
    """无海报 .db 海报墙后台 TMDB 补图（限量 8/页、不阻塞出墙）。

    当前墙先出本地占位图；补到的真海报落 dblib 补图缓存，
    下次进墙/详情直接真图。成人库不外查，TMDB 未启用/无 Key
    只占位。相似度校验在 tmdb_client 内，配不上不补。
    """
    todo = []
    for b in briefs or []:
        loc = b.get("locator") or {}
        if loc.get("kind") != "dblib" or loc.get("adult"):
            continue
        if str(b.get("poster") or "").strip() or not b.get("title"):
            continue
        guid = str(b.get("guid") or "")
        if guid and guid not in _DBLIB_TMDB_INFLIGHT:
            todo.append(b)
        if len(todo) >= 8:
            break
    if not todo:
        return
    try:
        if not config.read("tmdb_enabled", False):
            return
        key = os.environ.get("TMDB_API_KEY", "") or config.read(
            "tmdb_api_key", "")
        if not key:
            return
        import dblib as _dblib
        import tmdb_client as _tmdb
        for b in todo:
            guid = str(b.get("guid") or "")
            _DBLIB_TMDB_INFLIGHT.add(guid)
            try:
                meta = await _tmdb.lookup(
                    b.get("title", ""), b.get("year") or "",
                    kind="tv" if inj.is_tv(b) else "movie",
                    api_key=key,
                    language=config.read("tmdb_language", "zh-CN"),
                    timeout=float(config.read("tmdb_timeout", 5)),
                    api_base=config.read(
                        "tmdb_api_base",
                        "https://api.themoviedb.org/3"),
                    include_adult=False)
                if meta and meta.get("poster"):
                    loc = b.get("locator") or {}
                    vod_id = str(b.get("online_id") or "").split(
                        ":", 1)[-1]
                    await asyncio.to_thread(
                        _dblib.remember_poster,
                        str(loc.get("source_id") or ""), vod_id,
                        b.get("title", ""), b.get("year") or "",
                        meta["poster"])
                    b["poster"] = meta["poster"]
            finally:
                _DBLIB_TMDB_INFLIGHT.discard(guid)
    except (asyncio.TimeoutError, ValueError, TypeError, OSError,
            AttributeError, RuntimeError):
        _log.debug("dblib tmdb poster fill failed", exc_info=True)


def _schedule_dblib_tmdb_fill(briefs: list[dict]) -> None:
    if any((b.get("locator") or {}).get("kind") == "dblib"
           and not (b.get("locator") or {}).get("adult")
           and not str(b.get("poster") or "").strip()
           for b in briefs or []):
        _managed_task(_dblib_tmdb_poster_fill(list(briefs)),
                      name="dblib-tmdb-poster-fill")


def _item_list_classify(status, body) -> tuple[str, bool]:
    """响应分级 (kind, cacheable)：normal/empty/error。
    空 = code 0 且 data.list 为空（或 data 为空）；无 list 字段
    的正常 data 不误判为空。非 JSON 不缓存（形状未知不长期喂，
    等待者走重试各自计算，与旧行为一致）。"""
    if not isinstance(body, (bytes, bytearray)) or not body:
        return "error", False
    try:
        payload = json.loads(body)
    except ValueError:
        _log.debug("item_list classify non-json status=%s", status)
        return "error", False
    if status != 200:
        return "error", True
    if isinstance(payload, list):
        return ("empty" if not payload else "normal"), True
    if not isinstance(payload, dict):
        return "error", False
    if payload.get("code", 0) not in (0, "0", None):
        return "error", True
    data = payload.get("data")
    if data is None or data == []:
        return "empty", True
    if isinstance(data, dict):
        rows = data.get("list")
        if isinstance(rows, list) and not rows:
            return "empty", True
        if rows is None and data.get("total") == 0:
            return "empty", True
    return "normal", True


def _item_list_ttl(kind: str) -> float:
    if kind == "empty":
        return _ITEM_LIST_EMPTY_TTL_S
    if kind == "error":
        return _ITEM_LIST_ERROR_TTL_S
    return _ITEM_LIST_TTL_S


def _item_list_cache_put(key, body: bytes, kind: str, status: int):
    # 重写同键先摘旧条目再入队尾：淘汰序按最近写入（LRU 近似），
    # 切小档后下一次写入即按新预算淘汰最旧，不抖动新条目。
    _ITEM_LIST_CACHE.pop(key, None)
    _ITEM_LIST_CACHE[key] = (time.monotonic(), body, kind, status)
    budget = _item_list_cache_max_bytes()
    while len(_ITEM_LIST_CACHE) > 1 and (
            len(_ITEM_LIST_CACHE) > _ITEM_LIST_CACHE_MAX
            or sum(len(v[1]) for v in _ITEM_LIST_CACHE.values())
            > budget):
        _ITEM_LIST_CACHE.pop(next(iter(_ITEM_LIST_CACHE)), None)


def _item_list_note_refresh_fail(key):
    """SWR 刷新失败冷却登记（有界，淘汰最旧）。"""
    _ITEM_LIST_REFRESH_FAIL[key] = time.monotonic()
    while len(_ITEM_LIST_REFRESH_FAIL) > 512:
        _ITEM_LIST_REFRESH_FAIL.pop(
            next(iter(_ITEM_LIST_REFRESH_FAIL)), None)


def _item_list_refresh_cooling(key) -> bool:
    ts = _ITEM_LIST_REFRESH_FAIL.get(key)
    if ts is None:
        return False
    if time.monotonic() - ts < _ITEM_LIST_REFRESH_FAIL_COOLDOWN_S:
        return True
    _ITEM_LIST_REFRESH_FAIL.pop(key, None)
    return False


async def _item_list_leader(request, key, fut, refresh: bool = False):
    """leader 计算：回填缓存并唤醒等待者。独立成 task 才能在
    客户端断开且无等待者时被取消，不再白烧源站/循环。
    refresh=True 是 SWR 后台刷新：结果为错误/空时不覆盖旧的
    正常结果，记失败冷却防连续打源；前台计算按分级 TTL 回填。"""
    try:
        resp = await _item_list_impl_inner(request)
        status = getattr(resp, "status_code", 0) or 0
        body = getattr(resp, "body", None)
        kind, cacheable = _item_list_classify(status, body)
        if cacheable and len(body) <= _item_list_cache_max_bytes():
            old = _ITEM_LIST_CACHE.get(key)
            old_normal = bool(old) and (len(old) < 3 or old[2] == "normal")
            if refresh and kind != "normal" and old_normal:
                _item_list_note_refresh_fail(key)
            else:
                _item_list_cache_put(key, bytes(body), kind, status)
                if kind == "normal":
                    _ITEM_LIST_REFRESH_FAIL.pop(key, None)
                elif refresh:
                    _item_list_note_refresh_fail(key)
        elif refresh:
            _item_list_note_refresh_fail(key)
        if cacheable:
            if not fut.done():
                fut.set_result((status, bytes(body)))
        elif not fut.done():
            fut.set_exception(RuntimeError("item_list not cacheable"))
        return resp
    except BaseException as exc:
        if refresh:
            _item_list_note_refresh_fail(key)
        if not fut.done():
            fut.set_exception(exc if isinstance(exc, Exception)
                              else RuntimeError("item_list leader cancelled"))
        raise
    finally:
        _ITEM_LIST_INFLIGHT.pop(key, None)


def _item_list_start_leader(request, key, refresh: bool = False):
    loop = asyncio.get_running_loop()
    fut = loop.create_future()
    fut.add_done_callback(
        lambda f: None if f.cancelled() else f.exception())
    _ITEM_LIST_INFLIGHT[key] = fut

    async def _run_leader():
        # SWR/前台 leader 计算计入前台闸门：响应返回或客户端断开后
        # leader 仍在打源时，后台不应误判空闲同步 burst。
        with _foreground.swr_leader():
            return await _item_list_leader(request, key, fut, refresh)

    task = loop.create_task(_run_leader())
    # SWR 后台刷新无人 await：取走异常防 never-retrieved 刷日志。
    task.add_done_callback(
        lambda t: None if t.cancelled() else t.exception())
    return fut, task


async def item_list_impl(request: Request):
    raw = b""
    if request.method == "GET":
        raw = str(request.url.query).encode()
    else:
        try:
            raw = await request.body()
        except (RuntimeError, ValueError, OSError):
            _log.debug("item_list body read failed", exc_info=True)
            return await _item_list_impl_inner(request)
    key = _item_list_key(request, raw)
    now = time.monotonic()
    hit = _ITEM_LIST_CACHE.get(key)
    if hit:
        kind = hit[2] if len(hit) > 2 else "normal"
        status = hit[3] if len(hit) > 3 else 200
        age = now - hit[0]
        ttl = _item_list_ttl(kind)
        if age < ttl:
            _ITEM_LIST_CACHE[key] = _ITEM_LIST_CACHE.pop(key)
            return Response(content=hit[1], status_code=status,
                            media_type="application/json")
        if kind == "normal" and age < ttl + _ITEM_LIST_TTL_S:
            # SWR：先回旧结果，后台单飞刷新（无在途 leader 且
            # 不在刷新失败冷却内才起，防失败时连续打源）。
            if key not in _ITEM_LIST_INFLIGHT \
                    and not _item_list_refresh_cooling(key):
                _item_list_start_leader(request, key, refresh=True)
            return Response(content=hit[1], status_code=status,
                            media_type="application/json")
        # 空/错误短 TTL 已过、或正常结果超 stale 窗口：前台重算。
        _ITEM_LIST_CACHE.pop(key, None)
    fut = _ITEM_LIST_INFLIGHT.get(key)
    if fut is not None and not fut.done():
        _ITEM_LIST_WAITERS[key] = _ITEM_LIST_WAITERS.get(key, 0) + 1
        try:
            status, body = await asyncio.shield(fut)
            return Response(content=body, status_code=status,
                            media_type="application/json")
        except (RuntimeError, ValueError, OSError):
            _log.debug("item_list leader failed, retry", exc_info=True)
        finally:
            _left = _ITEM_LIST_WAITERS.get(key, 1) - 1
            if _left > 0:
                _ITEM_LIST_WAITERS[key] = _left
            else:
                _ITEM_LIST_WAITERS.pop(key, None)
    fut, task = _item_list_start_leader(request, key)
    # 断开取消：leader 客户端已断开且无其他等待者时取消计算；
    # 有等待者则照常算完喂等待者。轮询 is_disconnected 有界。
    async def _watch_disconnect():
        try:
            while not task.done():
                await asyncio.sleep(0.25)
                if _ITEM_LIST_WAITERS.get(key, 0) > 0:
                    continue
                try:
                    gone = await request.is_disconnected()
                except (RuntimeError, ValueError, OSError, AttributeError):
                    return
                if gone:
                    task.cancel()
                    return
        except asyncio.CancelledError:
            return
    watcher = asyncio.ensure_future(_watch_disconnect())
    try:
        return await task
    finally:
        watcher.cancel()

async def _item_list_impl_inner(request: Request):
    # TV/App 用 POST JSON；电脑 Web 用 GET query。两种形状都必须在本地接管
    # 虚拟库，否则 GET 会落到官方后端，虚拟 guid 被判不存在后前端显示网络异常。
    if request.method == "GET":
        body = dict(request.query_params)
    else:
        raw = await request.body()
        try:
            body = json.loads(raw or b"{}")
        except ValueError:
            _log.debug("item_list failed", exc_info=True)
            body = {}
    aguid = (body.get("ancestor_guid") or body.get("parent_guid")
             or body.get("parent") or body.get("guid"))
    client = _client_of(request)
    parent = body.get("parent_guid") or body.get("parent") or aguid
    # 直播独立库首屏优先：取消影视库残留的后台翻页/探活，避免
    # 手机退出影视后重新进入直播时被旧任务拖住。
    _live_request = False
    try:
        _live_src = standalone_source_of(aguid or parent)
        if _live_src:
            _live_request = any(
                str(s.get("id") or "") == _live_src
                and str(s.get("kind") or "") == "zhibo"
                for s in standalone_sources_active())
    except (AttributeError, TypeError, ValueError):
        _log.debug("live browse detection failed", exc_info=True)
    # 直播前台标志在真正进入 zhibo 分支时设置，避免权限/其它虚拟库
    # 早退路径遗留计数；释放只认本请求实际 enter 过（_live_entered），
    # 检测与分支不一致时也不误减其它直播请求的计数。
    _live_entered = False

    def _release_live() -> None:
        nonlocal _live_entered
        if _live_entered:
            _live_entered = False
            _live_browse_leave()

    # —— 媒体库可见权限 ——：子账号无权限 / 被隐藏的虚拟库直接透传官方
    # （官方不认识该 guid → 库不存在）。T4 内部节点按 T4 选片库计。
    if any(g and not _viewer_can_open_lib(request, g)
           for g in (aguid, parent)):
        _release_live()
        return await forward_upstream(request)

    # —— 季 parent：线路季 guid / 普通季 guid → 该季集墙 ——
    # 此前 item/list 无解析，ancestor=库、parent=季时走库分支忽略
    # parent，或透传官方报「电视节目不存在」（issue#25 P0-4）。
    _ls = _parse_line_season_guid(parent or "")
    _season_rec = None
    if _ls is None and parent and parent not in CATALOG_GUID_CAT \
            and parent not in CHART_GUID_CAT \
            and not chart_cache.is_chart_guid(parent) \
            and not _parse_cat_folder_guid(parent) \
            and not _parse_line_folder_guid(parent) \
            and standalone_source_of(parent) is None \
            and _standalone_libs.standalone_cat_of(parent) is None \
            and store.get_title_by_guid(parent) is None:
        _season_rec = store.get_season(parent)
    if _ls is not None or _season_rec:
        if _ls is not None:
            _og, _line, _sn = _ls
        else:
            _og, _line, _sn = _season_rec["online_guid"], None, \
                _season_rec["season"]
        _brief = store.get_title_by_guid(_og)
        if _brief is not None and not _brief_viewable(request, _brief):
            return JSONResponse(
                {"code": -6, "msg": "此媒体库不存在", "data": None})
        _brief = await _ensure_title_detail(_og) or _brief
        rows = inj.episode_list(_brief, _sn, line=_line) \
            if _brief else []
        if _line:
            for _row in rows:
                _eg = _row.get("guid")
                if _eg:
                    try:
                        _idx = int(_row.get("episode_number") or 1) - 1
                    except (TypeError, ValueError):
                        _idx = 0
                    _row["guid"] = _line_item_guid(_og, _line, _idx)
                    _row["media_guid"] = ep_media_guid(_eg, _line)
                    _row["video_guid"] = ep_video_guid(_eg, _line)
                    _row["parent_guid"] = parent
        total = len(rows)
        try:
            _page = max(1, int(body.get("page")
                               or body.get("page_index") or 1))
        except (TypeError, ValueError):
            _page = 1
        try:
            _ps = max(1, min(int(body.get("page_size") or 100), 500))
        except (TypeError, ValueError):
            _ps = 100
        try:
            _off = int(body["offset"]) if body.get("offset") \
                is not None else (_page - 1) * _ps
        except (TypeError, ValueError):
            _off = (_page - 1) * _ps
        rows = clientmod.normalize_cards(
            rows[max(0, _off):max(0, _off) + _ps], client)
        return JSONResponse({"code": 0, "msg": "", "data": {
            "mdb_name": (_brief or {}).get("title") or "TV",
            "mdb_category": "TV", "top_dir": "", "dir": parent,
            "total": total, "list": rows, "jump_list": None}})

    if aguid == T4_LIB_GUID or parent == T4_LIB_GUID or t4_browser.node(parent):
        started = time.monotonic()
        node = t4_browser.node(parent)
        try:
            if node and node["kind"] == "title":
                await asyncio.wait_for(t4_service.ensure_detail(
                    ext_client(request), node["target_guid"]), timeout=35)
            data = await asyncio.wait_for(
                t4_browser.listing(ext_client(request), parent or T4_LIB_GUID, body),
                timeout=35)
        except asyncio.TimeoutError:
            _log.warning(
                "T4 browse timeout source=%s node=%s kind=%s page=%s elapsed_ms=%d",
                (node or {}).get("source_id", ""), parent,
                (node or {}).get("kind", "root"), body.get("page", 1),
                int((time.monotonic() - started) * 1000))
            return JSONResponse({"code": -1, "msg": "T4 浏览超时，请稍后重新进入",
                                 "data": None}, status_code=504)
        except t4.T4Error as exc:
            _log.warning("T4 browse failed: %s", exc)
            return JSONResponse({"code": -1, "msg": str(exc), "data": None},
                                status_code=502)
        data["list"] = clientmod.normalize_cards(
            [_apply_marks(row) for row in data["list"]], client)
        return JSONResponse({"code": 0, "msg": "", "data": data})


    # —— 小雅分类媒体库 ——
    # >>> PRIVATE:CATVOD
    if aguid and _xlib_on():
        xcat = _xlib_cat(aguid)
        if xcat:
            try:
                rows, total = await asyncio.wait_for(
                    _xlib_browse_rows(xcat, body), timeout=14.0)
                rows = clientmod.normalize_cards(rows, client)
                _schedule_browse_probe(rows, request)
                return JSONResponse({"code": 0, "msg": "", "data": {
                    "mdb_name": xcat["title"], "mdb_category": xcat["mdb"],
                    "top_dir": "", "dir": "", "total": total, "list": rows,
                    "jump_list": None}})
            except asyncio.TimeoutError:
                _log.warning("xlib browse timeout: %s", xcat.get("id"))
                return JSONResponse({"code": 0, "msg": "", "data": {
                    "mdb_name": xcat["title"], "mdb_category": xcat["mdb"],
                    "top_dir": "", "dir": "", "total": 0, "list": [],
                    "jump_list": None}})
            except Exception as exc:  # noqa: BLE001
                _log.warning("xlib browse failed: %s", exc)
                return JSONResponse({"code": 0, "msg": "", "data": {
                    "mdb_name": xcat["title"], "mdb_category": xcat["mdb"],
                    "top_dir": "", "dir": "", "total": 0, "list": [],
                    "jump_list": None}})
    # <<< PRIVATE:CATVOD

    # —— 红果短剧：库根 → 一季分类目录 → 频道/集墙（只读缓存，即时返回） ——
    if aguid == hgdjmod.lib_guid() and hgdj_enabled():
        page = max(1, int(body.get("page") or body.get("page_index") or 1))
        page_size = max(1, min(int(body.get("page_size") or 22), 100))
        order, total_n, pages = hgdjmod.browse_guids(page, page_size)
        rows = []
        for g in order:
            rows.append(hgdjmod.series_card(g))
        rows = clientmod.normalize_cards(rows, client)
        _schedule_browse_probe(rows, request)
        return JSONResponse({"code": 0, "msg": "", "data": {
            "mdb_name": hgdjmod.HGDJ_LIB_NAME, "mdb_category": "TV",
            "top_dir": "", "dir": "", "total": total_n, "list": rows,
            "jump_list": None}})

    # —— 红果短剧：剧/季 → 集墙（详情页选集；缺这支会落到官方后端
    # 报「无法访问/异常」，库根列表正常也进不去）——
    _hg_sg = hgdjmod.series_guid_of(aguid or "") or \
        hgdjmod.series_guid_of(parent or "")
    if _hg_sg and hgdj_enabled():
        rec = await hgdjmod.series_detail(_hg_sg)
        if rec is None:
            return JSONResponse({"code": 0, "msg": "", "data": {
                "mdb_name": hgdjmod.HGDJ_LIB_NAME, "mdb_category": "TV",
                "top_dir": "", "dir": "", "total": 0, "list": [],
                "jump_list": None}})
        eps = rec.get("eps") or []
        if not eps:
            n = int(rec.get("episode_cnt") or 0)
            eps = [{"name": f"第{i}集", "hgdj_ep": i}
                   for i in range(1, n + 1)]
        page = max(1, int(body.get("page") or body.get("page_index") or 1))
        page_size = max(1, min(int(body.get("page_size") or 100), 500))
        start = (page - 1) * page_size
        rows = []
        for e in eps[start:start + page_size]:
            ep_no = int(e.get("hgdj_ep") or len(rows) + 1)
            rows.append(hgdjmod.episode_card(
                hgdjmod.episode_guid_of(_hg_sg, ep_no), _hg_sg, ep_no,
                e.get("name") or f"第{ep_no}集"))
        rows = clientmod.normalize_cards(rows, client)
        return JSONResponse({"code": 0, "msg": "", "data": {
            "mdb_name": rec.get("title") or hgdjmod.HGDJ_LIB_NAME,
            "mdb_category": "TV",
            "top_dir": "", "dir": "", "total": len(eps), "list": rows,
            "jump_list": None}})


    # —— 二级分类库卡：子类文件夹 → 该子类的海报墙 ——
    cat_folder = _parse_cat_folder_guid(parent)
    if cat_folder is not None:
        return await _catalog_subcat_list(cat_folder[0], cat_folder[1],
                                          body, client, request)

    # —— TVBox 式二级线路海报墙：一级影片文件夹，二级线路卡（竞速种子） ——
    # （冻结适配：文件夹点某条线路只选定竞速种子/选集身份，不固定单线、不跳竞速。
    # 种子经 _seeded_media_target 解析，起播仍走 auto=1 竞速流程。）
    folder_og = _parse_line_folder_guid(parent)
    if folder_og:
        return await _vod_line_folder(folder_og, body, client)

    # —— 独立库按分类建库：分类库只出该分类一窗（须先于父混合库
    # 分支判定，standalone_source_of 对分类 guid 也回父源）——
    _cat_lib = _standalone_libs.standalone_cat_of(aguid) if aguid else None
    if _cat_lib is not None:
        _cat_sid, _cat = _cat_lib
        _cat_src = next((s for s in standalone_sources_active()
                         if s["id"] == _cat_sid), None)
        if _cat_src is not None:
            # 分类库与父库共用稳定库键：父库无权/隐藏直接透传官方
            # （官方不认识该 guid → 库不存在），不露分类内容。
            if not _viewer_can_open_lib(
                    request, standalone_lib_guid(_cat_sid)):
                return await forward_upstream(request)
            lib_name = _standalone_libs.standalone_cat_lib_name(
                _cat_src, _cat)
            mdb_cat = _standalone_libs.standalone_cat_mdb(_cat_src, _cat)
            page = max(1, int(body.get("page")
                              or body.get("page_index") or 1))
            page_size = max(1, min(int(body.get("page_size") or 22), 100))
            offset = int(body["offset"]) \
                if body.get("offset") is not None \
                else (page - 1) * page_size
            offset = max(0, offset)
            try:
                _cat_task = asyncio.ensure_future(
                    _standalone_libs.standalone_cat_window(
                        _cat_src, _cat, offset, page_size,
                        wait=float(_CATALOG_WINDOW_WAIT)))
                _keep_window_task(_cat_task)
                briefs, total = await asyncio.wait_for(
                    asyncio.shield(_cat_task),
                    timeout=float(_CATALOG_WINDOW_WAIT))
            except (asyncio.TimeoutError, TimeoutError):
                # 首屏有界等待：超时降级已物化条目（CMS cached_dense
                # /脚本已缓存分类窗），后台取窗继续，下次刷新补齐。
                _log.debug("standalone cat window timeout: %s/%s",
                           _cat_sid, _cat)
                briefs, total = await asyncio.to_thread(
                    _standalone_libs.standalone_cat_cached,
                    _cat_src, _cat, offset, page_size)
            except asyncio.CancelledError:
                if not _cat_task.done():
                    _keep_window_task(_cat_task)
                raise
            except (OSError, ValueError, RuntimeError, AttributeError,
                    TypeError, KeyError):
                _log.warning("standalone cat window failed: %s/%s",
                             _cat_sid, _cat, exc_info=True)
                briefs, total = await asyncio.to_thread(
                    _standalone_libs.standalone_cat_cached,
                    _cat_src, _cat, offset, page_size)
            rows = []
            for b in briefs:
                row = inj.search_item(b)
                _sb = _brief_speed_badge(b)
                row["title"] = (b.get("title") or "") + (
                    f" ·{b['remarks']}" if b.get("remarks") else "") + (
                    f" ·{_sb}" if _sb else "")
                row["ancestor_guid"] = aguid
                row["ancestor_name"] = lib_name
                row["ancestor_category"] = mdb_cat
                row["video_guid"] = video_guid(b["guid"])
                _apply_marks(row)
                if (b.get("locator") or {}).get("kind") == "dblib":
                    # .db 分类子库同口径直达播放详情页（见独立库分支）
                    row["can_play"] = 1
                    row["play_item_guid"] = b["guid"]
                    row["play_error"] = ""
                    rows.append(row)
                else:
                    rows.append(_vod_directory_card(row))
            rows = clientmod.normalize_cards(rows, client)
            _schedule_browse_probe(rows, request)
            _schedule_dblib_tmdb_fill(briefs)
            return JSONResponse({"code": 0, "msg": "", "data": {
                "mdb_name": lib_name, "mdb_category": mdb_cat,
                "top_dir": "", "dir": "", "total": total, "list": rows,
                "jump_list": None}})

    # —— 单源独立媒体库：该源四类交错成一条最近更新流 ——
    sscope = standalone_source_of(aguid) if aguid else None
    if sscope is not None and \
            any(s["id"] == sscope for s in standalone_sources_active()):
        src = next((s for s in standalone_sources_active()
                    if s["id"] == sscope), {}) or next(
            (s for s in config.all_sources() if s["id"] == sscope), {})
        lib_name = standalone_lib_name(src)
        if str(src.get("kind") or "") == "poolcat":
            # 源池聚合分流库：当前池该分类本地分页（零网络）。
            # 此前漏接本分支，落到 catalog 独立库空墙（库卡在、0条）。
            import sourcepool as _pool
            page = max(1, int(body.get("page")
                              or body.get("page_index") or 1))
            page_size = max(1, min(int(body.get("page_size") or 22), 100))
            offset = int(body["offset"]) if body.get("offset") is not None \
                else (page - 1) * page_size
            _kw = str(body.get("keyword") or body.get("q")
                      or body.get("title") or "").strip()
            titles, total = await asyncio.to_thread(
                _pool.cat_lib_window, src, max(0, offset), page_size,
                keyword=_kw)
            briefs = await asyncio.to_thread(
                store.remember_merged,
                [inj.brief_of(t) for t in titles])
            rows = []
            for b in briefs:
                row = inj.search_item(b)
                row["title"] = (b.get("title") or "") + (
                    f" ·{b['remarks']}" if b.get("remarks") else "")
                row["genres"] = [b.get("type_name")] \
                    if b.get("type_name") else []
                row["ancestor_guid"] = aguid
                row["ancestor_name"] = lib_name
                row["ancestor_category"] = "Mix"
                row["video_guid"] = video_guid(b["guid"])
                _apply_marks(row)
                row["can_play"] = 1
                row["play_item_guid"] = b["guid"]
                row["play_error"] = ""
                rows.append(row)
            rows = clientmod.normalize_cards(rows, client)
            _schedule_browse_probe(rows, request)
            return JSONResponse({"code": 0, "msg": "", "data": {
                "mdb_name": lib_name, "mdb_category": "Mix", "top_dir": "",
                "dir": "", "total": total, "list": rows,
                "jump_list": None}})
        if str(src.get("kind") or "") == "dblib":
            # 本地 .db 独立库：按 type_name 分类筛选 + 标题搜索 +
            # 分页，全部在本地 SQLite 内完成（零网络）。
            import dblib as _dblib
            page = max(1, int(body.get("page")
                              or body.get("page_index") or 1))
            page_size = max(1, min(int(body.get("page_size") or 22), 100))
            offset = int(body["offset"]) if body.get("offset") is not None \
                else (page - 1) * page_size
            _cat = str(body.get("type_name") or body.get("category")
                       or body.get("genre") or "").strip()
            _tags = body.get("tags")
            if not _cat and isinstance(_tags, dict):
                _genre = _tags.get("genre") or _tags.get("type_name") or []
                if isinstance(_genre, (list, tuple)) and _genre:
                    _cat = str(_genre[0]).strip()
            _kw = str(body.get("keyword") or body.get("q")
                      or body.get("title") or "").strip()
            titles, total = await asyncio.to_thread(
                _dblib.window, src, max(0, offset), page_size,
                category=_cat, keyword=_kw)
            briefs = await asyncio.to_thread(
                store.remember_merged,
                [inj.brief_of(t) for t in titles])
            rows = []
            for b in briefs:
                row = inj.search_item(b)
                row["title"] = (b.get("title") or "") + (
                    f" ·{b['remarks']}" if b.get("remarks") else "")
                row["genres"] = [b.get("type_name")] \
                    if b.get("type_name") else []
                row["ancestor_guid"] = aguid
                row["ancestor_name"] = lib_name
                row["ancestor_category"] = "Mix"
                row["video_guid"] = video_guid(b["guid"])
                _apply_marks(row)
                # 修 bug「.db没播放详情页」：.db 是单源库，卡片不再
                # 包 Directory 线路文件夹（点开只有线路墙、详情
                # can_play=0 无播放页）；裸 guid Movie/TV 卡点开
                # 直达播放详情页（选集/线路菜单在详情与播放页内），
                # 与直播频道卡同口径。旧文件夹 guid 仍兼容解析。
                row["can_play"] = 1
                row["play_item_guid"] = b["guid"]
                row["play_error"] = ""
                rows.append(row)
            rows = clientmod.normalize_cards(rows, client)
            _schedule_browse_probe(rows, request)
            _schedule_dblib_tmdb_fill(briefs)
            # 修 bug「.db海报蓝墙-开库才现抓」：列表一出就把本页海报
            # 排后台回填，客户端随后请求海报时抢先入正缓存；节流去重
            # 在 schedule_poster_prewarm 内，翻页重复打开不重复打图床。
            try:
                import poster_serve as _poster_serve
                _poster_serve.schedule_poster_prewarm(
                    request, [t.poster for t in titles])
            except (ImportError, AttributeError, RuntimeError,
                    ValueError, TypeError):  # 预热不拖列表
                _log.debug("dblib list poster prewarm failed",
                           exc_info=True)
            return JSONResponse({"code": 0, "msg": "", "data": {
                "mdb_name": lib_name, "mdb_category": "Mix", "top_dir": "",
                "dir": "", "total": total, "list": rows,
                "jump_list": None}})
        if str(src.get("kind") or "") == "zhibo":
            _live_browse_enter()
            _live_entered = True
            try:
                briefs = await asyncio.to_thread(_zhibo_briefs)
            finally:
                _release_live()
            page = max(1, int(body.get("page") or body.get("page_index") or 1))
            page_size = max(1, min(int(body.get("page_size") or 22), 100))
            offset = int(body["offset"]) if body.get("offset") is not None \
                else (page - 1) * page_size
            rows = []
            for b in briefs[offset:offset + page_size]:
                # 频道卡直达 TV 详情（选集墙每集一条线路），不再包
                # Directory 线路墙——点线只是竞速种子、仍自动赛马，
                # 不是「点哪条播哪条」。
                row = inj.search_item(b)
                row["title"] = (b.get("title") or "") + (
                    f" ·{b['remarks']}" if b.get("remarks") else "")
                row["ancestor_guid"] = aguid
                row["ancestor_name"] = lib_name
                row["ancestor_category"] = "Mix"
                row["video_guid"] = video_guid(b["guid"])
                _apply_marks(row)
                rows.append(row)
            rows = clientmod.normalize_cards(rows, client)
            return JSONResponse({"code": 0, "msg": "", "data": {
                "mdb_name": lib_name, "mdb_category": "Mix", "top_dir": "",
                "dir": "", "total": len(briefs), "list": rows,
                "jump_list": None}})
        if _is_script_lib(src):
            try:
                _page0 = max(1, int(body.get("page") or body.get("page_index") or 1))
                _ps0 = max(1, min(int(body.get("page_size") or 22), 100))
                _off0 = int(body["offset"]) if body.get("offset") is not None \
                    else (_page0 - 1) * _ps0
                _win = (providers.drpy_standalone_window
                        if _is_drpy_lib(src)
                        else providers.idj_standalone_window)
                titles, _idj_total = await _win(
                    src, _off0, _ps0, wait=_CATALOG_WINDOW_WAIT)
                # idj_home_quick 给的是 OnlineTitle 对象，search_item
                # 要 brief dict：此前直接喂对象必抛 TypeError 被下面
                # except 吞成空墙（guoapp/红果独立库打开无数据）。
                # 转 brief 并落 store，点开线路墙靠 locator 懒加载
                # detail（见 _ensure_idj_folder_detail）。
                briefs = await asyncio.to_thread(
                    store.remember_merged,
                    [inj.brief_of(t) for t in titles])
                rows = []
                for b in briefs:
                    row = inj.search_item(b)
                    row["ancestor_guid"] = aguid
                    row["ancestor_name"] = lib_name
                    row["ancestor_category"] = "Mix"
                    row["video_guid"] = video_guid(b["guid"])
                    _apply_marks(row)
                    rows.append(_vod_directory_card(row))
                rows = clientmod.normalize_cards(rows, client)
                if not rows:
                    # 首屏还在后台取（sidecar 串行排队/慢源）：明示
                    # 加载中而不是裸「无数据」，刷新即出条目。
                    return JSONResponse({"code": 0,
                        "msg": "加载中，请稍后刷新", "data": {
                        "mdb_name": lib_name + "（加载中，请稍后刷新）",
                        "mdb_category": "Mix", "top_dir": "",
                        "dir": "", "total": 0, "list": [],
                        "jump_list": None}})
                return JSONResponse({"code": 0, "msg": "", "data": {
                    "mdb_name": lib_name, "mdb_category": "Mix", "top_dir": "",
                    "dir": "", "total": _idj_total, "list": rows,
                    "jump_list": None}})
            except Exception:
                _log.debug("idj standalone browse failed: scope=%s", sscope,
                           exc_info=True)
                return JSONResponse({"code": 0,
                    "msg": "加载中，请稍后刷新", "data": {
                    "mdb_name": lib_name + "（加载中，请稍后刷新）",
                    "mdb_category": "Mix", "top_dir": "",
                    "dir": "", "total": 0, "list": [], "jump_list": None}})
        if not catalog.standalone_available(sscope):
            _src = next((x for x in config.enabled_sources()
                         if x.get("id") == sscope), None)
            if _src is not None:
                try:
                    await asyncio.wait_for(
                        catalog.ensure_source_routes(_src), timeout=20)
                except Exception:
                    _log.debug("ensure_source_routes failed: %s", sscope,
                               exc_info=True)
        if not catalog.standalone_available(sscope):
            if catalog.routes_stale(config.enabled_sources()) and not catalog._refreshing:
                asyncio.create_task(
                    catalog.refresh_routes(config.enabled_sources()))
            return JSONResponse({"code": 0, "msg": "", "data": {
                "mdb_name": lib_name, "mdb_category": "Mix", "top_dir": "",
                "dir": "", "total": 0, "list": [], "jump_list": None}})
        page = max(1, int(body.get("page") or body.get("page_index") or 1))
        page_size = max(1, min(int(body.get("page_size") or 22), 100))
        offset = int(body["offset"]) if body.get("offset") is not None \
            else (page - 1) * page_size
        try:
            _sw_task = asyncio.ensure_future(
                catalog.standalone_window(sscope, offset, page_size))
            _keep_window_task(_sw_task)
            briefs, total = await asyncio.wait_for(
                asyncio.shield(_sw_task), timeout=_CATALOG_WINDOW_WAIT)
        except (asyncio.TimeoutError, TimeoutError):
            # 首屏有界等待：超时回已物化的 merged 前缀（避免空墙），
            # 后台继续翻页填缓存，下次刷新命中（与分类库同策略）。
            _log.debug("standalone window timeout: %s", sscope)
            briefs, total = [], 0
            try:
                _sc = catalog._standalone_cache.get(sscope) or {}
                _merged = list(_sc.get("merged") or [])
                if _merged:
                    briefs = _merged[offset:offset + page_size]
                    total = int(_sc.get("total") or 0)
            except (AttributeError, TypeError, ValueError):
                _log.debug("standalone cached fallback failed: %s", sscope,
                           exc_info=True)
        rows = []
        for b in briefs:
            row = inj.search_item(b)
            _sb = _brief_speed_badge(b)
            row["title"] = (b.get("title") or "") + (
                f" ·{b['remarks']}" if b.get("remarks") else "") + (
                f" ·{_sb}" if _sb else "")
            row["ancestor_guid"] = aguid
            row["ancestor_name"] = lib_name
            row["ancestor_category"] = "Mix"
            row["video_guid"] = video_guid(b["guid"])
            _apply_marks(row)
            rows.append(_vod_directory_card(row))
        rows = clientmod.normalize_cards(rows, client)
        _schedule_browse_probe(rows, request)
        if sscope == "hongguo":
            # total 不报占位 10000：实际数与已出页取大，满页时
            # 多给一页让客户端继续滚动深翻物化。
            total = max(_hongguo_standalone_count(), offset + len(rows))
            if len(rows) >= page_size:
                total = max(total, offset + len(rows) + page_size)
        return JSONResponse({"code": 0, "msg": "", "data": {
            "mdb_name": lib_name, "mdb_category": "Mix", "top_dir": "",
            "dir": "", "total": total, "list": rows, "jump_list": None}})

    # —— 海量分类片库：按资源站分类深翻，前端无限滚动逐页请求 ——
    ccat = CATALOG_GUID_CAT.get(aguid)
    if ccat is not None:
        mdb_name = catalogmod.catalog_title(ccat)
        mdb_cat = catalogmod.catalog_mdb(ccat)
        # 源池数据分流进现有虚拟库卡（不再出源池独立库卡）：
        # 成人段只在福利开关开时计数/出条目（catalog_pool_* 已门控）。
        import sourcepool as _pool
        _pool_total = await asyncio.to_thread(
            _pool.catalog_pool_count, ccat)
        # 扩展库走独立开关（不受海量主开关影响）；其余分类随海量主开关。
        if ccat in catalogmod.WELFARE_CATS:
            _cat_gate = catalogmod._welfare_on() and (
                catalog.available(ccat) or _pool_total > 0)
        else:
            _cat_gate = catalog_enabled() and (
                catalog.available(ccat) or _pool_total > 0)
        if not _cat_gate:
            return JSONResponse({"code": 0, "msg": "", "data": {
                "mdb_name": mdb_name, "mdb_category": mdb_cat, "top_dir": "",
                "dir": "", "total": 0, "list": [], "jump_list": None}})
        # 路由表过期则后台重建（不阻塞）
        _srcs = None
        try:
            _srcs = config.enabled_sources()
        except AttributeError:
            _log.debug("config enabled_sources unavailable", exc_info=True)
        _stale = (catalog.routes_stale(_srcs) if _srcs is not None
                  else catalog.routes_stale())
        if _stale and not catalog._refreshing:
            # 兼容测试/精简 catalog 实现（无 enabled_sources 参数）。
            if _srcs is not None:
                try:
                    _refresh_coro = catalog.refresh_routes(_srcs)
                except AttributeError:
                    _log.debug("catalog routes refresh fallback", exc_info=True)
                    _refresh_coro = catalog.refresh_routes()
            else:
                _refresh_coro = catalog.refresh_routes()
            _managed_task(_refresh_coro, name=f"catalog-refresh:{ccat}")
        page = int(body.get("page") or body.get("p") or body.get("page_index")
                   or body.get("pn") or 1)
        page = max(1, page)
        page_size = int(body.get("page_size") or 22)
        page_size = max(1, min(page_size, 100))
        offset = int(body["offset"]) if body.get("offset") is not None \
            else (page - 1) * page_size
        _cat_total = catalog.total(ccat) if catalog.available(ccat) else 0
        _kw = str(body.get("keyword") or body.get("q")
                  or body.get("title") or "").strip()
        if _kw and _pool_total:
            _pt, _pool_total = await asyncio.to_thread(
                lambda: (None, _pool.catalog_pool_window(
                    ccat, 0, 1, keyword=_kw)[1]))
        total = _cat_total + _pool_total
        offset = max(0, min(offset, total))
        _positions = _pool.merge_positions(
            offset, page_size, _cat_total, _pool_total)
        if not _positions and catalog.available(ccat):
            # catalog 总数未物化报 0 时仍须深翻取窗（原行为），
            # 否则首屏永远冷启动翻不出数据。
            _positions = [("c", offset + i) for i in range(page_size)]
        _cat_idx = [i for s, i in _positions if s == "c"]
        _pool_idx = [i for s, i in _positions if s == "p"]
        _cat_offset = _cat_idx[0] if _cat_idx else 0
        _cat_limit = len(_cat_idx)
        # 分类深翻首次进入要顺序跨源抓页，慢源多时 10~20s；网页端网关等不到
        # 就统一回“网络异常”（TV/App 有更长的加载态与重试）。给首屏一个有界
        # 等待，超时先回同构空墙并让后台继续翻页，下次刷新/滚动即命中缓存。
        # 关键：翻页协程必须 create_task 后 shield——直接 wait_for 超时会
        # cancel get_window，把它内部已经拉到的页缓存/游标一起取消掉，
        # 空墙后客户端再刷还是冷启动，等于永远翻不出数据。
        _window_task = asyncio.ensure_future(
            catalog.get_window(ccat, _cat_offset, _cat_limit)
            if _cat_limit else asyncio.sleep(0, result=[]))
        _keep_window_task(_window_task)
        try:
            briefs = await asyncio.wait_for(
                asyncio.shield(_window_task), timeout=_catalog_window_wait(ccat))
        except asyncio.TimeoutError:
            _log.warning("catalog window timeout: cat=%s offset=%s", ccat, offset)
            # 超时降级出已物化条目（缓存首屏），不再回空墙让用户
            # 以为库里没数据；后台翻页继续，下次打开补齐。
            briefs = catalog.cached_dense(
                ccat, _cat_offset + _cat_limit)[
                _cat_offset:_cat_offset + _cat_limit]
        except asyncio.CancelledError:
            # 客户端断开：翻页任务继续跑完，把页缓存/游标留给用户重新打开。
            if not _window_task.done():
                _keep_window_task(_window_task)
            raise
        except (RuntimeError, ValueError, OSError, AttributeError):
            # 分类表/缓存内部异常只影响当前页：降级已物化条目，
            # 无缓存才回同构空墙，由后台刷新补齐。
            _log.warning("catalog window failed: cat=%s offset=%s",
                         ccat, offset, exc_info=True)
            briefs = catalog.cached_dense(
                ccat, _cat_offset + _cat_limit)[
                _cat_offset:_cat_offset + _cat_limit]
        # 派生 4K 的总数在翻页后才准（total() 在此场景下返回实际找到的数）；
        # 先按旧总数翻、再按找到的数报，前端才不会对着空库一直翻页。
        total = (catalog.total(ccat) if catalog.available(ccat)
                 else 0) + _pool_total
        # 源池段按合并序插入：本地分页零网络，条目落 store 后
        # 点开走 poolcat locator 回源详情（与原分流库同链）。
        if _pool_idx:
            _titles, _pt2 = await asyncio.to_thread(
                _pool.catalog_pool_window, ccat, _pool_idx[0],
                len(_pool_idx), keyword=_kw)
            _pool_briefs = await asyncio.to_thread(
                store.remember_merged,
                [inj.brief_of(t) for t in _titles])
        else:
            _pool_briefs = []
        _merged, _ci, _pi = [], 0, 0
        for _side, _idx in _positions:
            if _side == "c" and _ci < len(briefs):
                _merged.append(briefs[_ci]); _ci += 1
            elif _side == "p" and _pi < len(_pool_briefs):
                _merged.append(_pool_briefs[_pi]); _pi += 1
        briefs = _merged
        rows = _catalog_filter([_catalog_card(b, ccat) for b in briefs], body)
        rows = clientmod.normalize_cards(rows, client)
        _schedule_browse_probe(rows, request)
        return JSONResponse({"code": 0, "msg": "", "data": {
            "mdb_name": mdb_name, "mdb_category": mdb_cat, "top_dir": "",
            "dir": "", "total": total, "list": rows,
            "jump_list": None}})

    cat = CHART_GUID_CAT.get(aguid)
    if cat is None:
        # 兼容旧的“最近更新”热门库 guid（单库/剧集库）→ 榜单剧集库
        cat = "tv" if aguid in (HOT_LEGACY_GUID, HOT_LIB_GUIDS.get("tv")) else \
            HOT_GUID_CAT.get(aguid)
    if cat is None:
        return await forward_upstream(request)
    mdb_name = chartmod.chart_cat_title(cat)
    mdb_cat = chartmod.chart_cat_mdb(cat)
    if not charts_enabled():
        return JSONResponse({"code": 0, "msg": "", "data": {
            "mdb_name": mdb_name, "mdb_category": mdb_cat, "top_dir": "",
            "dir": "", "total": 0, "list": [], "jump_list": None,
        }})
    # 榜单只读、秒开；缓存过期时后台补刷（stale-while-revalidate），不阻塞本次响应。
    interval = max(1800, int(config.read("hot_refresh_interval",6 * 3600)))
    try:
        if chart_cache.stale(interval) and not chart_cache._refreshing:
            _managed_task(chart_cache.refresh(force=True), name=f"charts-refresh:{cat}")
    except Exception:
        _log.debug("item_list failed", exc_info=True)
        pass
    all_rows = await asyncio.to_thread(_chart_rows_all, body, cat)
    page_size, start, end = _page_args(body, len(all_rows))
    out_rows = all_rows[start:end]
    out_rows = clientmod.normalize_cards(out_rows, client)
    _schedule_browse_probe(out_rows, request)
    _payload = {"code": 0, "msg": "", "data": {
        "mdb_name": mdb_name,
        "mdb_category": mdb_cat,
        "top_dir": "",
        "dir": "",
        "total": len(all_rows),
        "list": out_rows,
        "jump_list": None,
    }}
    return JSONResponse(_payload)


async def search_list_impl(request: Request):
    local = await forward_upstream(request)
    q = request.query_params.get("q", "").strip()
    try:
        import json
        data = json.loads(local.body)
    except ValueError:
        return local
    if not isinstance(data, dict):
        return local
    items = data.get("data")
    if not isinstance(items, list):
        items = []
    online = []
    # 子账号权限：未获“在线片源”授权的账号只搜本地，不注入在线结果
    _viewer = fnusersmod.resolve(request)
    if q and _should_online(q) and vlibsmod.account_online_allowed(_viewer):
        try:
            # 8 个源并发聚合实测 6~8s，6s 预算会把在线结果整体丢掉（只剩本地库）
            online = await asyncio.wait_for(
                online_search(q, ext_client(request), timeout=6.0,
                              request=request), timeout=8.5)
        except asyncio.TimeoutError:
            online = []
        except Exception as exc:
            # 在线聚合搜索整体失败即只剩本地结果；记异常类型，不记搜索关键词。
            _log.warning("online search failed: %s", type(exc).__name__)
            online = []
        # 在线结果没有同名/包含命中（含聚合超时为空）时，用已缓存的在线标题
        # 池补一把：避免“完整剧名搜不到、只剩本地首字联想”。
        if not _cards_have_match(online, q):
            online = _augment_cached_titles(q, online, request)
    # 红果短剧搜索并入（仅查本地已缓存标题，不再打 upstream）
    hgdj_online = []
    if q and hgdj_enabled():
        try:
            hgdj_online = hgdjmod.search_items(q)
        except Exception as exc:
            _log.debug("hgdj search failed: %s", type(exc).__name__)
            hgdj_online = []
    if hgdj_online and not _viewer_can_open_lib(request, hgdjmod.lib_guid()):
        # 红果短剧标题归属 hgdj 库：查看者打不开该库时整批隐藏。
        hgdj_online = []
    if hgdj_online:
        hgdj_online = clientmod.normalize_cards(hgdj_online, _client_of(request))
    # 在线片库更齐全，默认把在线结果排到前面；可在管理页关闭
    if online:
        online = clientmod.normalize_cards(online, _client_of(request))
    if config.read("online_first",True):
        data["data"] = hgdj_online + online + items
    else:
        data["data"] = items + online + hgdj_online
    _schedule_browse_probe(data["data"], request)
    return JSONResponse(data, status_code=200,
                        headers={"Content-Type": "application/json; charset=utf-8"})


# ------------------------------------------------------------- 详情 / 播放

async def _load_t4_detail(guid: str, request: Request):
    ep = store.get_episode(guid)
    if ep:
        guid = ep["online_guid"]
    if not store.get_title_by_guid(guid):
        meta = store.get_season(guid)
        if meta:
            guid = meta["online_guid"]
    try:
        await asyncio.wait_for(
            t4_service.ensure_detail(ext_client(request), guid),
            timeout=_T4_DETAIL_WAIT)
    except asyncio.TimeoutError:
        _log.warning("T4 detail timeout guid=%s", guid)
        return JSONResponse({"code": -1, "msg": "T4详情加载超时，请重试或更换线路", "data": None},
                            status_code=504)
    except t4.T4Error as exc:
        _log.warning("T4 detail %s: %s", guid, exc)
        return JSONResponse({"code": -1, "msg": str(exc), "data": None},
                            status_code=502)
    return None


_IDJ_DETAIL_FUT: dict[str, "asyncio.Future"] = {}


def _merge_idj_detail(guid: str, title: "providers.OnlineTitle") -> None:
    """idj 详情只补本插件的真实分集，不丢聚合已有的其他源线路。

    旧行为是 store.replace_t4_detail(guid, title)：把整条 brief 换成
    单个插件的详情结果——聚合时其他插件找到的线路全被丢掉，详情只剩
    1 条线。改成合并：保留旧 brief 里不属于本源的线路，只把本源的
    占位线路换成详情的真实分集（按各集 play_from 归属判定，与线路
    键的 provider:: 格式无关）。
    """
    import dataclasses
    old = store.get_title_by_guid(guid)
    provider = str(title.provider or "")
    if not old or not provider:
        store.replace_t4_detail(guid, title)
        return
    ep_fields = {f.name for f in dataclasses.fields(providers.Episode)}
    merged: dict[str, list] = {}
    for key, eps in (old.get("lines") or {}).items():
        eps = eps or []
        if eps and all(isinstance(e, dict)
                       and str(e.get("play_from") or "").split(":", 1)[0]
                       == provider
                       for e in eps):
            continue  # 本源的旧线路（占位分集），由详情结果替换
        kept = []
        for e in eps:
            if not isinstance(e, dict):
                continue
            kw = {k: v for k, v in e.items() if k in ep_fields}
            kw.setdefault("title", "")
            kw.setdefault("url", "")
            kw.setdefault("direct", False)
            kept.append(providers.Episode(**kw))
        if kept:
            merged[str(key)] = kept
    for lname, eps in (title.sources or {}).items():
        merged[f"{provider}::{lname}"] = list(eps)
    title.sources = merged
    # detail 的 type_name 常是题材词（vod_class=剧情/古装）：旧 brief
    # 已有明确剧集类型（分类名兜底）时保留，否则单集/占位阶段
    # is_tv 误判 Movie、选集墙不出现。
    _old_type = str(old.get("type_name") or "")
    if _old_type and any(w in _old_type for w in inj._TV_TYPE_WORDS) \
            and not any(w in str(title.type_name or "")
                        for w in inj._TV_TYPE_WORDS):
        title.type_name = _old_type
    store.replace_t4_detail(guid, title)


async def _load_idj_detail_once(guid: str) -> bool:
    """Lazily load the real episode list for an idj placeholder card."""
    brief = store.get_title_by_guid(guid)
    if not brief:
        return False
    loc = brief.get("locator") or {}
    if loc.get("kind") not in ("idj", "drpy"):
        return False
    if loc.get("loaded_at"):
        return True
    source_id, vid = loc.get("source_id") or "", loc.get("vod_id") or ""
    src = next((s for s in config.all_sources() if s.get("id") == source_id), None)
    if not src or not vid:
        return False
    try:
        if loc.get("kind") == "drpy":
            title = await asyncio.wait_for(
                providers.drpy_detail_title(
                    src, vid, timeout=float(_IDJ_DETAIL_WAIT)),
                timeout=float(_IDJ_DETAIL_WAIT) + 10)
        else:
            import idj as _idjmod
            res = await asyncio.wait_for(
                asyncio.to_thread(_idjmod.detail, src, vid),
                timeout=_IDJ_DETAIL_WAIT)
            # idj._call 已解 {ok,result} 信封；兼容旧信封形状防二次解包成 None
            if isinstance(res, dict) and "result" in res and "lines" not in res:
                res = res.get("result")
            title = providers._idj_map_detail(src, res, fallback_id=vid)
        if title is None or not title.sources:
            return False
        _merge_idj_detail(guid, title)
        return True
    except Exception:
        _log.debug("_load_idj_detail failed: guid=%s", guid, exc_info=True)
        return False


async def _load_idj_detail(guid: str) -> bool:
    """Single-flight wrapper: concurrent opens share one sidecar call (item B)."""
    fut = _IDJ_DETAIL_FUT.get(guid)
    if fut is None or fut.done():
        fut = asyncio.ensure_future(_load_idj_detail_once(guid))
        _IDJ_DETAIL_FUT[guid] = fut

        def _cleanup(done, _guid=guid):
            if _IDJ_DETAIL_FUT.get(_guid) is done:
                _IDJ_DETAIL_FUT.pop(_guid, None)

        fut.add_done_callback(_cleanup)
    try:
        return await asyncio.wait_for(
            asyncio.shield(fut), timeout=_IDJ_DETAIL_WAIT + 2)
    except Exception:
        _log.debug("_load_idj_detail join failed: guid=%s", guid, exc_info=True)
        return False


def _t4_media_url(request: Request, mg: str, **params) -> str:
    # Native STRM players consume this URL without the browser's origin resolution.
    scheme = request.headers.get("x-forwarded-proto", "").split(",")[0].strip()
    if scheme not in ("http", "https"):
        scheme = request.url.scheme
    host = request.headers.get("x-forwarded-host", "").split(",")[0].strip()
    host = host or request.url.netloc
    return urllib.parse.urlunsplit((
        scheme, host, f"{ONLINE_PREFIX}/{mg}/t4",
        urllib.parse.urlencode(params), ""))


async def _t4_play_response(mg: str, target: dict, body: dict, request: Request):
    try:
        result = await t4_service.resolve(ext_client(request), target)
        await t4_media.identify(ext_client(request), result)
        if result.wrapper == "DASH":
            raise t4.T4Error("当前飞牛适配尚未验证 DASH/双轨播放，未改写为 HLS")
    except t4.T4Error as exc:
        _log.warning("T4 play %s: %s", mg, exc)
        return JSONResponse({"code": -1, "msg": str(exc), "data": None},
                            status_code=502)
    # Headers stay server-side; unsigned public results need no extra media hop.
    if result.wrapper == "HLS":
        session = t4_service.create_session(mg, target)
        link = _t4_media_url(request, mg, session=session)
    else:
        link = _t4_media_url(request, mg, line=target["line"]) \
            if result.needs_proxy else result.url
    _log.info("T4 handoff media=%s client=%s wrapper=%s delivery=%s absolute=%s",
              mg, _client_of(request).label, result.wrapper,
              "server" if result.needs_proxy else "direct",
              bool(urllib.parse.urlsplit(link).netloc))
    return JSONResponse({"code": 0, "msg": "", "data": {
        "audio_guid": "", "audio_index": -1, "hls_time": 6,
        "is_subtitle_external": 0, "media_guid": mg, "play_link": link,
        "subtitle_guid": "", "subtitle_index": -1, "subtitle_link": "",
        "video_guid": body.get("video_guid", vg_for(mg)), "video_index": 0,
        "wrapper": result.wrapper, "non_fatal_errno": None, "video_encoder": "",
        "not_supported_resolution": "", "supported_highest_resolution": ""}})


async def t4_range_impl(mg: str, request: Request):
    target = store.resolve_media_guid(mg)
    if not target or not target.get("t4"):
        return Response("not found", status_code=404)
    # P0-3：T4 选片库打不开时直接 -6（403）。
    if _online_target_viewable(request, target, mg, _ctx=_viewer_ctx(request)) is False:
        return _denied_lib_response(status_code=403)
    if request.query_params.get("session"):
        target = t4_service.session_target(mg, request.query_params["session"])
        if target is None:
            return Response("播放会话已过期，请重新播放", status_code=410)
    try:
        target = _t4_selected_target(mg, target, request.query_params, request)
    except t4.T4Error as exc:
        return Response(str(exc), status_code=400)
    try:
        result = await t4_service.resolve(ext_client(request), target)
        await t4_media.identify(ext_client(request), result)
        if result.wrapper == "DASH":
            raise t4.T4Error("当前飞牛适配尚未验证 DASH/双轨播放")
    except t4.T4Error as exc:
        return Response(str(exc), status_code=502)
    response = await t4_media.deliver(ext_client(request), result.url, result, request)
    if response.status_code >= 400:
        t4_service.invalidate_playback(target)
    return response


async def t4_resource_impl(token: str, request: Request):
    return await t4_media.resource_response(ext_client(request), token, request)



async def _attach_related_async(data: dict, brief: dict) -> None:
    """详情关联作品（异步）：打分在 play_proxy 里进 to_thread，
    万级标题池不阻塞事件循环。经 play_proxy 直引（app 未再导出
    异步版，_AppProxy 解析不到）；同步版 _attach_related 保留兼容。"""
    from play_proxy import _attach_related_async as _impl
    await _impl(data, brief)


async def item_detail_impl(guid: str, request: Request):
    # —— 库可见权限 ——：guid 本身就是某虚拟库（库根/T4 节点等）时，无权打开
    # 按不存在处理（与 mdb/<guid> 的 -6 一致）。标题 guid 在此不受影响
    # （_vkey_for_guid 返回 None → 放行，标题在下面的 brief 分支里再按
    # 归属库过滤）；本地库 guid 同样放行（非虚拟库恒 True）。
    if not _viewer_can_open_lib(request, guid):
        return JSONResponse({"code": -6, "msg": "此媒体库不存在", "data": None})
    if _parse_line_item_guid(guid):
        line_detail = await _vod_line_detail(guid, _client_of(request))
        if line_detail is not None:
            return line_detail
    _line_season = _parse_line_season_guid(guid)
    if _line_season is not None:
        # 线路季 guid 此前 item_detail 无解析，透传官方报
        # 「电视节目不存在」（issue#25 P0-4）。本地解析为 Season。
        _og, _line, _sn = _line_season
        _brief = await _ensure_title_detail(_og)
        if not _brief:
            return JSONResponse(
                {"code": -6, "msg": "此媒体库不存在", "data": None})
        if not _brief_viewable(request, _brief):
            return JSONResponse(
                {"code": -6, "msg": "此媒体库不存在", "data": None})
        _eps = inj.episode_list(_brief, season=_sn, line=_line)
        _data = inj.season_item(_brief, {
            "guid": guid, "season": _sn,
            "episode_guids": [e["guid"] for e in _eps]})
        _data["parent_guid"] = _line_item_guid(_og, _line, 0)
        _data["number_of_episodes"] = len(_eps)
        _data["local_number_of_episodes"] = len(_eps)
        return JSONResponse(
            {"code": 0, "msg": "",
             "data": clientmod.normalize_detail(
                 _data, _client_of(request))})
    cat_folder = _parse_cat_folder_guid(guid)
    if cat_folder is not None:
        sub_detail = _catalog_subcat_detail(cat_folder[0], cat_folder[1],
                                            _client_of(request))
        if sub_detail is not None:
            return sub_detail
    if _parse_line_folder_guid(guid):
        # 详情请求与安卓的 item/list 几乎并发（间隔仅 ~0.3s）。这里只【非阻塞触发】
        # 绑定任务（经 _FOLDER_BIND_FUT 单飞），绝不 await——否则详情响应被搜索拖慢
        # 0.9~5s，而安卓要等详情返回才渲染页面，用户会先看到整页“无数据”。
        # 详情秒回渲染页面骨架，真正的线路数据由并发的 item/list 在等待窗口内等出。
        _folder_og = _parse_line_folder_guid(guid)
        if _folder_og and not store.get_title_by_guid(_folder_og):
            prefetch_folder_binding(_folder_og)
        folder_detail = _vod_folder_detail(guid, _client_of(request))
        if folder_detail is None and _folder_og:
            # 冷文件夹卡（旧收藏/历史/缓存）：.db 本地反查重建后
            # 再出详情，旧实现直接透传官方 404（没详情页）。
            await _ensure_idj_folder_detail(_folder_og)
            folder_detail = _vod_folder_detail(guid, _client_of(request))
        if folder_detail is not None:
            return folder_detail
    if guid == T4_LIB_GUID or t4_browser.node(guid):
        if guid == T4_LIB_GUID:
            data = inj._base_item(guid=guid, type="MediaDB", title=T4_LIB_TITLE,
                                  ancestor_guid="", ancestor_name="", ancestor_category="",
                                  can_play=0, play_item_guid="", play_error="", logic_type=0)
        else:
            node = t4_browser.node(guid)
            try:
                t4_browser.source(node["source_id"])
            except t4.T4Error as exc:
                return JSONResponse({"code": -1, "msg": str(exc), "data": None},
                                    status_code=502)
            data = t4_browser.card(guid)
        return JSONResponse({"code": 0, "msg": "", "data":
                             clientmod.normalize_detail(data, _client_of(request))})
    error = await _app_name("_load_t4_detail")(guid, request)
    if error is not None:
        return error
    client = _client_of(request)
    # 独立库分类库根节点：分类名 + 该分类 total（须先于父混合库
    # 分支，standalone_source_of 对分类 guid 也回父源）。ACL 已在
    # 入口按父库键判定（分类 guid 登记在 viewer 查表）。
    _cat_lib = _standalone_libs.standalone_cat_of(guid)
    if _cat_lib is not None:
        _cat_sid, _cat = _cat_lib
        _cat_src = next((s for s in standalone_sources_active()
                         if s["id"] == _cat_sid), None)
        if _cat_src is not None:
            n = _standalone_libs.standalone_cat_count(_cat_src, _cat)
            if not n and _is_script_lib(_cat_src):
                # 脚本分类冷缓存：有界取一窗拿 total 并预暖列表，
                # 超时回已缓存计数（详情不卡骨架屏）。
                try:
                    _cat_task = asyncio.ensure_future(
                        _standalone_libs.standalone_cat_window(
                            _cat_src, _cat, 0, 22,
                            wait=float(_CATALOG_WINDOW_WAIT)))
                    _keep_window_task(_cat_task)
                    _briefs, n = await asyncio.wait_for(
                        asyncio.shield(_cat_task),
                        timeout=float(_CATALOG_WINDOW_WAIT))
                except (asyncio.TimeoutError, TimeoutError, OSError,
                        ValueError, RuntimeError, AttributeError,
                        TypeError, KeyError):
                    _log.debug("standalone cat detail count failed: "
                               "%s/%s", _cat_sid, _cat, exc_info=True)
                    n = _standalone_libs.standalone_cat_count(
                        _cat_src, _cat)
            _cps = []
            if str(_cat_src.get("kind") or "") == "dblib":
                _cps = [inj._poster(p) for p in await asyncio.to_thread(
                    _standalone_libs.standalone_cat_posters,
                    _cat_src, _cat, 8) if p]
            data = inj._base_item(
                guid=guid, type="MediaDB",
                title=_standalone_libs.standalone_cat_lib_name(
                    _cat_src, _cat),
                can_play=1, number_of_episodes=n,
                local_number_of_episodes=n,
                ancestor_guid="", ancestor_name="",
                ancestor_category="",
                poster=_cps[0] if _cps else "", logic_type=0)
            data["posters"] = _cps[0] if _cps else ""
            data["poster_list"] = _cps
            data["play_item_guid"] = ""
            data["play_error"] = ""
            return JSONResponse({"code": 0, "msg": "", "data": data})
    # 单源独立媒体库根节点
    sscope = standalone_source_of(guid)
    if sscope is not None and \
            any(s["id"] == sscope for s in standalone_sources_active()):
        src = next((s for s in config.all_sources() if s["id"] == sscope), {})
        if str(src.get("kind") or "") == "dblib":
            import dblib as _dblib
            n = await asyncio.to_thread(_dblib.count, src)
            _ps = [inj._poster(p) for p in await asyncio.to_thread(
                _dblib.posters, src, 8) if p]
            data = inj._base_item(
                guid=guid, type="MediaDB", title=standalone_lib_name(src),
                can_play=1, number_of_episodes=n, local_number_of_episodes=n,
                ancestor_guid="", ancestor_name="", ancestor_category="",
                poster=_ps[0] if _ps else "", logic_type=0)
            data["posters"] = _ps[0] if _ps else ""
            data["poster_list"] = _ps
            data["play_item_guid"] = ""
            data["play_error"] = ""
            return JSONResponse({"code": 0, "msg": "", "data": data})
        if str(src.get("kind") or "") == "zhibo":
            import zhibo as _zb
            n = _zb.total()
            data = inj._base_item(
                guid=guid, type="MediaDB", title=standalone_lib_name(src),
                can_play=1, number_of_episodes=n, local_number_of_episodes=n,
                ancestor_guid="", ancestor_name="", ancestor_category="",
                poster="", logic_type=0)
            data["play_item_guid"] = ""
            data["play_error"] = ""
            return JSONResponse({"code": 0, "msg": "", "data": data})
        if _is_script_lib(src):
            # 详情是 GET、无 body：此前误用列表接口的 body 变量，
            # NameError 不在 except 名单内冒泡成 code=-1，idj/guoapp
            # 独立库点进去全显「无效的参数」。计数走已累积数
            # （与 mediadb/sum 同口径）；冷缓存有界拉一次 home。
            try:
                _is_drpy = _is_drpy_lib(src)
                n = (providers.drpy_cached_count(src) if _is_drpy
                     else providers.idj_home_cached_count(src))
                if not n and _is_drpy:
                    await providers.drpy_standalone_window(
                        src, 0, 22, wait=_CATALOG_WINDOW_WAIT)
                    n = providers.drpy_cached_count(src)
                elif not n:
                    await providers.idj_home_quick(
                        src, limit=200, wait=_CATALOG_WINDOW_WAIT)
                    n = providers.idj_home_cached_count(src)
            except Exception:
                _log.debug("idj standalone count failed", exc_info=True)
                n = 0
            data = inj._base_item(
                guid=guid, type="MediaDB", title=standalone_lib_name(src),
                can_play=1, number_of_episodes=n, local_number_of_episodes=n,
                ancestor_guid="", ancestor_name="", ancestor_category="",
                poster="", logic_type=0)
            data["play_item_guid"] = ""
            data["play_error"] = ""
            return JSONResponse({"code": 0, "msg": "", "data": data})
        if sscope == "hongguo":
            n = _hongguo_standalone_count()
        else:
            _pool = list(catalogmod.CATALOG_CATEGORIES)
            if catalogmod._welfare_on() and src.get("adult"):
                _pool = _pool + [(c, "", "") for c in catalogmod.WELFARE_CATS]
            n = sum(catalog.total(c, sscope) for c, _, _ in _pool)
        data = inj._base_item(
            guid=guid, type="MediaDB", title=standalone_lib_name(src),
            can_play=1, number_of_episodes=n, local_number_of_episodes=n,
            ancestor_guid="", ancestor_name="", ancestor_category="",
            poster="", logic_type=0)
        data["play_item_guid"] = ""
        data["play_error"] = ""
        return JSONResponse({"code": 0, "msg": "", "data": data})
    # 小雅分类库：库根节点 + 影片详情
    # >>> PRIVATE:CATVOD
    if _xlib_on():
        xcat = _xlib_cat(guid)
        if xcat:
            import xlib as _xl0
            _, n = _xl0.library.page(xcat["id"], 0, 1)
            data = inj._base_item(
                guid=guid, type="MediaDB", title=xcat["title"],
                can_play=1, number_of_episodes=n, local_number_of_episodes=n,
                ancestor_guid="", ancestor_name="", ancestor_category="",
                poster="", logic_type=0)
            data["play_item_guid"] = ""
            data["play_error"] = ""
            return JSONResponse({"code": 0, "msg": "", "data": data})
        import xlib as _xl
        found = _xl.library.by_guid(guid)
        if found:
            cat, show = found["cat"], found["show"]
            if not _viewer_can_open_lib(request, _xl.lib_guid(cat)):
                return JSONResponse({"code": -6, "msg": "此媒体库不存在", "data": None})
            cmeta = _xl.cat_by_id(cat)
            files = show.get("files") or []
            is_tv = cmeta["kind"] in ("tv", "anime", "variety", "short")
            data = inj._base_item(
                guid=guid,
                type="TV" if is_tv else "Movie",
                title=show.get("title") or os.path.basename(show["id"]),
                can_play=1,
                number_of_seasons=1 if is_tv else 0,
                number_of_episodes=len(files),
                local_number_of_episodes=len(files),
                release_date=show.get("year", ""), air_date=show.get("year", ""),
                ancestor_guid=_xl.lib_guid(cat), ancestor_name=cmeta["title"],
                ancestor_category=cmeta["mdb"],
                poster=inj._poster((_xl.library.poster_of(show["id"]) or {}).get(
                    "poster", "")),
                overview=(_xl.library.poster_of(show["id"]) or {}).get(
                    "overview", ""),
                logic_type=0)
            data["play_item_guid"] = guid
            data["play_error"] = ""
            return JSONResponse({"code": 0, "msg": "",
                                 "data": clientmod.normalize_detail(data, client)})
    # <<< PRIVATE:CATVOD
    # 海量库根节点
    if guid in CATALOG_GUID_CAT:
        ccat = CATALOG_GUID_CAT[guid]
        n = catalog.total(ccat)
        data = inj._base_item(
            guid=guid, type="MediaDB", title=catalogmod.catalog_title(ccat),
            can_play=1, number_of_episodes=n, local_number_of_episodes=n,
            ancestor_guid="", ancestor_name="", ancestor_category="",
            poster="", logic_type=0)
        data["play_item_guid"] = ""
        data["play_error"] = ""
        return JSONResponse({"code": 0, "msg": "", "data": data})
    # 榜单虚拟媒体库根节点（进入媒体库时前端会请求 item/<库guid>）。
    # 必须在透传前拦截，否则官方后端返回 -6，页面提示「此媒体库不存在」。
    if guid in CHART_GUID_CAT or is_hot_guid(guid):
        cat = CHART_GUID_CAT.get(guid) or \
            HOT_GUID_CAT.get(guid) or ("tv" if guid == HOT_LEGACY_GUID else "movie")
        n = len(chart_cache.items(cat))
        data = inj._base_item(
            guid=guid, type="MediaDB", title=chartmod.chart_cat_title(cat),
            can_play=1, number_of_episodes=n, local_number_of_episodes=n,
            ancestor_guid="", ancestor_name="", ancestor_category="",
            poster="", logic_type=0)
        data["play_item_guid"] = ""
        data["play_error"] = ""
        return JSONResponse({"code": 0, "msg": "", "data": data})
    # 榜单条目：按需用片名搜源解析；成功后复用标准详情，失败返回“暂无片源”。
    if chart_cache.is_chart_guid(guid):
        meta = chart_cache.get_guid(guid) or {}
        bound = store.get_title_by_guid(guid)
        if bound is None and not (_monotonic() - _CHART_FAILED_TS.get(guid, 0)
                                  < _CHART_FAILED_TTL):
            # 详情接口也不能把用户卡在海报墙：后台搜源 + 极短窗口，超时先返回
            # 可播骨架（play/info/stream/preset 会在播放页内继续等待同一任务）。
            fut = start_resolve_chart(guid)
            _pending_chart_put(media_guid(guid), guid)
            if fut is not None:
                try:
                    await asyncio.wait_for(asyncio.shield(fut), timeout=_CHART_DETAIL_WAIT)
                except asyncio.TimeoutError:
                    pass
            bound = store.get_title_by_guid(guid)
        if bound is not None:
            # 榜单条目已绑定资源站标题：标题归属库与榜单库任一可打开才放行。
            if not _brief_viewable(
                    request, bound,
                    extra_keys={vlibsmod.make_key(vlibsmod.K_CHART,
                                                  meta.get("cat", "tv"))}):
                return JSONResponse({"code": -6, "msg": "此媒体库不存在", "data": None})
            bound = await _ensure_title_detail(guid) or bound
            data = inj.detail_item(bound)
            _apply_marks(data)
            # 用榜单的优质海报/评分/简介覆盖资源站元数据
            if meta.get("cover"):
                for k in ("backdrops", "posters"):
                    if data.get(k):
                        data[k] = inj._poster(meta["cover"])
            if meta.get("rating"):
                data["vote_average"] = str(meta["rating"])
            if meta.get("desc") and not data.get("overview"):
                data["overview"] = meta["desc"]
            await _attach_related_async(data, bound)
            return JSONResponse({"code": 0, "msg": "",
                                 "data": clientmod.normalize_detail(data, client)})
        # 未绑定资源站标题的榜单条目：唯一归属就是榜单库本身。
        if not _viewer_can_open_key(
                request, vlibsmod.make_key(vlibsmod.K_CHART, meta.get("cat", "tv"))):
            return JSONResponse({"code": -6, "msg": "此媒体库不存在", "data": None})
        cat = meta.get("cat", "tv")
        failed = _monotonic() - _CHART_FAILED_TS.get(guid, 0) < _CHART_FAILED_TTL
        data = inj._base_item(
            guid=guid,
            type="Movie" if cat == "movie" else "TV",
            title=meta.get("title", ""), can_play=0 if failed else 1,
            ancestor_guid=CHART_LIB_GUIDS.get(cat, ""),
            ancestor_name=chartmod.chart_cat_title(cat),
            ancestor_category=chartmod.chart_cat_mdb(cat),
            poster=meta.get("cover", ""), logic_type=0)
        # 匹配中：标记可播，让前端能立刻进入播放页；真正失败在播放页内给出提示。
        data["play_item_guid"] = guid if not failed else ""
        if failed:
            data["play_error"] = "暂无在线片源"
            data["overview"] = (meta.get("desc") or
                                "暂未在内置资源站找到可播片源，可过段时间再试，或用顶部搜索同名资源。")
        else:
            data["play_error"] = ""
            data["overview"] = meta.get("desc") or data.get("overview", "")
        data["vote_average"] = str(meta.get("rating") or "0")
        data["release_date"] = meta.get("year") or ""
        data["air_date"] = meta.get("year") or ""
        _apply_marks(data)
        return JSONResponse({"code": 0, "msg": "",
                             "data": clientmod.normalize_detail(data, client)})
    # ---------- 红果短剧：series / season / episode 详情 ----------
    if hgdj_enabled() and hgdjmod.is_hgdj_series(guid):
        if not _viewer_can_open_lib(request, hgdjmod.lib_guid()):
            return JSONResponse({"code": -6, "msg": "此媒体库不存在", "data": None})
        _hg_sg = hgdjmod.series_guid_of(guid) or guid
        rec = await hgdjmod.series_detail(_hg_sg)
        if rec is None:
            return JSONResponse({"code": 0, "msg": "", "data": {}})
        if guid.startswith("hgdj-season:"):
            n_eps = len(rec.get("eps") or []) or int(
                rec.get("episode_cnt") or 0)
            data = inj._base_item(
                guid=guid, type="Season", title="第 1 季",
                tv_title=rec.get("title", ""), can_play=1,
                season_number=1, number_of_seasons=1,
                number_of_episodes=n_eps, local_number_of_episodes=n_eps,
                parent_guid=_hg_sg, parent_title=rec.get("title", ""),
                ancestor_guid=hgdjmod.lib_guid(),
                ancestor_name=hgdjmod.HGDJ_LIB_NAME,
                ancestor_category="TV",
                poster=rec.get("pic_cms") or "",
                posters=[rec["pic_cms"]] if rec.get("pic_cms") else [],
                overview=rec.get("overview", ""), logic_type=0)
            data["play_item_guid"] = hgdjmod.episode_guid_of(_hg_sg, 1)
            data["play_error"] = ""
            return JSONResponse({"code": 0, "msg": "",
                                 "data": clientmod.normalize_detail(data, client)})
        covers = [rec.get("pic_cms") or ""] if rec.get("pic_cms") else []
        n = len(rec.get("eps") or [])
        if n == 0:
            try:
                n = int(rec.get("episode_cnt") or 0)
            except (TypeError, ValueError):
                n = 0
        data = inj._base_item(
            guid=guid, type="TV", title=rec.get("title", ""),
            can_play=1, number_of_seasons=1, number_of_episodes=n,
            local_number_of_episodes=n,
            ancestor_guid=hgdjmod.lib_guid(), ancestor_name=hgdjmod.HGDJ_LIB_NAME,
            ancestor_category="TV",
            poster=covers[0] if covers else "", posters=covers,
            overview=rec.get("overview", ""),
            release_date="", air_date="", logic_type=0)
        data["play_item_guid"] = hgdjmod.episode_guid_of(guid, 1) if n else guid
        data["play_error"] = ""
        data["poster_type"] = 0
        data["media_guid"] = hgdjmod.media_guid_of(guid, 1) if n else ""
        data["video_guid"] = hgdjmod.media_guid_of(guid, 1) if n else ""
        data["genres"] = rec.get("tags") or []
        data["backdrops"] = covers[0] if covers else ""
        _apply_marks(data)
        return JSONResponse({"code": 0, "msg": "",
                             "data": clientmod.normalize_detail(data, client)})
    if hgdj_enabled() and hgdjmod.is_hgdj_episode(guid):
        if not _viewer_can_open_lib(request, hgdjmod.lib_guid()):
            return JSONResponse({"code": -6, "msg": "此媒体库不存在", "data": None})
        try:
            sg, ep = guid[len("hgdj-ep:"):].rsplit(":", 1)
            ep = int(ep)
        except ValueError:
            return await forward_upstream(request)
        rec = await hgdjmod.series_detail(sg)
        if rec is None:
            return await forward_upstream(request)
        eps = rec.get("eps") or []
        e = next((x for x in eps if int(x.get("hgdj_ep", 0)) == ep), None)
        title = (e.get("name") if e else f"第{ep}集") or f"第{ep}集"
        data = inj._base_item(
            guid=guid, type="Episode", title=title,
            parent_guid=hgdjmod.season_guid_of(sg), parent_title="第 1 季",
            tv_title=rec.get("title", ""), season_number=1, episode_number=ep,
            number_of_seasons=1, number_of_episodes=len(eps),
            local_number_of_episodes=len(eps), can_play=1,
            media_guid=hgdjmod.media_guid_of(sg, ep),
            video_guid="onv" + sg[2:][:29])
        _apply_marks(data)
        return JSONResponse({"code": 0, "msg": "",
                             "data": clientmod.normalize_detail(data, client)})
    # 伪造的 Season / Episode 节点
    if store.get_episode(guid):
        ep = store.get_episode(guid)
        parent = store.get_title_by_guid(ep.get("online_guid") or "")
        # 父标题在库里且查看者打不开其任一归属库时拒绝；父标题已被淘汰
        # （查不到）时放行——季/集节点本身不是标题，标题详情与搜索已是
        # 拦截点，淘汰后拒绝会误伤断点续播类直达详情。
        if parent is not None and not _brief_viewable(request, parent):
            return JSONResponse({"code": -6, "msg": "此媒体库不存在", "data": None})
        if parent is not None:
            await _ensure_title_detail(ep.get("online_guid") or "")
            ep = store.get_episode(guid) or ep
        data = inj.episode_item(ep)
        _apply_marks(data)
        return JSONResponse({"code": 0, "msg": "",
                             "data": clientmod.normalize_detail(data, client)})
    season = store.get_season(guid)
    if season:
        tv = season["online_guid"]
        brief = store.get_title_by_guid(tv)
        if brief is not None and not _brief_viewable(request, brief):
            return JSONResponse({"code": -6, "msg": "此媒体库不存在", "data": None})
        brief = await _ensure_title_detail(tv) or brief
        season = store.get_season(guid) or season
        data = inj.season_item(brief, dict(season, guid=guid))
        return JSONResponse({"code": 0, "msg": "",
                             "data": clientmod.normalize_detail(data, client)})
    brief = store.get_title_by_guid(guid)
    if not brief:
        await _ensure_idj_folder_detail(guid)  # .db 冷 guid 反查重建
        brief = store.get_title_by_guid(guid)
    if not brief:
        return await forward_upstream(request)
    if not _brief_viewable(request, brief):
        return JSONResponse({"code": -6, "msg": "此媒体库不存在", "data": None})
    # idj/drpy 与 CMS 集数不足统一同步懒加载（有界等待）
    brief = await _ensure_title_detail(guid) or brief
    data = inj.detail_item(brief)
    # TMDB is detail-only and bounded; search/catalog/playback never wait on it.
    # .db 有真海报时以库内元数据为准不外查；无海报且非成人库时
    # TMDB 优先补真海报（补不到保留本地占位图），成人库不外查。
    _loc = brief.get("locator") or {}
    _is_dblib = _loc.get("kind") == "dblib"  # 本地库成人不外查
    _dblib_no_poster = _is_dblib and not _loc.get("adult") and \
        not str(brief.get("poster") or "").strip()
    if config.read("tmdb_enabled", False) and \
            (not _is_dblib or _dblib_no_poster):
        try:
            import os as _os
            import tmdb_client as _tmdb
            key = _os.environ.get("TMDB_API_KEY", "") or config.read("tmdb_api_key", "")
            if key:
                kind = "tv" if inj.is_tv(brief) else "movie"
                year = brief.get("year") or ""
                meta = await asyncio.wait_for(
                    _tmdb.lookup(brief.get("title", ""), year, kind=kind,
                                 api_key=key,
                                 language=config.read("tmdb_language", "zh-CN"),
                                 timeout=float(config.read("tmdb_timeout", 5)),
                                 api_base=config.read("tmdb_api_base", "https://api.themoviedb.org/3"),
                                 include_adult=False if _is_dblib else bool(brief.get("adult") or str(brief.get("catalog_cat") or "") in ("adult","ai_adult","jp_adult","domestic","europe_adult"))),
                    timeout=0.8)
                if meta:
                    if not data.get("original_title"):
                        data["original_title"] = meta.get("original_title", "")
                    if not data.get("overview"):
                        data["overview"] = meta.get("overview", "")
                    if not str(brief.get("poster") or "").strip() and meta.get("poster"):
                        data["posters"] = inj._poster(meta["poster"])
                        data["backdrops"] = data["posters"]
                        if _dblib_no_poster:
                            # 落补图缓存，海报墙下次直接真图
                            import dblib as _dblib
                            await asyncio.to_thread(
                                _dblib.remember_poster,
                                str(_loc.get("source_id") or ""),
                                str(brief.get("online_id") or "").split(
                                    ":", 1)[-1],
                                brief.get("title", ""),
                                brief.get("year") or "",
                                meta["poster"])
                            brief["poster"] = meta["poster"]
                    if meta.get("backdrop") and (
                            not data.get("backdrops")
                            or _dblib_no_poster):
                        data["backdrops"] = inj._poster(meta["backdrop"])
                    if not data.get("release_date"):
                        data["release_date"] = meta.get("release_date", "")
                    data["tmdb_id"] = meta.get("tmdb_id")
                    data["original_language"] = meta.get("original_language", "")
                    data["vote_count"] = meta.get("vote_count", 0)
                    if not data.get("vote_average") or data.get("vote_average") == "0":
                        data["vote_average"] = str(meta.get("vote_average") or "0")
        except (asyncio.TimeoutError, ValueError, TypeError, OSError):
            _log.debug("tmdb detail enrichment skipped", exc_info=True)
    _apply_marks(data)
    await _attach_related_async(data, brief)
    return JSONResponse({"code": 0, "msg": "",
                         "data": clientmod.normalize_detail(data, client)})


async def season_list_impl(guid: str, request: Request):
    error = await _app_name("_load_t4_detail")(guid, request)
    if error is not None:
        return error
    # >>> PRIVATE:CATVOD
    if _xlib_on():
        import xlib as _xl
        found = _xl.library.by_guid(guid)
        if found and found["cat"] in ("tv", "anime", "variety", "short"):
            show = found["show"]
            sg = _xlib_season_guid(guid)
            data = [inj._base_item(
                guid=sg, type="Season", title="第1季",
                parent_guid=guid, parent_title=show.get("title", ""),
                ancestor_guid=_xl.lib_guid(found["cat"]),
                ancestor_name=_xl.cat_by_id(found["cat"])["title"],
                ancestor_category=_xl.cat_by_id(found["cat"])["mdb"],
                season_number=1,
                number_of_episodes=len(show.get("files") or []),
                can_play=None, poster="")]
            return JSONResponse({"code": 0, "msg": "",
                                 "data": clientmod.normalize_cards(
                                     data, _client_of(request))})
    # <<< PRIVATE:CATVOD
    parsed_line = _parse_line_item_guid(guid) or _parse_line_season_guid(guid)
    fixed_line = parsed_line[1] if parsed_line else None
    fixed_season = parsed_line[2] if parsed_line else 1
    if parsed_line:
        guid = parsed_line[0]
    brief = store.get_title_by_guid(guid)
    if not brief:
        await _ensure_idj_folder_detail(guid)
        brief = store.get_title_by_guid(guid)
    if not brief:
        return await forward_upstream(request)
    if not _brief_viewable(request, brief):
        return JSONResponse(
            {"code": -6, "msg": "此媒体库不存在", "data": None})
    brief = await _ensure_title_detail(guid) or brief
    if not inj.is_tv(brief):
        # 已知在线 guid 补 detail 后仍非 TV：本地回空表，不透传
        # 官方（官方无此节目，报「电视节目不存在」）。
        return JSONResponse({"code": 0, "msg": "", "data": []})
    client = _client_of(request)
    rows = inj.season_list(brief)
    if fixed_line:
        for row in rows:
            try:
                sn = int(row.get("season_number") or fixed_season or 1)
            except (TypeError, ValueError):
                sn = 1
            row["guid"] = _line_season_guid(guid, fixed_line, sn)
            row["parent_guid"] = _line_item_guid(guid, fixed_line, 0)
    return JSONResponse({"code": 0, "msg": "",
                         "data": clientmod.normalize_cards(rows, client)})


async def episode_list_impl(guid: str, request: Request):
    # >>> PRIVATE:CATVOD
    if _xlib_on():
        import xlib as _xl
        # guid 可能是 season guid 或 show guid
        show_g = None
        for sg, (sguid, _i) in list(_XLIB_EP_MAP.items()):
            if _xlib_season_guid(sguid) == guid:
                show_g = sguid
                break
        if show_g is None:
            found = _xl.library.by_guid(guid)
            if found and found["cat"] in ("tv", "anime", "variety", "short"):
                show_g = guid
        if show_g:
            found = _xl.library.by_guid(show_g)
            files = await _xlib_files_for(show_g)
            show = found["show"]
            rows = []
            for i, fpath in enumerate(files):
                eg = _xlib_ep_guid(show_g, i)
                _XLIB_EP_MAP[eg] = (show_g, i)
                while len(_XLIB_EP_MAP) > 20000:
                    _XLIB_EP_MAP.pop(next(iter(_XLIB_EP_MAP)), None)
                # 同步登记播放 media_guid，供 App/TV 的 /media/range 入口反查
                _xlib_register_media(eg, show_g, i)
                base = os.path.splitext(os.path.basename(fpath))[0]
                title = show.get("title") or ""
                label = base
                # 尽量把冗长文件名压成“第N集”
                m = re.search(r"0*(\d{1,4})\s*[集话回]?", base)
                epn = _xl.epnum(fpath)
                if epn:
                    label = f"第{epn}集"
                rows.append(inj._base_item(
                    guid=eg, type="Episode", title=label,
                    parent_guid=show_g, parent_title=title,
                    ancestor_guid=_xl.lib_guid(found["cat"]),
                    ancestor_name=_xl.cat_by_id(found["cat"])["title"],
                    ancestor_category=_xl.cat_by_id(found["cat"])["mdb"],
                    season_number=1, episode_number=epn or (i + 1),
                    number_of_seasons=1, number_of_episodes=len(files),
                    can_play=1, poster="", file_name=os.path.basename(fpath)))
            return JSONResponse({"code": 0, "msg": "",
                                 "data": clientmod.normalize_cards(
                                     rows, _client_of(request))})
    # <<< PRIVATE:CATVOD
    # guid 可能是伪造的 season guid、固定线路卡/线路季 guid，也可能是 tv guid
    parsed_line = _parse_line_item_guid(guid) or _parse_line_season_guid(guid)
    fixed_line = parsed_line[1] if parsed_line else None
    fixed_season = parsed_line[2] if parsed_line else None
    if parsed_line:
        guid = parsed_line[0]
    season = store.get_season(guid)
    tv = season["online_guid"] if season else None
    if not tv and store.get_title_by_guid(guid):
        tv = guid
    if not tv:
        # 冷剧集 guid：.db 本地反查重建 brief 后再出选集墙，
        # 旧实现直接透传官方 404（详情页没选集）。
        _cold = await _ensure_idj_folder_detail(guid)
        if _cold is not None:
            tv = _cold.get("guid") or guid
            season = store.get_season(guid) or season
    if not tv:
        return await forward_upstream(request)
    _brief = store.get_title_by_guid(tv)
    if _brief is not None and not _brief_viewable(request, _brief):
        return JSONResponse(
            {"code": -6, "msg": "此媒体库不存在", "data": None})
    # CMS/idj 集数不足先同步补 detail 再判 TV/取集（issue#25）
    _brief = await _ensure_title_detail(tv) or _brief
    if not season and not (_brief and inj.is_tv(_brief)):
        return JSONResponse({"code": 0, "msg": "", "data": []})
    error = await _app_name("_load_t4_detail")(tv, request)
    if error is not None:
        return error
    client = _client_of(request)
    season = store.get_season(guid) or season
    season_number = season["season"] if season else fixed_season
    rows = inj.episode_list(
        store.get_title_by_guid(tv), season_number, line=fixed_line)
    if fixed_line:
        line_season = _line_season_guid(tv, fixed_line, season_number or 1)
        for row in rows:
            ep_g = row.get("guid")
            if ep_g:
                try:
                    ep_index = int(row.get("episode_number") or 1) - 1
                except (TypeError, ValueError):
                    ep_index = 0
                row["guid"] = _line_item_guid(tv, fixed_line, ep_index)
                row["media_guid"] = ep_media_guid(ep_g, fixed_line)
                row["video_guid"] = ep_video_guid(ep_g, fixed_line)
                row["parent_guid"] = line_season
    return JSONResponse({"code": 0, "msg": "",
                         "data": clientmod.normalize_cards(rows, client)})
