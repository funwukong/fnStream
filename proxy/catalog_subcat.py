"""子分类（阶段 3 从 app.py 拆出）。"""
from __future__ import annotations

import asyncio
import json
import time

from fastapi import Request
from fastapi.responses import JSONResponse, Response

from fnlog import get_logger
from viewer_acl import CATALOG_LIB_GUIDS, CHART_LIB_GUIDS, HOT_LEGACY_GUID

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



_apply_marks = _AppProxy("_apply_marks")
_cat_folder_guid = _AppProxy("_cat_folder_guid")
_query_kind = _AppProxy("_query_kind")
_vod_directory_card = _AppProxy("_vod_directory_card")
catalog = _AppProxy("catalog")
catalog_cards = _AppProxy("catalog_cards")
catalogmod = _AppProxy("catalogmod")
chart_cache = _AppProxy("chart_cache")
chart_card = _AppProxy("chart_card")
clientmod = _AppProxy("clientmod")
config = _AppProxy("config")
inj = _AppProxy("inj")
poster_badge = _AppProxy("poster_badge")

def _should_online(q: str) -> bool:
    """只对"整词"触发在线搜索（形态判定见 _query_kind）。"""
    return _query_kind(q) == "full"


# ------------------------------------------------------------- 在线热门媒体库

def _brief_line_flags(brief):
    return poster_badge.brief_line_flags(brief)


def _format_speed_badge(kbps):
    return poster_badge.format_speed_badge(kbps)


def _brief_best_speed(brief):
    return poster_badge.brief_best_speed(brief)


def _poster_speed_badge_on():
    return poster_badge.poster_speed_badge_on(lambda k, d=None: config.read(k, d))


def _brief_speed_badge(brief):
    return poster_badge.brief_speed_badge(
        brief, lambda k, d=None: config.read(k, d))


def _line_speed_badge(line):
    return poster_badge.line_speed_badge(
        line, lambda k, d=None: config.read(k, d))


def _brief_poster_badged(brief):
    return poster_badge.brief_poster_badged(brief)


# 向注入层提供海报角标（网盘名 + 健康等级），使所有 search_item 路径统一生效
try:
    inj.set_badge_provider(lambda b: _brief_line_flags(b)[:2])
except AttributeError:  # 旧注入层无此注册口时跳过角标
    pass


# ---- 海报速度角标（解冻第 5 项）----
# 落点：拼进 remarks → 标题后缀，不新增卡片字段、不动图片水印。
#   * 图片水印（posterbadge.badge）需要 Pillow，而 Pillow 不在项目依赖里，
#     NAS 上 available() 恒为 False，烧进图里真机上看不到；
#   * 新字段（如 speed_badge）会被 TV 严格端 normalize_card 按
#     TV_CARD_KEEP 白名单剥掉；加进白名单等于把未知字段喂给 TV 的
#     Flutter fromJson（正是白名单要防的整页失败）；且各端 UI 只渲染
#     已知字段，未知字段即使透传也不会显示。
#   * remarks 早已拼进 title（" ·{remarks}"），title 在白名单内、各端
#     都渲染；remarks 本身在详情/info 对象里经 normalize_detail
#     （不裁剪）直通 TV。故角标只追加在标题后缀里，TV 端零新增字段。
# 取值：只用已有实测值——_LINE_SPEED 里的指数滑动平均吞吐（KB/s，
# 按线路名记，1 小时过期，由 _line_speed 把关）。linepredict 记忆的
# 是首字节延迟（秒）不是吞吐，没有 KB/s 值可标，不单独作为角标值来源；
# 其记忆的线若另有 _LINE_SPEED 实测值，已包含在取最大值候选中。
# 角标路径只读内存表，不发任何网络请求、不引入新锁/新竞态。
# 向注入层提供速度角标文本，使 search_item 的标题后缀统一生效。
try:
    inj.set_speed_badge_provider(lambda b: _brief_speed_badge(b))
except AttributeError:  # 旧注入层无此注册口时跳过角标
    pass


def _chart_rows_all(body, cat):
    return catalog_cards.chart_rows_all(
        body, cat, chart_cache=chart_cache, chart_card=chart_card,
        apply_marks=_apply_marks, chart_lib_guids=CHART_LIB_GUIDS,
        hot_legacy_guid=HOT_LEGACY_GUID)


def _catalog_card(brief, cat):
    return catalog_cards.catalog_card(
        brief, cat, speed_badge=_brief_speed_badge,
        vod_directory_card=_vod_directory_card)


def _catalog_filter(rows, body):
    return catalog_cards.catalog_filter(rows, body, apply_marks=_apply_marks)


def _page_args(body, total):
    return catalog_cards.page_args(body, total)


def _catalog_subcat_empty(cat: str, genre: str, mdb_cat: str = "") -> dict:
    return {"code": 0, "msg": "", "data": {
        "mdb_name": f"{catalogmod.catalog_title(cat)} · {genre}",
        "mdb_category": mdb_cat or catalogmod.catalog_mdb(cat),
        "top_dir": "", "dir": _cat_folder_guid(cat, genre),
        "total": 0, "list": [], "jump_list": None}}


async def _catalog_subcat_list(cat: str, genre: str, body: dict, client,
                               request: Request) -> JSONResponse:
    """二级分类海报墙（v1.2.30 已整体下线）：一律返回同构空墙。

    二级卡从全部分类移除；旧 guid 仍命中本路由，返回 total=0 的空墙，
    客户端显示“暂无内容”，不抛错、不回落官方后端。
    """
    return JSONResponse(_catalog_subcat_empty(cat, genre))


def _catalog_subcat_detail(cat: str, genre: str, client) -> JSONResponse | None:
    """二级分类文件夹的详情骨架（v1.2.30 下线后的旧 guid 兜底）。

    卡片已全部移除，但用户本地可能还留着旧 guid 的入口/缓存：这里仍返回
    Directory 骨架，让旧入口打开是空文件夹而不是报错。
    """
    lib_guid = CATALOG_LIB_GUIDS.get(cat)
    if not lib_guid:
        return None
    # 二级卡已下线：posters 只是旧目录空壳的装饰，失败就留空，不再吞宽。
    try:
        posters = [inj._poster(p) for p in
                   catalog.cached_page_posters(
                       f"{cat}{catalogmod.SUBCAT_SEP}{genre}", 8) if p]
    except (AttributeError, KeyError, TypeError, ValueError):
        _log.debug("_catalog_subcat_detail posters failed", exc_info=True)
        posters = []
    row = inj._base_item(
        guid=_cat_folder_guid(cat, genre), type="Directory", title=genre,
        poster=posters[0] if posters else "",
        ancestor_guid=lib_guid,
        ancestor_name=catalogmod.catalog_title(cat),
        ancestor_category=catalogmod.catalog_mdb(cat),
        can_play=0, play_item_guid="", play_error="", status="1",
        path="", file_name="", video_guid="", runtime=0, season_number=0)
    row["posters"] = posters
    row["overview"] = ""
    return JSONResponse({"code": 0, "msg": "", "data":
                         clientmod.normalize_detail(row, client)})


async def _json_from_upstream(upstream: Response) -> dict | None:
    try:
        data = json.loads(upstream.body)
        return data if isinstance(data, dict) else None
    except (ValueError, TypeError, AttributeError):
        _log.debug("_json_from_upstream failed", exc_info=True)
        return None


# 全局类型/地区/筛选字典（/v/api/v1/tag/*）：飞牛前端的类型/地区按钮文案
# 直接取自这些字典。原 guard 分支只在加固启用时向字典追加加固项，其余一律
# 上游透传；guard 已移除（2026-11-12 上游同步），三条路由只剩透传，但路由
# 本身不能删——删了前端拿不到字典。
