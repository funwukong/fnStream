"""榜单绑定（阶段 3 从 app.py 拆出）。"""
from __future__ import annotations

import asyncio
import json
import os
import re
import time

from fastapi import Request

from fnlog import get_logger
from viewer_acl import CHART_LIB_GUIDS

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



_CHART_FAILED_MAX = _AppProxy("_CHART_FAILED_MAX")
_CHART_FAILED_TS = _AppProxy("_CHART_FAILED_TS")
_CHART_FAILED_TTL = _AppProxy("_CHART_FAILED_TTL")
_CHART_RESOLVED_MAX = _AppProxy("_CHART_RESOLVED_MAX")
_PENDING_MEDIA_CHART = _AppProxy("_PENDING_MEDIA_CHART")
_aggregate_briefs = _AppProxy("_aggregate_briefs")
_bounded_put = _AppProxy("_bounded_put")
_chart_resolved = _AppProxy("_chart_resolved")
_chart_resolving = _AppProxy("_chart_resolving")
_monotonic = _AppProxy("_monotonic")
_norm_title = _AppProxy("_norm_title")
_vod_directory_card = _AppProxy("_vod_directory_card")
catalog = _AppProxy("catalog")
chart_cache = _AppProxy("chart_cache")
chartbind = _AppProxy("chartbind")
chartmod = _AppProxy("chartmod")
config = _AppProxy("config")
import httpx
inj = _AppProxy("inj")
media_guid = _AppProxy("media_guid")
store = _AppProxy("store")
video_guid = _AppProxy("video_guid")

def chart_card(item: dict) -> dict:
    """榜单条目 → 媒体库卡片（不解析播放；点击详情时才搜源）。"""
    cat = item["cat"]
    typ = "Movie" if cat == "movie" else "TV"
    year = item.get("year") or ""
    rating = item.get("rating") or 0
    tags = item.get("tags") or []
    overview = item.get("desc") or ("、".join(tags) if tags else "")
    title = item["title"]
    guid = item["guid"]
    row = {
        "guid": guid,
        # TV/盒子端(Flutter)列表模型要求 video_guid/path/runtime，缺失会整库“加载失败”；
        # 手机端较宽松。video_guid 与播放/详情接口用的 video_guid(guid) 保持一致。
        "video_guid": video_guid(guid),
        "path": "",
        "runtime": 0,
        "lan": "zh-CN",
        "imdb_id": "",
        "trim_id": "",
        "tv_title": "",
        "parent_guid": "",
        "parent_title": "",
        "title": title,
        "type": typ,
        "genres": tags[:3],
        "poster": inj._poster(item.get("cover")),
        "poster_width": 0,
        "poster_height": 0,
        "is_favorite": 0,
        "watched": 0,
        "watched_ts": 0,
        "vote_average": str(rating) if rating else "0",
        "media_stream": {"resolutions": None, "audio_type": None, "color_range_type": None},
        "release_date": year,
        "season_number": 0,
        "episode_number": 0,
        "air_date": year,
        "number_of_seasons": 1 if typ == "TV" else 0,
        "number_of_episodes": 0,
        "local_number_of_seasons": 0,
        "local_number_of_episodes": 0,
        # 未解析前乐观标记可播，保证卡片有播放入口；解析失败时详情页会提示暂无片源
        "can_play": 1,
        "status": "豆瓣热榜",
        "overview": overview[:500],
        "ancestor_guid": CHART_LIB_GUIDS[cat],
        "ancestor_name": chartmod.chart_cat_title(cat),
        "ancestor_category": chartmod.chart_cat_mdb(cat),
        "ts": 0,
        "duration": 0,
        "single_child_guid": "",
        "file_name": "",
    }
    return _vod_directory_card(row)


def prewarm_persist_mode() -> bool:
    """预热方式开关：
    True  = 方案B 持久化（绑定结果落盘，重启直接恢复，少重新搜源）；
    False = 方案A 实时（重启后启动任务现场 resolve，默认）。"""
    return str(config.read("prewarm_mode","realtime")) == "persist"


def _persist_chart_binding(guid: str, bound: dict) -> None:
    """方案B：把榜单绑定结果落盘（仅持久化模式）。失败静默，不影响播放。

    落盘的绑定只作起播种子（让起播更快找到候选线），不绕过竞速：恢复后起播
    仍走 _ensure_playable → _race_fastest 竞速流程。
    """
    try:
        if _AppProxy("prewarm_persist_mode")() and guid and bound:
            chartbind.bind_store.remember(guid, bound)
    except Exception:
        _log.debug("_persist_chart_binding failed: guid=%s", guid, exc_info=True)
        pass


def _restore_chart_bindings() -> int:
    """方案B：启动时从磁盘恢复榜单绑定到 store（返回恢复条数）。

    只恢复新鲜绑定（chartbind.get() 对过期返回 None）；失效片由后台预热
    重新 resolve 刷新，不再把过期绑定当作起播种子恢复进内存。
    """
    try:
        if not _AppProxy("prewarm_persist_mode")():
            return 0
        restored = 0
        for cat, _t, _g in chartmod.CHART_CATEGORIES:
            for it in chart_cache.items(cat):
                guid = it.get("guid")
                if not guid or store.get_title_by_guid(guid):
                    continue
                brief = chartbind.bind_store.get(guid)
                if not brief:
                    continue
                if not _chart_binding_matches(guid, brief):
                    chartbind.bind_store.forget(guid)
                    continue
                b = dict(brief)
                b["guid"] = guid  # 确保挂到榜单卡片 guid
                try:
                    store.remember_merged([b])
                    restored += 1
                except Exception:
                    _log.debug("_restore_chart_bindings failed", exc_info=True)
                    pass
        return restored
    except Exception:
        _log.debug("_restore_chart_bindings failed", exc_info=True)
        return 0


_CHART_VARIANT_SUFFIX_RE = re.compile(
    r"^(?:(?:普通话|国语|粤语|英语|日语|韩语|中字|中英双字|中文字幕|"
    r"hd|高清|超清|蓝光|完整版|未删减|正片)+)$", re.I)


def _chart_title_rank(item: dict, brief: dict) -> int:
    """榜单→资源站片名相关度：完整同名最优先，其次仅允许语言/清晰度后缀。
    不能沿用任意包含匹配，否则《突如其来》会错绑《突如其来的假期》。（上游原样）"""
    want = _norm_title(item.get("title", ""))
    name = _norm_title(brief.get("title", ""))
    if not want or not name:
        return 99
    want_year = str(item.get("year") or "")
    brief_year = str(brief.get("year") or "")
    if want_year and brief_year and want_year != brief_year:
        return 99
    if name == want:
        return 0
    if name.startswith(want):
        suffix = name[len(want):]
        if suffix and _CHART_VARIANT_SUFFIX_RE.fullmatch(suffix):
            return 1
    tokens = [_norm_title(t) for t in re.split(r"[\s]+", item.get("title", ""))
              if _norm_title(t)]
    if len(tokens) > 1 and all(tok in name for tok in tokens):
        return 2
    return 99


def _chart_binding_matches(guid: str, brief: dict | None) -> bool:
    item = chart_cache.get_guid(guid)
    return bool(item and brief and _chart_title_rank(item, brief) < 99)


def start_resolve_chart(guid: str) -> asyncio.Future | None:
    """启动榜单 guid 的后台解析（单飞），立即返回在途 Future；不阻塞当前请求。"""
    existing = store.get_title_by_guid(guid)
    if existing:
        return None
    if _monotonic() - _CHART_FAILED_TS.get(guid, 0) < _CHART_FAILED_TTL:
        return None
    fut = _chart_resolving.get(guid)
    if fut is not None:
        return fut
    try:
        fut = asyncio.get_running_loop().create_future()
    except RuntimeError:
        # 无事件循环上下文（同步调用方/线程池）：本函数只应服务于异步链路，
        # 静默放弃后台解析，返回 None 让调用方走同步回退路径。
        _log.debug("start_resolve_chart: no running loop, skip background resolve")
        return None
    _chart_resolving[guid] = fut

    async def work():
        try:
            item = chart_cache.get_guid(guid)
            if not item:
                fut.set_result(None)
                return
            briefs = await asyncio.wait_for(
                _aggregate_briefs(item["title"], 12, include_t4=False), timeout=25)
            # 相关性：归一化片名必须包含完整榜单片名（分词全部命中），否则视为无源
            want = _norm_title(item["title"])
            want_tokens = [_norm_title(t) for t in re.split(r"[\s]+", item["title"]) if _norm_title(t)]
            best = None
            for b in briefs:
                n = _norm_title(b.get("title", ""))
                if n and (want in n or (len(want_tokens) > 1
                                        and all(tok in n for tok in want_tokens))):
                    best = b
                    break
            if best is None and briefs:
                # 宽松兜底：取线路最多者（片名归一后高度重叠）
                best = briefs[0]
            if best is not None:
                # 关键：把可播放 brief 的身份换成 chart guid，使播放链挂到榜单卡片
                bound = dict(best)
                bound["guid"] = guid
                bound["chart"] = {"title": item["title"], "cat": item["cat"],
                                  "cover": item.get("cover", ""),
                                  "rating": item.get("rating", 0)}
                _bounded_put(_chart_resolved, guid, bound, _CHART_RESOLVED_MAX)
                store.remember_merged([bound])
                _AppProxy("_persist_chart_binding")(guid, bound)
                _PENDING_MEDIA_CHART.pop(media_guid(guid), None)
                _CHART_FAILED_TS.pop(guid, None)
            else:
                _bounded_put(_CHART_FAILED_TS, guid, _monotonic(), _CHART_FAILED_MAX)
            fut.set_result(best)
        except Exception:
            _log.debug("work failed", exc_info=True)
            fut.set_result(None)
        finally:
            _chart_resolving.pop(guid, None)

    asyncio.create_task(work())
    return fut


async def resolve_chart(guid: str) -> dict | None:
    """用榜单片名去 CMS 聚合搜索，把最匹配的可播放 brief 挂到该 chart guid。

    单 flight；命中后在内存和 store 都登记，之后整条 season/episode/play 链复用。
    """
    existing = store.get_title_by_guid(guid)
    if existing:
        return existing
    fut = start_resolve_chart(guid)
    if fut is None:
        return store.get_title_by_guid(guid)
    return await fut


# ------------------------------------------------- 二级目录冷片按需绑定（上游 bf16a3b + 447b452）
# 资源站常见的“片名+年份/语言版本”后缀，如《美人余2026》《璀璨之城粤语》。
# 仅允许短的年份或语言/清晰度词，避免《突如其来》误匹配《突如其来的假期》。
_FOLDER_VARIANT_SUFFIX_RE = re.compile(
    r"^(?:(?:19|20)\d{2}|普通话|国语|粤语|英语|日语|韩语|中字|中英双字|"
    r"中文字幕|hd|高清|超清|蓝光|完整版|未删减|正片|版)+$", re.I)


def _folder_title_rank(title: str, want_year: str, brief: dict) -> int:
    """二级目录绑定的片名相关度：完全同名优先，其次语言/年份后缀，拒绝包含误绑。"""
    want = _norm_title(title)
    name = _norm_title(brief.get("title", ""))
    if not want or not name:
        return 99
    brief_year = str(brief.get("year") or "")
    if want_year and brief_year and want_year != brief_year:
        return 99
    if name == want:
        return 0
    if name.startswith(want):
        suffix = name[len(want):]
        if suffix and _FOLDER_VARIANT_SUFFIX_RE.fullmatch(suffix):
            return 1
    return 99


def _pick_folder_brief(title: str, want_year: str, briefs: list[dict]) -> dict | None:
    ranked = sorted(((_folder_title_rank(title, want_year, b), i, b)
                     for i, b in enumerate(briefs)), key=lambda x: (x[0], x[1]))
    return ranked[0][2] if ranked and ranked[0][0] < 99 else None


# 二级目录绑定等待策略（上游 bf16a3b 原样：总等待窗口 8s；快源未命中即在
# 同一请求内继续全源搜索直到命中或耗尽预算，后台兜底继续）。
# fork 适配：等待预算做成配置项 folder_bind_wait（默认 8.0 秒，夹取 [0, 25]，
# 0 = 本次请求不等待、只后台绑定），实时读取、改后即时生效；上游 beta.2 把
# 窗口放宽到 25s 的改动不采纳（用户定：默认仍为 8.0）。
# _FOLDER_BIND_WAIT 保留为默认值常量；其余常量与上游一致。
_FOLDER_BIND_WAIT = 8.0
# 海量库首翻（分类深翻）的等待上限（秒）。首翻要顺序跨源抓页，慢源多时
# 10~20s；电脑浏览器（网页端）的网关等不到就把整页显示成“网络异常，请检查后重试”，
# 而 TV/App 有更长的加载态并会自行重试，所以同一后端只有网页端报错。
# 给首屏一个有界等待：超时先回同构空墙（code=0、list=[]），翻页任务继续在后台跑，
# 用户刷新/滚动第二次就命中缓存。取值 6s：够慢源出一页，也不至于让网关先超时。
_CATALOG_WINDOW_WAIT = 6.0
_FOLDER_FAST_SOFT = 2.0
# 快源搜索的硬超时（wait_for 上限）：并发争用时快源可能 1.5s+ 才返回，给 4s 防止
# 本来能命中的搜索被短超时截断。正常情况下提前返回参数会让它在 ~0.5s 就收手。
_FOLDER_FAST_HARD = 4.0
# 二级目录快源搜索的提前返回参数：最快 CMS 源 ~0.46s 即返回 20 条，达到首屏量
# （15 条）且过 0.4s 最小等待就提前收手；不满足时继续等满软超时，不会因早退而漏片。
_FOLDER_EARLY_WAIT = 0.4
_FOLDER_EARLY_RESULTS = 15


def _folder_bind_wait() -> float:
    """二级目录绑定等待预算（秒）：读配置 folder_bind_wait，夹取 [0, 25]。

    配置缺失/非法时回落默认 8.0；0 表示本次请求不等待、只后台绑定。
    """
    try:
        v = float(config.read("folder_bind_wait",_FOLDER_BIND_WAIT))
    except (TypeError, ValueError):
        return _FOLDER_BIND_WAIT
    return max(0.0, min(25.0, v))


# 二级目录按需搜索绑定的在途去重（guid -> Future），避免同片并发重复全网搜索
_FOLDER_BIND_FUT: dict[str, asyncio.Future] = {}


def _folder_title_hint(guid: str) -> str:
    """零网络获取某 guid 的片名：chart 缓存 → catalog 内存反查 → store。"""
    item = chart_cache.get_guid(guid)
    if item and item.get("title"):
        return item["title"]
    cb = catalog.find_brief_by_guid(guid)
    if cb and cb.get("title"):
        return cb["title"]
    b = store.get_title_by_guid(guid)
    return (b or {}).get("title", "")


# 二级目录快源未命中后的全源兜底在途去重（guid）
_FOLDER_FULL_FB: set[str] = set()


def _schedule_folder_full_fallback(guid: str, title: str, want_year: str) -> None:
    """快源未命中时后台跑一次全源搜索并挂到该 guid，不阻塞当前请求。"""
    if guid in _FOLDER_FULL_FB or store.get_title_by_guid(guid):
        return
    _FOLDER_FULL_FB.add(guid)

    async def _job():
        try:
            briefs = await asyncio.wait_for(
                _aggregate_briefs(title, 12), timeout=25)
            pick = _pick_folder_brief(title, want_year, briefs)
            if pick is not None:
                bound = dict(pick)
                bound["guid"] = guid
                store.remember_merged([bound])
        except (TimeoutError, httpx.HTTPError, OSError, ValueError,
                TypeError, KeyError, AttributeError, IndexError):
            _log.debug("_schedule_folder_full_fallback failed", exc_info=True)
            pass
        finally:
            _FOLDER_FULL_FB.discard(guid)

    asyncio.create_task(_job())


def _start_folder_bind(guid: str) -> asyncio.Future:
    """启动（或复用）某 guid 的二级目录绑定单飞任务，返回其 Future。

    fork 适配（与上游的差异）：
    - 上游命中后调 schedule_prewarm_title(guid, 0)：fork 无此函数，跳过——
      列表返回后的后台探活由解冻第 4 项 browse_probe 负责（只写
      linepredict.remember），绑定预热与探活互补，不重复造轮子。
    - 上游 _aggregate_briefs 用 soft_timeout 参数名、_CHART_BIND_MAXN 常量：
      fork 用 timeout 参数名、沿用 start_resolve_chart 的字面量 12。
    - 等待预算读配置 _folder_bind_wait()（默认 8.0），而非模块常量。
    """
    existing = store.get_title_by_guid(guid)
    if existing:
        try:
            f = asyncio.get_running_loop().create_future()
            f.set_result(existing)
            return f
        except RuntimeError:
            # 无事件循环上下文：已绑定时直接返回 None，调用方会再查一次 store。
            _log.debug("_start_folder_bind: no running loop, bound title exists")
            return None
    fut = _FOLDER_BIND_FUT.get(guid)
    if fut is not None:
        return fut
    try:
        fut = asyncio.get_running_loop().create_future()
    except RuntimeError:
        # 无事件循环上下文（同步调用方/线程池）：放弃后台绑定。
        _log.debug("_start_folder_bind: no running loop, skip background bind")
        return None
    _FOLDER_BIND_FUT[guid] = fut

    async def _work():
        _deadline = time.monotonic() + _folder_bind_wait()
        try:
            title = _folder_title_hint(guid)
            if not title:
                return
            briefs = await asyncio.wait_for(
                _aggregate_briefs(title, 12, fast_only=True,
                                  timeout=_FOLDER_FAST_SOFT, include_t4=False,
                                  # 二级目录交互入口：最快源(lzi ~0.46s)给够首屏量即提前
                                  # 返回；同时给足硬超时（覆盖并发争用下的慢返回），
                                  # 避免本来能命中的快源搜索被短超时截断而返回空。
                                  early_min_wait=_FOLDER_EARLY_WAIT,
                                  early_min_results=_FOLDER_EARLY_RESULTS),
                timeout=_FOLDER_FAST_HARD)
            want_year = str((chart_cache.get_guid(guid) or {}).get("year") or
                            (catalog.find_brief_by_guid(guid) or {}).get("year") or "")
            # 复用榜单匹配规则：允许国语/粤语等语言后缀，拒绝任意包含误绑。
            pick = _pick_folder_brief(title, want_year, briefs)
            # 快源未命中：在总预算的剩余窗口内立即补一次全源（含慢源），充分等待其返回，
            # 避免短窗口提前放弃导致客户端先渲染“无数据”再自动重拉。超时才交给后台兜底。
            if pick is None:
                _left = _deadline - time.monotonic()
                if _left > 0.3:
                    try:
                        full = await asyncio.wait_for(
                            _aggregate_briefs(title, 12, timeout=_left),
                            timeout=_left)
                        pick = _pick_folder_brief(title, want_year, full)
                    except (TimeoutError, httpx.HTTPError, OSError,
                            ValueError, TypeError, KeyError, AttributeError,
                            IndexError):
                        _log.debug("_start_folder_bind full search failed",
                                   exc_info=True)
                        pick = None
            if pick is not None:
                bound = dict(pick)
                bound["guid"] = guid
                store.remember_merged([bound])
                if not fut.done():
                    fut.set_result(bound)
            else:
                # 实时预算耗尽仍无：后台静默跑全源（含慢源），命中后落库，
                # 用户重进/客户端自动重拉即有，去重避免压源站。
                _AppProxy("_schedule_folder_full_fallback")(guid, title, want_year)
        except (TimeoutError, httpx.HTTPError, OSError, ValueError,
                TypeError, KeyError, AttributeError, IndexError):
            _log.debug("_start_folder_bind failed", exc_info=True)
            pass
        finally:
            _FOLDER_BIND_FUT.pop(guid, None)
            if not fut.done():
                fut.set_result(None)

    asyncio.create_task(_work())
    return fut


def prefetch_folder_binding(guid: str) -> None:
    """非阻塞预绑定：folder 详情请求时提前触发，利用详情→列表的时间窗完成搜索。

    已绑定/已在途则直接复用，不重复扇出；调用方无需 await。
    """
    try:
        if store.get_title_by_guid(guid):
            return
        _AppProxy("_start_folder_bind")(guid)
    except (RuntimeError, TypeError, ValueError, KeyError, AttributeError):
        _log.debug("prefetch_folder_binding failed", exc_info=True)
        pass


async def ensure_folder_bound(guid: str) -> dict | None:
    """二级线路墙按需绑定：保证该 guid 在 store 有可播放线路。

    已绑定直接返回；否则按片名快速全网搜索（快源软超时，与二级目录等待窗口匹配），
    命中后把结果身份换成该 guid 落库。单飞去重，第二次进入复用在途/已落库结果。
    仅用同名同年匹配，绝不放宽到错片。等待预算读配置 folder_bind_wait
    （0 = 不等待、只后台绑定）。
    """
    existing = store.get_title_by_guid(guid)
    if existing:
        return existing
    fut = _AppProxy("_start_folder_bind")(guid)
    wait = _folder_bind_wait()
    if wait > 0:
        try:
            await asyncio.wait_for(asyncio.shield(fut), timeout=wait)
        except asyncio.TimeoutError:
            # 预算耗尽是预期路径：后台绑定继续跑，用户重进/重试即有。
            pass
    return store.get_title_by_guid(guid)
