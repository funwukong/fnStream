"""浏览探活/竞速（阶段 3 从 app.py 拆出）。"""
from __future__ import annotations

import asyncio
import threading
import time

from fastapi import Request

import foreground as _fg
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


_BROWSE_PROBE_BUDGET = _AppProxy("_BROWSE_PROBE_BUDGET")
_BROWSE_PROBE_CONCURRENCY = _AppProxy("_BROWSE_PROBE_CONCURRENCY")
_BROWSE_PROBE_MAX_TITLES = _AppProxy("_BROWSE_PROBE_MAX_TITLES")
_BROWSE_PROBE_MAX_WORKERS = _AppProxy("_BROWSE_PROBE_MAX_WORKERS")
_BROWSE_PROBE_PER_LINE_TIMEOUT = _AppProxy("_BROWSE_PROBE_PER_LINE_TIMEOUT")
_BROWSE_PROBE_RATE_PER_MIN = _AppProxy("_BROWSE_PROBE_RATE_PER_MIN")
_BROWSE_PROBE_SEMS = _AppProxy("_BROWSE_PROBE_SEMS")
_BROWSE_PROBE_STARTS = _AppProxy("_BROWSE_PROBE_STARTS")
_BROWSE_PROBE_STATS = _AppProxy("_BROWSE_PROBE_STATS")
_BROWSE_PROBE_TASKS = _AppProxy("_BROWSE_PROBE_TASKS")
_DETACHED_WINDOW_TASKS = _AppProxy("_DETACHED_WINDOW_TASKS")
_LINE_BAD = _AppProxy("_LINE_BAD")
_RACE_CONCURRENCY = _AppProxy("_RACE_CONCURRENCY")
_SPEED_GOOD = _AppProxy("_SPEED_GOOD")
_episode_candidates = _AppProxy("_episode_candidates")
_get_playlist_cached = _AppProxy("_get_playlist_cached")
_line_bad_key = _AppProxy("_line_bad_key")
_line_is_bad = _AppProxy("_line_is_bad")
_line_speed = _AppProxy("_line_speed")
_managed_task = _AppProxy("_managed_task")
_mark_line_bad = _AppProxy("_mark_line_bad")
_parse_line_folder_guid = _AppProxy("_parse_line_folder_guid")
_probe_latency = _AppProxy("_probe_latency")
_race_candidates = _AppProxy("_race_candidates")
_remember_fast = _AppProxy("_remember_fast")
catalog = _AppProxy("catalog")
config = _AppProxy("config")
linepredict = _AppProxy("linepredict")
import re
store = _AppProxy("store")


# 直播库是实时入口。用户从影视库返回直播库时，之前超时后转后台的分类
# 翻页和浏览探活仍可能占用连接池/事件循环，表现为直播库首屏卡住几十秒。
# 直播请求期间设置前台优先标志，并取消这些可重建的后台任务；直播数据
# 本身走独立缓存，不需要等待影视库任务完成。
# 计数 _LIVE_BROWSE_ACTIVE 的唯一真源在 app 模块（int by-value 再导出
# 会与本模块副本脱节，测试直接写 appmod._LIVE_BROWSE_ACTIVE 须生效），
# 这里每次经 app 模块动态读写；任务集同样经 _AppProxy 取 app 上的
# 同一对象（_DETACHED_WINDOW_TASKS 由 app_middleware 定义、app 再导出，
# _BROWSE_PROBE_TASKS 在 app 定义）。
_LIVE_BROWSE_LOCK = threading.Lock()


def _live_browse_count() -> int:
    import app as _app
    try:
        return int(getattr(_app, "_LIVE_BROWSE_ACTIVE", 0) or 0)
    except (TypeError, ValueError):
        _log.debug("live browse count read failed", exc_info=True)
        return 0


def _set_live_browse_count(value: int) -> None:
    import app as _app
    _app._LIVE_BROWSE_ACTIVE = max(0, int(value))


def _cancel_tasks(tasks) -> None:
    for task in list(tasks):
        try:
            done = getattr(task, "done", None)
            if callable(done) and not done():
                task.cancel()
        except (AttributeError, RuntimeError, TypeError, ValueError):
            _log.debug("live browse cancel task failed", exc_info=True)


def _live_browse_enter() -> None:
    with _LIVE_BROWSE_LOCK:
        _set_live_browse_count(_live_browse_count() + 1)
    # 已经超时脱离的分类窗口不再对当前直播首屏有价值，立即取消。
    _cancel_tasks(_DETACHED_WINDOW_TASKS)
    # 浏览探活只用于影视线路预测，直播线路明确不需要。
    _cancel_tasks(_BROWSE_PROBE_TASKS)


def _live_browse_leave() -> None:
    with _LIVE_BROWSE_LOCK:
        _set_live_browse_count(_live_browse_count() - 1)


def _live_browse_is_active() -> bool:
    with _LIVE_BROWSE_LOCK:
        return _live_browse_count() > 0


# 全超时熔断：连续整批无一成功（真机 6/6 全超时连发）时降频冷却，
# 冷却指数退避 60s 起封顶 600s；任一批有成功即清零。探活是预测
# 锦上添花，源站/网络整体慢时继续烧预算只拖前台。
_CIRCUIT = {"fails": 0, "until": 0.0}


def _circuit_open(now: float | None = None) -> bool:
    now = time.monotonic() if now is None else now
    return now < _CIRCUIT["until"]


def _circuit_note(ok_count: int, total: int) -> None:
    if total <= 0:
        return
    if ok_count > 0:
        _CIRCUIT["fails"] = 0
        _CIRCUIT["until"] = 0.0
        return
    _CIRCUIT["fails"] += 1
    cooldown = min(600.0, 60.0 * (2 ** (_CIRCUIT["fails"] - 1)))
    _CIRCUIT["until"] = time.monotonic() + cooldown
    _log.info("browse probe circuit open %.0fs (consecutive all-fail %d)",
              cooldown, _CIRCUIT["fails"])


# 延迟重排队列（fix8）：前台忙/熔断/worker 满/建库中时不再
# 整批丢弃探活——og 去重合并进有界队列，延迟后自动重排；
# 尝试次数封顶防无限保留 request，超限才丢弃并计数。
_DEFER_MAX_OGS = 64
_DEFER_MAX_ATTEMPTS = 6
_DEFER_DELAY_S = 4.0
_DEFER_DELAY_CAP_S = 30.0
_deferred: dict[str, tuple[object, int]] = {}  # og -> (request, attempts)
_deferred_task: asyncio.Task | None = None
_deferred_loop = None


def _deferred_pending() -> int:
    return len(_deferred)


def _clear_deferred_for_test() -> None:
    global _deferred_task, _deferred_loop
    _deferred.clear()
    if _deferred_task is not None and not _deferred_task.done():
        try:
            _deferred_task.cancel()
        except RuntimeError:
            _log.debug("browse probe deferred clear on closed loop",
                       exc_info=True)
    _deferred_task = None
    _deferred_loop = None


def _defer_browse_probe(ogs, request, attempt: int = 0,
                        delay: float | None = None) -> int:
    """把一批 og 延迟重排（去重合并）。返回实际入队数。

    同 og 已在队列时保留较大 attempt 口径不重复入队；队列满
    时新 og 丢弃计数（有界防翻页连发把队列撑爆）。
    """
    global _deferred_task, _deferred_loop
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        _log.debug("browse probe defer without loop")
        return 0
    if _deferred_loop is not loop:
        # 换 loop（测试/重启）：旧队列的 request 已失效，丢弃。
        _deferred.clear()
        _deferred_task = None
        _deferred_loop = loop
    queued = 0
    for og in ogs or []:
        og = str(og or "")
        if not og:
            continue
        if og in _deferred:
            _req, _att = _deferred[og]
            _deferred[og] = (request, max(_att, attempt))
            continue
        if len(_deferred) >= _DEFER_MAX_OGS:
            _BROWSE_PROBE_STATS["deferred_dropped"] = \
                _BROWSE_PROBE_STATS.get("deferred_dropped", 0) + 1
            continue
        _deferred[og] = (request, attempt)
        queued += 1
    if queued:
        _BROWSE_PROBE_STATS["deferred"] = \
            _BROWSE_PROBE_STATS.get("deferred", 0) + queued
    if _deferred and (_deferred_task is None or _deferred_task.done()):
        wait = _DEFER_DELAY_S if delay is None else max(0.0, delay)
        wait = min(wait, _DEFER_DELAY_CAP_S)
        _deferred_task = loop.create_task(
            _deferred_flush(wait), name="browse-probe-deferred")
        _deferred_task.add_done_callback(_deferred_done)
    return queued


def _deferred_done(task: asyncio.Task) -> None:
    global _deferred_task
    if _deferred_task is task:
        _deferred_task = None
    # flush 期间 worker 再次 defer 的条目没有新定时器（当时
    # _deferred_task 还是本 flush），这里补起一轮防永久搁置。
    if _deferred and _deferred_task is None:
        try:
            loop = task.get_loop()
            if not loop.is_closed():
                _deferred_task = loop.create_task(
                    _deferred_flush(_DEFER_DELAY_S),
                    name="browse-probe-deferred")
                _deferred_task.add_done_callback(_deferred_done)
        except RuntimeError:
            _log.debug("browse probe deferred reschedule failed",
                       exc_info=True)
    try:
        exc = task.exception()
    except asyncio.CancelledError:
        return
    except (AttributeError, KeyError, TypeError, ValueError):
        return
    if exc is not None:
        _log.warning("browse probe deferred flush failed: %s",
                     type(exc).__name__)


async def _deferred_flush(delay: float) -> None:
    """延迟到期把队列 og 按 request 分组重排 worker。

    worker 仍可能因前台忙/熔断再次 defer（attempt+1，退避
    拉长）；attempt 超上限的 og 丢弃计数，不无限保留。
    """
    await asyncio.sleep(delay)
    items = list(_deferred.items())
    _deferred.clear()
    if not items or not _browse_probe_enabled():
        return
    by_request: dict[int, tuple[object, list[str], int]] = {}
    for og, (request, attempt) in items:
        if attempt >= _DEFER_MAX_ATTEMPTS:
            _BROWSE_PROBE_STATS["deferred_dropped"] = \
                _BROWSE_PROBE_STATS.get("deferred_dropped", 0) + 1
            continue
        slot = by_request.setdefault(id(request), (request, [], attempt))
        slot[1].append(og)
    for request, ogs, attempt in by_request.values():
        # 分批重排：一批至多 MAX_TITLES 部，与正常调度同口径，
        # 其余留队列下一轮（不丢弃）。
        batch, rest = ogs[:int(_BROWSE_PROBE_MAX_TITLES)], \
            ogs[int(_BROWSE_PROBE_MAX_TITLES):]
        if rest:
            _defer_browse_probe(rest, request, attempt=attempt,
                                delay=_DEFER_DELAY_S)
        if batch:
            _BROWSE_PROBE_STATS["deferred_requeued"] = \
                _BROWSE_PROBE_STATS.get("deferred_requeued", 0) + len(batch)
            await _browse_probe_worker(batch, request,
                                       _attempt=attempt + 1)


def _browse_probe_global_sem() -> asyncio.Semaphore:
    loop = asyncio.get_running_loop()
    sem = _BROWSE_PROBE_SEMS.get(id(loop))
    if sem is None:
        # 只保留当前 loop 一份，旧 loop 的信号量直接丢弃防泄漏
        _BROWSE_PROBE_SEMS.clear()
        sem = _BROWSE_PROBE_SEMS[id(loop)] = asyncio.Semaphore(
            _BROWSE_PROBE_CONCURRENCY)
    return sem


def _browse_probe_rate_ok(now: float) -> bool:
    """速率预算：近 60s 新起探活未超上限才放行（顺带清理过期戳）。"""
    cutoff = now - 60.0
    while _BROWSE_PROBE_STARTS and _BROWSE_PROBE_STARTS[0] < cutoff:
        _BROWSE_PROBE_STARTS.pop(0)
    return len(_BROWSE_PROBE_STARTS) < _BROWSE_PROBE_RATE_PER_MIN


def _browse_probe_stats() -> dict:
    return {**_BROWSE_PROBE_STATS,
            "deferred_pending": len(_deferred),
            "workers": len(_BROWSE_PROBE_TASKS),
            "starts_last_min": len(_BROWSE_PROBE_STARTS)}


def _browse_probe_enabled() -> bool:
    """浏览探活总开关：browse_probe（默认开）与 linepredict_enabled 均开才探。"""
    try:
        # read_many 免整份配置深拷贝（同步 CPU 移出热路径）
        browse_on, predict_on = config.read_many(
            "browse_probe", "linepredict_enabled", default=True)
        return bool(browse_on) and bool(predict_on)
    except Exception:
        _log.debug("_browse_probe_enabled failed", exc_info=True)
        return True


def _browse_probe_guids(rows) -> list[str]:
    """从已返回的列表行里取前 N 部可探活影片的标题 og。

    目录卡 guid 先还原回标题 og；不在 store 里的行（榜单未绑定片、本地库行、
    文件夹）直接跳过——没有线路索引可探。"""
    ogs: list[str] = []
    seen: set[str] = set()
    try:
        for row in rows or []:
            if not isinstance(row, dict):
                continue
            g = row.get("guid") or ""
            og = _parse_line_folder_guid(g) or g
            if not og or og in seen:
                continue
            brief = store.get_title_by_guid(og)
            if brief is None:
                continue
            if (brief.get("locator") or {}).get("kind") in ("zhibo", "dblib"):
                continue  # 直播/.db 单线无竞速收益，探活只抢同 host 带宽
            seen.add(og)
            ogs.append(og)
            if len(ogs) >= _BROWSE_PROBE_MAX_TITLES:
                break
    except Exception:
        _log.debug("_browse_probe_guids failed", exc_info=True)
    return ogs


async def _browse_probe_worker(ogs: list[str], request: Request,
                               _attempt: int = 0) -> None:
    """后台探活：对每部片第 0 集的前若干候选线做轻量探测，记最快线。

    只抓播放清单 / Range 首字节（_probe_latency，build_hls=False，不转码不转存）。
    总预算内完成多少记多少，超时即停；在途标记无论成败/超时/取消都清理。"""
    if _live_browse_is_active():
        return
    # 前台优先：列表/海报载入在途时探活让路；等不到空闲/
    # 熔断中不再整批丢弃，延迟重排（attempt 退避封顶），
    # 绝不与前台抢循环/连接，也不让探活预测永久缺席。
    if _circuit_open():
        _BROWSE_PROBE_STATS["skipped_circuit"] = \
            _BROWSE_PROBE_STATS.get("skipped_circuit", 0) + 1
        remain = max(0.0, _CIRCUIT["until"] - time.monotonic())
        _defer_browse_probe(ogs, request, attempt=_attempt,
                            delay=min(_DEFER_DELAY_CAP_S,
                                      max(_DEFER_DELAY_S, remain)))
        return
    if not await _fg.wait_idle(timeout=8.0):
        _BROWSE_PROBE_STATS["skipped_foreground"] = \
            _BROWSE_PROBE_STATS.get("skipped_foreground", 0) + 1
        _defer_browse_probe(
            ogs, request, attempt=_attempt,
            delay=min(_DEFER_DELAY_CAP_S,
                      _DEFER_DELAY_S * (2 ** min(_attempt, 3))))
        return
    try:
        max_lines = int(config.read("linepredict_max_lines",3) or 3)
    except (TypeError, ValueError):
        max_lines = 3
    max_lines = max(1, min(8, max_lines))
    jobs: list[tuple[str, list[dict]]] = []
    for og in ogs:
        key = linepredict.ep_key(og, 0)
        if linepredict.ready_or_reprobe(key):
            continue  # 已有够快预测，不重复探
        if not linepredict.try_mark_inflight(key):
            continue  # 同片已有在途探活，跳过
        try:
            picked = {"online_guid": og, "index": 0, "line": None,
                      "kind": "title"}
            # 修 bug「浏览探活探idj结果无人用」：idj/guoapp 不竞速、
            # 不走预测直出，探活结果写进 linepredict 也没人消费，
            # 却占串行 sidecar 拖慢真起播。浏览探活排除 idj 线
            # （guoapp 同走 kind=idj，play_from=guoapp:* 一并排除），
            # 释放 sidecar；同集还有 CMS 线时只探 CMS 线。
            cands = [c for c in _episode_candidates(picked)
                     if not c.get("zhibo") and not _line_is_bad(c)
                     and not c.get("idj")
                     and not str(c.get("play_from") or "").startswith(
                         "guoapp:")
                     and str(c.get("engine") or "") != "guoapp"]
            cands = cands[:max_lines]
        except Exception:
            linepredict.clear_inflight(key)
            _log.debug("_browse_probe_worker failed", exc_info=True)
            continue
        if not cands:
            linepredict.clear_inflight(key)
            continue
        jobs.append((key, cands))
    if not jobs:
        return
    # 全局信号量：所有 worker 合计 ≤3 路探活，播放优先（⑥）
    sem = _browse_probe_global_sem()

    async def _probe_one(key: str, cand: dict):
        async with sem:
            if _live_browse_is_active():
                return key, None, None
            if not _browse_probe_rate_ok(time.monotonic()):
                _BROWSE_PROBE_STATS["skipped_rate"] += 1
                return key, None, None
            _BROWSE_PROBE_STARTS.append(time.monotonic())
            _BROWSE_PROBE_STATS["probes"] += 1
            try:
                lat = await asyncio.wait_for(
                    _probe_latency(cand, request, build_hls=False),
                    timeout=_BROWSE_PROBE_PER_LINE_TIMEOUT)
            except Exception:
                _log.debug("_browse_probe_worker failed", exc_info=True)
                return key, None, None
            return key, cand.get("line"), lat

    tasks = [asyncio.ensure_future(_probe_one(key, cand))
             for key, cands in jobs for cand in cands]
    try:
        try:
            done, pending = await asyncio.wait(
                tasks, timeout=_BROWSE_PROBE_BUDGET)
        except asyncio.CancelledError:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        if pending:
            _log.info("browse probe budget exceeded: %d/%d probes cut off",
                      len(pending), len(tasks))
            for t in pending:
                t.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        best: dict[str, tuple[str, float]] = {}
        for t in done:
            try:
                if t.cancelled() or t.exception() is not None:
                    continue
                key, line, lat = t.result()
            except Exception:
                _log.debug("_browse_probe_worker failed", exc_info=True)
                continue
            if line and lat is not None:
                cur = best.get(key)
                if cur is None or lat < cur[1]:
                    best[key] = (line, lat)
        _circuit_note(len(best), len(tasks))
        for key, (line, lat) in best.items():
            linepredict.remember(key, line, lat)
    finally:
        for key, _cands in jobs:
            linepredict.clear_inflight(key)


def _browse_probe_task_done(task: asyncio.Task) -> None:
    """后台探活任务结束回调：从跟踪集合摘掉，并取回异常记日志（不留悬空 future）。"""
    _BROWSE_PROBE_TASKS.discard(task)
    try:
        exc = task.exception()
    except asyncio.CancelledError:
        return
    except (AttributeError, KeyError, TypeError, ValueError):
        return
    if exc is not None:
        _log.warning("browse probe failed: %s", type(exc).__name__)


def _schedule_browse_probe(rows, request) -> None:
    """浏览列表返回前调度后台探活：只创建任务、不等待，列表立即返回。

    调用点在各列表 handler 的 return 之前；开关关闭或无可探行时什么都不做。"""
    try:
        # 直播库打开时让路给首屏；直播条目本身也没有 CMS 线路预测价值。
        if _live_browse_is_active():
            _BROWSE_PROBE_STATS["skipped_workers"] += 1
            return
        if not _browse_probe_enabled():
            return
        ogs = _browse_probe_guids(rows)
        # 建库探测进行中错峰：catalog probe 已占满慢源连接时再叠
        # 浏览探活会把事件循环/源站一起拖卡（日志探活超时时段）。
        # 不再丢弃：延迟重排，建库结束后再探。
        if getattr(catalog, "_refreshing", False):
            _defer_browse_probe(ogs, request)
            return
        # 全局 worker 上限（⑥）：在途已满不叠加 worker 抢播放
        # 资源，改为延迟重排（去重合并，翻页连发不撑爆队列）。
        if len(_BROWSE_PROBE_TASKS) >= _BROWSE_PROBE_MAX_WORKERS:
            _BROWSE_PROBE_STATS["skipped_workers"] += 1
            _defer_browse_probe(ogs, request)
            return
        if not ogs:
            return
        _BROWSE_PROBE_STATS["scheduled"] += 1
        task = _managed_task(_browse_probe_worker(ogs, request),
                             name=f"browse-probe:{len(ogs)}")
        _BROWSE_PROBE_TASKS.add(task)
        task.add_done_callback(_browse_probe_task_done)
    except Exception:
        _log.debug("browse probe schedule failed", exc_info=True)
