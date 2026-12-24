"""前台优先闸门 + 事件循环 lag 观测（载入慢优化，2026-12-23）。

真机日志：后台任务（浏览探活/深翻预热/detail 预取/catalog 探测）
与前台请求抢同一事件循环+GIL，所有接口无差别 ~22s。本模块只做
计数与等待纪律，不认识业务：

- 中间件对前台请求（API/海报，排除 seg 分片流）note_start/end；
- 后台任务开工前 wait_idle()：前台在途或刚结束（quiet 窗口内）
  就让路，等待有上限防饿死，超时由调用方决定跳过还是照跑；
  等待者按到达序号分槽 jitter 放行（空闲/超时都不整批同刻涌出）；
- SWR 后台 leader 与起播短窗同样计入 busy：leader 任务可能在
  响应返回/客户端断开后继续算，起播解析只护短窗不护整段播放；
- loop lag 监控：周期 sleep 测实际间隔，超阈值记日志并留最近值，
  下次日志可直接定责「循环被同步段占满」。
"""
from __future__ import annotations

import asyncio
import time
from contextlib import contextmanager

try:
    from fnlog import get_logger
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("foreground")

_QUIET_S = 0.3            # 前台结束后仍让路的静默窗口（海报墙连发）
_LAG_INTERVAL_S = 1.0     # lag 采样周期
_LAG_WARN_MS = 200.0      # 超过记 warning（正常应 <50ms）

_inflight = 0
_last_end = 0.0
_peak_inflight = 0
_lag_task: asyncio.Task | None = None
_lag_loop = None
_last_lag_ms = 0.0
_max_lag_ms = 0.0
_lag_warns = 0
_lag_last_warn = 0.0
_lag_suppressed = 0
_LAG_WARN_MIN_INTERVAL_S = 10.0
# wait_idle 分批放行：等待者按到达序号落 8 个槽，空闲/超时后
# 按槽错开至多 7*20ms，避免十几个后台任务同刻一起打源站/循环。
_JITTER_SLOTS = 8
_JITTER_STEP_S = 0.02
_waiter_seq = 0
_wait_timeouts = 0
# SWR leader：在途计数（与前台请求分开记，busy 合并判定）。
_leader_inflight = 0
_leader_peak = 0
# 起播短窗：note_playback_start 后 _PLAYBACK_WINDOW_S 内算忙；
# 只护起播解析/竞速，不像 seg 流那样整段播放都占闸门。
_PLAYBACK_WINDOW_S = 5.0
_playback_until = 0.0
_playback_notes = 0


def note_start(kind: str = "foreground") -> None:
    """kind: foreground（中间件请求）/ swr（SWR leader）/ playback。"""
    if kind == "swr":
        note_swr_leader_start()
        return
    if kind == "playback":
        note_playback_start()
        return
    global _inflight, _peak_inflight
    _inflight += 1
    if _inflight > _peak_inflight:
        _peak_inflight = _inflight


def note_end(kind: str = "foreground") -> None:
    if kind == "swr":
        note_swr_leader_end()
        return
    if kind == "playback":
        return  # 起播是短窗到期自清，无配对 end
    global _inflight, _last_end
    _inflight = max(0, _inflight - 1)
    _last_end = time.monotonic()


def note_swr_leader_start() -> None:
    """SWR 后台刷新 leader 开工计数（item_routes 集成点见报告）。

    leader 在响应已返回后继续算列表，不计数时后台预取会与它
    抢循环/源站；计数后 wait_idle 一并让路，leader 结束自清。
    """
    global _leader_inflight, _leader_peak
    _leader_inflight += 1
    if _leader_inflight > _leader_peak:
        _leader_peak = _leader_inflight


def note_swr_leader_end() -> None:
    global _leader_inflight, _last_end
    _leader_inflight = max(0, _leader_inflight - 1)
    _last_end = time.monotonic()


@contextmanager
def swr_leader():
    """with foreground.swr_leader(): 包住 SWR leader 计算体。"""
    note_swr_leader_start()
    try:
        yield
    finally:
        note_swr_leader_end()


def leader_inflight() -> int:
    return _leader_inflight


def note_playback_start(window_s: float | None = None) -> None:
    """起播短时计数：起播解析/竞速窗口内后台让路。

    集成点（app.py/app_middleware，本次未改）：play/info、
    stream、preset/main.m3u8 首次命中时调用一次；seg 分片
    不要调用（整段播放占闸门会饿死后台）。窗口只延长不缩短。
    """
    global _playback_until, _playback_notes
    win = _PLAYBACK_WINDOW_S if window_s is None else max(0.0, window_s)
    _playback_until = max(_playback_until, time.monotonic() + win)
    _playback_notes += 1


def playback_active(now: float | None = None) -> bool:
    now = time.monotonic() if now is None else now
    return now < _playback_until


def inflight() -> int:
    """前台请求 + SWR leader 合计（日志 fg_inflight 口径）。"""
    return _inflight + _leader_inflight


def busy(now: float | None = None) -> bool:
    """前台/leader 在途、起播短窗内，或刚结束不久都算忙。"""
    if _inflight > 0 or _leader_inflight > 0:
        return True
    now = time.monotonic() if now is None else now
    if now < _playback_until:
        return True
    return _last_end > 0 and now - _last_end < _QUIET_S


async def wait_playback_idle(timeout: float = 5.0) -> bool:
    """只等起播短窗结束（next_ep 预取用：不与起播抢，其余照跑）。"""
    deadline = time.monotonic() + max(0.0, timeout)
    while playback_active():
        remain = deadline - time.monotonic()
        if remain <= 0:
            return False
        await asyncio.sleep(min(0.05, remain))
    return True


async def wait_idle(timeout: float = 10.0) -> bool:
    """等到前台空闲返回 True；超时返回 False（调用方决定跳过/照跑）。

    分批放行：真正等过的调用按到达序号落槽，空闲或超时后按槽
    错开至多 (_JITTER_SLOTS-1)*_JITTER_STEP_S 再返回，避免同批
    后台任务（预热/预取/探活）同刻一起涌出打源站。未等待的
    调用零延迟返回，不给空闲路径加税。错开期间前台复忙则
    继续等到 deadline；超时错开期间变空闲则按空闲返回 True。
    """
    global _waiter_seq, _wait_timeouts
    if not busy():
        return True
    _waiter_seq += 1
    stagger = ((_waiter_seq - 1) % _JITTER_SLOTS) * _JITTER_STEP_S
    deadline = time.monotonic() + max(0.0, timeout)
    release_at: float | None = None
    while True:
        now = time.monotonic()
        if not busy(now):
            if release_at is None:
                release_at = now + stagger
            if now >= release_at:
                return True
            await asyncio.sleep(min(0.02, release_at - now))
            continue
        release_at = None
        remain = deadline - now
        if remain <= 0:
            _wait_timeouts += 1
            if stagger > 0:
                await asyncio.sleep(stagger)
                if not busy():
                    return True
            return False
        await asyncio.sleep(min(0.05, remain))


def stats() -> dict:
    return {"inflight": _inflight, "peak_inflight": _peak_inflight,
            "leader_inflight": _leader_inflight,
            "leader_peak": _leader_peak,
            "playback_active": playback_active(),
            "playback_notes": _playback_notes,
            "waiters": _waiter_seq, "wait_timeouts": _wait_timeouts,
            "last_lag_ms": round(_last_lag_ms, 1),
            "max_lag_ms": round(_max_lag_ms, 1),
            "lag_warns": _lag_warns}


async def _lag_monitor() -> None:
    global _last_lag_ms, _max_lag_ms, _lag_warns
    global _lag_last_warn, _lag_suppressed
    loop = asyncio.get_running_loop()
    while True:
        t0 = loop.time()
        await asyncio.sleep(_LAG_INTERVAL_S)
        lag_ms = max(0.0, (loop.time() - t0 - _LAG_INTERVAL_S) * 1000.0)
        _last_lag_ms = lag_ms
        if lag_ms > _max_lag_ms:
            _max_lag_ms = lag_ms
        if lag_ms >= _LAG_WARN_MS:
            _lag_warns += 1
            # 限频：越卡日志越多会反噬循环；10s 至多一条，带抑制计数。
            now = time.monotonic()
            if now - _lag_last_warn >= _LAG_WARN_MIN_INTERVAL_S:
                _log.warning(
                    "loop lag %.0fms (inflight=%d suppressed=%d) "
                    "事件循环被同步段/后台占满",
                    lag_ms, _inflight, _lag_suppressed)
                _lag_last_warn = now
                _lag_suppressed = 0
            else:
                _lag_suppressed += 1


def ensure_lag_monitor() -> None:
    """在运行中的 loop 上起 lag 监控（幂等，换 loop 重起）。"""
    global _lag_task, _lag_loop
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    if _lag_task is not None and not _lag_task.done() \
            and _lag_loop is loop:
        return
    _lag_loop = loop
    _lag_task = loop.create_task(_lag_monitor(), name="loop-lag-monitor")


def _reset_for_test() -> None:
    global _inflight, _last_end, _peak_inflight
    global _last_lag_ms, _max_lag_ms, _lag_warns
    global _lag_last_warn, _lag_suppressed
    global _waiter_seq, _wait_timeouts, _leader_inflight, _leader_peak
    global _playback_until, _playback_notes
    _inflight = 0
    _last_end = 0.0
    _peak_inflight = 0
    _last_lag_ms = 0.0
    _max_lag_ms = 0.0
    _lag_warns = 0
    _lag_last_warn = 0.0
    _lag_suppressed = 0
    _waiter_seq = 0
    _wait_timeouts = 0
    _leader_inflight = 0
    _leader_peak = 0
    _playback_until = 0.0
    _playback_notes = 0
