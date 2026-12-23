"""前台优先闸门 + 事件循环 lag 观测（载入慢优化，2026-12-23）。

真机日志：后台任务（浏览探活/深翻预热/detail 预取/catalog 探测）
与前台请求抢同一事件循环+GIL，所有接口无差别 ~22s。本模块只做
计数与等待纪律，不认识业务：

- 中间件对前台请求（API/海报，排除 seg 分片流）note_start/end；
- 后台任务开工前 wait_idle()：前台在途或刚结束（quiet 窗口内）
  就让路，等待有上限防饿死，超时由调用方决定跳过还是照跑；
- loop lag 监控：周期 sleep 测实际间隔，超阈值记日志并留最近值，
  下次日志可直接定责「循环被同步段占满」。
"""
from __future__ import annotations

import asyncio
import time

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


def note_start() -> None:
    global _inflight, _peak_inflight
    _inflight += 1
    if _inflight > _peak_inflight:
        _peak_inflight = _inflight


def note_end() -> None:
    global _inflight, _last_end
    _inflight = max(0, _inflight - 1)
    _last_end = time.monotonic()


def inflight() -> int:
    return _inflight


def busy(now: float | None = None) -> bool:
    """前台在途，或刚结束不久（连发间隙）都算忙。"""
    if _inflight > 0:
        return True
    now = time.monotonic() if now is None else now
    return _last_end > 0 and now - _last_end < _QUIET_S


async def wait_idle(timeout: float = 10.0) -> bool:
    """等到前台空闲返回 True；超时返回 False（调用方决定跳过/照跑）。"""
    deadline = time.monotonic() + max(0.0, timeout)
    while busy():
        remain = deadline - time.monotonic()
        if remain <= 0:
            return False
        await asyncio.sleep(min(0.05, remain))
    return True


def stats() -> dict:
    return {"inflight": _inflight, "peak_inflight": _peak_inflight,
            "last_lag_ms": round(_last_lag_ms, 1),
            "max_lag_ms": round(_max_lag_ms, 1),
            "lag_warns": _lag_warns}


async def _lag_monitor() -> None:
    global _last_lag_ms, _max_lag_ms, _lag_warns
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
            _log.warning(
                "loop lag %.0fms (inflight=%d) 事件循环被同步段/后台占满",
                lag_ms, _inflight)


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
    _inflight = 0
    _last_end = 0.0
    _peak_inflight = 0
    _last_lag_ms = 0.0
    _max_lag_ms = 0.0
    _lag_warns = 0
