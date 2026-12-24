#!/usr/bin/env python3
"""后台 detail 预取门控（缓存预取主线，2026-12-21）。

独立库首屏/热门榜条目常只有占位集（idj/drpy）或单集（CMS 分类页
vod_play_url 不全），点开详情才现拉选集。本模块只管调度纪律，
不认识任何源协议：调用方给 (key, coro_factory) 列表，这里负责

- 全局并发门：同时最多 _CONCURRENCY 个 detail 在飞（默认 2，
  FNM_DETAIL_PREFETCH_CONCURRENCY 夹 1..4），不与前台抢 sidecar/
  连接池；队列有界，超限直接丢弃（预取可迟到，下次打开再排）。
- 前台优先：note_foreground() 后 _FOREGROUND_PAUSE 秒内新任务先
  等待再执行（首屏渲染/详情打开优先），等待有上限不无限挂。
- 失败退避不永久标记：失败按 5/15/45/120s（封顶 300s）退避，
  到期可再试；成功记 done_until（30 分钟内不重复补同一条）。
  退避/done 只在内存，重启清零——detail 本身已落 store，不靠它。
- 开关：FNM_DETAIL_PREFETCH=0 全关；config 键
  detail_prefetch_enabled / hot_detail_prefetch_enabled /
  next_episode_prefetch_enabled（默认开，管理页后续可接）。

统计 info() 给管理/诊断：scheduled/completed/failed/skipped_*
与平均耗时，预取命中率 = completed/scheduled 可直接算。
"""
from __future__ import annotations

import asyncio
import os
import time
from collections import OrderedDict

try:
    from fnlog import get_logger
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("detail_prefetch")

_FOREGROUND_PAUSE = 2.0       # 前台活动后后台 detail 让路秒数
_FOREGROUND_WAIT_MAX = 10.0   # 让路等待上限，防前台连打把预取饿死
_QUEUE_MAX = 64               # 在飞+排队上限，超限丢弃新任务
_BATCH_MAX = 24               # 单批最多排多少条（首屏一窗足够）
_DONE_TTL = 1800.0            # 成功后 30 分钟不重复补
_BACKOFF = (5.0, 15.0, 45.0, 120.0)
_BACKOFF_CAP = 300.0
_REGISTRY_MAX = 4000

_foreground_until = 0.0
_sem: asyncio.Semaphore | None = None
_sem_loop = None
_tasks: set = set()
# key -> {"fails": int, "next_try": float, "done_until": float}
_registry: "OrderedDict[str, dict]" = OrderedDict()
_inflight: set[str] = set()
_stats = {"scheduled": 0, "completed": 0, "failed": 0,
          "skipped_done": 0, "skipped_backoff": 0, "skipped_full": 0,
          "skipped_disabled": 0, "total_ms": 0.0}


def _env_off(name: str) -> bool:
    return (os.environ.get(name, "") or "").strip().lower() in (
        "0", "false", "off", "no")


def _config_on(key: str) -> bool:
    try:
        from config import config as _cfg
        return bool(_cfg.read(key, True))
    except (ImportError, AttributeError, TypeError, ValueError):
        _log.debug("detail prefetch config read failed", exc_info=True)
        return True


def enabled(kind: str = "detail") -> bool:
    """kind: detail（首屏补）/ hot（热门预热）/ next_ep（下一集）。"""
    if _env_off("FNM_DETAIL_PREFETCH"):
        return False
    if kind == "hot" and _env_off("FNM_HOT_DETAIL_PREFETCH"):
        return False
    if kind == "next_ep" and _env_off("FNM_NEXT_EP_PREFETCH"):
        return False
    key = {"detail": "detail_prefetch_enabled",
           "hot": "hot_detail_prefetch_enabled",
           "next_ep": "next_episode_prefetch_enabled"}.get(
               kind, "detail_prefetch_enabled")
    return _config_on(key)


def note_foreground() -> None:
    """前台打开目录/详情/播放时调用：后台 detail 短暂让路。"""
    global _foreground_until
    _foreground_until = time.monotonic() + _FOREGROUND_PAUSE


def _gate() -> asyncio.Semaphore:
    global _sem, _sem_loop
    loop = asyncio.get_running_loop()
    if _sem is None or _sem_loop is not loop:
        try:
            n = int(os.environ.get(
                "FNM_DETAIL_PREFETCH_CONCURRENCY", "2"))
        except ValueError:
            _log.debug("detail prefetch concurrency parse failed",
                       exc_info=True)
            n = 2
        _sem = asyncio.Semaphore(max(1, min(4, n)))
        _sem_loop = loop
    return _sem


def _admit(key: str, now: float) -> str:
    """返回 '' 可排 / 'done' / 'backoff' / 'full'。"""
    if key in _inflight or len(_tasks) >= _QUEUE_MAX:
        return "full"
    ent = _registry.get(key)
    if ent:
        if ent.get("done_until", 0.0) > now:
            return "done"
        if ent.get("next_try", 0.0) > now:
            return "backoff"
    return ""


def _note_result(key: str, ok: bool, elapsed_ms: float) -> None:
    now = time.monotonic()
    ent = _registry.setdefault(
        key, {"fails": 0, "next_try": 0.0, "done_until": 0.0})
    _registry.move_to_end(key)
    while len(_registry) > _REGISTRY_MAX:
        _registry.popitem(last=False)
    _stats["total_ms"] += max(0.0, elapsed_ms)
    if ok:
        ent["fails"] = 0
        ent["next_try"] = 0.0
        ent["done_until"] = now + _DONE_TTL
        _stats["completed"] += 1
    else:
        ent["fails"] = int(ent.get("fails") or 0) + 1
        delay = min(_BACKOFF_CAP,
                    _BACKOFF[min(ent["fails"] - 1, len(_BACKOFF) - 1)])
        ent["next_try"] = now + delay
        _stats["failed"] += 1


async def _run(key: str, factory, kind: str = "detail") -> bool:
    _inflight.add(key)
    t0 = time.monotonic()
    ok = False
    cancelled = False
    try:
        # 前台优先：刚打开首屏时先让渲染/详情请求跑，等待封顶。
        wait_until = min(_foreground_until,
                         t0 + _FOREGROUND_WAIT_MAX)
        while time.monotonic() < wait_until:
            await asyncio.sleep(min(
                0.25, wait_until - time.monotonic()))
        # 前台闸门：API/海报载入在途时让路。next_ep 与播放相邻
        # 豁免全闸门（它本身为下一次起播服务），但起播短窗内
        # 仍让路——起播解析/竞速正忙时不叠 detail 请求抢源站。
        try:
            import foreground as _fg
            if kind == "next_ep":
                await _fg.wait_playback_idle(timeout=5.0)
            else:
                await _fg.wait_idle(timeout=_FOREGROUND_WAIT_MAX)
        except (ImportError, RuntimeError, AttributeError):
            _log.debug("foreground gate unavailable", exc_info=True)
        async with _gate():
            ok = bool(await factory())
    except asyncio.CancelledError:
        cancelled = True  # 关停/删源取消不记失败退避
        raise
    except (OSError, RuntimeError, ValueError, TypeError, KeyError,
            AttributeError, TimeoutError) as exc:
        _log.debug("detail prefetch failed: key=%s err=%s",
                   key, type(exc).__name__, exc_info=True)
        ok = False
    finally:
        _inflight.discard(key)
        if not cancelled:
            _note_result(key, ok, (time.monotonic() - t0) * 1000.0)
    return ok


def schedule(items, *, kind: str = "detail",
             batch_max: int = _BATCH_MAX) -> int:
    """排一批后台 detail：items=[(key, coro_factory), ...]。

    同步返回实际排入数，绝不阻塞调用方（首屏先回，detail 后补）。
    无运行中事件循环 / 开关关 / 退避中 / 已补过 / 队列满都直接
    跳过计数。factory 是无参 callable，返回协程，成功回 True。
    """
    items = list(items or ())[:max(0, int(batch_max))]
    if not items:
        return 0
    if not enabled(kind):
        _stats["skipped_disabled"] += len(items)
        return 0
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        _log.debug("detail prefetch schedule without loop")
        return 0
    now = time.monotonic()
    queued = 0
    for key, factory in items:
        key = str(key or "")
        if not key or not callable(factory):
            continue
        verdict = _admit(key, now)
        if verdict:
            _stats[f"skipped_{verdict}"] += 1
            continue
        # 先占位防同批重复 key 双排（_run 真正启动前也算在飞）。
        _inflight.add(key)
        task = loop.create_task(_run(key, factory, kind),
                                name=f"detail-prefetch-{kind}")
        _tasks.add(task)
        task.add_done_callback(_tasks.discard)
        task.add_done_callback(
            lambda _t, k=key: _inflight.discard(k))
        _stats["scheduled"] += 1
        queued += 1
    return queued


def info() -> dict:
    done = _stats["completed"] + _stats["failed"]
    return {
        "enabled": enabled("detail"),
        "hot_enabled": enabled("hot"),
        "next_ep_enabled": enabled("next_ep"),
        "inflight": len(_tasks),
        "registry": len(_registry),
        "scheduled": _stats["scheduled"],
        "completed": _stats["completed"],
        "failed": _stats["failed"],
        "skipped_done": _stats["skipped_done"],
        "skipped_backoff": _stats["skipped_backoff"],
        "skipped_full": _stats["skipped_full"],
        "skipped_disabled": _stats["skipped_disabled"],
        "avg_ms": round(_stats["total_ms"] / done, 1) if done else 0.0,
    }


def clear() -> None:
    """测试/清缓存用：清退避与统计（不取消在飞任务）。"""
    global _foreground_until
    _registry.clear()
    _inflight.clear()
    _foreground_until = 0.0
    for k in _stats:
        _stats[k] = 0.0 if k == "total_ms" else 0
