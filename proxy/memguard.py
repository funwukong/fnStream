#!/usr/bin/env python3
"""内存预算与缓存裁剪（上游 1.4.14 小内存限额，按本仓现状适配）。

约束：
- 只裁可重建缓存，不动播放路径在途请求/清单/分片；
- 档位保守：≤1.1G tiny、≤2G small、其余 normal；读不到内存按 normal
  （默认不伤大内存机器性能），FNM_MEM_LIMIT_MB 可显式覆盖；
- 注册式 trim 回调，看门狗线程超目标线才裁；函数便宜、任意线程可调；
- 窄捕获 + _log.debug（宽捕获 cap 已超基线，新增一律窄捕获）。
"""
from __future__ import annotations

import gc
import logging
import os
import threading
import time

_log = logging.getLogger("fnmedia.memguard")

_LOCK = threading.RLock()
_TRIMS: dict[str, object] = {}
_WATCH: dict = {"thread": None, "stop": False, "trims": 0, "last_used": 0}


def _meminfo_mb() -> int:
    try:
        with open("/proc/meminfo", encoding="ascii") as f:
            for line in f:
                if line.startswith("MemTotal:"):
                    return int(line.split()[1]) // 1024
    except (OSError, ValueError, IndexError):
        _log.debug("meminfo read failed", exc_info=True)
    return 0


def _cgroup_dir() -> str:
    try:
        with open("/proc/self/cgroup", encoding="ascii") as f:
            for line in f:
                parts = line.strip().split(":", 2)
                if len(parts) == 3 and parts[0] == "0" and parts[1] == "":
                    rel = parts[2].strip("/")
                    return os.path.join("/sys/fs/cgroup", rel) if rel \
                        else "/sys/fs/cgroup"
    except OSError:
        _log.debug("cgroup dir read failed", exc_info=True)
    return "/sys/fs/cgroup"


def _read_mb(path: str) -> int:
    try:
        with open(path, encoding="ascii") as f:
            raw = f.read().strip()
    except OSError:
        _log.debug("cgroup read failed: %s", path, exc_info=True)
        return 0
    if not raw or raw == "max":
        return 0
    try:
        val = int(raw)
    except ValueError:
        _log.debug("cgroup value parse failed: %s", path, exc_info=True)
        return 0
    return val // (1024 * 1024) if val > 0 else 0


def _cgroup_mb() -> int:
    """本进程所在 cgroup 上限（systemd MemoryMax 只反映在自己的 memory.max）。"""
    root = _cgroup_dir()
    for path in (os.path.join(root, "memory.max"),
                 "/sys/fs/cgroup/memory.max"):
        val = _read_mb(path)
        if val:
            return val
    try:
        with open(os.path.join(root, "memory/memory.limit_in_bytes"),
                  encoding="ascii") as f:
            val = int(f.read().strip())
        if 0 < val < (1 << 50):  # v1 无限制哨兵
            return val // (1024 * 1024)
    except (OSError, ValueError):
        _log.debug("cgroup v1 limit read failed", exc_info=True)
    return 0


def _cgroup_usage_mb() -> int:
    root = _cgroup_dir()
    for path in (os.path.join(root, "memory.current"),
                 "/sys/fs/cgroup/memory.current"):
        val = _read_mb(path)
        if val:
            return val
    try:
        with open(os.path.join(root, "memory/memory.usage_in_bytes"),
                  encoding="ascii") as f:
            return int(f.read().strip()) // (1024 * 1024)
    except (OSError, ValueError):
        _log.debug("cgroup usage read failed", exc_info=True)
    return 0


_LIMIT_CACHE: tuple[float, int] = (0.0, 0)


def limit_mb() -> int:
    # 修 bug「内存口径热路径同步读proc」：海报/聚合/playlist每次
    # 写缓存都调 limit_mb，原先每次同步读3-4个/proc文件占事件
    # 循环；物理/cgroup上限运行期基本不变，缓存60秒。
    global _LIMIT_CACHE
    env = os.environ.get("FNM_MEM_LIMIT_MB", "").strip()
    if env.isdigit() and int(env) > 0:
        return int(env)
    now = time.monotonic()
    if _LIMIT_CACHE[1] and now - _LIMIT_CACHE[0] < 60.0:
        return _LIMIT_CACHE[1]
    total = _meminfo_mb()
    cg = _cgroup_mb()
    if cg and (not total or cg < total):
        total = cg
    # 读不到（Windows/容器无 /proc）按大内存处理，不误收紧。
    total = total or 4096
    _LIMIT_CACHE = (now, total)
    return total


def rss_mb(pid: int | None = None) -> int:
    try:
        with open(f"/proc/{pid or os.getpid()}/status",
                  encoding="ascii") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) // 1024
    except (OSError, ValueError, IndexError):
        _log.debug("rss read failed", exc_info=True)
    return 0


def usage_mb() -> int:
    return _cgroup_usage_mb() or rss_mb()


def tier() -> str:
    lim = limit_mb()
    if lim <= 1100:
        return "tiny"
    if lim <= 2000:
        return "small"
    return "normal"


# 各档预算：dense/page 为条数上限（本仓 dense 已有条数治理，不做字节估算），
# node_heap_mb 为 sidecar 池总 heap 预算（drpy 按池大小均分），
# resident 为 sidecar 池默认进程数，agg_items 为搜索聚合缓存条数上限。
_BUDGETS = {
    "tiny": {"dense_items": 8000, "page_items": 120, "node_heap_mb": 64,
             "resident": 1, "agg_items": 160, "seg_cache_mb": 8},
    "small": {"dense_items": 20000, "page_items": 250, "node_heap_mb": 192,
              "resident": 2, "agg_items": 320, "seg_cache_mb": 16},
    "normal": {"dense_items": 50000, "page_items": 500, "node_heap_mb": 384,
               "resident": 4, "agg_items": 800, "seg_cache_mb": 24},
}


def budget(key: str, default=None):
    val = _BUDGETS[tier()].get(str(key), default)
    env = os.environ.get("FNM_" + str(key).upper() + "_MB", "").strip()
    if env.isdigit() and int(env) > 0 and str(key).endswith("_mb"):
        return int(env)
    return val


def target_mb() -> int:
    env = os.environ.get("FNM_MEM_TARGET_MB", "").strip()
    if env.isdigit() and int(env) > 0:
        return int(env)
    # normal 档目标线放宽：大内存机器不因缓存涨到几百 MB 就频繁裁剪；
    # tiny/small 按上限一半夹取，留一半给系统与播放。
    if tier() == "normal":
        return max(1400, int(limit_mb() * 0.6))
    return max(280, min(1400, int(limit_mb() * 0.5)))


def _level_for(used: int, target: int) -> int:
    if target <= 0 or used < target:
        return 0
    return 2 if used >= int(target * 1.15) else 1


def _release_os() -> None:
    try:
        import ctypes
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except (OSError, AttributeError):
        _log.debug("malloc_trim unavailable", exc_info=True)


def register(name: str, fn) -> None:
    with _LOCK:
        _TRIMS[str(name)] = fn


def trim(level: int = 1) -> dict:
    with _LOCK:
        items = list(_TRIMS.items())
    out: dict[str, object] = {}
    for name, fn in items:
        try:
            out[name] = fn(int(level))
        except TypeError:
            try:
                out[name] = fn()
            except (OSError, RuntimeError, ValueError, KeyError) as exc:
                _log.debug("trim %s failed", name, exc_info=True)
                out[name] = f"err:{exc}"
        except (OSError, RuntimeError, ValueError, KeyError) as exc:
            _log.debug("trim %s failed", name, exc_info=True)
            out[name] = f"err:{exc}"
    gc.collect()
    _release_os()
    return out


def _watch_loop(interval: float) -> None:
    stall = 0
    while not _WATCH["stop"]:
        time.sleep(max(5.0, float(interval) * (1 + min(3, stall))))
        try:
            used, target = usage_mb(), target_mb()
            level = _level_for(used, target)
            if not level:
                stall = 0
                continue
            res = trim(level)
            after = usage_mb()
            _WATCH["trims"] += 1
            _WATCH["last_used"] = after
            _log.info("内存 %sMB ≥ 目标线 %sMB，已裁剪缓存（%sMB）：%s",
                      used, target, after, res)
            stall = stall + 1 if after >= used - 8 and level >= 2 else 0
        except (OSError, RuntimeError, ValueError):
            _log.debug("memguard watch failed", exc_info=True)


def start_watchdog(interval: float = 30.0) -> None:
    with _LOCK:
        th = _WATCH["thread"]
        if th is not None and th.is_alive():
            return
        _WATCH["stop"] = False
        th = threading.Thread(target=_watch_loop, args=(interval,),
                              name="memguard", daemon=True)
        _WATCH["thread"] = th
        th.start()


def stop_watchdog() -> None:
    _WATCH["stop"] = True


def describe() -> dict:
    # physical/cgroup 双读数并列展示，方便真机核对统一口径取了更紧者
    return {"tier": tier(), "limit_mb": limit_mb(),
            "physical_mb": _meminfo_mb(), "cgroup_mb": _cgroup_mb(),
            "target_mb": target_mb(), "usage_mb": usage_mb(),
            "rss_mb": rss_mb(), "budgets": dict(_BUDGETS[tier()]),
            "trims": _WATCH["trims"], "registered": sorted(_TRIMS)}
