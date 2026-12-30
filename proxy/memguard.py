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
import sys
import os
import threading
import time

_log = logging.getLogger("fnmedia.memguard")

_LOCK = threading.RLock()
_TRIMS: dict[str, object] = {}
_WATCH: dict = {"thread": None, "stop": False, "trims": 0, "last_used": 0,
                "errors": 0}


_MEMINFO_MB = None


def _meminfo_mb() -> int:
    global _MEMINFO_MB
    if _MEMINFO_MB is not None:
        return _MEMINFO_MB
    try:
        with open("/proc/meminfo", encoding="ascii") as f:
            for line in f:
                if line.startswith("MemTotal:"):
                    _MEMINFO_MB = int(line.split()[1]) // 1024
                    return _MEMINFO_MB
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
# 字节类缓存预算不在此定义：统一在 config.CACHE_BUDGET_PROFILES
# （批C 优化6，segprefetch 的 seg_cache_mb 已迁入该表
# seg_prefetch_cache_mb，此处不再留第二份数值防漂移）。
_BUDGETS = {
    "tiny": {"dense_items": 8000, "page_items": 120, "node_heap_mb": 64,
             "resident": 1, "agg_items": 160},
    "small": {"dense_items": 20000, "page_items": 250, "node_heap_mb": 192,
              "resident": 2, "agg_items": 320},
    "normal": {"dense_items": 50000, "page_items": 500, "node_heap_mb": 384,
               "resident": 4, "agg_items": 800},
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
    """注册 trim 回调 fn(level)->统计。无参回调自动适配（注册时
    探签名，避免运行时 TypeError 重跑回调副作用）。"""
    import inspect
    try:
        params = [q for q in inspect.signature(fn).parameters.values()
                  if q.kind in (q.POSITIONAL_ONLY, q.POSITIONAL_OR_KEYWORD,
                                q.VAR_POSITIONAL)]
        takes_level = bool(params)
    except (TypeError, ValueError):
        _log.debug("trim signature probe failed: %s", name, exc_info=True)
        takes_level = True
    if takes_level:
        wrapped = fn
    else:
        def wrapped(level: int = 1, _fn=fn):
            return _fn()
    with _LOCK:
        _TRIMS[str(name)] = wrapped


def trim(level: int = 1) -> dict:
    """逐个回调裁剪：单个回调抛任何异常只记日志并继续其余回调，
    绝不让一个坏回调杀死看门狗或挡住其它缓存释放。"""
    with _LOCK:
        items = list(_TRIMS.items())
    out: dict[str, object] = {}
    for name, fn in items:
        try:
            out[name] = fn(int(level))
        except Exception as exc:  # 回调隔离：宽捕获计数靠 sourcehealth 收窄抵消
            _log.warning("trim %s failed", name, exc_info=True)
            out[name] = f"err:{exc}"
    gc.collect()
    _release_os()
    return out


# ---- 大缓存裁剪回调（P1/P2 补注册）-------------------------------------
# 各模块缓存原先不在看门狗射程内：独立库 merged、线路记忆、
# _SEG_OK_CACHE、store 详情、item_list/mediadb 短缓存、pansou、
# seg tee。回调在此统一实现（懒导入各模块、原地 mutate 不重绑，
# app.py 等持有同一 dict 引用的地方不受影响），只裁可重建内容，
# 不动在途请求/单飞 future/播放中 tee/扫码会话。
# 分档：level1 先清过期再丢最旧一部分，level2 丢得更多/整清。


def _loaded(name: str):
    """只裁已加载模块的缓存：未加载即无缓存，绝不为裁剪去导入
    （standalone_libs 等会反向拉起 app 造成循环导入，store 导入
    会建单例读盘）。返回模块或 None。"""
    return sys.modules.get(name)


def _drop_oldest(d: dict, level: int, frac1: float = 0.5,
                 frac2: float = 1.0, ts_of=None, ttl: float = 0.0,
                 now: float = 0.0) -> int:
    """先删过期（ts_of+ttl 给定时），再按档位比例删最旧条目。
    ts_of(value)->时间戳；无 ts_of 按插入序。返回删除条数。"""
    dropped = 0
    if ttl > 0 and ts_of is not None:
        for k in [k for k, v in list(d.items())
                  if now - ts_of(v) >= ttl]:
            d.pop(k, None)
            dropped += 1
    frac = frac2 if level >= 2 else frac1
    n = int(len(d) * frac)
    if n <= 0:
        return dropped
    if ts_of is not None:
        keys = [k for k, _ in sorted(d.items(),
                                     key=lambda kv: ts_of(kv[1]))[:n]]
    else:
        keys = list(d)[:n]
    for k in keys:
        d.pop(k, None)
        dropped += 1
    return dropped


def trim_standalone_cache(level: int = 1) -> dict:
    """独立库 merged 缓存（每 scope 至多 5000 条 brief，大头）+
    idj 分类表：level1 丢最旧一半 scope，level2 整清（下次打开
    独立库重建）。不动在飞构建/预热任务。"""
    _cat = _loaded("catalog")
    if _cat is None:
        return {"standalone_scopes": 0, "standalone_items": 0,
                "idj_categories": 0}
    cat = _cat.catalog
    with cat._lock:
        cache = cat._standalone_cache
        scopes = sorted(cache, key=lambda k: cache[k].get("built_at", 0))
        n = len(scopes) if level >= 2 else len(scopes) // 2
        items = 0
        for k in scopes[:n]:
            entry = cache.pop(k, None) or {}
            items += len(entry.get("merged") or [])
        cats = _drop_oldest(cat._idj_categories, level, 0.5, 1.0,
                            ts_of=lambda v: v[0])
    return {"standalone_scopes": n, "standalone_items": items,
            "idj_categories": cats}


def trim_line_state(level: int = 1) -> dict:
    """线路记忆（坏线/吞吐/最快线/idj 换线/码率）：先清各自 TTL
    过期，再按档位丢最旧 1/4（level1）或 3/4（level2），保留
    最近记忆不伤正在播的选线。"""
    _ls = _loaded("line_state")
    if _ls is None:
        return {"line_state_dropped": 0}
    now = time.monotonic()
    specs = [
        (_ls._LINE_BAD, lambda v: v, _ls._LINE_BAD_TTL),
        (_ls._LINE_SPEED, lambda v: v[1], 3600.0),
        (_ls._EP_BITRATE, lambda v: v[0], _ls._EP_BITRATE_TTL),
        (_ls._LINE_FAST, lambda v: v[0], _ls._LINE_FAST_TTL),
        (_ls._IDJ_AUTO_LINE, lambda v: v[0], _ls._IDJ_SWITCH_COOLDOWN),
        (_ls._IDJ_HAND_PICK, lambda v: v[0], _ls._IDJ_HAND_TTL),
        (_ls._IDJ_LAST_SERVED, lambda v: v[0], 3600.0),
        (_ls._MID_SWITCH_FAILS, lambda v: v[1], _ls._MID_SWITCH_FAIL_TTL),
    ]
    dropped = sum(_drop_oldest(d, level, 0.25, 0.75, ts_of=ts_of,
                               ttl=ttl, now=now)
                  for d, ts_of, ttl in specs)
    dropped += _drop_oldest(_ls._PROBE_LAST_STATUS, level, 0.25, 0.75)
    return {"line_state_dropped": dropped}


def trim_seg_ok_cache(level: int = 1) -> dict:
    """首分片验活正缓存：过期先清，再丢最旧一半/全部。"""
    _probe = _loaded("probe")
    if _probe is None:
        return {"seg_ok_dropped": 0}
    dropped = _drop_oldest(_probe._SEG_OK_CACHE, level, 0.5, 1.0,
                           ts_of=lambda v: v, ttl=_probe._SEG_OK_TTL,
                           now=time.monotonic())
    return {"seg_ok_dropped": dropped}


def trim_seg_tee(level: int = 1) -> dict:
    """seg tee 缓冲：只把已完成/已出错的 tee 摘出注册表，
    绝不清其 buf/final_body——error 置位后 pump 还在收尾、
    seg 读者还在 drain 同一缓冲，清掉会截断已声明
    Content-Length 的分片响应（复核确证 M1）。摘表后新读者
    不再加入，在读读者持引用读完由 GC 释放。"""
    _probe = _loaded("probe")
    if _probe is None:
        return {"seg_tee_dropped": 0, "seg_tee_freed": 0}
    dropped = 0
    for key, tee in list(_probe._SEG_TEE.items()):
        if not (getattr(tee, "done", False) or getattr(tee, "error", False)):
            continue
        if _probe._SEG_TEE.get(key) is tee:
            _probe._SEG_TEE.pop(key, None)
            dropped += 1
    return {"seg_tee_dropped": dropped, "seg_tee_freed": 0}


def trim_store(level: int = 1) -> dict:
    """store：详情缓存/起播凭证/内存软上限（见 Store.trim_memory）。"""
    _store = _loaded("store")
    if _store is None:
        return {"detail_dropped": 0, "play_dropped": 0,
                "titles_pruned": 0}
    return _store.store.trim_memory(level)


def trim_item_list(level: int = 1) -> dict:
    """item/list 短缓存（整页 JSON bytes）：过期先清再丢一半/全部；
    在途合并 future 不动。"""
    _ir = _loaded("item_routes")
    if _ir is None:
        return {"item_list_dropped": 0}
    dropped = _drop_oldest(_ir._ITEM_LIST_CACHE, level, 0.5, 1.0,
                           ts_of=lambda v: v[0], ttl=_ir._ITEM_LIST_TTL_S,
                           now=time.monotonic())
    return {"item_list_dropped": dropped}


def trim_mediadb(level: int = 1) -> dict:
    """mediadb/list 短缓存（深拷贝卡片 dict）+ 刷新失败冷却表；
    后台刷新单飞集不动。"""
    _va = _loaded("viewer_acl")
    if _va is None:
        return {"mediadb_dropped": 0}
    now = time.monotonic()
    stale = _va._MEDIADB_LIST_CACHE_TTL_S + _va._MEDIADB_LIST_CACHE_STALE_S
    dropped = _drop_oldest(_va._MEDIADB_LIST_CACHE, level, 0.5, 1.0,
                           ts_of=lambda v: v[0], ttl=stale, now=now)
    dropped += _drop_oldest(
        _va._MEDIADB_REFRESH_FAIL, level, 0.5, 1.0,
        ts_of=lambda v: v, ttl=_va._MEDIADB_REFRESH_FAIL_COOLDOWN_S,
        now=now)
    return {"mediadb_dropped": dropped}


def trim_pansou(level: int = 1) -> dict:
    """pansou 搜索缓存两档都裁；状态/快照/用户意图只在 level2
    丢最旧一半（丢了只是重走解析，不丢账号）；扫码会话与在途
    任务不动。"""
    _ps = _loaded("pansou")
    if _ps is None:
        return {"pansou_search_dropped": 0, "pansou_state_dropped": 0}
    dropped = _drop_oldest(_ps._PANSOU_SEARCH_CACHE, level, 0.5, 1.0,
                           ts_of=lambda v: v[0],
                           ttl=_ps._PANSOU_SEARCH_CACHE_TTL,
                           now=time.time())
    state_dropped = 0
    if level >= 2:
        # 按各自时间戳删最旧（插入序会删掉滑动续期的活跃意图，
        # 复核确证 M2）；状态表保护 pending/need_login，与
        # pansou._bounded_state_put 同口径。
        state = _ps._PANSOU_STATE
        cands = sorted(
            (k for k, v in state.items()
             if not (isinstance(v, dict)
                     and v.get("state") in ("pending", "need_login"))),
            key=lambda k: (state[k].get("updated") or 0)
            if isinstance(state[k], dict) else 0)
        for k in cands[: len(state) // 2]:
            state.pop(k, None)
            state_dropped += 1
        state_dropped += _drop_oldest(
            _ps._PANSOU_MAN_SNAP, level, 0.0, 0.5,
            ts_of=lambda v: v.get("ts") or 0
            if isinstance(v, dict) else 0)
        state_dropped += _drop_oldest(
            _ps._PANSOU_USER_PICK, level, 0.0, 0.5,
            ts_of=lambda v: v.get("ts") or 0
            if isinstance(v, dict) else 0)
        state_dropped += _drop_oldest(
            _ps._PANSOU_REAL_PLAY, level, 0.0, 0.5,
            ts_of=lambda v: v or 0)
    return {"pansou_search_dropped": dropped,
            "pansou_state_dropped": state_dropped}


def trim_zhibo(level: int = 1) -> dict:
    """直播独立库 briefs/titles 单条大缓存：level1 清 briefs，
    level2 两者都清（下次打开重建）。原地重置不重绑。"""
    dropped = 0
    _sl = _loaded("standalone_libs")
    cache = _sl._ZHIBO_BRIEFS_CACHE if _sl is not None else {}
    if cache.get("briefs"):
        dropped += len(cache["briefs"])
        cache.update({"key": None, "briefs": [], "store_refs": ()})
    if level >= 2:
        _pv = _loaded("providers")
        tcache = _pv._ZHIBO_TITLES_CACHE if _pv is not None else {}
        if tcache.get("titles"):
            dropped += len(tcache["titles"])
            tcache.update({"key": None, "titles": []})
    return {"zhibo_dropped": dropped}


def trim_dblib(level: int = 1) -> dict:
    """本地 .db 全库索引（批C 优化6 新注册）：level1 丢最旧一半
    库索引、level2 索引+meta 全清，下次访问懒重建。未加载
    dblib 即无索引，不为裁剪去导入（dblib 拉 providers）。"""
    _db = _loaded("dblib")
    if _db is None:
        return {"dblib_libs_dropped": 0, "dblib_entries_dropped": 0,
                "dblib_meta_dropped": 0}
    return _db.trim_memory(level)


def trim_chartbind(level: int = 1) -> dict:
    """榜单绑定（批C 优化6 新注册）：丢最旧一半/全部，可重新
    resolve；裁剪结果由 chartbind 防抖落盘同步。"""
    _cb = _loaded("chartbind")
    if _cb is None:
        return {"chartbind_dropped": 0}
    return _cb.bind_store.trim_memory(level)


_DEFAULT_TRIMS = (
    ("standalone_cache", trim_standalone_cache),
    ("line_state", trim_line_state),
    ("seg_ok_cache", trim_seg_ok_cache),
    ("seg_tee", trim_seg_tee),
    ("store", trim_store),
    ("item_list", trim_item_list),
    ("mediadb", trim_mediadb),
    ("pansou", trim_pansou),
    ("zhibo", trim_zhibo),
    ("dblib", trim_dblib),
    ("chartbind", trim_chartbind),
)


def register_defaults() -> None:
    """注册大缓存裁剪回调（幂等）。start_watchdog 与 app lifespan
    注册段都会调；回调懒导入，注册本身不触发各模块加载。"""
    for name, fn in _DEFAULT_TRIMS:
        register(name, fn)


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
        except Exception:  # 看门狗绝不因单轮异常退出：记日志继续下一轮
            _WATCH["errors"] += 1
            _log.warning("memguard watch failed (errors=%s)",
                         _WATCH["errors"], exc_info=True)
            stall = min(3, stall + 1)


def start_watchdog(interval: float = 30.0) -> None:
    register_defaults()
    with _LOCK:
        th = _WATCH["thread"]
        if th is not None and th.is_alive():
            # stop 后立刻 start：清 stop 标志让在睡的旧线程继续，
            # 否则它醒来退出、无人拉起，看门狗永久停（复核 M3）。
            _WATCH["stop"] = False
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
            "trims": _WATCH["trims"], "watch_errors": _WATCH["errors"],
            "registered": sorted(_TRIMS)}
