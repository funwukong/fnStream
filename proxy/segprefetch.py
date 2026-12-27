#!/usr/bin/env python3
"""分片单步预取 + 多读共享缓存。

清单相邻分片确定，当前片回源成功后后台拉下一片进内存；流式/缓冲
回源的整片也入缓存。条目多读不弹出（多人同片/复播共享），字节
预算 LRU 淘汰、TTL 600s。约束：
- 只预取紧跟当前播放位置的 1 片；纯内存；
- 顺序表带下一片自身的 dec/k/iv（本仓 IV 按 media_seq+序号逐片不同，
  不能拿当前片的解密参数解下一片——上游实现此点不适配）；
- 键含 mg，防不同线路同 URL 串话；预取失败只记日志，不影响播放；
- 开关 FNM_SEG_PREFETCH=0 关闭；缓存字节上限走统一预算表。
"""
from __future__ import annotations

import logging
import os
import time
from collections import OrderedDict

_log = logging.getLogger("fnmedia.segprefetch")

_NEXT_TTL = 900.0
_NEXT_MAX = 4000
CACHE_TTL = 600.0  # 多读共享：复播/多人同片窗口；字节预算 LRU 兜底
CACHE_MAX = 512  # 条数上限仅防小片爆量，实际由字节预算淘汰

# (mg, url) -> (写入时刻, 下一片 url, 下一片 dec 参数 dict|None)
_next: "OrderedDict[tuple, tuple]" = OrderedDict()
# (mg, url) -> (写入时刻, 状态码, 响应头, 字节)
_cache: "OrderedDict[tuple, tuple]" = OrderedDict()
_cache_bytes = 0  # P1：增量记账，避免每次 put 全表求和（O(n)）
_inflight: set = set()
_hits = 0
_misses = 0
_prefetched = 0
_joins = 0
_next_ep_scheduled = 0
_next_ep_completed = 0
_next_ep_failed = 0
_next_ep_first_seg = 0


def enabled() -> bool:
    return (os.environ.get("FNM_SEG_PREFETCH", "1") or "").strip().lower() \
        not in ("0", "false", "off")


def _cache_bytes_max() -> int:
    # 批C（优化6）：统一预算表 seg_prefetch_cache_mb（standard 24MB
    # 与旧 memguard normal 档等价，low 12MB / tiny 8MB 收紧）；
    # FNM_SEG_CACHE_MB 环境覆盖保留（旧 memguard.budget 语义）。
    env = os.environ.get("FNM_SEG_CACHE_MB", "").strip()
    if env.isdigit() and int(env) > 0:
        return int(env) * 1024 * 1024
    try:
        import config as _cfg
        return _cfg.cache_budget_bytes("seg_prefetch_cache_mb")
    except (ImportError, AttributeError, TypeError, ValueError):
        _log.debug("seg cache budget failed", exc_info=True)
        return 24 * 1024 * 1024


def register_chain(mg: str, entries) -> int:
    """entries: [(url, dec_params|None), ...] 按播放顺序登记相邻关系。"""
    if not enabled():
        return 0
    now = time.time()
    n = 0
    prev = None
    for url, dec in entries or ():
        if not url:
            continue
        if prev is not None and prev != url:
            _next[(mg, prev)] = (now, url, dec)
            _next.move_to_end((mg, prev))
            n += 1
        prev = url
    while len(_next) > _NEXT_MAX:
        _next.popitem(last=False)
    return n


def next_of(mg: str, url: str):
    """返回 (下一片 url, dec 参数)；未知/过期返回 None。"""
    if not url:
        return None
    hit = _next.get((mg, url))
    if not hit:
        return None
    if time.time() - hit[0] > _NEXT_TTL:
        _next.pop((mg, url), None)
        return None
    return hit[1], hit[2]


def put(mg: str, url: str, status: int, headers: dict, body: bytes) -> bool:
    global _cache_bytes
    if not url or not body:
        return False
    cap = _cache_bytes_max()
    if len(body) > max(cap // 4, 1):
        return False  # 超大分片不缓存，防挤爆共享预算
    _old = _cache.pop((mg, url), None)
    if _old is not None:
        _cache_bytes = max(0, _cache_bytes - len(_old[3]))
    _cache[(mg, url)] = (time.time(), int(status), dict(headers or {}),
                         bytes(body))
    _cache_bytes += len(body)
    _cache.move_to_end((mg, url))
    while len(_cache) > CACHE_MAX:
        _k, _v = _cache.popitem(last=False)
        _cache_bytes = max(0, _cache_bytes - len(_v[3]))
    cap = _cache_bytes_max()
    while _cache_bytes > cap and len(_cache) > 1:
        _k, _v = _cache.popitem(last=False)
        _cache_bytes = max(0, _cache_bytes - len(_v[3]))
    return True


def take(mg: str, url: str):
    global _hits, _misses, _cache_bytes
    if not url:
        return None
    hit = _cache.get((mg, url))
    if not hit or time.time() - hit[0] > CACHE_TTL:
        _old = _cache.pop((mg, url), None)
        if _old is not None:
            _cache_bytes = max(0, _cache_bytes - len(_old[3]))
        _misses += 1
        return None
    _cache.move_to_end((mg, url))  # LRU：命中续命
    _hits += 1
    return hit[1], hit[2], hit[3]


def peek(mg: str, url: str):
    """只读命中（不消费）：Range 播放器先探一段、再整片拉取时，
    同一份验活/预取缓存要能服务两次；过期条目顺手清掉。"""
    global _cache_bytes
    if not url:
        return None
    hit = _cache.get((mg, url))
    if not hit:
        return None
    if time.time() - hit[0] > CACHE_TTL:
        _old = _cache.pop((mg, url), None)
        if _old is not None:
            _cache_bytes = max(0, _cache_bytes - len(_old[3]))
        return None
    _cache.move_to_end((mg, url))
    return hit[1], hit[2], hit[3]


def discard(mg: str, url: str) -> None:
    global _cache_bytes
    hit = _cache.pop((mg, url), None)
    if hit is not None:
        _cache_bytes = max(0, _cache_bytes - len(hit[3]))


def try_begin(mg: str, url: str) -> bool:
    key = (mg, url)
    if not url or key in _inflight:
        return False
    _inflight.add(key)
    return True


def end(mg: str, url: str) -> None:
    _inflight.discard((mg, url))


def mark_prefetched() -> None:
    global _prefetched
    _prefetched += 1


def is_inflight(mg: str, url: str) -> bool:
    return bool(url) and (mg, url) in _inflight


def mark_join() -> None:
    global _joins
    _joins += 1


def mark_next_episode(scheduled: bool = False, completed: bool = False,
                      failed: bool = False,
                      first_seg: bool = False) -> None:
    """下一集预取计数（清单/首分片，见 playlist_build 调度）。"""
    global _next_ep_scheduled, _next_ep_completed
    global _next_ep_failed, _next_ep_first_seg
    if scheduled:
        _next_ep_scheduled += 1
    if completed:
        _next_ep_completed += 1
    if failed:
        _next_ep_failed += 1
    if first_seg:
        _next_ep_first_seg += 1


def trim_cache(level: int = 1) -> dict:
    """memguard 回调：清预取缓存（可重建），保留顺序表。"""
    global _cache_bytes
    n = len(_cache)
    _cache.clear()
    _cache_bytes = 0
    if level >= 2:
        _next.clear()
    return {"seg_cached_dropped": n}


def info() -> dict:
    return {"enabled": enabled(), "next": len(_next),
            "cached": len(_cache), "inflight": len(_inflight),
            "cached_bytes": _cache_bytes,
            "hits": _hits, "misses": _misses, "prefetched": _prefetched,
            "joins": _joins,
            "next_ep_scheduled": _next_ep_scheduled,
            "next_ep_completed": _next_ep_completed,
            "next_ep_failed": _next_ep_failed,
            "next_ep_first_seg": _next_ep_first_seg}


def clear() -> None:
    global _hits, _misses, _prefetched, _joins
    global _next_ep_scheduled, _next_ep_completed
    global _next_ep_failed, _next_ep_first_seg
    _next_ep_scheduled = _next_ep_completed = 0
    _next_ep_failed = _next_ep_first_seg = 0
    global _hits, _misses, _prefetched, _joins, _cache_bytes
    _next.clear()
    _cache.clear()
    _cache_bytes = 0
    _inflight.clear()
    _hits = _misses = _prefetched = _joins = 0
_joins = 0
