#!/usr/bin/env python3
"""分片单步预取（上游 1.4.30/1.4.31，按本仓 hls_race 适配）。

只做增量：清单相邻分片确定，当前片回源成功后后台拉下一片进内存，
播放器随后请求时命中直接应答。约束：
- 只预取紧跟当前播放位置的 1 片；纯内存、短 TTL、单次取用；
- 顺序表带下一片自身的 dec/k/iv（本仓 IV 按 media_seq+序号逐片不同，
  不能拿当前片的解密参数解下一片——上游实现此点不适配）；
- 键含 mg，防不同线路同 URL 串话；预取失败只记日志，不影响播放；
- 开关 FNM_SEG_PREFETCH=0 关闭；缓存字节上限按 memguard 档位收紧。
"""
from __future__ import annotations

import logging
import os
import time
from collections import OrderedDict

_log = logging.getLogger("fnmedia.segprefetch")

_NEXT_TTL = 900.0
_NEXT_MAX = 4000
CACHE_TTL = 8.0
CACHE_MAX = 6

# (mg, url) -> (写入时刻, 下一片 url, 下一片 dec 参数 dict|None)
_next: "OrderedDict[tuple, tuple]" = OrderedDict()
# (mg, url) -> (写入时刻, 状态码, 响应头, 字节)
_cache: "OrderedDict[tuple, tuple]" = OrderedDict()
_inflight: set = set()
_hits = 0
_misses = 0
_prefetched = 0


def enabled() -> bool:
    return (os.environ.get("FNM_SEG_PREFETCH", "1") or "").strip().lower() \
        not in ("0", "false", "off")


def _cache_bytes_max() -> int:
    try:
        import memguard
        return int(memguard.budget("seg_cache_mb", 24)) * 1024 * 1024
    except (ImportError, TypeError, ValueError):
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
    if not url or not body:
        return False
    _cache[(mg, url)] = (time.time(), int(status), dict(headers or {}),
                         bytes(body))
    _cache.move_to_end((mg, url))
    while len(_cache) > CACHE_MAX:
        _cache.popitem(last=False)
    cap = _cache_bytes_max()
    total = sum(len(v[3]) for v in _cache.values())
    while total > cap and len(_cache) > 1:
        _k, _v = _cache.popitem(last=False)
        total -= len(_v[3])
    return True


def take(mg: str, url: str):
    global _hits, _misses
    if not url:
        return None
    hit = _cache.pop((mg, url), None)
    if not hit or time.time() - hit[0] > CACHE_TTL:
        _misses += 1
        return None
    _hits += 1
    return hit[1], hit[2], hit[3]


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


def info() -> dict:
    return {"enabled": enabled(), "next": len(_next),
            "cached": len(_cache), "inflight": len(_inflight),
            "hits": _hits, "misses": _misses, "prefetched": _prefetched}


def clear() -> None:
    global _hits, _misses, _prefetched
    _next.clear()
    _cache.clear()
    _inflight.clear()
    _hits = _misses = _prefetched = 0
