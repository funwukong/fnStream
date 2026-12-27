#!/usr/bin/env python3
"""独立库流落盘快照（缓存预取主线，2026-12-21）。

idj/drpy 独立库深翻累积（条目/分类游标/exhausted/pending）与 CMS
独立库交错 merged 此前纯内存：重启后首开独立库要重新 home+深翻
（慢插件数秒空墙）。本模块把这些流状态原子落盘（statejson 层，
0600），重启恢复后首屏直读快照、后台再刷新。

纪律：
- 版本校验：schema 不符整份降级为空（不猜旧格式），损坏/超体积
  同样降级，绝不让快照问题打崩浏览路径。
- 体积上限：整文件 <= MAX_BYTES（默认 8MB），每源条目/线路/集数
  与字符串长度都有界，超限从最旧源/尾部条目裁。
- 隐私：只存展示与选集必需字段白名单；集 headers（Cookie/Referer）
  与 locator 里的未知键一律不落盘。播放 URL 本身保留（与 titles
  库同口径，0600 私有目录），签名过期靠 detail/播放时重解。
- 时效：快照超过 TTL（7 天）整份作废；单源 saved_at 供调用方判
  新鲜度决定是否后台刷新。
- 开关：FNM_STANDALONE_SNAPSHOT=0 关闭读写。
"""
from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path

import statejson

try:
    from fnlog import get_logger
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("standalone_snapshot")

SCHEMA_VERSION = 1
MAX_BYTES = 8 * 1024 * 1024
MAX_SOURCES = 64
MAX_TITLES_PER_SOURCE = 240
MAX_PENDING_PER_SOURCE = 120
MAX_CATS_PER_SOURCE = 64
MAX_LINES_PER_TITLE = 8
MAX_EPS_PER_LINE = 300
TTL_SECONDS = 7 * 24 * 3600.0

_LOCK = threading.Lock()
_stats = {"saves": 0, "loads": 0, "restored_sources": 0,
          "restored_titles": 0, "dropped_corrupt": 0, "last_bytes": 0}

_TITLE_STR_CAPS = {
    "guid": 64, "online_id": 200, "title": 200, "type_name": 100,
    "year": 16, "area": 100, "updated": 40, "remarks": 200,
    "score": 16, "poster": 1000, "overview": 500, "actor": 200,
    "director": 200, "type_id": 64, "catalog_cat": 64,
    "catalog_scope": 128, "catalog_source": 128,
}
_EP_STR_CAPS = {"title": 100, "url": 2000, "play_from": 200,
                "series_id": 200, "episode_key": 200}
_EP_BOOL_KEYS = ("direct", "resolve", "redirect", "xsrc", "idj",
                 "drpy", "zhibo", "t4", "catvod")
_LOCATOR_STR_CAPS = {"kind": 32, "source_id": 128, "source_name": 100,
                     "vod_id": 200, "content_key": 200, "cat_id": 128}


def enabled() -> bool:
    return (os.environ.get("FNM_STANDALONE_SNAPSHOT", "1") or "") \
        .strip().lower() not in ("0", "false", "off", "no")


def snapshot_path() -> Path:
    env = os.environ.get("FNM_STATE_DIR")
    if env:
        return Path(env) / "standalone_snapshot.json"
    return Path(__file__).resolve().parent.parent / "state" \
        / "standalone_snapshot.json"


def _cap_str(value, cap: int) -> str:
    s = str(value or "")
    return s[:cap]


def sanitize_episode(ep) -> dict | None:
    if not isinstance(ep, dict):
        return None
    url = _cap_str(ep.get("url"), _EP_STR_CAPS["url"])
    if not url:
        return None
    out = {"url": url}
    for k, cap in _EP_STR_CAPS.items():
        if k == "url":
            continue
        v = _cap_str(ep.get(k), cap)
        if v:
            out[k] = v
    for k in _EP_BOOL_KEYS:
        if ep.get(k):
            out[k] = True
    return out


def sanitize_title(row) -> dict | None:
    """条目白名单清洗：brief dict 与 OnlineTitle 序列化 dict 同形。"""
    if not isinstance(row, dict):
        return None
    title = _cap_str(row.get("title"), _TITLE_STR_CAPS["title"])
    if not title:
        return None
    out: dict = {"title": title}
    for k, cap in _TITLE_STR_CAPS.items():
        if k == "title":
            continue
        v = _cap_str(row.get(k), cap)
        if v:
            out[k] = v
    try:
        dur = int(row.get("duration") or 0)
    except (TypeError, ValueError):
        dur = 0
    if 0 < dur <= 43200:
        out["duration"] = dur
    cands = [c for c in (row.get("poster_candidates") or [])
             if isinstance(c, str) and c.startswith("http")][:4]
    if cands:
        out["poster_candidates"] = [c[:1000] for c in cands]
    lines: dict[str, list] = {}
    raw_lines = row.get("lines") or row.get("sources") or {}
    if isinstance(raw_lines, dict):
        for name, eps in list(raw_lines.items())[:MAX_LINES_PER_TITLE]:
            cleaned = [e for e in (sanitize_episode(x)
                                   for x in (eps or [])
                                   [:MAX_EPS_PER_LINE]) if e]
            if cleaned:
                lines[_cap_str(name, 100) or "线路"] = cleaned
    if lines:
        out["lines"] = lines
    loc = row.get("locator")
    if isinstance(loc, dict) and loc:
        cleaned_loc = {}
        for k, cap in _LOCATOR_STR_CAPS.items():
            v = _cap_str(loc.get(k), cap)
            if v:
                cleaned_loc[k] = v
        if loc.get("loaded_at"):
            cleaned_loc["loaded_at"] = 1
        if cleaned_loc:
            out["locator"] = cleaned_loc
    route = row.get("catalog_route")
    if isinstance(route, dict) and route:
        cleaned_route = {k: _cap_str(route.get(k), 128)
                         for k in ("source", "type_id", "cat")
                         if _cap_str(route.get(k), 128)}
        if cleaned_route:
            out["catalog_route"] = cleaned_route
    return out


def sanitize_cat(cat) -> dict | None:
    if not isinstance(cat, dict) or cat.get("id") is None:
        return None
    try:
        page = max(1, min(int(cat.get("page") or 1), 10000))
    except (TypeError, ValueError):
        page = 1
    try:
        fails = max(0, min(int(cat.get("fails") or 0), 99))
    except (TypeError, ValueError):
        fails = 0
    return {"id": _cap_str(cat.get("id"), 128),
            "name": _cap_str(cat.get("name"), 100),
            "page": page, "done": bool(cat.get("done")),
            "fails": fails, "stalled": bool(cat.get("stalled"))}


def sanitize_stream(stream) -> dict | None:
    if not isinstance(stream, dict):
        return None
    titles = [t for t in (sanitize_title(x)
                          for x in (stream.get("titles") or [])
                          [:MAX_TITLES_PER_SOURCE]) if t]
    pending = [t for t in (sanitize_title(x)
                           for x in (stream.get("pending") or [])
                           [:MAX_PENDING_PER_SOURCE]) if t]
    cats = [c for c in (sanitize_cat(x)
                        for x in (stream.get("cats") or [])
                        [:MAX_CATS_PER_SOURCE]) if c]
    if not titles and not cats:
        return None
    try:
        saved_at = float(stream.get("saved_at") or time.time())
    except (TypeError, ValueError):
        saved_at = time.time()
    try:
        total = max(0, int(stream.get("total") or 0))
    except (TypeError, ValueError):
        total = 0
    out = {
        "kind": _cap_str(stream.get("kind"), 32) or "standalone",
        "source_id": _cap_str(stream.get("source_id"), 128),
        "titles": titles, "pending": pending, "cats": cats,
        "exhausted": bool(stream.get("exhausted")),
        "total": total, "saved_at": saved_at,
    }
    cat_windows = stream.get("cat_windows")
    if isinstance(cat_windows, dict) and cat_windows:
        cleaned = {}
        for cid, win in list(cat_windows.items())[:MAX_CATS_PER_SOURCE]:
            sub = sanitize_stream({**(win or {}),
                                   "kind": out["kind"],
                                   "source_id": out["source_id"]}) \
                if isinstance(win, dict) else None
            if sub:
                sub.pop("cat_windows", None)
                cleaned[_cap_str(cid, 128)] = sub
        if cleaned:
            out["cat_windows"] = cleaned
    return out


def _fit_bytes(streams: dict) -> bytes:
    """序列化并裁到 MAX_BYTES：先裁每源尾部条目，再丢最旧源。"""
    streams = dict(streams)
    while streams:
        blob = json.dumps(
            {"schema": SCHEMA_VERSION, "saved_at": time.time(),
             "streams": streams},
            ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        if len(blob) <= MAX_BYTES:
            return blob
        # 找条目最多的源砍半尾部；都只剩少量时丢最旧源。
        biggest = max(streams,
                      key=lambda k: len(streams[k].get("titles") or []))
        titles = streams[biggest].get("titles") or []
        if len(titles) > 24:
            streams[biggest] = {**streams[biggest],
                                "titles": titles[:len(titles) // 2],
                                "pending": []}
        else:
            oldest = min(streams,
                         key=lambda k: streams[k].get("saved_at") or 0)
            streams.pop(oldest, None)
    return json.dumps({"schema": SCHEMA_VERSION,
                       "saved_at": time.time(), "streams": {}},
                      ensure_ascii=False).encode("utf-8")


def load_streams() -> dict:
    """读全部流快照：损坏/版本不符/过期/超体积一律降级 {}。"""
    if not enabled():
        return {}
    path = snapshot_path()
    try:
        if path.stat().st_size > MAX_BYTES * 2:
            _stats["dropped_corrupt"] += 1
            _log.warning("standalone snapshot oversized, ignored: %s",
                         path.stat().st_size)
            return {}
        raw = path.read_bytes()
        try:
            data = json.loads(raw.decode("utf-8"))
        except ValueError:
            statejson.quarantine_corrupt(path, "standalone 快照损坏")
            raise
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as exc:
        _stats["dropped_corrupt"] += 1
        _log.warning("standalone snapshot corrupt, ignored: %s",
                     type(exc).__name__)
        return {}
    if not isinstance(data, dict) \
            or data.get("schema") != SCHEMA_VERSION:
        _stats["dropped_corrupt"] += 1
        _log.warning("standalone snapshot schema mismatch, ignored")
        return {}
    try:
        age = time.time() - float(data.get("saved_at") or 0)
    except (TypeError, ValueError):
        age = TTL_SECONDS + 1
    if age > TTL_SECONDS:
        _log.info("standalone snapshot expired (%.0fs), ignored", age)
        return {}
    raw = data.get("streams")
    if not isinstance(raw, dict):
        return {}
    out = {}
    for key, stream in list(raw.items())[:MAX_SOURCES]:
        cleaned = sanitize_stream(stream)
        # 单源过期单独作废：合并写会刷新整文件 saved_at，
        # 不能让久未更新的源靠别人的保存永生。
        if cleaned and time.time() - cleaned["saved_at"] <= TTL_SECONDS:
            out[str(key)[:160]] = cleaned
    _stats["loads"] += 1
    _stats["restored_sources"] = len(out)
    _stats["restored_titles"] = sum(
        len(s.get("titles") or []) for s in out.values())
    return out


def save_streams(partial: dict) -> int:
    """合并写：只更新 partial 里的源，其余源保留（多写方共存）。

    返回落盘字节数；开关关/无有效流返回 0。原子写经 statejson。
    """
    if not enabled() or not partial:
        return 0
    cleaned = {}
    for key, stream in partial.items():
        sub = sanitize_stream(stream)
        if sub:
            cleaned[str(key)[:160]] = sub
    if not cleaned:
        return 0
    with _LOCK:
        merged = load_streams()
        merged.update(cleaned)
        if len(merged) > MAX_SOURCES:
            for key in sorted(
                    merged,
                    key=lambda k: merged[k].get("saved_at") or 0
            )[:len(merged) - MAX_SOURCES]:
                merged.pop(key, None)
        blob = _fit_bytes(merged)
        statejson.atomic_write_bytes(snapshot_path(), blob)
    _stats["saves"] += 1
    _stats["last_bytes"] = len(blob)
    return len(blob)


def purge_source(key: str) -> bool:
    """删源时同步清快照里该源（key 与 save 时一致）。"""
    if not enabled() or not key:
        return False
    with _LOCK:
        merged = load_streams()
        if merged.pop(str(key)[:160], None) is None:
            return False
        blob = _fit_bytes(merged)
        statejson.atomic_write_bytes(snapshot_path(), blob)
    _stats["last_bytes"] = len(blob)
    return True


def info() -> dict:
    return {"enabled": enabled(), "schema": SCHEMA_VERSION,
            "max_bytes": MAX_BYTES, **_stats}
