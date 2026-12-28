#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""源池（新增模块，不改现有播放/竞速/订阅/库逻辑）。

借鉴 AiniBox 源池：统一源表 + 健康分 + H/C/D/P 四段体检 + 体检历史、
本地聚合目录 SQLite 采集（片名+年份合并）、本地/快照双池、导出健康
TVBox 订阅。py 线路经 py_spider 沙盒子进程运行蜘蛛解析播放。

数据落 state/sourcepool/：local.db（本机采集）/ snapshot.db（快照）/
settings.json / export.json。表结构与 AiniBox 快照兼容
（sources/checks/videos/video_sources/meta），本地池另加 ext_key/adult
等列（快照导入时按需补列，不改快照原有数据语义）。

硬约束：成人隔离不放宽（adult 源/成人分类不进聚合浏览与导出）；
听书过滤；后台任务单任务、可中断、播放避让（foreground.wait_idle）；
管理写端点令牌由 admin_sourcepool 路由层守门。
"""
from __future__ import annotations

import asyncio
import gzip
import base64
import hashlib
import hmac
import io
import json
import os
import re
import secrets
import shutil
import sqlite3
import threading
import time
from pathlib import Path
from urllib.parse import quote, urljoin

import httpx

import statejson
from fnlog import get_logger

_log = get_logger("sourcepool")

_LOCK = threading.RLock()
AUTO_DISABLE_FAILS = 20
DEFAULT_PAGES = 3
MAX_PAGES = 100            # 0=不限页的 NAS 预算封顶（防单源翻爆）
MAX_CATS_PER_SOURCE = 60
MAX_ITEMS_PER_SOURCE = 30000
COLLECT_CONCURRENCY = 4     # 采集并行源数（串行 48 源要等几十分钟）
COLLECT_SOURCE_BUDGET_S = 240.0  # 单源采集预算，超时跳过已采保留
MAX_SNAPSHOT_BYTES = 300 * 1024 * 1024
EXPORT_MIN_SCORE = 60

_AUDIO_KW = ("听书", "有声", "听you", "音频", "播客", "podcast", "小说")
_ADULT_KW = ("成人", "伦理", "福利", "午夜", "里番", "18+", "18禁",
             "色情", "av女", "麻豆", "swag", "porn", "adult")
_CAT_MAP = (("短剧", "dj"), ("漫剧", "dj"), ("电影", "dy"), ("动漫", "dm"),
            ("动画", "dm"), ("综艺", "zy"), ("纪录", "jl"), ("少儿", "se"),
            ("儿童", "se"), ("剧", "ds"))
CAT_LABELS = {"": "全部", "dy": "电影", "ds": "剧集", "dm": "动漫",
              "zy": "综艺", "dj": "短剧", "jl": "纪录片", "se": "少儿",
              "other": "其它"}
# 聚合分流库：分类 -> 飞牛独立库名。成人单独一库，只在现有成人
# 开关（welfare_library_enabled + features.ADULT）开启时启用/显示，
# 隔离口径不变；听书（ts/audio）不分流。
CAT_LIBS = {"dj": "源池·短剧", "ds": "源池·剧集", "dm": "源池·动漫",
            "dy": "源池·电影", "zy": "源池·综艺", "se": "源池·少儿",
            "jl": "源池·纪录片", "adult": "源池·成人"}
POOLCAT_KIND = "poolcat"
# 源池分类 -> 现有虚拟库卡（catalog 大类）：数据分流进现有卡，
# 不再建「源池·分类」独立库卡（库卡太多，池田 2026-12-27 定）。
# 成人只进福利成人虚拟库，福利开关关时不分流不显示。
POOL_TO_CATALOG = {"dj": "shortdrama", "ds": "tv", "dm": "anime",
                   "dy": "movie", "zy": "variety", "se": "kids",
                   "jl": "documentary", "adult": "adult"}
CATALOG_TO_POOL = {v: k for k, v in POOL_TO_CATALOG.items()}
# 单源/任务隔离捕获集：httpx 异常非 OSError 子类，必须显式列入，
# 否则死源 ConnectError 穿透窄捕获打死整轮任务且状态卡 running
_POOL_ERRORS = (ValueError, OSError, RuntimeError, TimeoutError,
                KeyError, TypeError, AttributeError, IndexError,
                sqlite3.Error, httpx.HTTPError)


class PoolError(ValueError):
    """源池业务错误（信息直接回管理台）。"""


def state_dir() -> Path:
    env = os.environ.get("FNM_STATE_DIR")
    base = Path(env) if env else \
        Path(__file__).resolve().parent.parent / "state"
    return base / "sourcepool"


def db_path(pool: str) -> Path:
    return state_dir() / ("snapshot.db" if pool == "snapshot" else "local.db")


# --------------------------------------------------------------- settings
_DEFAULT_SETTINGS = {
    "active_pool": "local",
    "snapshot_url": "",
    "snapshot_auto_daily": False,
    "auto_check_minutes": 0,        # 0=关；10..360 定时快检
    "export_min_score": EXPORT_MIN_SCORE,
    "export_token": "",
    "collect_pages": DEFAULT_PAGES,
    "cat_libs_enabled": True,       # 聚合分类分流到现有虚拟库卡
    "last_snapshot_sync": 0,
    "last_auto_check": 0,
    "last_export_at": 0,
    "auto_disabled": [],            # [{id,name,at}] 一键恢复用
}


def settings() -> dict:
    raw = statejson.read_json(state_dir() / "settings.json",
                              default={}, want_dict=True) or {}
    out = dict(_DEFAULT_SETTINGS)
    out.update({k: v for k, v in raw.items() if k in _DEFAULT_SETTINGS})
    if out["active_pool"] not in ("local", "snapshot"):
        out["active_pool"] = "local"
    return out


def save_settings(patch: dict) -> dict:
    with _LOCK:
        cur = settings()
        for k, v in (patch or {}).items():
            if k in _DEFAULT_SETTINGS:
                cur[k] = v
        state_dir().mkdir(parents=True, exist_ok=True)
        statejson.atomic_write_json(state_dir() / "settings.json", cur)
        return cur


def active_pool() -> str:
    return settings()["active_pool"]


# ------------------------------------------------------------------- DB
_SCHEMA = """
CREATE TABLE IF NOT EXISTS sources(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name TEXT NOT NULL DEFAULT '', api TEXT NOT NULL DEFAULT '',
  ext TEXT NOT NULL DEFAULT '', kind TEXT NOT NULL DEFAULT 'cms',
  playerUrl TEXT NOT NULL DEFAULT '', origin TEXT NOT NULL DEFAULT '',
  enabled INTEGER NOT NULL DEFAULT 1, health REAL NOT NULL DEFAULT -1,
  avail24 REAL NOT NULL DEFAULT -1, avgLat INTEGER NOT NULL DEFAULT -1,
  p95Lat INTEGER NOT NULL DEFAULT -1,
  linkHome INTEGER NOT NULL DEFAULT -1, linkCat INTEGER NOT NULL DEFAULT -1,
  linkDetail INTEGER NOT NULL DEFAULT -1,
  linkPlayer INTEGER NOT NULL DEFAULT -1,
  lastOk INTEGER NOT NULL DEFAULT -1, lastCheck INTEGER NOT NULL DEFAULT 0,
  lastDeep INTEGER NOT NULL DEFAULT 0,
  lastErrKind TEXT NOT NULL DEFAULT '', lastErrMsg TEXT NOT NULL DEFAULT '',
  estTotal INTEGER NOT NULL DEFAULT -1, lastVodTime TEXT NOT NULL DEFAULT '',
  consecFail INTEGER NOT NULL DEFAULT 0, createdAt INTEGER NOT NULL DEFAULT 0,
  ext_key TEXT NOT NULL DEFAULT '', adult INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS checks(
  id INTEGER PRIMARY KEY AUTOINCREMENT, sourceId INTEGER NOT NULL,
  ts INTEGER NOT NULL, mode TEXT NOT NULL DEFAULT 'fast',
  ok INTEGER NOT NULL DEFAULT 0, stage TEXT NOT NULL DEFAULT '',
  lat INTEGER NOT NULL DEFAULT 0, httpCode INTEGER NOT NULL DEFAULT 0,
  errKind TEXT NOT NULL DEFAULT '', errMsg TEXT NOT NULL DEFAULT '');
CREATE TABLE IF NOT EXISTS videos(
  vid TEXT PRIMARY KEY, title TEXT NOT NULL DEFAULT '',
  normTitle TEXT NOT NULL DEFAULT '', year TEXT NOT NULL DEFAULT '',
  pic TEXT NOT NULL DEFAULT '', cat TEXT NOT NULL DEFAULT 'other',
  typeName TEXT NOT NULL DEFAULT '', remarks TEXT NOT NULL DEFAULT '',
  vodTime TEXT NOT NULL DEFAULT '', srcCount INTEGER NOT NULL DEFAULT 0,
  lastSeen INTEGER NOT NULL DEFAULT 0, firstSeen INTEGER NOT NULL DEFAULT 0,
  adult INTEGER NOT NULL DEFAULT 0, audio INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS video_sources(
  id INTEGER PRIMARY KEY AUTOINCREMENT, vid TEXT NOT NULL,
  sourceId INTEGER NOT NULL, srcVodId TEXT NOT NULL DEFAULT '',
  title TEXT NOT NULL DEFAULT '', pic TEXT NOT NULL DEFAULT '',
  remarks TEXT NOT NULL DEFAULT '', vodTime TEXT NOT NULL DEFAULT '',
  detail TEXT NOT NULL DEFAULT '', detailAt INTEGER NOT NULL DEFAULT 0,
  lastSeen INTEGER NOT NULL DEFAULT 0,
  UNIQUE(vid, sourceId, srcVodId));
CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT NOT NULL DEFAULT '');
CREATE INDEX IF NOT EXISTS idx_checks_sid_ts ON checks(sourceId, ts);
CREATE INDEX IF NOT EXISTS idx_videos_cat_seen ON videos(cat, lastSeen DESC);
CREATE INDEX IF NOT EXISTS idx_videos_norm ON videos(normTitle, year);
CREATE INDEX IF NOT EXISTS idx_vs_vid ON video_sources(vid);
CREATE INDEX IF NOT EXISTS idx_vs_sid ON video_sources(sourceId);
"""
_EXTRA_COLS = {"sources": (("ext_key", "TEXT NOT NULL DEFAULT ''"),
                           ("adult", "INTEGER NOT NULL DEFAULT 0")),
               "videos": (("adult", "INTEGER NOT NULL DEFAULT 0"),
                          ("audio", "INTEGER NOT NULL DEFAULT 0"))}


def _connect(pool: str, *, create: bool = True) -> sqlite3.Connection:
    p = db_path(pool)
    if create:
        p.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(p), timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    if create:
        con.executescript(_SCHEMA)
        for table, cols in _EXTRA_COLS.items():
            have = {r[1] for r in con.execute(f"PRAGMA table_info({table})")}
            for name, decl in cols:
                if name not in have:
                    con.execute(f"ALTER TABLE {table} ADD COLUMN {name} {decl}")
        con.execute("CREATE INDEX IF NOT EXISTS idx_sources_ext "
                    "ON sources(ext_key)")
        con.commit()
    return con


def _now_ms() -> int:
    return int(time.time() * 1000)


def _ts_s(v) -> float:
    """快照时间戳是毫秒、本地统一毫秒；容错秒级。"""
    try:
        f = float(v or 0)
    except (TypeError, ValueError):
        return 0.0
    return f / 1000.0 if f > 1e11 else f


# ------------------------------------------------------------- 源登记/分类
def kind_of(src: dict) -> str:
    """config 源 → 源池 kind（登记口径，不改 providers 判定）。"""
    k = str(src.get("kind") or "").strip().lower()
    if k == "idj":
        return "guoapp" if str(src.get("engine") or "") == "guoapp" else "idj"
    if k in ("t4", "drpy", "dblib", "zhibo", "catvod", "spider", "dduo",
             POOLCAT_KIND):
        return k
    if src.get("drpy"):
        return "drpy"
    if src.get("xsrc"):
        return "dduo"
    return "cms"


def _is_audio(name: str, type_name: str = "", cat: str = "") -> bool:
    if cat == "ts":
        return True
    text = f"{name} {type_name}".lower()
    return any(k in text for k in _AUDIO_KW)


def _is_adult_text(name: str, type_name: str = "") -> bool:
    text = f"{name} {type_name}".lower()
    return any(k in text for k in _ADULT_KW)


def health_score(stat: dict | None, stages: dict | None = None,
                 consec_fail: int = 0, stored: float = -1) -> float | None:
    """健康分 0-100：成功率 70 + 延迟 20 + 四段通过率 10 - 连败扣分。

    无画像样本时退回库内 health（快照导入分）；两者皆无回 None（未测，
    不冒充 0 分也不进导出）。"""
    st = stat or {}
    samples = int(st.get("samples") or 0)
    if samples <= 0:
        return round(float(stored), 1) if stored is not None and stored >= 0 \
            else None
    rate = st.get("success_rate")
    rate = 0.0 if rate is None else max(0.0, min(1.0, float(rate)))
    lat = float(st.get("avg_latency") or 0)
    lat_score = 20.0 if lat <= 0.5 else max(
        0.0, 20.0 * (1 - (lat - 0.5) / 7.5))
    known = [v for v in (stages or {}).values() if v in (0, 1)]
    stage_score = (10.0 * sum(known) / len(known)) if known else 5.0
    penalty = min(20.0, max(0, int(consec_fail or 0)) * 2.0)
    return round(max(0.0, min(100.0,
                              rate * 70 + lat_score + stage_score - penalty)), 1)


def _stages_of(row) -> dict:
    return {"H": int(row["linkHome"]), "C": int(row["linkCat"]),
            "D": int(row["linkDetail"]), "P": int(row["linkPlayer"])}


def sync_local_sources(config_sources: list[dict]) -> int:
    """把 config.sources 登记进本地池统一源表（只登记，不改 config）。

    已删 config 源的登记行保留（历史/聚合线路还在）但 enabled 置 0 并
    标 origin=removed，避免导出/采集误用。"""
    import sourcehealth
    snap = sourcehealth.snapshot()
    seen = set()
    with _LOCK, _connect("local") as con:
        for src in config_sources or []:
            sid = str(src.get("id") or "")
            if not sid or str(src.get("kind") or "") == POOLCAT_KIND:
                continue  # 分流库是聚合出口，不登记回源表防自引用
            seen.add(sid)
            kind = kind_of(src)
            stat = snap.get(sid) or {}
            row = con.execute(
                "SELECT * FROM sources WHERE ext_key=?", (sid,)).fetchone()
            stages = _stages_of(row) if row else {}
            consec = int(row["consecFail"]) if row else int(stat.get("fails") or 0)
            score = health_score(stat, stages, consec,
                                 float(row["health"]) if row else -1)
            last_ok = int(row["lastOk"]) if row else -1
            if int(stat.get("samples") or 0) > 0 and not (row and row["lastCheck"]):
                last_ok = 1 if float(stat.get("last_ok") or 0) >= \
                    float(stat.get("last_fail") or 0) else 0
            vals = (str(src.get("name") or sid), str(src.get("api") or ""),
                    kind, 1 if src.get("enabled", True) else 0,
                    -1 if score is None else score,
                    int(float(stat.get("avg_latency") or 0) * 1000)
                    if stat.get("samples") else
                    (int(row["avgLat"]) if row else -1),
                    last_ok, 1 if src.get("adult") else 0, sid)
            if row:
                con.execute(
                    "UPDATE sources SET name=?,api=?,kind=?,enabled=?,"
                    "health=?,avgLat=?,lastOk=?,adult=?,origin='' "
                    "WHERE ext_key=?", vals)
            else:
                con.execute(
                    "INSERT INTO sources(name,api,kind,enabled,health,avgLat,"
                    "lastOk,adult,ext_key,consecFail,createdAt) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                    vals + (consec, _now_ms()))
        con.execute(
            "UPDATE sources SET enabled=0,origin='removed' "
            "WHERE ext_key<>'' AND ext_key NOT IN (%s)"
            % ",".join("?" * len(seen)) if seen else
            "UPDATE sources SET enabled=0,origin='removed' WHERE ext_key<>''",
            tuple(seen))
        con.commit()
    return len(seen)


def _avail24(con, source_id: int, now_ms: int) -> float | None:
    row = con.execute(
        "SELECT COUNT(*) n, COALESCE(SUM(ok),0) ok FROM checks "
        "WHERE sourceId=? AND ts>=? AND errKind<>'unknown'",
        (source_id, now_ms - 86400_000)).fetchone()
    if not row or not row["n"]:
        return None
    return round(row["ok"] / row["n"], 3)


def _source_view(con, row, now_ms: int) -> dict:
    score = float(row["health"])
    avail = _avail24(con, int(row["id"]), now_ms)
    if avail is None and float(row["avail24"]) >= 0:
        avail = float(row["avail24"])
    videos = con.execute(
        "SELECT COUNT(DISTINCT vid) n FROM video_sources WHERE sourceId=?",
        (int(row["id"]),)).fetchone()["n"]
    last_check = _ts_s(row["lastCheck"])
    status = ("disabled" if not row["enabled"] else
              "alive" if int(row["lastOk"]) == 1 else
              "dead" if int(row["lastOk"]) == 0 else "unknown")
    return {
        "id": int(row["id"]), "ext_key": row["ext_key"] or "",
        "name": row["name"], "api": row["api"], "kind": row["kind"],
        "enabled": bool(row["enabled"]), "adult": bool(row["adult"]),
        "score": None if score < 0 else round(score, 1),
        "avail24": avail, "avg_lat_ms": int(row["avgLat"]),
        "stages": _stages_of(row), "status": status,
        "last_ok": int(row["lastOk"]), "last_check": last_check,
        "last_deep": _ts_s(row["lastDeep"]),
        "last_err": row["lastErrMsg"] or "",
        "consec_fail": int(row["consecFail"]), "videos": int(videos),
        "removed": (row["origin"] or "") == "removed",
        "py_unsupported": False,
    }


def overview(config_sources: list[dict], *, pool: str = "",
             q: str = "", kind: str = "", status: str = "",
             sort: str = "score") -> dict:
    pool = pool if pool in ("local", "snapshot") else active_pool()
    # 无条件先同步本地池：看快照池时本地池也随时就绪、两边源数可比，
    # 避免「资源站启用了几十个站、源池却只有快照几个源」的误解。
    synced = sync_local_sources(config_sources)
    now_ms = _now_ms()
    with _LOCK, _connect(pool) as con:
        rows = [_source_view(con, r, now_ms)
                for r in con.execute("SELECT * FROM sources")]
        stats = {
            "sources": len(rows),
            "enabled": sum(1 for r in rows if r["enabled"]),
            "alive": sum(1 for r in rows if r["status"] == "alive"),
            "dead": sum(1 for r in rows if r["status"] == "dead"),
            "unknown": sum(1 for r in rows if r["status"] == "unknown"),
            "kinds": {},
            "videos": con.execute(
                "SELECT COUNT(*) n FROM videos WHERE adult=0 AND audio=0 "
                "AND cat<>'ts'").fetchone()["n"],
            "links": con.execute(
                "SELECT COUNT(*) n FROM video_sources").fetchone()["n"],
            "checks": con.execute(
                "SELECT COUNT(*) n FROM checks").fetchone()["n"],
        }
        for r in rows:
            stats["kinds"][r["kind"]] = stats["kinds"].get(r["kind"], 0) + 1
    needle = (q or "").strip().lower()
    out = [r for r in rows
           if (not needle or needle in
               f"{r['name']} {r['api']} {r['last_err']}".lower())
           and (not kind or r["kind"] == kind)
           and (not status or r["status"] == status
                or (status == "enabled" and r["enabled"])
                or (status == "disabled" and not r["enabled"]))]
    keys = {
        "score": lambda r: -(r["score"] if r["score"] is not None else -1),
        "avail24": lambda r: -(r["avail24"] if r["avail24"] is not None else -1),
        "latency": lambda r: r["avg_lat_ms"] if r["avg_lat_ms"] >= 0 else 1 << 30,
        "recent": lambda r: -r["last_check"],
        "videos": lambda r: -r["videos"],
        "name": lambda r: r["name"],
    }
    out.sort(key=keys.get(sort, keys["score"]))
    # 两池源数（切池按钮标注用）：当前池用刚算的 stats，另一池只读计数，
    # 快照 db 不存在记 0 不建空库。
    pool_counts = {pool: {"sources": stats["sources"],
                          "enabled": stats["enabled"]}}
    other = "snapshot" if pool == "local" else "local"
    if db_path(other).exists():
        with _LOCK, _connect(other) as con:
            row = con.execute(
                "SELECT COUNT(*) n, COALESCE(SUM(enabled),0) en "
                "FROM sources").fetchone()
        pool_counts[other] = {"sources": int(row["n"]),
                              "enabled": int(row["en"])}
    else:
        pool_counts[other] = {"sources": 0, "enabled": 0}
    st = settings()
    return {"pool": pool, "stats": stats, "sources": out,
            "synced": synced, "pool_counts": pool_counts,
            "settings": {k: st[k] for k in (
                "active_pool", "snapshot_url", "snapshot_auto_daily",
                "auto_check_minutes", "export_min_score", "collect_pages",
                "last_snapshot_sync", "last_auto_check", "last_export_at",
                "cat_libs_enabled")},
            "auto_disabled": st["auto_disabled"], "task": task_status(),
            "snapshot_exists": db_path("snapshot").exists(),
            "cat_libs": {"counts": cat_lib_counts(pool),
                         "names": CAT_LIBS,
                         "adult_on": adult_lib_on()},

            "cats": CAT_LABELS}


def source_history(pool: str, source_id: int) -> dict:
    now_ms = _now_ms()
    with _LOCK, _connect(pool) as con:
        row = con.execute("SELECT * FROM sources WHERE id=?",
                          (int(source_id),)).fetchone()
        if row is None:
            raise PoolError("源不存在")
        checks = [dict(r) for r in con.execute(
            "SELECT ts,mode,ok,stage,lat,errMsg FROM checks "
            "WHERE sourceId=? ORDER BY ts DESC LIMIT 60", (int(source_id),))]
        hourly = []
        for h in range(23, -1, -1):
            lo = now_ms - (h + 1) * 3600_000
            hi = now_ms - h * 3600_000
            r = con.execute(
                "SELECT COUNT(*) n,COALESCE(SUM(ok),0) ok FROM checks "
                "WHERE sourceId=? AND ts>=? AND ts<? "
                "AND errKind<>'unknown'",
                (int(source_id), lo, hi)).fetchone()
            hourly.append({"hour_ago": h, "n": int(r["n"]),
                           "avail": (round(r["ok"] / r["n"], 3)
                                     if r["n"] else None)})
        lats = sorted(int(c["lat"]) for c in checks if c["lat"] > 0)
        view = _source_view(con, row, now_ms)
    for c in checks:
        c["ts"] = _ts_s(c["ts"])
    return {"source": view, "checks": checks, "hourly": hourly,
            "lat_p95_ms": lats[int(len(lats) * 0.95) - 1] if lats else -1}


# --------------------------------------------------------------- 任务状态
_TASK = {"kind": "", "state": "idle", "started": 0.0, "done": 0,
         "total": 0, "message": "", "error": "", "result": None,
         "updated": 0.0}
TASK_STALE_S = 600.0  # 无进度心跳超 10 分钟判任务假死，释放单任务锁
_CANCEL = threading.Event()


def task_status() -> dict:
    with _LOCK:
        # 看门狗：任务协程已死/卡死但状态仍 running 时（真机日志
        # 反复 409、loop_lag=0），无心跳超限自动落 error 释放锁，
        # 用户不用重启就能重新采集；已入库数据保留
        if (_TASK["state"] == "running" and _TASK.get("updated")
                and time.time() - float(_TASK["updated"]) > TASK_STALE_S):
            _log.warning("sourcepool task stale, force end: kind=%s "
                         "done=%s/%s msg=%s", _TASK["kind"], _TASK["done"],
                         _TASK["total"], _TASK["message"])
            _TASK.update(
                state="error",
                error="任务长时间无进度已自动结束（已入库保留），可重新采集",
                message="任务长时间无进度已自动结束（已入库保留）")
            _CANCEL.set()
        return dict(_TASK)


def task_busy() -> bool:
    return task_status()["state"] == "running"


def cancel_task() -> dict:
    _CANCEL.set()
    return task_status()


def _task_begin(kind: str, total: int = 0) -> bool:
    with _LOCK:
        if _TASK["state"] == "running":
            return False
        _CANCEL.clear()
        now = time.time()
        _TASK.update(kind=kind, state="running", started=now, updated=now,
                     done=0, total=int(total), message="", error="",
                     result=None)
        return True


def _task_progress(done: int, message: str = "") -> None:
    with _LOCK:
        _TASK["done"] = int(done)
        _TASK["updated"] = time.time()
        if message:
            _TASK["message"] = message


def _task_end(state: str, result=None, error: str = "") -> dict:
    with _LOCK:
        _TASK.update(state=state, result=result, error=error,
                     message=error or _TASK["message"])
        return dict(_TASK)


async def _yield_playback() -> None:
    """播放避让：前台/起播忙时后台让路（有界，不饿死）。"""
    try:
        import foreground
        await foreground.wait_idle(timeout=3.0)
    except (ImportError, AttributeError, RuntimeError):
        _log.debug("foreground wait_idle unavailable", exc_info=True)


# ------------------------------------------------------------------- 体检
def _record_check(pool: str, row_id: int, *, mode: str, ok,
                  stages: dict, lat_ms: int, err: str,
                  config=None, ext_key: str = "", name: str = "") -> dict:
    """落体检历史 + 更新源行；明确失败累计连败，达 20 自动停用不删除。

    ok=None（未定论/暂不支持）不累计连败、不改 lastOk。"""
    import sourcehealth
    now_ms = _now_ms()
    auto_disabled = False
    with _LOCK, _connect(pool) as con:
        row = con.execute("SELECT * FROM sources WHERE id=?",
                          (int(row_id),)).fetchone()
        if row is None:
            return {"auto_disabled": False}
        stage_text = "".join(
            f"{k}{stages.get(k, -1)}" for k in ("H", "C", "D", "P"))
        con.execute(
            "INSERT INTO checks(sourceId,ts,mode,ok,stage,lat,errKind,errMsg) "
            "VALUES(?,?,?,?,?,?,?,?)",
            (int(row_id), now_ms, mode, 1 if ok else 0, stage_text,
             int(lat_ms or 0), "unknown" if ok is None else "",
             str(err or "")[:300]))
        consec = int(row["consecFail"])
        last_ok = int(row["lastOk"])
        if ok is True:
            consec, last_ok = 0, 1
        elif ok is False:
            consec, last_ok = consec + 1, 0
        merged = _stages_of(row)
        for k, v in (stages or {}).items():
            if v in (0, 1):
                merged[k] = v
        stat = sourcehealth.stats(ext_key) if ext_key else {}
        score = health_score(stat, merged, consec, float(row["health"]))
        if ok is not None and not stat.get("samples"):
            # 无画像（快照 CMS 等）：按本池体检历史算分
            hist = con.execute(
                "SELECT COUNT(*) n,COALESCE(SUM(ok),0) ok FROM checks "
                "WHERE sourceId=? AND errKind<>'unknown'",
                (int(row_id),)).fetchone()
            pseudo = {"samples": int(hist["n"]),
                      "success_rate": (hist["ok"] / hist["n"]
                                       if hist["n"] else 0),
                      "avg_latency": (lat_ms or 0) / 1000.0}
            score = health_score(pseudo, merged, consec)
        con.execute(
            "UPDATE sources SET health=?,lastOk=?,lastCheck=?,"
            "lastDeep=CASE WHEN ?='deep' THEN ? ELSE lastDeep END,"
            "linkHome=?,linkCat=?,linkDetail=?,linkPlayer=?,"
            "avgLat=CASE WHEN ?>0 THEN ? ELSE avgLat END,"
            "lastErrMsg=?,consecFail=? WHERE id=?",
            (-1 if score is None else score, last_ok, now_ms, mode, now_ms,
             merged["H"], merged["C"], merged["D"], merged["P"],
             int(lat_ms or 0), int(lat_ms or 0), str(err or "")[:300],
             consec, int(row_id)))
        con.commit()
    if (ok is False and consec >= AUTO_DISABLE_FAILS and config is not None
            and ext_key):
        try:
            if config.set_source_enabled(ext_key, False):
                auto_disabled = True
                st = settings()
                lst = [x for x in st["auto_disabled"]
                       if x.get("id") != ext_key]
                lst.append({"id": ext_key, "name": name or ext_key,
                            "at": time.time()})
                save_settings({"auto_disabled": lst[-100:]})
                with _LOCK, _connect("local") as con:
                    con.execute("UPDATE sources SET enabled=0 "
                                "WHERE ext_key=?", (ext_key,))
                    con.commit()
        except (OSError, ValueError, RuntimeError, AttributeError):
            _log.debug("auto disable failed: %s", ext_key, exc_info=True)
    return {"auto_disabled": auto_disabled, "consec_fail": consec,
            "score": score}


def _config_source(config, ext_key: str) -> dict | None:
    for s in config.all_sources():
        if str(s.get("id") or "") == ext_key:
            return dict(s)
    return None


async def _cms_get(api: str, params: dict, timeout: float = 10.0):
    import httpx
    import netutil
    import providers
    base = str(api or "").split("?")[0]
    try:
        # httpx timeout 是分阶段（连接/读/写各一份），慢滴响应可
        # 无限续命；再套总时限，单请求必在 timeout*1.5+2 内结束
        async with netutil.async_client(timeout=timeout) as client:
            r = await asyncio.wait_for(
                client.get(base, params=params,
                           headers={"User-Agent": "Mozilla/5.0"},
                           timeout=timeout),
                timeout=float(timeout) * 1.5 + 2.0)
    except (asyncio.TimeoutError, TimeoutError) as exc:
        raise PoolError(f"请求总超时（>{float(timeout) * 1.5 + 2.0:.0f}s）") from exc
    except httpx.HTTPError as exc:
        # httpx 异常不是 OSError/TimeoutError 子类，不转 PoolError
        # 会穿透采集/体检的窄捕获把整个任务打死且状态卡 running
        raise PoolError(f"{type(exc).__name__}: {exc}") from exc
    if r.status_code != 200:
        raise PoolError(f"HTTP {r.status_code}")
    data = providers.parse_cms_xml(r.text) \
        if providers._is_xml_api(base) or r.text.lstrip().startswith("<") \
        else r.json()
    if not isinstance(data, dict) or data.get("code") not in (1, "1", None):
        # 部分 CMS list 不带 code；带了且非 1 才判坏
        if isinstance(data, dict) and data.get("code") not in (1, "1"):
            raise PoolError("非苹果 CMS 响应（code≠1）")
    return data if isinstance(data, dict) else {}


def _cms_api_normalize(api: str) -> str:
    """快照 CMS api 可能带 ?ac=list，归一到接口基址；带 token 的
    本地 CMS api（query 非 ac=）保留原样，不剥凭证参数。"""
    raw = str(api or "").strip()
    if "?" in raw and "ac=" in raw.split("?", 1)[1]:
        return raw.split("?", 1)[0].rstrip("/")
    return raw


async def _deep_check(config, pool: str, row: dict) -> dict:
    """四段 H/C/D/P：逐段推进，任一段明确失败后续标未测。"""
    import providers
    stages = {"H": -1, "C": -1, "D": -1, "P": -1}
    t0 = time.monotonic()
    kind, ext_key = row["kind"], row["ext_key"]
    if kind == "py":
        try:
            home = await _py_call(row, "homeContent", [False])
            cats = home.get("class") or []
            rows = home.get("list") or []
            stages["H"] = 1 if (cats or rows) else 0
            sample = str(rows[0].get("vod_id") or "") if rows and \
                isinstance(rows[0], dict) else ""
            if stages["H"] == 1 and cats:
                cat_id = str(cats[0].get("type_id") or "")
                if cat_id:
                    page = await _py_call(
                        row, "categoryContent", [cat_id, "1", False, {}])
                    prows = page.get("list") or []
                    stages["C"] = 1 if prows else 0
                    if prows and not sample:
                        sample = str(prows[0].get("vod_id") or "")
            if sample:
                det = await _py_call(row, "detailContent", [[sample]])
                drows = det.get("list") or []
                stages["D"] = 1 if drows and \
                    (drows[0].get("vod_play_url") or "") else 0
                if stages["D"] == 1:
                    # P 起播：detail 首集 playerContent 解直链后探活
                    # （与 CMS 深检同口径，不再只测 H/C/D 三段）
                    stages["P"] = await _py_probe_first_episode(
                        row, drows[0])
            known = [v for v in stages.values() if v in (0, 1)]
            ok = bool(known) and all(v == 1 for v in known)
            return {"ok": ok, "stages": stages,
                    "lat_ms": int((time.monotonic() - t0) * 1000),
                    "err": "" if ok else "py 四段体检未全过"}
        except _POOL_ERRORS as exc:
            _log.debug("py deep check failed: %s", row.get("name"),
                       exc_info=True)
            return {"ok": False, "stages": stages,
                    "lat_ms": int((time.monotonic() - t0) * 1000),
                    "err": f"{type(exc).__name__}: {exc}"[:300]}
    src = _config_source(config, ext_key) if ext_key else None
    if src is None and kind == "cms":
        src = {"id": f"pool-{row['id']}", "name": row["name"],
               "api": _cms_api_normalize(row["api"]), "kind": "",
               "enabled": True}
    if src is None:
        return {"ok": None, "stages": stages, "lat_ms": 0,
                "err": "源不在当前配置中，无法深测"}
    sample_id = ""
    cats: list[dict] = []
    try:
        # H 首页/分类表
        if kind == "cms":
            data = await _cms_get(src["api"], {"ac": "list", "pg": 1})
            cats = [{"id": str(c.get("type_id") or ""),
                     "name": str(c.get("type_name") or "")}
                    for c in (data.get("class") or []) if isinstance(c, dict)]
            rows = data.get("list") or []
            if rows and isinstance(rows[0], dict):
                sample_id = str(rows[0].get("vod_id") or "")
            stages["H"] = 1 if (cats or rows) else 0
        elif kind in ("idj", "guoapp"):
            titles, cats, _more = await providers._idj_home_fetch(src)
            sample_id = titles[0].vod_id if titles else ""
            stages["H"] = 1 if (titles or cats) else 0
        elif kind == "drpy":
            titles, cats = await providers._drpy_home_fetch(src)
            sample_id = titles[0].vod_id if titles else ""
            stages["H"] = 1 if (titles or cats) else 0
        elif kind == "t4":
            import netutil
            import t4 as t4mod
            async with netutil.async_client(timeout=12) as client:
                data = await t4mod.home(client, src)
            cats = [{"id": str(c.get("type_id") or c.get("id") or ""),
                     "name": str(c.get("type_name") or c.get("name") or "")}
                    for c in (data.get("class") or []) if isinstance(c, dict)]
            rows = data.get("list") or []
            if rows and isinstance(rows[0], dict):
                sample_id = str(rows[0].get("vod_id") or "")
            stages["H"] = 1 if (cats or rows) else 0
        elif kind == "dblib":
            import dblib
            n = await asyncio.to_thread(dblib.count, src)
            stages["H"] = 1 if n > 0 else 0
            stages["C"] = stages["H"]
            titles, _total = await asyncio.to_thread(dblib.window, src, 0, 1)
            sample_id = titles[0].vod_id if titles else ""
        else:
            probe = await providers.probe_any_source(src, timeout=8)
            stages["H"] = 1 if probe.get("alive") else 0
            return {"ok": probe.get("alive"), "stages": stages,
                    "lat_ms": int(probe.get("elapsed_ms") or 0),
                    "err": str(probe.get("reason") or probe.get("error") or "")}
        if stages["H"] != 1:
            return {"ok": False, "stages": stages,
                    "lat_ms": int((time.monotonic() - t0) * 1000),
                    "err": "首页无分类/无条目"}
        # C 分类第一页
        if stages["C"] == -1:
            cat_id = next((c["id"] for c in cats if c["id"]), "")
            if kind == "cms" and cat_id:
                data = await _cms_get(
                    src["api"], {"ac": "detail", "t": cat_id, "pg": 1})
                rows = data.get("list") or []
                stages["C"] = 1 if rows else 0
                if rows and not sample_id:
                    sample_id = str(rows[0].get("vod_id") or "")
            elif kind in ("idj", "guoapp") and cat_id:
                import importlib as _il
                idjmod = _il.import_module('idj')
                import netutil
                fut = netutil.spawn_blocking_source(
                    lambda: idjmod.category(src, cat_id, 1),
                    name="pool-idj-cat")
                res = await asyncio.wait_for(asyncio.shield(fut), timeout=20)
                rows = (res.get("items") or res.get("list") or []) \
                    if isinstance(res, dict) else []
                stages["C"] = 1 if rows else 0
                if rows and not sample_id:
                    sample_id = str(rows[0].get("id")
                                    or rows[0].get("vod_id") or "")
            elif kind == "drpy" and cat_id:
                import importlib as _il
                drpymod = _il.import_module('drpy')
                import netutil
                site = providers._drpy_site(src)
                fut = netutil.spawn_blocking_source(
                    lambda: drpymod.category(site, cat_id, 1),
                    name="pool-drpy-cat")
                res = await asyncio.wait_for(asyncio.shield(fut), timeout=20)
                rows = providers._drpy_rows(res)
                stages["C"] = 1 if rows else 0
                if rows and not sample_id:
                    sample_id = str(rows[0].get("vod_id")
                                    or rows[0].get("id") or "")
            elif kind == "t4" and cat_id:
                import netutil
                import t4 as t4mod
                async with netutil.async_client(timeout=12) as client:
                    data = await t4mod.category(client, src, cat_id, 1)
                rows = data.get("list") or []
                stages["C"] = 1 if rows else 0
                if rows and not sample_id:
                    sample_id = str(rows[0].get("vod_id") or "")
            else:
                stages["C"] = 1 if sample_id else 0
        # D 详情
        detail = None
        if sample_id:
            if kind == "t4":
                # T4 详情需 locator，池内深测只验到分类，D/P 标未测
                stages["D"] = -1
            else:
                detail = await providers.fetch_title_detail(
                    src, sample_id, timeout=15)
                stages["D"] = 1 if detail and detail.sources else 0
        # P 起播地址可达（只探首集直链，不走竞速选线）
        if detail is not None and stages["D"] == 1:
            url = ""
            for eps in (detail.sources or {}).values():
                for ep in eps or []:
                    u = str(getattr(ep, "url", "") or "")
                    if u.startswith(("http://", "https://")):
                        url = u
                        break
                if url:
                    break
            if url:
                stages["P"] = 1 if await _probe_play_url(url) else 0
            else:
                stages["P"] = -1  # 需插件解析，池内不冒充可播
        known = [v for v in stages.values() if v in (0, 1)]
        ok = bool(known) and all(v == 1 for v in known)
        err = "" if ok else "四段体检未全过：" + "".join(
            f"{k}={'✓' if v == 1 else '✗' if v == 0 else '—'}"
            for k, v in stages.items())
        return {"ok": ok, "stages": stages,
                "lat_ms": int((time.monotonic() - t0) * 1000), "err": err}
    except (PoolError, ValueError, OSError, RuntimeError, TimeoutError,
            asyncio.TimeoutError) as exc:
        _log.debug("deep check failed: %s", row.get("name"), exc_info=True)
        for k in ("H", "C", "D", "P"):
            if stages[k] == -1:
                stages[k] = 0
                break
        return {"ok": False, "stages": stages,
                "lat_ms": int((time.monotonic() - t0) * 1000),
                "err": f"{type(exc).__name__}: {exc}"[:300]}


async def _probe_play_url(url: str, headers: dict | None = None) -> bool:
    import netutil
    hdrs = {"User-Agent": "Mozilla/5.0", "Range": "bytes=0-1023"}
    hdrs.update(_clean_stream_headers(headers))
    hdrs["Range"] = "bytes=0-1023"
    try:
        async with netutil.async_client(timeout=8) as client:
            async with client.stream(
                    "GET", url, headers=hdrs, timeout=8) as r:
                return r.status_code in (200, 206)
    except (OSError, ValueError, RuntimeError, TimeoutError):
        _log.debug("play url probe failed", exc_info=True)
        return False


async def _py_probe_first_episode(row: dict, vod: dict) -> int:
    """py 深检 P 段：detail 首集解直链（直链集直接探，非直链经
    playerContent）后探活；解不出/探不通记 0，不冒充可播。"""
    flags = str(vod.get("vod_play_from") or "").split("$$$")
    groups = str(vod.get("vod_play_url") or "").split("$$$")
    flag, ep_id = "", ""
    for i, group in enumerate(groups):
        for item in group.split("#"):
            if not item.strip():
                continue
            _name, _, cand = item.partition("$")
            ep_id = cand or _name
            flag = flags[i] if i < len(flags) else ""
            break
        if ep_id:
            break
    if not ep_id:
        return 0
    if ep_id.startswith(("http://", "https://")):
        return 1 if await _probe_play_url(ep_id) else 0
    try:
        res = await _py_call(row, "playerContent", [flag, ep_id, []])
    except _POOL_ERRORS:
        _log.debug("py deep playerContent failed: %s", row.get("name"),
                   exc_info=True)
        return 0
    url = res.get("url")
    if isinstance(url, list):
        url = next((str(x) for x in url
                    if str(x).startswith(("http://", "https://"))), "")
    url = str(url or "")
    if not url.startswith(("http://", "https://")):
        return 0
    headers = res.get("header") or res.get("headers") or {}
    if isinstance(headers, str):
        try:
            headers = json.loads(headers)
        except ValueError:
            _log.debug("py deep header parse failed", exc_info=True)
            headers = {}
    ok = await _probe_play_url(
        url, headers if isinstance(headers, dict) else {})
    return 1 if ok else 0


async def _fast_check(config, pool: str, row: dict) -> dict:
    import providers
    stages = {"H": -1, "C": -1, "D": -1, "P": -1}
    if row["kind"] == "py":
        t0 = time.monotonic()
        try:
            home = await _py_call(row, "homeContent", [False], timeout=20)
            alive = bool(home.get("class") or home.get("list"))
            stages["H"] = 1 if alive else 0
            return {"ok": alive, "stages": stages,
                    "lat_ms": int((time.monotonic() - t0) * 1000),
                    "err": "" if alive else "py 首页无分类/无条目"}
        except _POOL_ERRORS as exc:
            _log.debug("py fast check failed: %s", row.get("name"),
                       exc_info=True)
            stages["H"] = 0
            return {"ok": False, "stages": stages,
                    "lat_ms": int((time.monotonic() - t0) * 1000),
                    "err": f"{type(exc).__name__}: {exc}"[:300]}
    src = _config_source(config, row["ext_key"]) if row["ext_key"] else None
    if src is None and row["kind"] == "cms":
        src = {"id": f"pool-{row['id']}", "name": row["name"],
               "api": _cms_api_normalize(row["api"]), "kind": "",
               "enabled": True}
    if src is None:
        return {"ok": None, "stages": stages, "lat_ms": 0,
                "err": "源不在当前配置中"}
    probe = await providers.probe_any_source(src, timeout=8)
    alive = probe.get("alive")
    stages["H"] = 1 if alive else (0 if alive is False else -1)
    return {"ok": alive, "stages": stages,
            "lat_ms": int(probe.get("elapsed_ms") or 0),
            "err": str(probe.get("reason") or probe.get("error") or "")}


async def run_check(config, *, pool: str, ids: list[int] | None,
                    mode: str) -> dict:
    """快测/深测后台任务本体（admin 层经 _managed_task 登记）。"""
    if pool == "local":
        await asyncio.to_thread(sync_local_sources, config.all_sources())
    with _LOCK, _connect(pool) as con:
        rows = [dict(r) for r in con.execute("SELECT * FROM sources")]
    if ids:
        wanted = {int(i) for i in ids}
        rows = [r for r in rows if int(r["id"]) in wanted]
    else:
        rows = [r for r in rows if r["enabled"]]
    if not _task_begin(f"check-{mode}", len(rows)):
        return {"started": False, "reason": "已有源池任务在运行"}
    sem = asyncio.Semaphore(2 if mode == "deep" else 4)
    done = 0
    results = []

    async def one(row):
        nonlocal done
        async with sem:
            if _CANCEL.is_set():
                return
            await _yield_playback()
            view = {"id": int(row["id"]), "ext_key": row["ext_key"] or "",
                    "name": row["name"], "kind": row["kind"],
                    "api": row["api"], "ext": row["ext"] or ""}
            try:
                res = await (_deep_check(config, pool, view)
                             if mode == "deep"
                             else _fast_check(config, pool, view))
            except _POOL_ERRORS as exc:  # 单源异常不打死整轮体检
                _log.debug("pool check failed: %s", view["name"],
                           exc_info=True)
                res = {"ok": False, "stages": {"H": 0}, "lat_ms": 0,
                       "err": f"{type(exc).__name__}: {exc}"}
            rec = await asyncio.to_thread(
                _record_check, pool, view["id"], mode=mode, ok=res["ok"],
                stages=res["stages"], lat_ms=res["lat_ms"], err=res["err"],
                config=config, ext_key=view["ext_key"], name=view["name"])
            done += 1
            _task_progress(done, f"{mode} 体检 {done}/{len(rows)}")
            results.append({"id": view["id"], "name": view["name"],
                            "ok": res["ok"], "err": res["err"],
                            "auto_disabled": rec.get("auto_disabled", False)})

    try:
        await asyncio.gather(*[one(r) for r in rows])
        state = "cancelled" if _CANCEL.is_set() else "done"
        out = {"total": len(rows), "done": done,
               "alive": sum(1 for r in results if r["ok"] is True),
               "dead": sum(1 for r in results if r["ok"] is False),
               "unknown": sum(1 for r in results if r["ok"] is None),
               "auto_disabled": [r["name"] for r in results
                                 if r["auto_disabled"]],
               "results": results}
        await asyncio.to_thread(refresh_export_file, config)
        ended = _task_end(state, out)
        # 全量快速体检（本地池、未指定 ids）正常完成后自动采集启用源
        # 片库，不用再手动点采集；选中/复活（带 ids）、深检、快照池
        # 体检、取消/出错都不触发。采集只采启用源（体检刚自动停用的
        # 不采），页数用上次采集设置。
        if state == "done" and mode == "fast" and not ids \
                and pool == "local":
            pages = int(settings().get("collect_pages") or DEFAULT_PAGES)
            _log.info("sourcepool auto collect after full fast check: "
                      "pages=%d", pages)
            collected = await run_collect(config, ids=None, pages=pages)
            if isinstance(collected, dict) and \
                    collected.get("result") is not None:
                collected["result"]["auto_after_check"] = out
            return collected
        return ended
    except asyncio.CancelledError:
        _task_end("cancelled")
        raise
    except _POOL_ERRORS as exc:  # 任务本体异常也要落终态，不能卡 running
        _log.debug("pool check task failed", exc_info=True)
        return _task_end("error", error=f"{type(exc).__name__}: {exc}"[:300])


def toggle_source(config, pool: str, source_id: int, enabled: bool) -> dict:
    with _LOCK, _connect(pool) as con:
        row = con.execute("SELECT * FROM sources WHERE id=?",
                          (int(source_id),)).fetchone()
        if row is None:
            raise PoolError("源不存在")
        ext_key = row["ext_key"] or ""
        con.execute(
            "UPDATE sources SET enabled=?,"
            "consecFail=CASE WHEN ? THEN 0 ELSE consecFail END WHERE id=?",
            (1 if enabled else 0, 1 if enabled else 0, int(source_id)))
        con.commit()
    synced = False
    if pool == "local" and ext_key and _config_source(config, ext_key):
        synced = bool(config.set_source_enabled(ext_key, bool(enabled)))
        if enabled:
            st = settings()
            save_settings({"auto_disabled": [
                x for x in st["auto_disabled"] if x.get("id") != ext_key]})
    return {"id": int(source_id), "enabled": bool(enabled),
            "config_synced": synced}


def recover_auto_disabled(config) -> dict:
    st = settings()
    done = []
    for item in st["auto_disabled"]:
        sid = str(item.get("id") or "")
        if sid and _config_source(config, sid) and \
                config.set_source_enabled(sid, True):
            done.append(sid)
            with _LOCK, _connect("local") as con:
                con.execute("UPDATE sources SET enabled=1,consecFail=0 "
                            "WHERE ext_key=?", (sid,))
                con.commit()
    save_settings({"auto_disabled": []})
    return {"recovered": done}



# --------------------------------------------------------------- 聚合采集
def norm_title(title: str) -> str:
    return re.sub(r"[\s\-_:：·・,，。!！?？'\"“”‘’()（）\[\]【】]+", "",
                  str(title or "")).lower()


def vid_of(title: str, year: str = "") -> str:
    return "v" + hashlib.md5(
        f"{norm_title(title)}|{str(year or '').strip()}".encode()
    ).hexdigest()[:20]


def cat_of(type_name: str) -> str:
    for kw, cat in _CAT_MAP:
        if kw in (type_name or ""):
            return cat
    return "other"


def upsert_video(con, *, source_id: int, src_vod_id: str, title: str,
                 year: str = "", pic: str = "", type_name: str = "",
                 remarks: str = "", vod_time: str = "",
                 adult: bool = False, audio: bool = False) -> bool:
    """片名+年份合并入库；成人/听书只标记不进浏览（隔离不放宽）。"""
    title = str(title or "").strip()
    if not title or not str(src_vod_id or "").strip():
        return False
    year = str(year or "").strip()[:4]
    vid = vid_of(title, year)
    now = _now_ms()
    is_adult = 1 if adult or _is_adult_text("", type_name) else 0
    is_audio = 1 if audio or _is_audio("", type_name) else 0
    con.execute(
        "INSERT INTO videos(vid,title,normTitle,year,pic,cat,typeName,"
        "remarks,vodTime,srcCount,lastSeen,firstSeen,adult,audio) "
        "VALUES(?,?,?,?,?,?,?,?,?,0,?,?,?,?) "
        "ON CONFLICT(vid) DO UPDATE SET "
        "pic=CASE WHEN videos.pic='' THEN excluded.pic ELSE videos.pic END,"
        "typeName=CASE WHEN videos.typeName='' THEN excluded.typeName "
        "ELSE videos.typeName END,"
        "remarks=CASE WHEN excluded.remarks<>'' THEN excluded.remarks "
        "ELSE videos.remarks END,lastSeen=excluded.lastSeen,"
        "adult=MAX(videos.adult,excluded.adult),"
        "audio=MAX(videos.audio,excluded.audio)",
        (vid, title, norm_title(title), year, str(pic or ""),
         cat_of(type_name), str(type_name or ""), str(remarks or ""),
         str(vod_time or ""), now, now, is_adult, is_audio))
    con.execute(
        "INSERT INTO video_sources(vid,sourceId,srcVodId,title,pic,remarks,"
        "vodTime,lastSeen) VALUES(?,?,?,?,?,?,?,?) "
        "ON CONFLICT(vid,sourceId,srcVodId) DO UPDATE SET "
        "pic=excluded.pic,remarks=excluded.remarks,lastSeen=excluded.lastSeen",
        (vid, int(source_id), str(src_vod_id), title, str(pic or ""),
         str(remarks or ""), str(vod_time or ""), now))
    con.execute(
        "UPDATE videos SET srcCount=(SELECT COUNT(DISTINCT sourceId) "
        "FROM video_sources WHERE vid=?) WHERE vid=?", (vid, vid))
    return True


def _ingest_titles(source_row_id: int, titles, *, type_name: str = "",
                   adult: bool = False) -> int:
    n = 0
    with _LOCK, _connect("local") as con:
        for t in titles or []:
            if upsert_video(
                    con, source_id=source_row_id, src_vod_id=t.vod_id,
                    title=t.title, year=t.year, pic=t.poster,
                    type_name=t.type_name or type_name,
                    remarks=t.remarks, vod_time=t.updated, adult=adult):
                n += 1
        con.commit()
    return n


async def _script_category(src: dict, kind: str, cat_id: str, page: int):
    import netutil
    import providers
    if kind == "drpy":
        import importlib as _il
        drpymod = _il.import_module('drpy')
        site = providers._drpy_site(src)
        fut = netutil.spawn_blocking_source(
            lambda: drpymod.category(site, cat_id, page),
            name="pool-drpy-collect")
        res = await asyncio.wait_for(asyncio.shield(fut), timeout=25)
        return [t for v in providers._drpy_rows(res)
                for t in [providers._drpy_map_item(src, v)] if t.title]
    import importlib as _il
    idjmod = _il.import_module('idj')
    fut = netutil.spawn_blocking_source(
        lambda: idjmod.category(src, cat_id, page), name="pool-idj-collect")
    res = await asyncio.wait_for(asyncio.shield(fut), timeout=25)
    rows = (res.get("items") or res.get("list") or []) \
        if isinstance(res, dict) else []
    return [t for v in rows for t in [providers._idj_map_item(src, v)]
            if t and t.title]


def _py_titles(rows, type_name: str = "") -> list:
    """py 蜘蛛 list 行 -> _ingest_titles 的标题形态。"""
    import types
    out = []
    for v in rows or []:
        if not isinstance(v, dict):
            continue
        title = str(v.get("vod_name") or v.get("name") or "").strip()
        vod_id = str(v.get("vod_id") or v.get("id") or "").strip()
        if not title or not vod_id:
            continue
        out.append(types.SimpleNamespace(
            vod_id=vod_id, title=title,
            year=str(v.get("vod_year") or v.get("year") or ""),
            poster=str(v.get("vod_pic") or v.get("pic") or ""),
            type_name=str(v.get("type_name") or type_name or ""),
            remarks=str(v.get("vod_remarks") or v.get("remarks") or ""),
            updated=str(v.get("vod_time") or v.get("updated") or "")))
    return out


async def _collect_source(config, row: dict, pages: int, progress) -> dict:
    """单源分类采集：每分类 pages 页（0=不限，封顶 MAX_PAGES）。"""
    import providers
    kind, ext_key = row["kind"], row["ext_key"]
    src = _config_source(config, ext_key) if ext_key else None
    if kind != "py" and (src is None or not src.get("enabled", True)):
        return {"name": row["name"], "items": 0, "err": "源未启用/不在配置"}
    if (src and src.get("adult")) or int(row.get("adult") or 0):
        return {"name": row["name"], "items": 0, "err": "成人源隔离：不进聚合采集"}
    if _is_audio(row["name"]):
        return {"name": row["name"], "items": 0, "err": "听书源过滤"}
    page_cap = MAX_PAGES if pages == 0 else max(1, min(MAX_PAGES, pages))
    total = 0
    cats_done = 0
    try:
        if kind == "py":
            # py 蜘蛛采集：homeContent 分类+首页条目，再逐分类翻页
            # categoryContent；extend 经 _py_call 传给蜘蛛 init。
            home = await _py_call(row, "homeContent", [False])
            cats = [{"id": str(c.get("type_id") or ""),
                     "name": str(c.get("type_name") or "")}
                    for c in (home.get("class") or [])
                    if isinstance(c, dict) and c.get("type_id")]
            total += await asyncio.to_thread(
                _ingest_titles, row["id"],
                _py_titles(home.get("list") or []))
            progress(row["name"], total)
            for cat in cats[:MAX_CATS_PER_SOURCE]:
                if _CANCEL.is_set() or total >= MAX_ITEMS_PER_SOURCE:
                    break
                if _is_adult_text(cat["name"]) or _is_audio("", cat["name"]):
                    continue
                for pg in range(1, page_cap + 1):
                    if _CANCEL.is_set():
                        break
                    await _yield_playback()
                    page = await _py_call(
                        row, "categoryContent",
                        [cat["id"], str(pg), False, {}])
                    titles = _py_titles(page.get("list") or [],
                                        type_name=cat["name"])
                    if not titles:
                        break
                    total += await asyncio.to_thread(
                        _ingest_titles, row["id"], titles,
                        type_name=cat["name"])
                    progress(row["name"], total)
                    pagecount = int(page.get("pagecount") or 0)
                    if pagecount and pg >= pagecount:
                        break
                cats_done += 1
        elif kind == "cms":
            data = await _cms_get(src["api"], {"ac": "list", "pg": 1})
            cats = [{"id": str(c.get("type_id") or ""),
                     "name": str(c.get("type_name") or "")}
                    for c in (data.get("class") or [])
                    if isinstance(c, dict) and c.get("type_id")]
            if not cats:
                cats = [{"id": "", "name": ""}]
            for cat in cats[:MAX_CATS_PER_SOURCE]:
                if _CANCEL.is_set() or total >= MAX_ITEMS_PER_SOURCE:
                    break
                if _is_adult_text(cat["name"]) or _is_audio("", cat["name"]):
                    continue
                for pg in range(1, page_cap + 1):
                    if _CANCEL.is_set():
                        break
                    await _yield_playback()
                    params = {"ac": "detail", "pg": pg}
                    if cat["id"]:
                        params["t"] = cat["id"]
                    page = await _cms_get(src["api"], params)
                    rows = page.get("list") or []
                    if not rows:
                        break
                    titles = [t for v in rows if isinstance(v, dict)
                              for t in [providers._map_vod(v, src)] if t]
                    total += await asyncio.to_thread(
                        _ingest_titles, row["id"], titles,
                        type_name=cat["name"])
                    progress(row["name"], total)
                    pagecount = int(page.get("pagecount") or 0)
                    if pagecount and pg >= pagecount:
                        break
                cats_done += 1
        elif kind in ("idj", "guoapp", "drpy"):
            if kind == "drpy":
                home_titles, cats = await providers._drpy_home_fetch(src)
            else:
                home_titles, cats, _m = await providers._idj_home_fetch(src)
            total += await asyncio.to_thread(
                _ingest_titles, row["id"], home_titles)
            for cat in [c for c in cats if c.get("id")][:MAX_CATS_PER_SOURCE]:
                if _CANCEL.is_set() or total >= MAX_ITEMS_PER_SOURCE:
                    break
                if _is_adult_text(cat.get("name", "")) or \
                        _is_audio("", cat.get("name", "")):
                    continue
                for pg in range(1, page_cap + 1):
                    if _CANCEL.is_set():
                        break
                    await _yield_playback()
                    titles = await _script_category(src, kind, cat["id"], pg)
                    if not titles:
                        break
                    total += await asyncio.to_thread(
                        _ingest_titles, row["id"], titles,
                        type_name=cat.get("name", ""))
                    progress(row["name"], total)
                cats_done += 1
        elif kind == "t4":
            import netutil
            import t4 as t4mod
            async with netutil.async_client(timeout=15) as client:
                home = await t4mod.home(client, src)
                cats = [{"id": str(c.get("type_id") or c.get("id") or ""),
                         "name": str(c.get("type_name") or c.get("name") or "")}
                        for c in (home.get("class") or [])
                        if isinstance(c, dict)]
                for cat in [c for c in cats if c["id"]][:MAX_CATS_PER_SOURCE]:
                    if _CANCEL.is_set() or total >= MAX_ITEMS_PER_SOURCE:
                        break
                    if _is_adult_text(cat["name"]) or _is_audio("", cat["name"]):
                        continue
                    for pg in range(1, page_cap + 1):
                        if _CANCEL.is_set():
                            break
                        await _yield_playback()
                        data = await t4mod.category(client, src, cat["id"], pg)
                        rows = data.get("list") or []
                        if not rows:
                            break
                        titles = []
                        for v in rows:
                            if isinstance(v, dict):
                                t = t4mod.map_title(v, src)
                                if t and t.title:
                                    titles.append(t)
                        total += await asyncio.to_thread(
                            _ingest_titles, row["id"], titles,
                            type_name=cat["name"])
                        progress(row["name"], total)
                    cats_done += 1
        elif kind == "dblib":
            import dblib
            offset = 0
            while not _CANCEL.is_set() and total < MAX_ITEMS_PER_SOURCE:
                titles, count = await asyncio.to_thread(
                    dblib.window, src, offset, 200)
                if not titles:
                    break
                total += await asyncio.to_thread(
                    _ingest_titles, row["id"], titles)
                offset += len(titles)
                progress(row["name"], total)
                if offset >= count:
                    break
            cats_done = 1
        else:
            return {"name": row["name"], "items": 0,
                    "err": f"{kind} 源暂不支持采集"}
    except _POOL_ERRORS as exc:  # 单源异常只记该源失败，不打死整轮
        _log.debug("collect failed: %s", row["name"], exc_info=True)
        return {"name": row["name"], "items": total, "cats": cats_done,
                "err": f"{type(exc).__name__}: {exc}"[:300]}
    return {"name": row["name"], "items": total, "cats": cats_done, "err": ""}


async def run_collect(config, *, ids: list[int] | None, pages: int) -> dict:
    """聚合采集单任务：多源并行、边采边入库，可中断，已采保留。

    单源失败/超时只记该源结果跳过；任务本体异常落 error 终态，
    绝不留 state=running 假死（真机 48 启用源采 15 分钟 0 部根因）。
    进度 message 带已完成源数/在采源/累计入库，前端各页签可见。"""
    await asyncio.to_thread(sync_local_sources, config.all_sources())
    with _LOCK, _connect("local") as con:
        rows = [dict(r) for r in con.execute(
            "SELECT * FROM sources WHERE ext_key<>'' AND enabled=1")]
    if ids:
        wanted = {int(i) for i in ids}
        rows = [r for r in rows if int(r["id"]) in wanted]
    if not _task_begin("collect", len(rows)):
        return {"started": False, "reason": "已有源池任务在运行"}
    save_settings({"collect_pages": int(pages)})
    _log.info("sourcepool collect start: sources=%d pages=%d", len(rows),
              int(pages))
    results: list[dict] = []
    sem = asyncio.Semaphore(COLLECT_CONCURRENCY)
    state = {"done": 0, "items": 0, "current": {}}

    def report():
        cur = "、".join(list(state["current"].values())[:4])
        _task_progress(
            state["done"],
            f"采集 {state['done']}/{len(rows)} 源 · 已入库 "
            f"{state['items']} 条" + (f" · 在采：{cur}" if cur else ""))

    async def one(row):
        view = {"id": int(row["id"]), "ext_key": row["ext_key"] or "",
                "name": row["name"], "kind": row["kind"],
                "api": row["api"], "ext": row["ext"] or "",
                "adult": int(row["adult"] or 0)}
        async with sem:
            if _CANCEL.is_set():
                return
            state["current"][view["id"]] = view["name"]
            report()
            seen = {"n": 0}

            def progress(name, total, _seen=seen):
                state["items"] += max(0, int(total) - _seen["n"])
                _seen["n"] = int(total)
                report()

            try:
                res = await asyncio.wait_for(
                    _collect_source(config, view, pages, progress),
                    timeout=COLLECT_SOURCE_BUDGET_S)
            except (asyncio.TimeoutError, TimeoutError):
                _log.debug("collect budget exceeded: %s", view["name"],
                           exc_info=True)
                res = {"name": view["name"], "items": seen["n"],
                       "err": f"单源采集超时（>{int(COLLECT_SOURCE_BUDGET_S)}s）"
                              "已跳过，已入库保留"}
            except _POOL_ERRORS as exc:  # 兜底隔离，整轮不陪葬
                _log.debug("collect source failed: %s", view["name"],
                           exc_info=True)
                res = {"name": view["name"], "items": seen["n"],
                       "err": f"{type(exc).__name__}: {exc}"[:300]}
            # progress 已累计入库数；结果 items 与 seen 取大防重复计
            if int(res.get("items") or 0) > seen["n"]:
                state["items"] += int(res["items"]) - seen["n"]
            results.append(res)
            if res.get("err"):
                _log.warning("sourcepool collect source failed: %s "
                             "items=%s err=%s", view["name"],
                             res.get("items"), res["err"])
            state["current"].pop(view["id"], None)
            state["done"] += 1
            report()

    try:
        report()
        await asyncio.gather(*[one(r) for r in rows])
        out = {"sources": len(rows),
               "items": sum(int(r.get("items") or 0) for r in results),
               "failed": sum(1 for r in results if r.get("err")),
               "pages": int(pages), "results": results}
        _log.info("sourcepool collect end: sources=%d items=%d failed=%d",
                  out["sources"], out["items"], out["failed"])
        return _task_end("cancelled" if _CANCEL.is_set() else "done", out)
    except asyncio.CancelledError:
        _task_end("cancelled")
        raise
    except _POOL_ERRORS as exc:
        _log.debug("collect task failed", exc_info=True)
        return _task_end("error", error=f"{type(exc).__name__}: {exc}"[:300])


# ------------------------------------------------------------- 聚合浏览
_BROWSE_SORTS = {
    "updated": "v.lastSeen",
    "year": "CAST(NULLIF(v.year,'') AS INTEGER)",
    "sources": "v.srcCount",
    "score": "best_score",
    "title": "v.normTitle",
}


def browse(pool: str, *, q: str = "", cat: str = "", page: int = 1,
           page_size: int = 48, sort: str = "updated",
           order: str = "desc") -> dict:
    page = max(1, int(page))
    page_size = max(1, min(120, int(page_size)))
    where = ["adult=0", "audio=0", "cat<>'ts'"]
    args: list = []
    if cat:
        where.append("cat=?")
        args.append(cat)
    needle = norm_title(q)
    if needle:
        where.append("normTitle LIKE ?")
        args.append(f"%{needle}%")
    sql_where = " AND ".join(where)
    sort = sort if sort in _BROWSE_SORTS else "updated"
    sort_col = _BROWSE_SORTS[sort]
    direction = "ASC" if str(order).lower() == "asc" else "DESC"
    with _LOCK, _connect(pool) as con:
        total = con.execute(
            f"SELECT COUNT(*) n FROM videos WHERE {sql_where}",
            args).fetchone()["n"]
        rows = con.execute(
            f"SELECT v.*, (SELECT MAX(s.health) FROM video_sources vs "
            f"JOIN sources s ON s.id=vs.sourceId WHERE vs.vid=v.vid) "
            f"best_score FROM videos v WHERE {sql_where} "
            f"ORDER BY ({sort_col} IS NULL) ASC, {sort_col} {direction}, "
            f"v.lastSeen DESC LIMIT ? OFFSET ?",
            args + [page_size, (page - 1) * page_size]).fetchall()
        cats = {r["cat"]: int(r["n"]) for r in con.execute(
            "SELECT cat,COUNT(*) n FROM videos WHERE adult=0 AND audio=0 "
            "AND cat<>'ts' GROUP BY cat")}
    items = [{"vid": r["vid"], "title": r["title"], "year": r["year"],
              "pic": r["pic"], "cat": r["cat"], "type_name": r["typeName"],
              "remarks": r["remarks"], "src_count": int(r["srcCount"]),
              "best_score": (None if r["best_score"] is None
                             or float(r["best_score"]) < 0
                             else round(float(r["best_score"]), 1))}
             for r in rows
             if not _is_audio("", r["typeName"], r["cat"])
             and not _is_adult_text("", r["typeName"])]
    return {"pool": pool, "total": int(total), "page": page,
            "page_size": page_size, "items": items, "cats": cats,
            "sort": sort, "order": direction.lower()}


def video_detail(pool: str, vid: str, *, allow_adult: bool = False) -> dict:
    with _LOCK, _connect(pool) as con:
        v = con.execute("SELECT * FROM videos WHERE vid=?",
                        (str(vid),)).fetchone()
        if v is None or int(v["audio"]) or v["cat"] == "ts" \
                or _is_audio("", v["typeName"], v["cat"]) \
                or (not allow_adult and (int(v["adult"])
                    or _is_adult_text("", v["typeName"]))):
            raise PoolError("影片不存在或已隔离（成人/听书不进聚合库）")
        lines = []
        for r in con.execute(
                "SELECT vs.*,s.name sname,s.kind skind,s.health score,"
                "s.enabled senabled,s.ext_key ext_key,s.adult sadult "
                "FROM video_sources vs JOIN sources s ON s.id=vs.sourceId "
                "WHERE vs.vid=? ORDER BY s.health DESC", (str(vid),)):
            if _is_audio(r["sname"]) or (int(r["sadult"])
                                         and not allow_adult):
                continue
            score = float(r["score"])
            lines.append({
                "source_row_id": int(r["sourceId"]),
                "source_name": r["sname"], "kind": r["skind"],
                "ext_key": r["ext_key"] or "",
                "src_vod_id": r["srcVodId"], "remarks": r["remarks"],
                "enabled": bool(r["senabled"]),
                "score": None if score < 0 else round(score, 1),
                "playable": True,
                "note": "py 运行时解析播放"
                        if r["skind"] == "py" else "点播回源取线路",
            })
    return {"vid": v["vid"], "title": v["title"], "year": v["year"],
            "pic": v["pic"], "cat": v["cat"], "type_name": v["typeName"],
            "remarks": v["remarks"], "lines": lines}


# ------------------------------------------------------------- py 运行时
async def _py_call(row: dict, method: str, args: list, *,
                   timeout: float = 30.0) -> dict:
    """沙盒子进程调 py 蜘蛛方法；错误转 PoolError 明示。

    sources.ext 列作为 extend 传给蜘蛛 init(extend)（TVBox py 源
    的站点配置/令牌都在 ext 里，丢了蜘蛛初始化即失败）。"""
    import py_spider
    try:
        return await py_spider.call(
            str(row.get("api") or ""), method, args,
            extend=str(row.get("ext") or ""), timeout=timeout)
    except py_spider.PySpiderError as exc:
        raise PoolError(str(exc)) from exc


def _py_source_row(pool: str, source_row_id: int) -> dict:
    with _LOCK, _connect(pool) as con:
        row = con.execute("SELECT * FROM sources WHERE id=?",
                          (int(source_row_id),)).fetchone()
    if row is None:
        raise PoolError("py 线路源不存在")
    return dict(row)


_POOLPY_TTL = 6 * 3600


def _poolpy_key() -> bytes:
    return hashlib.sha256(
        ("poolpy:" + export_token()).encode()).digest()


def _poolpy_url(pool: str, source_row_id: int, flag: str,
                ep_id: str) -> str:
    """py 集令牌：HMAC 签名 + 6 小时过期，伪造/篡改/过期一律拒。

    无签名时任何人可构造 poolpy:// 指向任意源行/集 id 让服务端
    跑蜘蛛解析；签名密钥与 stream 代理同源（export_token 派生、
    域分隔）。旧无签名令牌升级后失效，重新打开详情即重新签发。
    """
    payload = {"pool": pool, "sid": int(source_row_id),
               "flag": flag, "id": ep_id,
               "exp": int(time.time()) + _POOLPY_TTL}
    raw = base64.urlsafe_b64encode(json.dumps(
        payload, ensure_ascii=False).encode()).decode().rstrip("=")
    sig = hmac.new(_poolpy_key(), f"poolpy.{raw}".encode(),
                   hashlib.sha256).hexdigest()[:32]
    return f"poolpy://{raw}.{sig}"


def parse_poolpy_url(url: str) -> dict | None:
    if not str(url or "").startswith("poolpy://"):
        return None
    body = str(url)[len("poolpy://"):]
    raw, dot, sig = body.rpartition(".")
    if not dot or not raw or not sig:
        return None
    want = hmac.new(_poolpy_key(), f"poolpy.{raw}".encode(),
                    hashlib.sha256).hexdigest()[:32]
    if not hmac.compare_digest(want, sig):
        _log.debug("poolpy url signature invalid")
        return None
    try:
        data = json.loads(base64.urlsafe_b64decode(
            raw + "=" * (-len(raw) % 4)).decode())
    except (ValueError, UnicodeDecodeError):
        _log.debug("poolpy url parse failed", exc_info=True)
        return None
    if not isinstance(data, dict):
        return None
    try:
        exp = int(data.get("exp") or 0)
        sid = int(data.get("sid") or 0)
    except (TypeError, ValueError):
        return None
    if exp < int(time.time()) or sid <= 0 \
            or data.get("pool") not in ("local", "snapshot") \
            or not isinstance(data.get("flag"), str) \
            or not isinstance(data.get("id"), str):
        return None
    return data


async def _resolve_py_line(pool: str, detail: dict, line: dict) -> dict:
    """py 线路详情：detailContent 取选集，非直链集编码 poolpy://
    令牌，播放时再调 playerContent 解析（不逐集预解析）。"""
    row = _py_source_row(pool, line["source_row_id"])
    if int(row.get("adult") or 0):
        raise PoolError("成人源隔离：不回源播放")
    det = await _py_call(row, "detailContent", [[line["src_vod_id"]]])
    rows = det.get("list") or []
    if not rows or not isinstance(rows[0], dict):
        raise PoolError("py 回源详情为空")
    vod = rows[0]
    flags = str(vod.get("vod_play_from") or "").split("$$$")
    urls = str(vod.get("vod_play_url") or "").split("$$$")
    episodes = []
    for i, group in enumerate(urls):
        flag = flags[i] if i < len(flags) and flags[i] else \
            line["source_name"]
        for item in group.split("#"):
            if not item.strip():
                continue
            name, _, ep_id = item.partition("$")
            if not ep_id:
                name, ep_id = "", name
            direct = ep_id.startswith(("http://", "https://"))
            episodes.append({
                "line": flag, "name": name,
                "url": ep_id if direct else _poolpy_url(
                    pool, line["source_row_id"], flag, ep_id),
                "direct": direct,
                "play_url": sign_stream_url(ep_id) if direct else "",
                "py_flag": flag, "py_id": ep_id,
                "note": "" if direct else "py 运行时解析"})
    if not episodes:
        raise PoolError("py 回源详情无选集")
    return {"playable": True,
            "title": str(vod.get("vod_name") or detail["title"]),
            "source_name": line["source_name"],
            "episodes": episodes[:2000]}


async def py_play(pool: str, source_row_id: int, flag: str,
                  ep_id: str) -> dict:
    """playerContent 解析单集直链（浏览器播放/飞牛点播共用）。"""
    row = _py_source_row(pool, source_row_id)
    if int(row.get("adult") or 0):
        raise PoolError("成人源隔离：不回源播放")
    res = await _py_call(row, "playerContent", [flag, ep_id, []])
    url = res.get("url")
    if isinstance(url, list):
        url = next((str(x) for x in url
                    if str(x).startswith(("http://", "https://"))), "")
    url = str(url or "")
    if not url.startswith(("http://", "https://")):
        raise PoolError("py playerContent 未解出直链")
    headers = res.get("header") or res.get("headers") or {}
    if isinstance(headers, str):
        try:
            headers = json.loads(headers)
        except ValueError:
            _log.debug("py player header parse failed", exc_info=True)
            headers = {}
    headers = headers if isinstance(headers, dict) else {}
    # 浏览器播放：防盗链 header 签进代理链接（签名覆盖，篡改拒）；
    # 飞牛路径仍由 resolve_line 把 headers 原样带给播放链，不回退。
    return {"url": url, "headers": headers,
            "play_url": sign_stream_url(url, headers),
            "parse": res.get("parse")}


async def resolve_line(config, pool: str, vid: str,
                       source_row_id: int, *,
                       allow_adult: bool = False) -> dict:
    """点播回源：实时拉该源详情选集（不走竞速、不改播放逻辑）。"""
    import providers
    detail = video_detail(pool, vid, allow_adult=allow_adult)
    line = next((x for x in detail["lines"]
                 if x["source_row_id"] == int(source_row_id)), None)
    if line is None:
        raise PoolError("线路不存在")
    if line["kind"] == "py":
        return await _resolve_py_line(pool, detail, line)
    src = _config_source(config, line["ext_key"]) if line["ext_key"] else None
    if src is None and line["kind"] == "cms":
        with _LOCK, _connect(pool) as con:
            row = con.execute("SELECT api FROM sources WHERE id=?",
                              (int(source_row_id),)).fetchone()
        src = {"id": f"pool-{source_row_id}", "name": line["source_name"],
               "api": _cms_api_normalize(row["api"] if row else ""),
               "kind": "", "enabled": True}
    if src is None:
        raise PoolError("源不在当前配置中，无法回源")
    if src.get("adult") and not allow_adult:
        raise PoolError("成人源隔离：不回源播放")
    title = await providers.fetch_title_detail(
        src, line["src_vod_id"], timeout=20)
    if title is None or not title.sources:
        raise PoolError("回源详情无可播线路")
    episodes = []
    for line_name, eps in (title.sources or {}).items():
        for ep in eps or []:
            url = str(getattr(ep, "url", "") or "")
            episodes.append({
                "line": line_name,
                "name": str(getattr(ep, "title", "") or ""),
                "url": url if url.startswith(("http://", "https://")) else "",
                "direct": url.startswith(("http://", "https://")),
                "play_url": (sign_stream_url(
                                 url, getattr(ep, "headers", None))
                             if url.startswith(("http://", "https://"))
                             else ""),
                "note": "" if url.startswith(("http://", "https://"))
                        else "需插件解析，请在飞牛内打开该源播放"})
    return {"playable": any(e["direct"] for e in episodes),
            "title": title.title, "source_name": line["source_name"],
            "episodes": episodes[:500]}


# ------------------------------------------------- 浏览器内播放流代理
_STREAM_TTL = 6 * 3600
# 播放防盗链头白名单：蜘蛛 playerContent 返回的 header 只放行这些
# 安全头进签名代理（Host/Range/Connection 等一律丢，防请求走私）。
_STREAM_HEADER_WHITELIST = {
    "referer": "Referer", "user-agent": "User-Agent",
    "cookie": "Cookie", "origin": "Origin", "accept": "Accept",
    "accept-language": "Accept-Language",
}


def _clean_stream_headers(headers) -> dict:
    """清洗播放 header：白名单 + 去 CRLF + 限长，键名规范化。"""
    out = {}
    if not isinstance(headers, dict):
        return out
    for key, value in headers.items():
        canon = _STREAM_HEADER_WHITELIST.get(str(key or "").strip().lower())
        if not canon or canon in out:
            continue
        val = str(value or "").replace("\r", " ").replace("\n", " ") \
            .strip()[:1024]
        if val:
            out[canon] = val
    return out


def _stream_key() -> bytes:
    return hashlib.sha256(
        ("pool-stream:" + export_token()).encode()).digest()


def sign_stream_url(url: str, headers: dict | None = None) -> str:
    """聚合选集 -> 管理台内嵌播放器代理地址（签名+过期，防盗用）。

    headers（防盗链 Referer/UA/Cookie 等白名单头）编码进链接且
    被签名覆盖，stream 端点验签后回源时带上；无 header 时与旧
    链接格式一致。"""
    exp = int(time.time()) + _STREAM_TTL
    raw = base64.urlsafe_b64encode(str(url).encode()).decode().rstrip("=")
    clean = _clean_stream_headers(headers)
    if not clean:
        sig = hmac.new(_stream_key(), f"{exp}.{raw}".encode(),
                       hashlib.sha256).hexdigest()[:32]
        return (f"/v/api/ext/sourcepool/stream?u={quote(raw)}"
                f"&exp={exp}&sig={sig}")
    h = base64.urlsafe_b64encode(json.dumps(
        clean, ensure_ascii=False, sort_keys=True).encode()
    ).decode().rstrip("=")
    sig = hmac.new(_stream_key(), f"{exp}.{raw}.{h}".encode(),
                   hashlib.sha256).hexdigest()[:32]
    return (f"/v/api/ext/sourcepool/stream?u={quote(raw)}"
            f"&exp={exp}&h={quote(h)}&sig={sig}")


def verify_stream_url_full(raw: str, exp: str, sig: str,
                           h: str = "") -> tuple[str, dict]:
    """验签返回 (url, headers)；header 被签名覆盖，篡改即拒。"""
    try:
        exp_i = int(exp or 0)
    except ValueError:
        raise PoolError("播放链接无效") from None
    if exp_i < int(time.time()):
        raise PoolError("播放链接已过期，请重新点播回源")
    material = f"{exp_i}.{raw}.{h}" if h else f"{exp_i}.{raw}"
    want = hmac.new(_stream_key(), material.encode(),
                    hashlib.sha256).hexdigest()[:32]
    if not hmac.compare_digest(want, str(sig or "")):
        raise PoolError("播放链接签名无效")
    try:
        pad = "=" * (-len(raw) % 4)
        url = base64.urlsafe_b64decode(raw + pad).decode()
    except (ValueError, UnicodeDecodeError):
        raise PoolError("播放链接无效") from None
    if not url.startswith(("http://", "https://")):
        raise PoolError("播放链接无效")
    headers = {}
    if h:
        try:
            pad = "=" * (-len(h) % 4)
            decoded = json.loads(
                base64.urlsafe_b64decode(h + pad).decode())
        except (ValueError, UnicodeDecodeError):
            raise PoolError("播放链接无效") from None
        headers = _clean_stream_headers(decoded)
    return url, headers


def verify_stream_url(raw: str, exp: str, sig: str, h: str = "") -> str:
    return verify_stream_url_full(raw, exp, sig, h)[0]


_URI_ATTR = re.compile(r'URI="([^"]+)"')


def rewrite_playlist(text: str, base_url: str,
                     headers: dict | None = None) -> str:
    """m3u8 分片/密钥/子清单 URI 全改走签名代理（跨域/防盗链）。

    headers 继承到子清单/分片/密钥的签名链接，防盗链校验在
    每一跳都带上。"""
    out = []
    for line in str(text or "").splitlines():
        stripped = line.strip()
        if not stripped:
            out.append(line)
        elif stripped.startswith("#"):
            out.append(_URI_ATTR.sub(
                lambda m: 'URI="' + sign_stream_url(
                    urljoin(base_url, m.group(1)), headers) + '"', line))
        else:
            out.append(sign_stream_url(
                urljoin(base_url, stripped), headers))
    return "\n".join(out) + "\n"


async def reverse_lookup(config, title: str) -> dict:
    """反查兜底：向本地启用非成人源实时搜同名片（限健康靠前 12 源）。"""
    import providers
    import sourcehealth
    title = str(title or "").strip()
    if not title:
        raise PoolError("片名为空")
    sources = [s for s in config.enabled_sources()
               if not s.get("adult")
               and kind_of(s) not in ("zhibo", POOLCAT_KIND)]
    sources.sort(key=lambda s: sourcehealth.weight(str(s.get("id") or "")))
    sources = sources[:12]
    found = await providers.search_all(title, sources=sources,
                                       timeout=20)
    out = []
    for t in found or []:
        out.append({"title": t.title, "year": t.year, "poster": t.poster,
                    "provider": t.provider, "vod_id": t.vod_id,
                    "remarks": t.remarks,
                    "lines": list((t.sources or {}).keys())})
    return {"title": title, "searched_sources": len(sources),
            "items": out[:30]}


# --------------------------------------------------------------- 快照双池
_REQUIRED_TABLES = {
    "sources": {"id", "name", "api", "kind", "enabled", "health"},
    "checks": {"sourceId", "ts", "ok"},
    "videos": {"vid", "title", "normTitle", "year", "cat", "srcCount"},
    "video_sources": {"vid", "sourceId", "srcVodId"},
    "meta": {"k", "v"},
}


def validate_snapshot(path: Path) -> dict:
    """校验快照：quick_check + 表结构 + meta 版本/行数核对。"""
    try:
        con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)
    except sqlite3.Error as exc:
        raise PoolError(f"快照不是有效 SQLite：{exc}") from exc
    try:
        check = con.execute("PRAGMA quick_check").fetchone()
        if not check or str(check[0]).lower() != "ok":
            raise PoolError(f"快照 quick_check 失败：{check}")
        counts = {}
        for table, cols in _REQUIRED_TABLES.items():
            have = {r[1] for r in con.execute(f"PRAGMA table_info({table})")}
            if not have:
                raise PoolError(f"快照缺表 {table}")
            missing = cols - have
            if missing:
                raise PoolError(f"快照表 {table} 缺列 {sorted(missing)}")
            counts[table] = int(con.execute(
                f"SELECT COUNT(*) FROM {table}").fetchone()[0])
        meta = {str(k): str(v) for k, v in
                con.execute("SELECT k,v FROM meta")}
        version = meta.get("snapshot_version", "")
        if not version:
            raise PoolError("快照缺 meta.snapshot_version")
        for key in ("sources", "videos", "video_sources"):
            declared = meta.get(key, "")
            if declared.isdigit() and int(declared) != counts[key]:
                raise PoolError(
                    f"快照行数不符：meta {key}={declared} 实际 {counts[key]}")
        if counts["videos"] <= 0:
            raise PoolError("快照影片数为 0，拒绝换库")
        return {"meta": meta, "counts": counts}
    except sqlite3.Error as exc:
        raise PoolError(f"快照校验失败：{exc}") from exc
    finally:
        con.close()


def import_snapshot_bytes(data: bytes, filename: str = "") -> dict:
    """上传/下载快照落盘：解压→校验→备份旧库→原子换库→重开核对回滚。"""
    if not data:
        raise PoolError("快照内容为空")
    if len(data) > MAX_SNAPSHOT_BYTES:
        raise PoolError("快照超过 300MB 上限")
    raw = data
    if data[:2] == b"\x1f\x8b" or str(filename).endswith(".gz"):
        try:
            raw = gzip.decompress(data)
        except (OSError, EOFError) as exc:
            raise PoolError(f"快照 gzip 解压失败：{exc}") from exc
    if len(raw) > MAX_SNAPSHOT_BYTES:
        raise PoolError("快照解压后超过 300MB 上限")
    if not raw.startswith(b"SQLite format 3\x00"):
        raise PoolError("快照不是 SQLite 文件")
    d = state_dir()
    d.mkdir(parents=True, exist_ok=True)
    tmp = d / f".snapshot.tmp.{os.getpid()}.{secrets.token_hex(4)}.db"
    target = db_path("snapshot")
    backup = d / "snapshot.db.bak"
    try:
        tmp.write_bytes(raw)
        info = validate_snapshot(tmp)
        with _LOCK:
            had_old = target.exists()
            if had_old:
                shutil.copy2(target, backup)
            try:
                os.replace(tmp, target)
                # 补本地列（ext_key/adult/audio）并标记成人/听书
                with _connect("snapshot") as con:
                    con.execute(
                        "UPDATE videos SET audio=1 WHERE cat='ts'")
                    con.execute(
                        "UPDATE sources SET adult=1 WHERE name LIKE '%成人%' "
                        "OR name LIKE '%伦理%' OR name LIKE '%福利%'")
                    con.commit()
                recheck = validate_snapshot(target)
            except (OSError, sqlite3.Error, PoolError) as exc:
                _log.debug("snapshot swap failed, rollback", exc_info=True)
                if had_old and backup.exists():
                    os.replace(backup, target)
                elif target.exists():
                    target.unlink()
                raise PoolError(f"快照换库失败已回滚：{exc}") from exc
        save_settings({"active_pool": "snapshot",
                       "last_snapshot_sync": time.time()})
        return {"ok": True, "counts": recheck["counts"],
                "meta": {k: recheck["meta"].get(k, "") for k in
                         ("snapshot_version", "exported_at", "generator")},
                "backup": bool(had_old), "pool": "snapshot"}
    finally:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            _log.debug("snapshot tmp cleanup failed", exc_info=True)


async def download_snapshot(url: str) -> dict:
    url = str(url or "").strip()
    if not url.startswith(("http://", "https://")):
        raise PoolError("快照地址需以 http(s):// 开头")
    if not _task_begin("snapshot", 1):
        return {"started": False, "reason": "已有源池任务在运行"}
    try:
        import netutil
        chunks, total = [], 0
        async with netutil.async_client(timeout=120) as client:
            async with client.stream("GET", url, timeout=120) as r:
                if r.status_code != 200:
                    raise PoolError(f"快照下载 HTTP {r.status_code}")
                async for chunk in r.aiter_bytes():
                    total += len(chunk)
                    if total > MAX_SNAPSHOT_BYTES:
                        raise PoolError("快照超过 300MB 上限")
                    chunks.append(chunk)
                    if _CANCEL.is_set():
                        raise PoolError("已取消")
        save_settings({"snapshot_url": url})
        result = await asyncio.to_thread(
            import_snapshot_bytes, b"".join(chunks), url)
        _task_progress(1, "快照已更新并切到快照池")
        return _task_end("done", result)
    except asyncio.CancelledError:
        _task_end("cancelled")
        raise
    except _POOL_ERRORS as exc:  # httpx 等异常也要落 error 终态不假死
        _log.debug("snapshot download failed", exc_info=True)
        return _task_end("error", None,
                         f"{type(exc).__name__}: {exc}"[:300])


def switch_pool(pool: str) -> dict:
    if pool not in ("local", "snapshot"):
        raise PoolError("pool 须为 local/snapshot")
    if pool == "snapshot" and not db_path("snapshot").exists():
        raise PoolError("尚无快照池，先填地址更新或上传 .db.gz")
    save_settings({"active_pool": pool})
    return {"active_pool": pool}



# ------------------------------------------------------- 聚合分流到各库
def adult_lib_on(config=None) -> bool:
    """成人库门控：沿用现有开关，默认关不建不显不播。"""
    try:
        import features
        if not features.ADULT:
            return False
    except (ImportError, AttributeError):
        _log.debug("features ADULT check failed", exc_info=True)
        return False
    try:
        if config is not None:
            return bool(config.read("welfare_library_enabled", False))
        from config import config as _cfg
        return bool(_cfg.read("welfare_library_enabled", False))
    except (ImportError, AttributeError, TypeError, ValueError):
        _log.debug("welfare_library_enabled read failed", exc_info=True)
        return False


def _cat_where(cat: str) -> tuple[str, list]:
    if cat == "adult":
        # 成人数库：成人标记/成人分类，听书仍过滤
        return ("audio=0 AND cat<>'ts' AND (adult=1 OR typeName LIKE "
                "'%成人%' OR typeName LIKE '%伦理%' OR typeName LIKE "
                "'%福利%' OR typeName LIKE '%午夜%')"), []
    return "adult=0 AND audio=0 AND cat=?", [cat]


def cat_lib_counts(pool: str = "") -> dict:
    pool = pool if pool in ("local", "snapshot") else active_pool()
    out = {cat: 0 for cat in CAT_LIBS}
    with _LOCK, _connect(pool) as con:
        # 单次分组扫描（7.5万部实测逐类8查74ms→单查约15ms，
        # standalone_sources_active 每请求都走这里）
        for r in con.execute(
                "SELECT cat, COUNT(*) n FROM videos "
                "WHERE adult=0 AND audio=0 GROUP BY cat"):
            if r["cat"] in out:
                out[r["cat"]] = int(r["n"])
        where, args = _cat_where("adult")
        out["adult"] = int(con.execute(
            f"SELECT COUNT(*) n FROM videos WHERE {where}",
            args).fetchone()["n"])
    return out


def sync_category_libs(config) -> dict:
    """把聚合分类登记为 poolcat 源行（standalone=False）。

    数据分流进现有虚拟库卡，不再出「源池·分类」独立库卡；
    源行只作详情回源定位。关分流或成人开关关时对应行
    enabled=False（不分流、数据保留）。空分类不启用。
    """
    counts = cat_lib_counts()
    on = bool(settings().get("cat_libs_enabled", True))
    adult_on = adult_lib_on(config)
    sources = config.all_sources()
    by_id = {str(s.get("id") or ""): s for s in sources}
    changed = False
    libs = []
    for cat, name in CAT_LIBS.items():
        sid = f"poolcat-{cat}"
        enabled = bool(on and counts.get(cat, 0) > 0
                       and (cat != "adult" or adult_on))
        row = {"id": sid, "name": name, "api": f"poolcat://{cat}",
               "kind": POOLCAT_KIND, "pool_cat": cat,
               "standalone": False, "enabled": enabled,
               "adult": cat == "adult"}
        old = by_id.get(sid)
        if old is None:
            sources.append(row)
            changed = True
        elif any(old.get(k) != v for k, v in row.items()):
            old.update(row)
            changed = True
        libs.append({"cat": cat, "name": name, "count": counts.get(cat, 0),
                     "enabled": enabled, "adult": cat == "adult"})
    if changed:
        config.set_sources(sources)
    return {"enabled": on, "adult_on": adult_on, "libs": libs,
            "pool": active_pool()}


def _pool_title(row, provider: str, cat: str):
    import providers
    return providers.OnlineTitle(
        provider=provider, vod_id=str(row["vid"]),
        title=str(row["title"] or ""), type_name=str(row["typeName"] or ""),
        year=str(row["year"] or ""), area="", updated="",
        remarks=str(row["remarks"] or ""), score="",
        poster=str(row["pic"] or ""), overview="", actor="",
        director="", sources={},
        locator={"kind": POOLCAT_KIND, "source_id": provider,
                 "pool_cat": cat, "vod_id": str(row["vid"]),
                 "adult": cat == "adult"})


def cat_lib_window(src: dict, offset: int, limit: int, *,
                   keyword: str = "") -> tuple[list, int]:
    """分流库窗口：当前池该分类分页（成人库开关关时恒空）。"""
    cat = str(src.get("pool_cat") or "")
    if cat not in CAT_LIBS or not src.get("enabled", True):
        return [], 0
    if not settings().get("cat_libs_enabled", True):
        return [], 0
    if cat == "adult" and not adult_lib_on():
        return [], 0
    where, args = _cat_where(cat)
    needle = norm_title(keyword)
    if needle:
        where += " AND normTitle LIKE ?"
        args = args + [f"%{needle}%"]
    pool = active_pool()
    with _LOCK, _connect(pool) as con:
        total = int(con.execute(
            f"SELECT COUNT(*) n FROM videos WHERE {where}",
            args).fetchone()["n"])
        rows = con.execute(
            f"SELECT * FROM videos WHERE {where} "
            "ORDER BY lastSeen DESC LIMIT ? OFFSET ?",
            args + [max(1, int(limit)), max(0, int(offset))]).fetchall()
    sid = str(src.get("id") or f"poolcat-{cat}")
    items = [_pool_title(r, sid, cat) for r in rows
             if not _is_audio("", r["typeName"], r["cat"])
             and (cat == "adult"
                  or not _is_adult_text("", r["typeName"]))]
    return items, total


def cat_lib_search(src: dict, keyword: str, limit: int = 50) -> list:
    items, _total = cat_lib_window(src, 0, limit, keyword=keyword)
    return items


def cat_lib_count(src: dict) -> int:
    _items, total = cat_lib_window(src, 0, 1)
    return total


def _pool_src_for_catalog(ccat: str) -> dict | None:
    cat = CATALOG_TO_POOL.get(str(ccat or ""))
    if not cat:
        return None
    return {"id": f"poolcat-{cat}", "name": CAT_LIBS[cat],
            "api": f"poolcat://{cat}", "kind": POOLCAT_KIND,
            "pool_cat": cat, "standalone": False, "enabled": True,
            "adult": cat == "adult"}


def catalog_pool_count(ccat: str) -> int:
    """现有虚拟库卡应并入的源池条数（成人福利关恒 0）。"""
    src = _pool_src_for_catalog(ccat)
    return cat_lib_count(src) if src else 0


def catalog_pool_counts() -> dict:
    """{catalog大类: 源池条数}，一次分组扫描。"""
    if not settings().get("cat_libs_enabled", True):
        return {}
    counts = cat_lib_counts()
    out = {}
    for cat, ccat in POOL_TO_CATALOG.items():
        if cat == "adult" and not adult_lib_on():
            continue
        if counts.get(cat, 0):
            out[ccat] = int(counts[cat])
    return out


def catalog_pool_window(ccat: str, offset: int, limit: int, *,
                        keyword: str = "") -> tuple[list, int]:
    """虚拟库卡窗口的源池段：当前池对应分类分页。"""
    src = _pool_src_for_catalog(ccat)
    if not src:
        return [], 0
    return cat_lib_window(src, offset, limit, keyword=keyword)


def catalog_pool_posters(ccat: str, limit: int = 8) -> list:
    items, _n = catalog_pool_window(ccat, 0, max(1, limit))
    return [t.poster for t in items if t.poster][:limit]


def merge_positions(offset: int, limit: int, catalog_total: int,
                    pool_total: int) -> list:
    """虚拟库卡合并序：catalog 与源池 1:1 交错，一边耗尽后接余量。

    返回 [(side, idx)]，side='c' 现有虚拟库 / 'p' 源池段。
    分页按合并序切，跨页不重不漏（两侧各自按 idx 取窗）。
    """
    ct, pt = max(0, int(catalog_total)), max(0, int(pool_total))
    paired = min(ct, pt)
    out = []
    for pos in range(max(0, int(offset)),
                     max(0, int(offset)) + max(0, int(limit))):
        if pos >= ct + pt:
            break
        if pos < 2 * paired:
            out.append(("c" if pos % 2 == 0 else "p", pos // 2))
        elif ct > pt:
            out.append(("c", paired + pos - 2 * paired))
        else:
            out.append(("p", paired + pos - 2 * paired))
    return out


async def cat_lib_detail(config, src: dict, vid: str):
    """分流库详情：按健康分逐线路回源取选集，首条可播即成详情。

    成人库仅成人开关开时可达（窗口/注册已门控，这里再拦一层）；
    py 线路经沙盒子进程解析，全不可播回无线路标题不冒充可播。
    """
    import providers
    cat = str(src.get("pool_cat") or "")
    if cat not in CAT_LIBS:
        return None
    allow_adult = cat == "adult"
    if allow_adult and not adult_lib_on(config):
        return None
    pool = active_pool()
    try:
        detail = video_detail(pool, vid, allow_adult=allow_adult)
    except PoolError:
        return None
    # 分类归属校验：防拿短剧 vid 从电影库打开串库（成人同理）
    if allow_adult:
        pass
    elif detail["cat"] != cat:
        return None
    sid = str(src.get("id") or f"poolcat-{cat}")
    title = providers.OnlineTitle(
        provider=sid, vod_id=str(vid), title=detail["title"],
        type_name=detail["type_name"], year=detail["year"], area="",
        updated="", remarks=detail["remarks"], score="",
        poster=detail["pic"], overview="", actor="", director="",
        sources={},
        locator={"kind": POOLCAT_KIND, "source_id": sid,
                 "pool_cat": cat, "vod_id": str(vid),
                 "adult": allow_adult})
    for line in detail["lines"]:
        if not line["playable"] or not line["enabled"]:
            continue
        try:
            got = await resolve_line(
                config, pool, vid, line["source_row_id"],
                allow_adult=allow_adult)
        except (PoolError, RuntimeError, TimeoutError, OSError,
                ValueError) as exc:
            _log.debug("poolcat resolve failed vid=%s line=%s: %s",
                       vid, line["source_name"], exc)
            continue
        eps = [providers.Episode(
            title=e["name"] or f"第{i + 1}集", url=e["url"],
            direct=bool(e.get("direct")))
            for i, e in enumerate(got.get("episodes") or [])
            if e.get("url") and (e.get("direct")
                                 or e["url"].startswith("poolpy://"))]
        if eps:
            title.sources[line["source_name"]] = eps
            break
    return title


# --------------------------------------------------------------- 导出订阅
def export_tvbox(config, *, pool: str = "",
                 min_score: float | None = None) -> tuple[dict, dict]:
    """启用+存活+健康分>=阈值 → TVBox JSON（CMS type1 / py type3）。

    idj/guoapp/drpy/T4/本地 .db 无标准 TVBox 可移植形态，计数排除并明示，
    不冒充可导入。成人源不导出。"""
    pool = pool if pool in ("local", "snapshot") else active_pool()
    threshold = float(settings()["export_min_score"]
                      if min_score is None else min_score)
    if pool == "local" and config is not None:
        sync_local_sources(config.all_sources())
    sites, excluded = [], {}
    with _LOCK, _connect(pool) as con:
        rows = [dict(r) for r in con.execute(
            "SELECT * FROM sources WHERE enabled=1 AND lastOk=1 "
            "AND health>=? ORDER BY health DESC", (threshold,))]
    for row in rows:
        if int(row["adult"]) or _is_adult_text(row["name"]):
            excluded["adult"] = excluded.get("adult", 0) + 1
            continue
        if _is_audio(row["name"]):
            excluded["audio"] = excluded.get("audio", 0) + 1
            continue
        kind, api = row["kind"], str(row["api"] or "").strip()
        if kind == "cms" and api.startswith(("http://", "https://")):
            sites.append({
                "key": f"pool_{row['ext_key'] or row['id']}",
                "name": row["name"], "type": 1,
                "api": _cms_api_normalize(api),
                "searchable": 1, "quickSearch": 1, "filterable": 1})
        elif kind == "py" and api.startswith(("http://", "https://")):
            site = {
                "key": f"pool_py_{row['id']}", "name": row["name"],
                "type": 3, "api": api,
                "searchable": 1, "quickSearch": 1, "filterable": 1}
            if row["ext"]:
                site["ext"] = row["ext"]
            sites.append(site)
        else:
            excluded[kind] = excluded.get(kind, 0) + 1
    doc = {"sites": sites}
    meta = {"pool": pool, "min_score": threshold, "count": len(sites),
            "excluded": excluded, "generated_at": time.time()}
    return doc, meta


def refresh_export_file(config) -> dict:
    doc, meta = export_tvbox(config)
    state_dir().mkdir(parents=True, exist_ok=True)
    statejson.atomic_write_json(state_dir() / "export.json", doc)
    save_settings({"last_export_at": meta["generated_at"]})
    return meta


def export_token() -> str:
    token = str(settings().get("export_token") or "")
    if not token:
        token = secrets.token_urlsafe(24)
        save_settings({"export_token": token})
    return token


def export_info(config, base_url: str) -> dict:
    meta = refresh_export_file(config)
    base = str(base_url or "").rstrip("/")
    url = f"{base}/v/api/ext/sourcepool/export.json?token={export_token()}"
    qr = ""
    try:
        import base64
        import sys
        vendor = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                              "_vendor")
        if os.path.isdir(vendor) and vendor not in sys.path:
            sys.path.insert(0, vendor)
        import segno
        buf = io.BytesIO()
        segno.make(url, error="m").save(buf, kind="png", scale=6, border=3)
        qr = "data:image/png;base64," + base64.b64encode(
            buf.getvalue()).decode()
    except (ImportError, OSError, ValueError) as exc:
        _log.debug("export qr failed", exc_info=True)
        qr = ""
    return {**meta, "url": url, "qr_png": qr}


# --------------------------------------------------------------- 定时任务
async def periodic_loop(config, stop: asyncio.Event) -> None:
    """定时快检自动刷新导出 + 每日快照同步（设置开关控制，默认关）。

    挂载点在 app_lifespan 一行；本循环只读源池设置，不改现有逻辑。"""
    while not stop.is_set():
        try:
            await asyncio.sleep(60)
            await asyncio.to_thread(sync_category_libs, config)
            st = settings()
            now = time.time()
            minutes = int(st.get("auto_check_minutes") or 0)
            if minutes and not task_busy() and \
                    now - float(st.get("last_auto_check") or 0) >= \
                    max(10, min(360, minutes)) * 60:
                save_settings({"last_auto_check": now})
                await run_check(config, pool=active_pool(), ids=None,
                                mode="fast")
            if st.get("snapshot_auto_daily") and st.get("snapshot_url") \
                    and not task_busy() and \
                    now - float(st.get("last_snapshot_sync") or 0) >= 86400:
                await download_snapshot(str(st["snapshot_url"]))
        except asyncio.CancelledError:
            raise
        except (OSError, ValueError, RuntimeError, TimeoutError) as exc:
            _log.debug("sourcepool periodic failed", exc_info=True)
