#!/usr/bin/env python3
"""titles 存储 SQLite 落盘层（替代 titles.json 全量写）。

表 titles(key, brief, orig, seq)：brief 为紧凑形态 JSON 文本（与旧
titles.json 内每条同形），orig 为来源 online_id，seq 为新近度顺序
（载入顺序/容量淘汰依据：越大越新）。

真增量写（P1/P2）：调用方只报变化行（apply_changes 的 upserts /
deletes），本层只写这些行，不再每轮全行 seq 校准 UPDATE、也不再
拿全量快照做 json diff。变化行 seq 追加到队尾（新近度语义：刚
更新的标题最不该被容量淘汰），未变化行 seq 不动；载入顺序即
新近度顺序。容量上限（条数/字节）在同一事务内按 seq 从旧到新
淘汰，字节账走 SQL LENGTH，不在 Python 侧全量序列化测算。

维护策略：新库开 auto_vacuum=INCREMENTAL；每轮写后若 freelist
占比 >25% 且 >64 页，incremental_vacuum 回收（老库 auto_vacuum
未生效时退化为整库 VACUUM，同条件触发、频率天然低）；单轮
变更行数 >=200 时 PRAGMA optimize（按需 ANALYZE）。WAL +
synchronous=NORMAL：事务提交即落盘，崩溃最多丢最后一批防抖
数据（与旧 JSON 原子写同级保证）。单事务：中途失败整体回滚。
"""
from __future__ import annotations

import logging
import sqlite3
from pathlib import Path

_log = logging.getLogger("fnmedia.titles_db")

_SCHEMA = """
CREATE TABLE IF NOT EXISTS titles (
    key TEXT PRIMARY KEY,
    brief TEXT NOT NULL,
    orig TEXT NOT NULL DEFAULT '',
    seq INTEGER NOT NULL
)
"""
# seq 淘汰/排序走索引，避免容量淘汰时全表扫描排序。
_SEQ_INDEX = "CREATE INDEX IF NOT EXISTS idx_titles_seq ON titles(seq)"

# 维护触发线：freelist 占比与绝对页数双条件，避免小库频繁 VACUUM。
_VACUUM_FREELIST_RATIO = 0.25
_VACUUM_MIN_FREELIST_PAGES = 64
_OPTIMIZE_MIN_CHURN = 200


def _connect(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=5.0)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    # 必须在建表前设置才对新库生效；老库此 pragma 无副作用，
    # 其 freelist 靠 _maintain 的整库 VACUUM 回收（顺带转为增量模式）。
    conn.execute("PRAGMA auto_vacuum=INCREMENTAL")
    conn.execute(_SCHEMA)
    conn.execute(_SEQ_INDEX)
    return conn


def load_all(db_path: Path) -> list[tuple[str, str, str]]:
    """按 seq（新近度）顺序读全部行：[(key, brief_json, orig)]。
    库损坏抛异常，调用方按旧 JSON 损坏语义空库启动。"""
    conn = _connect(db_path)
    try:
        return [(str(k), str(b), str(o or ""))
                for k, b, o in conn.execute(
                    "SELECT key, brief, orig FROM titles ORDER BY seq, key")]
    finally:
        conn.close()


def _evict_over_cap(conn: sqlite3.Connection, max_n: int,
                    max_bytes: float) -> list[str]:
    """容量淘汰：条数/字节超限时按 seq 从旧到新删，返回被淘汰 key。
    字节口径与旧落盘快照一致：brief+orig 的 UTF-8 字节，预算留
    8% 余量（max_bytes*0.92）。只在超限时查最旧一批，不全表扫。"""
    evicted: list[str] = []
    if max_n > 0:
        (count,) = conn.execute("SELECT COUNT(*) FROM titles").fetchone()
        excess = count - max_n
        if excess > 0:
            rows = conn.execute(
                "SELECT key FROM titles ORDER BY seq, key LIMIT ?",
                (excess,)).fetchall()
            evicted.extend(k for (k,) in rows)
    if max_bytes > 0:
        budget = max_bytes * 0.92
        (total,) = conn.execute(
            "SELECT COALESCE(SUM(LENGTH(CAST(brief AS BLOB))"
            " + LENGTH(CAST(orig AS BLOB))), 0) FROM titles").fetchone()
        if total + 256 > budget:
            # 从最旧往新累计，删到预算内为止；只取 key+行字节两列。
            drop: list[str] = []
            for key, size in conn.execute(
                    "SELECT key, LENGTH(CAST(brief AS BLOB))"
                    " + LENGTH(CAST(orig AS BLOB)) FROM titles"
                    " ORDER BY seq, key"):
                if total + 256 <= budget:
                    break
                drop.append(key)
                total -= size
            seen = set(evicted)
            evicted.extend(k for k in drop if k not in seen)
    if evicted:
        conn.executemany("DELETE FROM titles WHERE key = ?",
                         [(k,) for k in evicted])
    return evicted


def _maintain(conn: sqlite3.Connection, churn: int) -> bool:
    """写后维护（事务外调用）：freelist 过高回收空间，大批量变更
    后 optimize。返回是否做了 vacuum。维护失败只记日志不抛——
    数据已提交，维护是锦上添花，不能把成功落盘报成失败。"""
    vacuumed = False
    try:
        (freelist,) = conn.execute("PRAGMA freelist_count").fetchone()
        (pages,) = conn.execute("PRAGMA page_count").fetchone()
        if (freelist > _VACUUM_MIN_FREELIST_PAGES and pages > 0
                and freelist / pages > _VACUUM_FREELIST_RATIO):
            (auto_vacuum,) = conn.execute("PRAGMA auto_vacuum").fetchone()
            if auto_vacuum == 2:        # INCREMENTAL：增量回收不锁全库
                conn.execute("PRAGMA incremental_vacuum")
            else:                       # 老库：整库 VACUUM 并转增量模式
                conn.execute("PRAGMA auto_vacuum=INCREMENTAL")
                conn.execute("VACUUM")
            vacuumed = True
        if churn >= _OPTIMIZE_MIN_CHURN or vacuumed:
            conn.execute("PRAGMA optimize")
    except sqlite3.Error:
        _log.debug("titles_db maintain failed", exc_info=True)
    return vacuumed


def apply_changes(db_path: Path,
                  upserts: list[tuple[str, str, str]],
                  deletes: list[str],
                  max_n: int = 0,
                  max_bytes: float = 0) -> dict:
    """真增量落盘：只写 upserts（变化行）与 deletes（消失行），
    同事务内按 max_n/max_bytes 做容量淘汰（0=不限）。

    upserts 的 seq 依次追加到现有最大 seq 之后（批内保序），未
    变化行不触碰。返回 {"evicted": [...], "vacuumed": bool}，
    evicted 为容量淘汰掉的 key（调用方同步内存账本）。"""
    conn = _connect(db_path)
    try:
        with conn:
            if deletes:
                conn.executemany("DELETE FROM titles WHERE key = ?",
                                 [(k,) for k in deletes])
            if upserts:
                (base,) = conn.execute(
                    "SELECT COALESCE(MAX(seq), -1) FROM titles").fetchone()
                conn.executemany(
                    "INSERT INTO titles(key, brief, orig, seq) VALUES(?,?,?,?) "
                    "ON CONFLICT(key) DO UPDATE SET brief=excluded.brief, "
                    "orig=excluded.orig, seq=excluded.seq",
                    [(k, b, o, base + 1 + i)
                     for i, (k, b, o) in enumerate(upserts)])
            evicted = _evict_over_cap(conn, max_n, max_bytes)
        vacuumed = _maintain(conn, len(upserts) + len(deletes)
                              + len(evicted))
        return {"evicted": evicted, "vacuumed": vacuumed}
    finally:
        conn.close()


def write_incremental(db_path: Path,
                      rows: list[tuple[str, str, str]],
                      persisted: dict) -> dict:
    """兼容入口（迁移/全量对账）：rows 为完整快照，persisted 为
    上次已落盘账本 {key: (brief_json, orig)} 或 {key: 字节数}。

    只写内容变化行、删消失 key，不做全行 seq 校准；账本只有
    字节数时无法比内容，rows 全部 upsert（迁移时 persisted 为
    空，本就全写）。返回新账本 {key: 字节数}——只存整数账，
    不再在内存里留第二份全量 JSON 快照。"""
    def _size(b: str, o: str) -> int:
        return len(b.encode("utf-8")) + len(o.encode("utf-8"))

    new_persisted = {k: _size(b, o) for k, b, o in rows}
    changed = [(k, b, o) for k, b, o in rows
               if persisted.get(k) != (b, o)]
    removed = [k for k in persisted if k not in new_persisted]
    apply_changes(db_path, changed, removed)
    return new_persisted
