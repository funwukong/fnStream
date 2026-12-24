#!/usr/bin/env python3
"""在线条目的本地收藏 / 已看标记。state/marks.json。

官方后端不认识虚拟在线 guid：PUT /item/favorite 返回 -6、POST /item/watched
返回 -1。我们在本地接管这两类标记（卸载即清、零数据库污染），并在
item/list、item/{guid}、favorite/list 中回填，使收藏夹和「已看」筛选可用。

多用户（P0-3 fail-closed）：收藏 / 已看按飞牛账号分区，沿用 history.py
的模式——当前账号由 ``set_current_user``（每个请求由中间件按 token 解析
后设置）经 contextvar 传递；未识别身份落到全局分区 ""，行为与旧版一致；
升级时旧的全局记录只由管理员在其首次访问时「继承」一次（复制，不清空
全局分区；管理员是原来的主要使用者），子账号从空白开始、不再互相串收藏。
继承标记持久化在文件顶层 adopted 列表里，避免每次重启重复继承。

分区说明：
- 存储格式 {"users": {guid: {"favorites": {...}, "watched": {...}}},
  "adopted": [...]}；旧版扁平 {"favorites": ..., "watched": ...} 读到时
  整体归入全局分区 ""。
- 每个分区的收藏 / 已看各有 _MAX 条上限（与旧版全局上限同值）。
- ``_fav`` / ``_watched`` 保留为属性：读写当前账号分区的两个映射，
  兼容旧测试直接读写它们的做法（无请求上下文时即全局分区）。
- 跨源身份：记录同时以分源 guid 与规范键（history.canonical_*，
  canon:title/movie/tv:…）双键存储，换源后收藏星标/已看不丢；
  取消收藏双键一并删。旧记录加载时按标题补规范键别名。
- 收藏 / 已看记录可带 "libs"：收藏时由调用方算好的归属库键列表
  （见 app._mark_extra），供收藏夹在标题 brief 已被 store 淘汰后仍能
  按库过滤；有 live brief 时以 live 判定为准，"libs" 只作兜底。
"""
from __future__ import annotations

import asyncio
import atexit
import contextvars
import json
import threading
import time
from pathlib import Path

from fnlog import get_logger as _get_logger

_log = _get_logger("marks")

_STATE = Path(__file__).resolve().parent.parent / "state" / "marks.json"
_LOCK = threading.RLock()
_MAX = 5000
_PERSIST_DEBOUNCE = 0.25  # loop 上收藏/已看连点合并落盘的防抖窗口（秒）
_PERSIST_RETRY = 3.0  # 落盘失败保留脏标记的重试间隔（秒）

# 每个请求设置的当前飞牛账号 guid；"" = 未识别，使用全局分区
_current_user: "contextvars.ContextVar[str]" = contextvars.ContextVar(
    "fnmedia_marks_user", default="")
_current_admin: "contextvars.ContextVar[bool]" = contextvars.ContextVar(
    "fnmedia_marks_admin", default=False)


def set_current_user(guid: str | None, is_admin: bool = False):
    """设置当前请求的账号分区，返回 (user_token, admin_token) 以便 reset。"""
    return (_current_user.set(str(guid or "")),
            _current_admin.set(bool(is_admin)))


def reset_current_user(tokens) -> None:
    try:
        _current_admin.reset(tokens[1])
        _current_user.reset(tokens[0])
    except (ValueError, LookupError, IndexError, TypeError):
        pass


def current_user() -> str:
    return _current_user.get() or ""


_META_KEYS = ("title", "type", "poster", "year", "remarks",
              "ancestor_guid", "ancestor_name")

# P2：remember_meta 的落盘防抖窗口（秒）。内存立即生效，磁盘合并写。
_META_FLUSH_DELAY = 3.0


_canon_cache: dict[str, str] = {}


def _canon_for(guid: str, extra: dict | None = None) -> str:
    """guid → 规范键（跨源身份）；解析不到返回空串（只走旧键）。"""
    if extra is None and guid in _canon_cache:
        return _canon_cache[guid]
    try:
        import history as _history
        canon = _history.canonical_key_for_guid(guid) or ""
        if canon:
            if len(_canon_cache) > 20000:
                _canon_cache.clear()
            _canon_cache[guid] = canon
            return canon
        title = str((extra or {}).get("title") or "")
        if title:
            return _history.canonical_title_key(title) or ""
    except Exception:
        _log.debug("marks canon failed: guid=%s", guid, exc_info=True)
    return "" 


class Marks:
    def __init__(self):
        # {user_guid: {"favorites": {...}, "watched": {...}}}；
        # "" 是全局分区（未识别身份 / 旧数据）
        self._users: dict[str, dict[str, dict]] = {}
        # 已从旧全局分区继承过收藏的账号（持久化，避免每次重启重复继承）
        self._adopted: set[str] = set()
        # 后台落盘（防抖 writer）：timer/writing/cond 均在 _LOCK 下读写。
        self._dirty = False
        self._persist_timer: threading.Timer | None = None
        self._persist_fire_at = 0.0
        self._persist_writing = False
        self._persist_cond = threading.Condition(_LOCK)
        self._persist_path = None
        # P2：remember_meta 在列表渲染热路径上被逐行调用，原先每次补齐
        # 元信息都在请求线程里持 _LOCK 同步重写整个 marks.json（首屏 22 行
        # + 收藏/已看命中多时每个 GET 都写盘）。改为合并 3s 防抖落盘：
        # 内存记录立刻可见，磁盘写合并成一次；进程正常退出由 flush() 兜底。
        self._meta_dirty = False
        self._meta_timer: "threading.Timer | None" = None
        self._meta_lock = threading.Lock()
        self._load()

    # ---- 兼容：_fav / _watched 是当前账号分区的两个映射 ----
    @property
    def _fav(self) -> dict:
        return self._bucket()["favorites"]

    @_fav.setter
    def _fav(self, value) -> None:
        self._bucket()["favorites"] = dict(value or {})

    @property
    def _watched(self) -> dict:
        return self._bucket()["watched"]

    @_watched.setter
    def _watched(self, value) -> None:
        self._bucket()["watched"] = dict(value or {})

    def _load(self):
        import netutil as _netutil
        j = _netutil.read_state_json(_STATE)
        if "users" in j and isinstance(j.get("users"), dict):
            users = {}
            for u, v in j["users"].items():
                if not isinstance(v, dict):
                    continue
                users[str(u)] = {
                    "favorites": dict(v.get("favorites") or {}),
                    "watched": dict(v.get("watched") or {}),
                }
            self._users = users
            self._adopted = set(j.get("adopted", []) or [])
        else:
            # 旧版扁平结构 {"favorites": ..., "watched": ...} → 全局分区
            self._users = {"": {
                "favorites": dict(j.get("favorites") or {}),
                "watched": dict(j.get("watched") or {}),
            }}
            self._adopted = set()
        # 旧记录补规范键别名（跨源收藏/已看）：有标题就能算 canon:title
        for bucket in self._users.values():
            for kind in ("favorites", "watched"):
                mapping = bucket.get(kind) or {}
                for key, rec in list(mapping.items()):
                    if key.startswith("canon:") or not isinstance(rec, dict):
                        continue
                    canon = rec.get("canon") or _canon_for(
                        key, {"title": rec.get("title") or ""})
                    if canon and canon not in mapping:
                        rec["canon"] = canon
                        mapping[canon] = rec

    def _bucket(self, user: str | None = None) -> dict[str, dict]:
        u = current_user() if user is None else str(user or "")
        bucket = self._users.setdefault(
            u, {"favorites": {}, "watched": {}})
        self._adopt_global_if_needed(u, bucket)
        return bucket

    def _adopt_global_if_needed(self, u: str, bucket: dict):
        """升级迁移：旧版收藏是全家共享的全局记录。按账号隔离后，只让
        管理员在其首次访问时把旧全局记录继承一次（复制，不清空全局分区；
        管理员是原来的主要使用者），子账号从空白开始、不再互相串收藏。
        与 history.py 的 _adopt_global_if_needed 同规则。"""
        if u and u not in self._adopted \
                and _current_admin.get() \
                and not bucket["favorites"] and not bucket["watched"]:
            g = self._users.get("", {})
            if g.get("favorites") or g.get("watched"):
                bucket["favorites"].update(
                    json.loads(json.dumps(g.get("favorites") or {})))
                bucket["watched"].update(
                    json.loads(json.dumps(g.get("watched") or {})))
                self._adopted.add(u)
                self._persist_locked()

    # ---- 落盘：移出事件循环 + 防抖，数据不丢 ----
    # 原先每次收藏/已看/补元信息都在 loop 线程上同步序列化 + 原子写
    # + fsync 并持 _LOCK，列表渲染 remember_meta 还会连环触发。现：
    # loop 上调用只置脏 + 安排后台 writer（0.25s 防抖合并连点），
    # 序列化在 writer 线程持锁做、写盘在锁外做；写失败保留 _dirty
    # 并定时重试，写期间的新变更由 writer 收尾再刷一轮。同步上下文
    # （测试/脚本/atexit）保持立即落盘语义；flush() 是同步屏障。
    # 干净退出由模块尾 atexit flush 兜底；崩溃窗口为防抖+写盘的
    # 亚秒级（收藏是低频用户动作，换 loop 不卡）。

    def _serialize_locked(self) -> str:
        """持 _LOCK 序列化当前状态为落盘 blob（含每分区条数裁剪）。"""
        users: dict[str, dict] = {}
        for u, bucket in self._users.items():
            entry: dict[str, dict] = {}
            for kind in ("favorites", "watched"):
                mapping = bucket.get(kind) or {}
                if len(mapping) > _MAX:
                    keep = sorted(mapping.items(),
                                  key=lambda kv: kv[1].get("ts", 0),
                                  reverse=True)[:_MAX]
                    mapping = dict(keep)
                    bucket[kind] = mapping
                if mapping:
                    entry[kind] = mapping
            if entry:
                users[u] = entry
        return json.dumps({"users": users,
                           "adopted": sorted(self._adopted)},
                          ensure_ascii=False)

    @staticmethod
    def _write_blob(path, blob: str) -> bool:
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            import netutil as _netutil
            _netutil.write_state_json(path, blob)
            return True
        except (OSError, TypeError, ValueError):
            _log.warning("marks persist failed", exc_info=True)
            return False

    def _schedule_persist_locked(self, delay: float) -> None:
        """安排后台 writer（调用时须持 _LOCK）；已有更早的计时器则复用。"""
        self._persist_path = _STATE
        if self._persist_writing:
            return  # writer 收尾会看到 _dirty 并再刷一轮
        fire_at = time.monotonic() + max(0.0, delay)
        if self._persist_timer is not None \
                and self._persist_fire_at <= fire_at + 0.001:
            return
        if self._persist_timer is not None:
            self._persist_timer.cancel()
        timer = threading.Timer(max(0.0, delay), self._persist_worker)
        timer.daemon = True
        self._persist_timer = timer
        self._persist_fire_at = fire_at
        timer.start()

    def _persist_worker(self) -> None:
        with _LOCK:
            self._persist_timer = None
            self._persist_fire_at = 0.0
            if not self._dirty or self._persist_writing:
                self._persist_cond.notify_all()
                return
            self._persist_writing = True
            path = self._persist_path or _STATE
            try:
                blob = self._serialize_locked()
            except Exception:
                _log.warning("marks persist failed", exc_info=True)
                self._persist_writing = False
                self._schedule_persist_locked(_PERSIST_RETRY)
                self._persist_cond.notify_all()
                return
            self._dirty = False  # 写期间的新变更会重新置脏
        ok = self._write_blob(path, blob)
        with _LOCK:
            self._persist_writing = False
            if not ok:
                self._dirty = True  # 失败不丢：保留脏标记重试
            if self._dirty:
                self._schedule_persist_locked(
                    0.0 if ok else _PERSIST_RETRY)
            self._persist_cond.notify_all()

    def _persist_sync_locked(self) -> None:
        """同步屏障落盘（调用时须持 _LOCK）：等 writer、写完脏数据。"""
        if self._persist_timer is not None:
            self._persist_timer.cancel()
            self._persist_timer = None
            self._persist_fire_at = 0.0
        while self._persist_writing:
            self._persist_cond.wait()
        if not self._dirty:
            return
        try:
            blob = self._serialize_locked()
        except (AttributeError, KeyError, TypeError, ValueError):
            _log.warning("marks persist failed", exc_info=True)
            self._schedule_persist_locked(_PERSIST_RETRY)
            return
        # 同步屏障持锁写完，避免与 writer/新变更交错出旧覆盖新。
        if self._write_blob(_STATE, blob):
            self._dirty = False
        else:
            self._schedule_persist_locked(_PERSIST_RETRY)

    def _persist_locked(self):
        with _LOCK:
            self._dirty = True
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                self._persist_sync_locked()  # 同步上下文：立即落盘
            else:
                self._schedule_persist_locked(_PERSIST_DEBOUNCE)

    def flush(self):
        """同步屏障：后台 writer 与剩余脏数据全部落盘后才返回。"""
        with self._meta_lock:
            t = self._meta_timer
            self._meta_timer = None
            meta_dirty = self._meta_dirty
            self._meta_dirty = False
        if t is not None:
            t.cancel()
        with _LOCK:
            if meta_dirty:
                self._dirty = True
            self._persist_sync_locked()

    # ---- 收藏 ----
    def add_favorite(self, guid: str, extra: dict | None = None,
                     user: str | None = None) -> bool:
        if not guid:
            return False
        with _LOCK:
            bucket = self._bucket(user)
            fav = bucket["favorites"]
            if guid in fav:
                return True
            rec = {"guid": guid, "ts": time.time()}
            if extra:
                for k in _META_KEYS:
                    if extra.get(k) not in (None, ""):
                        rec[k] = extra[k]
                libs = extra.get("libs")
                if isinstance(libs, (list, tuple)) and libs:
                    rec["libs"] = [str(k) for k in libs if k]
            canon = _canon_for(guid, extra)
            if canon:
                rec["canon"] = canon
                fav[canon] = rec
            fav[guid] = rec
            self._persist_locked()
            return True

    def _remove_both(self, mapping: dict, guid: str) -> bool:
        """删分源键 + 规范键（含同身份的其它别名），防取消后星标复活。"""
        canon = _canon_for(guid)
        existed = mapping.pop(guid, None) is not None
        if canon:
            existed = mapping.pop(canon, None) is not None or existed
        for key in [k for k, r in mapping.items()
                    if isinstance(r, dict)
                    and (r.get("guid") == guid
                         or (canon and r.get("canon") == canon))]:
            mapping.pop(key, None)
            existed = True
        return existed

    def remove_favorite(self, guid: str, user: str | None = None) -> bool:
        if not guid:
            return False
        with _LOCK:
            fav = self._bucket(user)["favorites"]
            existed = self._remove_both(fav, guid)
            if existed:
                self._persist_locked()
            return existed

    def is_favorite(self, guid: str, user: str | None = None) -> bool:
        if not guid:
            return False
        with _LOCK:
            fav = self._bucket(user)["favorites"]
            if guid in fav:
                return True
            if not fav:
                return False
            canon = _canon_for(guid)
            return bool(canon and canon in fav)

    def favorite_guids(self, user: str | None = None) -> set[str]:
        with _LOCK:
            return {k for k in self._bucket(user)["favorites"]
                    if not k.startswith("canon:")}

    def favorite_records(self, user: str | None = None) -> list[dict]:
        with _LOCK:
            seen: set[str] = set()
            out = []
            for r in sorted(self._bucket(user)["favorites"].values(),
                            key=lambda r: r.get("ts", 0), reverse=True):
                g = r.get("guid") or ""
                if g in seen:
                    continue
                seen.add(g)
                out.append(dict(r))
            return out

    # ---- 已看 ----
    def set_watched(self, guid: str, extra: dict | None = None,
                    user: str | None = None) -> bool:
        if not guid:
            return False
        with _LOCK:
            wat = self._bucket(user)["watched"]
            rec = wat.get(guid, {"guid": guid})
            rec["ts"] = time.time()
            if extra:
                for k in _META_KEYS:
                    if extra.get(k) not in (None, ""):
                        rec[k] = extra[k]
                libs = extra.get("libs")
                if isinstance(libs, (list, tuple)) and libs:
                    rec["libs"] = [str(k) for k in libs if k]
            canon = _canon_for(guid, extra)
            if canon:
                rec["canon"] = canon
                wat[canon] = rec
            wat[guid] = rec
            self._persist_locked()
            return True

    def remove_watched(self, guid: str, user: str | None = None) -> bool:
        if not guid:
            return False
        with _LOCK:
            wat = self._bucket(user)["watched"]
            existed = self._remove_both(wat, guid)
            if existed:
                self._persist_locked()
            return existed

    def is_watched(self, guid: str, user: str | None = None) -> bool:
        if not guid:
            return False
        with _LOCK:
            wat = self._bucket(user)["watched"]
            if guid in wat:
                return True
            if not wat:
                return False
            canon = _canon_for(guid)
            return bool(canon and canon in wat)

    def watched_ts(self, guid: str, user: str | None = None) -> int:
        with _LOCK:
            wat = self._bucket(user)["watched"]
            r = wat.get(guid)
            if not r:
                canon = _canon_for(guid)
                r = wat.get(canon) if canon else None
            return int(r.get("ts", 0)) if r else 0

    def remember_meta(self, guid: str, meta: dict, user: str | None = None):
        """列表渲染时顺手补充元信息，供收藏夹在条目未被 store 记住时兜底。"""
        if not guid or not meta:
            return
        with _LOCK:
            bucket = self._bucket(user)
            changed = False
            for store_map in (bucket["favorites"], bucket["watched"]):
                rec = store_map.get(guid)
                if not rec:
                    continue
                for k in _META_KEYS:
                    v = meta.get(k)
                    if v not in (None, "") and not rec.get(k):
                        rec[k] = v
                        changed = True
        if changed:
            self._schedule_meta_flush()

    # ---- P2：元信息补齐的防抖落盘 ----
    def _schedule_meta_flush(self) -> None:
        with self._meta_lock:
            self._meta_dirty = True
            if self._meta_timer is not None:
                return
            t = threading.Timer(_META_FLUSH_DELAY, self._flush_meta)
            t.daemon = True
            self._meta_timer = t
            t.start()

    def _flush_meta(self) -> None:
        with self._meta_lock:
            self._meta_timer = None
            if not self._meta_dirty:
                return
            self._meta_dirty = False
        with _LOCK:
            self._persist_locked()



marks = Marks()
# 干净退出兜底：把防抖窗口内未刷的收藏/已看写完。
atexit.register(marks.flush)
