#!/usr/bin/env python3
"""在线资源会话存储（持久化）。

注入的 item guid 为 md5("on_<provider>_<vodid>")。标题/线路等播放所需数据
持久化到 state/titles.db（SQLite，旧 titles.json 启动时自动迁移并留 .bak），
服务重启后历史搜索卡片仍可点击播放。
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import threading
import time
import uuid
from collections import OrderedDict
from pathlib import Path
from typing import Optional

import providers
import t4
import titles_db

try:
    from fnlog import get_logger
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("store")

_GUID_PREFIX = "on"
_TTL = 24 * 3600
# _play（起播一次性凭证）条数上限（P2-23）：只增不减，超限删最旧。
_PLAY_MAX = 200
_MAX_TITLES = 4000
_STATE = Path(__file__).resolve().parent.parent / "state" / "titles.json"
# 超过该字节数的 titles.json 走流式载入（逐条解析、边读边裁剪），
# 避免 100MB 级文件全量进内存；小文件仍用 json.loads 快捷路径。
_STREAM_LOAD_MIN_BYTES = 1024 * 1024
# 单集布尔字段：落盘时省略 False 值，读盘时补默认 False（见 _compact_brief）。
_EP_BOOL_FIELDS = ("direct", "resolve", "redirect", "xsrc", "t4",
                   "catvod", "drpy")
# remember_merged 分片（冻结根因②）：索引预计算在锁外逐片做，
# 每片只短暂持 _lock 应用 dict 更新；片大小按 brief 数封顶，
# 长剧 brief 的逐集索引构建不再整批堵住读者/事件循环。
_REMEMBER_CHUNK = 8
# _ensure_loaded 等待上限（冻结根因⑥）：载入线程卡死/慢盘时
# 等待者（常是事件循环线程）不得无超时 event.wait 冻死全站；
# 超时降级先行服务，降级窗内后续等待只等一小步，载入完成
# 后自动恢复并合并降级期写入。
_LOAD_WAIT_S = float(os.environ.get("FNM_TITLES_LOAD_WAIT_S", "10"))
_LOAD_DEGRADED_S = 5.0


def _compact_brief(brief: dict) -> dict:
    """落盘瘦身：单集 headers 提为线路级一份、省略恒 False 的布尔字段。

    只用于落盘快照与字节测算；内存里的 _titles 始终保持完整形态
    （逐集 headers、布尔字段齐全），各读路径不用改。
    同线路各集 headers 全等且非空时提为 {"headers": ..., "eps": [...]}；
    各集 headers 不同（或为空）时保持列表形态、逐集保留非空 headers。
    """
    lines = brief.get("lines")
    if not isinstance(lines, dict):
        return dict(brief)
    new_lines: dict = {}
    for name, eps in lines.items():
        if not isinstance(eps, list):
            new_lines[name] = eps  # 已是紧凑形态或异常形态：原样保留
            continue
        compact_eps: list = []
        # P0（2026-12-18 事件循环 lag 复盘）：旧实现对每一集都做一次
        # json.dumps(headers, sort_keys=True) 再 json.loads 还原，4000 条
        # 片库快照实测 1.8s 纯 CPU（占着 GIL，事件循环被饿出 1~4.5s 延迟）。
        # 改成直接 dict 相等比较（首个 headers 作基准），只保留一份副本，
        # 结果与旧实现等价，耗时降到毫秒级。
        first_headers = None
        all_same_headers = bool(eps)
        for e in eps:
            if not isinstance(e, dict):
                compact_eps.append(e)
                all_same_headers = False
                continue
            ce = {k: v for k, v in e.items()
                  if not (k in _EP_BOOL_FIELDS and v is False)
                  and not (k == "pyspider" and not v)}
            h = ce.pop("headers", None)
            if h:
                if first_headers is None:
                    first_headers = h
                elif h != first_headers:
                    all_same_headers = False
            else:
                all_same_headers = False
            compact_eps.append(ce)
        if all_same_headers and first_headers is not None:
            new_lines[name] = {
                "headers": dict(first_headers),
                "eps": compact_eps}
        else:
            for ce, e in zip(compact_eps, eps):
                if isinstance(e, dict) and e.get("headers"):
                    ce["headers"] = e["headers"]
            new_lines[name] = compact_eps
    out = dict(brief)
    out["lines"] = new_lines
    return out


def _ledger_entry(brief_json: str, orig: str) -> tuple[int, bytes]:
    """已落盘账本条目：(UTF-8 字节数, 16B 内容指纹)。指纹含 orig，
    任一变化都判为变化行；账本只存这点，不存 brief_json 全文。"""
    raw = brief_json.encode("utf-8")
    orig_raw = (orig or "").encode("utf-8")
    fp = hashlib.blake2b(raw + b"\0" + orig_raw, digest_size=16).digest()
    return (len(raw) + len(orig_raw), fp)


def _expand_brief(brief: dict) -> dict:
    """读盘展开：紧凑形态 -> 内存完整形态（逐集 headers、布尔字段补 False）。

    旧文件（逐集 headers 的列表形态）原样通过，仅补缺失的默认值
    （缺 headers 补 {}、缺布尔字段补 False），新旧两种形状都能读。
    """
    lines = brief.get("lines")
    if not isinstance(lines, dict):
        return brief
    new_lines: dict = {}
    changed = False
    for name, val in lines.items():
        if isinstance(val, dict) and "eps" in val:
            changed = True
            line_headers = val.get("headers") or {}
            eps = []
            for e in val.get("eps") or []:
                if not isinstance(e, dict):
                    eps.append(e)
                    continue
                ne = dict(e)
                ne["headers"] = e.get("headers") or line_headers
                for k in _EP_BOOL_FIELDS:
                    ne.setdefault(k, False)
                eps.append(ne)
            new_lines[name] = eps
        elif isinstance(val, list):
            # 旧形态：只有缺默认值时才重建，完整旧文件零拷贝通过。
            need = any(
                isinstance(e, dict)
                and ("headers" not in e
                     or any(k not in e for k in _EP_BOOL_FIELDS))
                for e in val)
            if not need:
                new_lines[name] = val
                continue
            eps = []
            for e in val:
                if not isinstance(e, dict):
                    eps.append(e)
                    continue
                ne = dict(e)
                if "headers" not in ne:
                    ne["headers"] = {}
                    changed = True
                for k in _EP_BOOL_FIELDS:
                    if k not in ne:
                        ne[k] = False
                        changed = True
                eps.append(ne)
            new_lines[name] = eps
        else:
            new_lines[name] = val
    if not changed:
        return brief
    out = dict(brief)
    out["lines"] = new_lines
    return out


def _select_capped(g_items: list, o_items: list) -> tuple[dict, dict]:
    """按「条数上限 + 字节上限」裁剪（与落盘、载入共用同一规则）。

    入参为插入顺序的 [(key, brief)] / [(key, orig)]；从最旧丢起，留最新。
    字节按落盘紧凑形态的 UTF-8 长度算（中文 3 字节/字），留 2% 余量。
    返回 (titles, orig)：titles 为紧凑形态（供落盘），调用方读盘时需
    再 _expand_brief 回完整形态。
    """
    max_n, max_bytes, _ = _cache_cfg()
    if len(g_items) > max_n:
        g_items = g_items[-max_n:]
        keep = {k for k, _ in g_items}
        o_items = [(k, v) for k, v in o_items if k in keep]
    compacted = [(k, _compact_brief(b)) for k, b in g_items]
    if max_bytes > 0:
        o_map = dict(o_items)
        sizes = [
            len(json.dumps(cb, ensure_ascii=False).encode("utf-8"))
            + len(json.dumps(o_map.get(k, ""), ensure_ascii=False)
                    .encode("utf-8"))
            for k, cb in compacted]
        budget = max_bytes * 0.92
        total = sum(sizes) + 256
        drop = 0
        while total > budget and drop < len(compacted):
            total -= sizes[drop]
            drop += 1
        if drop:
            compacted = compacted[drop:]
            keep = {k for k, _ in compacted}
            o_items = [(k, v) for k, v in o_items if k in keep]
    return dict(compacted), dict(o_items)


def _cache_cfg() -> tuple[int, int, float]:
    """读取 titles.json 缓存裁剪/落盘策略（条数上限、字节上限、防抖秒）。
    config 在函数内导入，避免与 config->providers 形成模块加载环。"""
    try:
        import config
        # 单键读，不深拷贝整份配置：本函数在每次落盘/裁剪时都会调用，
        # 走 config.get() 每次要 json 往返一遍（约 370µs），纯属浪费。
        c = config.config
        max_n = int(c.read("titles_cache_max_entries", _MAX_TITLES))
        max_mb = float(c.read("titles_cache_max_mb", 4))
        debounce = float(c.read("titles_flush_debounce", 5))
    except Exception:
        _log.debug("_cache_cfg failed", exc_info=True)
        max_n, max_mb, debounce = _MAX_TITLES, 4.0, 5.0
    return (max(100, max_n),
            max(0.0, max_mb) * 1024 * 1024,
            max(0.0, debounce))


def _h(s: str) -> str:
    return hashlib.md5(s.encode()).hexdigest()


def make_guid(t: providers.OnlineTitle) -> str:
    return _h(f"{_GUID_PREFIX}_{t.provider}_{t.vod_id}")


def media_guid(online_guid: str) -> str:
    return _h("media:" + online_guid)


def video_guid(online_guid: str) -> str:
    return _h("video:" + online_guid)


def season_guid(online_guid: str, season: int = 1) -> str:
    return _h(f"season{season}:{online_guid}")


def episode_guid(online_guid: str, line: str = "", index: int = 0) -> str:
    """集 guid 不绑定线路（按集序号），以便多线路切换时同一集保持同一身份。"""
    return _h(f"ep:{online_guid}:{index}")


def ep_media_guid(ep_g: str, line: str = "") -> str:
    # 线路并入 media guid：同一集切换线路会得到不同 play 目标
    return _h("media:" + ep_g + (f":{line}" if line else ""))


def ep_video_guid(ep_g: str, line: str = "") -> str:
    return _h("video:" + ep_g + (f":{line}" if line else ""))


def is_online_guid(guid: str) -> bool:
    return store.get_title_by_guid(guid) is not None


class Store:
    """标题池存储。构造不读盘（懒加载）：首次访问标题数据时同步
    载入，或由 lifespan 调 start_background_load() 后台载入。

    旧实现 __init__ 同步 _load()：4006 条 titles 让 import app
    多花约 0.4s。懒加载后构造近零成本，数据语义不变——所有读/
    写入口与 _titles 等属性访问都先 _ensure_loaded()，并发首次
    访问只有一个线程真载入、其余等待，载入完成前任何写入都进
    不来，不会被载入结果覆盖丢数据。载入失败沿用 _load 的降级
    （空库启动不崩），且只降级一次、不反复重试卡请求。
    """

    def __init__(self):
        self._lock = threading.RLock()
        # 懒加载状态机：pending -> loading -> ready（单向）。
        self._load_lock = threading.Lock()
        self._load_state = "pending"
        self._load_event = threading.Event()
        self._loader_ident: int | None = None
        self._titles_data: dict[str, dict] = {}
        self._orig_data: dict[str, str] = {}
        # 标题池代际（内存工人 3）：_titles 内容每次真实变化 +1，
        # 供详情关联缓存（related_cache）作失效依据。直接改 _titles
        # 的调用方（管理页清缓存）须同步调 bump_titles_version()。
        self._titles_version = 0
        self._play: dict[str, dict] = {}
        self._detail_cache: dict[str, providers.OnlineTitle] = {}
        self._dirty = False
        # P1-18：写盘代际。每次真实内容变化 +1；_flush_now 只在快照
        # 期间无人再改时才清脏，避免“快照已取、落盘中途又变脏”时把新
        # 数据的脏标记误清、导致新数据迟迟不落盘。
        self._dirty_seq = 0
        # —— 后台防抖落盘（issue #42：机械盘同步全量写 20+MB 会让搜索卡 10s）——
        self._dirty_at = 0.0
        self._writer_started = False
        self._closing = False
        self._state: Path = _STATE    # 旧 JSON 路径（迁移源；实例级便于测试）
        # 已落盘账本 {key: (字节数, 内容指纹)}：只存整数+16B 指纹，
        # 不再留第二份全量 JSON 快照（4000 条时旧账本与 _titles 等量）。
        self._persisted_data: dict = {}
        # 容量淘汰行：内存仍在、db 已删。账本保留其指纹并在此登记，
        # 否则下轮 flush 把淘汰行当新行以最新 seq 重新插入、再淘汰
        # 次新行，db 在两组标题间振荡（复核确证）。显式变脏（重新
        # 入库/更新）才强制写回；全量对账指纹未变不写回。
        self._evicted_keys: set = set()
        # flush 互斥：防抖线程与 flush()/close()/清缓存并发时，
        # 旧快照不得后落盘覆盖新数据（复核确证 T1/T2）。
        self._flush_lock = threading.Lock()
        # 真增量落盘：mutator 只报变化 key，flush 只序列化/写这些行；
        # 无 key 的旧调用（原地改 brief 后 _schedule_flush()）置
        # _dirty_full，走指纹对账（全量 dumps 比指纹、只写变化行）。
        self._dirty_keys: set = set()
        self._dirty_full = False
        self._ep_index_data: dict[str, dict] = {}   # episode guid -> 定位信息（含多线路）
        self._media_index_data: dict[str, str] = {} # media/video guid -> ("t:"|"e:") + JSON
        # T4/季索引（_rebuild_index 填充；懒加载前先给空表，访问
        # 路径经 _titles/_ep_index 属性触发载入后才读它们）。
        self._t4_episode_guids: dict[str, list] = {}
        self._season_index: dict[str, dict] = {}
        self._t4_seasons: dict[str, list] = {}
        # 冷 miss 反向索引/负缓存（第 12 项）：非 T4 季 guid -> online
        # guid（此前 get_season 每次全池 md5 扫描）；guid miss 负缓存
        # 按标题池指纹失效，避免未知 guid 反复数万次 md5 扫描。
        self._season_guid_index: dict[str, str] = {}
        self._guid_miss_cache: OrderedDict = OrderedDict()
        # remember 批次互斥（只串行化写批次之间，不堵读者）与
        # 载入降级状态（见 _ensure_loaded / remember_merged）。
        self._remember_lock = threading.Lock()
        self._load_degraded_until = 0.0
        self._pending_during_load: dict[str, dict] = {}
        # 不在此 _load()：构造零读盘，首次访问/后台线程再载入。

    # ---- 懒加载 ----
    def _init_load_state(self) -> None:
        # 兼容 __new__ 绕过 __init__ 手工拼装的 Store（既有测试）：
        # 状态字段缺失时补 pending，赋值/访问再走正常状态机。
        if "_load_lock" not in self.__dict__:
            self._load_lock = threading.Lock()
            self._load_state = "pending"
            self._load_event = threading.Event()
            self._loader_ident = None
            self.__dict__.setdefault("_titles_data", {})
            self.__dict__.setdefault("_orig_data", {})
            self.__dict__.setdefault("_persisted_data", {})
            self.__dict__.setdefault("_ep_index_data", {})
            self.__dict__.setdefault("_media_index_data", {})
            self.__dict__.setdefault("_season_guid_index", {})
            self.__dict__.setdefault("_guid_miss_cache", OrderedDict())
            self.__dict__.setdefault("_lock", threading.RLock())

    def _ensure_loaded(self) -> None:
        """确保标题池已载入。并发首次访问单飞：一个线程载入，
        其余等事件；载入线程自身重入（建索引读 _titles）直通。
        载入线程全程不取 _lock（best_line 走无锁捷径），等待者
        即使持 _lock 等待也不会与载入线程死锁。"""
        self._init_load_state()
        if self._load_state == "ready":
            return
        ident = threading.get_ident()
        with self._load_lock:
            if self._load_state == "ready":
                return
            if self._load_state == "loading":
                if self._loader_ident == ident:
                    return
                event = self._load_event
                claim = False
            else:
                self._load_state = "loading"
                self._loader_ident = ident
                event = self._load_event
                claim = True
        if not claim:
            # 有界等待+降级（根因⑥）：超时不冻死等待线程（事件
            # 循环），先按当前（可能为空的）池服务；降级窗内
            # 后续调用只等 50ms 步进复查，载入线程完成即恢复。
            # 降级期 remember 的写入登记 _pending_during_load，
            # 载入完成时合并，不被磁盘快照覆盖丢弃。
            degraded_until = getattr(self, "_load_degraded_until", 0.0)
            wait_s = 0.05 if time.monotonic() < degraded_until \
                else _LOAD_WAIT_S
            if not event.wait(wait_s):
                self._load_degraded_until = \
                    time.monotonic() + _LOAD_DEGRADED_S
                _log.warning(
                    "titles load still running after %.1fs; "
                    "serving degraded until it finishes", wait_s)
            return
        try:
            self._load()
            pending = getattr(self, "_pending_during_load", None)
            if pending:
                # 合并降级期写入（比磁盘快照新，覆盖同 guid）。
                for g, b in pending.items():
                    self._titles_data[g] = b
                    if b.get("online_id"):
                        self._orig_data[g] = b["online_id"]
                pending.clear()
                self._rebuild_index()
        except (KeyError, TypeError, ValueError, AttributeError,
                RuntimeError, OSError):
            # _load 内部已兜底大部分失败（空库启动）；这里只防
            # _rebuild_index 等尾部异常把状态机卡在 loading。
            # 已载入的标题保留不丢，索引不完整时读路径自然 miss。
            _log.warning("titles lazy load degraded", exc_info=True)
        finally:
            with self._load_lock:
                self._load_state = "ready"
                self._loader_ident = None
                if self._titles_data:
                    # 载入前按空池算的关联缓存靠代际变化失效。
                    self._titles_version += 1
            event.set()

    def start_background_load(self) -> bool:
        """后台线程载入（lifespan 启动时调）：请求到来前大概率
        已就绪；未就绪时首次访问在 _ensure_loaded 等待剩余时间，
        不丢数据。已载入/载入中返回 False。"""
        self._init_load_state()
        if self._load_state != "pending":
            return False
        threading.Thread(target=self._ensure_loaded,
                         name="titles-load", daemon=True).start()
        return True

    @property
    def is_loaded(self) -> bool:
        """标题池是否已载入（不触发载入，供状态展示/测试）。"""
        return getattr(self, "_load_state", "pending") == "ready"

    def _set_loaded_attr(self, backing: str, value) -> None:
        # 外部整体赋值（测试/清缓存）语义：pending 时视为已接管
        # 数据、取消待载入（不让磁盘数据随后复活覆盖赋值）；
        # loading 时等载入完成再赋值；载入线程自身赋值直通。
        self._init_load_state()
        ident = threading.get_ident()
        with self._load_lock:
            if self._load_state == "pending":
                setattr(self, backing, value)
                self._load_state = "ready"
                self._load_event.set()
                return
            wait = (self._load_state == "loading"
                    and self._loader_ident != ident)
            if not wait:
                setattr(self, backing, value)
                return
        self._ensure_loaded()
        setattr(self, backing, value)

    @property
    def _titles(self) -> dict:
        self._ensure_loaded()
        return self._titles_data

    @_titles.setter
    def _titles(self, value) -> None:
        self._set_loaded_attr("_titles_data", value)

    @property
    def _orig(self) -> dict:
        self._ensure_loaded()
        return self._orig_data

    @_orig.setter
    def _orig(self, value) -> None:
        self._set_loaded_attr("_orig_data", value)

    @property
    def _persisted(self) -> dict:
        self._ensure_loaded()
        return self._persisted_data

    @_persisted.setter
    def _persisted(self, value) -> None:
        self._set_loaded_attr("_persisted_data", value)

    @property
    def _ep_index(self) -> dict:
        self._ensure_loaded()
        return self._ep_index_data

    @_ep_index.setter
    def _ep_index(self, value) -> None:
        self._set_loaded_attr("_ep_index_data", value)

    @property
    def _media_index(self) -> dict:
        self._ensure_loaded()
        return self._media_index_data

    @_media_index.setter
    def _media_index(self, value) -> None:
        self._set_loaded_attr("_media_index_data", value)

    def _db_path(self) -> Path:
        """SQLite 路径由 _state 派生（同目录 titles.db），测试改 _state 即隔离。"""
        return self._state.with_suffix(".db")

    @property
    def titles_version(self) -> int:
        with self._lock:
            return self._titles_version

    def bump_titles_version(self) -> None:
        """标题池内容变化（入库/更新/删除/裁剪/清空）后调用，使关联缓存失效。"""
        with self._lock:
            self._titles_version += 1

    # ---- guid 冷 miss 负缓存（第 12 项）----
    _GUID_MISS_MAX = 4096

    def _guid_fingerprint(self) -> tuple:
        """负缓存失效指纹：标题代际 + 三张索引规模。入库/删除/
        裁剪都会改变其一（remember_*/forget_* 另 bump 代际），
        外部直接增删 _titles/_ep_index 靠规模变化兜底。"""
        return (getattr(self, "_titles_version", 0),
                len(getattr(self, "_titles_data", {}) or {}),
                len(getattr(self, "_ep_index_data", {}) or {}))

    def _miss_cache_map(self) -> OrderedDict:
        cache = getattr(self, "_guid_miss_cache", None)
        if cache is None:
            cache = self._guid_miss_cache = OrderedDict()
        return cache

    def _guid_miss_cached(self, kind: str, guid: str) -> bool:
        lock = getattr(self, "_lock", None)
        if lock is None:
            return self._guid_miss_cached_locked(kind, guid)
        with lock:
            return self._guid_miss_cached_locked(kind, guid)

    def _guid_miss_cached_locked(self, kind: str, guid: str) -> bool:
        cache = self._miss_cache_map()
        fp = cache.get((kind, guid))
        if fp is None:
            return False
        if fp != self._guid_fingerprint():
            cache.pop((kind, guid), None)
            return False
        cache.move_to_end((kind, guid))
        return True

    def _guid_miss_remember(self, kind: str, guid: str) -> None:
        lock = getattr(self, "_lock", None)
        if lock is None:
            self._guid_miss_remember_locked(kind, guid)
            return
        with lock:
            self._guid_miss_remember_locked(kind, guid)

    def _guid_miss_remember_locked(self, kind: str, guid: str) -> None:
        cache = self._miss_cache_map()
        cache[(kind, guid)] = self._guid_fingerprint()
        cache.move_to_end((kind, guid))
        while len(cache) > self._GUID_MISS_MAX:
            cache.popitem(last=False)

    def _ensure_writer(self):
        """惰性启动后台写线程（daemon，仅一个）。"""
        with self._lock:
            t = getattr(self, "_writer_thread", None)
            if self._writer_started and t is not None and t.is_alive() \
                    and not self._closing:
                return
            if self._closing:
                return
            self._writer_started = True
            t = threading.Thread(target=self._flush_loop,
                                 name="titles-flush", daemon=True)
            self._writer_thread = t
            t.start()

    def _flush_loop(self):
        """防抖写：变脏后静默满 debounce 秒（期间新脏数据顺延、合并为一次写）
        再后台落盘；debounce=0 时尽快写。"""
        while not self._closing:
            time.sleep(0.25)
            try:
                with self._lock:
                    if not self._dirty:
                        continue
                    since = time.time() - self._dirty_at
                    _, _, debounce = _cache_cfg()
                if since < debounce:
                    continue
                self._flush_now()
            except (OSError, RuntimeError, ValueError, TypeError,
                    KeyError, AttributeError):
                # _flush_now/_cache_cfg 内部已兜底，这里只防循环本身
                # 意外退出（窄捕获：宽捕获计数已顶格，见 memguard）。
                _log.debug("_flush_loop failed", exc_info=True)

    def _schedule_flush(self, keys=None):
        """标记脏并请求后台合并写；搜索热路径不做任何磁盘 IO。

        P1-18：调用方只在内容真实变化时调这里（见 remember_* 的
        changed 判断）；无变化的重复写入不再记脏、不再排队写盘。
        keys 为本批变化 key（真增量：flush 只写这些行）；keys=None
        表示变化范围未知（外部原地改 brief），flush 走指纹对账。
        调用时须已持 _lock（各 mutator 内调用，RLock 可重入）。"""
        now = time.time()
        with self._lock:
            if not self._dirty:
                self._dirty_at = now
            self._dirty = True
            self._dirty_seq += 1
            if keys is None:
                self._dirty_full = True
            else:
                self._dirty_keys.update(keys)
        self._ensure_writer()

    def _load(self):
        """载入 titles：优先 SQLite（titles.db）；无 db 且有旧 titles.json
        时走旧校验/裁剪载入并迁移落 db，成功后 json 改名 .bak 保留。
        形状校验/裁剪与旧实现一致；db 或 json 损坏均空库启动不崩。

        损坏自愈（旧 JSON 落盘天然具备，SQLite 须显式做）：db 读失败时
        把 db/-wal/-shm 隔离为 .corrupt 后缀（不删，留排障），再从
        titles.json、其次 .bak 迁移恢复；无备份则空库启动，后续落盘
        重建新 db，而不是每次 flush 都撞在坏文件上。空 db + 仍有
        titles.json 视为迁移中断，继续迁移而不是把 json 永久挡在门外。
        .bak 只在 db 损坏时用作恢复源：正常清空缓存后 db/json 都不在、
        .bak 若被当迁移源会把已清数据复活。"""
        try:
            db = self._db_path()
            bak = self._state.with_suffix(".json.bak")
            source = None     # 待迁移的 JSON 路径（titles.json 或 .bak）
            loaded = False
            if db.exists():
                try:
                    rows = titles_db.load_all(db)
                except (sqlite3.Error, OSError):
                    _log.warning("titles.db 损坏，隔离后尝试从 JSON 恢复",
                                 exc_info=True)
                    for p in (db, Path(str(db) + "-wal"),
                              Path(str(db) + "-shm")):
                        try:
                            os.replace(p, Path(str(p) + ".corrupt"))
                        except OSError:
                            _log.debug("_load: quarantine %s failed", p,
                                       exc_info=True)
                    if self._state.exists():
                        source = self._state
                    elif bak.exists():
                        source = bak
                else:
                    if rows or not self._state.exists():
                        self._persisted = {k: _ledger_entry(b, o)
                                           for k, b, o in rows}
                        raw_titles, raw_orig = {}, {}
                        for k, b, o in rows:
                            try:
                                raw_titles[k] = json.loads(b)
                            except ValueError:
                                _log.warning(
                                    "_load: dropping corrupt brief row %r", k)
                                continue
                            if o:
                                raw_orig[k] = o
                        titles, orig = self._validate_loaded(
                            raw_titles, raw_orig, db.stat().st_size)
                        self._titles, self._orig = titles, orig
                        loaded = True
                    else:
                        source = self._state   # 空 db：迁移中断，续迁
            elif self._state.exists():
                source = self._state
            if source is not None:
                size = source.stat().st_size
                if size > _STREAM_LOAD_MIN_BYTES:
                    titles, orig = self._load_streaming(source)
                else:
                    j = json.loads(source.read_text(encoding="utf-8"))
                    if not isinstance(j, dict):
                        raise ValueError("titles.json top level is not an object")
                    titles, orig = self._validate_loaded(j.get("titles"),
                                                          j.get("orig"), size)
                self._titles, self._orig = titles, orig
                # 迁移落 db（紧凑形态，与落盘快照同形）；json 留 .bak。
                rows = [(k, json.dumps(_compact_brief(b), ensure_ascii=False),
                         orig.get(k, "")) for k, b in titles.items()]
                titles_db.apply_changes(db, rows, [])
                self._persisted = {k: _ledger_entry(b, o)
                                   for k, b, o in rows}
                if source == self._state:
                    try:
                        os.replace(self._state, bak)
                    except OSError:
                        _log.debug("_load: rename titles.json to .bak failed",
                                   exc_info=True)
                _log.info("%s 已迁移到 SQLite（%d 条），原文件留 .bak",
                          source.name, len(rows))
            elif not loaded:
                self._titles, self._orig = {}, {}
        except Exception:
            _log.debug("_load failed", exc_info=True)
            self._titles, self._orig = {}, {}
            self._persisted = {}
        self._rebuild_index()

    @staticmethod
    def _validate_loaded(titles, orig, file_size: int = 0) -> tuple[dict, dict]:
        """小文件路径的形状校验 + 裁剪：返回内存完整形态的 (titles, orig)。

        titles 非 dict → 整库丢弃（条目形状无法信任）；orig 非 dict →
        只丢 orig（标题可再生，orig 下次写入时补）；条目非 dict、
        orig 值非 str 逐条丢弃。裁剪复用落盘同一规则。
        快捷路径：条数、文件字节都已在上限内时不做逐条算字节
        （落盘紧凑形态只会更小，磁盘文件尺寸已是上界）。
        """
        if not isinstance(titles, dict):
            _log.warning("_load: 'titles' is not an object (%r), "
                         "starting with an empty store", type(titles).__name__)
            return {}, {}
        if not isinstance(orig, dict):
            _log.warning("_load: 'orig' is not an object (%r), discarding it",
                         type(orig).__name__)
            orig = {}
        clean_t: dict = {}
        for k, b in titles.items():
            if not isinstance(b, dict):
                _log.warning("_load: dropping non-object title entry %r", k)
                continue
            clean_t[k] = _expand_brief(b)
        clean_o = {k: v for k, v in orig.items()
                   if k in clean_t and isinstance(v, str)}
        max_n, max_bytes, _ = _cache_cfg()
        if (len(clean_t) <= max_n
                and (max_bytes <= 0 or file_size + 256 <= max_bytes * 0.92)):
            return clean_t, clean_o
        capped, capped_o = _select_capped(list(clean_t.items()),
                                          list(clean_o.items()))
        # _select_capped 返回紧凑形态；内存要完整形态，展开回去。
        return {k: _expand_brief(v) for k, v in capped.items()}, capped_o

    def _load_streaming(self, source: Path | None = None) -> tuple[dict, dict]:
        """大文件流式载入（P1-C10）：按 64KB 块增量读文件并逐条解析
        titles/orig，边读边按条数/字节上限裁剪；任意时刻内存里最多
        只有上限内的条目 + 一个 64KB 读块 + 当前正在解析的值，不再把
        整个超限文件全量读入内存（原先首行即 read_text() 全量读入，
        100MB 级文件峰值内存即 100MB 文本 + 解析后结构）。
        """
        from collections import deque
        dec = json.JSONDecoder()
        max_n, max_bytes, _ = _cache_cfg()
        keep: deque = deque()
        orig: dict = {}
        budget = int(max_bytes * 0.92) if max_bytes > 0 else 0

        # 增量读缓冲：buf 是未消费的文本，pos 是当前解析位置（buf 内偏移）。
        # raw_decode 失败（值被截断）时补读一块再试；已消费前缀只在
        # 完整值之间丢弃（_discard），不影响正在解析的值的字节切片。
        buf = ""
        pos = 0
        eof = False
        f = open(source or self._state, encoding="utf-8")

        def _fill() -> bool:
            nonlocal buf, pos, eof
            if eof:
                return len(buf) - pos > 0
            chunk = f.read(65536)
            if not chunk:
                eof = True
            else:
                buf += chunk
            return len(buf) - pos > 0

        def _discard() -> None:
            nonlocal buf, pos
            if pos > 65536:
                buf = buf[pos:]
                pos = 0

        def _peek() -> str:
            nonlocal pos
            while pos >= len(buf) and not eof:
                if not _fill():
                    break
            return buf[pos] if pos < len(buf) else ""

        def _skip_ws() -> None:
            nonlocal pos
            while True:
                while pos < len(buf) and buf[pos] in " \t\r\n":
                    pos += 1
                if pos < len(buf) or eof:
                    return
                if not _fill():
                    return

        def _raw_decode():
            nonlocal pos
            while True:
                try:
                    val, end = dec.raw_decode(buf, pos)
                    pos = end
                    return val
                except json.JSONDecodeError:
                    if eof:
                        raise
                    if not _fill():
                        raise
                    continue

        try:
            _skip_ws()
            if _peek() != "{":
                raise ValueError("titles.json top level is not an object")
            pos += 1
            while True:
                _skip_ws()
                ch = _peek()
                if ch == "}":
                    pos += 1
                    break
                if ch == ",":
                    pos += 1
                    continue
                if ch == "":
                    raise ValueError("unterminated top-level object")
                key = _raw_decode()
                _skip_ws()
                if _peek() != ":":
                    raise ValueError("expected ':' at top level")
                pos += 1
                _skip_ws()
                if key == "titles":
                    if _peek() != "{":
                        raise ValueError("'titles' is not an object")
                    pos += 1
                    kept_bytes = 0
                    while True:
                        _skip_ws()
                        tch = _peek()
                        if tch == "}":
                            pos += 1
                            break
                        if tch == "":
                            raise ValueError("unterminated 'titles' object")
                        tkey = _raw_decode()
                        _skip_ws()
                        if _peek() != ":":
                            raise ValueError("expected ':' in 'titles'")
                        pos += 1
                        _skip_ws()
                        bstart = pos
                        brief = _raw_decode()
                        if isinstance(brief, dict):
                            size = len(buf[bstart:pos].encode("utf-8"))
                            keep.append((tkey, brief, size))
                            kept_bytes += size
                            while keep and (len(keep) > max_n
                                            or (budget > 0 and kept_bytes > budget)):
                                _, _, old = keep.popleft()
                                kept_bytes -= old
                        else:
                            _log.warning(
                                "_load: dropping non-object title entry %r", tkey)
                        _skip_ws()
                        tch = _peek()
                        if tch == ",":
                            pos += 1
                            _discard()
                            continue
                        if tch == "}":
                            pos += 1
                            break
                        raise ValueError("expected ',' or '}' in 'titles'")
                elif key == "orig":
                    if _peek() != "{":
                        raise ValueError("'orig' is not an object")
                    pos += 1
                    while True:
                        _skip_ws()
                        och = _peek()
                        if och == "}":
                            pos += 1
                            break
                        if och == "":
                            raise ValueError("unterminated 'orig' object")
                        okey = _raw_decode()
                        _skip_ws()
                        if _peek() != ":":
                            raise ValueError("expected ':' in 'orig'")
                        pos += 1
                        _skip_ws()
                        oval = _raw_decode()
                        if isinstance(oval, str):
                            orig[okey] = oval
                        _skip_ws()
                        och = _peek()
                        if och == ",":
                            pos += 1
                            _discard()
                            continue
                        if och == "}":
                            pos += 1
                            break
                        raise ValueError("expected ',' or '}' in 'orig'")
                else:
                    _raw_decode()
                _discard()
        finally:
            f.close()
        # 条数与字节上限都已在解析时增量执行；这里只把存活的紧凑形态
        # 展开成内存完整形态（每条只展开一次，不再往返压缩）。
        titles = {k: _expand_brief(b) for k, b, _ in keep}
        keep_keys = set(titles)
        return titles, {k: v for k, v in orig.items() if k in keep_keys}


    @staticmethod
    def _playable_eps(eps: list[dict]) -> list[dict]:
        """可播集统一口径：标记命中，或存量标记全 False 时按 URL
        形态复判（vodplay 播放页/.mpd 等旧判定漏标，issue#27）；
        复判命中的集回填 direct/resolve 副本，下游播放链按标记走。
        存量 pyspider/直播集一律排除。idj 占位集（direct=False、url 是
        vid token）不算可播，详情加载后 direct=True 才进。"""
        out = []
        for e in eps or []:
            if not isinstance(e, dict) or e.get("pyspider") or e.get("zhibo"):
                continue
            if (e.get("direct") or e.get("resolve") or e.get("t4")
                    or e.get("drpy") or e.get("catvod")
                    or e.get("dblib")
                    or str(e.get("url") or "").startswith("poolpy://")):
                out.append(e)
                continue
            direct, resolvable = providers.ep_url_shape(e.get("url") or "")
            if direct or resolvable:
                out.append(dict(e, direct=direct, resolve=resolvable))
        return out

    def _direct_eps(self, brief: dict, line: str) -> list[dict]:
        return self._playable_eps(brief.get("lines", {}).get(line, []))

    def _t4_rows(self, brief: dict) -> list[dict]:
        rows = {}
        default = self.best_line(brief["guid"])
        lines = ([default] if default else []) + [
            ln for ln in brief.get("lines", {}) if ln != default]
        for line in lines:
            for key, ep in t4.playlist_entries(self._direct_eps(brief, line), line):
                row = rows.setdefault(key, {
                    "key": key, "title": t4.episode_menu_title(ep["title"], key), "per": {}})
                row["per"][line] = ep
        def order(row):
            key = row["key"]
            number = t4.episode_number(key)
            season = t4.episode_season(key)
            return (0 if number and season else 1, season, number, key)
        return sorted(rows.values(), key=order)

    def episode_guid_at(self, og: str, index: int) -> str:
        brief = self.get_title_by_guid(og) or {}
        if brief.get("locator", {}).get("kind") == "t4":
            guids = self._t4_episode_guids.get(og, [])
            if not 0 <= index < len(guids):
                return ""
            return guids[index]
        return episode_guid(og, "", index)

    @staticmethod
    def t4_episode_guid(og: str, key: str) -> str:
        return _h(f"t4ep:{og}:{key}")

    def _index_t4(self, g: str, brief: dict):
        # T4 季走 _season_index，非 T4 反向索引里不得残留同 guid。
        _sg_index = getattr(self, "_season_guid_index", None)
        if _sg_index is not None:
            _sg_index.pop(season_guid(g), None)
        rows = self._t4_rows(brief)
        self._t4_episode_guids[g] = []
        numbered = any(t4.episode_number(row["key"]) for row in rows)
        positions = {}
        for index, row in enumerate(rows):
            eg = _h(f"t4ep:{g}:{row['key']}")
            self._t4_episode_guids[g].append(eg)
            per = row["per"]
            default = next(iter(per))
            season = t4.episode_season(row["key"]) if (
                t4.episode_number(row["key"]) or not numbered) else 0
            positions[season] = positions.get(season, 0) + 1
            self._ep_index[eg] = {
                "ep_guid": eg, "online_guid": g, "index": index, "season": season,
                "episode_number": t4.episode_number(row["key"]) or positions[season],
                "season_guid": season_guid(g, season), "title": brief["title"],
                "default_line": default, "lines": list(per), "_per": {
                    ln: dict(e, ep_title=e["title"]) for ln, e in per.items()},
                "ep_title": row["title"], "line": default, "t4": True,
                "episode_key": row["key"],
            }
            for line in [""] + list(per):
                meta = "e:" + json.dumps({"ep": eg, "line": line or default})
                self._media_index[ep_media_guid(eg, line)] = meta
                self._media_index[ep_video_guid(eg, line)] = meta

    def _drop_t4(self, g: str) -> None:
        """摘除单个 T4 标题的集索引（remember_merged 增量更新用）。"""
        for eg in self._t4_episode_guids.get(g, []):
            ep = self._ep_index.pop(eg, None)
            lines = [""] + list(ep.get("lines", [])) if ep else [""]
            for ln in lines:
                self._media_index.pop(ep_media_guid(eg, ln), None)
                self._media_index.pop(ep_video_guid(eg, ln), None)
        self._t4_episode_guids.pop(g, None)
        self._t4_seasons.pop(g, None)
        _sg_index = getattr(self, "_season_guid_index", None)
        if _sg_index is not None:
            _sg_index.pop(season_guid(g), None)
        for sg in [k for k, v in self._season_index.items()
                   if v.get("online_guid") == g]:
            self._season_index.pop(sg, None)

    def _drop_title_index_locked(self, g: str) -> bool:
        """摘除单个标题的 ep/media 索引（增量更新用）；返回是否碰过 T4。
        调用时须已持 _lock，且 _titles[g] 仍在（_index_brief 的 drop
        路径要读旧 brief 定默认线路）。"""
        old = self._titles.get(g)
        if old is None:
            return False
        if old.get("locator", {}).get("kind") == "t4":
            self._drop_t4(g)
            return True
        self._index_brief(g, old, drop=True)
        return False

    _COLD_SCAN_COOLDOWN_S = 30.0

    def _cold_scan_due(self, kind: str) -> bool:
        """冷 miss 全扫冷却：同类全扫 30s 内只做一次。

        入库走 _index_brief 同步登记 media/season 索引，冷扫只补
        外部直接注入的索引缺口；活跃期 titles_version 持续 bump
        使负缓存失效，未知 guid 逐个全扫曾冻死事件循环（真机
        43 源 item/list 96 行 >90s 被看门狗杀）。冷却内 miss 直接
        返回 None，新入库条目靠正索引命中不受影响。"""
        import time as _time
        now = _time.monotonic()
        last = getattr(self, "_cold_scan_at", None)
        if last is None:
            last = self._cold_scan_at = {}
        if now - last.get(kind, 0.0) < self._COLD_SCAN_COOLDOWN_S:
            return False
        last[kind] = now
        return True

    def _index_title_locked(self, b: dict) -> bool:
        """写入单个标题的 ep/media 索引；返回是否碰过 T4。调用时须已持 _lock。"""
        g = b["guid"]
        if b.get("locator", {}).get("kind") == "t4":
            self._media_index[media_guid(g)] = "t:" + json.dumps(
                {"og": g, "line": ""})
            self._media_index[video_guid(g)] = "t:" + json.dumps(
                {"og": g, "line": ""})
            self._index_t4(g, b)
            return True
        self._index_brief(g, b)
        return False

    def _prune_detail_cache_locked(self):
        """_detail_cache 与标题淘汰同步（调用时须已持 _lock）。

        _detail_cache 以前没有任何淘汰路径，随写入 1:1 增长；现在只留
        仍在库的 online_id，超出条数上限再截最旧。get_detail 在代码库
        内暂无调用方，淘汰不影响任何读路径。
        """
        live = set(self._orig.values())
        for oid in [k for k in self._detail_cache if k not in live]:
            self._detail_cache.pop(oid, None)
        # 与标题内存上限同步：1.5× 条数上限才截，截到条数上限。
        max_n, _, _ = _cache_cfg()
        ceiling = int(max_n * 1.5)
        if len(self._detail_cache) > ceiling:
            for oid in list(self._detail_cache)[:len(self._detail_cache) - max_n]:
                self._detail_cache.pop(oid, None)

    def _rebuild_season_index(self) -> None:
        self._season_index = {}
        self._t4_seasons = {}
        for g, guids in self._t4_episode_guids.items():
            for eg in guids:
                ep = self._ep_index[eg]
                sg = ep["season_guid"]
                if sg not in self._season_index:
                    self._t4_seasons.setdefault(g, []).append(sg)
                self._season_index.setdefault(sg, {
                    "online_guid": g, "season": ep["season"], "episode_guids": [],
                })["episode_guids"].append(eg)

    @staticmethod
    def _best_line_of(brief: dict) -> str | None:
        """best_line 纯版：只看 brief 本体（锁外预计算用）。"""
        best, best_key = None, None
        for ln, eps in (brief.get("lines") or {}).items():
            play = Store._playable_eps(eps)
            if not play:
                continue
            nd = sum(1 for e in play if e.get("direct"))
            key = (nd * 1.5 + (len(play) - nd), nd, len(play))
            if best_key is None or key > best_key:
                best, best_key = ln, key
        return best

    def _build_brief_index(self, g: str, brief: dict):
        """逐集索引纯预计算（根因②）：返回 (ep_entries, media_entries)。

        旧版在 _lock 内逐集逐线建 dict + md5 guid + json.dumps，
        72 brief × 40 集 × 3 线持锁 85ms+。现纯计算移锁外，
        锁内只做 dict.update；per_line 瘦身只留非空字段
        （_ep_resolve 全 .get 读），media meta 字符串同集复用
        同一对象不再重复 dumps。"""
        title_meta = "t:" + json.dumps({"og": g, "line": ""})
        media = {media_guid(g): title_meta, video_guid(g): title_meta}
        eps_entries: dict[str, dict] = {}
        default = self._best_line_of(brief)
        if not default:
            return eps_entries, media
        line_names = list((brief.get("lines") or {}).keys())
        eps_by_line = {ln: self._direct_eps(brief, ln)
                       for ln in line_names}
        base = max(eps_by_line.values(), key=len, default=[])
        default_eps = eps_by_line.get(default) or []
        sg = season_guid(g)
        for i, base_e in enumerate(base):
            if i < len(default_eps):
                base_e = default_eps[i]
            eg = episode_guid(g, "", i)
            per_line = {}
            for ln in line_names:
                eps = eps_by_line[ln]
                if i < len(eps):
                    e = eps[i]
                    one = {"url": e["url"],
                           "ep_title": e.get("title", "")}
                    if e.get("headers"):
                        one["headers"] = e["headers"]
                    for flag in ("resolve", "redirect", "idj",
                                 "zhibo", "dblib", "client_direct",
                                 # >>> PRIVATE:CATVOD
                                 "catvod",
                                 # <<< PRIVATE:CATVOD
                                 # >>> PRIVATE:DRPY
                                 "drpy",
                                 # <<< PRIVATE:DRPY
                                 ):
                        if e.get(flag):
                            one[flag] = True
                    if e.get("xsrc") or e.get("dduo"):
                        one["xsrc"] = True
                    if e.get("series_id"):
                        one["series_id"] = e["series_id"]
                    if e.get("play_from"):
                        one["play_from"] = e["play_from"]
                    per_line[ln] = one
            eps_entries[eg] = {
                "ep_guid": eg, "online_guid": g, "index": i, "season": 1,
                "season_guid": sg, "title": brief.get("title", ""),
                "default_line": default, "lines": list(per_line.keys()),
                "_per": per_line,
                "ep_title": base_e.get("title", ""), "line": default,
            }
            # 全部线路名都登记 media/video guid（issue#27 口径不变）。
            for ln in line_names:
                eff = ln if ln in per_line else default
                meta = "e:" + json.dumps({"ep": eg, "line": eff})
                media[ep_media_guid(eg, ln)] = meta
                media[ep_video_guid(eg, ln)] = meta
            meta = "e:" + json.dumps({"ep": eg, "line": default})
            media[ep_media_guid(eg, "")] = meta
            media[ep_video_guid(eg, "")] = meta
        return eps_entries, media

    def _apply_brief_index_locked(self, g: str, eps_entries: dict,
                                  media: dict, drop: bool = False,
                                  season: bool = True) -> None:
        """锁内应用预计算索引（只做 dict 更新/摘除）。"""
        _sg_index = getattr(self, "_season_guid_index", None)
        if _sg_index is None:
            _sg_index = self._season_guid_index = {}
        if drop:
            for eg in eps_entries:
                self._ep_index.pop(eg, None)
            for k in media:
                self._media_index.pop(k, None)
            if season:
                _sg_index.pop(season_guid(g), None)
        else:
            self._ep_index.update(eps_entries)
            self._media_index.update(media)
            if season:
                _sg_index[season_guid(g)] = g

    def _index_brief(self, g: str, brief: dict, drop: bool = False) -> None:
        """单个标题写入（drop=True 时从）ep/media 反查索引。"""
        eps_entries, media = self._build_brief_index(g, brief)
        self._apply_brief_index_locked(g, eps_entries, media, drop=drop)

    def _rebuild_index(self):
        """重建 ep / media 反查索引（集身份与线路解耦，media guid 携带线路）。"""
        self._ep_index = {}
        self._media_index = {}
        self._t4_episode_guids = {}
        self._season_index = {}
        self._t4_seasons = {}
        self._season_guid_index = {}
        self._miss_cache_map().clear()
        for g, brief in self._titles.items():
            if brief.get("locator", {}).get("kind") == "t4":
                self._media_index[media_guid(g)] = "t:" + json.dumps({"og": g, "line": ""})
                self._media_index[video_guid(g)] = "t:" + json.dumps({"og": g, "line": ""})
                self._index_t4(g, brief)
                continue
            self._index_brief(g, brief)
        self._rebuild_season_index()

    def resolve_media_guid(self, mg: str) -> Optional[dict]:
        """media/video guid -> 可播放目标（含 url/line/index）。"""
        if not mg:
            return None
        ref = self._media_index.get(mg)
        # 冷 miss 恢复（索引不完整时从集索引重建确定性映射）：
        # 第 12 项后只扫一次——扫描途中把遇到的 ep/line 映射回填
        # _media_index（反向索引补全，后续同类 guid 直接命中），
        # 扫不到的 guid 入负缓存（指纹失效），未知 guid 被播放器
        # 反复轮询时不再每次数万次 md5 全扫。
        if not ref:
            if self._guid_miss_cached("media", mg):
                return None
            if not self._cold_scan_due("media"):
                return None
            for ep_g, ep in list(self._ep_index.items()):
                for line in list(ep.get("_per", {})):
                    cands = (ep_media_guid(ep_g, line),
                             ep_video_guid(ep_g, line))
                    if mg not in cands and all(
                            c in self._media_index for c in cands):
                        continue
                    meta = "e:" + json.dumps({"ep": ep_g, "line": line})
                    for cand in cands:
                        self._media_index.setdefault(cand, meta)
                    if mg in cands:
                        target = self._ep_resolve(ep_g, line)
                        if target:
                            self._media_index[mg] = meta
                            return target
            self._guid_miss_remember("media", mg)
            return None
        kind, payload = ref[:1], ref[2:]
        try:
            meta = json.loads(payload)
        except ValueError:
            _log.debug("resolve_media_guid failed", exc_info=True)
            return None
        if kind == "e":
            return self._ep_resolve(meta["ep"], meta.get("line"))
        r = self.resolve_episode(meta["og"], meta.get("line") or None)
        if not r:
            return None
        return dict(r, online_guid=meta["og"], ep_guid="", kind="title")

    def get_episode_target(self, ep_g: str, line: str | None = None) -> Optional[dict]:
        """供播放层按指定线路解析某一集（line 非法时回退默认线路）。"""
        return self._ep_resolve(ep_g, line)

    def _ep_resolve(self, ep_g: str, line: str | None = None) -> Optional[dict]:
        ep = self._ep_index.get(ep_g)
        if not ep:
            return None
        ln = line if line in ep["_per"] else ep["default_line"]
        if ep.get("t4") and line and line not in ep["_per"]:
            return None
        one = ep["_per"][ln]
        return {
            "ep_guid": ep_g, "online_guid": ep["online_guid"], "line": ln,
            "index": ep["index"], "url": one["url"], "headers": one.get("headers", {}),
            "ep_title": one["ep_title"] or ep["ep_title"], "title": ep["title"],
            "resolve": one.get("resolve", False),
            "redirect": one.get("redirect", False),
            "xsrc": one.get("xsrc", False),
            "idj": bool(one.get("idj")), "zhibo": bool(one.get("zhibo")),
            "dblib": bool(one.get("dblib")),
            "client_direct": bool(one.get("client_direct")),
            "series_id": one.get("series_id", ""),
            # >>> PRIVATE:CATVOD
            "catvod": bool(one.get("catvod")),
            # <<< PRIVATE:CATVOD
            # >>> PRIVATE:DRPY
            "drpy": bool(one.get("drpy")),
            # <<< PRIVATE:DRPY
            "play_from": one.get("play_from", ""),
            "t4": bool(one.get("t4")),
            "episode_key": one.get("episode_key", ""),
            "total": self.episode_count(ep["online_guid"]) if ep.get("t4") else
            max((len(self._direct_eps(
                self._titles[ep["online_guid"]], _ln))
                for _ln in self._titles[ep["online_guid"]]
                .get("lines", {})), default=0),
            "season_guid": ep["season_guid"], "season": ep.get("season", 1),
            "episode_number": ep.get("episode_number", ep["index"] + 1), "kind": "episode",
        }

    def get_episode(self, ep_g: str) -> Optional[dict]:
        ep = self._ep_index.get(ep_g)
        if not ep:
            return None
        d = dict(ep)
        d.pop("_per", None)
        return d

    def tv_episode_guids(self, og: str, *, regular_only: bool = False) -> list[str]:
        """某 TV（默认线路）按顺序的全部集 guid（与 episode/list 一致）。"""
        line = self.best_line(og)
        if not line:
            return []
        if self._titles[og].get("locator", {}).get("kind") == "t4":
            guids = list(self._t4_episode_guids.get(og, []))
            regular = [eg for eg in guids if self._ep_index[eg]["season"] > 0]
            return regular if regular_only and regular else guids
        n = max((len(self._direct_eps(self._titles[og], _ln))
                 for _ln in self._titles[og].get("lines", {})),
                default=0)
        return [episode_guid(og, "", i) for i in range(n)]

    def seasons(self, og: str) -> list[dict]:
        brief = self.get_title_by_guid(og) or {}
        if brief.get("locator", {}).get("kind") != "t4":
            return [{"guid": season_guid(og), "season": 1,
                     "episode_guids": self.tv_episode_guids(og)}]
        rows = [dict(self._season_index[sg], guid=sg)
                for sg in self._t4_seasons.get(og, [])]
        return sorted(rows, key=lambda row: (row["season"] == 0, row["season"]))

    def get_season(self, sg: str) -> Optional[dict]:
        self._ensure_loaded()
        meta = self._season_index.get(sg)
        if meta is not None:
            return dict(meta)
        # 非 T4 季 guid 反向索引（第 12 项）：命中先自校验（标题
        # 仍在、未转 T4、guid 对得上），外部直接改 _titles 造成
        # 的陈旧条目当场摘除，不回幽灵季。
        index = getattr(self, "_season_guid_index", None)
        if index is None:
            index = self._season_guid_index = {}
        og = index.get(sg)
        if og:
            brief = self._titles.get(og)
            if brief is not None and brief.get(
                    "locator", {}).get("kind") != "t4" \
                    and season_guid(og) == sg:
                return {"online_guid": og, "season": 1,
                        "episode_guids": self.tv_episode_guids(og)}
            index.pop(sg, None)
        if self._guid_miss_cached("season", sg):
            return None
        if not self._cold_scan_due("season"):
            return None
        # 索引未覆盖（外部直接注入 _titles 等）：全扫一次并把
        # 全部非 T4 季 guid 建进反向索引，之后命中/miss 都 O(1)。
        found = None
        for g, brief in list(self._titles.items()):
            if brief.get("locator", {}).get("kind") == "t4":
                continue
            s = season_guid(g)
            index[s] = g
            if s == sg:
                found = g
        if found is not None:
            return {"online_guid": found, "season": 1,
                    "episode_guids": self.tv_episode_guids(found)}
        self._guid_miss_remember("season", sg)
        return None

    def episode_lines(self, ep_g: str) -> list[str]:
        ep = self._ep_index.get(ep_g)
        return list(ep["_per"].keys()) if ep else []

    def target_lines(self, target: dict) -> list[dict]:
        """给定 resolve 出的播放目标，枚举该集（或电影正片）在各线路下的地址。
        返回 [{line,url,m3u8}]，默认线路排最前。"""
        og = target.get("online_guid")
        brief = self._titles.get(og)
        if not brief:
            return []
        if brief.get("locator", {}).get("kind") == "t4":
            eg = target.get("ep_guid") or self.episode_guid_at(
                og, int(target.get("index") or 0))
            return [dict(self._ep_resolve(eg, line), m3u8=False)
                    for line in self.episode_lines(eg)]
        idx = int(target.get("index", 0) or 0)
        default = self.best_line(og)
        out, seen_url = [], set()
        ordered = ([default] if default else []) + \
                  [ln for ln in brief.get("lines", {}) if ln != default]
        for ln in ordered:
            eps = self._direct_eps(brief, ln)
            if idx >= len(eps):
                continue
            url = eps[idx]["url"]
            # idj 双清晰度线集 id 相同（4K/1080P 共用 eid），只按
            # url 去重会吃掉一条、播放菜单无从选线；idj 线去重键
            # 带线名，CMS 保持只按 url（同址多线是重复）。
            dedup_key = ((url, ln) if eps[idx].get("idj") else url)
            if dedup_key in seen_url:
                continue
            seen_url.add(dedup_key)
            out.append({"line": ln, "url": url,
                        "m3u8": bool(re.search(r"\.m3u8(\?|$)", url, re.I)),
                        "redirect": bool(eps[idx].get("redirect")),
                        "resolve": bool(eps[idx].get("resolve")),
                        "xsrc": bool(eps[idx].get("xsrc") or eps[idx].get("dduo")),
                        # >>> PRIVATE:CATVOD
                        "catvod": bool(eps[idx].get("catvod")),
                        # <<< PRIVATE:CATVOD
                        # >>> PRIVATE:DRPY
                        "drpy": bool(eps[idx].get("drpy")),
                        # <<< PRIVATE:DRPY
                        # idj/series_id 必须带：播放菜单/种子起播靠它认
                        # idj 线并走 _filter_idj_playable + play() 解析，
                        # 缺标记时 idj 线被当普通 url、过滤成死代码
                        # （其它三处 _index_brief/_ep_resolve/
                        # resolve_episode 都带，唯独这里漏）。
                        "idj": bool(eps[idx].get("idj")),
                        "series_id": eps[idx].get("series_id", ""),
                        "play_from": eps[idx].get("play_from", ""),
                        "zhibo": bool(eps[idx].get("zhibo")),
                        "dblib": bool(eps[idx].get("dblib")),
                        "client_direct": bool(eps[idx].get("client_direct")),
                        "online_guid": og, "index": idx,
                        "headers": eps[idx].get("headers", {})})
        return out

    def _prune_memory_locked(self, keep_keys: set):
        """内存软上限：条数远超配置上限时，丢最旧的非保护条目。
        磁盘裁剪只影响落盘快照；这个防止长跑进程内存与索引无界增长（issue #42）。

        淘汰时同步摘除该标题的 ep/media 索引与 _detail_cache 条目：
        旧实现只清 _titles/_orig，索引里残留的集/media guid 会让
        resolve 走到已淘汰标题上（甚至抛 KeyError）。"""
        max_n, _, _ = _cache_cfg()
        ceiling = int(max_n * 1.5)
        pruned: list = []
        if len(self._titles) > ceiling:
            keys = [k for k in self._titles.keys() if k not in keep_keys]
            drop_n = len(self._titles) - max_n
            t4_touched = False
            for k in keys[:max(0, drop_n)]:
                # 先摘索引（需旧 brief 仍在 _titles 里定默认线路），再删数据。
                t4_touched = self._drop_title_index_locked(k) or t4_touched
                self._titles.pop(k, None)
                self._orig.pop(k, None)
                pruned.append(k)
            if t4_touched:
                self._rebuild_season_index()
            # 淘汰 key 入脏集：下次落盘删对应行（单独淘汰不触发
            # 写盘，与旧语义一致，避免淘汰即写盘风暴）。
            self._dirty_keys.update(pruned)
        if getattr(self, "_load_state", "ready") == "ready":
            self._prune_detail_cache_locked()
        return pruned

    def trim_memory(self, level: int = 1) -> dict:
        """memguard 回调：只裁可重建的详情缓存/过期起播凭证，
        不动 _titles 本体（历史卡片数据，淘汰走既有内存软上限）；
        level>=2 额外触发一次软上限淘汰（超 1.5 倍上限才真删，
        淘汰行随下次落盘删除）。"""
        now = time.time()
        with self._lock:
            detail_before = len(self._detail_cache)
            if level >= 2:
                self._detail_cache.clear()
            else:
                for k in list(self._detail_cache)[:detail_before // 2]:
                    self._detail_cache.pop(k, None)
            play_before = len(self._play)
            expired = [k for k, v in self._play.items()
                       if now - v.get("ts", 0) >= _TTL]
            for k in expired:
                self._play.pop(k, None)
            if level >= 2 and len(self._play) > 1:
                oldest = sorted(self._play,
                                key=lambda k: self._play[k].get("ts", 0))
                for k in oldest[:len(oldest) // 2]:
                    self._play.pop(k, None)
            # 未载入时不为裁剪强行载入全池（内存压力下更不该）：
            # detail/play 是内存态可裁，标题本体等载入后下轮再裁。
            pruned = (self._prune_memory_locked(set())
                      if level >= 2 and getattr(self, "_load_state", "ready") == "ready"
                      else [])
            if pruned:
                self._titles_version += 1
                self._schedule_flush(set())
            return {"detail_dropped": detail_before - len(self._detail_cache),
                    "play_dropped": play_before - len(self._play),
                    "titles_pruned": len(pruned)}

    def _snapshot_capped(self) -> tuple[dict, dict]:
        """在锁内只拷贝条目列表，条数/字节裁剪与逐条 json.dumps 算字节
        都在锁外做（旧实现持锁算字节，4000 条约 0.3 秒阻塞搜索/读）。
        返回落盘用快照：titles 为紧凑形态（见 _compact_brief）。
        只裁剪落盘内容，不动内存；按插入顺序丢最旧（dict 保序，最近搜索在后）。
        真增量落盘后本方法只剩载入裁剪/测试用途，flush 不再走它。"""
        self._ensure_loaded()
        with self._lock:
            g_items = list(self._titles.items())
            o_items = list(self._orig.items())
        return _select_capped(g_items, o_items)

    def _flush_now(self) -> bool:
        with self._flush_lock:
            return self._flush_now_locked()

    def _flush_now_locked(self) -> bool:
        """实际落盘（真增量）：只序列化/写变化行，锁外做 IO。

        变化范围：mutator 报的 _dirty_keys + key 集差发现的外部
        增删（集合运算 O(n) 无序列化，4000 条可忽略）；_dirty_full
        （外部原地改 brief、范围未知）才全量 dumps 比指纹，仍只
        写指纹变化的行。容量上限由 titles_db 同事务按 seq 淘汰，
        不再每轮全量快照裁剪+全行 seq 校准。

        P1-18：快照时记下 _dirty_seq 并摘走脏集；写盘期间的新
        变化进新脏集、代际变化，落盘后脏标记保留由防抖线程补写。
        失败把摘走的脏集放回，下轮重试。无变化返回 False 不碰盘。"""
        with self._lock:
            if not self._dirty:
                return False
            seq = self._dirty_seq
            keys = self._dirty_keys
            full = self._dirty_full
            self._dirty_keys = set()
            self._dirty_full = False
            if not keys and not full:
                full = True     # 手工置脏/旧调用：范围未知，对账
            if self._persisted and not self._db_path().exists():
                # db 被外部删除而账本还在：全量对账重建，避免账本
                # 以为已落盘、实际只写变化行丢其余数据。
                full = True
                self._persisted = {}
                self._evicted_keys = set()
            evicted_snapshot = set(self._evicted_keys)
            title_keys = set(self._titles)
            persisted = dict(self._persisted)
            # 外部直接增删 _titles（管理页清缓存/强制刷新 pop）靠
            # key 集差兜底，不依赖调用方报脏键。
            deletes = sorted(set(persisted) - title_keys)
            if full:
                candidates = list(self._titles.items())
            else:
                want = (keys | (title_keys - set(persisted))) & title_keys
                # 按 _titles 插入序（seq 追加序即新近度，批内保序）
                candidates = [(k, v) for k, v in self._titles.items()
                              if k in want]
            orig_map = {k: self._orig.get(k, "") for k, _ in candidates}
        try:
            upserts: list = []
            ledger: dict = {}
            for k, brief in candidates:
                brief_json = json.dumps(_compact_brief(brief),
                                        ensure_ascii=False)
                entry = _ledger_entry(brief_json, orig_map[k])
                if persisted.get(k) == entry and not (
                        k in keys and k in evicted_snapshot):
                    continue    # 指纹未变：不写（淘汰行显式变脏除外）
                upserts.append((k, brief_json, orig_map[k]))
                ledger[k] = entry
            max_n, max_bytes, _ = _cache_cfg()
            result = titles_db.apply_changes(
                self._db_path(), upserts, deletes,
                max_n=max_n, max_bytes=max_bytes)
        except Exception:
            _log.debug("_flush_now failed", exc_info=True)
            with self._lock:
                self._dirty_keys |= keys
                self._dirty_full = self._dirty_full or full
                self._dirty = True
            return False
        with self._lock:
            for k in deletes:
                self._persisted.pop(k, None)
                self._evicted_keys.discard(k)
            self._persisted.update(ledger)
            # 淘汰行保留账本指纹（见 _evicted_keys 注释）；本轮写回
            # 且未再被淘汰的行解除淘汰登记。
            evicted_now = set(result.get("evicted", []))
            self._evicted_keys |= evicted_now
            self._evicted_keys -= (set(ledger) - evicted_now)
            if self._dirty_seq == seq:
                self._dirty = False
            # 代际变了：写盘期间有新脏数据，_dirty 保持 True 补写。
        return True

    def flush(self, wait: bool = True) -> bool:
        """对外的立即落盘（关闭进程时调用）。wait=True 时同步写完。

        P1-18：写盘期间若又有新变化落进来，补写一次（最多 3 轮），
        避免刚落盘的快照丢新数据；无变化时直接返回 True，不碰磁盘。"""
        if getattr(self, "_load_state", None) == "loading":
            self._ensure_loaded()
        with self._lock:
            if not self._dirty:
                return True
        if wait:
            for _ in range(3):
                self._flush_now()
                with self._lock:
                    if not self._dirty:
                        return True
            return False
        self._ensure_writer()
        return True

    def close(self):
        """进程关闭：停掉防抖线程并尽力把最后一批脏数据写盘。

        P1-18：写盘期间若又有新变化，补写（最多 3 轮）；无变化时不碰磁盘。"""
        if getattr(self, "_load_state", None) == "loading":
            # 等在飞载入落定（迁移/隔离坏 db 不被关机打断一半）；
            # pending 且无脏数据时不为关机强行载入。
            self._ensure_loaded()
        self._closing = True
        try:
            for _ in range(3):
                if not self._dirty:
                    break
                self._flush_now()
        except Exception:
            _log.debug("close failed", exc_info=True)
            pass

    @staticmethod
    def _max_eps(lines) -> int:
        if not isinstance(lines, dict):
            return 0
        return max((len(v or []) for v in lines.values()), default=0)

    @classmethod
    def _protect_brief(cls, old: dict | None, new: dict,
                       *, require_loaded: bool = False) -> dict:
        """新 brief 不得擦掉已补 detail / 全集选集（issue#25 P0-3）。

        CMS 此前无防覆盖：详情补全 40 集后，聚合搜索/分类库的
        1 集 brief 再 remember 就把选集墙打回 1 集（idj/drpy 有
        同款保护，CMS 漏了）。规则：旧 brief 已 loaded 而新 brief
        未 loaded，或新 brief 单线最多 1 集而旧 brief 多集时，
        线路按 key 取更长者合并（新源新线不丢），locator 保留
        旧的 loaded 标记与 origins；空元数据字段不擦旧值，
        catalog 归属字段缺失时保留旧归属。
        """
        if not old:
            return new
        out = dict(new)
        for f in ("poster", "overview", "remarks", "actor", "director",
                  "year", "area", "score", "type_name",
                  "catalog_cat", "catalog_scope", "catalog_source",
                  "catalog_route", "ep_durations"):
            if not out.get(f) and old.get(f):
                out[f] = old[f]
        cands = list(out.get("poster_candidates") or [])
        for c in old.get("poster_candidates") or []:
            if c not in cands:
                cands.append(c)
        if len(cands) > 1:
            out["poster_candidates"] = cands[:4]
        old_lines = old.get("lines") or {}
        new_lines = out.get("lines") or {}
        if not old_lines:
            return out
        oloc = old.get("locator") or {}
        nloc = out.get("locator") or {}
        protect = (bool(oloc.get("loaded_at"))
                   and not nloc.get("loaded_at")) or (
                       not require_loaded
                       and cls._max_eps(new_lines) <= 1
                       < cls._max_eps(old_lines))
        if not protect:
            return out
        merged = {str(k): v for k, v in old_lines.items()}
        for k, v in new_lines.items():
            if str(k) not in merged or len(v or []) > len(
                    merged[str(k)] or []):
                merged[str(k)] = v
        out["lines"] = merged
        loc = dict(oloc)
        # 新 locator 的非 loaded 字段（如 origins 扩充）并入，
        # 但 loaded_at 以旧为准不被占位 brief 清掉。
        for k, v in nloc.items():
            if k == "origins" and isinstance(v, list):
                merged_o = list(loc.get("origins") or [])
                for o in v:
                    if o not in merged_o:
                        merged_o.append(o)
                loc["origins"] = merged_o[:6]
            elif k != "loaded_at" and v:
                loc[k] = v
        if oloc.get("loaded_at"):
            loc["loaded_at"] = oloc["loaded_at"]
        if loc:
            out["locator"] = loc
        return out

    def clear_all(self) -> None:
        """清缓存：等在飞 flush 落完再清内存删 db，防在飞快照
        在 unlink 后重建 titles.db 复活已清数据（复核确证 T2）。
        全程持 _flush_lock，防抖线程的下一轮 flush 只能排在其后，
        且清后 _dirty=False、内存为空，不会再写回。"""
        # 懒加载未完成时先等载入落定再清，否则后台载入会在清
        # 完之后把磁盘数据写回内存（甚至迁移重建 db）复活。
        self._ensure_loaded()
        self._closing = True
        with self._flush_lock:
            with self._lock:
                self._titles, self._orig = {}, {}
                self._ep_index, self._media_index = {}, {}
                # 季/T4/detail/play 索引一并清（issue#25 P1）：漏清
                # _season_index 等会让清缓存后季 guid 仍解析到
                # 已清标题，详情/选集报幽灵数据。
                self._season_index = {}
                self._t4_episode_guids = {}
                self._t4_seasons = {}
                self._season_guid_index = {}
                self._miss_cache_map().clear()
                self._detail_cache = {}
                self._play = {}
                self._dirty = False
                self._dirty_at = 0.0
                self._dirty_keys = set()
                self._dirty_full = False
                self._persisted = {}
                self._evicted_keys = set()
                self._titles_version += 1
            for _f in (self._db_path(),
                       self._db_path().with_suffix(".db-wal"),
                       self._db_path().with_suffix(".db-shm"),
                       self._state,
                       self._state.with_suffix(".json.bak")):
                _f.unlink(missing_ok=True)
            # 清完恢复 writer 资格：调用方通常随即重启服务，但重启
            # 失败时 _closing 恒 True 会让后续新数据永远不落盘。
            # 此刻 _dirty=False 且持 _flush_lock，旧 writer 即使
            # 还活着也不会把已清数据写回。
            self._closing = False
            self._writer_started = False

    def forget_provider(self, provider: str) -> int:
        """移除某 provider 的全部标题 brief（本地 .db 库停用/删除用）。

        停用后影片同步从库/搜索/详情消失；重新启用后浏览/搜索会按
        同一 guid 重新入库，历史进度按 guid 自然接回。返回移除数。
        只动 brief 池，历史/收藏记录（history/marks）不在此列。"""
        provider = str(provider or "")
        if not provider:
            return 0
        return self.forget_providers({provider})

    def forget_providers(self, providers) -> int:
        """批量移除多个 provider 的 brief（订阅重置清被删源用）。

        单遍扫描标题池（逐源调 forget_provider 是源数×标题数）；
        聚合 brief 剥掉被删源线路、无线可播整条删，口径与单源版
        一致。历史/收藏记录不动，重新订阅后同 guid 自然接回。"""
        wanted = {str(p or "") for p in (providers or ()) if str(p or "")}
        if not wanted:
            return 0
        self._ensure_loaded()

        def _oid_provider(oid) -> str:
            return str(oid or "").split(":", 1)[0]

        with self._lock:
            keys = [g for g, b in self._titles.items()
                    if _oid_provider(b.get("online_id")) in wanted
                    or str((b.get("locator") or {}).get("source_id")
                           or "") in wanted]
            key_set = set(keys)
            # 聚合 brief 的 rep 是他源、线路里混着被删源 provider::线：
            # 只删 rep 匹配的 brief 会让被删源线路仍可经聚合 brief
            # 播放。剥掉被删源线路，无线可播的整条删。
            stripped: list[str] = []
            for g, b in list(self._titles.items()):
                if g in key_set:
                    continue
                lines = b.get("lines") or {}
                kept = {}
                for name, eps in lines.items():
                    if "::" in str(name) and str(name).split(
                            "::", 1)[0] in wanted:
                        continue
                    if eps and all(
                            isinstance(e, dict) and str(
                                e.get("play_from") or "")
                            .split(":", 1)[0] in wanted
                            for e in eps):
                        continue
                    kept[name] = eps
                loc = b.get("locator") or {}
                origins = [o for o in (loc.get("origins") or [])
                           if not (isinstance(o, dict)
                                   and str(o.get("source_id") or "")
                                   in wanted)]
                if len(kept) == len(lines) and len(origins) == len(
                        loc.get("origins") or []):
                    continue
                t4_touched = self._drop_title_index_locked(g)
                if not kept:
                    self._titles.pop(g, None)
                    self._orig.pop(g, None)
                    keys.append(g)
                    key_set.add(g)
                else:
                    nb = dict(b, lines=kept)
                    if loc:
                        nb["locator"] = dict(loc, origins=origins)
                    self._titles[g] = nb
                    self._index_title_locked(nb)
                    stripped.append(g)
                if t4_touched:
                    self._rebuild_season_index()
            t4_touched = False
            for g in keys:
                if g not in self._titles:
                    continue
                t4_touched = self._drop_title_index_locked(g) or t4_touched
                self._titles.pop(g, None)
                self._orig.pop(g, None)
            for oid in [k for k in self._detail_cache
                        if _oid_provider(k) in wanted]:
                self._detail_cache.pop(oid, None)
            # 被删源 guid 的负缓存一并失效（指纹本也会变，双保险）。
            self._miss_cache_map().clear()
            changed = keys + stripped
            if changed:
                if t4_touched:
                    self._rebuild_season_index()
                self._dirty_keys.update(changed)
                self._titles_version += 1
                self._schedule_flush(set(changed))
            return len(keys)

    def refresh_dblib_direct(self, source_id: str, direct: bool) -> int:
        """原地翻 .db 线直连标记（修 bug「直连切换后续播/收藏
        仍走旧标记」）：含跨源合并 brief 里的 .db 线；不删 brief，
        续播/收藏身份不断。返回触及的 brief 数。"""
        sid = str(source_id or "")
        if not sid:
            return 0
        self._ensure_loaded()
        touched: list[str] = []
        with self._lock:
            for g, b in list(self._titles.items()):
                loc = b.get("locator") or {}
                own = str(loc.get("source_id") or "") == sid
                lines = b.get("lines") or {}
                new_lines = {}
                hit = False
                for name, eps in lines.items():
                    provider = str(name).split("::", 1)[0] \
                        if "::" in str(name) else ""
                    new_eps = []
                    for e in eps or []:
                        if isinstance(e, dict) and e.get("dblib") and (
                                own or provider == sid or str(
                                    e.get("play_from") or "").split(
                                        ":", 1)[0] == sid):
                            if bool(e.get("client_direct")) != bool(direct):
                                e = dict(e, client_direct=bool(direct))
                                hit = True
                        new_eps.append(e)
                    new_lines[name] = new_eps
                if own and bool(loc.get("direct_play")) != bool(direct):
                    hit = True
                if not hit:
                    continue
                self._drop_title_index_locked(g)
                nb = dict(b, lines=new_lines)
                if loc:
                    nb["locator"] = dict(loc, direct_play=bool(direct)) \
                        if own else loc
                self._titles[g] = nb
                self._index_title_locked(nb)
                touched.append(g)
            if touched:
                self._dirty_keys.update(touched)
                self._titles_version += 1
                self._schedule_flush(set(touched))
        return len(touched)

    def remember_titles(self, titles: list[providers.OnlineTitle]) -> list[dict]:
        self._ensure_loaded()
        import inject
        now = time.time()
        briefs = []
        with self._lock:
            # P1-18：只有标题/来源真实变化才记脏；内容完全相同的重复
            # 写入（如同一搜索结果反复入库）不再触发写盘。_detail_cache
            # 与 _play 只在内存，不计入脏判断。
            # 增量索引（与 remember_merged 同款）：只摘除/写入本批标题
            # 的索引，不再每次全量 _rebuild_index（4000 条下 10 秒级，
            # 且全程持锁阻塞搜索）。
            changed = False
            changed_keys: set = set()
            t4_touched = False
            for t in titles:
                g = make_guid(t)
                b = self._protect_brief(
                    self._titles.get(g), inject.brief_of(t),
                    require_loaded=True)
                if self._titles.get(g) != b or self._orig.get(g) != t.online_id:
                    changed = True
                    changed_keys.add(g)
                if self._titles.get(g) is not None:
                    t4_touched = self._drop_title_index_locked(g) or t4_touched
                self._titles[g] = b
                self._orig[g] = t.online_id
                self._detail_cache[t.online_id] = t
                briefs.append(b)
            self._play = {k: v for k, v in self._play.items() if now - v["ts"] < _TTL}
            pruned = self._prune_memory_locked({make_guid(t) for t in titles})
            if changed or pruned:
                self._titles_version += 1
            if changed:
                self._schedule_flush(changed_keys)
            # 同一批里同一 guid 出现多次时只索引最后一份，避免旧份残留。
            index_targets: dict = {}
            for b in briefs:
                index_targets[b["guid"]] = b
            for b in index_targets.values():
                t4_touched = self._index_title_locked(b) or t4_touched
            if t4_touched:
                self._rebuild_season_index()
        return briefs

    def remember_merged(self, briefs: list[dict]) -> list[dict]:
        """保存跨源合并后的 brief（guid 已在 brief 内确定）。

        只增量更新本批 brief 的索引。分片放锁（冻结根因②）：
        旧版整批持 _lock 逐集建索引（72×40集×3线持锁 85ms+，
        loop 上调用时直接冻住全站）。现批次间用 _remember_lock
        串行（防同 guid 并发覆盖语义回退），每片：锁内快照旧
        brief 并做防覆盖归一 → 锁外预计算新旧索引载荷 →
        锁内短暂应用（标题+索引同片原子）→ sleep(0) 让出。
        读者只在单片应用的 dict 更新期间等待。
        """
        self._ensure_loaded()
        if not briefs:
            return briefs
        remember_lock = getattr(self, "_remember_lock", None)
        if remember_lock is None:
            remember_lock = self._remember_lock = threading.Lock()
        changed = False
        changed_keys: set = set()
        t4_touched = False
        with remember_lock:
            for chunk_start in range(0, len(briefs), _REMEMBER_CHUNK):
                chunk = briefs[chunk_start:chunk_start + _REMEMBER_CHUNK]
                # 片内同 guid 只留最后一份（旧份索引不残留）。
                order: dict[str, int] = {}
                for i, b in enumerate(chunk):
                    order[b["guid"]] = chunk_start + i
                prepared = []
                with self._lock:
                    for b in chunk:
                        old = self._titles.get(b["guid"])
                        prepared.append([b, old])
                # 防覆盖归一 + 索引预计算全在锁外（old 为引用快照，
                # brief 对象不原地改写，归一产生新 dict）。
                seen_guids: set = set()
                items = []
                for b, old in reversed(prepared):
                    if b["guid"] in seen_guids:
                        continue
                    seen_guids.add(b["guid"])
                    items.append((b, old))
                items.reverse()
                payloads = []
                for b, old in items:
                    if b.get("locator", {}).get("kind") == "t4" \
                            and old and old.get("lines"):
                        locator = dict(b["locator"], loaded_at=0)
                        b = dict(b, lines=old["lines"], locator=locator)
                    elif old:
                        b = self._protect_brief(old, b)
                    briefs[order[b["guid"]]] = b
                    is_t4 = b.get("locator", {}).get("kind") == "t4"
                    old_t4 = bool(old) and \
                        old.get("locator", {}).get("kind") == "t4"
                    drop_payload = None
                    if old is not None and not old_t4:
                        drop_payload = self._build_brief_index(
                            b["guid"], old)
                    new_payload = None
                    if not is_t4:
                        new_payload = self._build_brief_index(
                            b["guid"], b)
                    payloads.append(
                        (b, old, is_t4, old_t4, drop_payload, new_payload))
                with self._lock:
                    for (b, old, is_t4, old_t4,
                         drop_payload, new_payload) in payloads:
                        g = b["guid"]
                        if g not in self._orig or old is None or old != b:
                            changed = True
                            changed_keys.add(g)
                        if old is not None:
                            if old_t4:
                                self._drop_t4(g)
                                t4_touched = True
                            elif drop_payload is not None:
                                self._apply_brief_index_locked(
                                    g, drop_payload[0], drop_payload[1],
                                    drop=True)
                        self._titles[g] = b
                        self._orig.setdefault(g, b.get("online_id", ""))
                        if is_t4:
                            title_meta = "t:" + json.dumps(
                                {"og": g, "line": ""})
                            self._media_index[media_guid(g)] = title_meta
                            self._media_index[video_guid(g)] = title_meta
                            self._index_t4(g, b)
                            t4_touched = True
                        elif new_payload is not None:
                            self._apply_brief_index_locked(
                                g, new_payload[0], new_payload[1])
                    if getattr(self, "_load_state", "ready") != "ready":
                        # 载入降级期写入登记，载入完成时合并（根因⑥）。
                        pending = getattr(
                            self, "_pending_during_load", None)
                        if pending is None:
                            pending = self._pending_during_load = {}
                        for b, *_rest in payloads:
                            pending[b["guid"]] = b
                if chunk_start + _REMEMBER_CHUNK < len(briefs):
                    time.sleep(0)
            with self._lock:
                pruned = self._prune_memory_locked(
                    {b["guid"] for b in briefs})
                if changed or pruned:
                    self._titles_version += 1
                if changed:
                    self._schedule_flush(changed_keys)
                if t4_touched:
                    self._rebuild_season_index()
        return briefs

    def replace_t4_detail(self, guid: str, title: providers.OnlineTitle) -> dict:
        self._ensure_loaded()
        import inject
        with self._lock:
            brief = dict(inject.brief_of(title), guid=guid)
            # P1-18：内容无变化不记脏
            changed = (self._titles.get(guid) != brief
                       or self._orig.get(guid) != title.online_id)
            t4_touched = False
            if self._titles.get(guid) is not None:
                t4_touched = self._drop_title_index_locked(guid)
            self._titles[guid] = brief
            self._orig[guid] = title.online_id
            self._prune_memory_locked({guid})
            if changed:
                self._titles_version += 1
                self._schedule_flush({guid})
            t4_touched = self._index_title_locked(brief) or t4_touched
            if t4_touched:
                self._rebuild_season_index()
            return brief

    def get_title_by_guid(self, guid: str) -> Optional[dict]:
        # 载入线程建索引时经 best_line 走这里：直读 backing 不取
        # _lock，等待载入且持 _lock 的线程才不会与载入死锁。
        if getattr(self, "_load_state", None) == "loading" \
                and self._loader_ident == threading.get_ident():
            return self._titles_data.get(guid)
        self._ensure_loaded()
        with self._lock:
            return self._titles_data.get(guid)

    def search_titles(self, q: str, limit: int = 40) -> list[dict]:
        """按片名子串在内存标题池里检索（O(标题数)，上限 4000 条）。

        只读、零网络，用于原生搜索漏召回时的兜底（整词搜索只剩首字联想）。
        返回 brief 引用，调用方不得原地修改；完全同名排最前，其次包含匹配。
        """
        needle = (q or "").strip().lower()
        if not needle:
            return []
        self._ensure_loaded()
        limit = max(1, int(limit))
        exact: list[dict] = []
        partial: list[dict] = []
        with self._lock:
            for b in self._titles.values():
                t = str(b.get("title") or "").lower()
                if needle not in t:
                    continue
                if t == needle:
                    exact.append(b)
                elif len(partial) < limit:
                    # partial 只需前 limit 条（exact 占位后更少），
                    # 截断前置不再收集全部包含命中再切片。
                    partial.append(b)
                if len(exact) >= limit:
                    break
        return (exact + partial)[:limit]

    def find_title_with_line(self, title: str, line: str) -> Optional[str]:
        """同名标题常因不同搜索/聚合路径各存一条、且只挂部分线路。当播放页记录里
        没有用户所选线路时，按片名找到「包含该线路、线路最多」的另一条记录，返回其
        guid，避免静默退回第一条死链。"""
        if not title or not line:
            return None
        self._ensure_loaded()
        best, best_n = None, -1
        disp = line.split("::", 1)[1] if "::" in line else line
        with self._lock:
            for g, b in self._titles.items():
                if b.get("title") != title:
                    continue
                lines = b.get("lines") or {}
                hit = line in lines or any(
                    k == line or ("::" in k and k.split("::", 1)[1] == disp)
                    for k in lines)
                if hit and len(lines) > best_n:
                    best, best_n = g, len(lines)
        return best

    def provider_of(self, online_guid: str) -> str:
        """guid 对应标题所属资源源 id（来自 online_id "<provider>:<vod_id>"）。"""
        self._ensure_loaded()
        with self._lock:
            return (self._orig.get(online_guid, "") or "").split(":", 1)[0]

    def remember_detail(self, t: providers.OnlineTitle) -> str:
        self._ensure_loaded()
        import inject
        with self._lock:
            g = make_guid(t)
            brief = inject.brief_of(t)
            # P1-18：内容无变化不记脏
            changed = (self._titles.get(g) != brief
                       or self._orig.get(g) != t.online_id)
            t4_touched = False
            if self._titles.get(g) is not None:
                t4_touched = self._drop_title_index_locked(g)
            self._titles[g] = brief
            self._orig[g] = t.online_id
            self._detail_cache[t.online_id] = t
            pruned = self._prune_memory_locked({g})
            if changed or pruned:
                self._titles_version += 1
            if changed:
                self._schedule_flush({g})
            t4_touched = self._index_title_locked(brief) or t4_touched
            if t4_touched:
                self._rebuild_season_index()
        return g

    def get_detail(self, online_id: str) -> Optional[providers.OnlineTitle]:
        with self._lock:
            return self._detail_cache.get(online_id)

    def online_guid_by_media(self, mg: str) -> Optional[str]:
        """media/video guid -> online guid（第 12 项走反向索引）。

        _media_index 本就是 media guid 反查表：标题级条目直接给
        og，集级条目经 _ep_index 给 og；命中自校验标题仍在。
        索引未覆盖时全扫一次并回填标题级映射，扫不到入负缓存
        （指纹失效），不再每次全池 md5 扫描。"""
        if not mg:
            return None
        self._ensure_loaded()
        with self._lock:
            ref = self._media_index.get(mg)
            if ref:
                try:
                    meta = json.loads(ref[2:])
                except (ValueError, TypeError):
                    meta = {}
                if ref[:1] == "t":
                    og = str(meta.get("og") or "")
                    if og and og in self._titles:
                        return og
                elif ref[:1] == "e":
                    ep = self._ep_index.get(str(meta.get("ep") or ""))
                    og = str((ep or {}).get("online_guid") or "")
                    if og and og in self._titles:
                        return og
            if self._guid_miss_cached("online", mg):
                return None
            if not self._cold_scan_due("online"):
                return None
            found = None
            for g in list(self._titles):
                mg_g, vg_g = media_guid(g), video_guid(g)
                if mg not in (mg_g, vg_g) and mg_g in self._media_index \
                        and vg_g in self._media_index:
                    continue
                meta = "t:" + json.dumps({"og": g, "line": ""})
                self._media_index.setdefault(mg_g, meta)
                self._media_index.setdefault(vg_g, meta)
                if mg in (mg_g, vg_g):
                    found = g
            if found is not None:
                return found
            self._guid_miss_remember("online", mg)
            return None

    # ---- 季 / 集（原生 TV 选集）----
    @staticmethod
    def _playable(eps: list[dict]) -> list[dict]:
        # 与 _direct_eps 同口径，见 _playable_eps。
        return Store._playable_eps(eps)

    def best_line(self, guid: str) -> str | None:
        brief = self.get_title_by_guid(guid)
        if not brief:
            return None
        # 直链集权重 1.5、解析集 1.0（口径见 _best_line_of）。
        return self._best_line_of(brief)

    def episode_count(self, guid: str, line: str | None = None) -> int:
        brief = self.get_title_by_guid(guid)
        if not brief:
            return 0
        if brief.get("locator", {}).get("kind") == "t4" and not line:
            return len(self._t4_episode_guids.get(guid, []))
        ln = line if line in brief.get("lines", {}) else self.best_line(guid)
        if not ln:
            return 0
        return len(self._playable(brief["lines"][ln]))

    def list_episodes(self, guid: str, line: str | None = None) -> list[dict]:
        """返回某线路（或默认最佳线路）下所有可播剧集（含解析线）。"""
        brief = self.get_title_by_guid(guid)
        if not brief:
            return []
        lines = brief.get("lines", {})
        name = line if line in lines else self.best_line(guid)
        if name is None:
            return []
        return [dict(e, _line=name) for e in self._playable(lines[name])]

    def resolve_episode(self, guid: str, line: str | None = None,
                        ep_index: int = 0) -> Optional[dict]:
        """解析出某一集的真实地址。返回 {url,headers,line,index,total,ep_title}。"""
        brief = self.get_title_by_guid(guid)
        if not brief:
            return None
        if brief.get("locator", {}).get("kind") == "t4":
            eg = self.episode_guid_at(guid, int(ep_index or 0))
            return self._ep_resolve(eg, line) if eg else None
        lines = brief.get("lines", {})
        # 选线路：指定 > best_line（集数差距悬殊时全集解析线
        # 胜过 1 集直链，与选集墙口径一致）
        if line and line in lines and self._playable(lines[line]):
            name = line
        else:
            name = self.best_line(guid)
        if name is None:
            return None
        eps = self._playable(lines[name])
        if not eps:
            return None
        ep_index = max(0, min(int(ep_index or 0), len(eps) - 1))
        ep = eps[ep_index]
        return {"url": ep["url"], "headers": ep.get("headers", {}),
                "line": name, "index": ep_index, "total": len(eps),
                "resolve": bool(ep.get("resolve")),
                "redirect": bool(ep.get("redirect")),
                "xsrc": bool(ep.get("xsrc") or ep.get("dduo")),
                "idj": bool(ep.get("idj")), "zhibo": bool(ep.get("zhibo")),
                "dblib": bool(ep.get("dblib")),
                "client_direct": bool(ep.get("client_direct")),
                "series_id": ep.get("series_id", ""),
                # >>> PRIVATE:CATVOD
                "catvod": bool(ep.get("catvod")),
                # <<< PRIVATE:CATVOD
                # >>> PRIVATE:DRPY
                "drpy": bool(ep.get("drpy")),
                # <<< PRIVATE:DRPY
                "play_from": ep.get("play_from", ""),
                "online_guid": guid,
                "ep_title": ep["title"], "title": brief.get("title", "")}

    def create_play(self, guid: str, line: str | None = None, ep_index: int = 0):
        brief = self.get_title_by_guid(guid)
        if not brief:
            return None
        lines = brief["lines"]
        name = line if line in lines else next(iter(lines), None)
        if name is None:
            return None
        eps = [e for e in lines[name] if e.get("direct")]
        if not eps:
            return None
        ep_index = max(0, min(ep_index, len(eps) - 1))
        ep = eps[ep_index]
        psid = uuid.uuid4().hex
        with self._lock:
            # P2-23：_play 只增不减、TTL 清理只在 remember_titles() 内顺带
            # 执行。create_play() 内加条数上限（200 条），超限时删最旧。
            if len(self._play) >= _PLAY_MAX:
                oldest = min(self._play, key=lambda k: self._play[k].get("ts", 0))
                self._play.pop(oldest, None)
            self._play[psid] = {
                "url": ep["url"], "headers": ep.get("headers", {}),
                "title": brief["title"], "ep": ep["title"], "ts": time.time()}
        return {"psid": psid, "line": name, "ep": ep, "index": ep_index,
                "total": len(eps)}

    def get_play(self, psid: str) -> Optional[dict]:
        # 24h TTL 只在 remember_titles() 内顺带过滤：这里也校验，过期返回
        # None 并删除（psid 是起播一次性凭证，过期复用无意义）。
        with self._lock:
            rec = self._play.get(psid)
            if rec is None:
                return None
            if time.time() - rec.get("ts", 0) >= _TTL:
                self._play.pop(psid, None)
                return None
            return rec


store = Store()
# 导入即后台载入：与后续模块导入重叠（marks 等导入期读 store
# 时只等剩余时间）；lifespan 还会再 kick 一次（幂等）。
store.start_background_load()
