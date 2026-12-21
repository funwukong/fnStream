"""头部工具（阶段 3 从 app.py 拆出）。"""
from __future__ import annotations

import asyncio
import socket
import time
import urllib.parse

from fastapi import Request

from fnlog import get_logger

_log = get_logger("app")


class _AppProxy:
    """经 app 模块全局解析（测试 patch app.config 等仍生效）。"""

    def __init__(self, name):
        object.__setattr__(self, "_name", name)

    def _target(self):
        import app as _app
        return getattr(_app, object.__getattribute__(self, "_name"))

    def __getattr__(self, item):
        return getattr(self._target(), item)

    def __call__(self, *a, **kw):
        return self._target()(*a, **kw)

    def __float__(self):
        return float(self._target())

    def __int__(self):
        return int(self._target())

    def __add__(self, other):
        return self._target() + other

    def __radd__(self, other):
        return other + self._target()

    def __sub__(self, other):
        return self._target() - other

    def __rsub__(self, other):
        return other - self._target()

    def __mul__(self, other):
        return self._target() * other

    def __rmul__(self, other):
        return other * self._target()

    def __lt__(self, other):
        return self._target() < other

    def __le__(self, other):
        return self._target() <= other

    def __gt__(self, other):
        return self._target() > other

    def __ge__(self, other):
        return self._target() >= other

    def __eq__(self, other):
        return self._target() == other

    def __hash__(self):
        return hash(self._target())

    def __contains__(self, item):
        return item in self._target()

    def __getitem__(self, item):
        return self._target()[item]

    def __setitem__(self, item, value):
        self._target()[item] = value

    def __delitem__(self, item):
        del self._target()[item]

    def __iter__(self):
        return iter(self._target())

    def __len__(self):
        return len(self._target())

    def __bool__(self):
        return bool(self._target())

    def __str__(self):
        return str(self._target())

    def __repr__(self):
        return repr(self._target())

    def __format__(self, spec):
        return format(self._target(), spec)



T4Browser = _AppProxy("T4Browser")
T4Media = _AppProxy("T4Media")
_merge_briefs_impl = _AppProxy("_merge_briefs_impl")
_monotonic = _AppProxy("_monotonic")
config = _AppProxy("config")
import os
store = _AppProxy("store")
import threading

_BACKGROUND_TASKS: set[asyncio.Task] = set()
_BACKGROUND_TASK_HISTORY: list[dict] = []
_BACKGROUND_TASK_HISTORY_LIMIT = 50


def _register_background_task(task: asyncio.Task, *, name: str,
                              registry=None) -> asyncio.Task:
    """把已创建的 task 登记进后台任务表（供 status 观察）。

    ``_managed_task`` 的登记半段抽出来单用：mediadb/list 海报预算超时
    时，已在跑的海报任务不取消、转后台继续补缓存，靠这里登记。
    """
    tasks = _BACKGROUND_TASKS if registry is None else registry
    if task in tasks:
        return task
    try:
        task.set_name(name)
    except (AttributeError, TypeError, ValueError):
        _log.debug("background task rename failed: name=%s", name,
                   exc_info=True)
    if not hasattr(task, "_fnmedia_started_at"):
        task._fnmedia_started_at = time.monotonic()
    tasks.add(task)

    def finished(done):
        tasks.discard(done)
        row = {"name": done.get_name(),
               "state": "cancelled" if done.cancelled() else "completed",
               "finished_at": time.time()}
        if not done.cancelled():
            exc = done.exception()
            if exc is not None:
                row["state"] = "failed"
                row["error_type"] = type(exc).__name__
        _BACKGROUND_TASK_HISTORY.append(row)
        del _BACKGROUND_TASK_HISTORY[:-_BACKGROUND_TASK_HISTORY_LIMIT]
    task.add_done_callback(finished)
    return task


def _managed_task(coro, *, name: str, registry=None) -> asyncio.Task:
    task = asyncio.create_task(coro, name=name)
    return _register_background_task(task, name=name, registry=registry)


def _background_task_snapshot(tasks) -> list[dict]:
    """Return a safe, read-only summary of registered background tasks."""
    now = time.monotonic()
    rows = []
    for task in list(tasks or ()):
        if task.done():
            continue
        started = getattr(task, "_fnmedia_started_at", now)
        rows.append({"name": task.get_name(), "state": "running",
                     "running_seconds": round(max(0.0, now - started), 1)})
    return sorted(rows, key=lambda row: row["name"])


def _background_task_history() -> list[dict]:
    return [dict(row) for row in _BACKGROUND_TASK_HISTORY[-_BACKGROUND_TASK_HISTORY_LIMIT:]]


def _dedupe_media_cards(cards):
    seen = set()
    out = []
    for card in cards or ():
        if not isinstance(card, dict):
            continue
        guid = card.get("guid")
        if guid and guid in seen:
            continue
        if guid:
            seen.add(guid)
        out.append(card)
    return out

UPSTREAM_SOCK = os.environ.get("FNMEDIA_UPSTREAM_SOCK",
                               "/var/run/trim_media_upstream.sock")
# 本服务回环基址：网盘原画/转码播放地址是根相对路径，HLS 探测/改写需经本机
# 自调用，不能直接喂给外站 client。全端口兼容：默认自调用走接管后的 unix
# socket（/var/run/trim_media.sock 即本代理），与飞牛对外端口（5666 或用户
# 自定义）完全解耦；显式设置 FNM_SELF_BASE 时改走该 TCP 基址（回退/调试）；
# socket 不存在（开发/单测环境）回退旧的 127.0.0.1:5666 行为不破坏部署。
# SELF_SOCK 必须是真实 str 传给 httpx uds=（v6 曾因 proxy 对象全站 502）。
SELF_SOCK = str(os.environ.get("FNMEDIA_SELF_SOCK",
                               "/var/run/trim_media.sock"))
SELF_HOST = "fnstream.self"
SELF_BASE = os.environ.get("FNM_SELF_BASE", "http://127.0.0.1:5666")


def _self_via_sock() -> bool:
    """自调用是否走 unix socket：未显式指定 TCP 基址且 socket 存在。"""
    if os.environ.get("FNM_SELF_BASE"):
        return False
    return os.path.exists(SELF_SOCK)


def self_transport_mounts() -> dict:
    """httpx mounts：把 SELF_HOST 路由到接管 socket 的 UDS transport。"""
    import httpx
    return {f"http://{SELF_HOST}":
            httpx.AsyncHTTPTransport(uds=str(SELF_SOCK))}
ONLINE_PREFIX = "/v/media/online"

# 榜单/热门卡片是虚拟 guid，点开时才拿片名去聚合搜源。原版详情只等 0.12s 就返回
# 骨架（表现为大小 0、路径=在线/加载中.m3u8），而播放侧又无超时地等同一个任务，
# 于是首次点播一直转圈。这里把两个等待窗做成可配：
_CHART_DETAIL_WAIT = float(os.environ.get("FNMEDIA_CHART_DETAIL_WAIT", "2.5"))
# T4 detail must never hold the TV/App detail spinner indefinitely.
_T4_DETAIL_WAIT = float(os.environ.get("FNMEDIA_T4_DETAIL_WAIT", "12"))
_IDJ_DETAIL_WAIT = float(os.environ.get("FNMEDIA_IDJ_DETAIL_WAIT", "12"))
_CHART_PLAY_WAIT = float(os.environ.get("FNMEDIA_CHART_PLAY_WAIT", "12"))

def _merge_briefs(base, extra):
    """search_merge.merge_briefs + 入库副作用（store 在 app 层注入）。"""
    return _merge_briefs_impl(base, extra, remember=store.remember_merged)


# ------------------------------------------------------------------ DNS 缓存
# 资源站域名多为多级 CNAME，glibc 自身不缓存，httpx/anyio 每条新连接都要
# getaddrinfo。实测 18 个源域名里 3 个冷解析要 5.0~5.2s（换源/首片时最明显）。
# 这里只在**本进程内**加一层 TTL 缓存，不改 /etc/resolv.conf、不影响系统其它程序。
import socket as _socket_mod

_DNS_TTL = 600.0
_DNS_MAX = 2048
_dns_cache: dict[tuple, tuple[float, list]] = {}
_dns_lock = threading.Lock()
_real_getaddrinfo = _socket_mod.getaddrinfo


def _cached_getaddrinfo(host, port, family=0, type=0, proto=0, flags=0):
    try:
        key = (host, port, family, type, proto, flags)
        hash(key)
    except TypeError:
        return _real_getaddrinfo(host, port, family, type, proto, flags)
    now = _monotonic()
    with _dns_lock:
        hit = _dns_cache.get(key)
        if hit is not None:
            if now - hit[0] < _DNS_TTL:
                return hit[1]
            _dns_cache.pop(key, None)  # 过期命中立即删
    res = _real_getaddrinfo(host, port, family, type, proto, flags)
    with _dns_lock:
        if len(_dns_cache) >= _DNS_MAX:
            # 满了删最旧一半而非全清：避免全清后所有域名同时冷解析抖动
            for _old in list(_dns_cache)[:len(_dns_cache) // 2]:
                _dns_cache.pop(_old, None)
        _dns_cache[key] = (now, res)
    return res


_socket_mod.getaddrinfo = _cached_getaddrinfo


def _self_url(url: str) -> str:
    """把本服务根相对地址绝对化为自调用地址；外站绝对地址原样返回。

    socket 可用时用 SELF_HOST（ext client 的 UDS mount 路由），
    与对外端口无关；否则回退 SELF_BASE（FNM_SELF_BASE 或 5666）。"""
    if url.startswith("/"):
        if _self_via_sock():
            return f"http://{SELF_HOST}" + url
        return SELF_BASE.rstrip("/") + url
    return url
# 单层搜索缓存（P0-19 合并，上游 v0.2.69 绑定聚合缓存池）：同一
# (片名·是否快源·是否含T4)在 TTL 内复用聚合后的 briefs，榜单绑定 /
# 播放回源 / 搜索等多次调用同一片名时不重复扇出所有源。
# 注意：缓存的是 remember_merged 之后的 brief（含线路），命中即等价一次完整聚合。
# 此前是双层：online_search 的 _search_cache（120 秒）+ _search_inflight 单飞，
# 与聚合层 _AGG_CACHE（180 秒）+ _AGG_INFLIGHT 单飞存同一份 brief、单飞两次。
# 现只留聚合层一层，TTL 统一为 AGG_CACHE_TTL（180 秒）；online_search
# 不再自建缓存/单飞，直接复用 _aggregate_briefs（它缓存的是未过滤的
# brief，每次返回仍按当前查看者重新过滤建卡，不会把先搜者的可见范围
# 漏给后搜者）。缓存键仍区分请求参数（keyword·fast_only·include_t4）。
_AGG_CACHE: dict[str, tuple[float, list]] = {}
_AGG_INFLIGHT: dict[str, asyncio.Future] = {}
AGG_CACHE_TTL = 180
# 空结果短 TTL（全面分析第一批④）：聚合空结果多为源站瞬时抖动/慢源
# 被预算截断的假阴性，缓存 180s 会让同名搜索三分钟内一直无结果。
# 空结果只缓存 20s（仍挡住连点扇出），非空不变 180s。
AGG_CACHE_EMPTY_TTL = 20
_AGG_CACHE_MAX = 800
_AGG_CACHE_MAX_BYTES = 128 * 1024 * 1024  # 128MB：800 条 × 10 剧集重 brief
# 最坏 897MB；字节上限兜底。128MB 可容数百次典型搜索（重 brief 约 112KB/条
# 为最坏估算，常规 brief 远小于此）；TTL 仅 180 秒，条目可重新聚合生成。
_AGG_BYTES: dict[str, int] = {}  # cache_key -> 该条字节估算
_AGG_BYTES_TOTAL = 0             # 当前总量（运行值）
_search_cache = _AGG_CACHE
_search_inflight = _AGG_INFLIGHT
