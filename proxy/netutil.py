#!/usr/bin/env python3
"""资源站取源的共享低层工具（聚合搜索 / 分类深翻 / 测速探测 / CMS 详情）。

职责：
  - 读取用户为「访问资源站」单独配置的 HTTP(S)/SOCKS5 代理（issue #30）。
    部分运营商直连资源站超时或被墙，挂代理后搜索结果与速度显著改善。
  - 支持三种代理模式（source_proxy_mode）：
      * "off" ：一律直连，忽略已配置代理；
      * "on"  ：所有取源请求都走代理；
      * "auto"：默认直连；当某个资源站主机直连发生**连接级失败**（连接被重置、
                超时、DNS 失败、TLS 握手失败等，而非正常的 HTTP 4xx/5xx）时，
                自动对该主机改用代理重试，并在本进程内记住它，其余站点保持直连。
  - 统一构造 trust_env=False（不读系统 Clash 环境变量）的 httpx 客户端。

不含任何专有逻辑，可进入公开构建。媒体播放（m3u8 / 分片）默认不走此代理，
以免增加代理带宽压力；需要时调用方可显式传 proxy。
"""
from __future__ import annotations

import asyncio
import functools
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import httpx

try:
    from fnlog import get_logger
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("netutil")


# 阻塞式源适配器（例如需要同步 HTTP/RPC 的源）不能占用 asyncio 默认线程池：
# 默认池还负责 httpx 的 DNS/连接等异步底层工作，一旦被慢源排队占满，海报、
# 搜索和播放都会表现为 ConnectTimeout。独立小池把慢源等待隔离在自身内部。
_BLOCKING_SOURCE_EXECUTOR = ThreadPoolExecutor(
    max_workers=4, thread_name_prefix="blocking-source")


async def run_blocking_source(func, *args):
    """在独立小线程池运行同步源适配器，避免饿死全局 asyncio 工作线程。"""
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(
        _BLOCKING_SOURCE_EXECUTOR, functools.partial(func, *args))


def spawn_blocking_source(func, *args, name: str | None = None):
    """把阻塞式源调用建成 Task，并保证其异常一定被回收。

    调用方普遍用 ``wait_for(shield(task), timeout=...)`` 给等待设上限：
    shield 只保护任务不被取消，等待方超时/被上层取消（如聚合搜索预算
    到期批量 cancel）后就再无人 await 这个任务，线程里迟到的
    SidecarBusy / sidecar 超时等异常会变成日志里的
    ``Task exception was never retrieved``（2026-12-15 真机日志 4 次）。
    这里给任务挂 done callback 主动取走异常并记 debug；callback 取过
    异常不影响仍在等待的调用方——await 该任务照常抛同一异常。
    """
    task = asyncio.ensure_future(run_blocking_source(func, *args))
    if name:
        task.set_name(name)

    def _retrieve(done):
        if done.cancelled():
            return
        exc = done.exception()
        if exc is not None:
            _log.debug("blocking source task %s failed: %s: %s",
                       done.get_name(), type(exc).__name__, exc)

    task.add_done_callback(_retrieve)
    return task


def write_state_json(path, blob: str) -> None:
    """用户数据状态文件落盘：写前轮转备份（.bak1/.bak2）+ fsync + 原子替换。

    history/marks 是用户数据，旧逻辑无备份、损坏静默回空后被下次
    flush 覆盖，断电即不可恢复。备份只轮转「能解析为 JSON」的旧文件，
    避免把已损坏的主文件轮转进备份位污染好备份。
    """
    import json as _json
    import os as _os
    from pathlib import Path as _Path
    p = _Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    try:
        if p.exists() and p.stat().st_size > 0:
            _json.loads(p.read_text(encoding="utf-8"))
            bak1 = p.with_suffix(p.suffix + ".bak1")
            bak2 = p.with_suffix(p.suffix + ".bak2")
            if bak1.exists():
                _os.replace(bak1, bak2)
            _os.replace(p, bak1)
    except (OSError, ValueError):
        _log.debug("state backup rotate failed: %s", p, exc_info=True)
    tmp = p.with_suffix(".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(blob)
        f.flush()
        _os.fsync(f.fileno())
    _os.replace(tmp, p)


def read_state_json(path) -> dict:
    """读状态 JSON：主文件损坏时依次回退 .bak1/.bak2，全坏才回 {}。"""
    import json as _json
    from pathlib import Path as _Path
    p = _Path(path)
    for cand in (p, p.with_suffix(p.suffix + ".bak1"),
                 p.with_suffix(p.suffix + ".bak2")):
        try:
            j = _json.loads(cand.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if isinstance(j, dict):
            if cand != p:
                _log.warning("state file %s corrupt, recovered from %s",
                             p.name, cand.name)
            return j
    return {}

try:
    from urllib.parse import urlsplit
except Exception:  # pragma: no cover
    urlsplit = None


# 连接级失败：这些异常意味着"根本没连上/被墙"，值得切换代理重试。
# HTTP 状态错误（4xx/5xx）不在其中——能连上只是业务/鉴权响应，换代理无意义。
_CONN_ERRORS = (
    httpx.ConnectError,
    httpx.ConnectTimeout,
    httpx.ReadTimeout,
    httpx.PoolTimeout,
    httpx.WriteTimeout,
    httpx.RemoteProtocolError,
    httpx.LocalProtocolError,
    httpx.ProxyError,
)

# auto 模式下"已确认需要代理"的主机集合，进程内共享（学习结果跨客户端复用）。
# 值为学习到的时间戳，用于定期复检（避免某站恢复直连后永远走代理）。
_proxy_hosts: dict[str, float] = {}
_LOCK = threading.RLock()
_RECHECK_SECONDS = 1800.0  # 已判定走代理的主机，30 分钟后允许再尝试一次直连


def source_proxy() -> str:
    """当前资源站代理 URL（空串=直连）。惰性读 config，避免循环导入。"""
    try:
        from config import config as _cfg
        return str(_cfg.get().get("source_proxy") or "").strip()
    except Exception:  # noqa: BLE001
        _log.debug("source_proxy failed", exc_info=True)
        return ""


def proxy_mode() -> str:
    """资源站代理模式：off / on / auto。"""
    try:
        from config import config as _cfg
        m = str(_cfg.source_proxy_mode() or "auto").strip().lower()
        return m if m in ("off", "on", "auto") else "auto"
    except Exception:  # noqa: BLE001
        _log.debug("proxy_mode failed", exc_info=True)
        return "auto"


def host_of(url: str | httpx.URL) -> str:
    try:
        u = url if isinstance(url, httpx.URL) else httpx.URL(url)
        return (u.host or "").lower()
    except Exception:  # noqa: BLE001
        _log.debug("host_of failed", exc_info=True)
        try:
            return (urlsplit(str(url)).hostname or "").lower()
        except Exception:  # noqa: BLE001
            _log.debug("host_of failed", exc_info=True)
            return ""


def host_needs_proxy(host: str) -> bool:
    """auto 模式学习结果：该主机是否已被判定为需要代理。"""
    if not host:
        return False
    with _LOCK:
        ts = _proxy_hosts.get(host)
        if ts is None:
            return False
        if time.time() - ts >= _RECHECK_SECONDS:
            # 到期复检：先摘除，给直连一次机会；仍失败会再次学习。
            _proxy_hosts.pop(host, None)
            return False
        return True


def mark_host_proxy(host: str) -> None:
    if host:
        with _LOCK:
            _proxy_hosts[host] = time.time()


def clear_proxy_hosts() -> None:
    """清空 auto 模式学习结果（管理页切换/排错用）。"""
    with _LOCK:
        _proxy_hosts.clear()


PROXY_SCHEMES = ("http", "https", "socks5", "socks5h")
_PROXY_EXAMPLE = ("http://用户:密码@主机:端口、https://主机:端口、"
                  "socks5://用户:密码@主机:端口 或 socks5h://主机:端口"
                  "（socks5h 为代理端解析域名，推荐）")


def validate_proxy_url(px: str) -> tuple[bool, str, str]:
    """校验代理地址，返回 (是否合法, 中文错误提示, 归一化地址)。

    空串合法（直连）。支持 http/https/socks5/socks5h；必须带主机与
    显式端口（Clash 等本地代理端口各异，缺端口多半是漏填，httpx
    默认端口连不上只会表现为超时）；不允许路径/查询/片段与空白。
    socks 依赖 httpx[socks]（socksio），已随 requirements 锁定。
    """
    p = str(px or "").strip()
    if not p:
        return True, "", ""
    if any(ch.isspace() for ch in p) or len(p) > 300:
        return False, f"代理地址不能含空格且长度须在 300 以内，格式应为 {_PROXY_EXAMPLE}", ""
    try:
        u = urlsplit(p)
        port = u.port  # 端口非数字/越界时抛 ValueError
    except ValueError:
        return False, f"代理端口须为 1-65535 的数字，格式应为 {_PROXY_EXAMPLE}", ""
    scheme = (u.scheme or "").lower()
    if scheme not in PROXY_SCHEMES:
        return False, (f"代理协议须为 http/https/socks5/socks5h，"
                       f"格式应为 {_PROXY_EXAMPLE}"), ""
    if not u.hostname:
        return False, f"代理地址缺少主机，格式应为 {_PROXY_EXAMPLE}", ""
    if port is None:
        return False, f"代理地址缺少端口，格式应为 {_PROXY_EXAMPLE}", ""
    if not (1 <= port <= 65535):
        return False, f"代理端口须为 1-65535，格式应为 {_PROXY_EXAMPLE}", ""
    if u.path not in ("", "/") or u.query or u.fragment:
        return False, f"代理地址不要带路径/查询参数，格式应为 {_PROXY_EXAMPLE}", ""
    # 归一化：协议小写、去掉末尾单个 /，其余（账号密码/IPv6）原样保留。
    normalized = scheme + p[len(u.scheme):]
    if normalized.endswith("/"):
        normalized = normalized[:-1]
    return True, "", normalized


def _proxy_kwargs(px: str) -> dict:
    if not px:
        return {}
    ok, msg, normalized = validate_proxy_url(px)
    if not ok:
        raise ValueError(msg)
    # httpx >= 0.26 使用 proxy=（本仓库锁定 0.28.1）；socks5/socks5h
    # 由 httpx[socks] 的 socksio 承接，缺依赖时构造客户端会抛
    # ImportError 并提示安装 httpx[socks]，不在这里静默降级直连。
    return {"proxy": normalized}


def _client_kwargs(timeout: float, follow_redirects: bool, verify: bool) -> dict:
    return {"follow_redirects": follow_redirects, "trust_env": False,
            "verify": verify, "timeout": timeout}


def async_client(*, timeout: float = 12.0, follow_redirects: bool = True,
                 verify: bool = True, px: str | None = None) -> httpx.AsyncClient:
    """构造访问资源站用的异步客户端。

    - px 显式给出（""或URL）时：按该值构造（兼容旧调用，不做自适应）；
    - px=None（默认）时：按配置的代理模式构造——off 直连、on 全走代理、
      auto 返回自适应客户端（直连失败按主机自动切代理）。
    """
    if px is not None:
        url = px.strip()
        return httpx.AsyncClient(**_client_kwargs(timeout, follow_redirects, verify),
                                 **_proxy_kwargs(url))

    mode = proxy_mode()
    purl = source_proxy()
    if mode == "on" and purl:
        return httpx.AsyncClient(**_client_kwargs(timeout, follow_redirects, verify),
                                 **_proxy_kwargs(purl))
    if mode != "auto" or not purl:
        # off，或 auto 但没配置代理：纯直连
        return httpx.AsyncClient(**_client_kwargs(timeout, follow_redirects, verify))
    # auto 且已配置代理：自适应
    direct = httpx.AsyncClient(**_client_kwargs(timeout, follow_redirects, verify))
    proxied = httpx.AsyncClient(**_client_kwargs(timeout, follow_redirects, verify),
                                **_proxy_kwargs(purl))
    return _AdaptiveAsyncClient(direct, proxied)


def sync_client(*, timeout: float = 12.0, follow_redirects: bool = True,
                verify: bool = True, px: str | None = None):
    """构造访问资源站用的同步客户端（测速/探测等同步场景）。

    auto 模式同样自适应：直连连接级失败时按主机自动切代理重试。
    """
    if px is not None:
        url = px.strip()
        return httpx.Client(**_client_kwargs(timeout, follow_redirects, verify),
                            **_proxy_kwargs(url))

    mode = proxy_mode()
    purl = source_proxy()
    if mode == "on" and purl:
        return httpx.Client(**_client_kwargs(timeout, follow_redirects, verify),
                            **_proxy_kwargs(purl))
    if mode != "auto" or not purl:
        return httpx.Client(**_client_kwargs(timeout, follow_redirects, verify))
    direct = httpx.Client(**_client_kwargs(timeout, follow_redirects, verify))
    proxied = httpx.Client(**_client_kwargs(timeout, follow_redirects, verify),
                           **_proxy_kwargs(purl))
    return _AdaptiveSyncClient(direct, proxied)


class _AdaptiveBase:
    """按主机在"直连/代理"两个底层客户端之间路由。

    - 已学习为需要代理的主机直接走代理；其余先走直连；
    - 直连抛出连接级异常时，学习该主机并用代理重试同一次请求；
    - 走代理请求需重新构造（httpx 的 Request 绑定在原 client 的 transport 上）。
    """

    def __init__(self, direct, proxied):
        self._direct = direct
        self._proxied = proxied
        self._closed = False

    @staticmethod
    def _host_of(request: httpx.Request) -> str:
        try:
            return (request.url.host or "").lower()
        except Exception:  # noqa: BLE001
            _log.debug("_host_of failed", exc_info=True)
            return ""

    def _is_conn_error(self, exc: BaseException) -> bool:
        if isinstance(exc, _CONN_ERRORS):
            # httpx 把 SSL/握手等包在 ConnectError 里；超时也算
            return True
        return False


class _AdaptiveAsyncClient(_AdaptiveBase):
    async def send(self, request: httpx.Request, *, stream: bool = False,
                   **kwargs) -> httpx.Response:
        host = self._host_of(request)
        use_proxy = bool(host) and host_needs_proxy(host)
        client = self._proxied if use_proxy else self._direct
        try:
            return await client.send(request, stream=stream, **kwargs)
        except Exception as exc:
            _log.debug("send failed", exc_info=True)
            if use_proxy or stream or not self._is_conn_error(exc):
                raise
            # 直连连接级失败：学习该主机并改用代理重发同一次请求（重建请求对象，
            # 因为它绑定在原直连 transport 上）。
            mark_host_proxy(host)
            retry = self._rebuild(request)
            return await self._proxied.send(retry, stream=stream, **kwargs)

    @staticmethod
    def _rebuild(request: httpx.Request) -> httpx.Request:
        return httpx.Request(
            request.method, str(request.url),
            params=list(request.url.params.multi_items()),
            headers=request.headers.raw,
            content=request.content,
        )

    async def aclose(self) -> None:
        if self._closed:
            return
        self._closed = True
        for c in (self._direct, self._proxied):
            try:
                await c.aclose()
            except Exception:  # noqa: BLE001
                _log.debug("aclose failed", exc_info=True)
                pass

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        await self.aclose()

    # 便捷方法：build_request 委托直连 client 构造（send 时再按主机路由）。
    # 注意 timeout/extensions 属于 build_request（Request 级），不能传给 send。
    def build_request(self, *args, **kwargs) -> httpx.Request:
        return self._direct.build_request(*args, **kwargs)

    async def get(self, url, *, params=None, headers=None, timeout=None, **kw):
        req = self._direct.build_request(
            "GET", url, params=params, headers=headers, timeout=timeout)
        return await self.send(req)

    async def post(self, url, *, params=None, content=None, json=None,
                   headers=None, timeout=None, **kw):
        req = self._direct.build_request(
            "POST", url, params=params, content=content, json=json,
            headers=headers, timeout=timeout)
        return await self.send(req)


class _AdaptiveSyncClient(_AdaptiveBase):
    def send(self, request: httpx.Request, *, stream: bool = False, **kwargs):
        host = self._host_of(request)
        use_proxy = bool(host) and host_needs_proxy(host)
        client = self._proxied if use_proxy else self._direct
        try:
            return client.send(request, stream=stream, **kwargs)
        except Exception as exc:
            _log.debug("send failed", exc_info=True)
            if use_proxy or stream or not self._is_conn_error(exc):
                raise
            mark_host_proxy(host)
            retry = httpx.Request(
                request.method, str(request.url),
                params=list(request.url.params.multi_items()),
                headers=request.headers.raw,
                content=request.content,
            )
            return self._proxied.send(retry, stream=stream, **kwargs)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for c in (self._direct, self._proxied):
            try:
                c.close()
            except Exception:  # noqa: BLE001
                _log.debug("close failed", exc_info=True)
                pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def build_request(self, *args, **kwargs) -> httpx.Request:
        return self._direct.build_request(*args, **kwargs)

    def get(self, url, *, params=None, headers=None, timeout=None, **kw):
        req = self._direct.build_request("GET", url, params=params,
                                         headers=headers, timeout=timeout)
        return self.send(req)

    def post(self, url, *, params=None, content=None, json=None,
             headers=None, timeout=None, **kw):
        req = self._direct.build_request(
            "POST", url, params=params, content=content, json=json,
            headers=headers, timeout=timeout)
        return self.send(req)


def _strip_send_kw(kw: dict) -> dict:
    send_keys = {"extensions", "timeout"}
    return {k: v for k, v in kw.items() if k not in ("stream",) }


def _send_only_kw(kw: dict) -> dict:
    return {k: v for k, v in kw.items() if k in ("extensions", "timeout")}
