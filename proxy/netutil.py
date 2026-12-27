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
import ipaddress
import os
import socket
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
    """用户数据状态文件落盘：统一走 statejson 原子写层（P2 收敛）。

    history/marks 是用户数据：写前轮转备份（.bak1/.bak2，只轮转能解析
    的旧文件）+ 0600 + fsync 文件与父目录 + 唯一 tmp 原子替换。
    """
    import statejson as _sj
    _sj.atomic_write_text(path, blob, mode=_sj.MODE_PRIVATE, backup=True)


def read_state_json(path) -> dict:
    """读状态 JSON：主文件损坏时依次回退 .bak1/.bak2，全坏才回 {}。"""
    import statejson as _sj
    j = _sj.read_json(path, None, backup_fallback=True, want_dict=True)
    return j if isinstance(j, dict) else {}


try:
    from urllib.parse import urlsplit
except ImportError:  # pragma: no cover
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
        # 热路径单键读，避免 config.get() 整份深拷贝（见 config.read）。
        return str(_cfg.read("source_proxy") or "").strip()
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
    except (ValueError, TypeError, AttributeError, httpx.InvalidURL):
        _log.debug("host_of failed", exc_info=True)
        try:
            return (urlsplit(str(url)).hostname or "").lower()
        except (ValueError, TypeError, AttributeError):
            _log.debug("host_of failed", exc_info=True)
            return ""


# ---- SSRF 地址判定（第 10 项：seg/poster 私网拦截；批D-7 收敛）----
# 口径复用单脚本导入 admin_import._validate_script_url：仅 http(s)、
# 禁凭证、禁 localhost/内网后缀、字面 IP 非全局拒绝、域名解析结果
# 逐个校验、198.18.0.0/15 fake-ip 应答放行（Clash 隧道，非真内网）。
# 局域网自建源是合法场景但须显式白名单（既有语义不变）：config
# allow_private_sources=true 全放行私网，或 private_source_hosts
# 列主机/IP/CIDR 只放行列内目标（推荐窄口）；环境变量
# FNM_ALLOW_PRIVATE_SOURCES=1 / FNM_PRIVATE_SOURCE_HOSTS=
# a.lan,192.168.1.0/24 同效。默认全关，公网源行为不变；未列白名单
# 的局域网 CMS 此前搜索可达但 seg/poster 已被拦，批D 把
# healthcheck/probe 一并收敛到同一口径，不新增误杀面之外的合法路径。
# DNS 失败策略（批D-7，原「失败放行」是 rebinding 窗口）：直连时
# 解析失败/超时拒绝本次请求（DnsResolveError，与私网拦截可辨），
# 但不记源死/不冷却（调用方按瞬时失败处理：probe 保持 transient、
# healthcheck 海报抽查记 inconclusive 不计分），失败结果短负缓存
# 30s 防反复打 DNS，日志带 host 与原因可辨。走用户配置代理时
# （source_proxy 且 mode=on/auto）本地解析失败不拒绝：域名由代理
# 端解析（socks5h/运营商 DNS 污染场景是合法路径），字面层仍校验；
# 此时代理端解析到私网的残余风险由用户自配代理承担，见 safe_send。
# rebinding 窗口：不做 IP 钉连（破坏 TLS SNI/证书校验与连接池），
# safe_send 做连接后 peer 复核（响应已回、请求已发，防响应外带与
# 后续跳；首跳 GET 已达内网的残余在报告明说）。
_FAKE_IP_NET = ipaddress.ip_network("198.18.0.0/15")
_LOCAL_SUFFIXES = (".local", ".lan", ".internal", ".home.arpa")
_DNS_CACHE: dict[str, tuple[float, tuple[str, ...]]] = {}
_DNS_CACHE_TTL = 300.0
_DNS_CACHE_MAX = 1024
_DNS_NEG_CACHE: dict[str, float] = {}
_DNS_NEG_TTL = 30.0
_DNS_LOCK = threading.RLock()


class BlockedUrlError(ValueError):
    """URL 命中 SSRF 判定（私网/协议/凭证），调用方应拒绝回源。"""


class DnsResolveError(BlockedUrlError):
    """DNS 解析失败/超时：拒绝本次请求，但属瞬时失败——调用方
    不得据此记源死/冷却（批D-7 失败策略）。"""


def _env_truthy(name: str) -> bool:
    return str(os.environ.get(name) or "").strip().lower() in (
        "1", "true", "yes", "on")


def private_sources_allowed() -> bool:
    """局域网自建源总开关：环境变量或 config allow_private_sources。"""
    if (_env_truthy("FNM_ALLOW_PRIVATE_SOURCES")
            or _env_truthy("FNSTREAM_ALLOW_PRIVATE_SOURCES")):
        return True
    try:
        from config import config as _cfg
        v = _cfg.read("allow_private_sources", False)
        if isinstance(v, str):
            return v.strip().lower() in ("1", "true", "yes", "on")
        return bool(v)
    except (ImportError, AttributeError, TypeError, ValueError):
        _log.debug("private_sources_allowed failed", exc_info=True)
        return False


def private_source_hosts() -> tuple[str, ...]:
    """私网白名单条目：config private_source_hosts + 环境变量合并。"""
    entries: list[str] = []
    try:
        from config import config as _cfg
        raw = _cfg.read("private_source_hosts", []) or []
        if isinstance(raw, str):
            raw = raw.replace("\n", ",").split(",")
        entries.extend(str(x or "") for x in raw)
    except (ImportError, AttributeError, TypeError, ValueError):
        _log.debug("private_source_hosts failed", exc_info=True)
    for name in ("FNM_PRIVATE_SOURCE_HOSTS",
                 "FNSTREAM_PRIVATE_SOURCE_HOSTS"):
        entries.extend(str(os.environ.get(name) or "").split(","))
    out: list[str] = []
    for e in entries:
        e = e.strip().lower().removeprefix("*.").lstrip(".")
        # 条目带端口（nas.lan:8096）按主机匹配，端口不参与判定；
        # IPv6/CIDR 含多个冒号或斜杠，不在此剥。
        if e.count(":") == 1 and "/" not in e:
            host_part, _, port_part = e.partition(":")
            if port_part.isdigit():
                e = host_part
        if e and e not in out:
            out.append(e[:120])
    return tuple(out[:64])


def _host_whitelisted(host: str, ips=()) -> bool:
    """host 或其解析 IP 是否命中私网白名单（主机后缀/IP/CIDR）。"""
    for entry in private_source_hosts():
        try:
            net = ipaddress.ip_network(entry, strict=False)
        except ValueError:
            net = None
        if net is not None:
            for raw in (host, *ips):
                try:
                    ip = ipaddress.ip_address(
                        str(raw).split("%", 1)[0])
                except ValueError:
                    continue
                if ip.version == net.version and ip in net:
                    return True
            continue
        if host == entry or host.endswith("." + entry):
            return True
    return False


def _parse_numeric_host(host: str):
    """inet_aton 形态数字主机（2130706433/0x7f000001/0177.0.0.1）
    → IPv4Address；非数字形态回 None，数字形态但越界抛 Blocked。"""
    parts = host.split(".")
    if not 1 <= len(parts) <= 4:
        return None
    vals = []
    for p in parts:
        try:
            if p.lower().startswith("0x"):
                vals.append(int(p, 16))
            elif len(p) > 1 and p.startswith("0") and p.isdigit():
                vals.append(int(p, 8))
            elif p.isdigit():
                vals.append(int(p, 10))
            else:
                return None
        except ValueError:
            return None
    if any(v < 0 for v in vals):
        raise BlockedUrlError(f"地址主机无效: {host}")
    # inet_aton：末段填满剩余字节，其余段各占一字节。
    if any(v > 255 for v in vals[:-1]) or \
            vals[-1] >= 256 ** (5 - len(vals)):
        raise BlockedUrlError(f"地址主机无效: {host}")
    addr = vals[-1]
    for i, v in enumerate(vals[:-1]):
        addr += v << (8 * (3 - i))
    return ipaddress.IPv4Address(addr)


def _literal_ip(host: str):
    try:
        return ipaddress.ip_address(host.split("%", 1)[0])
    except ValueError:
        return _parse_numeric_host(host)


def _ip_is_private(ip) -> bool:
    """非全局即私网口径；IPv4-mapped/6to4/Teredo 内嵌私网同样拦。"""
    mapped = getattr(ip, "ipv4_mapped", None)
    if mapped is not None:
        ip = mapped
    if not ip.is_global:
        return True
    for embedded in (getattr(ip, "sixtofour", None),
                     getattr(ip, "teredo", None)):
        if embedded is not None:
            server = embedded[0] if isinstance(embedded, tuple) \
                else embedded
            if server is not None and not server.is_global:
                return True
    return False


def _validate_url_literal(url: str):
    """字面层校验（不查 DNS）：返回 (host, literal_ip|None, 放行私网)。
    协议/凭证/localhost 后缀/字面私网在此拦截；域名待 DNS 层。"""
    try:
        parts = urlsplit(str(url or "").strip())
        _port = parts.port  # 端口越界/非数字在此抛 ValueError
    except ValueError:
        raise BlockedUrlError("地址无效") from None
    if parts.scheme.lower() not in ("http", "https"):
        raise BlockedUrlError("地址只支持 http(s)")
    host = (parts.hostname or "").strip().lower().rstrip(".")
    if not host:
        raise BlockedUrlError("地址无主机名")
    allow_all = private_sources_allowed()
    whitelisted = _host_whitelisted(host)
    allowed = allow_all or whitelisted
    if (parts.username or parts.password) and not allowed:
        raise BlockedUrlError("地址不可携带凭证")
    if allowed:
        return host, _literal_ip(host), True
    if host == "localhost" or host.endswith(_LOCAL_SUFFIXES):
        raise BlockedUrlError(f"地址禁内网主机: {host}")
    ip = _literal_ip(host)
    if ip is not None and _ip_is_private(ip):
        raise BlockedUrlError(f"地址禁私网地址: {host}")
    return host, ip, False


def _resolve_host_ips(host: str, resolver=None) -> tuple[str, ...]:
    """域名解析（成功缓存 300s，失败短负缓存 30s）；失败抛
    DnsResolveError。正缓存优先于负缓存（超时后线程补入正缓存
    即恢复，不被负缓存压住）。"""
    if resolver is not None:
        try:
            return tuple(str(x) for x in (resolver(host) or ()))
        except OSError as exc:
            raise DnsResolveError(f"DNS 解析失败: {host}") from exc
    now = time.monotonic()
    with _DNS_LOCK:
        hit = _DNS_CACHE.get(host)
        if hit and now - hit[0] < _DNS_CACHE_TTL:
            return hit[1]
        neg = _DNS_NEG_CACHE.get(host)
        if neg and now - neg < _DNS_NEG_TTL:
            raise DnsResolveError(f"DNS 解析失败（负缓存）: {host}")
    try:
        infos = socket.getaddrinfo(host, None, proto=socket.IPPROTO_TCP)
    except (OSError, UnicodeError) as exc:
        with _DNS_LOCK:
            if len(_DNS_NEG_CACHE) >= _DNS_CACHE_MAX:
                _DNS_NEG_CACHE.clear()
            _DNS_NEG_CACHE[host] = now
        _log.warning("ssrf dns resolve failed host=%s (reject, "
                     "neg-cache %ds): %s", host, int(_DNS_NEG_TTL), exc)
        raise DnsResolveError(f"DNS 解析失败: {host}") from exc
    ips = tuple(str(info[4][0]) for info in infos if info[4])
    if ips:
        with _DNS_LOCK:
            if len(_DNS_CACHE) >= _DNS_CACHE_MAX:
                for old in list(_DNS_CACHE)[:_DNS_CACHE_MAX // 2]:
                    _DNS_CACHE.pop(old, None)
            _DNS_CACHE[host] = (now, ips)
            _DNS_NEG_CACHE.pop(host, None)
    return ips


def clear_dns_cache() -> None:
    with _DNS_LOCK:
        _DNS_CACHE.clear()
        _DNS_NEG_CACHE.clear()


def validate_public_http_url(url: str, *, resolver=None,
                             resolve_dns: bool = True,
                             dns_failure: str = "reject") -> str:
    """SSRF 校验入口：合规返回原 URL，命中私网抛 BlockedUrlError。

    resolver(host)->[ip,...] 供单测注入（不走缓存）；resolve_dns
    False 只做字面层（分片地址生成等同步热路径用）。DNS 解析
    失败/为空默认拒绝（DnsResolveError，批D-7）；dns_failure=
    "allow" 仅供走用户代理的路径（代理端解析）。解析到私网一律
    拦截，fake-ip 段（198.18/15）放行。"""
    host, ip, allowed = _validate_url_literal(url)
    if allowed or ip is not None or not resolve_dns:
        return str(url).strip()
    try:
        resolved = _resolve_host_ips(host, resolver)
    except DnsResolveError:
        if dns_failure == "allow":
            _log.debug("ssrf dns resolve failed host=%s (proxied, allow)",
                       host)
            return str(url).strip()
        raise
    if not resolved:
        if dns_failure == "allow":
            return str(url).strip()
        raise DnsResolveError(f"DNS 解析为空: {host}")
    if _host_whitelisted(host, resolved):
        return str(url).strip()
    for raw in resolved:
        try:
            rip = ipaddress.ip_address(str(raw).split("%", 1)[0])
        except ValueError:
            continue
        if rip in _FAKE_IP_NET:
            continue
        if _ip_is_private(rip):
            raise BlockedUrlError(
                f"地址解析到私网: {host} -> {rip}")
    return str(url).strip()


def validate_public_http_url_literal(url: str) -> str:
    """只做字面层校验（不查 DNS），同步热路径用。"""
    return validate_public_http_url(url, resolve_dns=False)


def url_blocked_literal(url: str) -> bool:
    """字面层是否命中拦截（重定向终址/缓存命中复核用，不查 DNS）。"""
    try:
        validate_public_http_url_literal(url)
        return False
    except BlockedUrlError:
        return True


async def validate_public_http_url_async(
        url: str, *, timeout: float = 1.0,
        dns_failure: str = "reject") -> str:
    """异步版：字面层同步判，DNS 层移线程池且有界等待。

    DNS 超时默认拒绝本次请求（DnsResolveError，瞬时失败不记源死；
    线程仍会把结果入正缓存，下次同 host 直接命中判定恢复）；
    dns_failure="allow" 仅供走用户代理的路径。"""
    host, ip, allowed = _validate_url_literal(url)
    if allowed or ip is not None:
        return str(url).strip()
    with _DNS_LOCK:
        cached = _DNS_CACHE.get(host)
    if cached and time.monotonic() - cached[0] < _DNS_CACHE_TTL:
        return validate_public_http_url(url, dns_failure=dns_failure)
    try:
        return await asyncio.wait_for(
            asyncio.to_thread(validate_public_http_url, url,
                              dns_failure=dns_failure),
            timeout=max(0.05, float(timeout)))
    except asyncio.TimeoutError:
        if dns_failure == "allow":
            _log.debug("ssrf dns resolve timeout host=%s (proxied, allow)",
                       host)
            return str(url).strip()
        _log.warning("ssrf dns resolve timeout host=%s (reject)", host)
        raise DnsResolveError(f"DNS 解析超时: {host}") from None

# ---- 统一 safe-client（批D-7）：逐跳校验的重定向跟随 ----
# 此前 healthcheck/probe 直接 follow_redirects=True：源站 302 到
# 局域网即可让 fnStream 对内网发 GET 作探测。safe_send 每跳先
# validate_public_http_url_async 再发，连接后复核 peer IP
# （rebinding 时校验与连接解析不一致在此拦截响应外带；首跳请求
# 已发出的残余见上方口径）。proxied=None 时按配置判定：用户代理
# 开启（on/auto+已配代理）则 DNS 失败放行且不做 peer 复核
# （peer 是用户自己的代理，常为回环 Clash，复核必误杀）；
# 明确直连的调用方传 proxied=False 拿全套校验。
_REDIRECT_STATUS = (301, 302, 303, 307, 308)
SAFE_MAX_REDIRECTS = 10


def _proxied_context(proxied) -> bool:
    if proxied is not None:
        return bool(proxied)
    return bool(source_proxy()) and proxy_mode() in ("on", "auto")


def _peer_ip(response) -> str:
    try:
        stream = (response.extensions or {}).get("network_stream")
        if stream is None:
            return ""
        addr = stream.get_extra_info("server_addr")
        if addr:
            return str(addr[0])
    except (AttributeError, TypeError, ValueError, OSError):
        _log.debug("peer ip read failed", exc_info=True)
    return ""


def _check_peer(response, url: str, exempt_host: str) -> None:
    """连接后复核：实际 peer 为私网且非白名单/fake-ip/自调用豁免
    时拒绝（rebinding 防线）。拿不到 peer（mock/UDS）不拦截。"""
    peer = _peer_ip(response)
    if not peer:
        return
    try:
        ip = ipaddress.ip_address(peer.split("%", 1)[0])
    except ValueError:
        return
    if ip in _FAKE_IP_NET or not _ip_is_private(ip):
        return
    host = host_of(url)
    if host and host == exempt_host:
        return
    if private_sources_allowed() or _host_whitelisted(host, (peer,)):
        return
    raise BlockedUrlError(f"连接 peer 为私网（rebinding 疑似）: "
                          f"{host} -> {peer}")


def _redirect_request(request, response):
    """按 httpx 语义构造下一跳请求（303/301/302 POST 降 GET，
    跨 host 剥 Authorization，保留其余头与 timeout extension）。"""
    location = response.headers.get("location") or ""
    url = request.url.join(location)
    method = request.method
    headers = httpx.Headers(request.headers)
    headers.pop("host", None)
    content = None
    if response.status_code == 303 and method != "HEAD":
        method = "GET"
    elif response.status_code in (301, 302) and method == "POST":
        method = "GET"
    if method == "GET" and request.method != "GET":
        for h in ("content-length", "content-type", "transfer-encoding"):
            headers.pop(h, None)
    elif method not in ("GET", "HEAD"):
        try:
            content = request.content or None
        except (httpx.StreamConsumed, RuntimeError):
            content = None
    if (url.host or "").lower() != (request.url.host or "").lower():
        headers.pop("authorization", None)
    nxt = httpx.Request(method, url, headers=headers, content=content)
    nxt.extensions = dict(request.extensions or {})
    return nxt


async def safe_send(client, request, *, stream: bool = False,
                    max_redirects: int = SAFE_MAX_REDIRECTS,
                    allow_hosts=(), proxied=None,
                    dns_timeout: float = 3.0):
    """逐跳 SSRF 校验地发送请求并跟随重定向，返回最终响应。

    allow_hosts：自调用豁免主机（如 fnstream.self/回环 pan 代理）；
    仅当首跳 host 在列时，该 host 的后续同 host 跳豁免，重定向到
    其它私网仍拦截。DnsResolveError/BlockedUrlError 上抛，调用方
    按瞬时/确定性语义处理（DNS 失败不记源死）。"""
    via_proxy = _proxied_context(proxied)
    dns_failure = "allow" if via_proxy else "reject"
    allow = {str(h or "").strip().lower() for h in allow_hosts if h}
    first_host = host_of(str(request.url))
    exempt_host = first_host if first_host in allow else ""
    history = []
    current = request
    for hop in range(max_redirects + 1):
        url = str(current.url)
        if not (exempt_host and host_of(url) == exempt_host):
            await validate_public_http_url_async(
                url, timeout=dns_timeout, dns_failure=dns_failure)
        response = await client.send(current, stream=stream,
                                     follow_redirects=False)
        try:
            if not via_proxy:
                _check_peer(response, url, exempt_host)
        except BlockedUrlError:
            await response.aclose()
            raise
        if (response.status_code in _REDIRECT_STATUS
                and response.headers.get("location")):
            if hop >= max_redirects:
                await response.aclose()
                raise BlockedUrlError("重定向跳数超限")
            nxt = _redirect_request(current, response)
            history.append(response)
            await response.aclose()
            current = nxt
            continue
        response.history = history
        return response
    raise BlockedUrlError("重定向跳数超限")  # pragma: no cover


def safe_send_sync(client, request, *, stream: bool = False,
                   max_redirects: int = SAFE_MAX_REDIRECTS,
                   allow_hosts=(), proxied=None):
    """safe_send 的同步版（同步客户端调用方用）。"""
    via_proxy = _proxied_context(proxied)
    dns_failure = "allow" if via_proxy else "reject"
    allow = {str(h or "").strip().lower() for h in allow_hosts if h}
    first_host = host_of(str(request.url))
    exempt_host = first_host if first_host in allow else ""
    history = []
    current = request
    for hop in range(max_redirects + 1):
        url = str(current.url)
        if not (exempt_host and host_of(url) == exempt_host):
            validate_public_http_url(url, dns_failure=dns_failure)
        response = client.send(current, stream=stream,
                               follow_redirects=False)
        try:
            if not via_proxy:
                _check_peer(response, url, exempt_host)
        except BlockedUrlError:
            response.close()
            raise
        if (response.status_code in _REDIRECT_STATUS
                and response.headers.get("location")):
            if hop >= max_redirects:
                response.close()
                raise BlockedUrlError("重定向跳数超限")
            nxt = _redirect_request(current, response)
            history.append(response)
            response.close()
            current = nxt
            continue
        response.history = history
        return response
    raise BlockedUrlError("重定向跳数超限")  # pragma: no cover


async def read_limited(response, max_bytes: int) -> bytes:
    """流式限长读响应体：超上限截断并关连接（健康检查等此前
    全量读体无上限，恶意源可塞大体耗内存）。"""
    cap = max(0, int(max_bytes))
    chunks = []
    got = 0
    async for chunk in response.aiter_bytes(64 * 1024):
        if got + len(chunk) > cap:
            chunks.append(chunk[:cap - got])
            break
        chunks.append(chunk)
        got += len(chunk)
        if got >= cap:
            break
    return b"".join(chunks)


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


# ---- 搜索/建库/翻页共用长驻连接池（全面分析第一批①）----
# 此前 async_client 每次新建 AsyncClient：搜索扇出、建库探测、分类深翻
# 每轮都对同一批源站重做 TCP+TLS 握手，keepalive 完全用不上。现按
# 「代理模式+代理地址+verify+follow_redirects」分键复用 2~3 个长驻池
# （直连 / 全代理 / auto 自适应各一），与播放 ext 池、海报专用池隔离，
# 互不抢连接。调用方拿到的仍是 `async with ... as client` 的租约：
# 租约 aclose 只归还不关池，池的真关闭走 close_pooled_clients()
# （lifespan 关机）/ invalidate_pooled_clients()（代理配置变更）/
# trim_pooled_clients()（memguard 内存压力时裁空闲池）。
# 池宽 64：搜索 8 路 + 建库探测 + 深翻 10 路并发下有余量，又不像
# ext 池 200 那样在小内存机上囤连接；keepalive 32/90s 覆盖翻页与
# 连续搜索的复用窗口，空闲连接到期自动回收。
# _POOL_LIMITS 为 standard 档旧值（回落）；实际池宽走统一池宽表
# config.pool_limits("source")（批C 优化6：low 32/16、tiny 16/8），
# 池创建时定型，运行期切档对重建的池生效、不动已有池连接。
_POOL_LIMITS = {"max_connections": 64, "max_keepalive_connections": 32,
                "keepalive_expiry": 90.0}


def _pool_limits() -> dict:
    try:
        import config as _cfg
        return {**_cfg.pool_limits("source"), "keepalive_expiry": 90.0}
    except (ImportError, AttributeError, TypeError, ValueError):
        _log.debug("source pool limits read failed", exc_info=True)
        return dict(_POOL_LIMITS)
_POOL_MAX_KEYS = 3  # 直连/全代理/auto 三键封顶，配置来回切换不囤池
_POOLED: dict[tuple, object] = {}  # key -> httpx.AsyncClient|_AdaptiveAsyncClient
_POOL_LOCK = threading.RLock()
_POOL_STATS = {"created": 0, "leases": 0, "evicted": 0, "closed": 0}
_POOL_LOOP = None  # 修 bug「长驻池trim假关闭」：取池时记下事件循环


def _pool_key(mode: str, purl: str, verify: bool,
              follow_redirects: bool) -> tuple:
    # 代理地址含账号密码，只作进程内 dict 键，绝不进日志/status。
    return (mode, purl, bool(verify), bool(follow_redirects))


def _build_pooled(mode: str, purl: str, verify: bool,
                  follow_redirects: bool):
    """按模式造一个长驻池底层客户端（超时由租约逐请求注入，见下）。"""
    kwargs = {"follow_redirects": follow_redirects, "trust_env": False,
              "verify": verify, "timeout": 12.0,
              "limits": httpx.Limits(**_pool_limits())}
    if mode == "on" and purl:
        return httpx.AsyncClient(**kwargs, **_proxy_kwargs(purl))
    if mode != "auto" or not purl:
        return httpx.AsyncClient(**kwargs)
    direct = httpx.AsyncClient(**kwargs)
    proxied = httpx.AsyncClient(**kwargs, **_proxy_kwargs(purl))
    return _AdaptiveAsyncClient(direct, proxied)


class _PooledLease:
    """长驻池租约：外形同 AsyncClient，aclose/__aexit__ 只归还不关池。

    timeout 是租约级默认：调用方 async_client(timeout=X) 后 client.get()
    不带 timeout 时用 X（与旧「每客户端一个 timeout」语义一致）；
    get/post 显式带 timeout 时以显式为准。build_request 同理注入，
    send 的请求已带 timeout extension，不再改。
    """

    def __init__(self, underlying, timeout: float, key: tuple):
        self._underlying = underlying
        self._timeout = timeout
        self.pooled_key = key

    @property
    def is_closed(self) -> bool:
        return bool(getattr(self._underlying, "is_closed", False))

    def __getattr__(self, name):
        # _mounts 等底层属性透传（诊断/单测）；私有字段走 __dict__ 不进这里。
        return getattr(self._underlying, name)

    def build_request(self, *args, **kwargs):
        if kwargs.get("timeout") is None:
            kwargs["timeout"] = self._timeout
        return self._underlying.build_request(*args, **kwargs)

    async def send(self, request, **kwargs):
        return await self._underlying.send(request, **kwargs)

    async def get(self, url, **kwargs):
        if kwargs.get("timeout") is None:
            kwargs["timeout"] = self._timeout
        return await self._underlying.get(url, **kwargs)

    async def post(self, url, **kwargs):
        if kwargs.get("timeout") is None:
            kwargs["timeout"] = self._timeout
        return await self._underlying.post(url, **kwargs)

    async def aclose(self) -> None:
        return None  # 归还租约；池由 close/invalidate/trim 统一关

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return None


def _acquire_pooled(mode: str, purl: str, timeout: float,
                    follow_redirects: bool, verify: bool) -> _PooledLease:
    global _POOL_LOOP
    try:
        _POOL_LOOP = asyncio.get_running_loop()
    except RuntimeError:
        _log.debug("acquire pooled without loop", exc_info=True)
    key = _pool_key(mode, purl, verify, follow_redirects)
    evicted = []
    with _POOL_LOCK:
        client = _POOLED.get(key)
        if client is not None and getattr(client, "is_closed", False):
            _POOLED.pop(key, None)
            client = None
        if client is None:
            client = _build_pooled(mode, purl, verify, follow_redirects)
            _POOLED[key] = client
            _POOL_STATS["created"] += 1
            # 超封顶淘汰最旧的其它键（代理配置来回切换时旧池不囤积）；
            # 淘汰池的真关闭在锁外调度，不阻塞取池路径。
            while len(_POOLED) > _POOL_MAX_KEYS:
                old_key = next(k for k in _POOLED if k != key)
                evicted.append(_POOLED.pop(old_key))
                _POOL_STATS["evicted"] += 1
        _POOL_STATS["leases"] += 1
    for old in evicted:
        _schedule_pool_close(old)
    return _PooledLease(client, timeout, key)


def _schedule_pool_close(client) -> None:
    # 修 bug「长驻池trim假关闭」：memguard看门狗线程无running loop，
    # 原先调度必失败、池从未真关。改用取池时记下的loop跨线程调度。
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = _POOL_LOOP
    if loop is None or loop.is_closed():
        _log.debug("pool close without running loop, dropped")
        return
    try:
        fut = asyncio.run_coroutine_threadsafe(
            _close_one_pool(client), loop)
    except RuntimeError:
        _log.debug("pool close schedule failed", exc_info=True)
        return
    fut.add_done_callback(_pool_close_done)


def _pool_close_done(task) -> None:
    if task.cancelled():
        return
    exc = task.exception()
    if exc is not None:
        _log.debug("pooled client close failed: %s", exc)


async def _close_one_pool(client) -> None:
    try:
        await client.aclose()
        with _POOL_LOCK:
            _POOL_STATS["closed"] += 1
    except (RuntimeError, OSError, ValueError, AttributeError):
        _log.debug("pooled client aclose failed", exc_info=True)


async def close_pooled_clients() -> int:
    """关机：关闭全部长驻池（lifespan 退出调用）。返回关闭个数。"""
    with _POOL_LOCK:
        clients = list(_POOLED.values())
        _POOLED.clear()
    for client in clients:
        await _close_one_pool(client)
    return len(clients)


async def invalidate_pooled_clients() -> int:
    """代理配置变更后失效全部长驻池，下次取池按新配置重建。

    键里已含模式+代理地址，新配置本就会走新池；这里把旧池立即关掉，
    不等淘汰/trim，避免旧代理连接被误复用或长期占内存。"""
    return await close_pooled_clients()


def trim_pooled_clients(level: int = 1) -> dict:
    """memguard 回调：内存压力时关闭长驻池释放空闲连接（可重建）。

    trim 在看门狗线程调用、无事件循环：只摘注册表并尝试调度关闭；
    无 loop 时连接靠 keepalive_expiry 自行回收，下次取池重建新池。
    在途请求持有底层引用不受影响（httpx 关闭只拒新请求）。"""
    with _POOL_LOCK:
        clients = list(_POOLED.values())
        _POOLED.clear()
    for client in clients:
        _schedule_pool_close(client)
    return {"source_pools_closed": len(clients)}


def pooled_stats() -> dict:
    """长驻池计数（status 可观测；不含代理地址）。limits 为当前
    档位下新建池的池宽（已有池创建时定型，见 _pool_limits）。"""
    with _POOL_LOCK:
        return {"pools": len(_POOLED),
                "modes": sorted({k[0] for k in _POOLED}),
                "limits": _pool_limits(),
                **_POOL_STATS}


def async_client(*, timeout: float = 12.0, follow_redirects: bool = True,
                 verify: bool = True, px: str | None = None) -> httpx.AsyncClient:
    """构造访问资源站用的异步客户端。

    - px 显式给出（""或URL）时：按该值构造一次性客户端（管理页测速
      等单次调用，不进长驻池，避免任意代理地址把池键打爆）；
    - px=None（默认）时：按配置的代理模式取长驻池租约——off 直连、
      on 全走代理、auto 自适应（直连失败按主机自动切代理），
      搜索/建库/翻页共用 keepalive。无运行事件循环时（同步构造
      场景/单测）回退旧的一次性构造，连接不跨 loop 复用。
    """
    if px is not None:
        url = px.strip()
        return httpx.AsyncClient(**_client_kwargs(timeout, follow_redirects, verify),
                                 **_proxy_kwargs(url))

    mode = proxy_mode()
    purl = source_proxy()
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass  # 无 loop：走下方一次性构造（旧行为）
    else:
        return _acquire_pooled(mode, purl, timeout, follow_redirects, verify)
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
