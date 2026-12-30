#!/usr/bin/env python3
"""海报代理的纯逻辑层：token 解码、占位图、@ 后缀拆解、成功图内存 LRU、
成功图磁盘缓存、图片嗅探。

从 app.py 拆出（v1.2.8）：这一整块不依赖 app 的其它全局状态，只依赖
config 模块与标准库，放独立模块便于测试与阅读。路由（/online/...）仍留在
app.py —— 它们要 FastAPI 的 app 实例与请求级依赖。

注意：这里只做工具函数，**不发**上游请求；抓图（ext_get_retry 等）在 app.py，
以便测试继续 patch app.ext_get_retry。
"""
from __future__ import annotations

import asyncio
import base64
import contextvars
import hashlib
import json
import re
import threading
import time
from time import time as _epoch_time
import urllib.parse
import weakref
from collections import OrderedDict
from pathlib import Path

import httpx
from fastapi import Response

import config as cfgmod

try:
    from fnlog import get_logger
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("app")

def _decode_poster_tok(tok: str) -> tuple[str, str, int | None, list]:
    """解码海报 token，返回 (图床URL, 网盘名, 健康等级)。

    兼容旧版纯 URL token 与新版 JSON{u,p,h} token。"""
    from app import _decode_tok  # 延迟导入：app 在模块级 import 本模块，避免环
    raw = _decode_tok(tok)
    pan_label, grade, cands = "", None, []
    url = raw
    if raw[:1] in ("{", "["):
        try:
            j = json.loads(raw)
            if isinstance(j, dict):
                url = j.get("u", "")
                pan_label = str(j.get("p", "") or "")
                if j.get("h") is not None:
                    grade = int(j["h"])
                if isinstance(j.get("c"), list):
                    cands = [str(x) for x in j["c"]
                             if str(x).startswith("http")][:3]
        except (ValueError, TypeError, AttributeError, KeyError):
            _log.debug("_decode_poster_tok failed", exc_info=True)
            url = raw
    return url, pan_label, grade, cands


# 海报占位图（JPEG，150x225 渐变 + 播放标）：App/TV 原生图片加载器解不了 SVG，
# 旧的 SVG fallback 在 App 端会显示为空白；改成光栅 JPEG 后失败时至少能看到占位。
_POSTER_FALLBACK_JPEG_B64 = (
    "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"
)


def _poster_fallback() -> Response:
    """海报抓取失败时的占位图：返回 JPEG（非 SVG）。

    旧版返回 SVG；浏览器能渲染，但 App/TV 原生图片加载器解不了 SVG，
    失败时 App 端直接显示空白。JPEG 各端都能解，至少能看到占位图。
    占位图 no-cache（此前 20 秒）：客户端不自动重刷海报，后台回填
    成功后重进必须立即拿到真图，不能再被占位缓存钉住。
    """
    try:
        import base64 as _b64
        data = _b64.b64decode(_POSTER_FALLBACK_JPEG_B64)
        if data[:2] == b"\xff\xd8":
            return Response(data, media_type="image/jpeg",
                            headers={"Cache-Control": "no-cache, max-age=0, must-revalidate",
                                     "X-FnStream-Poster": "placeholder"})
    except (ValueError, TypeError):
        _log.debug("_poster_fallback failed", exc_info=True)
        pass
    svg = """<svg xmlns="http://www.w3.org/2000/svg" width="300" height="450" viewBox="0 0 300 450">
  <rect width="300" height="450" fill="#1f6feb"/>
  <circle cx="150" cy="180" r="58" fill="rgba(255,255,255,.18)"/>
  <polygon points="132,145 132,215 192,180" fill="#fff" opacity=".92"/>
  <text x="150" y="285" text-anchor="middle" fill="#fff" font-family="sans-serif"
    font-size="26" font-weight="700">在线影视</text>
</svg>"""
    return Response(svg, media_type="image/svg+xml; charset=utf-8",
                    headers={"Cache-Control": "no-cache, max-age=0, must-revalidate"})


# 修 bug「.db海报蓝墙-裸UA被图床403」：样本图床无 UA 403、裸
# Mozilla/5.0 虽可过但不少图床按完整浏览器指纹放行；统一完整
# Chrome UA + 图片 Accept，403 时 serve 侧再带本站 Referer 重试。
_POSTER_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
              "AppleWebKit/537.36 (KHTML, like Gecko) "
              "Chrome/122.0.0.0 Safari/537.36")
_POSTER_ACCEPT = "image/avif,image/webp,image/apng,image/*,*/*;q=0.8"


def _poster_fetch_headers(url: str) -> dict:
    """海报上游抓取请求头：完整浏览器 UA + 图片 Accept + 豆瓣 Referer。"""
    headers = {"User-Agent": _POSTER_UA, "Accept": _POSTER_ACCEPT,
               "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8"}
    host = urllib.parse.urlsplit(url).netloc.lower()
    # 豆瓣图床需要带豆瓣 Referer，否则可能 403
    if host.endswith("doubanio.com") or host.endswith("douban.com") or \
            host.endswith("doubanio.viki.moe"):
        headers["Referer"] = "https://movie.douban.com/"
    return headers


# 部分源规则海报常带 HikerView 后缀：url@Referer=https://站/@User-Agent=UA
# 或 url@headers={"Referer": "..."}。只认已知键开头的 @Key= 标记——图地址
# 本身也可能含 @（如 userinfo），不能按第一个 @ 一刀切。
_POSTER_SUFFIX_RE = re.compile(r"@(Referer|User-Agent|Cookie|headers)=")


def _split_poster_suffix(url: str) -> tuple[str, dict]:
    """拆海报地址的 @ 后缀 → (干净图地址, 抓图请求头)。

    @ 之前是真实图地址，@ 之后是抓图时要带的请求头；未知/解析失败的后缀
    直接丢弃并记日志，不让它污染图地址。无后缀时原样返回。
    """
    m = _POSTER_SUFFIX_RE.search(url)
    if not m:
        return url, {}
    base, rest = url[:m.start()], url[m.start():]
    headers: dict[str, str] = {}
    for key, val in re.findall(r"@(Referer|User-Agent|Cookie|headers)=([^@]*)", rest):
        if key == "headers":
            try:
                obj = json.loads(val)
            except ValueError:
                _log.debug("_split_poster_suffix bad headers json: %s", val[:60])
                continue
            if isinstance(obj, dict):
                for hk, hv in obj.items():
                    headers[str(hk)] = str(hv)
        else:
            headers[key] = val
    return base, headers


# 上游 v1.0.0 _poster_fetch 的网络错误集：直连出现连接级异常时才重试，
# 正常 HTTP 错误（4xx/5xx）不重试。
_POSTER_NETWORK_ERRORS = (
    httpx.ConnectError, httpx.ConnectTimeout, httpx.ReadTimeout,
    httpx.ReadError, httpx.WriteError, httpx.RemoteProtocolError,
    httpx.PoolTimeout,
)


# 成功海报的内存 LRU 缓存（只缓存 200 且为图片的抓取结果；失败永不入缓存）。
# 首屏 9–22 张海报并发现抓常把图床打 403/429/超时，失败占位图又被 App 缓存
# 1 小时；有界内存缓存让重进/换页不再重复抓同一张图。
_POSTER_OK_CACHE: "OrderedDict[str, tuple[float, bytes, str]]" = OrderedDict()
_POSTER_OK_BYTES = 0
# 台标预热在后台线程写正缓存、serve 在事件循环线程读写：同一把
# RLock 串行化正缓存增删与字节计数，防并发淘汰把计数算漂。
_POSTER_OK_LOCK = threading.RLock()
_POSTER_OK_MAX_ITEMS = 2048
_POSTER_OK_MAX_BYTES = 64 * 1024 * 1024
_POSTER_OK_TTL = 6 * 3600
# 单图大小上限（第 10 项）：海报 token 未签名，任意 URL 可构造；
# 无上限时一张超大图就能把内存 LRU/磁盘缓存冲满并长期占带宽。
# 8MB 覆盖高清海报/backdrop，超限拒绝入缓存并按抓取失败占位。
POSTER_MAX_BYTES = 8 * 1024 * 1024

# 海报回源预算（单张，前台）：排队+抓取（含全部重试）总墙钟封顶，
# 单次 GET 超时 3s；信号量只留一层——全局 12 + 单 host 4，排队超 1.2s
# 直接占位（不再叠加 load 层全局门）。
# 修 bug「.db海报蓝墙」：慢但成功的 200 不再计熔断（旧口径慢成功也
# 计失败，慢图床连续 3 张成功就熔断整墙蓝）；只有真失败才熔断。
_POSTER_DEADLINE_S = 3.0  # 1.7.3 载入慢优化：慢图床更快占位+后台回填
_POSTER_PER_TRY_TIMEOUT_S = 3.0
_POSTER_QUEUE_WAIT_S = 1.2
_POSTER_GLOBAL_LIMIT = 12
_POSTER_HOST_LIMIT = 4
_POSTER_CIRCUIT_THRESHOLD = 3
_POSTER_CIRCUIT_COOLDOWN_S = 15.0  # 1.7.3：15s+half-open 快恢复
# 后台回填预算（单张）：不挡用户请求，单次超时与总预算放宽，让慢图床
# （直连超时后切代理、单张数秒）也能回填成功；排队等待也放宽。
_POSTER_BG_DEADLINE_S = 14.0
_POSTER_BG_PER_TRY_TIMEOUT_S = 8.0
_POSTER_BG_QUEUE_WAIT_S = 6.0

# 海报专用连接池（借鉴上游 poster_http）：与播放/预热/建库共用的 ext 池
# 隔离，预热/建库高峰耗尽 ext 连接时海报墙不被抢连接；keepalive 同宽
# 32、存活 300s，翻页复用图床 TLS（省每图床 0.6~1.6s 握手）。全局信号量
# 上限 24 < 池宽 32，池本身不成为新瓶颈；负缓存/熔断/信号量口径不变，
# memguard trim 仍裁负缓存与成功图 LRU（空闲连接靠 keepalive_expiry 回收）。
_POSTER_POOL_MAX_CONNECTIONS = 32
_POSTER_POOL_MAX_KEEPALIVE = 32
_POSTER_POOL_KEEPALIVE_EXPIRY_S = 300.0


# 当前海报抓取的总预算截止（loop.time() 绝对戳）：_poster_get_retry
# 设置，PosterClient auto 模式据此把剩余预算分给直连/代理两次尝试，
# 避免直连耗满单次超时后代理重试超出总预算被外层取消。
_POSTER_DEADLINE_CTX: contextvars.ContextVar[float | None] = \
    contextvars.ContextVar("poster_deadline", default=None)


def set_poster_deadline(deadline: float | None):
    return _POSTER_DEADLINE_CTX.set(deadline)


def reset_poster_deadline(token) -> None:
    _POSTER_DEADLINE_CTX.reset(token)


# auto 模式直连出现这些连接级失败时学习该 host 并切代理重试
# （与 netutil 资源站口径一致；HTTP 4xx/5xx 能连上，换代理无意义）。
_POSTER_CONN_ERRORS = (
    httpx.ConnectError, httpx.ConnectTimeout, httpx.ReadTimeout,
    httpx.PoolTimeout, httpx.WriteTimeout, httpx.RemoteProtocolError,
    httpx.LocalProtocolError,
)


class PosterClient:
    """海报专用客户端：独立连接池 + 尊重资源站代理模式。

    修 bug「.db海报蓝墙」：此前专用池 trust_env=False 且不读
    source_proxy，等于 NAS 直连图床——用户配了资源站代理（on/auto）
    海报也不走，图床直连不通/极慢时整墙蓝。现按模式选路，池隔离与
    keepalive 不变（直连/代理各一个海报专用池，32 连接/300s）：
      * off 或未配代理：直连；
      * on：全走代理；
      * auto：默认直连，直连连接级失败时学习该 host（与资源站共用
        netutil 学习表）并切代理重试同一次请求，后续同 host 直走
        代理，30 分钟后复检直连（netutil 既有口径）。
    模式/代理地址每次请求现读配置，管理台改代理立即生效（代理地址
    变了就换新代理池、关旧池），不用重启。
    """

    def __init__(self):
        self._direct: httpx.AsyncClient | None = None
        self._proxied: httpx.AsyncClient | None = None
        self._proxied_url = ""
        self._closed = False

    @property
    def is_closed(self) -> bool:
        return self._closed

    @staticmethod
    def _new_client(proxy: str = "") -> httpx.AsyncClient:
        # 池宽走统一池宽表 config.pool_limits("poster")（批C 优化6：
        # standard 32/32 与旧值等价，low 16/16、tiny 12/12 收紧）；
        # 直连/代理池创建时定型，读不到回退常量。
        try:
            limits = cfgmod.pool_limits("poster")
        except (AttributeError, TypeError, ValueError):
            _log.debug("poster pool limits read failed", exc_info=True)
            limits = {"max_connections": _POSTER_POOL_MAX_CONNECTIONS,
                      "max_keepalive_connections":
                          _POSTER_POOL_MAX_KEEPALIVE}
        kwargs = dict(
            timeout=httpx.Timeout(30), trust_env=False,
            follow_redirects=True,
            limits=httpx.Limits(
                **limits,
                keepalive_expiry=_POSTER_POOL_KEEPALIVE_EXPIRY_S))
        if proxy:
            kwargs["proxy"] = proxy
        return httpx.AsyncClient(**kwargs)

    def _ensure_direct(self) -> httpx.AsyncClient:
        if self._direct is None or self._direct.is_closed:
            self._direct = self._new_client()
        return self._direct

    async def _ensure_proxied(self, proxy: str) -> httpx.AsyncClient | None:
        if self._proxied is not None and (
                self._proxied_url != proxy or self._proxied.is_closed):
            old, self._proxied = self._proxied, None
            await old.aclose()
        if self._proxied is None:
            try:
                self._proxied = self._new_client(proxy)
                self._proxied_url = proxy
            except (ValueError, ImportError, httpx.InvalidURL):
                # 代理地址非法/缺 socks 依赖：不让海报整墙陪葬，
                # 回退直连并明示日志（配置入口已校验，属兜底）。
                _log.warning("海报代理池构造失败，回退直连", exc_info=True)
                return None
        return self._proxied

    async def get(self, url, headers=None, timeout=None, **kwargs):
        import netutil
        mode = netutil.proxy_mode()
        proxy = netutil.source_proxy() if mode != "off" else ""
        host = (urllib.parse.urlsplit(str(url)).hostname or "").lower()
        budget = 30.0 if timeout is None else float(timeout)
        deadline = _POSTER_DEADLINE_CTX.get()
        remain = None
        if deadline is not None:
            try:
                remain = deadline - asyncio.get_running_loop().time()
            except RuntimeError:
                _log.debug("poster client deadline without loop",
                           exc_info=True)
                remain = budget
            budget = min(budget, max(0.1, remain))
        if not proxy or mode == "off":
            return await self._ensure_direct().get(
                url, headers=headers, timeout=budget, **kwargs)
        if mode == "on" or (host and netutil.host_needs_proxy(host)):
            proxied = await self._ensure_proxied(proxy)
            client = proxied or self._ensure_direct()
            return await client.get(url, headers=headers,
                                    timeout=budget, **kwargs)
        # auto 且未学习：先直连。两次尝试按总预算分（前台 4s 而非
        # 单次 3s：直连约 45%、代理留 55%，样本图床代理单张
        # 1.5-1.7s 才够），慢直连不把代理机会耗光。
        total = remain if remain is not None else budget
        total = max(0.6, total)
        started = time.monotonic()
        direct_budget = max(0.3, total * 0.45)
        try:
            return await self._ensure_direct().get(
                url, headers=headers, timeout=direct_budget, **kwargs)
        except _POSTER_CONN_ERRORS:
            netutil.mark_host_proxy(host)
            _log.info("海报直连失败切代理 host=%s", host)
            proxied = await self._ensure_proxied(proxy)
            if proxied is None:
                raise
            left = total - (time.monotonic() - started)
            if deadline is not None:
                left = min(left, deadline
                           - asyncio.get_running_loop().time())
            return await proxied.get(
                url, headers=headers, timeout=max(0.3, left), **kwargs)

    @property
    def _transport(self):
        """直连池 transport（池宽核对/诊断用；代理池同口径懒建）。"""
        return self._ensure_direct()._transport

    def build_request(self, method, url, **kwargs):
        """构造请求（供 netutil.safe_send 逐跳 SSRF 校验发送）。"""
        return self._ensure_direct().build_request(method, url, **kwargs)

    async def send(self, request, stream=False, follow_redirects=False):
        """按代理模式选路发送已构造请求（safe_send 逐跳调用）。

        与 get 同口径：off/未配代理直连，on/已学习 host 走代理，
        auto 未学习先直连、连接级失败学习并切代理重试（GET 无体
        可重建请求；带体请求不重试、原样上抛）。重定向由调用方
        （safe_send）逐跳校验后再次 send，本层不跟随。
        """
        import netutil
        mode = netutil.proxy_mode()
        proxy = netutil.source_proxy() if mode != "off" else ""
        host = (urllib.parse.urlsplit(
            str(request.url)).hostname or "").lower()
        if not proxy or mode == "off":
            return await self._ensure_direct().send(
                request, stream=stream,
                follow_redirects=follow_redirects)
        if mode == "on" or (host and netutil.host_needs_proxy(host)):
            proxied = await self._ensure_proxied(proxy)
            client = proxied or self._ensure_direct()
            return await client.send(
                request, stream=stream,
                follow_redirects=follow_redirects)
        try:
            return await self._ensure_direct().send(
                request, stream=stream,
                follow_redirects=follow_redirects)
        except _POSTER_CONN_ERRORS:
            if request.method not in ("GET", "HEAD"):
                raise
            netutil.mark_host_proxy(host)
            _log.info("海报直连失败切代理 host=%s", host)
            proxied = await self._ensure_proxied(proxy)
            if proxied is None:
                raise
            retry = httpx.Request(
                request.method, request.url,
                headers=httpx.Headers(request.headers))
            retry.extensions = dict(request.extensions or {})
            return await proxied.send(
                retry, stream=stream,
                follow_redirects=follow_redirects)

    async def aclose(self) -> None:
        self._closed = True
        for client in (self._direct, self._proxied):
            if client is not None:
                await client.aclose()
        self._direct = self._proxied = None


def make_poster_client() -> PosterClient:
    """海报专用客户端（独立连接池 + 代理模式，见 PosterClient）。

    池宽按 config.pool_limits("poster") 分档（批C 优化6），
    直连/代理两池同口径、创建时定型。"""
    return PosterClient()


# ---- 海报失败分级 + 计数器（全面分析第一批⑤）----
# 此前所有失败一律入 60s 负缓存：排队超时/熔断占位是「本地拥堵/图床
# 被临时熔断」，不是这张图本身坏了，入负缓存会让拥堵过后 60s 内仍
# 占位（假阴性）。现分级：queue（排队超限）/ circuit（熔断中）为
# 瞬时占位，不入负缓存，下次请求可立即重试；fetch_fail（真回源
# 失败：网络错误/非 200/非图片/抓取超时）才入 60s 负缓存。
# 计数器供 status 可观测（命中/排队/熔断/占位原因），只计数不改
# 并发口径，不抢播放带宽。
_POSTER_COUNTERS: dict[str, int] = {
    "ok_hit": 0,        # 内存正缓存命中
    "fetch_ok": 0,      # 回源成功（200 图片）
    "queue": 0,         # 排队超限占位（瞬时，不入负缓存）
    "circuit": 0,       # 熔断占位（瞬时，不入负缓存）
    "fetch_fail": 0,    # 真回源失败（入负缓存）
    "neg_hit": 0,       # 负缓存命中占位
    "neg_put": 0,       # 入负缓存次数
}
# 单飞 load 任务内把 upstream 的失败原因带回 _load_poster_image：
# ContextVar 随任务上下文走，并发不同图互不串扰；serve 侧只看
# _load_poster_image 返回的 (hit, reason)，不直接读它。
_LAST_REASON: contextvars.ContextVar[str] = contextvars.ContextVar(
    "poster_last_reason", default="fetch_fail")
# 瞬时占位原因集：不入负缓存
POSTER_TRANSIENT_REASONS = frozenset({"queue", "circuit"})


def _count(name: str) -> None:
    _POSTER_COUNTERS[name] = _POSTER_COUNTERS.get(name, 0) + 1


# 修 bug「.db海报蓝墙-无诊断只能猜」：最近失败环形记录（host/原因/
# 状态码/代理模式/是否配代理），管理台诊断卡可截图回传。只记 host
# 不记完整 URL/代理地址，避免截图泄露凭证类信息。
_POSTER_RECENT_FAILURES: list[dict] = []
_POSTER_RECENT_MAX = 30


def _proxy_diag() -> tuple[str, bool]:
    try:
        import netutil
        return str(netutil.proxy_mode() or "auto"), bool(
            netutil.source_proxy())
    except (ImportError, AttributeError, RuntimeError, ValueError):
        _log.debug("poster proxy diag failed", exc_info=True)
        return "unknown", False


def record_poster_failure(host: str, reason: str, status: int = 0) -> None:
    mode, configured = _proxy_diag()
    _POSTER_RECENT_FAILURES.append({
        "host": str(host or ""), "reason": str(reason or ""),
        "status": int(status or 0), "proxy_mode": mode,
        "proxy_configured": configured, "ts": int(_epoch_time())})
    del _POSTER_RECENT_FAILURES[:-_POSTER_RECENT_MAX]


def poster_diagnostics() -> dict:
    """海报诊断快照（只读）：计数器+最近失败+熔断 host+代理模式。"""
    mode, configured = _proxy_diag()
    circuits = []
    for queue in list(_queues.values()):
        for host, (count, until) in list(queue.failures.items()):
            remain = until - time.monotonic()
            if count >= _POSTER_CIRCUIT_THRESHOLD and remain > 0:
                circuits.append({"host": host, "failures": count,
                                 "cooldown_s": round(remain, 1)})
    return {
        "counters": poster_counters(),
        "recent_failures": list(reversed(_POSTER_RECENT_FAILURES)),
        "circuits": circuits,
        "proxy_mode": mode, "proxy_configured": configured,
        "ok_cached": len(_POSTER_OK_CACHE),
        "limits": {"host": _POSTER_HOST_LIMIT,
                   "global": _POSTER_GLOBAL_LIMIT,
                   "foreground_deadline_s": _POSTER_DEADLINE_S,
                   "queue_wait_s": _POSTER_QUEUE_WAIT_S,
                   "neg_ttl_s": _POSTER_NEG_TTL,
                   "circuit_threshold": _POSTER_CIRCUIT_THRESHOLD,
                   "circuit_cooldown_s": _POSTER_CIRCUIT_COOLDOWN_S},
    }


def poster_counters() -> dict:
    """海报计数器快照（status 用）+ 当前负缓存条数。"""
    return {**_POSTER_COUNTERS, "neg_cached": len(_POSTER_NEG_CACHE)}


def reset_poster_counters() -> None:
    for key in _POSTER_COUNTERS:
        _POSTER_COUNTERS[key] = 0
    _POSTER_RECENT_FAILURES.clear()


def set_last_reason(reason: str) -> None:
    _LAST_REASON.set(reason)


def last_reason() -> str:
    return _LAST_REASON.get()


class PosterQueue:
    """单个事件循环的海报任务、回源并发和短期故障记录。

    并发只留一层信号量（全局 12 + 单 host 4）：load 只做同 key 单飞
    去重，不再叠加第二道全局门（双门互相等、排队预算叠加是旧版海报
    几十秒才回的主因）。排队（等信号量）超 2s 直接返回 None 出占位图；
    排队+抓取总墙钟 4s 封顶，超时同样占位并计入熔断。
    """

    def __init__(self):
        self.pending = {}
        self.limits = {}  # 强引用：弱引用会让信号量被回收、限流失效
        self.failures = OrderedDict()
        self._probing = set()  # 熔断冷却到期后的 half-open 单探针

    def _limit(self, host, capacity):
        limit = self.limits.get(host)
        if limit is None:
            global_sem = self.limits.get(None)
            if host is None and global_sem is not None:
                return global_sem
            if len(self.limits) > 512:
                # P1：只淘汰空闲 host 信号量（无持有者、无等待者）。
                # 旧实现清空整表会让正在持有的 host 名额被新信号量绕过；
                # 全局信号量始终保留，限流口径不变。
                for _h, _sem in list(self.limits.items()):
                    if _h is None or _sem is global_sem:
                        continue
                    if not _sem.locked() and not getattr(_sem, "_waiters", None):
                        self.limits.pop(_h, None)
                        if len(self.limits) <= 512:
                            break
                if global_sem is not None:
                    self.limits[None] = global_sem
            limit = self.limits[host] = asyncio.Semaphore(capacity)
        return limit

    def _circuit_open(self, host) -> bool:
        count, until = self.failures.get(host, (0, 0))
        return count >= _POSTER_CIRCUIT_THRESHOLD and time.monotonic() < until

    def circuit_remaining(self, host) -> float:
        """熔断剩余秒数（未熔断为 0）：后台回填跨冷却等待用，
        睡到冷却结束再试，而不是在熔断期内反复齐射。"""
        count, until = self.failures.get(host, (0, 0))
        if count < _POSTER_CIRCUIT_THRESHOLD:
            return 0.0
        return max(0.0, until - time.monotonic())

    def _record(self, host, status: int, elapsed: float) -> None:
        """回源结果记账：200 真图无论快慢清零（慢成功不熔断，修 bug
        「.db海报蓝墙」）；404 是单图缺失不熔断整 host（1.7.3）；
        0/403/429/5xx 计失败，连续 3 次熔断 15s、到期 half-open。"""
        if status == 200:
            self.failures.pop(host, None)
        elif status == 404:
            return
        elif status == 0 or status in (403, 429) or status >= 500:
            now = time.monotonic()
            count, until = self.failures.pop(host, (0, 0))
            count = count + 1 if now < until else 1
            if count == _POSTER_CIRCUIT_THRESHOLD:
                _log.warning("海报图床连续失败，暂停回源 15 秒 host=%s",
                             host)
            self.failures[host] = (count, now + _POSTER_CIRCUIT_COOLDOWN_S)
            if len(self.failures) > 256:
                self.failures.popitem(last=False)

    async def load(self, key, fetch, register):
        # 同 key 去重（pending 单飞）：并发点同一张图只回源一次；
        # 并发上限只在 upstream 一层管，这里不再设门。
        task = self.pending.get(key)
        if task is None:
            task = register(fetch(), name="poster-load")
            self.pending[key] = task
            task.add_done_callback(lambda done: self.pending.pop(key, None))
        return await asyncio.shield(task)

    async def upstream(self, host, fetch, *, queue_wait_s=None,
                       deadline_s=None):
        response, _reason = await self.upstream_reasoned(
            host, fetch, queue_wait_s=queue_wait_s, deadline_s=deadline_s)
        return response

    async def upstream_reasoned(self, host, fetch, *, queue_wait_s=None,
                                deadline_s=None):
        """回源并返回 (response|None, reason)。

        reason 分级（⑤）：ok / queue（排队超限，瞬时）/ circuit
        （熔断，瞬时）/ fetch_fail（真失败）。瞬时占位不入负缓存，
        由调用方按 POSTER_TRANSIENT_REASONS 判定；计数器同步记账。
        queue_wait_s/deadline_s 缺省前台口径（1.2s/4s）；后台回填
        传放宽口径（6s/14s），慢图床也能回填成功。
        """
        queue_wait = _POSTER_QUEUE_WAIT_S if queue_wait_s is None \
            else queue_wait_s
        deadline = _POSTER_DEADLINE_S if deadline_s is None else deadline_s
        # 熔断先行：已熔断的图床直接占位，不进队列排队（旧实现先拿
        # 信号量再查熔断，队列里堆满等 20s+ 的请求，海报 69s 才回）。
        if self._circuit_open(host):
            _count("circuit")
            set_last_reason("circuit")
            record_poster_failure(host, "circuit", 0)
            return None, "circuit"
        # half-open：冷却到期后只放一个探针，其余仍占位，
        # 探针成功清零、失败重新熔断，避免到期瞬间整墙涌入。
        _count_fail, _until = self.failures.get(host, (0, 0))
        _is_probe = False
        if _count_fail >= _POSTER_CIRCUIT_THRESHOLD:
            if host in self._probing:
                _count("circuit")
                set_last_reason("circuit")
                return None, "circuit"
            self._probing.add(host)
            _is_probe = True
        try:
            return await self._upstream_inner(host, fetch, queue_wait, deadline)
        finally:
            if _is_probe:
                self._probing.discard(host)

    async def _upstream_inner(self, host, fetch, queue_wait, deadline):
        started = time.monotonic()
        queue_deadline = started + queue_wait
        # 先单 host 后全局：等 host 名额时不占全局名额，免得一个慢图床
        # 的排队者把全局 12 个名额全占住、饿死其它图床。
        host_sem = self._limit(host, _POSTER_HOST_LIMIT)
        global_sem = self._limit(None, _POSTER_GLOBAL_LIMIT)
        try:
            await asyncio.wait_for(
                host_sem.acquire(),
                timeout=max(0.0, queue_deadline - time.monotonic()))
        except asyncio.TimeoutError:
            _count("queue")
            set_last_reason("queue")
            record_poster_failure(host, "queue", 0)
            return None, "queue"
        try:
            try:
                await asyncio.wait_for(
                    global_sem.acquire(),
                    timeout=max(0.0, queue_deadline - time.monotonic()))
            except asyncio.TimeoutError:
                _count("queue")
                set_last_reason("queue")
                record_poster_failure(host, "queue", 0)
                return None, "queue"
            try:
                if self._circuit_open(host):
                    _count("circuit")
                    set_last_reason("circuit")
                    return None, "circuit"
                fetch_started = time.monotonic()
                remain = deadline - (fetch_started - started)
                if remain <= 0:
                    # 排队耗尽总预算是本地拥堵、不是图床真失败：
                    # 按 queue 瞬时占位，不计熔断、不入负缓存。
                    _count("queue")
                    set_last_reason("queue")
                    record_poster_failure(host, "queue", 0)
                    return None, "queue"
                try:
                    response = await asyncio.wait_for(fetch(), timeout=remain)
                except asyncio.TimeoutError:
                    # 总预算耗尽：占位 + 计熔断（status=0 口径），真失败。
                    self._record(host, 0, time.monotonic() - fetch_started)
                    _count("fetch_fail")
                    set_last_reason("fetch_fail")
                    record_poster_failure(host, "timeout", 0)
                    return None, "fetch_fail"
                elapsed = time.monotonic() - fetch_started
            finally:
                global_sem.release()
        finally:
            host_sem.release()
        status = response.status_code if response is not None else 0
        if status == 200 and response is not None:
            # 200+非图片（错误页/防盗链页）按失败记账：旧实现快速
            # 200 清零计数，此类图床永不熔断、每次全链重抓。
            _ct = (response.headers.get("content-type") or "").lower()
            if not _ct.startswith("image/") and not _sniff_image(
                    (response.content or b"")[:12]):
                status = 0
        self._record(host, status, elapsed)
        if status == 200:
            _count("fetch_ok")
            set_last_reason("ok")
            return response, "ok"
        # 非 200 / 200 非图片 / fetch 返回 None：真失败（入负缓存）。
        # response 原样返回，调用方仍按状态码处理并出占位。
        _count("fetch_fail")
        set_last_reason("fetch_fail")
        record_poster_failure(host, "fetch_fail", status)
        return response, "fetch_fail"


# 海报负缓存：失败 key 60s 内直接占位不回源（坏图床/非图片每次
# 重进全链重抓是日志 45 次同 host 失败的主因）。成功图入正缓存时
# 同步清负缓存。条数有界，memguard 可裁。
_POSTER_NEG_CACHE: "OrderedDict[str, float]" = OrderedDict()
_POSTER_NEG_TTL = 20.0
_POSTER_NEG_MAX = 1024


def _poster_neg_get(key: str) -> bool:
    exp = _POSTER_NEG_CACHE.get(key)
    if exp is None:
        return False
    if time.monotonic() >= exp:
        _POSTER_NEG_CACHE.pop(key, None)
        return False
    _count("neg_hit")
    return True


def _poster_neg_put(key: str) -> None:
    _count("neg_put")
    _POSTER_NEG_CACHE[key] = time.monotonic() + _POSTER_NEG_TTL
    _POSTER_NEG_CACHE.move_to_end(key)
    while len(_POSTER_NEG_CACHE) > _POSTER_NEG_MAX:
        _POSTER_NEG_CACHE.popitem(last=False)


def trim_poster_caches(level: int = 1) -> dict:
    """memguard 回调：裁负缓存与成功图 LRU 的一半（可重建）。"""
    global _POSTER_OK_BYTES
    with _POSTER_OK_LOCK:
        neg = len(_POSTER_NEG_CACHE)
        _POSTER_NEG_CACHE.clear()
        dropped = 0
        target = len(_POSTER_OK_CACHE) // 2 if level >= 2 else \
            len(_POSTER_OK_CACHE) * 3 // 4
        while len(_POSTER_OK_CACHE) > target:
            _k, (_e, _c, _t) = _POSTER_OK_CACHE.popitem(last=False)
            _POSTER_OK_BYTES -= len(_c)
            dropped += 1
    return {"poster_neg": neg, "poster_ok_dropped": dropped}


_queues = weakref.WeakKeyDictionary()


def poster_queue() -> PosterQueue:
    loop = asyncio.get_running_loop()
    if loop not in _queues:
        _queues[loop] = PosterQueue()
    return _queues[loop]

# ---- 海报磁盘缓存（v1.2.7 重引入，与 v0.2.42 移除的旧实现不同）----
# 旧实现（7 天全量落盘 + 后台预热循环）被移除的原因：缓存可能长期 serving
# 陈旧/错误内容、后台预热把海报墙变慢。本实现针对性避开：
#   1) 只缓存成功抓到的真图（200 + 图片嗅探，失败/占位永不落盘）；
#   2) 每个文件自带 mtime TTL（默认 7 天，过期即删不回旧内容）；
#   3) 无任何后台预热循环——只在内存 LRU 未命中时读一次磁盘；
#   4) 容量有界（poster_disk_cache_mb，默认 512MB，0=关闭），超限删最旧；
#   5) 原子写（tmp + replace），断电不产生半截图。
# 重启后海报不再冷启动打图床（首屏 9–22 张并发出图床 403/429 的主因）。
_POSTER_DISK_DIR = Path(__file__).resolve().parent.parent / "state" / "poster_disk"
_POSTER_DISK_TTL = 7 * 24 * 3600.0
_POSTER_DISK_MAX_BYTES_DEFAULT = 512 * 1024 * 1024
# 磁盘写/清理都丢线程池；同 URL 并发写只允许一个（防止重复写盘）。
_poster_disk_writing: set[str] = set()
_poster_disk_lock = threading.Lock()
# 清理节流：每次触发清理之间至少隔 60s，避免首屏并发写连续触发全目录扫描
_poster_disk_gc_last = 0.0
# P1：磁盘占用增量记账。旧实现每次写入都 iterdir+stat 全目录，首屏
# 22 张海报并发出图会把整个缓存目录扫 22 遍。这里只在首次写入（或
# 预算/目录被外部改动）时做一次全量对账，之后按字节增量判断是否 GC。
_poster_disk_bytes = -1
_poster_disk_files = 0


def _poster_disk_enabled() -> bool:
    try:
        return int(cfgmod.config.read("poster_disk_cache_mb",
                               _POSTER_DISK_MAX_BYTES_DEFAULT
                               // (1024 * 1024)) or 0) > 0
    except (TypeError, ValueError, OverflowError):
        _log.debug("_poster_disk_enabled failed", exc_info=True)
        return False


def _poster_disk_max_bytes() -> int:
    try:
        mb = int(cfgmod.config.read("poster_disk_cache_mb",
                             _POSTER_DISK_MAX_BYTES_DEFAULT
                             // (1024 * 1024)) or 0)
        return max(0, min(4096, mb)) * 1024 * 1024
    except (TypeError, ValueError, OverflowError):
        _log.debug("_poster_disk_max_bytes failed", exc_info=True)
        return _POSTER_DISK_MAX_BYTES_DEFAULT


def _poster_disk_path(url: str) -> Path:
    """URL → 磁盘文件。sha256 命名避免路径注入/超长文件名；扩展名只影响
    部分图床 Content-Type 猜测，回包 media_type 由调用方给，不依赖后缀。"""
    return _POSTER_DISK_DIR / (hashlib.sha256(url.encode()).hexdigest() + ".img")


def _poster_disk_read(url: str):
    """磁盘命中返回 (content, ctype)；未命中/过期/损坏返回 None。
    过期与损坏文件顺手删除。ctype 从文件头嗅探（写入时校验过是图片）。"""
    if not _poster_disk_enabled():
        return None
    p = _poster_disk_path(url)
    try:
        st = p.stat()
    except OSError:
        return None
    if st.st_size > POSTER_MAX_BYTES:
        # 存量超限文件（上限引入前写入）：删掉不回，避免大图复活。
        try:
            p.unlink()
        except OSError:
            _log.debug("_poster_disk_read unlink oversize failed",
                       exc_info=True)
        return None
    if time.time() - st.st_mtime > _POSTER_DISK_TTL:
        try:
            p.unlink()
        except OSError:
            _log.debug("_poster_disk_read unlink failed", exc_info=True)
        return None
    try:
        content = p.read_bytes()
    except OSError:
        _log.debug("_poster_disk_read read failed", exc_info=True)
        return None
    ctype = _sniff_image(content[:12])
    if not ctype:
        # 半截/损坏文件：删掉，当作未命中
        try:
            p.unlink()
        except OSError:
            _log.debug("_poster_disk_read unlink corrupt failed", exc_info=True)
        return None
    return content, ctype


def _poster_disk_gc(force: bool = False) -> None:
    """容量/过期双维度清理：删过期文件；仍超限时按 mtime 删最旧。
    节流 60s（首屏并发写一批海报只触发一次全目录扫描）。"""
    global _poster_disk_gc_last, _poster_disk_bytes, _poster_disk_files
    now = time.monotonic()
    if not force and now - _poster_disk_gc_last < 60.0:
        return
    _poster_disk_gc_last = now
    try:
        _POSTER_DISK_DIR.mkdir(parents=True, exist_ok=True)
        entries = []
        total = 0
        for p in _POSTER_DISK_DIR.iterdir():
            try:
                st = p.stat()
                if p.is_file() and st.st_size > 0:
                    entries.append((st.st_mtime, st.st_size, p))
                    total += st.st_size
            except OSError:
                continue
        _poster_disk_bytes = total
        _poster_disk_files = len(entries)
        budget = _poster_disk_max_bytes()
        # 先删过期
        keep = []
        for mt, sz, p in entries:
            if time.time() - mt > _POSTER_DISK_TTL:
                try:
                    p.unlink()
                except OSError:
                    _log.debug("_poster_disk_gc unlink expired failed",
                               exc_info=True)
                    keep.append((mt, sz, p))
                else:
                    total -= sz
            else:
                keep.append((mt, sz, p))
        # 仍超限：按 mtime 从旧到新删
        if total > budget:
            keep.sort(key=lambda e: e[0])
            for mt, sz, p in keep:
                if total <= budget:
                    break
                try:
                    p.unlink()
                    total -= sz
                except OSError:
                    _log.debug("_poster_disk_gc unlink evict failed",
                               exc_info=True)
        _poster_disk_bytes = total
    except Exception:
        _log.debug("_poster_disk_gc failed", exc_info=True)


def _poster_disk_write(url: str, content: bytes) -> None:
    """异步落盘（线程池执行）。同一 URL 并发只写一次；写入后触发节流清理。"""
    if not _poster_disk_enabled() or not content \
            or len(content) > POSTER_MAX_BYTES:
        return
    with _poster_disk_lock:
        if url in _poster_disk_writing:
            return
        _poster_disk_writing.add(url)

    def _job():
        global _poster_disk_bytes, _poster_disk_files
        try:
            if _poster_disk_read(url) is not None:
                return  # 已有（并发或重启前写过）
            p = _poster_disk_path(url)
            p.parent.mkdir(parents=True, exist_ok=True)
            tmp = p.with_suffix(".tmp")
            tmp.write_bytes(content)
            tmp.replace(p)
            with _poster_disk_lock:
                _poster_disk_bytes = max(0, _poster_disk_bytes) + len(content)
                _poster_disk_files += 1
            # 仅当累计字节越过预算（或对账值未知）才触发全目录 GC。
            _budget = _poster_disk_max_bytes()
            if _poster_disk_bytes < 0 or _poster_disk_bytes > _budget:
                _poster_disk_gc()
        except Exception:
            _log.debug("_poster_disk_write failed", exc_info=True)
        finally:
            with _poster_disk_lock:
                _poster_disk_writing.discard(url)

    try:
        loop = asyncio.get_running_loop()
        loop.run_in_executor(None, _job)
    except RuntimeError:
        _job()


def reset_ok_cache() -> None:
    """清空成功图内存 LRU（测试/管理端用；字节计数一并归零）。"""
    global _POSTER_OK_BYTES
    with _POSTER_OK_LOCK:
        _POSTER_OK_CACHE.clear()
        _POSTER_NEG_CACHE.clear()
        _POSTER_OK_BYTES = 0
    for queue in list(_queues.values()):
        queue.failures.clear()


def _poster_ok_get(url: str):
    """命中返回 (内容, content-type)，未命中/过期返回 None。"""
    with _POSTER_OK_LOCK:
        ent = _POSTER_OK_CACHE.get(url)
        if ent is None:
            return None
        expires, content, ctype = ent
        if time.monotonic() >= expires:
            _poster_ok_drop(url)
            return None
        _POSTER_OK_CACHE.move_to_end(url)
    _count("ok_hit")
    return content, ctype


def _poster_ok_drop(url: str):
    global _POSTER_OK_BYTES
    with _POSTER_OK_LOCK:
        ent = _POSTER_OK_CACHE.pop(url, None)
        if ent is not None:
            _POSTER_OK_BYTES -= len(ent[1])


def _poster_ok_put(url: str, content: bytes, ctype: str):
    """只缓存成功图：调用方保证 200 且为图片、内容非空。超限时从最久未用
    起淘汰；单张超 POSTER_MAX_BYTES 直接拒绝入缓存。"""
    global _POSTER_OK_BYTES
    if not content or len(content) > POSTER_MAX_BYTES:
        return
    with _POSTER_OK_LOCK:
        _poster_ok_drop(url)
        _POSTER_NEG_CACHE.pop(url, None)
        _POSTER_OK_CACHE[url] = (time.monotonic() + _POSTER_OK_TTL,
                                 content, ctype)
        _POSTER_OK_BYTES += len(content)
        budget = cfgmod.cache_budget_bytes("poster_cache_mb")
        while (_POSTER_OK_CACHE
               and (len(_POSTER_OK_CACHE) > _POSTER_OK_MAX_ITEMS
                    or _POSTER_OK_BYTES > budget)):
            _old_url, (_e, _c, _t) = _POSTER_OK_CACHE.popitem(last=False)
            _POSTER_OK_BYTES -= len(_c)


def _sniff_image(head: bytes) -> str:
    if head.startswith(b"RIFF") and head[8:12] == b"WEBP":
        return "image/webp"
    if head[:8] == bytes((0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A)):
        return "image/png"
    if head[:3] == bytes((0xFF, 0xD8, 0xFF)):
        return "image/jpeg"
    if head[:6] in (b"GIF87a", b"GIF89a"):
        return "image/gif"
    if head[4:12] in (b"ftypavif", b"ftypavis", b"ftypheic",
                      b"ftypheix", b"ftypmif1"):
        return "image/avif"
    if head[:2] == b"BM":
        return "image/bmp"
    if head[:4] == b"\x00\x00\x01\x00":
        return "image/x-icon"
    if head[:4] in (b"II*\x00", b"MM\x00*"):
        return "image/tiff"
    return ""


# ---- 直播台标有界预热（修「台标整墙取图占位」）----
# 此前台标与影视海报共用取图链路但无人预热：冷启动打开直播库，
# 首屏几十张台标同时现抓同一图床，排队/熔断/超时整墙占位。
# 订阅刷新后由 zhibo 把首屏台标地址交到这里后台预热进同一套
# 正缓存（内存 LRU + 磁盘，键与 serve 一致），打开首屏直接命中。
# 纪律（防图床压力/抢播放）：只预热首屏上限内、全局 4 并发、
# 单 host 2 并发、单张 3s/整轮 25s 截止、单 host 连败 3 次本轮
# 跳过其余；同 key 单飞（并发预热不重复抓）；已缓存/负缓存中
# 的不抓；失败不入负缓存、不动占位计数器（queue/circuit/
# fetch_fail/neg_*），serve 侧仍可正常重试。不拼第三方图床兜底。
LOGO_PREWARM_LIMIT = 96
_LOGO_PREWARM_CONCURRENCY = 4
_LOGO_PREWARM_HOST_LIMIT = 2
_LOGO_PREWARM_TIMEOUT_S = 3.0
_LOGO_PREWARM_DEADLINE_S = 25.0
_LOGO_PREWARM_MAX_BYTES = 2 * 1024 * 1024
_LOGO_PREWARM_HOST_FAIL_LIMIT = 3

_prewarm_lock = threading.Lock()
_prewarm_inflight: set[str] = set()   # 正在预热的缓存键（单飞）
_prewarm_running = False
_prewarm_pending: list[str] | None = None
_prewarm_thread: threading.Thread | None = None


def _prewarm_key(url: str, extra: dict) -> str:
    """缓存键与 app._serve_online_poster 一致：无额外头用干净地址，
    带 @Referer= 等后缀头用 headers: 哈希键，预热才命中 serve。"""
    if not extra:
        return url
    payload = json.dumps([url, extra], sort_keys=True).encode()
    return "headers:" + hashlib.sha256(payload).hexdigest()


def _prewarm_items(urls, limit: int) -> list[tuple[str, str, dict]]:
    """台标地址 -> [(缓存键, 干净地址, 额外头)]，去重限量。

    防御性归一（zhibo 已归一，这里兜直调方）：// 补 https、
    大写 scheme 归一；非 http/https 跳过（相对路径/data: 抓不了）。
    """
    items: list[tuple[str, str, dict]] = []
    seen: set[str] = set()
    for raw in urls or []:
        s = str(raw or "").strip()
        if s.startswith("//"):
            s = "https:" + s
        m = re.match(r"(https?)://", s, re.I)
        if not m:
            continue
        s = m.group(1).lower() + "://" + s[m.end():]
        clean, extra = _split_poster_suffix(s)
        key = _prewarm_key(clean, extra)
        if key in seen:
            continue
        seen.add(key)
        items.append((key, clean, extra))
        if len(items) >= max(0, int(limit)):
            break
    return items


def _poster_ok_peek(url: str) -> bool:
    """正缓存是否命中（不计数、不动 LRU 序，预热判重用）。"""
    with _POSTER_OK_LOCK:
        ent = _POSTER_OK_CACHE.get(url)
        return ent is not None and time.monotonic() < ent[0]


def _poster_neg_peek(url: str) -> bool:
    """负缓存是否未过期（不计数，预热跳过已知坏图用）。"""
    exp = _POSTER_NEG_CACHE.get(url)
    return exp is not None and time.monotonic() < exp


def _prewarm_fetch(client, url: str, extra: dict):
    """同步抓一张台标 -> (content, ctype) | None。

    与 serve 同口径校验：200 + 非空 + 图片（ctype image/* 或
    嗅探命中，SVG 台标靠 ctype 放行）；超 2MB 放弃。client 为
    netutil 同步客户端（尊重资源站代理配置），整轮共用一个。
    """
    headers = {**_poster_fetch_headers(url), **extra}
    if hasattr(client, "stream"):
        with client.stream("GET", url, headers=headers,
                           timeout=_LOGO_PREWARM_TIMEOUT_S) as resp:
            if resp.status_code != 200:
                return None
            chunks, total = [], 0
            for chunk in resp.iter_bytes(65536):
                total += len(chunk)
                if total > _LOGO_PREWARM_MAX_BYTES:
                    return None
                chunks.append(chunk)
            content = b"".join(chunks)
            ctype = (resp.headers.get("content-type") or "").lower()
    else:
        # netutil 自适应同步客户端（auto 代理模式）只有 get/post，
        # 无 stream：整包读回后按同一上限校验。
        resp = client.get(url, headers=headers,
                          timeout=_LOGO_PREWARM_TIMEOUT_S)
        if resp.status_code != 200 or \
                len(resp.content or b"") > _LOGO_PREWARM_MAX_BYTES:
            return None
        content = resp.content
        ctype = (resp.headers.get("content-type") or "").lower()
    if not content:
        return None
    if not ctype.startswith("image/"):
        ctype = _sniff_image(content[:12])
        if not ctype:
            return None
    return content, ctype


def prewarm_posters(urls, *, limit: int = LOGO_PREWARM_LIMIT,
                    fetcher=None) -> dict:
    """同步预热一批台标进正缓存，返回计数 dict（不抛错）。

    fetcher(url, headers) -> (content, ctype) | None 供单测注入；
    缺省走 netutil 同步客户端。计数：requested/fetched/cached/
    failed/skipped（已在预热/负缓存/超截止/坏 host 跳过合计）。
    全程不动 _POSTER_COUNTERS、失败不入负缓存。
    """
    from concurrent.futures import ThreadPoolExecutor

    items = _prewarm_items(urls, limit)
    stats = {"requested": len(items), "fetched": 0, "cached": 0,
             "failed": 0, "skipped": 0}
    if not items:
        return stats
    with _prewarm_lock:
        claimed = [it for it in items if it[0] not in _prewarm_inflight]
        _prewarm_inflight.update(it[0] for it in claimed)
    stats["skipped"] += len(items) - len(claimed)
    if not claimed:
        return stats
    deadline = time.monotonic() + _LOGO_PREWARM_DEADLINE_S
    host_sems: dict[str, threading.Semaphore] = {}
    host_fails: dict[str, int] = {}
    host_lock = threading.Lock()
    client = None
    if fetcher is None:
        try:
            import netutil
            client = netutil.sync_client(
                timeout=_LOGO_PREWARM_TIMEOUT_S)
        except (OSError, ValueError, RuntimeError):  # 建客户端失败整轮放弃
            _log.debug("logo prewarm client failed", exc_info=True)
            with _prewarm_lock:
                _prewarm_inflight.difference_update(
                    it[0] for it in claimed)
            stats["failed"] += len(claimed)
            return stats

    def _one(item) -> str:
        key, url, extra = item
        if _poster_ok_peek(key):
            return "cached"
        disk = _poster_disk_read(key)
        if disk is not None:
            _poster_ok_put(key, *disk)
            return "cached"
        if _poster_neg_peek(key):
            return "skipped"
        # SSRF 私网拦截（第 10 项）：台标地址来自直播订阅，同样
        # 不许回源内网；白名单开关见 netutil。命中按 skipped 计，
        # 不记 host 失败（不是图床故障）。
        try:
            import netutil as _nu
            _nu.validate_public_http_url(url)
        except ValueError:
            _log.debug("logo prewarm blocked private url host=%s",
                       urllib.parse.urlsplit(url).hostname)
            return "skipped"
        host = urllib.parse.urlsplit(url).hostname or ""
        with host_lock:
            if host_fails.get(host, 0) >= _LOGO_PREWARM_HOST_FAIL_LIMIT:
                return "skipped"
            sem = host_sems.setdefault(
                host, threading.Semaphore(_LOGO_PREWARM_HOST_LIMIT))
        remain = deadline - time.monotonic()
        if remain <= 0 or not sem.acquire(timeout=remain):
            return "skipped"
        try:
            # 等 host 名额期间可能已被 serve/上一轮填好或 host 已坏。
            if _poster_ok_peek(key):
                return "cached"
            with host_lock:
                if host_fails.get(host, 0) >= \
                        _LOGO_PREWARM_HOST_FAIL_LIMIT:
                    return "skipped"
            if time.monotonic() >= deadline:
                return "skipped"
            if fetcher is not None:
                got = fetcher(url, {**_poster_fetch_headers(url),
                                    **extra})
            else:
                got = _prewarm_fetch(client, url, extra)
        except Exception:  # noqa: BLE001 - 单张失败不拖整轮
            _log.debug("logo prewarm fetch failed host=%s", host,
                       exc_info=True)
            got = None
        finally:
            sem.release()
        if not got or not got[0] or len(got[0]) > POSTER_MAX_BYTES:
            with host_lock:
                host_fails[host] = host_fails.get(host, 0) + 1
            return "failed"
        content, ctype = got
        _poster_ok_put(key, content, ctype)
        # 磁盘读靠嗅探判型，SVG 等嗅探不出的只留内存，免得写了
        # 又被 _poster_disk_read 当损坏删掉来回 churn。
        if _sniff_image(content[:12]):
            _poster_disk_write(key, content)
        return "fetched"

    try:
        with ThreadPoolExecutor(
                max_workers=_LOGO_PREWARM_CONCURRENCY,
                thread_name_prefix="logo-prewarm") as pool:
            for outcome in pool.map(_one, claimed):
                stats[outcome] += 1
    finally:
        with _prewarm_lock:
            _prewarm_inflight.difference_update(it[0] for it in claimed)
        if client is not None:
            try:
                client.close()
            except Exception:  # noqa: BLE001
                _log.debug("logo prewarm client close failed",
                           exc_info=True)
    if stats["fetched"] or stats["failed"]:
        _log.info("台标预热 requested=%d fetched=%d cached=%d "
                  "failed=%d skipped=%d", stats["requested"],
                  stats["fetched"], stats["cached"], stats["failed"],
                  stats["skipped"])
    return stats


def schedule_logo_prewarm(urls, *, fetcher=None) -> bool:
    """后台单飞预热：已在跑时合并待预热清单（新首屏优先），
    返回是否新起了线程。刷新路径调用，不阻塞刷新结果。"""
    global _prewarm_running, _prewarm_pending, _prewarm_thread
    wanted = [str(u or "").strip() for u in urls or []
              if str(u or "").strip()][:LOGO_PREWARM_LIMIT]
    if not wanted:
        return False
    with _prewarm_lock:
        if _prewarm_running:
            merged = wanted + [u for u in (_prewarm_pending or [])
                               if u not in wanted]
            _prewarm_pending = merged[:LOGO_PREWARM_LIMIT]
            return False
        _prewarm_running = True
    thread = threading.Thread(
        target=_prewarm_worker, args=(wanted, fetcher),
        name="logo-prewarm", daemon=True)
    with _prewarm_lock:
        _prewarm_thread = thread
    try:
        thread.start()
    except RuntimeError:
        _log.debug("logo prewarm thread start failed", exc_info=True)
        with _prewarm_lock:
            _prewarm_running = False
            _prewarm_thread = None
        return False
    return True


def _prewarm_worker(urls, fetcher) -> None:
    global _prewarm_running, _prewarm_pending
    current = urls
    while True:
        try:
            prewarm_posters(current, fetcher=fetcher)
        except Exception:  # noqa: BLE001 - 预热失败不影响主链路
            _log.debug("logo prewarm worker failed", exc_info=True)
        with _prewarm_lock:
            if _prewarm_pending:
                current, _prewarm_pending = _prewarm_pending, None
                continue
            _prewarm_running = False
            return


def wait_logo_prewarm(timeout: float = 30.0) -> bool:
    """等当前预热线程收尾（单测/诊断用），超时返回 False。"""
    with _prewarm_lock:
        thread = _prewarm_thread
    if thread is None:
        return True
    thread.join(timeout)
    return not thread.is_alive()
