"""海报服务（阶段 3 从 app.py 拆出）。"""
from __future__ import annotations

import asyncio
import hashlib
import os
import re
import time
import urllib.parse

from fastapi import Request
from fastapi.responses import Response

import netutil as _netutil
import poster_placeholder
from fnlog import get_logger
from poster_proxy import (POSTER_MAX_BYTES, _POSTER_NETWORK_ERRORS,
                          _POSTER_PER_TRY_TIMEOUT_S,
                          _decode_poster_tok, _poster_disk_read,
                          _poster_disk_write, _poster_fallback,
                          _poster_fetch_headers, _poster_ok_get,
                          _poster_ok_put, _sniff_image, _split_poster_suffix,
                          poster_queue)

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



_managed_task = _AppProxy("_managed_task")
_POSTER_DEADLINE_S = _AppProxy("_POSTER_DEADLINE_S")
adfilter_mod = _AppProxy("adfilter_mod")
ext_get_retry = _AppProxy("ext_get_retry")
import httpx
import json
netutil = _AppProxy("netutil")
poster_client = _AppProxy("poster_client")

async def _poster_upstream_get(request: Request, url: str,
                               extra_headers: dict | None = None):
    """带重试抓一张上游海报；返回 httpx 响应，网络失败返回 None。

    extra_headers：海报地址 @ 后缀里解析出的请求头（如部分源规则的
    @Referer=），优先于默认头；403 重试时若已带显式 Referer，不再用
    图床自身 origin 覆盖。

    单张海报失败时总 GET 不超过 4 次（主路 1 + 网络异常 netutil 1 +
    403 Referer 1 + 429/5xx 1；429/5xx 重试前等约 0.8 秒），且全部
    重试都在 4s 总预算内（单次超时 3s，见 _poster_get_retry）：
    主路只取 1 次（tries=1）；主客户端网络异常时，按上游 _poster_fetch
    （v1.0.0）的做法经 netutil.async_client 再取一次（按代理
    模式直连/走代理/自动切代理；未配置代理时也相当于一条全新直连）；
    若返回 403（图床防盗链），再带图床自身 origin 作 Referer 重试一次——
    多数防盗链只认同源 Referer，这是真正有用的那次，保留；若返回 429 或
    5xx（瞬时限流/图床抖动），等约 0.8 秒再取一次。预算耗尽即停，
    不再发起新尝试，直接出占位图。
    地址格式、JPEG 占位、纯透传均不动。
    """
    # 先拆 @Referer=/@headers= 后缀再抓图：此前只在 _serve_online_poster 里拆，
    # 这里直接拿带后缀的地址去 GET，资源站海报（带防盗链 Referer）必然 4xx，
    # 网页端整墙海报全变占位图。后缀头与默认头合并，显式头优先。
    url, _suffix_headers = _split_poster_suffix(url)
    if _suffix_headers:
        extra_headers = {**_suffix_headers, **(extra_headers or {})}
    host = urllib.parse.urlsplit(url).netloc.lower()
    # 部分图床（wsyzy 等）防盗链只认播放站 Referer，直抓/origin Referer 均
    # 403，但提供 CDN 镜像域。命中镜像表（adfilter.mirror_poster_url）时直接
    # 改抓镜像地址——比 403 重试链路更早、更省；其余图床行为不变。
    try:
        _mirrored = adfilter_mod.mirror_poster_url(url)
        if _mirrored != url:
            _log.debug("poster mirror %s -> %s", host, _mirrored)
            url = _mirrored
            host = urllib.parse.urlsplit(url).netloc.lower()
    except Exception:  # noqa: BLE001
        _log.debug("poster mirror failed", exc_info=True)
    # SSRF 私网拦截（第 10 项）：海报 token 未签名，任意内网地址
    # 都可构造；回源前按单脚本导入口径校验（fake-ip 放行、局域网
    # 自建源走白名单开关，见 netutil）。命中不进队列/不记熔断，
    # 按真失败出占位并入负缓存。镜像改写后的地址同样校验。
    try:
        await _netutil.validate_public_http_url_async(url, timeout=0.8)
    except _netutil.BlockedUrlError:
        _log.warning("海报地址命中私网拦截 host=%s",
                     urllib.parse.urlsplit(url).hostname)
        import poster_proxy as _pp_blocked
        _pp_blocked.set_last_reason("fetch_fail")
        return None
    _deadline = asyncio.get_running_loop().time() + _POSTER_DEADLINE_S
    return await poster_queue().upstream(
        urllib.parse.urlsplit(url).hostname or "",
        lambda: _AppProxy("_poster_get_retry")(request, url, host, extra_headers,
                                  deadline=_deadline))


async def _poster_get_retry(request, url, host, extra_headers,
                            deadline: float | None = None):
    """单张海报抓取+重试链：总预算 4s、单次超时 3s，含重试全在预算内。

    deadline 用 loop.time() 绝对戳传给 ext_get_retry（其内部每次尝试
    超时取 min(timeout, 剩余)）；netutil 回退的客户端超时同样取
    min(3s, 剩余)；429/5xx 的 0.8s 等待也计入预算，剩余不够就不再
    重试。PosterQueue.upstream 另有排队+抓取总墙钟 4s 的外层封顶，
    兜住 netutil 自适应客户端内部的二次尝试等预算外耗时。
    """
    loop = asyncio.get_running_loop()
    if deadline is None:
        deadline = loop.time() + _POSTER_DEADLINE_S
    # 海报走专用连接池，不与播放/预热/建库抢 ext 连接；request 为空
    # （单测直调）时传 None，ext_get_retry 回退 ext 池。
    _pclient = poster_client(request) if request is not None else None

    def _remain() -> float:
        return deadline - loop.time()

    headers = {**_poster_fetch_headers(url), **(extra_headers or {})}
    try:
        r = await ext_get_retry(request, url, headers=headers, tries=1,
                                timeout=_POSTER_PER_TRY_TIMEOUT_S,
                                deadline=deadline, client=_pclient)
    except _POSTER_NETWORK_ERRORS as _exc:
        if _remain() <= 0:
            return None
        # 无代理时 netutil 新建 client 与主路同为直连，收益近零却
        # 翻倍连接（日志 137 次）；仅配了代理或池/协议错误才重试。
        try:
            _has_proxy = bool(netutil.source_proxy())
        except (AttributeError, RuntimeError, ValueError):
            _has_proxy = False
        if not _has_proxy and not isinstance(
                _exc, (httpx.PoolTimeout, httpx.RemoteProtocolError)):
            return None
        _log.info("poster netutil retry host=%s", host)
        try:
            async with netutil.async_client(
                    timeout=min(_POSTER_PER_TRY_TIMEOUT_S, _remain())) as cli:
                r = await cli.get(url, headers=headers)
        except Exception:  # noqa: BLE001
            _log.debug("_poster_upstream_get failed", exc_info=True)
            return None
    except Exception:  # noqa: BLE001
        _log.debug("_poster_upstream_get failed", exc_info=True)
        return None
    if r is not None and r.status_code == 403 and _remain() > 0:
        scheme = urllib.parse.urlsplit(url).scheme or "https"
        headers = {**_poster_fetch_headers(url), **(extra_headers or {})}
        if "Referer" not in (extra_headers or {}):
            headers["Referer"] = f"{scheme}://{host}/"
        try:
            r = await ext_get_retry(request, url, headers=headers, tries=1,
                                    timeout=_POSTER_PER_TRY_TIMEOUT_S,
                                    deadline=deadline, client=_pclient)
        except asyncio.TimeoutError:
            _log.debug("poster 403 retry deadline exceeded host=%s", host)
            return r
        except Exception:  # noqa: BLE001
            _log.debug("_poster_upstream_get failed", exc_info=True)
            return None
    if (r is not None and r.status_code in (429, 500, 502, 503, 504)
            and _remain() > 0):
        # 瞬时 429/5xx：等约 0.8 秒再取一次（等待计入总预算，剩余
        # 不足 0.8s 就只等剩余的一半、给重试留一点时间）；每个状态
        # 类别最多重试一次。重试本身又网络失败/超预算时保留第一次的
        # 响应，调用方仍按失败处理（出占位图）。ext_get_retry 只会抛
        # httpx 传输/超时异常与 deadline 的 TimeoutError，不用宽捕获。
        await asyncio.sleep(min(0.8, _remain() / 2))
        try:
            r = await ext_get_retry(request, url,
                                    headers={**_poster_fetch_headers(url),
                                             **(extra_headers or {})},
                                    tries=1,
                                    timeout=_POSTER_PER_TRY_TIMEOUT_S,
                                    deadline=deadline, client=_pclient)
        except (_POSTER_NETWORK_ERRORS, asyncio.TimeoutError):
            _log.debug("_poster_upstream_get failed", exc_info=True)
            pass
    return r


async def _load_poster_image(request, url, extra, key):
    """返回 ((content, ctype)|None, reason)。

    reason 分级（⑤）：ok / queue / circuit 为瞬时占位（不入负缓存），
    fetch_fail 为真失败（入 60s 负缓存）。原因由 PosterQueue 经
    poster_proxy 的 ContextVar 带回；_poster_upstream_get 被替换
    （单测 patch）未写原因时默认 fetch_fail，与旧行为一致。"""
    import poster_proxy as _pp_reason
    # 字面私网地址连磁盘缓存也不回（上限/拦截引入前的存量缓存
    # 不得复活内网图）；域名型地址的 DNS 层判定在回源前做。
    if _netutil.url_blocked_literal(url):
        _log.warning("海报地址命中私网拦截 host=%s",
                     urllib.parse.urlsplit(url).hostname)
        return None, "fetch_fail"
    disk = await asyncio.to_thread(_poster_disk_read, key)
    if disk is not None:
        _poster_ok_put(key, *disk)
        return disk, "ok"
    _pp_reason.set_last_reason("fetch_fail")
    response = await _AppProxy("_poster_upstream_get")(request, url, extra)
    reason = _pp_reason.last_reason()
    if response is None:
        return None, reason
    host = urllib.parse.urlsplit(url).hostname
    if response.status_code != 200 or not response.content:
        _log.warning("海报抓取失败 host=%s status=%s", host, response.status_code)
        return None, "fetch_fail"
    # 重定向终址复核：上游 302 到字面私网时请求虽已发出，内容
    # 不回传/不入缓存（逐跳拦截需 ext_get_retry 配合，见报告）。
    try:
        _final = str(getattr(response, "url", "") or "")
    except RuntimeError:
        _final = ""  # mock/未绑定 request 的响应无终址可查
    if _final.startswith(("http://", "https://")) and \
            _netutil.url_blocked_literal(_final):
        _log.warning("海报重定向终址命中私网拦截 host=%s",
                     urllib.parse.urlsplit(_final).hostname)
        return None, "fetch_fail"
    # 单图大小上限（第 10 项）：声明长度或实际内容超限都拒绝，
    # 不入内存/磁盘缓存。ext_get_retry 整包读回，流式截断需其
    # 配合（见报告集成点）；此处至少封住缓存与回传。
    _declared = str(response.headers.get("content-length") or "")
    if (_declared.isdigit() and int(_declared) > POSTER_MAX_BYTES) \
            or len(response.content) > POSTER_MAX_BYTES:
        _log.warning("海报超过单图上限 host=%s bytes=%s",
                     host, len(response.content))
        return None, "fetch_fail"
    ctype = (response.headers.get("content-type") or "").lower()
    if not ctype.startswith("image/"):
        ctype = _sniff_image(response.content[:12])
        if not ctype:
            _log.warning("海报抓取失败 host=%s：非图片内容", host)
            return None, "fetch_fail"
    _poster_ok_put(key, response.content, ctype)
    _poster_disk_write(key, response.content)
    return (response.content, ctype), "ok"


_POSTER_REFILLING: set = set()
_PLACEHOLDER_SEM = asyncio.Semaphore(2)


async def _poster_refill(request, url, extra, key,
                         main_key=None) -> None:
    """排队占位后台回填：同 host 冷缓存首屏 22 张只有前 4 张能回源，
    其余排队超时出占位且不回填，重进每轮只补几张（.db 库 991/1000
    海报同 host 时整墙占位）。后台错峰重试入正/磁盘缓存，下次进墙
    直接命中；单 key 单飞，最多 3 轮。熔断（circuit）冷却 15s，
    重试间隔须盖过冷却（17s），否则 3 轮全打在熔断期内白费。候选图成功
    同时回填主 key，下次不先试已坏主图。"""
    delay = 2.0
    try:
        for attempt in range(3):
            await asyncio.sleep(delay + attempt * 3.0
                                + (hash(key) % 100) / 50.0)
            hit = _poster_ok_get(key)
            if hit is not None:
                if main_key and main_key != key:
                    _poster_ok_put(main_key, *hit)
                return
            hit, reason = await poster_queue().load(
                key,
                lambda: _load_poster_image(request, url, extra, key),
                _managed_task)
            if hit is not None:
                if main_key and main_key != key:
                    _poster_ok_put(main_key, *hit)
                return
            if reason not in ("queue", "circuit"):
                return
            delay = 17.0 if reason == "circuit" else 2.0
    except (OSError, RuntimeError, ValueError, TypeError, KeyError):
        _log.debug("poster refill failed", exc_info=True)
    finally:
        _POSTER_REFILLING.discard(key)


def _schedule_poster_refill(request, url, extra, key,
                            main_key=None) -> None:
    if key in _POSTER_REFILLING or len(_POSTER_REFILLING) >= 64:
        return
    _POSTER_REFILLING.add(key)
    _managed_task(_poster_refill(request, url, extra, key, main_key),
                  name="poster-refill")


async def _serve_online_poster(tok_path: str, request: Request) -> Response:
    tok_path = tok_path.lstrip("/")
    marker = "online/"
    if marker in tok_path:
        tok_path = tok_path.split(marker, 1)[1]
    # 兼容已发出的 v2 sys/img 地址：解码前剥掉 v2/ 前缀，旧版无前缀地址同样兼容。
    if tok_path.startswith("v2/"):
        tok_path = tok_path[len("v2/"):]
    try:
        u, pan_label, health_grade, poster_cands = _decode_poster_tok(tok_path)
    except Exception:
        _log.debug("_serve_online_poster failed", exc_info=True)
        return _poster_fallback()
    _qp = getattr(request, "query_params", None)
    want_landscape = bool(_qp) and _qp.get("crop", "") in (
        "16x9", "1", "landscape")
    if poster_placeholder.is_placeholder_ref(u):
        # 本地占位海报（.db 无海报条目）：服务端现生成，不回源。
        # token 未签名，任意 title 可批量构造：渲染限并发 2，
        # 忙时回通用占位（不缓存到该 title），防 CPU/cache churn。
        spec = poster_placeholder.parse_placeholder_ref(u) or {}
        if _PLACEHOLDER_SEM.locked():
            content, ctype = await asyncio.to_thread(
                poster_placeholder.render_placeholder,
                "本地库", "", "", want_landscape)
        else:
            async with _PLACEHOLDER_SEM:
                content, ctype = await asyncio.to_thread(
                    poster_placeholder.render_placeholder,
                    spec.get("title", "本地库"),
                    spec.get("category", ""),
                    spec.get("year", ""), want_landscape)
        return Response(
            content=content, status_code=200, media_type=ctype,
            headers={"Cache-Control": "max-age=86400",
                     "Access-Control-Allow-Origin": "*"})
    if not u.startswith("http"):
        return _poster_fallback()
    u, _poster_extra = _split_poster_suffix(u)
    # 字面私网主图直接占位，连内存/磁盘正缓存都不查（存量缓存
    # 不复活）；域名型地址在回源前做 DNS 层判定。
    if _netutil.url_blocked_literal(u):
        _log.warning("海报地址命中私网拦截 host=%s",
                     urllib.parse.urlsplit(u).hostname)
        return _poster_fallback()
    want_badge = bool(pan_label) or health_grade is not None
    # 横幅裁切（播放历史 backdrop，?crop=16x9）：中心裁成 16:9，GIF 不动，
    # 失败回退原图。移植上游 beta.4（B15）；无 Pillow 时 available() 为
    # False，不裁切、原图直出。
    key = u
    if _poster_extra:
        payload = json.dumps([u, _poster_extra], sort_keys=True).encode()
        key = "headers:" + hashlib.sha256(payload).hexdigest()

    def _resp(content, ctype):
        return Response(content=content, status_code=200,
                        media_type=ctype or "image/jpeg",
                        headers={"Cache-Control": "max-age=86400",
                                 "Access-Control-Allow-Origin": "*"})

    # 角标/裁切合成结果入缓存（与原图同一内存 LRU + 磁盘缓存）：键含
    # 原图键、网盘名、健康等级、裁切标记，参数变了自然换键。命中直接
    # 出图，不再每次重新合成（posterbadge 内部小缓存之外再加一层，
    # 重启后磁盘命中也不用重合成）。合成失败不入缓存，避免把回退
    # 原图钉死在 variant 键上。
    variant_key = None
    if want_badge or want_landscape:
        payload = json.dumps([key, pan_label, health_grade,
                              bool(want_landscape)],
                             ensure_ascii=False).encode()
        variant_key = "variant:" + hashlib.sha256(payload).hexdigest()
        hit = _poster_ok_get(variant_key)
        if hit is not None:
            return _resp(*hit)
    hit = _poster_ok_get(key)
    if hit is None and variant_key is not None:
        disk = await asyncio.to_thread(_poster_disk_read, variant_key)
        if disk is not None:
            _poster_ok_put(variant_key, *disk)
            return _resp(*disk)
    if hit is None:
        import poster_proxy as _pp_neg
        # 多候选依次试：主图负缓存/抓取失败不直接占位，试同名
        # 他源图/台标兜底候选，任一成功即出图并回填主 key 缓存。
        for cand_url in [u] + [c for c in poster_cands if c != u]:
            if cand_url == u:
                cand_clean, cand_extra = u, _poster_extra
            else:
                cand_clean, cand_extra = _split_poster_suffix(cand_url)
            if not cand_clean.startswith("http"):
                continue
            if _netutil.url_blocked_literal(cand_clean):
                continue  # 私网候选跳过，继续试下一候选图
            cand_key = cand_clean
            if cand_extra:
                _payload = json.dumps([cand_clean, cand_extra],
                                      sort_keys=True).encode()
                cand_key = "headers:" + hashlib.sha256(_payload).hexdigest()
            hit = _poster_ok_get(cand_key)
            if hit is not None:
                break
            if _pp_neg._poster_neg_get(cand_key):
                continue
            hit, _reason = await poster_queue().load(
                cand_key,
                lambda cu=cand_clean, ce=cand_extra, ck=cand_key:
                    _load_poster_image(request, cu, ce, ck),
                _managed_task)
            if hit is None and _reason not in _pp_neg.POSTER_TRANSIENT_REASONS:
                _pp_neg._poster_neg_put(cand_key)
            if hit is None and _reason in _pp_neg.POSTER_TRANSIENT_REASONS:
                _schedule_poster_refill(request, cand_clean, cand_extra,
                                        cand_key, main_key=key)
            if hit is not None:
                if cand_key != key:
                    _poster_ok_put(key, *hit)
                break
    if hit is None:
        return _poster_fallback()
    content, ctype = hit

    # 在海报上烧角标（网盘资源 / 源健康点）。GIF 不动，合成失败回退原图。
    out_bytes, out_type = content, (ctype or "image/jpeg")
    badge_ok = not want_badge
    if want_badge and "gif" not in out_type:
        try:
            import posterbadge
            if posterbadge.available():
                badged = await asyncio.to_thread(
                    posterbadge.badge, content, pan_label, health_grade)
                if badged:
                    out_bytes, out_type = badged, "image/jpeg"
                    badge_ok = True
        except Exception:  # noqa: BLE001
            _log.debug("_serve_online_poster failed", exc_info=True)
            pass
    crop_ok = not want_landscape
    if want_landscape and "gif" not in out_type:
        try:
            import posterbadge
            if posterbadge.available():
                cropped = await asyncio.to_thread(
                    posterbadge.landscape, out_bytes)
                if cropped:
                    out_bytes, out_type = cropped, "image/jpeg"
                    crop_ok = True
        except Exception:  # noqa: BLE001
            _log.debug("_serve_online_poster failed", exc_info=True)
            pass
    if (variant_key is not None and badge_ok and crop_ok
            and "gif" not in (ctype or "")):
        _poster_ok_put(variant_key, out_bytes, out_type)
        _poster_disk_write(variant_key, out_bytes)
    return _resp(out_bytes, out_type)
