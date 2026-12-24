"""探活/复活（阶段 3 从 hls_race.py 拆出）。

起播阶段耗时、首分片标记、候选探活、首分片验活、找可播线、死线复活，
及分片 tee 流式转发原语。
"""
from __future__ import annotations

import asyncio
import re
import time
import urllib.parse

from fastapi import Request

import httpx
import segprefetch
from playlist_cache import (_PLAYLIST_CACHE, _playlist_cache_drop,
                            _playlist_ttl_for)
import sourcehealth
from fnlog import get_logger
from line_state import (_PROBE_MAX_CANDIDATES, _PROBE_RANGE, _line_is_bad,
                        _ordered_candidates, _remember_ep_bitrate,
                        _remember_speed)
from playlist_cache import _NOT_HLS

_EXTINF_RE = re.compile(r"#EXTINF:([\d.]+)")

_log = get_logger("app")


def _now() -> float:
    """缓存 TTL 统一用单调钟：墙钟可能被 NTP 回拨，单调钟不受影响。

    只用于本模块的缓存时间戳/TTL 比较；计时（耗时统计）与墙钟语义
    （placeholder 段号）仍用 time.time()，口径不变。"""
    return time.monotonic()


# ---- 修 bug「起播无阶段耗时无法验收」----
# 每条 main/preset/首分片 seg 都打一条 play_stage info（不采样）：
# placeholder 标记 + resolve/抓清单/验活/首字节分段毫秒。阶段耗时
# 累计在 request.state._play_stages（竞速多候选的 resolve 也计入，
# 那是起播真实成本）；access log 侧 main/seg 同样不采样（app.py）。
def _set_state(request, **kw) -> None:
    try:
        for k, v in kw.items():
            setattr(request.state, k, v)
    except (AttributeError, TypeError):
        _log.debug("_set_state failed", exc_info=True)


def _get_state(request, name: str, default=None):
    try:
        return getattr(request.state, name, default)
    except (AttributeError, TypeError):
        return default


def _stage_mark(request, stage: str, ms: float) -> None:
    try:
        state = getattr(request, "state", None)
        if state is None:
            return
        stages = getattr(state, "_play_stages", None)
        if stages is None:
            stages = state._play_stages = {}
        stages[stage] = stages.get(stage, 0.0) + max(0.0, float(ms))
        stages[stage + "_n"] = stages.get(stage + "_n", 0) + 1
    except (AttributeError, TypeError, ValueError):
        _log.debug("_stage_mark failed", exc_info=True)


def _stage_snapshot(request) -> dict:
    try:
        return dict(getattr(getattr(request, "state", None),
                            "_play_stages", {}) or {})
    except (AttributeError, TypeError, ValueError):
        return {}


def _log_play_stage(kind: str, mg: str, picked, request, *,
                    placeholder: bool, total_ms: float,
                    first_byte_ms: float | None = None,
                    outcome: str = "") -> None:
    st = _stage_snapshot(request)
    def _ms(name):
        return int(st[name]) if name in st else -1
    _log.info(
        "play_stage kind=%s mg=%s line=%s index=%s placeholder=%d "
        "resolve_ms=%d resolve_n=%d playlist_ms=%d playlist_n=%d "
        "verify_ms=%d verify_n=%d first_byte_ms=%d total_ms=%d outcome=%s",
        kind, mg or "-",
        (picked or {}).get("line") or "-",
        (picked or {}).get("index", "-"),
        1 if placeholder else 0,
        _ms("resolve"), int(st.get("resolve_n", 0)),
        _ms("playlist"), int(st.get("playlist_n", 0)),
        _ms("verify"), int(st.get("verify_n", 0)),
        int(first_byte_ms) if first_byte_ms is not None else -1,
        int(total_ms), outcome or "-")


# 首分片首字节验收：main 出正片时登记首分片 URL，seg 命中时打
# play_stage kind=seg 并消费（只记起播首片，不刷屏；其余 seg 的
# access log 在 app.py 不采样）。
_FIRST_SEG_EXPECT: dict[tuple, float] = {}


def _first_seg_url_of(body: str) -> str:
    try:
        from app import b64d
        first = next((ln.strip() for ln in (body or "").splitlines()
                      if ln.strip() and not ln.lstrip().startswith("#")), "")
        if not first or "/seg?" not in first:
            return ""
        qs = urllib.parse.parse_qs(urllib.parse.urlsplit(first).query)
        return b64d(qs["u"][0]) if qs.get("u") else ""
    except (ValueError, UnicodeDecodeError, AttributeError, KeyError,
            IndexError, ImportError):
        return ""


def _mark_first_seg(mg: str, body: str) -> None:
    url = _first_seg_url_of(body)
    if mg and url:
        _FIRST_SEG_EXPECT[(mg, url)] = _now()
        while len(_FIRST_SEG_EXPECT) > 512:
            _FIRST_SEG_EXPECT.pop(next(iter(_FIRST_SEG_EXPECT)), None)


def _consume_first_seg(mg: str, url: str) -> bool:
    ts = _FIRST_SEG_EXPECT.pop((mg, url), None)
    return ts is not None and _now() - ts < 300.0


# 探测结果三态（第一阶段）：写 cand["_probe_outcome"]，供竞速/探活
# 决定是否记取流级健康度、是否标坏线。
# - "ok"：探活成功；
# - "deterministic"：确定性失败（HTTP 4xx/5xx、JSON 错误页、清单
#   无效/非 media、首分片 4xx/5xx 或错误页/空体）——线路本身坏，
#   记取流失败、可标坏线；
# - "transient"：瞬时失败（超时/连接异常/取消/解析异常/未知）——
#   可能是本地网络抖动，不记健康度、不标坏线，避免误伤好线。
_PROBE_OK = "ok"
_PROBE_DETERMINISTIC = "deterministic"
_PROBE_TRANSIENT = "transient"


async def _probe_latency(cand: dict, request: Request,
                         build_hls: bool = False) -> float | None:
    """探测一条线路该集是否可播，并返回“起播延迟”（秒，越小越快）。

    会就地解析（专有源/跳转/分享，与真实播放同一套逻辑）。失败/文件不存在返回 None。
    build_hls=True 时，HLS 线路顺手构建改写后的播放列表并填缓存（main 取流零额外抓取）；
    竞速阶段传 False，只做轻量验活（抓原始清单，不改写），选出胜者后再构建。
    结果三态写 cand["_probe_outcome"]（见 _PROBE_*）：每次探测开头先
    清成 transient，cand 被复用时旧结论绝不串到本轮；取消/超时停在
    transient，调用方据此不记账。"""
    from app import _fetch_playlist, _get_playlist_cached, _is_media_playlist, _playlist_cache_key, _resolve_if_needed, _self_url, _verify_rewritten_first_seg, ext_client  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    cand["_probe_outcome"] = _PROBE_TRANSIENT
    cand.pop("_fetch_fail_reason", None)
    cand.pop("_verify_status", None)
    t0 = time.time()
    try:
        await _resolve_if_needed(cand, request)
        raw_url = cand.get("url", "")
        if not raw_url:
            return None
        # 网盘转存后是本服务根相对地址（/v/api/ext/pan/play?fid=…），经回环自调用
        url = _self_url(raw_url)
        headers = cand.get("headers") or {"User-Agent": "Mozilla/5.0"}
        cli = ext_client(request)

        # 非 HLS（网盘 /d 直链、mp4 等）：Range GET 探测
        is_m3u8 = bool(cand.get("m3u8")) or bool(
            re.search(r"\.m3u8(\?|$)", url.split("?", 1)[0], re.I))
        # 网盘播放代理按 fid 实时换链：转码档返回清单、原画直出 mp4，URL 无后缀，
        # 直接交给播放列表构建（build_hls）或轻量抓清单判定，避免误走 Range 探测。
        is_pan_proxy = "/v/api/ext/pan/" in url
        if not is_m3u8 and not is_pan_proxy:
            try:
                req = cli.build_request(
                    "GET", url, headers={**headers, "Range": _PROBE_RANGE})
                r = await cli.send(req, follow_redirects=True)
                try:
                    status = r.status_code
                    ctype = (r.headers.get("content-type") or "").lower()
                    body = b""
                    try:
                        body = await r.aread()
                    except Exception:
                        _log.debug("_probe_latency failed", exc_info=True)
                        pass
                finally:
                    try:
                        await r.aclose()
                    except Exception:
                        _log.debug("_probe_latency failed", exc_info=True)
                        pass
            except Exception:
                _log.debug("_probe_latency failed", exc_info=True)
                return None
            if status >= 400:
                cand["_probe_outcome"] = _PROBE_DETERMINISTIC
                return None
            # 小雅/AList 对“目录或不存在文件”回 200 + JSON 错误（假活），判死
            if "json" in ctype or body[:1] in (b"{", b"["):
                cand["_probe_outcome"] = _PROBE_DETERMINISTIC
                return None
            cand["_probe_outcome"] = _PROBE_OK
            return time.time() - t0

        # HLS
        key = _playlist_cache_key(cand)
        cached = _PLAYLIST_CACHE.get(key)
        if cached:
            if _now() - cached[0] > _playlist_ttl_for(cached[1]):
                # 过期清单不上游签名已失效：立即删，不再验活复用
                _playlist_cache_drop(key)
            else:
                body = cached[1]
                if body is not _NOT_HLS and \
                        not await _verify_rewritten_first_seg(body, request, cand):
                    # 首分片验活失败：4xx/5xx 或错误页/空体（确定性）
                    cand["_probe_outcome"] = _PROBE_DETERMINISTIC
                    _playlist_cache_drop(key)
                    return None
                cand["_probe_outcome"] = _PROBE_OK
                return time.time() - t0
        if build_hls:
            mg = getattr(request.state, "_play_mg", "") if hasattr(request, "state") else ""
            if mg:
                body = await _get_playlist_cached(mg, cand, request)
                if body is None:
                    # 清单抓取的 HTTP 失败是确定性；异常/负缓存/未知
                    # 保持 transient，不拿瞬时抖动记账。
                    reason = str(cand.get("_fetch_fail_reason") or "")
                    if reason.startswith("HTTP "):
                        cand["_probe_outcome"] = _PROBE_DETERMINISTIC
                    return None
                if body is not _NOT_HLS and \
                        not await _verify_rewritten_first_seg(body, request, cand):
                    cand["_probe_outcome"] = _PROBE_DETERMINISTIC
                    _PLAYLIST_CACHE.pop(key, None)
                    return None
                cand["_probe_outcome"] = _PROBE_OK
                return time.time() - t0
        # 轻量验活：抓原始清单（跟随嵌套 master），不做分片改写
        text, _cur = await _fetch_playlist(request, url, headers,
                                           picked=cand)
        if text is None:
            # HTTP 4xx/5xx 确定性；连接/超时等异常类型保持 transient
            reason = str(cand.get("_fetch_fail_reason") or "")
            if reason.startswith("HTTP "):
                cand["_probe_outcome"] = _PROBE_DETERMINISTIC
            return None
        if not _is_media_playlist(text):
            # 抓到了但不是 media 清单（错误页/无效清单）：确定性
            cand["_probe_outcome"] = _PROBE_DETERMINISTIC
            return None
        # 分片级验活：部分技术源（海绵/糯米的 yximgs PNG 伪装流等）清单能下、
        # 但所有分片在源站 404（清单活、分片死）。只验清单会误判可播，起播即报错。
        # 取首个分片 Range 2KB 复核：4xx/5xx 或空体即判死，触发自动换线。
        try:
            first_seg = next(
                (ln.strip() for ln in text.splitlines()
                 if ln.strip() and not ln.lstrip().startswith("#")), "")
            if first_seg:
                seg_url = urllib.parse.urljoin(_cur, first_seg)
                sreq = cli.build_request(
                    "GET", seg_url, headers={**headers, "Range": _PROBE_RANGE})
                sr = await cli.send(sreq, follow_redirects=True)
                try:
                    if sr.status_code >= 400:
                        _log.info("线路首分片%d判死: %s 《%s》%s",
                                  sr.status_code, cand.get("line"),
                                  cand.get("title"),
                                  urllib.parse.urlsplit(seg_url).netloc)
                        cand["_probe_outcome"] = _PROBE_DETERMINISTIC
                        return None
                    head = b""
                    read_failed = False
                    try:
                        head = await sr.aread()
                    except Exception:
                        _log.debug("_probe_latency failed", exc_info=True)
                        read_failed = True
                    if read_failed:
                        # 读体异常是瞬时失败，不与空体/错误页混记
                        return None
                    # 源站对失效分片常回 200/404 + XML/HTML 错误页（非媒体）
                    if not head or head[:1] in (b"<", b"{", b"["):
                        cand["_probe_outcome"] = _PROBE_DETERMINISTIC
                        return None
                finally:
                    try:
                        await sr.aclose()
                    except Exception:
                        _log.debug("_probe_latency failed", exc_info=True)
                        pass
        except Exception:
            _log.debug("_probe_latency failed", exc_info=True)
            return None
        cand["_probe_outcome"] = _PROBE_OK
        return time.time() - t0
    except Exception:
        _log.debug("_probe_latency failed", exc_info=True)
        return None


async def _probe_target(cand: dict, request: Request) -> bool:
    """探测某条线路是否可播（HLS 顺带构建播放列表缓存）。布尔版，供故障切换复用。

    健康度只记成功与确定性失败（第一阶段）：超时/连接异常等瞬时
    失败不记，避免网络抖动把好源打进取流熔断。"""
    cand.pop("_probe_outcome", None)
    lat = await _probe_latency(cand, request, build_hls=True)
    sk = sourcehealth.source_key_of(cand.get("line"), cand)
    if sk and (lat is not None
               or cand.get("_probe_outcome") == _PROBE_DETERMINISTIC):
        # 取流探测结果只记取流级熔断（5 次/3 分钟），不影响搜索级计数。
        sourcehealth.record(sk, lat is not None, lat or 0.0, level="stream")
    return lat is not None


# 首分片验活的短期正缓存：真实分片 URL -> 验活时间。签名 URL 会变，自然按新
# URL 重新验活。避免正常播放每次取清单都探测上游。
_SEG_OK_CACHE: dict[str, float] = {}
_SEG_OK_TTL = 600.0  # 与点播清单TTL对齐，防播放中周期整片验活抢带宽


# 修 bug「首分片验活与预取各抓一遍」：旧验活 Range 抓 2KB 丢弃，
# 播放器紧接着整片重抓。现在验活改整片流式下载：首块到达即判活
# 并返回（main 不等整片），余下后台续下进 segprefetch 缓存；
# 播放器首分片请求 tee 接力同一下载（边下边播）或命中完整缓存，
# Range 播放器按字节切片命中。净流量：整片只抓一遍。
_SEG_TEE_MAX_BYTES = 12 * 1024 * 1024
# P0：tee 全局预算。此前只有单条上限，多路并发验活/播放可同时驻留
# N×12MB 且无总闸；这里加并发路数与全局字节上限，超限回退纯 Range/流式，
# 不牺牲已在进行中的播放。（main 5989c7e 移植）
_SEG_TEE_MAX_ACTIVE = 4
_SEG_TEE_MAX_TOTAL_BYTES = 48 * 1024 * 1024
_SEG_TEE_TOTAL_BYTES = 0


class _SegTee:
    """验活整片下载的共享缓冲：pump 写、播放器 seg 请求读。"""

    def __init__(self, mg, url, status, headers, total, dec, picked,
                 first_extinf):
        self.mg, self.url = mg, url
        self.status, self.headers, self.total = status, headers, total
        self.dec = dec
        self.picked = dict(picked or {})
        self.first_extinf = first_extinf or 0.0
        self.buf = bytearray()
        self.done = False
        self.error = False
        self.final_body = None      # dec/PNG 变换后的完整体
        self.needs_transform = bool(dec)
        self.cond = asyncio.Condition()
        self.task = None
        self.t0 = time.monotonic()
        # 该 tee 已计入 _SEG_TEE_TOTAL_BYTES 的字节数（pump finally 只释放一次）
        self.accounted = 0

    async def _notify(self):
        async with self.cond:
            self.cond.notify_all()


_SEG_TEE: dict[tuple, _SegTee] = {}


async def _seg_tee_pump(tee: _SegTee, resp, it) -> None:
    global _SEG_TEE_TOTAL_BYTES
    try:
        async for chunk in it:
            if not chunk:
                continue
            # 全局预算：超限时停止继续吸收，但已缓冲部分仍可被播放器消费
            if _SEG_TEE_TOTAL_BYTES + len(chunk) > _SEG_TEE_MAX_TOTAL_BYTES:
                tee.error = True
                break
            tee.buf += chunk
            _SEG_TEE_TOTAL_BYTES += len(chunk)
            tee.accounted += len(chunk)
            if len(tee.buf) > _SEG_TEE_MAX_BYTES:
                tee.error = True
                break
            await tee._notify()
        if not tee.error:
            body = bytes(tee.buf)
            if tee.dec:
                from app import b64d
                key = bytes.fromhex(b64d(tee.dec.get("k", "")))
                iv = bytes.fromhex(b64d(tee.dec.get("iv", "")))
                if len(key) != 16 or len(iv) != 16:
                    raise ValueError("bad dec params")
                import quality as _quality
                plain = await _quality._aes_cbc_decrypt(body, key, iv)
                if not plain or len(plain) < 188 or plain[0] != 0x47:
                    raise ValueError("decrypt failed")
                body = plain
                tee.headers = {"content-type": "video/mp2t",
                               "cache-control": "public, max-age=3600"}
            elif body[:8] == b"\x89PNG\r\n\x1a\n":
                import quality as _quality
                body, _suffix = _quality._unwrap_segment(body)
                tee.headers = {**tee.headers,
                               "content-type": "video/mp2t"}
            tee.final_body = body
            tee.total = len(body)
            if body and segprefetch.put(tee.mg, tee.url, 200,
                                        tee.headers, body):
                segprefetch.mark_prefetched()
            _SEG_OK_CACHE[tee.url] = _now()
            _dt = time.monotonic() - tee.t0
            if body and _dt > 0.05:
                # 验活整片下载也是真实吞吐样本（播放器命中缓存时
                # seg 端点量不到速度，idj 慢线判定靠这份实测）
                _remember_speed(tee.picked, len(body) / 1024.0 / _dt)
            if tee.first_extinf > 0 and body:
                _remember_ep_bitrate(
                    tee.picked, len(body) / 1024.0 / tee.first_extinf)
    except Exception:
        tee.error = True
        _log.debug("seg tee pump failed", exc_info=True)
    finally:
        tee.done = True
        if tee.accounted:
            _SEG_TEE_TOTAL_BYTES = max(0, _SEG_TEE_TOTAL_BYTES - tee.accounted)
            tee.accounted = 0
        try:
            await resp.aclose()
        except (httpx.HTTPError, OSError, RuntimeError):
            _log.debug("seg tee resp close failed", exc_info=True)
        await tee._notify()
        if _SEG_TEE.get((tee.mg, tee.url)) is tee:
            _SEG_TEE.pop((tee.mg, tee.url), None)
        segprefetch.end(tee.mg, tee.url)


def _parse_range_header(value: str, total: int | None):
    """解析单段 Range。返回 (start, end_inclusive) / None（忽略，
    按整片 200）/ 'unsatisfiable'。total 未知时后缀段返回
    ('suffix', n)，有界段返回 (start, end) 待 total 确认。"""
    if not value:
        return None
    m = re.fullmatch(r"bytes=(\d*)-(\d*)", value.strip())
    if not m or (not m.group(1) and not m.group(2)):
        return None
    if not m.group(1):  # 后缀段 bytes=-N
        n = int(m.group(2))
        if n <= 0:
            return None
        if total is None:
            return ("suffix", n)
        if total <= 0:
            return "unsatisfiable"
        return (max(0, total - n), total - 1)
    start = int(m.group(1))
    if total is not None and start >= total:
        return "unsatisfiable"
    if not m.group(2):
        return (start, total - 1 if total is not None else None)
    end = int(m.group(2))
    if end < start:
        return None
    if total is not None:
        end = min(end, total - 1)
    return (start, end)


async def _verify_rewritten_first_seg(body: str, request: Request,
                                      picked: dict | None = None) -> bool:
    """对已改写的清单做首分片验活，并把整片下载入预取缓存。

    首块到达判活即返回，后台续下（见 _SegTee）；无 mg/网盘线/
    超大分片时退回旧 Range 2KB 探活。探测异常不轻易判死。
    结果状态记 picked['_verify_status']，403 时失效 idj resolved
    缓存供调用方重解。"""
    t0 = time.monotonic()
    try:
        return await _verify_first_seg_inner(body, request, picked)
    finally:
        _stage_mark(request, "verify", (time.monotonic() - t0) * 1000)


async def _verify_first_seg_inner(body: str, request: Request,
                                  picked: dict | None = None) -> bool:
    global _SEG_TEE_TOTAL_BYTES
    from app import _safe_response_headers, _self_url, b64d, ext_client
    try:
        first = next((ln.strip() for ln in body.splitlines()
                      if ln.strip() and not ln.lstrip().startswith("#")), "")
        if not first or first.startswith("hls?"):
            return True  # 紧凑分片/无分片信息：交由实际分片端点处理
        qs = urllib.parse.parse_qs(
            urllib.parse.urlparse(
                first if first.startswith("http")
                else _self_url(first)).query)
        u = qs.get("u", [""])[0]
        if not u:
            return True
        real = b64d(u)
        mg = ""
        try:
            mg = getattr(request.state, "_play_mg", "") or ""
        except (AttributeError, TypeError):
            mg = ""
        mg = mg or str((picked or {}).get("media_guid") or "")
        if mg:
            _mark_first_seg(mg, body)
            if segprefetch.peek(mg, real) is not None:
                if picked is not None:
                    picked["_verify_status"] = 200
                return True  # 已有完整缓存：验活与播放共用，不再抓
            tee = _SEG_TEE.get((mg, real))
            if tee is not None:
                if picked is not None:
                    picked["_verify_status"] = tee.status
                return tee.status < 400 and not tee.error
        now = _now()
        if _SEG_OK_CACHE.get(real) and now - _SEG_OK_CACHE[real] < _SEG_OK_TTL:
            if picked is not None:
                picked["_verify_status"] = 200
            return True
        headers = dict((picked or {}).get("headers") or
                       {"User-Agent": "Mozilla/5.0"})
        # >>> PRIVATE:PAN
        try:
            host = urllib.parse.urlsplit(real).netloc.lower()
            if host.endswith(".quark.cn"):
                import pan as _panq
                headers["Cookie"] = _panq.auth_cookie_or_raise()
                headers.setdefault("Referer", "https://pan.quark.cn/")
            elif host.endswith(".uc.cn"):
                import panuc as _panu
                headers["Cookie"] = _panu.auth_cookie_or_raise()
                headers.setdefault("Referer", "https://drive.uc.cn/")
        except Exception:
            _log.debug("_verify_rewritten_first_seg failed", exc_info=True)
        # <<< PRIVATE:PAN
        dec = None
        if qs.get("dec") == ["1"]:
            dec = {"k": (qs.get("k") or [""])[0],
                   "iv": (qs.get("iv") or [""])[0]}
        # 能入缓存才整片抓；否则旧 Range 探活（网盘线播放器不命中
        # 预取缓存，整片抓纯浪费）。
        cacheable = bool(mg and segprefetch.enabled()
                         and not (picked or {}).get("pan"))
        if not cacheable:
            headers["Range"] = _PROBE_RANGE
        cli = ext_client(request)
        req = cli.build_request("GET", real, headers=headers)
        r = await cli.send(req, stream=True, follow_redirects=True)
        if picked is not None:
            picked["_verify_status"] = r.status_code
        if r.status_code >= 400:
            await r.aclose()
            if r.status_code == 403 and picked is not None:
                try:
                    from play_proxy import invalidate_idj_resolved
                    invalidate_idj_resolved(picked)
                except (ImportError, AttributeError, TypeError, ValueError):
                    _log.debug("invalidate idj on verify 403 failed",
                               exc_info=True)
            return False
        enc = (r.headers.get("content-encoding") or "identity").lower()
        total = None
        cl = r.headers.get("content-length")
        if cl and str(cl).isdigit():
            total = int(cl)
        it = r.aiter_raw(chunk_size=16 * 1024)
        try:
            first_chunk = await it.__anext__()
        except StopAsyncIteration:
            first_chunk = b""
        except (httpx.HTTPError, OSError, RuntimeError):
            _log.debug("_verify_rewritten_first_seg read failed",
                       exc_info=True)
            await r.aclose()
            return True  # 读体失败不判死（旧语义）
        if not first_chunk or first_chunk[:1] in (b"<", b"{", b"["):
            await r.aclose()
            return False
        if (not cacheable or enc not in ("", "identity")
                or (total is not None and total > _SEG_TEE_MAX_BYTES)):
            await r.aclose()
            _SEG_OK_CACHE[real] = now
            return True
        # 首块已判活：余下后台续下入缓存，main 立即返回。
        # P0：tee 并发/全局内存预算，超限直接放行（走 Range/流式），不新建缓冲。
        if (len(_SEG_TEE) >= _SEG_TEE_MAX_ACTIVE
                or _SEG_TEE_TOTAL_BYTES + len(first_chunk)
                > _SEG_TEE_MAX_TOTAL_BYTES):
            await r.aclose()
            _SEG_OK_CACHE[real] = now
            return True
        m_ext = _EXTINF_RE.search(body)
        first_extinf = float(m_ext.group(1)) if m_ext else 0.0
        hdrs = _safe_response_headers(r.headers,
                                      {"content-security-policy"})
        tee = _SegTee(mg, real, r.status_code, hdrs, total, dec,
                      picked, first_extinf)
        tee.buf += first_chunk
        _SEG_TEE_TOTAL_BYTES += len(first_chunk)
        tee.accounted += len(first_chunk)
        if first_chunk[:8] == b"\x89PNG\r\n\x1a\n":
            tee.needs_transform = True
        if total and first_extinf > 0 and not tee.needs_transform:
            _remember_ep_bitrate(picked, total / 1024.0 / first_extinf)
        _SEG_TEE[(mg, real)] = tee
        segprefetch.try_begin(mg, real)
        try:
            from app import _managed_task
            tee.task = _managed_task(_seg_tee_pump(tee, r, it),
                                     name="seg-verify-tee")
        except (ImportError, AttributeError, RuntimeError):
            _log.debug("managed tee task failed", exc_info=True)
            tee.task = asyncio.create_task(_seg_tee_pump(tee, r, it))
        _SEG_OK_CACHE[real] = now
        if len(_SEG_OK_CACHE) > 1500:
            for old in list(_SEG_OK_CACHE)[:700]:
                _SEG_OK_CACHE.pop(old, None)
        return True
    except Exception:
        _log.debug("_verify_rewritten_first_seg failed", exc_info=True)
        return True  # 探测本身异常：保守放行，避免误伤好线

async def _find_playable(picked: dict, request: Request,
                         skip_current: bool = False) -> dict | None:
    """并行探测候选线路，返回（按优先级排序后的）首个可用目标（故障切换用）。"""
    from app import _line_is_bad  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    cands = _ordered_candidates(picked)
    if skip_current:
        cands = [c for c in cands if c["line"] != picked.get("line")]
    if not cands:
        return None
    fresh = [c for c in cands if not _line_is_bad(c)] or cands
    fresh = fresh[:_PROBE_MAX_CANDIDATES]
    for i in range(0, len(fresh), 3):
        batch = fresh[i:i + 3]
        results = await asyncio.gather(
            *[_probe_target(c, request) for c in batch])
        for cand, ok in zip(batch, results):
            if ok:
                return cand
    return None


# 内置线路全死后，按片名全网回源找到的可播记录：原 media_guid -> 真实可播 og。
# 让播放器后续仍用原 mg 请求时能命中新记录（跨同名记录播放）。
_MEDIA_REDIRECT: dict[str, str] = {}
_MEDIA_REDIRECT_MAX = 2000  # 无 TTL 的重定向表：只存可再生的回源结果，超限删最旧
_RESURRECT_FAIL: dict[str, float] = {}
_RESURRECT_FAIL_MAX = 2000  # 10 分钟失败冷却表：超限删最旧
_RESURRECT_FAIL_TTL = 10 * 60


def _bounded_put(d: dict, key, value, cap: int) -> None:
    """有界写：dict 按插入序淘汰最旧条目至 cap。

    淘汰是分摊 O(1)：每条目最多被 pop 一次；写路径不做全表排序/扫描。
    只用于存可再生派生内容的缓存字典，不用于用户数据。"""
    d[key] = value
    while len(d) > cap:
        d.pop(next(iter(d)), None)
_RESURRECT_FUT: dict[str, asyncio.Future] = {}  # 规范化片名 -> 后台回源任务（单飞）


async def _http_head_ok(url: str, headers: dict) -> bool:
    """不依赖 request 的首片段验活：Range 取 2KB，4xx/错误页/空体判死。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        cli = app.state.ext
        req = cli.build_request(
            "GET", url, headers={**headers, "Range": _PROBE_RANGE})
        r = await cli.send(req, follow_redirects=True)
        try:
            if r.status_code >= 400:
                return False
            b = b""
            try:
                b = await r.aread()
            except Exception:
                _log.debug("_http_head_ok failed", exc_info=True)
                pass
            return bool(b) and b[:1] not in (b"<", b"{", b"[")
        finally:
            try:
                await r.aclose()
            except Exception:
                _log.debug("_http_head_ok failed", exc_info=True)
                pass
    except Exception:
        _log.debug("_http_head_ok failed", exc_info=True)
        return False


async def _resurrect_start(picked: dict, mg: str) -> str:
    """启动（或复用）按片名的后台回源任务。返回 'running' / 'ok' / 'fail'。"""
    title = (picked.get("title") or "").strip()
    nkey = re.sub(r"[\s\W_]+", "", title.lower())
    if not nkey:
        return "fail"
    if mg and mg in _MEDIA_REDIRECT:
        return "ok"
    if _now() - _RESURRECT_FAIL.get(nkey, 0) < _RESURRECT_FAIL_TTL:
        return "fail"
    fut = _RESURRECT_FUT.get(nkey)
    if fut is None:
        fut = asyncio.ensure_future(_resurrect_worker(picked, mg, nkey))
        _RESURRECT_FUT[nkey] = fut

        def _drop(_f, k=nkey):
            _RESURRECT_FUT.pop(k, None)
        fut.add_done_callback(_drop)
    if fut.done() and not fut.cancelled():
        return "ok" if fut.result() else "fail"
    return "running"


async def _resurrect_worker(picked: dict, mg: str, nkey: str) -> bool:
    """后台按片名找真正能播的同名记录。两阶段：秒回直链源 → 慢源。"""
    from app import _aggregate_briefs, _is_media_playlist, _resolve_if_needed, _self_url, app, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    title = (picked.get("title") or "").strip()
    want_idx = int(picked.get("index", 0) or 0)

    def match(b):
        return re.sub(r"[\s\W_]+", "", (b.get("title") or "").lower()) == nkey

    async def evaluate(briefs, direct_only):
        from app import _resolve_if_needed, _self_url, app, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        for b in briefs:
            if not match(b):
                continue
            og = b.get("guid")
            if not og:
                continue
            for ln, eps in (b.get("lines") or {}).items():
                if not eps:
                    continue
                ep = store.resolve_episode(og, ln, want_idx)
                if not ep or not ep.get("url"):
                    continue
                cand = dict(ep)
                if direct_only and not re.search(
                        r"\.(m3u8|mp4)(\?|$)", cand["url"], re.I):
                    continue
                # 解析到真实地址（慢源 detail+play），再验首片段
                try:
                    tgt = dict(cand, online_guid=og, kind="title")
                    await _resolve_if_needed(tgt, None)
                    if not tgt.get("url"):
                        continue
                    hdrs = tgt.get("headers") or {"User-Agent": "Mozilla/5.0"}
                    real = _self_url(tgt["url"])
                    is_hls = bool(tgt.get("m3u8")) or bool(
                        re.search(r"\.m3u8(\?|$)", real.split("?", 1)[0], re.I))
                    seg_url = real
                    if is_hls:
                        cur, seg_url = real, ""
                        for _d in range(3):  # 跟随嵌套 master 取首个分片
                            rr = await app.state.ext.get(
                                cur, headers=hdrs, timeout=15,
                                follow_redirects=True)
                            txt = rr.text
                            sl = [x.strip() for x in txt.splitlines()
                                  if x.strip() and not x.lstrip().startswith("#")]
                            if not sl:
                                break
                            if _is_media_playlist(txt):
                                seg_url = urllib.parse.urljoin(cur, sl[0])
                                break
                            cur = urllib.parse.urljoin(cur, sl[0])
                        if not seg_url:
                            continue
                    if not await _http_head_ok(seg_url, hdrs):
                        continue
                except Exception:
                    _log.debug("evaluate failed", exc_info=True)
                    continue
                # 命中：记录可播 og，并补一条可解析线路到该 og（_pick_episode 用）
                if mg:
                    _bounded_put(_MEDIA_REDIRECT, mg, og, _MEDIA_REDIRECT_MAX)
                _log.info("内置线路全死，全网回源《%s》-> %s", title, ln)
                return True
        return False

    try:
        briefs = await asyncio.wait_for(
            _aggregate_briefs(title, maxn=10, fast_only=True), timeout=20)
        if await evaluate(briefs, True):
            return True
    except Exception:
        _log.debug("_resurrect_worker failed", exc_info=True)
        pass
    try:
        briefs = await asyncio.wait_for(
            _aggregate_briefs(title, maxn=10), timeout=30)
        if await evaluate(briefs, False):
            return True
    except Exception:
        _log.debug("_resurrect_worker failed", exc_info=True)
        pass
    _bounded_put(_RESURRECT_FAIL, nkey, _now(), _RESURRECT_FAIL_MAX)
    return False
