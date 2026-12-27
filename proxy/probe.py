"""探活/复活（阶段 3 从 hls_race.py 拆出）。

起播阶段耗时、首分片标记、候选探活、首分片验活、找可播线、死线复活，
及分片 tee 流式转发原语。
"""
from __future__ import annotations

import asyncio
import os
import re
import time
import urllib.parse

from fastapi import Request

import httpx
import netutil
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

_SELF_HOSTS_CACHE: tuple = ()


def _self_hosts() -> tuple:
    """自调用豁免主机（网盘 pan 代理回环/UDS）：safe_send 仅当
    首跳为自调用时豁免同 host，重定向到其它私网仍拦截。"""
    global _SELF_HOSTS_CACHE
    if _SELF_HOSTS_CACHE:
        return _SELF_HOSTS_CACHE
    hosts = {"fnstream.self", "127.0.0.1", "localhost", "::1"}
    try:
        from app_utils import SELF_BASE, SELF_HOST
        hosts.add(str(SELF_HOST).lower())
        h = urllib.parse.urlsplit(SELF_BASE).hostname
        if h:
            hosts.add(h.lower())
    except (ImportError, AttributeError, ValueError):
        _log.debug("self hosts resolve failed", exc_info=True)
    _SELF_HOSTS_CACHE = tuple(sorted(hosts))
    return _SELF_HOSTS_CACHE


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
        "verify_ms=%d verify_n=%d find_playable_ms=%d "
        "first_byte_ms=%d total_ms=%d outcome=%s",
        kind, mg or "-",
        (picked or {}).get("line") or "-",
        (picked or {}).get("index", "-"),
        1 if placeholder else 0,
        _ms("resolve"), int(st.get("resolve_n", 0)),
        _ms("playlist"), int(st.get("playlist_n", 0)),
        _ms("verify"), int(st.get("verify_n", 0)),
        _ms("find_playable"),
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
    # 上一轮探活保留的 raw 清单绝不串到本轮（签名/线路可能已变）。
    cand.pop("_probe_raw", None)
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
                r = await netutil.safe_send(
                    cli, req, stream=True, allow_hosts=_self_hosts(),
                    proxied=False)
                try:
                    status = r.status_code
                    ctype = (r.headers.get("content-type") or "").lower()
                    body = b""
                    try:
                        body = await netutil.read_limited(r, 256 * 1024)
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
        verified_seg_url = ""
        try:
            first_seg = next(
                (ln.strip() for ln in text.splitlines()
                 if ln.strip() and not ln.lstrip().startswith("#")), "")
            if first_seg:
                seg_url = urllib.parse.urljoin(_cur, first_seg)
                sreq = cli.build_request(
                    "GET", seg_url, headers={**headers, "Range": _PROBE_RANGE})
                sr = await netutil.safe_send(
                    cli, sreq, stream=True, allow_hosts=_self_hosts(),
                    proxied=False)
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
                        head = await netutil.read_limited(sr, 256 * 1024)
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
                    verified_seg_url = seg_url
                finally:
                    try:
                        await sr.aclose()
                    except Exception:
                        _log.debug("_probe_latency failed", exc_info=True)
                        pass
        except Exception:
            _log.debug("_probe_latency failed", exc_info=True)
            return None
        # 竞速结果复用（批B-3b）：轻量验活已抓 raw 清单并验首片，
        # 保留给胜者构建复用，省胜者重抓清单的串行 RTT；首片验活
        # 结果登记 seg-ok，main 回验同一首片时直接命中（改写后首片
        # 若被去广告/剪裁换掉，URL 不同自然不命中、照常验活）。
        # stash 只在 cand 字典内短时存活，构建侧校验新鲜度与 URL
        # 一致性后一次性消费，校验不过自动回退重抓（见 playlist_build）。
        cand["_probe_raw"] = {
            "text": text, "cur": _cur, "url": url,
            "ts": _now(), "seg_url": verified_seg_url,
        }
        if verified_seg_url:
            _SEG_OK_CACHE[verified_seg_url] = _now()
            if len(_SEG_OK_CACHE) > 1500:
                for _old in list(_SEG_OK_CACHE)[:700]:
                    _SEG_OK_CACHE.pop(_old, None)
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
# standard 档旧上限（回落值）；实际全局预算走统一预算表
# seg_tee_cache_mb（批C 优化6：low 24MB / tiny 12MB 收紧，单条
# 12MB 上限不变——tiny 档至多容一路满片 tee，其余回退 Range/流式）。
_SEG_TEE_MAX_TOTAL_BYTES = 48 * 1024 * 1024
_SEG_TEE_TOTAL_BYTES = 0


def _seg_tee_max_total_bytes() -> int:
    try:
        import config as _cfg
        return _cfg.cache_budget_bytes("seg_tee_cache_mb")
    except (ImportError, AttributeError, TypeError, ValueError):
        _log.debug("seg tee budget read failed", exc_info=True)
        return _SEG_TEE_MAX_TOTAL_BYTES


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
        # 全局预算创建时快照：pump 每 chunk 只比整数，不读配置
        # （热路径零新增开销）；运行期切档对新建 tee 生效。
        self.budget = _seg_tee_max_total_bytes()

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
            if _SEG_TEE_TOTAL_BYTES + len(chunk) > tee.budget:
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
        try:
            r = await netutil.safe_send(cli, req, stream=True,
                                        allow_hosts=_self_hosts(),
                                        proxied=False)
        except netutil.DnsResolveError:
            _log.debug("verify first seg dns inconclusive", exc_info=True)
            return True  # DNS 瞬时失败不判死线（批D-7）
        except netutil.BlockedUrlError:
            _log.warning("verify first seg blocked by SSRF guard")
            return False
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
                > _seg_tee_max_total_bytes()):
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

def _env_float(name: str, default: float, lo: float, hi: float) -> float:
    try:
        return max(lo, min(hi, float(os.environ.get(name, "") or default)))
    except ValueError:
        _log.debug("env float parse failed %s", name, exc_info=True)
        return default


# 故障切换总预算（批B-3a）：旧实现每批 gather 等最慢者、最多 8 候选
# 串行 3 批，单探清单预算 25s/网盘 60s 且无单探包裹、无全局 deadline，
# 竞速全失败回退时最坏干等 >75s。现批内 first-success-wins + 全局
# deadline + 取消落选者。单探包裹 = 清单预算 + 10s 解析/验活余量
# （_fetch_playlist 自身已有 25s/60s 总预算，整探还含 resolve 与首片
# 验活，按 25s 整探截断会误杀 resolve 慢但可播的线）；全局 deadline
# 仍封顶总等待。含网盘候选时全局放宽（网盘转存/换链本就慢）。
# 均可 env 调：FNM_FIND_PLAYABLE_DEADLINE / _PAN_DEADLINE / _GRACE。
_FIND_PLAYABLE_DEADLINE_S = _env_float(
    "FNM_FIND_PLAYABLE_DEADLINE", 45.0, 1.0, 300.0)
_FIND_PLAYABLE_PAN_DEADLINE_S = _env_float(
    "FNM_FIND_PLAYABLE_PAN_DEADLINE", 75.0, 1.0, 300.0)
_FIND_PLAYABLE_GRACE_S = _env_float(
    "FNM_FIND_PLAYABLE_GRACE", 0.35, 0.0, 5.0)
_PROBE_CAP_S = 35.0        # 25s 清单预算 + resolve/验活余量
_PROBE_CAP_PAN_S = 70.0    # 60s 网盘清单预算 + 余量


def _is_pan_cand(cand: dict) -> bool:
    return bool(cand.get("pan")) or "/v/api/ext/pan/" in str(
        cand.get("url") or "")


async def _probe_target_capped(cand: dict, request: Request,
                               cap: float) -> bool:
    """单探超时包裹：超时按瞬时失败处理（不记健康度、不标坏线，
    _probe_target 的记账在探活返回之后，超时取消不会走到记账）。"""
    try:
        return await asyncio.wait_for(
            _probe_target(cand, request), timeout=max(0.01, cap))
    except TimeoutError:
        cand["_probe_outcome"] = _PROBE_TRANSIENT
        cand.pop("_probe_raw", None)
        _log.info("find_playable 单探超时 line=%s cap=%.1fs",
                  cand.get("line"), cap)
        return False


def _discard_loser_tees(before_keys: set, loser_lines: set) -> int:
    """隔离落选者 tee 副作用：取消本批新建、属于落选线的验活整片
    下载，摘注册表并释放 segprefetch 登记，避免落选线继续占带宽/
    把分片写进预取缓存。批前已存在的 tee（播放器/并发请求在用）
    不动；已下完入缓存的 tee 是真实验活结果，保留不回滚。"""
    n = 0
    for key, tee in list(_SEG_TEE.items()):
        if key in before_keys or tee.done:
            continue
        if (tee.picked or {}).get("line") not in loser_lines:
            continue
        _SEG_TEE.pop(key, None)
        segprefetch.end(tee.mg, tee.url)
        if tee.task is not None and not tee.task.done():
            tee.task.cancel()
        n += 1
    return n


async def _find_playable(picked: dict, request: Request,
                         skip_current: bool = False) -> dict | None:
    """并行探测候选线路，返回可用目标（故障切换用）。

    批内 first-success-wins：首个成功即取消同批落选者，不再 gather
    等最慢者。候选优先级语义的取舍：同批内低序先成功时，若更高
    优先序候选仍在探，给至多 _FIND_PLAYABLE_GRACE_S 的短暂 grace
    窗口——高序在窗口内成功则仍选高序（近同时完成时优先级不变），
    窗口外不等（尾延迟优先于严格优先序，故障切换的目的是尽快
    找到可播线；旧 gather 语义下高序慢成功也会被选，但要等全批
    最慢者，代价是数十秒干等）。全局 deadline 到点取消全部在探
    任务并返回 None，超时/取消一律按瞬时失败不记账、不标坏线。"""
    from app import _line_is_bad  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    t0 = time.monotonic()
    cands = _ordered_candidates(picked)
    if skip_current:
        cands = [c for c in cands if c["line"] != picked.get("line")]
    if not cands:
        return None
    fresh = [c for c in cands if not _line_is_bad(c)] or cands
    fresh = fresh[:_PROBE_MAX_CANDIDATES]
    budget = (_FIND_PLAYABLE_PAN_DEADLINE_S
              if any(_is_pan_cand(c) for c in fresh)
              else _FIND_PLAYABLE_DEADLINE_S)
    deadline = t0 + budget
    batches = 0
    deadline_hit = False
    winner = None
    try:
        for i in range(0, len(fresh), 3):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                deadline_hit = True
                break
            batches += 1
            batch = fresh[i:i + 3]
            order = {id(c): j for j, c in enumerate(batch)}
            tee_before = set(_SEG_TEE.keys())
            tasks = {}
            for cand in batch:
                cap = min(_PROBE_CAP_PAN_S if _is_pan_cand(cand)
                          else _PROBE_CAP_S, remaining)
                task = asyncio.create_task(
                    _probe_target_capped(cand, request, cap))
                tasks[task] = cand
            pending = set(tasks)
            successes: list[dict] = []
            grace_until = None
            try:
                while pending:
                    now = time.monotonic()
                    wait_until = deadline
                    if grace_until is not None:
                        wait_until = min(wait_until, grace_until)
                    timeout = wait_until - now
                    if timeout <= 0:
                        if grace_until is None or now >= deadline:
                            deadline_hit = deadline_hit or now >= deadline
                        break
                    done, pending = await asyncio.wait(
                        pending, timeout=timeout,
                        return_when=asyncio.FIRST_COMPLETED)
                    if not done:
                        if time.monotonic() >= deadline:
                            deadline_hit = True
                        break  # grace 到期或全局 deadline 到点
                    for task in done:
                        if task.cancelled():
                            continue
                        exc = task.exception()
                        if exc is not None:
                            _log.debug("find_playable probe task failed",
                                       exc_info=exc)
                            continue
                        if task.result():
                            successes.append(tasks[task])
                    if successes:
                        best = min(order[id(c)] for c in successes)
                        higher_pending = any(
                            order[id(tasks[t])] < best for t in pending)
                        if not higher_pending:
                            break
                        if grace_until is None:
                            if _FIND_PLAYABLE_GRACE_S <= 0:
                                break
                            grace_until = min(
                                deadline,
                                time.monotonic() + _FIND_PLAYABLE_GRACE_S)
                        elif time.monotonic() >= grace_until:
                            break
            except asyncio.CancelledError:
                for task in pending:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                _discard_loser_tees(
                    tee_before, {c.get("line") for c in batch})
                raise
            if successes:
                winner = min(successes, key=lambda c: order[id(c)])
            # 取消落选/未完成者并回收：取消不记健康度、不标坏线
            # （记账只在 _probe_target 正常返回后发生）。
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            loser_lines = {c.get("line") for c in batch if c is not winner}
            _discard_loser_tees(tee_before, loser_lines)
            for cand in batch:
                if cand is not winner:
                    cand.pop("_probe_raw", None)
            if winner is not None:
                break
            if deadline_hit or time.monotonic() >= deadline:
                deadline_hit = True
                break
        return winner
    finally:
        ms = (time.monotonic() - t0) * 1000
        _stage_mark(request, "find_playable", ms)
        _log.info(
            "find_playable_ms=%d outcome=%s line=%s cands=%d batches=%d "
            "deadline_hit=%d budget_s=%.0f",
            int(ms), "ok" if winner is not None else "none",
            (winner or {}).get("line") or "-", len(fresh), batches,
            1 if deadline_hit else 0, budget)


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
        r = await netutil.safe_send(cli, req, stream=True,
                                    allow_hosts=_self_hosts(),
                                    proxied=False)
        try:
            if r.status_code >= 400:
                return False
            b = b""
            try:
                b = await netutil.read_limited(r, 256 * 1024)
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
                            _req = app.state.ext.build_request(
                                "GET", cur, headers=hdrs, timeout=15)
                            rr = await netutil.safe_send(
                                app.state.ext, _req, stream=True,
                                allow_hosts=_self_hosts(), proxied=False)
                            try:
                                _raw = await netutil.read_limited(
                                    rr, 8 * 1024 * 1024)
                            finally:
                                await rr.aclose()
                            txt = _raw.decode("utf-8", "replace")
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
