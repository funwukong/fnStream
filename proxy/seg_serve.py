"""分片服务（阶段 3 从 hls_race.py 拆出）。

分片流式转发、CDN 直连绕行、缓存/tee 命中服务、seg/compact 实现。
路由注册仍在 hls_race（保持路由表顺序）。
"""
from __future__ import annotations

import asyncio
import os
import re
import time
import urllib.parse

from fastapi import Request
from fastapi.responses import RedirectResponse, Response, StreamingResponse

import httpx
import linepredict
import segprefetch
from fnlog import get_logger
from line_state import (_episode_key, _line_speed, _remember_ep_bitrate, _mark_line_bad, _mid_switch_note_fail,
                        _mid_switch_note_ok, _remember_speed)
from playlist_build import _dduo_strip_referer, _playlist_cache_key
from playlist_cache import _hls_reg_get, _playlist_cache_drop
from probe import (_SEG_TEE, _log_play_stage, _SegTee, _consume_first_seg, _get_state, _now,
                   _parse_range_header, _seg_tee_pump, _set_state)
from seg_support import (_SEG_DUR, _SEG_PREFETCH_TASKS, _seg_kick_prefetch,
                         _seg_prefetch_suppress, _seg_prefetch_want)

_log = get_logger("app")

ONLINE_PREFIX = "/v/media/online"

_FETCH_TOTAL_BUDGET = 60.0
# 非网盘线路（普通 CMS/idj/guoapp）：清单抓取总预算 25s。日志 13 里
# idj-8c04bb3d68c978 线单次 playlist_ms=45764（ConnectTimeout 叠加重试），
# 播放器早在这之前就超时重拉，长预算只是把死线占着连接池和事件循环。
# （main 5989c7e 移植；常量与 _FETCH_TOTAL_BUDGET 同住本模块，play_routes 消费）
_FETCH_TOTAL_BUDGET_FAST = 25.0


def _env_float(name: str, default: float, lo: float, hi: float) -> float:
    try:
        return max(lo, min(hi, float(os.environ.get(name, "") or default)))
    except ValueError:
        _log.debug("env float parse failed %s", name, exc_info=True)
        return default


# 分片卡顿看门狗（批B-4a）：旧流式 read 超时 90s、无无进展截止，
# 源站假死恢复最长 150s 级（90s 流式 + 60s 整段重试），且卡死片
# 不记慢样本、静默换线学不到。现首字节截止 + 无进展 abort，阈值
# 保守防误杀慢线：实测慢源 10~250KB/s、16KB 块间隔 0.06~1.6s，
# 默认首字节 15s / 无进展 20s 留了十倍余量；已知吞吐更低时按
# 块间隔×10 自适应放宽（上限 60s）。env 可调：
# FNM_SEG_FIRST_BYTE_TIMEOUT / FNM_SEG_STALL_TIMEOUT。
_SEG_FIRST_BYTE_TIMEOUT = _env_float(
    "FNM_SEG_FIRST_BYTE_TIMEOUT", 15.0, 1.0, 90.0)
_SEG_STALL_TIMEOUT = _env_float("FNM_SEG_STALL_TIMEOUT", 20.0, 1.0, 90.0)
_SEG_CHUNK_KB = 16.0


def _seg_stall_budget(picked: dict | None, base: float) -> float:
    """无进展/首字节预算：已知吞吐时按 16KB 块间隔×10 放宽，
    不低于 base、不高于 60s。无吞吐数据用 base（保守默认值）。"""
    speed = _line_speed(picked or {})
    if speed and speed > 0:
        return min(60.0, max(base, _SEG_CHUNK_KB / speed * 10.0))
    return base


def _seg_dur_for(request, src_url: str) -> float:
    """按请求路径 mg 查该分片 EXTINF；request 缺失/形态异常回 0。"""
    try:
        _parts = [x for x in request.url.path.split("/") if x]
        _mg = _parts[-2] if len(_parts) >= 2 and _parts[-1] == "seg" else ""
        return _SEG_DUR.get((_mg, src_url), 0.0)
    except (AttributeError, TypeError, IndexError):
        return 0.0


def _record_stall_sample(request, picked, src_url: str, dt: float,
                         allow: bool = True) -> None:
    """卡死 abort 记慢样本供静默换线学习（dt=已等待秒数，
    dur=EXTINF，未知为 0 走参考片长口径）。"""
    try:
        if not allow or not picked or not picked.get("line") or dt <= 0:
            return
        _dur = _seg_dur_for(request, src_url)
        linepredict.record_seg(
            picked.get("online_guid", ""),
            int(picked.get("index", 0) or 0),
            picked["line"], dt, dur=_dur)
    except (AttributeError, TypeError, ValueError, ZeroDivisionError):
        _log.debug("stall sample record failed", exc_info=True)


def _err_response(body: str, status: int, code: str,
                  headers: dict | None = None) -> Response:
    """HLS 代理错误响应：带 X-Fnmedia-Error 标记，便于客户端/日志区分
    「源站问题」与「代理自身问题」（借 FongMi/TV Proxy.java 的
    X-TV-Proxy-Error 思路）。

    code 取值与 picked["_fetch_fail_reason"] / picked["_pan_error"] 对齐：
      no_hls_line      没有任何可用 HLS 线路
      fetch_fail       上游清单抓取失败（源站不可达/403/超时）
      no_line_alive    全部线路分片失效
      seg_fail         分片代理异常
    """
    h = {"Cache-Control": "no-store", "X-Fnmedia-Error": code}
    if headers:
        h.update(headers)
    return Response(body, status_code=status, headers=h)


async def _try_stream_segment(request: Request, src_url: str, fwd: dict,
                              picked: dict | None = None):
    """把分片以「边下边传」方式直通；不适用时返回 None，交回整段缓冲老路径。

    为什么：源站实测只有 10~250 KB/s，而一个 3~6 秒的分片有 400 KB~1.9 MB。
    老实现 body = r.content 是**整段下完才回传**，播放器把"整片下载时间"
    （实测 1~12s）当成首字节等待，表现为长时间转圈不起播。改成流式后 TTFB
    等于上游首字节（约 0.3~1.5s），起播/续播都明显更快。

    回退（返回 None）的三种情况：上游 4xx/5xx 或可重试状态码（交回老路径做
    重试与坏线记忆）、分片带 PNG 外壳需整段剥壳、上游带 content-encoding
    （raw 流不能直接透传给客户端）。
    """
    from app import _is_pansou_line_name, _safe_response_headers, ext_client  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    client = ext_client(request)
    # 连接超时必须短：源站偶尔 TCP 都连不上，等默认 30s 才回退会让播放器干等半分钟。
    # 读超时给宽松值——慢源是"能连上但很慢"，不能因此判死。
    tmo = httpx.Timeout(connect=8.0, read=90.0, write=30.0, pool=10.0)
    try:
        # 注意：httpx 的 send() 不接受 timeout 参数，超时必须挂在 request 上
        req = client.build_request("GET", src_url, headers=fwd, timeout=tmo)
        rs = await client.send(req, stream=True)
    except Exception as exc:  # noqa: BLE001
        _log.info("seg stream open fail %s，回退整段重试", type(exc).__name__)
        return None
    if rs.status_code >= 400:
        await rs.aclose()
        return None
    enc = (rs.headers.get("content-encoding") or "identity").lower()
    if enc not in ("", "identity"):
        await rs.aclose()
        return None
    # 显式 16KB 块：httpx aiter_raw 攒满 chunk_size 才交付，64KB
    # 在 57KB/s 慢源上首块要等 1.1s；16KB 降到约 0.3s 且块大小可控，
    # 让 pump/uvicorn 高频小写。流式内不另加重试：开流失败/>=400/
    # 首块失败已回退整段路径 tries=4 带退避重试，流式内再重试只会
    # 重复回源并延迟坏线记忆，首字节前也无收益。
    it = rs.aiter_raw(chunk_size=16 * 1024)
    _first_t0 = time.monotonic()
    try:
        first = await asyncio.wait_for(
            it.__anext__(),
            timeout=_seg_stall_budget(picked, _SEG_FIRST_BYTE_TIMEOUT))
    except StopAsyncIteration:
        first = b""
    except TimeoutError:
        # 首字节截止：记慢样本后回退整段路径（正常慢源首字节远
        # 低于阈值，不受影响；假死源不再干等 90s read 超时）。
        _dt = time.monotonic() - _first_t0
        _log.info("seg first-byte stall abort: line=%s host=%s dt=%.1fs",
                  (picked or {}).get("line"),
                  urllib.parse.urlsplit(src_url).netloc, _dt)
        _record_stall_sample(
            request, picked, src_url, _dt,
            allow=not (picked and picked.get("line")
                       and _is_pansou_line_name(picked["line"])))
        await rs.aclose()
        return None
    except Exception:  # noqa: BLE001
        _log.debug("_try_stream_segment failed", exc_info=True)
        await rs.aclose()
        return None
    if first[:8] == b"\x89PNG\r\n\x1a\n":
        # PNG 外壳分片必须整段还原，交回老路径处理
        await rs.aclose()
        return None
    # 预取下一片不在首块就踢：慢 CDN 上预取与当前片双倍抢带宽，
    # 当前片吞吐腰斩，表现为播 1-2 秒转圈（日志真分片 16~89s）。
    # 等当前片流到 70%（无 Content-Length 则下完）再踢，播放器
    # 缓冲已基本建立，预取只用剩余带宽。
    _kick_mg = ""
    if _seg_prefetch_want(request, picked):
        _parts = [x for x in request.url.path.split("/") if x]
        _kick_mg = _parts[-2] if len(_parts) >= 2 and _parts[-1] == "seg" else ""
    _kick_done = [False]
    _pump_t0 = [0.0]

    def _maybe_kick(nbytes: int, total: int, force: bool = False):
        if _kick_done[0] or not _kick_mg:
            return
        if force or (total > 0 and nbytes >= total * 0.7):
            _kick_done[0] = True
            _dt = time.time() - _pump_t0[0] if _pump_t0[0] else 0.0
            _speed = nbytes / 1024.0 / _dt if _dt > 0.05 else 0.0
            _seg_kick_prefetch(request, _kick_mg, src_url, fwd,
                               picked, _speed, total or nbytes)
    h = _safe_response_headers(rs.headers, {"content-security-policy"})
    h["Access-Control-Allow-Origin"] = "*"
    cl = rs.headers.get("content-length")
    if cl:
        h["Content-Length"] = cl

    _total_len = int(cl) if cl and str(cl).isdigit() else 0

    _tee_mg = ""
    _tee_buf = None
    if (segprefetch.enabled() and rs.status_code == 200
            and "range" not in {k.lower() for k in fwd}):
        _path = getattr(getattr(request, "url", None), "path", "") or ""
        _parts = [x for x in _path.split("/") if x]
        _tee_mg = _parts[-2] if len(_parts) >= 2 and _parts[-1] == "seg" else ""
        _claimed = getattr(getattr(request, "state", None),
                           "_seg_claim", None) == (_tee_mg, src_url)
        if _tee_mg and (_claimed
                         or segprefetch.try_begin(_tee_mg, src_url)):
            _tee_buf = bytearray()
        else:
            _tee_mg = ""

    async def pump():
        nonlocal _tee_buf
        nbytes = 0
        t0 = time.time()
        _pump_t0[0] = t0
        completed = False
        stalled = False
        _stall_budget = _seg_stall_budget(picked, _SEG_STALL_TIMEOUT)
        try:
            if first:
                nbytes += len(first)
                if _tee_buf is not None:
                    _tee_buf += first
                _maybe_kick(nbytes, _total_len)
                yield first
            while True:
                try:
                    chunk = await asyncio.wait_for(
                        it.__anext__(), timeout=_stall_budget)
                except StopAsyncIteration:
                    break
                except TimeoutError:
                    # 无进展 abort：截断本片响应，播放器重试/换线；
                    # 慢样本在 finally 记录。正常慢源块间隔远低于
                    # 预算（见 _seg_stall_budget），成功路径不变。
                    stalled = True
                    _log.info(
                        "seg stall abort: line=%s host=%s bytes=%s "
                        "dt=%.1fs budget=%.1fs",
                        (picked or {}).get("line"),
                        urllib.parse.urlsplit(src_url).netloc,
                        nbytes, time.time() - t0, _stall_budget)
                    break
                nbytes += len(chunk)
                if _tee_buf is not None:
                    if len(_tee_buf) + len(chunk) <= 8 * 1024 * 1024:
                        _tee_buf += chunk
                    else:
                        _tee_buf = None  # 超大片放弃入缓存
                _maybe_kick(nbytes, _total_len)
                yield chunk
            completed = not stalled
            if completed:
                _maybe_kick(nbytes, _total_len, force=True)
        finally:
            # 边下边播的同时把这条线的真实吞吐记下来（零额外流量）
            try:
                dt = time.time() - t0
                if nbytes and dt > 0.05:
                    _remember_speed(picked, nbytes / 1024.0 / dt)
                if completed and nbytes:
                    _parts = [x for x in request.url.path.split("/") if x]
                    _mg = _parts[-2] if len(_parts) >= 2 \
                        and _parts[-1] == "seg" else ""
                    _dur = _SEG_DUR.get((_mg, src_url), 0.0)
                    if _dur > 0:
                        _remember_ep_bitrate(
                            picked, nbytes / 1024.0 / _dur)
            except Exception:
                _log.debug("pump failed", exc_info=True)
                pass
            # 播放中分片耗时（供静默换线决策）：只记完整下完的分片，
            # 播放器中途断开的不记，避免把断流误判成慢线
            if completed:
                try:
                    dt = time.time() - t0
                    if dt > 8 and nbytes:
                        _parts2 = [x for x in request.url.path.split("/") if x]
                        _mg2 = _parts2[-2] if len(_parts2) >= 2 \
                            and _parts2[-1] == "seg" else ""
                        _dur2 = _SEG_DUR.get((_mg2, src_url), 0.0)
                        _sp2 = nbytes / 1024.0 / dt
                        _br2 = nbytes / 1024.0 / _dur2 if _dur2 > 0 else 0.0
                        _log.info("seg slow: line=%s host=%s bytes=%s "
                                  "dt=%.1fs KB/s=%.0f dur=%.1fs "
                                  "bitrateKB/s=%.0f ratio=%.2f "
                                  "ratio_dt_dur=%.2f",
                                  (picked or {}).get("line"),
                                  urllib.parse.urlsplit(src_url).netloc,
                                  nbytes, dt, _sp2, _dur2, _br2,
                                  _sp2 / _br2 if _br2 > 0 else 0.0,
                                  dt / _dur2 if _dur2 > 0 else 0.0)
                    # （抄上游 v1.1.0 app.py:7404：PanSou 手动线不计入线路测速统计。）
                    if picked and picked.get("line") and nbytes and dt > 0 \
                            and not _is_pansou_line_name(picked["line"]):
                        linepredict.record_seg(
                            picked.get("online_guid", ""),
                            int(picked.get("index", 0) or 0),
                            picked["line"], dt,
                            dur=_seg_dur_for(request, src_url))
                except Exception:
                    _log.debug("pump record_seg failed", exc_info=True)
                    pass
            if stalled:
                _record_stall_sample(
                    request, picked, src_url, time.time() - t0,
                    allow=not (picked and picked.get("line")
                               and _is_pansou_line_name(picked["line"])))
            if _tee_mg:
                try:
                    if completed and _tee_buf:
                        segprefetch.put(_tee_mg, src_url, 200, h,
                                        bytes(_tee_buf))
                finally:
                    segprefetch.end(_tee_mg, src_url)
            await rs.aclose()

    return StreamingResponse(
        pump(), status_code=rs.status_code, headers=h,
        media_type=rs.headers.get("content-type") or "video/mp2t")


# ---- 分片 CDN 直连绕行（v1.2.8）----
# 满足全部条件才 302：开关开 + host 命中白名单 + 非加密分片 + 该线路不需要
# 服务端补任何请求头（Referer/Cookie/UA）。任何一条不满足就照旧代理——
# 各 CDN 对 302/Range/防盗链行为不一致，宁可多走服务器也不能让播放断掉。
def _seg_direct_enabled() -> bool:
    try:
        from app import config
        return bool(config.read("seg_direct_enabled", False))
    except Exception:
        _log.debug("_seg_direct_enabled failed", exc_info=True)
        return False


# 302 直连累计次数（进程内，供 install-check 展示「到底有没有生效」）
_SEG_DIRECT_HITS = 0
# 白名单 tuple 缓存：(config.revision, hosts)
_SEG_DIRECT_HOSTS_CACHE: tuple[int, tuple[str, ...]] = (-1, ())


def _seg_direct_hosts() -> tuple[str, ...]:
    """直连 host 白名单（按配置代际缓存）。

    每发一个分片都会问一次，而 ``config.read`` 对 list 会 deepcopy，再清洗
    去重就是白烧。这里按 ``config.revision`` 缓存，配置一改立即失效。
    测试里打了 ``config.read`` 补丁时（已非原方法）退化为不缓存，语义不变。
    """
    global _SEG_DIRECT_HOSTS_CACHE
    rev = -1
    try:
        from app import config
        from config import Config as _Config
        if (getattr(type(config), "read", None) is _Config.read
                and "read" not in getattr(config, "__dict__", {})):
            rev = int(getattr(config, "revision", -1))
        if rev >= 0:
            cached_rev, cached = _SEG_DIRECT_HOSTS_CACHE
            if cached_rev == rev:
                return cached
    except Exception:  # noqa: BLE001
        _log.debug("_seg_direct_hosts cache probe failed", exc_info=True)
    try:
        from app import config
        raw = config.read("seg_direct_hosts", []) or []
        if isinstance(raw, str):
            raw = [x for x in raw.replace("\n", ",").split(",")]
        out = []
        for item in raw:
            h = str(item or "").strip().lower().lstrip(".")
            if h and "/" not in h:
                out.append(h)
        hosts = tuple(dict.fromkeys(out))
        if rev >= 0:
            _SEG_DIRECT_HOSTS_CACHE = (rev, hosts)
        return hosts
    except Exception:
        _log.debug("_seg_direct_hosts failed", exc_info=True)
        return ()


def _seg_direct_ok(src_url: str, picked_headers: dict, request: Request) -> bool:
    """分片能否直接 302 到 CDN（不经过本服务转发）。"""
    try:
        if not _seg_direct_enabled():
            return False
        if request.query_params.get("dec") == "1":
            return False  # 加密分片必须服务端解密
        hosts = _seg_direct_hosts()
        if not hosts:
            return False
        host = urllib.parse.urlsplit(src_url).netloc.lower().split(":", 1)[0]
        if not any(host == h or host.endswith("." + h) for h in hosts):
            return False
        # 只需要 Range（播放器自己会带）；其余头说明源站要 Referer/Cookie，
        # 302 后客户端不会补，必然 403。
        for key in (picked_headers or {}):
            if str(key).lower() != "range":
                return False
        return True
    except Exception:
        _log.debug("_seg_direct_ok failed", exc_info=True)
        return False


def _seg_cache_want(request, picked) -> bool:
    """验活/预取缓存命中资格：Range 播放器也可命中（切片应答）；
    与 _seg_prefetch_want 的区别是后者管「踢下一片预取」，仍排除
    Range 且保留 70% 让路。"""
    return bool(segprefetch.enabled() and request is not None
                and request.method == "GET"
                and not (picked or {}).get("pan"))


def _range_416(hdrs, total: int):
    h = {k: v for k, v in (hdrs or {}).items()
         if str(k).lower() not in ("content-length", "content-range")}
    h["Access-Control-Allow-Origin"] = "*"
    h["Accept-Ranges"] = "bytes"
    h["Content-Range"] = f"bytes */{int(total or 0)}"
    h["Content-Length"] = "0"
    return Response(content=b"", status_code=416, headers=h)


def _cached_seg_response(request, hdrs, body: bytes):
    """完整缓存体应答：Range 切片 206 / 不可满足 416 / 整片 200。
    dec=1 时缓存已是明文，忽略 Range 整片回（旧语义）。"""
    h = {k: v for k, v in (hdrs or {}).items()
         if str(k).lower() not in ("content-length", "content-range")}
    h["Access-Control-Allow-Origin"] = "*"
    h["Accept-Ranges"] = "bytes"
    if "content-type" not in {k.lower() for k in h}:
        h["Content-Type"] = "video/mp2t"
    total = len(body)
    parsed = None
    if request.query_params.get("dec") != "1":
        parsed = _parse_range_header(request.headers.get("range", ""), total)
    if parsed == "unsatisfiable":
        return _range_416(h, total)
    if isinstance(parsed, tuple):
        start, end = parsed
        chunk = body[start:end + 1]
        h["Content-Range"] = f"bytes {start}-{end}/{total}"
        h["Content-Length"] = str(len(chunk))
        return Response(content=chunk, status_code=206, headers=h)
    h["Content-Length"] = str(total)
    return Response(content=body, status_code=200, headers=h)


async def _serve_seg_tee(tee: _SegTee, request, mg, src_url, picked, fwd):
    """播放器接力验活下载：边下边播，不重复回源。失败回 None
    交回正常取流（仅失败时才可能重复流量）。"""
    if tee.error and tee.done:
        return None
    if tee.needs_transform:
        # dec/PNG 必须整片变换后才能给播放器：等下载完成命中缓存，
        # 与旧 dec 整段缓冲同延迟，但流量只抓一遍。
        try:
            async with tee.cond:
                await asyncio.wait_for(
                    tee.cond.wait_for(lambda: tee.done), timeout=90.0)
        except asyncio.TimeoutError:
            return None
        if tee.error or tee.final_body is None:
            return None
        return _cached_seg_response(request, tee.headers, tee.final_body)
    parsed = None
    if request.query_params.get("dec") != "1":
        parsed = _parse_range_header(request.headers.get("range", ""),
                                     tee.total)
    if parsed == "unsatisfiable":
        return _range_416(tee.headers, tee.total or 0)
    if isinstance(parsed, tuple) and parsed[0] == "suffix":
        # 后缀段需知总长：等完成再切片
        try:
            async with tee.cond:
                await asyncio.wait_for(
                    tee.cond.wait_for(lambda: tee.done), timeout=90.0)
        except asyncio.TimeoutError:
            return None
        if tee.error or tee.final_body is None:
            return None
        return _cached_seg_response(request, tee.headers, tee.final_body)
    start, end = parsed if isinstance(parsed, tuple) else (0, None)
    if end is None and tee.total is not None:
        end = tee.total - 1
    h = {k: v for k, v in (tee.headers or {}).items()
         if str(k).lower() not in ("content-length", "content-range")}
    h["Access-Control-Allow-Origin"] = "*"
    h["Accept-Ranges"] = "bytes"
    if "content-type" not in {k.lower() for k in h}:
        h["Content-Type"] = "video/mp2t"
    status = 200
    if isinstance(parsed, tuple) and tee.total is not None:
        status = 206
        h["Content-Range"] = f"bytes {start}-{end}/{tee.total}"
        h["Content-Length"] = str(end - start + 1)
    elif tee.total is not None and start == 0:
        h["Content-Length"] = str(tee.total)

    async def gen():
        offset = start
        kicked = False
        while True:
            avail = len(tee.buf)
            limit = avail if end is None else min(avail, end + 1)
            if offset < limit:
                chunk = bytes(tee.buf[offset:limit])
                offset += len(chunk)
                # 预取下一片仍守 70% 让路：当前片下到 70% 才踢
                if (not kicked and _seg_prefetch_want(request, picked)
                        and tee.total and offset >= tee.total * 0.7):
                    kicked = True
                    _dt = time.monotonic() - tee.t0
                    _sp = len(tee.buf) / 1024.0 / _dt if _dt > 0.05 else 0.0
                    _seg_kick_prefetch(request, mg, src_url, fwd,
                                       picked, _sp, tee.total or 0)
                yield chunk
                continue
            if tee.done:
                break
            try:
                async with tee.cond:
                    await asyncio.wait_for(
                        tee.cond.wait_for(
                            lambda: len(tee.buf) > offset or tee.done),
                        timeout=30.0)
            except asyncio.TimeoutError:
                break
        if not kicked and _seg_prefetch_want(request, picked) \
                and not tee.error:
            _dt = time.monotonic() - tee.t0
            _sp = len(tee.buf) / 1024.0 / _dt if _dt > 0.05 else 0.0
            _seg_kick_prefetch(request, mg, src_url, fwd,
                               picked, _sp, tee.total or 0)

    return StreamingResponse(gen(), status_code=status, headers=h,
                             media_type=h.get("Content-Type",
                                              "video/mp2t"))


async def hls_seg_impl(mg: str, request: Request):
    _t0 = time.monotonic()
    _set_state(request, _play_stages={})
    _is_first = False
    try:
        from app import b64d as _b64d
        _is_first = _consume_first_seg(
            mg, _b64d(request.query_params.get("u", "")))
    except (ImportError, AttributeError, TypeError, ValueError):
        _log.debug("first seg consume failed", exc_info=True)
    resp = await _hls_seg_inner(mg, request)
    _total = (time.monotonic() - _t0) * 1000
    _picked = _get_state(request, "_failover_picked") \
        or _get_state(request, "_stage_picked")
    _src = _get_state(request, "_seg_source", "") or ""
    _log_play_stage(
        "seg", mg, _picked, request,
        placeholder=bool(resp.headers.get("X-fnmedia-Placeholder")),
        total_ms=_total, first_byte_ms=_total,
        outcome=f"{resp.status_code}" + (f":{_src}" if _src else "")
        + (":first" if _is_first else ""))
    return resp


async def _hls_seg_inner(mg: str, request: Request):
    from app import _RETRY_STATUS, _await_pending_chart, _chart_key_open, _denied_lib_response, _is_pansou_line_name, _online_target_viewable, _pick_episode, _safe_response_headers, _try_stream_segment, _viewer_ctx, app, b64d, chart_guid_by_media, ext_get_retry  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    u = request.query_params.get("u", "")
    try:
        src_url = b64d(u)
    except Exception:
        _log.debug("hls_seg failed", exc_info=True)
        return Response("bad u", status_code=400)
    # SSRF：任意构造 seg?u= 也须过私网判定（字面+DNS），在查缓存/
    # 直连/流式/预取前拦截；白名单/fake-ip 口径见 netutil。
    import netutil as _netutil
    try:
        await _netutil.validate_public_http_url_async(src_url)
    except _netutil.BlockedUrlError:
        _log.debug("hls_seg blocked url", exc_info=True)
        return Response("blocked url", status_code=403)
    await _await_pending_chart(mg)
    picked = _pick_episode(mg, request)
    # P0-3：已知在线标题但打不开任一归属库时直接 -6（403）；未解析出
    # 目标时沿用原有逻辑（与 item_detail 的季/集节点口径一致，淘汰后
    # 拒绝会误伤断点续播类直达；未绑定榜单片则只在榜单库关闭时拒绝）。
    if picked is not None:
        if _online_target_viewable(request, picked, mg, _ctx=_viewer_ctx(request)) is False:
            return _denied_lib_response(status_code=403)
    else:
        chart_g = chart_guid_by_media(mg)
        if chart_g and not _chart_key_open(request, chart_g, _ctx=_viewer_ctx(request)):
            return _denied_lib_response(status_code=403)
    _set_state(request, _stage_picked=picked, _seg_source="upstream")
    headers = picked["headers"] if picked else {}
    # 透传 Range（播放器 seek）
    fwd = dict(headers)
    # >>> PRIVATE:PAN
    # 网盘转码档（mkv 等不直出的源）的 HLS 分片在夸克/UC CDN 上，必须带对应网盘
    # 登录 Cookie（裸取 412）。picked 可能已脱离线路上下文，这里按 URL 域名兜底注入。
    try:
        _host = urllib.parse.urlsplit(src_url).netloc.lower()
        if _host.endswith("drive.quark.cn") or _host.endswith(".quark.cn"):
            import pan as _panq
            fwd["Cookie"] = _panq.auth_cookie_or_raise()
            fwd.setdefault("Referer", "https://pan.quark.cn/")
        elif _host.endswith(".uc.cn"):
            import panuc as _panu
            fwd["Cookie"] = _panu.auth_cookie_or_raise()
            fwd.setdefault("Referer", "https://drive.uc.cn/")
    except Exception:
        _log.debug("hls_seg failed", exc_info=True)
        pass
    # <<< PRIVATE:PAN
    # 加密 HLS 由本服务解密：不能按密文转发任意字节 Range，需完整拉取后回传纯 TS。
    if request.query_params.get("dec") == "1":
        fwd.pop("Range", None)
    # >>> PRIVATE:DDUO
    if _dduo_strip_referer(picked):
        # 多多解出的真实 CDN 鉴权直链：带外站 Referer 会 403
                fwd.pop("Referer", None)
    # <<< PRIVATE:DDUO
    if "range" in request.headers and request.query_params.get("dec") != "1":
        fwd["Range"] = request.headers["range"]
    # 验活/预取缓存命中（含 Range 切片、验活 tee 接力）：排在 CDN
    # 直连之前，已下载的整片不再让播放器去 CDN 重抓一遍。
    if _seg_cache_want(request, picked):
        _tee = _SEG_TEE.get((mg, src_url))
        if _tee is not None:
            _tee_resp = await _serve_seg_tee(
                _tee, request, mg, src_url, picked, fwd)
            if _tee_resp is not None:
                _set_state(request, _seg_source="verify-tee")
                segprefetch.mark_join()
                return _tee_resp
        _is_range = "range" in request.headers
        # Range 命中不消费缓存（peek）：探段后整片拉取还能再命中；
        # 整片命中消费（take）并接力预取下一片。
        _hit = segprefetch.peek(mg, src_url) if _is_range \
            else segprefetch.take(mg, src_url)
        if _hit is not None:
            if _seg_prefetch_want(request, picked):
                _seg_kick_prefetch(request, mg, src_url, fwd, picked)
            _set_state(request, _seg_source="cache-range" if _is_range
                       else "cache")
            _status, _hdrs, _body = _hit
            return _cached_seg_response(request, _hdrs, _body)
        if segprefetch.is_inflight(mg, src_url) \
                and (mg, src_url) not in _SEG_PREFETCH_TASKS:
            # 同片已有用户在流式回源（single-flight）：等其入缓存后
            # 共享命中，不重复回源；超时/失败再走正常取流。
            segprefetch.mark_join()
            for _ in range(100):
                await asyncio.sleep(0.05)
                _hit = segprefetch.peek(mg, src_url)
                if _hit is not None:
                    _set_state(request, _seg_source="cache-join")
                    return _cached_seg_response(request, _hit[1], _hit[2])
                if not segprefetch.is_inflight(mg, src_url):
                    break
        if segprefetch.is_inflight(mg, src_url):
            # 非 tee 的普通预取在飞：播放器已在等，取消预取立即
            # 流式回源（旧 join 语义），避免等整片缓冲。
            segprefetch.mark_join()
            # join 取消=预取没赶上播放器，已下字节丢弃：熔断该线预取
            _seg_prefetch_suppress(picked, src_url)
            _pt = _SEG_PREFETCH_TASKS.pop((mg, src_url), None)
            if _pt is not None and not _pt.done():
                _pt.cancel()
            segprefetch.end(mg, src_url)
    # 分片 CDN 直连绕行：白名单内、无需服务端补头的普通分片直接 302，
    # 服务器不转发字节。网盘/T4/多多鉴权线一律不走（它们依赖服务端补头）。
    if (request.query_params.get("dec") != "1"
            and not (picked or {}).get("pan")
            and not (picked or {}).get("t4")
            and not _dduo_strip_referer(picked)
            and _seg_direct_ok(src_url, headers, request)):
        global _SEG_DIRECT_HITS
        _SEG_DIRECT_HITS += 1
        _set_state(request, _seg_source="direct302")
        return RedirectResponse(
            src_url, status_code=302,
            headers={"Cache-Control": "no-store",
                     "Access-Control-Allow-Origin": "*",
                     "X-fnmedia-Seg-Direct": "1"})
    # 起播速度优先：普通分片走流式直通（见 _try_stream_segment）。
    # 加密分片 dec=1 由本服务解密、Range 请求要按字节回传，两者仍走整段缓冲老路径。
    if request.query_params.get("dec") != "1":
        # single-flight 登记提前到回源前：同片并发后来者等缓存共享，
        # 不再各自回源（登记失败=已有 leader/预取在飞）。
        if (_seg_cache_want(request, picked)
                and "range" not in request.headers):
            if segprefetch.try_begin(mg, src_url):
                _set_state(request, _seg_claim=(mg, src_url))
            elif (mg, src_url) not in _SEG_PREFETCH_TASKS:
                segprefetch.mark_join()
                for _ in range(160):
                    await asyncio.sleep(0.05)
                    _hit = segprefetch.peek(mg, src_url)
                    if _hit is not None:
                        _set_state(request, _seg_source="cache-join")
                        return _cached_seg_response(
                            request, _hit[1], _hit[2])
                    if not segprefetch.is_inflight(mg, src_url):
                        break
        _streamed = await _try_stream_segment(request, src_url, fwd, picked)
        if _streamed is None and getattr(
                getattr(request, "state", None), "_seg_claim", None):
            segprefetch.end(mg, src_url)  # 流式回退缓冲路径，释放登记
        if _streamed is not None:
            _set_state(request, _seg_source="stream")
            return _streamed
    _seg_t0 = time.time()
    try:
        # 分片在播放中途持续拉取，对瞬时抖动必须重试，否则单次失败播放器直接报错。
        # 总耗时封顶 60 秒（2A/P1-D5），不再按 4×30 秒累到 120 秒。
        r = await ext_get_retry(request, src_url, fwd, tries=4, timeout=30.0,
                                deadline=asyncio.get_running_loop().time() + _FETCH_TOTAL_BUDGET)
    except Exception as exc:
        _log.warning("seg fetch fail %s %s", type(exc).__name__,
                     urllib.parse.urlsplit(src_url).netloc)
        return _err_response(f"seg fail {type(exc).__name__}", 502,
                             "seg_fail")
    body = r.content
    _set_state(request, _seg_source="buffered")
    if r.status_code == 403 and picked:
        # 分片 403：失效 idj resolved + 清单缓存，下次 main 重解
        # 重建，不让播放器在过期签名上反复撞。
        try:
            from play_proxy import invalidate_idj_resolved
            invalidate_idj_resolved(picked)
            _playlist_cache_drop(_playlist_cache_key(picked))
        except (ImportError, AttributeError, TypeError, ValueError):
            _log.debug("seg 403 invalidate failed", exc_info=True)
    # 整段缓冲路径（Range/dec 播放器）也记实测吞吐与码率：
    # 旧实现只有流式 pump 记速度，Range 播放器永远量不到吞吐，
    # idj 慢线判定无数据。Range 段字节数按实际回包计。
    try:
        _dt = time.time() - _seg_t0
        if picked and r.status_code in (200, 206) and body and _dt > 0.05:
            _remember_speed(picked, len(body) / 1024.0 / _dt)
            _dur = _SEG_DUR.get((mg, src_url), 0.0)
            if _dur > 0 and r.status_code == 200:
                _remember_ep_bitrate(picked, len(body) / 1024.0 / _dur)
            elif _dur > 0 and r.status_code == 206:
                # Range 整片：用 Content-Range 总长算码率，否则
                # idj 慢线判定永远缺码率、永不自动换线
                _cr = r.headers.get("content-range", "")
                _tot = _cr.rsplit("/", 1)[-1].strip()
                if _tot.isdigit() and int(_tot) > 0:
                    _remember_ep_bitrate(
                        picked, int(_tot) / 1024.0 / _dur)
    except (AttributeError, TypeError, ValueError, ZeroDivisionError):
        _log.debug("seg buffered speed record failed", exc_info=True)
    # 当前片回源成功后预取下一片（AES 线在后台用下一片自身 iv 解密）。
    if r.status_code in (200, 206) and _seg_prefetch_want(request, picked):
        _dt2 = time.time() - _seg_t0
        _sp2 = len(body) / 1024.0 / _dt2 if body and _dt2 > 0.05 else 0.0
        _seg_kick_prefetch(request, mg, src_url, fwd, picked,
                           _sp2, len(body or b""))
    # 播放中分片耗时（供静默换线决策）：整段缓冲回退路径同样记录完整下载耗时。
    # （抄上游 v1.1.0 app.py:7404：PanSou 手动线不计入线路测速统计。）
    try:
        if picked and picked.get("line") and r.status_code < 400 and body \
                and not _is_pansou_line_name(picked["line"]):
            linepredict.record_seg(
                picked.get("online_guid", ""),
                int(picked.get("index", 0) or 0),
                picked["line"], time.time() - _seg_t0,
                dur=_SEG_DUR.get((mg, src_url), 0.0))
    except Exception:
        _log.debug("hls_seg record_seg failed", exc_info=True)
        pass
    # 服务端解密 AES-128 HLS 分片：m3u8 已移除 EXT-X-KEY，这里把密文 TS 解成纯 TS，
    # 并强制按完整 200 内容返回（密文 206 不能直接解密/拼接）。
    decrypt_resp_status = r.status_code
    if request.query_params.get("dec") == "1":
        try:
            import quality as _quality
            key = bytes.fromhex(b64d(request.query_params.get("k", "")))
            ivhex = b64d(request.query_params.get("iv", ""))
            iv = bytes.fromhex(ivhex)
            if len(key) == 16 and len(iv) == 16:
                dec = await _quality._aes_cbc_decrypt(body, key, iv)
                if dec and len(dec) >= 188 and dec[0] == 0x47:
                    body = dec
                    decrypt_resp_status = 200
        except Exception as exc:
            _log.warning("seg decrypt fail: %s", type(exc).__name__)
    ctype = r.headers.get("content-type", "")
    unwrapped = False
    # 部分源把真实 TS 分片伪装成「1×1 PNG 头 + TS」。剥掉 PNG 外壳
    # 还原成纯 TS，飞牛播放器才能正常解码（通用兼容，对所有源生效）
    if body[:8] == b"\x89PNG\r\n\x1a\n":
        try:
            import quality
            payload, _ = quality._unwrap_segment(body)
            if payload is not body:
                body = payload
                ctype = "video/mp2t"
                unwrapped = True
        except Exception:
            _log.debug("hls_seg failed", exc_info=True)
            pass
    drop = {"content-security-policy"}
    if request.query_params.get("dec") == "1":
        # 已在服务端解密并返回完整纯 TS：旧的 Range/content-range 必须移除，
        # 否则严格客户端会因 200 + Content-Range/Accept-Ranges 语义矛盾拒绝该分片。
        drop.update({"content-range", "accept-ranges"})
    if unwrapped:
        drop.add("content-type")
    h = _safe_response_headers(r.headers, drop)
    h["Access-Control-Allow-Origin"] = "*"
    h["Content-Length"] = str(len(body))
    if unwrapped or "content-type" not in {k.lower() for k in h}:
        h["Content-Type"] = ctype or "video/mp2t"
    if r.status_code in _RETRY_STATUS:
        _log.warning("seg upstream %s %s", r.status_code,
                     urllib.parse.urlsplit(src_url).netloc)
    return Response(content=body, status_code=decrypt_resp_status, headers=h)


async def hls_compact_impl(mg: str, request: Request):
    """紧凑分片：清单只带 r=<注册表ID>&i=<序号>，真实 CDN（夸克/UC 等）地址留
    在服务端。用于签名分片超长、清单过大的转码 HLS，规避外网网关 URL/体积限制。"""
    from app import _safe_response_headers, app, ext_get_retry  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    rid = request.query_params.get("r", "")
    try:
        idx = int(request.query_params.get("i", "0"))
    except ValueError:
        idx = 0
    src_url = _hls_reg_get(rid, idx)
    if not src_url:
        return Response("expired", status_code=410)
    fwd: dict = {}
    # 网盘 CDN 分片必须带登录 Cookie（裸取 412），按域名兜底注入
    # >>> PRIVATE:PAN
    try:
        host = urllib.parse.urlsplit(src_url).netloc.lower()
        if host.endswith("drive.quark.cn") or host.endswith(".quark.cn"):
            import pan as _panq
            fwd["Cookie"] = _panq.auth_cookie_or_raise()
            fwd["Referer"] = "https://pan.quark.cn/"
        elif host.endswith(".uc.cn"):
            import panuc as _panu
            fwd["Cookie"] = _panu.auth_cookie_or_raise()
            fwd["Referer"] = "https://drive.uc.cn/"
    except Exception:
        _log.debug("hls_compact failed", exc_info=True)
        pass
    # <<< PRIVATE:PAN
    if request.headers.get("range"):
        fwd["Range"] = request.headers["range"]
    try:
        # 分片总耗时封顶 60 秒（2A/P1-D5），不再按 4×30 秒累到 120 秒。
        r = await ext_get_retry(request, src_url, fwd, tries=4, timeout=30.0,
                                deadline=asyncio.get_running_loop().time() + _FETCH_TOTAL_BUDGET)
    except Exception as exc:  # noqa: BLE001
        _log.warning("hls compact seg fail %s", type(exc).__name__)
        return Response("seg fail", status_code=502)
    body = r.content
    ctype = r.headers.get("content-type", "")
    if body[:8] == b"\x89PNG\r\n\x1a\n":
        try:
            import quality
            payload, _ = quality._unwrap_segment(body)
            if payload is not body:
                body, ctype = payload, "video/mp2t"
        except Exception:
            _log.debug("hls_compact failed", exc_info=True)
            pass
    h = _safe_response_headers(r.headers, {"content-security-policy"})
    h["Access-Control-Allow-Origin"] = "*"
    h["Content-Length"] = str(len(body))
    h.setdefault("Content-Type", ctype or "video/mp2t")
    return Response(content=body, status_code=r.status_code, headers=h)


# ------------------------------------------------------------- 海报代理
