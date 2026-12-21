"""分片预取与占位（阶段 3 从 hls_race.py 拆出）。

单步预取准入/熔断/任务，占位清单/总预算/占位分片响应。
placeholder_ts 路由注册仍在 hls_race（保持路由表顺序），实现在此。
"""
from __future__ import annotations

import asyncio
import re
import time
import urllib.parse
from pathlib import Path

from fastapi import Request
from fastapi.responses import FileResponse, RedirectResponse, Response

import segprefetch
from line_state import _SPEED_GOOD, _ep_bitrate, _line_known_slow, _line_speed
from fnlog import get_logger

_log = get_logger("app")

ONLINE_PREFIX = "/v/media/online"

_SEG_DUR: dict[tuple, float] = {}


def _now() -> float:
    return time.monotonic()


# ===== 分片单步预取（上游 1.4.30/1.4.31 适配）=====
# 当前片回源成功后后台拉下一片（含 AES 线后台解密入缓存），命中接力。
# 起播路径零改动：预取只在当前片已成功（流式首块/整段取回）后启动，
# 有界并发（默认 2，FNM_SEG_PREFETCH_CONCURRENCY 夹 1..4）防打爆源站，
# 失败只记日志。Range/网盘线不预取不命中；竞速选线路径不触碰。
_SEG_PREFETCH_SEM = None
_SEG_PREFETCH_TASKS: dict = {}
# 修 bug「慢线预取抢带宽反复缓冲」：源站吞吐低于码率时，70% 踢预取
# 仍与当前片尾段双倍抢带宽；预取整片 12s deadline 到点丢弃、播放器
# 再重下，周期性浪费。准入：实测吞吐须 >=1.4 倍码率（计时不含首块等待，留余量）（无码率时
# >=_SPEED_GOOD）；预取超时/失败后该线熔断 10 分钟不再预取。
_SEG_PREFETCH_SUPPRESS: dict[str, float] = {}
_SEG_PREFETCH_SUPPRESS_TTL = 600.0


def _prefetch_suppress_key(picked, url: str) -> str:
    line = str((picked or {}).get("line") or "")
    host = urllib.parse.urlsplit(url or "").netloc.lower()
    return f"{line}|{host}"


def _seg_prefetch_admitted(picked, mg: str, cur_url: str,
                           speed_kbps: float = 0.0,
                           total_bytes: int = 0) -> bool:
    key = _prefetch_suppress_key(picked, cur_url)
    until = _SEG_PREFETCH_SUPPRESS.get(key, 0.0)
    if until and _now() < until:
        return False
    if until:
        _SEG_PREFETCH_SUPPRESS.pop(key, None)
    og = str((picked or {}).get("online_guid") or "")
    line = str((picked or {}).get("line") or "")
    if og and line and _line_known_slow(
            og, (picked or {}).get("index", 0), line):
        return False
    speed = float(speed_kbps or 0.0) or _line_speed(picked or {})
    bitrate = _ep_bitrate(og, (picked or {}).get("index", 0), line) \
        if og and line else 0.0
    if not bitrate and total_bytes:
        dur = _SEG_DUR.get((mg, cur_url), 0.0)
        if dur > 0:
            bitrate = total_bytes / 1024.0 / dur
    if speed > 0 and bitrate > 0:
        return speed >= bitrate * 1.4
    if speed > 0:
        return speed >= _SPEED_GOOD
    return True  # 无实测：允许一次，失败熔断兜底


def _seg_prefetch_suppress(picked, url: str) -> None:
    _SEG_PREFETCH_SUPPRESS[_prefetch_suppress_key(picked, url)] = \
        _now() + _SEG_PREFETCH_SUPPRESS_TTL
    while len(_SEG_PREFETCH_SUPPRESS) > 1000:
        _SEG_PREFETCH_SUPPRESS.pop(
            next(iter(_SEG_PREFETCH_SUPPRESS)), None)


def _seg_prefetch_slots():
    global _SEG_PREFETCH_SEM
    if _SEG_PREFETCH_SEM is None:
        import os as _os
        try:
            _n = int(_os.environ.get("FNM_SEG_PREFETCH_CONCURRENCY", "2"))
        except ValueError:
            _log.debug("seg prefetch concurrency parse failed", exc_info=True)
            _n = 2
        _SEG_PREFETCH_SEM = asyncio.Semaphore(max(1, min(4, _n)))
    return _SEG_PREFETCH_SEM


def _seg_chain_entries(lines):
    """从改写后清单行抽 (上游url, dec参数) 顺序表；紧凑 hls? 行跳过。"""
    from app import b64d
    out = []
    for line in lines or ():
        t = line.strip()
        if not t or t.startswith("#") or "/seg?" not in t:
            continue
        qs = urllib.parse.parse_qs(urllib.parse.urlsplit(t).query)
        if not qs.get("u"):
            continue
        try:
            url = b64d(qs["u"][0])
        except (ValueError, UnicodeDecodeError):
            _log.debug("seg chain decode failed", exc_info=True)
            continue
        dec = None
        if qs.get("dec") == ["1"]:
            dec = {"k": (qs.get("k") or [""])[0],
                   "iv": (qs.get("iv") or [""])[0]}
        out.append((url, dec))
    return out


async def _seg_prefetch_task(request, mg, url, dec, headers,
                             picked=None):
    from app import _safe_response_headers, b64d, ext_get_retry
    try:
        async with _seg_prefetch_slots():
            r = await ext_get_retry(
                request, url, dict(headers or {}), tries=1, timeout=15.0,
                deadline=asyncio.get_running_loop().time() + 12.0)
            try:
                if r.status_code != 200:
                    _seg_prefetch_suppress(picked, url)
                    return
                enc = (r.headers.get("content-encoding")
                       or "identity").lower()
                if enc not in ("", "identity"):
                    _seg_prefetch_suppress(picked, url)
                    return
                body = r.content
                src_headers = r.headers
            finally:
                await r.aclose()
            if dec:
                # AES 线：用下一片自身的 k/iv 后台解密，只缓存明文 TS。
                try:
                    key = bytes.fromhex(b64d(dec.get("k", "")))
                    iv = bytes.fromhex(b64d(dec.get("iv", "")))
                    if len(key) != 16 or len(iv) != 16:
                        return
                    import quality as _quality
                    plain = await _quality._aes_cbc_decrypt(body, key, iv)
                except (ValueError, UnicodeDecodeError, ImportError,
                        AttributeError):
                    _log.debug("seg prefetch decrypt failed", exc_info=True)
                    _seg_prefetch_suppress(picked, url)
                    return
                if not plain or len(plain) < 188 or plain[0] != 0x47:
                    return
                body = plain
                hdrs = {"content-type": "video/mp2t",
                        "cache-control": "public, max-age=3600"}
            else:
                hdrs = _safe_response_headers(
                    src_headers, {"content-security-policy"})
                if body[:8] == b"\x89PNG\r\n\x1a\n":
                    try:
                        import quality as _quality
                        body, _suffix = _quality._unwrap_segment(body)
                    except (ImportError, AttributeError, ValueError):
                        _log.debug("seg prefetch unwrap failed",
                                   exc_info=True)
                        _seg_prefetch_suppress(picked, url)
                        return
                    hdrs["content-type"] = "video/mp2t"
            if body and segprefetch.put(mg, url, 200, hdrs, body):
                segprefetch.mark_prefetched()
    except (httpx.HTTPError, asyncio.TimeoutError, OSError, RuntimeError) \
            as exc:
        # 超时丢弃已消耗带宽：熔断该线预取，避免每片重复浪费
        _seg_prefetch_suppress(picked, url)
        _log.info("seg prefetch suppressed line=%s host=%s err=%s",
                  (picked or {}).get("line"),
                  urllib.parse.urlsplit(url).netloc,
                  type(exc).__name__)
    finally:
        segprefetch.end(mg, url)
        _SEG_PREFETCH_TASKS.pop((mg, url), None)


def _seg_kick_prefetch(request, mg, cur_url, headers, picked=None,
                       speed_kbps: float = 0.0, total_bytes: int = 0):
    """登记并以 _managed_task 启动下一片预取；同片只允许一次在飞。

    慢线准入不通过直接不踢（见 _seg_prefetch_admitted）。"""
    if not segprefetch.enabled():
        return
    if not _seg_prefetch_admitted(picked, mg, cur_url,
                                  speed_kbps, total_bytes):
        return
    nxt = segprefetch.next_of(mg, cur_url)
    if not nxt:
        return
    url, dec = nxt
    if not segprefetch.try_begin(mg, url):
        return
    fwd = {k: v for k, v in (headers or {}).items()
           if str(k).lower() != "range"}
    try:
        from app import _managed_task
        _SEG_PREFETCH_TASKS[(mg, url)] = _managed_task(
            _seg_prefetch_task(request, mg, url, dec, fwd, picked),
            name="seg-prefetch")
    except (ImportError, RuntimeError):
        _log.debug("seg prefetch kick failed", exc_info=True)
        segprefetch.end(mg, url)


def _seg_prefetch_want(request, picked) -> bool:
    # 修 bug「Range播放器永不预取」：整片 Range（bytes=0-）与普通 GET
    # 同为顺序播放，允许踢预取（慢线由准入判定拦截，不抢带宽）；
    # 中段 seek Range 不踢，避免白下。
    if not (segprefetch.enabled() and request is not None
            and request.method == "GET"
            and not (picked or {}).get("pan")):
        return False
    rng = request.headers.get("range", "")
    return not rng or rng.strip().lower().startswith("bytes=0-")


# ---- 线路未就绪占位视频（上游 v0.2.65；保持播放器存活、线路菜单可切，不弹“播放出错”）----
_PH_DIR = Path(__file__).resolve().parent / "assets" / "placeholder"
_PH_SEG_TS = "_placeholder/placeholder.ts"
_PH_SEG_DUR = 2.0
_PH_WIN = 3  # 直播式滑动窗口分片数（3×2s≈6s：缩短冷片占位后的转正重拉间隔）


def _placeholder_playlist_response(mg: str = "", live: bool = True) -> Response:
    """返回循环提示 HLS（HTTP 200）。飞牛对 4xx/5xx 清单会弹“播放出错”并锁死
    线路菜单；200 的有效 HLS 让播放器停在提示画面、菜单仍可切换。

    用直播式滑动窗口（无 ENDLIST、带 MEDIA-SEQUENCE）：客户端只预取窗口内少数分片
    并周期性重拉 main，后台转存/搜索完成后下一次轮询即可自动切回正片。分片用相对
    路径，相对 /{mg}/main.m3u8 解析为 /{mg}/_placeholder/placeholder.ts。"""
    seq = int(time.time() // int(_PH_SEG_DUR))
    lines = ["#EXTM3U", "#EXT-X-VERSION:3",
             f"#EXT-X-TARGETDURATION:{int(_PH_SEG_DUR)}",
             f"#EXT-X-MEDIA-SEQUENCE:{seq}",
             "#EXT-X-DISCONTINUITY-SEQUENCE:0"]
    for i in range(_PH_WIN):
        lines.append(f"#EXTINF:{_PH_SEG_DUR:.3f},")
        lines.append(f"{_PH_SEG_TS}?n={seq + i}")
    body = "\n".join(lines) + "\n"
    return Response(content=body, media_type="application/vnd.apple.mpegurl",
                    headers={"Cache-Control": "no-store",
                             "Access-Control-Allow-Origin": "*",
                             "X-fnmedia-Placeholder": "1"})


# ---- 占位总预算（2A/P1-D3）----
# 慢线解析失败时占位 HLS 让客户端无限转圈：自首次占位起 90 秒或 30 次
# 轮询后改返 502 + 可读错误，客户端不再无限等待。按「集+线路」记
# （mg|line|index），换线即重新计时；占位只在 _placeholder_or_502
# 这一处出口记账，_placeholder_playlist_response 本身保持纯函数
# （测试直接调用它断言占位内容，不受预算影响）。
_PH_BUDGET_SECONDS = 90.0
_PH_BUDGET_POLLS = 30
_PH_BUDGET_MAX_KEYS = 512
_PH_BUDGET: dict[str, tuple[float, int]] = {}  # key -> (首次占位时间, 已轮询次数)


def _ph_key(mg: str, picked: dict | None) -> str:
    """占位预算 key：mg|line|index；picked 为空时只用 mg。"""
    if not picked:
        return mg
    return f"{mg}|{picked.get('line')}|{picked.get('index', 0)}"


def _placeholder_budget_check(key: str) -> tuple[bool, int, float]:
    """占位预算检查：返回 (是否超限, 已轮询次数, 已耗时秒)。
    首次调用登记起始时间；超限时清掉该 key（下次占位重新计时）。"""
    now = time.time()
    first, polls = _PH_BUDGET.get(key, (now, 0))
    polls += 1
    if now - first > _PH_BUDGET_SECONDS or polls > _PH_BUDGET_POLLS:
        _PH_BUDGET.pop(key, None)
        return True, polls, now - first
    if len(_PH_BUDGET) >= _PH_BUDGET_MAX_KEYS:
        # 容量封顶：删最旧的一批（按起始时间）。
        for k in sorted(_PH_BUDGET, key=lambda k: _PH_BUDGET[k][0])[:64]:
            _PH_BUDGET.pop(k, None)
    _PH_BUDGET[key] = (first, polls)
    return False, polls, now - first


def _placeholder_budget_clear(key: str) -> None:
    """出正片后清掉该 key 的占位记账，下次播放重新计时。"""
    _PH_BUDGET.pop(key, None)


def _placeholder_or_502(mg: str, key: str = "") -> Response:
    """占位 HLS（预算内）或超限 502。key 为空时按 mg 计。"""
    k = key or mg
    exceeded, polls, elapsed = _placeholder_budget_check(k)
    if exceeded:
        _log.info("placeholder budget exceeded: key=%s polls=%s elapsed=%.1fs",
                  k, polls, elapsed)
        return _err_response(
            "线路解析超时（占位已达 90 秒上限），请换线或重试", 502,
            "placeholder_timeout")
    return _placeholder_playlist_response(mg)


def _variant_stream_inf(target: dict, i: int) -> str:
    """生成多线路 master 里单个变体的 EXT-X-STREAM-INF 行。

    BANDWIDTH 必须差异化，否则播放器会把变体合并成一个。同时 **PanSou
    手动线要给全场最低带宽**：它没有真实码率，只有一张占位循环图，一旦带宽
    高于真实线路，自适应码率会主动跳到它，表现为「明明选的是真实线路，画面
    却是网盘占位、切来切去都放不出来」。
    """
    name = _line_display_name(target)
    bw = 1 if target.get("_pansou_manual") else 1000000 + i * 100000
    return (f'#EXT-X-STREAM-INF:BANDWIDTH={bw},'
            f'PROGRAM-ID=1,NAME="{name}"')


def _placeholder_master_response(idx: int = 0) -> Response:
    """线路未就绪时的【master】占位（HTTP 200）。返回单变体，其 main 带 phwait=1，
    hls_main 见到该标记会持续返回占位媒体清单（不挑线路、不报 4xx/5xx），后台绑定/
    找线完成后由后续正常请求自动切回正片。保证任何情况下播放器都不弹“播放出错”、
    线路菜单不被锁死。"""
    q = urllib.parse.urlencode({"index": idx, "phwait": "1"})
    body = ("#EXTM3U\n#EXT-X-VERSION:3\n"
            '#EXT-X-STREAM-INF:BANDWIDTH=1000000,PROGRAM-ID=1,NAME="正在准备线路…"\n'
            f"main.m3u8?{q}\n")
    return Response(content=body, media_type="application/vnd.apple.mpegurl",
                    headers={"Cache-Control": "no-store",
                             "Access-Control-Allow-Origin": "*",
                             "X-fnmedia-Placeholder": "1"})


def _placeholder_ts_response() -> Response:
    p = _PH_DIR / "placeholder.ts"
    if not p.exists():
        return Response("not found", status_code=404)
    return FileResponse(p, media_type="video/mp2t",
                        headers={"Cache-Control": "public, max-age=86400",
                                 "Access-Control-Allow-Origin": "*"})


async def placeholder_ts_impl(mg: str, request: Request):
    # 占位分片被播放器拉取：只有该 mg 已为【网盘线待命/进行中】时才触发搜索+转存。
    # 普通慢线/未绑定也用同一个占位分片，但它们从不 arm 网盘状态，故不会误触发。
    # PanSou 变体 BANDWIDTH=1，自适应码率不会选它，能走到这里拉分片即用户手切网盘线。
    # 导入必须在 try 内、panqr 用法在 PRIVATE:PAN 块内：公开构建剥离
    # panqr.py，try 外 import 会让占位分片直接 500 而不是回退普通占位
    # （2026-12-16 公开版修复）。
    try:
        from app import _pansou_login_qr_png, _pansou_manual_kick, _pansou_manual_state, app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        _st = _pansou_manual_state(mg)
        if _st == "need_login":
            # 网盘未登录：直接在播放画面里出登录二维码（烧进 TS 分片）。
            # kick 负责在扫码成功后自动恢复转存；二维码生成失败则回退普通占位。
            _pansou_manual_kick(mg)
            qr = await _pansou_login_qr_png(mg)
            if qr is not None:
                _png, _name = qr
                # >>> PRIVATE:PAN
                import panqr  # noqa: E402 二维码烧 TS（公开构建剥离）
                ts_bytes = await panqr.build_login_ts_async(
                    _png, f"{_name}登录", "请用对应网盘 App 扫码，登录后自动播放")
                if ts_bytes:
                    return Response(content=ts_bytes, media_type="video/mp2t",
                                    headers={"Cache-Control": "no-store",
                                             "Access-Control-Allow-Origin": "*",
                                             "X-fnmedia-PanLogin": "1"})
                # <<< PRIVATE:PAN
        elif _st in ("armed", "pending", "ready", "dead"):
            _pansou_manual_kick(mg)
    except Exception:
        _log.debug("placeholder_ts pansou failed", exc_info=True)
    return _placeholder_ts_response()


def _direct_to_placeholder(mg: str, request: Request) -> RedirectResponse:
    """直链(mp4)取流失败：302 回占位 master，播放器不弹错、线路菜单可手动切换。
    带 ph=1，preset 见此标记直接回占位（不再给同一条坏线，避免重定向环）。"""
    didx = int(request.query_params.get("index", 0) or 0)
    return RedirectResponse(
        f"{ONLINE_PREFIX}/{mg}/preset.m3u8?index={didx}&ph=1", status_code=302,
        headers={"Cache-Control": "no-store", "X-fnmedia-Placeholder": "1"})


_PROVIDER_CN = {
    "baofeng": "暴风", "ffzy": "非凡", "lzi": "量子", "wujin": "无尽",
    "youku": "优酷", "guangsu": "光速", "ruyi": "如意", "jisu": "极速",
    "xinlang": "新狼", "dytt": "电影天堂", "s360": "360",
}
_GROUP_CN = {"m3u8": "主线路", "yun": "云播", "ff": "非凡", "uk": "优酷",
             "gs": "光速", "bf": "暴风", "lz": "量子"}


def _friendly_line(key: str) -> str:
    """把 'provider::组名' 转成好认的线路名，如 baofeng::bfzym3u8 -> 暴风。"""
    provider, _, group = key.partition("::")
    pcn = _PROVIDER_CN.get(provider, provider)
    if not group:
        return pcn
    if group in _GROUP_CN:
        return f"{pcn}·{_GROUP_CN[group]}"
    # spider-/drpy- 等技术源：组名常是中文（如 🐻剧圈┃多线），取 ┃| 前可读部分
    if re.match(r"(spider|drpy)-", provider, re.I):
        nice = re.sub(r"[┃|].*$", "", group).strip()
        nice = re.sub(r"^[\s\U0001F000-\U0001FAFF☀-➿]+", "", nice)
        if nice and not re.fullmatch(r"[A-Za-z0-9_-]+", nice):
            return nice
    stem = group
    for suf in ("zym3u8", "m3u8", "yun"):
        if stem.endswith(suf):
            stem = stem[:-len(suf)]
            break
    stem = stem.upper() if stem.isascii() and stem else ""
    return f"{pcn}·{stem}" if stem else pcn


def _line_display_name(t: dict) -> str:
    """播放器线路菜单显示名：网盘线路加 ☁网盘名 前缀，便于区分高质量网盘资源。

    网盘线的来源多为 spider-Xxx 这类技术源名，直接展示不友好；改用线路组名里
    的中文可读部分（去掉 ┃多线 等装饰与 emoji 源前缀）。"""
    from app import PANSOU_LABEL, PANSOU_LINE, _pan_match  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    line = t.get("line", "")
    url = str(t.get("url") or "")
    # （抄上游 v1.1.0 app.py:6854-6855：手动线显示名直接返回网盘标签。）
    if t.get("_pansou_manual") or line == PANSOU_LINE:
        return PANSOU_LABEL
    pv = _pan_match(url) if url else None
    if pv is not None:
        tag = pv.get("name", "网盘").replace("网盘", "")
        group = line.split("::", 1)[1] if "::" in line else ""
        nice = re.sub(r"[┃|].*$", "", group).strip(" 🐌🍓🐻🍉🛡️")
        # 去掉常见纯英文技术源尾巴
        nice = re.sub(r"(spider-|drpy-)", "", nice, flags=re.I).strip()
        return f"☁{tag} {nice}".strip() if nice else f"☁{tag} 网盘"
    return _friendly_line(line)
