#!/usr/bin/env python3
"""iOS 转封装（remux）：AVPlayer 播不了的容器渐进转成 fMP4 流。

背景：iOS 原生播放器（AVPlayer）只认 MP4/MOV/HLS，MKV/AVI/WMV/FLV/WebM
等容器即使里面是 H.264/AAC 也直接报无法播放。网盘/CMS 直链里这类文件
不少，TV/安卓播放器却能直出，所以只对 iOS 客户端做这一层，其它端
零影响（判定见 needs_remux，调用方先问再走）。

做法：ffmpeg ``-c copy``（不重编码，CPU 占用接近直通）把源流渐进
转封装为 fragmented MP4 写到 stdout，本服务边读边下发——不落盘、
不进任何缓存（绕 fncache 式整文件缓存），首帧延迟约等于 ffmpeg
探到首个关键帧的时间。

降级纪律（与 panqr 同款）：ffmpeg 缺失、并发已满、源不是 http(s)、
首字节超时/ffmpeg 立即失败，一律返回 None，调用方回退原 direct
透传路径，绝不因为转封装把原本能走的链路打断。代价是降级后 iOS
大概率仍播不了该容器——那是现状，不是回归。

已知限制（真机未验证，见交付报告）：
  * 只换容器不换编码：源是 HEVC 时需 hvc1 tag、音频是 DTS/TrueHD
    时 AVPlayer 仍可能无声/失败，``-c copy`` 救不了，本模块不探测
    编码（ffprobe 探测会给每次起播加一轮往返，暂不做）。
  * 字幕流不映射（ASS/PGS 进 MP4 需转换且易让 muxer 报错），
    转封装后无内嵌字幕。
  * 生成流没有字节级 Range 语义：忽略客户端 Range、恒回 200 全流，
    Accept-Ranges: none。seek 靠 AVPlayer 重新请求后从头拉取，
    长片拖动体验差于原生 MP4；这是渐进转封装的固有取舍。
  * 并发上限默认 2（FNM_IOS_REMUX_MAX 可调 1~8），满了降级直通
    而不是排队，避免 NAS 上堆积 ffmpeg 进程。
  * FNM_IOS_REMUX=0 可整体关闭（回退到接入前行为）。
"""
from __future__ import annotations

import asyncio
import os
import shutil
import signal
import urllib.parse

from fastapi.responses import StreamingResponse

from fnlog import get_logger

_log = get_logger("app")

# AVPlayer 渐进播放不认的容器扩展名。mp4/mov/m4v 兼容、m3u8 走 HLS
# 链路，都不在此列；.ts 裸流 AVPlayer 也不认（只认 HLS 里的 TS）。
INCOMPATIBLE_EXTS = frozenset({
    ".mkv", ".avi", ".wmv", ".flv", ".webm", ".rm", ".rmvb",
    ".mpg", ".mpeg", ".m2ts", ".ts", ".vob", ".divx", ".f4v",
})

# 扩展名缺失时靠 Content-Type 兜底认容器（CDN 直链常无扩展名）。
_INCOMPATIBLE_CT = (
    "matroska", "x-msvideo", "x-ms-wmv", "x-flv", "webm",
    "x-ms-asf", "mp2t", "x-mpeg", "vnd.rn-realmedia",
)

# 只透传源站认得的几个头给 ffmpeg；其余（尤其 Range/Host）不带，
# 避免把客户端的字节范围语义误传给源站。值做 CRLF 清洗防头注入。
_FWD_HEADERS = ("user-agent", "referer", "cookie", "origin")

_CHUNK = 64 * 1024
_FIRST_BYTE_TIMEOUT = 15.0
_active = 0  # 当前在跑的转封装进程数（单事件循环内同步增减即原子）


def enabled() -> bool:
    return os.environ.get("FNM_IOS_REMUX", "1").strip() != "0"


def max_concurrent() -> int:
    try:
        n = int(os.environ.get("FNM_IOS_REMUX_MAX", "2"))
    except ValueError:
        n = 2
    return max(1, min(8, n))


def ffmpeg_path() -> str | None:
    """ffmpeg 可执行路径；FNM_FFMPEG 显式指定时以它为准（指定了但
    不存在/不可执行视为缺失，不回退 PATH，避免配置错误被掩盖）。"""
    env = os.environ.get("FNM_FFMPEG", "").strip()
    if env:
        return env if os.path.isfile(env) and os.access(env, os.X_OK) else None
    return shutil.which("ffmpeg")


def container_ext(url: str) -> str:
    path = urllib.parse.urlsplit(url or "").path.lower()
    dot = path.rfind(".")
    return path[dot:] if dot > path.rfind("/") else ""


def needs_remux(client_kind: str, url: str, content_type: str = "") -> bool:
    """iOS + 不兼容容器才转。非 iOS、兼容格式、HLS 一律 False，
    调用方据此保持原路径（零影响断言的落点）。"""
    if not enabled() or client_kind != "ios":
        return False
    ext = container_ext(url)
    if ext in INCOMPATIBLE_EXTS:
        return True
    if ext:  # 有扩展名且不在黑名单（mp4/mov/m3u8…）以扩展名为准
        return False
    ct = (content_type or "").lower()
    return any(k in ct for k in _INCOMPATIBLE_CT)


def should_divert(client_kind: str, target: dict) -> bool:
    """起播分发层（play/play、media/range）用：目标 URL 已明确是
    iOS 不兼容容器、且不是待解析的跳转页、且 ffmpeg 在位时，
    直接给 direct 链接（wrapper=MP4），不让 AVPlayer 先拿到
    preset.m3u8 再被 302 到一个它播不了的容器。ffmpeg 缺失时
    不 divert，保持接入前的原路径（降级纪律）。"""
    if not target or target.get("redirect") or target.get("resolve"):
        return False
    return needs_remux(client_kind, target.get("url") or "") \
        and ffmpeg_path() is not None


def _clean_headers(headers: dict | None) -> list[str]:
    out = []
    for k, v in (headers or {}).items():
        lk = str(k).lower()
        if lk not in _FWD_HEADERS:
            continue
        val = str(v).replace("\r", " ").replace("\n", " ").strip()[:2048]
        if val:
            out.append(f"{k}: {val}")
    return out


def build_cmd(ffmpeg: str, url: str, headers: dict | None) -> list[str]:
    cmd = [ffmpeg, "-hide_banner", "-loglevel", "error", "-nostdin"]
    hdrs = _clean_headers(headers)
    if hdrs:
        cmd += ["-headers", "\r\n".join(hdrs) + "\r\n"]
    cmd += [
        # 源站断流时自愈重连（仅 http 输入有效，其它协议 ffmpeg 忽略）
        "-reconnect", "1", "-reconnect_streamed", "1",
        "-reconnect_delay_max", "5",
        "-i", url,
        "-map", "0:v:0", "-map", "0:a?",  # 字幕不映射，见模块 docstring
        "-c", "copy",
        # fragmented MP4：moov 前置为空盒、按关键帧切 fragment，
        # 播放器拿到首个 fragment 即可起播，不等整文件转完。
        "-movflags", "frag_keyframe+empty_moov+default_base_moof",
        "-frag_duration", "2000000",
        "-f", "mp4", "pipe:1",
    ]
    return cmd


def _acquire() -> bool:
    global _active
    if _active >= max_concurrent():
        return False
    _active += 1
    return True


def _release() -> None:
    global _active
    _active = max(0, _active - 1)


def stats() -> dict:
    return {"active": _active, "max": max_concurrent(),
            "ffmpeg": ffmpeg_path() is not None, "enabled": enabled()}


async def _drain_stderr(proc: asyncio.subprocess.Process,
                        tail: list[bytes]) -> None:
    try:
        while True:
            data = await proc.stderr.read(4096)
            if not data:
                return
            tail.append(data)
            del tail[:-4]  # 只留尾部约 16KB，够定位失败原因
    except (asyncio.CancelledError, OSError, ValueError):
        _log.debug("ios remux stderr drain ended", exc_info=True)


def _kill(proc: asyncio.subprocess.Process) -> None:
    """同步发信号杀整个进程组（ffmpeg 可能派生子进程）；不等退出，
    保证取消/断开路径下也绝不泄漏。等待回收由 _reap 负责。"""
    if proc.returncode is not None:
        return
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
    except (ProcessLookupError, PermissionError, OSError):
        try:
            proc.terminate()
        except (ProcessLookupError, OSError):
            _log.debug("ios remux terminate failed", exc_info=True)


async def _reap(proc: asyncio.subprocess.Process) -> None:
    try:
        await asyncio.wait_for(proc.wait(), timeout=3.0)
    except asyncio.TimeoutError:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                proc.kill()
            except (ProcessLookupError, OSError):
                _log.debug("ios remux kill failed", exc_info=True)
        try:
            await asyncio.wait_for(proc.wait(), timeout=3.0)
        except asyncio.TimeoutError:
            _log.warning("ios remux ffmpeg 未能回收 pid=%s", proc.pid)


async def try_remux_response(url: str, headers: dict | None = None,
                             first_byte_timeout: float = _FIRST_BYTE_TIMEOUT,
                             ) -> StreamingResponse | None:
    """尝试起一条转封装流；任何前置失败返回 None 由调用方降级原路径。

    先等到首个输出块才返回响应：ffmpeg 因编码不兼容/源站 403 立即
    退出时，客户端还没收到 200，调用方可以无缝回退直通透传。
    响应体生成器负责进程清理与并发槽释放（正常播完、客户端断开、
    任务取消三条路径都走 finally）。
    """
    if urllib.parse.urlsplit(url or "").scheme not in ("http", "https"):
        return None
    ffmpeg = ffmpeg_path()
    if not ffmpeg:
        _log.info("iOS 转封装跳过：ffmpeg 不可用，降级直通")
        return None
    if not _acquire():
        _log.info("iOS 转封装跳过：并发已满 active=%s，降级直通", _active)
        return None
    proc = None
    err_task = None
    tail: list[bytes] = []
    try:
        proc = await asyncio.create_subprocess_exec(
            *build_cmd(ffmpeg, url, headers),
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True)
        err_task = asyncio.ensure_future(_drain_stderr(proc, tail))
        first = await asyncio.wait_for(proc.stdout.read(_CHUNK),
                                       timeout=first_byte_timeout)
        if not first:
            _log.info("iOS 转封装首字节为空（ffmpeg rc=%s）：%s，降级直通",
                      proc.returncode,
                      b"".join(tail).decode("utf-8", "replace")[-300:])
            _kill(proc)
            await _reap(proc)
            err_task.cancel()
            _release()
            return None
    except (OSError, ValueError, asyncio.TimeoutError) as exc:
        _log.info("iOS 转封装启动失败 %s，降级直通", type(exc).__name__)
        if proc is not None:
            _kill(proc)
            await _reap(proc)
        if err_task is not None:
            err_task.cancel()
        _release()
        return None
    except asyncio.CancelledError:
        if proc is not None:
            _kill(proc)
        if err_task is not None:
            err_task.cancel()
        _release()
        raise

    # 幂等清理：生成器 finally、响应 background、未启动看门狗三处
    # 都可能触发，只执行一次。回收不能在生成器 finally 里 await
    # （aclose 注入 GeneratorExit 后再挂起会抛 RuntimeError），
    # 故同步发信号 + 后台任务等退出。
    state = {"started": False, "cleaned": False, "watchdog": None}

    def cleanup() -> None:
        if state["cleaned"]:
            return
        state["cleaned"] = True
        _kill(proc)
        asyncio.ensure_future(_reap(proc))
        err_task.cancel()
        watchdog = state["watchdog"]
        if watchdog is not None and watchdog is not asyncio.current_task():
            watchdog.cancel()
        _release()

    async def _watchdog() -> None:
        # 生成器从未被迭代时 finally 永远不执行（响应建好后客户端
        # 就断开/上层取消），靠看门狗回收进程与并发槽。已开始迭代
        # 后由 finally 负责，暂停播放的背压不受看门狗影响。
        try:
            timeout = float(os.environ.get(
                "FNM_IOS_REMUX_START_TIMEOUT", "10"))
        except ValueError:
            timeout = 10.0
        await asyncio.sleep(max(0.05, timeout))
        if not state["started"]:
            _log.info("iOS 转封装响应未被消费，回收 ffmpeg pid=%s", proc.pid)
            cleanup()

    state["watchdog"] = asyncio.ensure_future(_watchdog())

    async def gen():
        state["started"] = True
        try:
            yield first
            while True:
                chunk = await proc.stdout.read(_CHUNK)
                if not chunk:
                    break
                yield chunk
        finally:
            cleanup()

    from starlette.background import BackgroundTask
    return StreamingResponse(gen(), status_code=200, media_type="video/mp4",
                             background=BackgroundTask(cleanup),
                             headers={
                                 "Cache-Control": "no-store",
                                 "Accept-Ranges": "none",
                                 "Access-Control-Allow-Origin": "*",
                                 "X-fnmedia-Remux": "ios-fmp4",
                             })
