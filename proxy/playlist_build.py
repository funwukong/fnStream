"""清单构建（阶段 3 从 hls_race.py 拆出）。

播放列表改写/缓存取用/预热、跳过片头片尾、集时长登记。
"""
from __future__ import annotations

import asyncio
import re
import time
import urllib.parse

from fastapi import Request

import features
import httpx
import inject as inj
import providers
import segprefetch

from fnlog import get_logger
from playlist_cache import (_HLS_LONG_URL, _NOT_HLS, _PLAYLIST_CACHE, _PLAYLIST_FUT, _PLAYLIST_NEG,
                            _PLAYLIST_NEG_TTL, _hls_reg_put, _playlist_neg_put,
                            _playlist_cache_drop, _playlist_cache_put,
                            _playlist_ttl_for, _url_shape)
from probe import _EXTINF_RE, _bounded_put, _mark_first_seg, _now
from seg_support import _SEG_DUR, _seg_chain_entries

_log = get_logger("app")

ONLINE_PREFIX = "/v/media/online"


def _dduo_strip_referer(picked: dict) -> bool:
    """DDUO 解码直链取分片时是否剥 Referer：只对 DDUO 解出的直链生效。

    外站 CDN 校验 Referer 时保留；多多解出的直链按其自有鉴权处理，剥掉。
    """
    if not features.DDUO:
        return False
    if not isinstance(picked, dict) or not picked.get("xsrc"):
        return False
    return True


def _playlist_cache_key(picked: dict) -> str:
    # 跳过签名进键：改开关/秒数后旧缓存（另一时间线）不再命中，
    # 避免改后仍播出旧的已剪/未剪清单。
    intro_s, outro_s = _skip_seconds()
    return (f'{picked.get("online_guid","")}|{picked.get("line","")}|'
            f'{int(picked.get("index",0) or 0)}|sk{intro_s}-{outro_s}')


def _inject_hls_start(body: str, picked: dict) -> str:
    """给点播清单注入 #EXT-X-START，让原生 HLS 播放器（App/TV）从续播点起播。

    Web 的 hls.js 用 JS startPosition 定位，但 Flutter 原生播放器（ExoPlayer/
    AVPlayer）不读 JS，只认 HLS 标准的 EXT-X-START。本地文件靠 Range seek 续播
    正常，在线 HLS 没有该标签就会从头播。仅对带 ENDLIST 的点播 VOD 注入，直播
    不加；同一清单只注入一次。失败原样返回，不影响播放。移植上游 beta.4。
    fork 扩展：电影没有 ep_guid，进度记在标题 guid 下，ep_guid 为空时回退
    online_guid 查进度（上游只认 ep_guid，电影不注入）。
    """
    try:
        if not body or "#EXT-X-START" in body or "#EXT-X-ENDLIST" not in body:
            return body
        eg = picked.get("ep_guid") or picked.get("online_guid")
        if not eg:
            return body
        from app import history as _hist  # noqa: E402 延迟导入：避免循环导入
        rec = _hist.get(eg)
        ts = int(float((rec or {}).get("ts") or 0))
        if ts <= 0:
            return body
        # PRECISE=YES 要求精确从该偏移起播；TIME-OFFSET 为正表示距片头秒数
        tag = f"#EXT-X-START:TIME-OFFSET={ts},PRECISE=YES\n"
        lines = body.split("\n")
        # 插在 #EXTM3U 之后、其它标签之前（HLS 规范允许在媒体清单任意位置）
        if lines and lines[0].strip() == "#EXTM3U":
            return "\n".join([lines[0], tag.rstrip("\n")] + lines[1:])
        return tag + body
    except Exception:  # noqa: BLE001
        _log.debug("_inject_hls_start failed", exc_info=True)
        return body


# 分片时长登记（mg,url)->EXTINF 秒：分片播放实测字节/时长估码率，
# 供 idj 慢线判定；与 segprefetch 顺序表同生命周期量级，有界淘汰。


def _seg_durations_of(lines) -> list[tuple[str, float]]:
    """纯解析改写后清单的 (分片url, EXTINF秒) 顺序表（无副作用，
    大清单时在线程里算，登记留 loop 侧）。语义与旧
    _register_seg_durations 逐行一致。"""
    from app import b64d
    out: list[tuple[str, float]] = []
    dur = 0.0
    for raw in lines or ():
        ln = raw.strip()
        if ln.startswith("#EXTINF:"):
            try:
                dur = float(ln.split(":", 1)[1].split(",", 1)[0])
            except (ValueError, IndexError):
                dur = 0.0
        elif ln and not ln.startswith("#") and "/seg?" in ln and dur > 0:
            qs = urllib.parse.parse_qs(urllib.parse.urlsplit(ln).query)
            if qs.get("u"):
                try:
                    out.append((b64d(qs["u"][0]), dur))
                except (ValueError, UnicodeDecodeError):
                    pass
            dur = 0.0
    return out


def _apply_seg_durations(mg: str, durations) -> None:
    """loop 侧登记分片时长（有界淘汰与旧实现一致）。"""
    for url, dur in durations or ():
        _SEG_DUR[(mg, url)] = dur
    while len(_SEG_DUR) > 8000:
        _SEG_DUR.pop(next(iter(_SEG_DUR)), None)


def _register_seg_durations(mg: str, lines) -> None:
    _apply_seg_durations(mg, _seg_durations_of(lines))


# ---- 清单冷构建移出事件循环（批B-5a）----
# >300 片时纯文本变换段（filter+trim、rewrite 单趟扫描）走
# asyncio.to_thread；登记类副作用（segprefetch 登记、_SEG_DUR、
# 首分片标记、EXT-X-START 注入）留 loop 侧。compact 注册表在
# 线程内登记，playlist_cache 已加锁保护记账（见该模块）。
_LARGE_PLAYLIST_SEGS = 300
# 竞速探活 raw 清单复用新鲜度（批B-3b）：胜者构建紧随探活，
# 45s 足够覆盖 grace/排队，又远短于签名有效期与清单缓存 TTL。
_PROBE_RAW_TTL = 45.0


def _consume_probe_raw(picked: dict, src_url: str):
    """消费竞速/轻量探活保留的 raw 清单（一次性）。校验不过
    （过期/URL 已变/非 media 清单）返回 None，调用方回退原抓取
    路径——复用失败绝不影响播放，只是多一次抓取。"""
    stash = picked.pop("_probe_raw", None) if isinstance(picked, dict) \
        else None
    if not isinstance(stash, dict):
        return None
    text, cur = stash.get("text"), stash.get("cur")
    if stash.get("url") != src_url or not isinstance(text, str) \
            or not isinstance(cur, str) or not cur:
        return None
    try:
        if _now() - float(stash.get("ts") or 0) > _PROBE_RAW_TTL:
            return None
    except (TypeError, ValueError):
        return None
    if "#EXTINF" not in text and "#EXT-X-TARGETDURATION" not in text:
        return None
    return text, cur


class _PlaylistJoiner:
    """相对 URL 快路径替代逐片 urljoin（批B-5a）。

    只对可证明等价的形态走拼接：绝对 http(s)、协议相对、根相对
    （无 dot 段）、普通相对文件名（无 dot 段/反斜杠/首段冒号/
    ?# 开头）。其余一律回退 urllib.parse.urljoin。等价性由
    tests/test_opt_batch_b_playback.py 与 urljoin 逐例对比。"""

    __slots__ = ("base", "scheme", "origin", "prefix")

    def __init__(self, base: str):
        self.base = base
        parts = urllib.parse.urlsplit(base or "")
        self.scheme = parts.scheme.lower()
        if self.scheme in ("http", "https") and parts.netloc:
            self.origin = f"{parts.scheme}://{parts.netloc}"
            path = parts.path or "/"
            dir_path = path[:path.rfind("/") + 1] if "/" in path else "/"
            self.prefix = self.origin + dir_path
        else:
            self.origin = ""
            self.prefix = ""

    @staticmethod
    def _has_dot_segment(ref: str) -> bool:
        path = ref.split("?", 1)[0].split("#", 1)[0]
        return any(seg in (".", "..") for seg in path.split("/"))

    def join(self, ref: str) -> str:
        if not self.prefix or not ref or "\\" in ref:
            return urllib.parse.urljoin(self.base, ref)
        low = ref[:8].lower()
        if low.startswith(("http://", "https://")):
            return ref  # urljoin 对绝对 URL 原样返回（实测含 dot 段）
        if ref.startswith("//"):
            return f"{self.scheme}:{ref}"
        if self._has_dot_segment(ref):
            return urllib.parse.urljoin(self.base, ref)
        if ref.startswith("/"):
            return self.origin + ref
        if ref[0] in "?#":
            return urllib.parse.urljoin(self.base, ref)
        first_seg = ref.split("/", 1)[0]
        if ":" in first_seg:
            return urllib.parse.urljoin(self.base, ref)
        return self.prefix + ref


def _filter_trim_text(text: str, src_url: str, do_adfilter: bool,
                      intro_s: int, outro_s: int) -> str:
    """纯文本变换段一：去广告 + 跳过片头片尾剪裁（无登记副作用，
    可在线程执行；adfilter 规则缓存自带锁，config 读线程安全）。
    异常语义与旧内联实现一致：去广告失败回原文继续。"""
    try:
        import adfilter as _adfilter
        if do_adfilter and _adfilter.enabled():
            text, _ad_removed = _adfilter.filter_hls(text, src_url)
    except Exception:
        _log.info("hls adfilter failed", exc_info=True)
    if intro_s or outro_s:
        text = _trim_playlist(text, intro_s, outro_s)
    return text


def _rewrite_playlist_text(text: str, cur: str, mg: str, sel_qs: str,
                           decrypt_key, explicit_iv, media_seq: int,
                           seg_url_fn, b64e):
    """纯文本变换段二：单趟扫描改写分片/密钥 URI。

    旧实现两趟 splitlines（先收集 seg_urls 判 compact，再逐行
    urljoin+改写）；现一趟扫描收集条目与绝对地址（相对 URL 快
    路径），再由条目发射——compact 判定仍需全表地址，故发射是
    第二遍条目遍历，但不再 splitlines/urljoin/SSRF 重判。
    host 级 SSRF 字面判定缓存经 seg_url_fn 的 _blocked_cache
    在本次构建内共享（同 host 只判一次）。
    返回 (out_lines, chain_entries, durations)，登记留 loop 侧；
    compact 注册表登记在此完成（playlist_cache 加锁，线程安全）。
    输出与旧路径逐字节等价（测试对照）。"""
    import inspect as _inspect
    try:
        _seg_url_cached_ok = "_blocked_cache" in \
            _inspect.signature(seg_url_fn).parameters
    except (TypeError, ValueError):
        _seg_url_cached_ok = False
    blocked_cache: dict = {}

    def seg_url(absolute: str, qs: str = "") -> str:
        if _seg_url_cached_ok:
            return seg_url_fn(mg, absolute, qs,
                              _blocked_cache=blocked_cache)
        return seg_url_fn(mg, absolute, qs)

    joiner = _PlaylistJoiner(cur)
    entries = []          # (kind, raw, line, abs_urls)
    seg_urls: list[str] = []
    for raw in text.splitlines():
        line = raw.strip()
        if line.startswith("#EXT-X-MAP") or line.startswith("#EXT-X-KEY"):
            abs_urls = [joiner.join(m.group(1)) for m in
                        re.finditer(r'URI="([^"]+)"', line, re.I)]
            seg_urls.extend(abs_urls)
            entries.append(("tag", raw, line, abs_urls))
        elif line.startswith("#") or not line:
            entries.append(("raw", raw, line, None))
        else:
            absolute = joiner.join(line)
            seg_urls.append(absolute)
            entries.append(("seg", raw, line, absolute))
    # 任一地址过长即整表走紧凑注册表（同表统一，避免混用）
    use_compact = any(len(u) > _HLS_LONG_URL for u in seg_urls)
    compact_rid = _hls_reg_put(seg_urls) if use_compact else ""

    out_lines = []
    compact_i = 0
    seg_index = 0
    for kind, raw, line, abs_urls in entries:
        if line.startswith("#EXT-X-KEY") and decrypt_key is not None:
            # 服务端已解密：客户端无需也不能再拿到密钥标签
            continue
        if kind == "tag" and (line.startswith("#EXT-X-MAP")
                              or 'URI="' in line):
            it = iter(abs_urls)

            def repl(m, _it=it):
                nonlocal compact_i
                absolute = next(_it)
                if compact_rid:
                    ref = f"hls?r={compact_rid}&i={compact_i}"
                else:
                    ref = seg_url(absolute, sel_qs)
                compact_i += 1
                return f'URI="{ref}"'

            out_lines.append(re.sub(r'URI="([^"]+)"', repl, line,
                                    flags=re.I))
        elif kind == "seg":
            if compact_rid:
                out_lines.append(f"hls?r={compact_rid}&i={compact_i}")
                compact_i += 1
            else:
                if decrypt_key is not None:
                    iv = explicit_iv if explicit_iv is not None else (
                        (media_seq + seg_index).to_bytes(16, "big"))
                    dec_qs = (f"dec=1&k={b64e(decrypt_key.hex())}"
                              f"&iv={b64e(iv.hex())}")
                    extra = "&".join(p for p in (sel_qs, dec_qs) if p)
                else:
                    extra = sel_qs
                out_lines.append(seg_url(abs_urls, extra))
            seg_index += 1
        else:
            out_lines.append(raw)
    return out_lines, _seg_chain_entries(out_lines), \
        _seg_durations_of(out_lines)


async def _build_playlist_body(mg: str, picked: dict, request: Request):
    """抓取该线路的上游媒体列表，并把分片改写为经本代理的绝对地址。
    返回 (body_text, base_url)；失败返回 (None, None)。"""
    from app import _fetch_playlist, _is_media_playlist, _resolve_if_needed, _seg_url, _self_url, b64e, ext_client
    from hls_race import _probe_direct_media  # noqa: E402 延迟导入：避免循环导入  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    was_redirect = bool(picked.get("redirect"))
    await _resolve_if_needed(picked, request)
    # P0（2026-12-18 日志复盘）：idj 插件返回无效播放信息时 resolve 已失败并
    # 写下 resolve_error，但旧实现继续拿原始剧集标识（日志里的 url=1）去
    # 抓清单 -> ValueError url=1，随后又被占位通道反复重试成 200/502 抖动。
    # 解析失败没有自愈可能：这里立即返回，由调用方直接回 502 并标坏线换线。
    if picked.get("resolve_error"):
        return None, None
    # 解析规则可能在部分源侧刷新 Referer/Cookie/User-Agent；必须读取更新后的 headers。
    headers = dict(picked.get("headers") or {})
    src_url = _self_url(picked["url"])
    # 解析后若发现其实是 mp4 直链（wrapper 预判为 HLS 时的兜底），交由调用方 302
    if not re.search(r"\.m3u8(\?|$)", src_url, re.I) \
            and re.search(r"\.mp4(\?|$)", src_url, re.I):
        return _NOT_HLS, None
    # 无后缀直链（如部分源 pan.wo.cn /openapi/download?fid=…、cmecloud 裸
    # 对象 key）：后缀判不出 mp4，Range 探一次上游；判为媒体直链即回
    # _NOT_HLS 走 302 到 direct，探不到按原逻辑继续取清单。网盘线
    # （picked["pan"]）已有取后判分支，不参与探测。
    # 竞速探活 raw 清单复用（批B-3b）：胜者构建不再重抓清单；
    # 校验不过（过期/URL 变）自动回退下方原抓取路径（含直链探测、
    # 403 重解、跳转重解析等全部既有兜底，语义不变）。
    _reuse = _consume_probe_raw(picked, src_url)
    if _reuse is not None:
        text, cur = _reuse
        _log.info("playlist reuse probe_raw line=%s segs=%d",
                  picked.get("line"), text.count("#EXTINF"))
    else:
        if not re.search(r"\.m3u8(\?|$)", src_url, re.I) \
                and not picked.get("m3u8") and not picked.get("pan"):
            if await _probe_direct_media(request, src_url, headers):
                return _NOT_HLS, None
        text, cur = await _fetch_playlist(request, src_url, headers, picked=picked)
        if (text is None and picked.get("_fetch_fail_reason") == "HTTP 403"
                and picked.get("_idj_orig")):
            # idj resolved 签名失效：失效缓存已在 _fetch_playlist 做，
            # 这里还原未解析形态重解一次再抓清单，不直接判死换线。
            try:
                from play_proxy import restore_idj_unresolved
                if restore_idj_unresolved(picked):
                    await _resolve_if_needed(picked, request)
                    headers = dict(picked.get("headers") or {})
                    src_url = _self_url(picked["url"])
                    text, cur = await _fetch_playlist(
                        request, src_url, headers, picked=picked)
            except (ImportError, AttributeError, TypeError, ValueError,
                    KeyError, httpx.HTTPError, OSError):
                _log.debug("playlist 403 idj re-resolve failed", exc_info=True)
        # 网盘播放代理：原画直出 mp4 时回包不是清单（content-type video、二进制），
        # 判为非 HLS 交调用方 302 到 direct；转码档则返回正常清单。
        if text is not None and picked.get("pan") and not _is_media_playlist(text):
            return _NOT_HLS, None
        # 无后缀地址（部分源/B 站 API 播放接口常见）：取回来的既不是清单也不是空，
        # 说明是媒体直链（mp4/fmp4），交调用方 302 到 direct，否则会把二进制
        # 当清单塞给播放器，表现为一直转圈。
        if text is not None and not _is_media_playlist(text) \
                and not re.search(r"\.m3u8(\?|$)", src_url, re.I):
            return _NOT_HLS, None
        # 跳转型源站极慢且间歇抖动：解析后的真实地址抓取失败时，对原始跳转地址
        # 强制重新解析一次再抓，避免整列表 502。
        if text is None and was_redirect:
            from store import store as _store
            og = picked.get("online_guid")
            raw = _store.get_title_by_guid(og) if og else None
            jump = None
            if raw:
                for _ln, eps in (raw.get("lines") or {}).items():
                    for e in eps:
                        if e.get("redirect"):
                            jump = e.get("url")
                            break
                    if jump:
                        break
            if jump:
                fresh = await providers.resolve_redirect(
                    ext_client(request), jump, (headers or {}).get("Referer", ""))
                if fresh:
                    text, cur = await _fetch_playlist(request, fresh, headers,
                                                      picked=picked)
                    if text is not None:
                        picked["url"] = fresh
        if text is None:
            return None, None

    # m3u8 流层去广告 + 跳过片头/片尾剪裁 + 分片改写：纯文本变换段。
    # >300 片时移出事件循环 to_thread（批B-5a），登记类副作用留
    # loop 侧；AES key 解析是网络操作，夹在两段变换之间在 loop 侧
    # await（key 标记须在去广告/剪裁后的文本上判定，与旧语义一致）。
    # ?adfilter=false 可临时禁用去广告（调试误删时用）
    try:
        _adf_off = str(request.query_params.get("adfilter") or "").lower() \
            in ("false", "0", "off", "no")
    except (AttributeError, KeyError, TypeError):
        # 旧实现该读取在去广告 try 内：读不到 query 即整段跳过去广告
        _adf_off = True
    intro_s, outro_s = _skip_seconds()
    trim_intro, trim_outro = 0, 0
    if intro_s or outro_s:
        # 跳过片头/片尾（仅剧集点播媒体清单）：直播/电影/未知标题/
        # 片长不足时 _trim_playlist 原样返回；是否适用在 loop 侧判
        # （查 store），剪裁本身是纯文本变换。
        try:
            from app import store as _store
            _og = picked.get("online_guid")
            _brief = _store.get_title_by_guid(_og) if _og else None
        except (ImportError, AttributeError, TypeError, KeyError):
            _brief = None
        if _skip_applies_to_brief(_brief):
            trim_intro, trim_outro = intro_s, outro_s
    _large = text.count("#EXTINF") > _LARGE_PLAYLIST_SEGS
    if _large:
        text = await asyncio.to_thread(
            _filter_trim_text, text, src_url, not _adf_off,
            trim_intro, trim_outro)
    else:
        text = _filter_trim_text(text, src_url, not _adf_off,
                                 trim_intro, trim_outro)

    sel_qs = ""
    if picked.get("line"):
        sel_qs = f'line={urllib.parse.quote(picked["line"])}&index={picked["index"]}'

    # AES-128 加密 HLS：部分移动/TV 原生播放器拉到密钥后无法正确解密（报 http error）。
    # 在服务端取一次密钥，改写每个分片的 IV/密钥参数，由 /seg 统一解密后回传纯 TS，
    # 并从输出列表删除 EXT-X-KEY，彻底规避端侧 AES 兼容差异。
    decrypt_key: bytes | None = None
    explicit_iv: bytes | None = None
    key_marker = re.search(
        r"(?m)^[ \t]*#EXT-X-KEY[^\n]*METHOD=AES-128[^\n]*$", text)
    if key_marker:
        try:
            import quality as _quality
            parsed = await _quality._parse_hls_key(
                ext_client(request), text, cur, headers)
            if parsed:
                decrypt_key, explicit_iv = parsed
        except Exception as exc:
            _log.warning("hls key parse failed: error=%s", type(exc).__name__)
            decrypt_key = None

    media_seq = 0
    mm = re.search(r"#EXT-X-MEDIA-SEQUENCE:\s*(\d+)", text)
    if mm:
        media_seq = int(mm.group(1))
    if _large:
        out_lines, _chain, _durations = await asyncio.to_thread(
            _rewrite_playlist_text, text, cur, mg, sel_qs,
            decrypt_key, explicit_iv, media_seq, _seg_url, b64e)
    else:
        out_lines, _chain, _durations = _rewrite_playlist_text(
            text, cur, mg, sel_qs, decrypt_key, explicit_iv,
            media_seq, _seg_url, b64e)
    # 登记分片顺序表供单步预取（紧凑注册表形态无 seg?u= 行，自然跳过；
    # 网盘线不登记）。失败不影响清单本身。登记在 loop 侧完成，
    # 线程只算纯数据（chain/durations）。
    if not picked.get("pan"):
        try:
            segprefetch.register_chain(mg, _chain)
            _apply_seg_durations(mg, _durations)
        except (ValueError, UnicodeDecodeError, RuntimeError):
            _log.debug("seg chain register failed", exc_info=True)
    body_out = _inject_hls_start("\n".join(out_lines) + "\n", picked)
    _mark_first_seg(mg, body_out)
    return body_out, cur


async def _get_playlist_cached(mg: str, picked: dict, request: Request):
    """取改写后的播放列表（内存缓存 + 单飞）。返回文本或 None。
    若该集/线路已有在途抓取（点击时预热启动），直接等同一个结果，不重复请求上游。"""
    from app import _build_playlist_body  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    key = _playlist_cache_key(picked)
    now = _now()
    hit = _PLAYLIST_CACHE.get(key)
    if hit:
        if now - hit[0] < _playlist_ttl_for(hit[1]):
            # LRU 续命：热点清单不被 FIFO 淘汰。
            _PLAYLIST_CACHE[key] = _PLAYLIST_CACHE.pop(key)
            _schedule_next_episode_prefetch(mg, picked, request)
            return hit[1]
        _playlist_cache_drop(key)
    _neg_until = _PLAYLIST_NEG.get(key, 0.0)
    if _neg_until > now:
        return None
    if _neg_until:
        _PLAYLIST_NEG.pop(key, None)
    fut = _PLAYLIST_FUT.get(key)
    if fut is None:
        fut = asyncio.get_running_loop().create_future()
        _PLAYLIST_FUT[key] = fut

        async def produce():
            from app import _build_playlist_body  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
            try:
                body, _base = await _build_playlist_body(mg, picked, request)
                # 红果首播服务端自动重试：resolver 冷启动/转码未就绪时
                # 首次清单抓取常失败，用户要点 4-5 次；这里退避重试，
                # 配合慢源占位，播放器重拉即命中，不用手动重试。
                if body is None and "hongguo_web" in str(picked.get("url") or ""):
                    for _delay in (1.0, 2.0, 3.0, 5.0):
                        await asyncio.sleep(_delay)
                        body, _base = await _build_playlist_body(mg, picked, request)
                        if body is not None:
                            break
                if body is not None and body is not _NOT_HLS:
                    _playlist_cache_put(key, body)
                    _PLAYLIST_NEG.pop(key, None)
                    _schedule_next_episode_prefetch(mg, picked, request)
                    # 后台补时长（修 bug「播放菜单为时长同步等2秒」）：
                    # 菜单预热抓到清单即把 EXTINF 总时长补进集记录，
                    # 下次 stream/list/play/info 只读缓存命中。
                    try:
                        _remember_episode_duration(
                            picked.get("online_guid", ""),
                            picked.get("index", 0),
                            _playlist_total_seconds(body))
                    except (AttributeError, TypeError, ValueError):
                        _log.debug("remember duration on playlist failed",
                                   exc_info=True)
                elif body is None and "hongguo_web" not in str(
                        picked.get("url") or ""):
                    _playlist_neg_put(key, _now() + _PLAYLIST_NEG_TTL)
                if not fut.done():
                    fut.set_result(body)
            except Exception as exc:
                if not fut.done():
                    fut.set_result(None)
                _log.info("playlist build failed: %s", exc)
            finally:
                _PLAYLIST_FUT.pop(key, None)

        asyncio.create_task(produce())
    return await fut


def _warm_playlist(mg: str, picked: dict, request: Request) -> None:
    """点击播放时后台预热默认线路播放列表（单飞，真正取 main 时并入同一任务）。"""
    from app import _get_playlist_cached  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    if picked.get("t4") or picked.get("zhibo"):
        # 直播地址固定、点哪条播哪条：不预热、不检测，播放时直连原地址。
        return
    key = _playlist_cache_key(picked)
    hit = _PLAYLIST_CACHE.get(key)
    if hit and _now() - hit[0] < _playlist_ttl_for(hit[1]):
        return
    if key in _PLAYLIST_FUT:
        return  # 已在途
    asyncio.create_task(_get_playlist_cached(mg, picked, request))


# ---- 下一集预取（缓存预取主线）----
# 当前集清单就绪后延迟预取下一集：解析（_resolve_if_needed 在
# _build_playlist_body 内）+ 清单（playlist 缓存/单飞复用）+
# 首分片（segprefetch 共享缓存，慢线准入同单步预取）。
# 预算纪律：延迟 15s 不抢起播带宽、全局同时 1 个、只预取紧跟
# 的 1 集（预取任务自身不再级联，用户真播下一集时再排下下集）、
# 开关 detail_prefetch.enabled("next_ep")（FNM_NEXT_EP_PREFETCH=0
# 或 config next_episode_prefetch_enabled=false）。
_NEXT_EP_INFLIGHT: set[str] = set()
_NEXT_EP_SEM: asyncio.Semaphore | None = None
_NEXT_EP_SEM_LOOP = None


def _next_ep_delay() -> float:
    import os as _os
    try:
        return max(0.0, min(300.0, float(_os.environ.get(
            "FNM_NEXT_EP_PREFETCH_DELAY", "15"))))
    except ValueError:
        _log.debug("next ep delay parse failed", exc_info=True)
        return 15.0


def _schedule_next_episode_prefetch(mg: str, picked: dict,
                                    request: Request) -> bool:
    """排下一集预取；返回是否排入。绝不阻塞当前集播放。"""
    try:
        import detail_prefetch as _dp
        if not _dp.enabled("next_ep"):
            return False
    except (ImportError, AttributeError):
        _log.debug("next ep prefetch switch read failed", exc_info=True)
        return False
    if not isinstance(picked, dict) or picked.get("_next_ep_prefetch"):
        return False
    if picked.get("pan") or picked.get("zhibo") or picked.get("t4") \
            or picked.get("_pansou_manual"):
        return False
    og = str(picked.get("online_guid") or "")
    line = str(picked.get("line") or "")
    try:
        index = int(picked.get("index") or 0)
    except (TypeError, ValueError):
        return False
    if not og:
        return False
    try:
        from store import ep_media_guid, episode_guid, store as _store
        total = int(picked.get("total") or 0) \
            or _store.episode_count(og, line or None)
        if total <= 0 or index + 1 >= total:
            return False
        nxt = _store.resolve_episode(og, line or None, index + 1)
    except (ImportError, AttributeError, TypeError, ValueError,
            KeyError):
        _log.debug("next ep resolve failed", exc_info=True)
        return False
    if not nxt or int(nxt.get("index") or 0) != index + 1 \
            or not nxt.get("url"):
        return False
    nxt = dict(nxt, _next_ep_prefetch=True,
               ep_guid=episode_guid(og, "", index + 1),
               kind=picked.get("kind", "episode"))
    key = _playlist_cache_key(nxt)
    hit = _PLAYLIST_CACHE.get(key)
    if hit and _now() - hit[0] < _playlist_ttl_for(hit[1]):
        return False  # 下一集清单已热
    if key in _PLAYLIST_FUT or key in _NEXT_EP_INFLIGHT \
            or len(_NEXT_EP_INFLIGHT) >= 4:
        return False
    mg_next = ep_media_guid(nxt["ep_guid"], nxt.get("line") or "")
    _NEXT_EP_INFLIGHT.add(key)
    segprefetch.mark_next_episode(scheduled=True)

    async def _run():
        global _NEXT_EP_SEM, _NEXT_EP_SEM_LOOP
        try:
            await asyncio.sleep(_next_ep_delay())
            loop = asyncio.get_running_loop()
            if _NEXT_EP_SEM is None or _NEXT_EP_SEM_LOOP is not loop:
                _NEXT_EP_SEM = asyncio.Semaphore(1)
                _NEXT_EP_SEM_LOOP = loop
            async with _NEXT_EP_SEM:
                body = await _get_playlist_cached(mg_next, nxt, request)
                if not body or body is _NOT_HLS:
                    segprefetch.mark_next_episode(failed=True)
                    return
                segprefetch.mark_next_episode(completed=True)
                # 首分片进 segprefetch 共享缓存：下一集起播首片命中。
                if not segprefetch.enabled() or nxt.get("pan"):
                    return
                entries = _seg_chain_entries(str(body).splitlines())
                if not entries:
                    return
                url, dec = entries[0]
                if segprefetch.peek(mg_next, url) is not None:
                    segprefetch.mark_next_episode(first_seg=True)
                    return
                try:
                    from seg_support import (_seg_prefetch_admitted,
                                             _seg_prefetch_task)
                except ImportError:
                    _log.debug("next ep seg import failed", exc_info=True)
                    return
                if not _seg_prefetch_admitted(nxt, mg_next, url):
                    return
                if not segprefetch.try_begin(mg_next, url):
                    return
                headers = {k: v for k, v in
                           (nxt.get("headers") or {}).items()
                           if str(k).lower() != "range"}
                await _seg_prefetch_task(request, mg_next, url, dec,
                                         headers, nxt)
                if segprefetch.peek(mg_next, url) is not None:
                    segprefetch.mark_next_episode(first_seg=True)
        except asyncio.CancelledError:
            raise
        except (OSError, RuntimeError, ValueError, TypeError,
                AttributeError, KeyError, TimeoutError):
            _log.debug("next ep prefetch failed", exc_info=True)
            segprefetch.mark_next_episode(failed=True)
        finally:
            _NEXT_EP_INFLIGHT.discard(key)

    try:
        asyncio.get_running_loop().create_task(
            _run(), name="next-episode-prefetch")
    except RuntimeError:
        _log.debug("next ep prefetch without loop")
        _NEXT_EP_INFLIGHT.discard(key)
        return False
    return True


# ---- 真实时长（resume3-duration）----
# 背景：诊断定性客户端每次 record 都报 duration=0，且服务端 play/info /
# stream/list 也只给 duration=0，续播守门拿不到合法时长。
# 时长来源优先级：
#   1. CMS vod_duration（providers._map_vod 已取，标题级，见 inject.brief_duration）；
#   2. HLS playlist 的 EXTINF 求和（_fetch_playlist 已跟随 master 到媒体清单，
#      这里只对已取到的文本求和，不新增上游请求）；
#   3. history 里已存下的 record duration（客户端此前报过 >0 时复用）。
# stream/list 上无缓存时长时，等同一单飞 playlist 任务的上限（秒）：
# 超时/失败回退 0，不阻塞出线菜单、不阻塞播放。
_DURATION_PROBE_TIMEOUT = 2.0
# 单集时长超过 12 小时视为脏数据（与 providers.parse_duration 同口径）。
_DURATION_MAX_SECONDS = 43200


def _playlist_total_seconds(text) -> int:
    """媒体 playlist 的 EXTINF 求和（秒）。master 清单（只有
    EXT-X-STREAM-INF、没有 EXTINF）返回 0——变体清单由 _fetch_playlist
    在抓取时跟随，正常情况下到这里的已是媒体清单。"""
    if not text or not isinstance(text, str) or "#EXTINF" not in text:
        return 0
    total = 0.0
    for m in _EXTINF_RE.finditer(text):
        try:
            total += float(m.group(1))
        except ValueError:
            continue
    secs = int(round(total))
    return secs if 0 < secs <= _DURATION_MAX_SECONDS else 0


def _cached_playlist_seconds(picked: dict) -> int:
    """同步读 _PLAYLIST_CACHE 里已有的改写后清单并求和；无缓存返回 0，
    不发任何请求。过期条目先校验 120 秒 TTL：过期即删、不参与求和
    （过期清单的上游签名已失效，时长也不可信）。"""
    try:
        key = _playlist_cache_key(picked)
        hit = _PLAYLIST_CACHE.get(key)
    except Exception:
        _log.debug("_cached_playlist_seconds failed", exc_info=True)
        return 0
    if not hit:
        return 0
    if _now() - hit[0] > _playlist_ttl_for(hit[1]):
        _playlist_cache_drop(key)
        return 0
    body = hit[1]
    if body is _NOT_HLS or not isinstance(body, str):
        return 0
    return _playlist_total_seconds(body)


# ---- 跳过片头/片尾（playback-skip）----
# 生效路径：_build_playlist_body 在分片改写前对剧集点播媒体清单剪裁；
# CMS 里没有片头片尾时长（_map_vod 只有 vod_duration 总时长），
# 跳过秒数只能由用户在配置里给。客户端是否消费 play/info 里的
# skip_intro/skip_outro 标记未验证（无客户端源码），实际剪裁由
# 服务端清单完成，不依赖客户端。
# 续播换算：客户端在裁剪后清单上播放，其时钟 t=0 即原片头剪掉后的
# 位置；history.record 存的是客户端上报的 ts（已是裁剪后时间线），
# resume 原样取回即落在裁剪后时间线内，无需换算。开关启用前已存
# 的记录是原时间线上的 ts，启用后会整体偏后一个片头（反之亦然），
# 无法区分新旧记录，故不做换算，特此说明。
SKIP_SECONDS_MAX = 300


def _skip_seconds() -> tuple[int, int]:
    """当前生效的跳过秒数 (intro, outro)：开关关时对应项为 0。

    每次实时读配置（改值即时生效，无需重启）；配置读不到/非法时
    回落 (0, 0)，绝不影响播放。"""
    # 批B-5a：不再每清单 config.get() 整份深拷贝，只读 4 个标量键
    # （read_many 一次锁内取齐；无 read_many 的配置替身退 read 单键，
    # 再退 get()，语义与旧实现一致）。
    try:
        from app import config as _cfg
        read_many = getattr(_cfg, "read_many", None)
        if callable(read_many):
            intro_on, intro_raw, outro_on, outro_raw = read_many(
                "skip_intro_enabled", "skip_intro_seconds",
                "skip_outro_enabled", "skip_outro_seconds")
        elif callable(getattr(_cfg, "read", None)):
            intro_on = _cfg.read("skip_intro_enabled")
            intro_raw = _cfg.read("skip_intro_seconds")
            outro_on = _cfg.read("skip_outro_enabled")
            outro_raw = _cfg.read("skip_outro_seconds")
        else:
            d = _cfg.get() or {}
            intro_on, intro_raw = d.get("skip_intro_enabled"), \
                d.get("skip_intro_seconds")
            outro_on, outro_raw = d.get("skip_outro_enabled"), \
                d.get("skip_outro_seconds")
    except (ImportError, AttributeError, TypeError, ValueError):
        return (0, 0)
    try:
        import config as cfgmod
        intro = cfgmod.clamp_skip_seconds(intro_raw) if intro_on else 0
        outro = cfgmod.clamp_skip_seconds(outro_raw) if outro_on else 0
    except (AttributeError, TypeError):
        _log.debug("_skip_seconds failed", exc_info=True)
        return (0, 0)
    return (intro, outro)


def _skip_applies_to_brief(brief) -> bool:
    """跳过剪裁是否适用于该标题：仅剧集（TV）；电影/未知标题不剪。"""
    if not brief:
        return False
    try:
        return bool(inj.is_tv(brief))
    except (AttributeError, TypeError):
        return False


def _skip_adjusted_duration(duration: int, brief) -> int:
    """把原始时长扣掉已剪掉的片头片尾（仅剧集目标；开关关/电影原样返回）。"""
    intro, outro = _skip_seconds()
    if (intro, outro) == (0, 0) or not _skip_applies_to_brief(brief):
        return int(duration or 0)
    return max(0, int(duration or 0) - intro - outro)


def _trim_playlist(text: str, intro_seconds: int, outro_seconds: int) -> str:
    """按秒数剪掉媒体清单首尾分片（整分片剪，不切分片），返回新文本。

    只剪点播媒体清单：无 #EXTINF（master 清单）或无 #EXT-X-ENDLIST
    （直播滑动窗口）时原样返回；片头+片尾 >= 总时长时原样返回（不剪、
    不炸、不留空清单）。剪掉的分片整单元丢弃（其前的 #EXT-X-KEY /
    #EXT-X-DISCONTINUITY 等标签跟着走，保留分片的标签不动）；
    #EXT-X-MEDIA-SEQUENCE 按剪掉的片头分片数递增（缺失时补写）；
    #EXT-X-TARGETDURATION 不动（剩余分片最大时长 <= 原值，仍合法）。
    分片横跨跳过边界时保留该分片：实际剪掉的秒数 <= 配置秒数。"""
    if not text or not isinstance(text, str):
        return text
    intro = max(0, int(intro_seconds or 0))
    outro = max(0, int(outro_seconds or 0))
    if intro <= 0 and outro <= 0:
        return text
    if "#EXTINF" not in text or "#EXT-X-ENDLIST" not in text:
        return text
    lines = text.splitlines()
    first_inf = next((i for i, ln in enumerate(lines)
                      if ln.strip().startswith("#EXTINF:")), None)
    if first_inf is None:
        return text
    header = lines[:first_inf]
    rest = lines[first_inf:]
    # 单元：前置标签行 + #EXTINF + 分片 URI 行；最后一个 URI 之后的
    # 残行（#EXT-X-ENDLIST 等）进 footer，原样保留。
    units: list[dict] = []
    pending: list[str] = []
    pending_dur = 0.0
    pending_has_inf = False
    for ln in rest:
        s = ln.strip()
        if s.startswith("#EXTINF:"):
            # 畸形：上一单元无 URI（孤儿 EXTINF），标签行并入同一单元。
            try:
                pending_dur = float(s.split(":", 1)[1].split(",", 1)[0])
            except (ValueError, IndexError):
                pending_dur = 0.0
            pending_has_inf = True
            pending.append(ln)
        elif s.startswith("#"):
            pending.append(ln)
        elif s:
            units.append({"tags": pending, "dur": pending_dur,
                          "uri": ln, "has_inf": pending_has_inf})
            pending, pending_dur, pending_has_inf = [], 0.0, False
        else:
            pending.append(ln)
    footer = pending
    total = sum(u["dur"] for u in units if u["has_inf"])
    if total <= 0 or total <= intro + outro:
        return text
    drop_front = 0
    acc = 0.0
    for u in units:
        if not u["has_inf"] or u["dur"] <= 0:
            break  # 无法计时的分片不参与片头剪裁，保留
        if acc + u["dur"] <= intro:
            acc += u["dur"]
            drop_front += 1
        else:
            break
    drop_back = 0
    acc = 0.0
    for u in reversed(units[drop_front:]):
        if not u["has_inf"] or u["dur"] <= 0:
            break
        if acc + u["dur"] <= outro:
            acc += u["dur"]
            drop_back += 1
        else:
            break
    if drop_front == 0 and drop_back == 0:
        return text
    end = len(units) - drop_back if drop_back else len(units)
    kept = units[drop_front:end]
    if not kept:
        return text
    seq = 0
    seq_idx = None
    for i, ln in enumerate(header):
        m = re.search(r"#EXT-X-MEDIA-SEQUENCE:\s*(\d+)", ln)
        if m:
            seq = int(m.group(1))
            seq_idx = i
            break
    new_header = list(header)
    if seq_idx is not None:
        new_header[seq_idx] = f"#EXT-X-MEDIA-SEQUENCE:{seq + drop_front}"
    elif drop_front:
        insert_at = 1 if new_header and \
            new_header[0].strip() == "#EXTM3U" else 0
        new_header.insert(insert_at, f"#EXT-X-MEDIA-SEQUENCE:{drop_front}")
    out_lines = list(new_header)
    for u in kept:
        out_lines.extend(u["tags"])
        out_lines.append(u["uri"])
    out_lines.extend(footer)
    return "\n".join(out_lines) + "\n"


def _remember_episode_duration(og: str, index: int, seconds: int) -> bool:
    """探测到的时长缓存到集记录上，随 titles.json 持久化（store 防抖落盘）。

    键：剧集 brief["ep_durations"][str(index)]；电影直接写
    brief["duration"]。只补缺：已有 CMS 时长 / 已缓存探测时长时不覆盖，
    避免不同线路的清单长度差互相覆盖。失效条件：标题被重新搜索入库
    （brief_of 重建会带上新的 CMS duration，ep_durations 随旧 brief
    一起被替换）或集数/线路变化导致 brief 重建；失败回退：返回 False，
    调用方继续用 0，不影响播放。"""
    from app import store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    if not og or not seconds:
        return False
    try:
        seconds = int(seconds)
    except (TypeError, ValueError):
        return False
    if seconds <= 0 or seconds > _DURATION_MAX_SECONDS:
        return False
    try:
        brief = store.get_title_by_guid(og)
        if not brief:
            return False
        with store._lock:
            if inj.is_tv(brief):
                eps = brief.setdefault("ep_durations", {})
                key = str(int(index or 0))
                if eps.get(key):
                    return False
                eps[key] = seconds
            else:
                if brief.get("duration"):
                    return False
                brief["duration"] = seconds
            store._schedule_flush()
    except Exception:
        _log.debug("_remember_episode_duration failed", exc_info=True)
        return False
    return True


def _play_duration_for(ep: dict | None = None,
                       brief: dict | None = None) -> int:
    """play/info 返回的 duration：同步可得的来源按优先级取，
    均不发网络请求（playlist 只读已缓存的 _PLAYLIST_CACHE）。"""
    from app import history, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    intro_s, outro_s = _skip_seconds()
    if (intro_s, outro_s) != (0, 0):
        # 跳过片头/片尾开着且目标是剧集：duration 必须按裁剪后时间线给。
        # 1. 已缓存的裁剪后清单 EXTINF 求和（精确值，含分片边界取整）；
        # 2. CMS 标题时长减配置秒数（近似值，误差 < 一个分片）；
        # 3. 两者都没有时落回既有链：history 上报时长 / playlist 探测
        #    均为裁剪后时间线上的值，不再二次扣减。
        _b = brief
        if _b is None and ep is not None:
            try:
                _b = store.get_title_by_guid(ep.get("online_guid", ""))
            except (AttributeError, TypeError, KeyError):
                _log.debug("_play_duration_for failed: ep=%s", ep, exc_info=True)
                _b = None
        if _b is not None and inj.is_tv(_b):
            if ep is not None:
                try:
                    _target = store.get_episode_target(ep["ep_guid"])
                except (AttributeError, TypeError, KeyError):
                    _log.debug("_play_duration_for failed: ep=%s", ep, exc_info=True)
                    _target = None
                if _target:
                    _secs = _cached_playlist_seconds(_target)
                    if _secs:
                        return _secs
            _cms = inj.brief_duration(_b)
            if _cms:
                return max(0, _cms - intro_s - outro_s)
    if ep is not None:
        dur = inj.episode_duration(ep, brief)
        if dur:
            return dur
        try:
            rec = history.get(ep["ep_guid"])
        except Exception:
            _log.debug("_play_duration_for failed: ep=%s", ep, exc_info=True)
            rec = None
        if rec:
            dur = int(rec.get("duration", 0) or 0)
            if dur:
                return dur
        try:
            target = store.get_episode_target(ep["ep_guid"])
        except Exception:
            _log.debug("_play_duration_for failed: ep=%s", ep, exc_info=True)
            target = None
        if target:
            dur = _cached_playlist_seconds(target)
            if dur:
                _remember_episode_duration(
                    ep.get("online_guid", ""), target.get("index", 0), dur)
                return dur
        return 0
    if brief is not None:
        dur = inj.brief_duration(brief)
        if dur:
            return dur
        try:
            rec = history.get(brief["guid"])
        except Exception:
            _log.debug("_play_duration_for failed: ep=%s", ep, exc_info=True)
            rec = None
        if rec:
            dur = int(rec.get("duration", 0) or 0)
            if dur:
                return dur
        try:
            line = store.best_line(brief["guid"])
        except Exception:
            _log.debug("_play_duration_for failed: ep=%s", ep, exc_info=True)
            line = None
        if line:
            dur = _cached_playlist_seconds(
                {"online_guid": brief["guid"], "line": line, "index": 0})
            if dur:
                _remember_episode_duration(brief["guid"], 0, dur)
                return dur
    return 0


def _attach_play_duration(info: dict, *, ep: dict | None = None,
                          brief: dict | None = None) -> dict:
    """给 play/info 返回体补上 duration：顶层 duration 与 item.duration
    两处都给（客户端读哪个字段未证实，两者都给；normalize_detail 不裁剪
    字段，直通）。无真实时长时保持原值（0），不编造。"""
    try:
        dur = _play_duration_for(ep, brief)
    except Exception:
        _log.debug("_attach_play_duration failed: ep=%s", ep, exc_info=True)
        return info
    if dur:
        info["duration"] = dur
        item = info.get("item")
        if isinstance(item, dict):
            item["duration"] = dur
            item["runtime"] = int(dur / 60)
    # 跳过标记（信息性字段：客户端是否消费未验证，仅供端侧/诊断参考；
    # 实际剪裁由服务端清单完成，不依赖客户端）——仅剧集目标给。
    try:
        intro_s, outro_s = _skip_seconds()
        if (intro_s, outro_s) != (0, 0):
            _b = brief
            if _b is None and ep is not None:
                from app import store as _store
                try:
                    _b = _store.get_title_by_guid(ep.get("online_guid", ""))
                except (ImportError, AttributeError, TypeError, KeyError):
                    _b = None
            if _b is not None and inj.is_tv(_b):
                info["skip_intro"] = intro_s
                info["skip_outro"] = outro_s
    except (AttributeError, TypeError):
        _log.debug("_attach_play_duration failed: ep=%s", ep, exc_info=True)
    return info


# main 整条“解析+换线+建清单”的在途服务任务（mg|line|index -> Future）：慢源首个
# 请求只等到预算，超时回占位但后台任务继续跑完并写播放列表缓存，后续轮询直接命中。
# （上游 v1.0.0；键与上游一致：mg 是 URL 路径参数，index 为原值拼串。）
_MAIN_SERVE_FUT: dict[str, asyncio.Future] = {}
# 后台 _serve_normal 异常次数（bk -> 次数）：_serve_normal 体内无 try/except，
# 超时后等待者已拿到占位、引用丢弃，异常若无人取回只在 fut 被 GC 时打一条
# "Future exception was never retrieved"；done 回调取回后记在这里。
_MAIN_SERVE_BG_FAILS: dict[str, int] = {}
_MAIN_SERVE_BG_FAILS_MAX = 2000  # 失败计数键上限：淘汰最旧（计数非关键数据）
# P0：慢线超时画像（bk -> 最近一次占位超时时刻）。同一 mg/线/集在冷却期内
# 再次起播时首请求预算减半，避免每条重试都吃满 2.4s；成功后清除。
# （main 5989c7e 移植；状态与 _MAIN_SERVE_FUT 同住本模块，play_routes 消费）
_MAIN_SLOW_PENALTY: dict[str, float] = {}
_MAIN_SLOW_PENALTY_TTL = 60.0
_MAIN_SLOW_PENALTY_MAX = 2000
