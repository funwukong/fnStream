"""线路解析/确保可播（阶段 3 从 hls_race.py 拆出）。"""
from __future__ import annotations

import asyncio
import re
import time
import urllib.parse

from fastapi import Request
from fastapi.responses import RedirectResponse, Response

import features
import httpx
import providers
from playback_target import is_slow_line as target_is_slow_line
from playback_target import mode as playback_mode
from playback_target import needs_special_resolution
from fnlog import get_logger
from line_state import (_IDJ_FILTER_PER_LINE, trusted_predicted_target, _IDJ_FILTER_TOTAL,
                        _IDJ_PROBE_TIMEOUT, _PROBE_LAST_STATUS, _line_is_bad,
                        _mark_line_bad, _remember_fast, _remember_speed)
from playlist_cache import _NOT_HLS, _PROBE_DIRECT_TIMEOUT
from probe import (_bounded_put, _find_playable, _now, _probe_target,
                   _resurrect_start, _stage_mark)

_log = get_logger("app")

ONLINE_PREFIX = "/v/media/online"


async def _probe_playable_url(url: str, headers: dict) -> bool:
    """解出的媒体地址是否真能取到流：Range 取 1KB，2xx 且非 HTML
    报错页即算可播。Range 被拒（403/405/416）时退一次不带 Range 的
    GET 再判。只做可达性验证，不下载正片。"""
    hdrs = dict(headers or {})
    try:
        async with httpx.AsyncClient(timeout=_IDJ_PROBE_TIMEOUT,
                                     follow_redirects=True) as client:
            r = await client.get(url, headers={**hdrs, "Range": "bytes=0-1023"})
            if r.status_code in (403, 405, 416):
                r = await client.get(url, headers=hdrs)
            _PROBE_LAST_STATUS[url] = r.status_code
            if len(_PROBE_LAST_STATUS) > 512:
                _PROBE_LAST_STATUS.pop(next(iter(_PROBE_LAST_STATUS)), None)
            if r.status_code not in (200, 206):
                return False
            ctype = str(r.headers.get("content-type") or "").lower()
            if "text/html" in ctype:
                body = bytes(r.content[:16])
                return body.startswith(b"#EXTM3U")
            return True
    except (httpx.HTTPError, OSError, ValueError):
        _log.debug("_probe_playable_url failed: %s", url, exc_info=True)
        return False


async def _filter_idj_playable(targets: list[dict]) -> list[dict]:
    """idj 线路可播过滤：逐条调 _resolve_idj（副本），只留能解出
    http(s) 媒体地址且地址探活通过的线。单条 8 秒（sidecar 内超时，
    超时即放锁，不拖垮后续线路）、总预算 15 秒；已证实不可播的
    丢掉，未及检查的保留；一条都没留下时原样返回全部（fail-open，
    不把菜单置空）。非 idj 线原样保留。"""
    from app import _resolve_idj  # noqa: E402 延迟导入：避免与 app.py 循环导入
    if not targets:
        return targets
    deadline = time.monotonic() + _IDJ_FILTER_TOTAL
    kept: list[dict] = []
    for t in targets:
        if not t.get("idj"):
            kept.append(t)
            continue
        if time.monotonic() >= deadline:
            # 预算用完：未及检查的线保留，不误伤可播线。
            kept.append(t)
            continue
        cand = dict(t)
        try:
            ok = await _resolve_idj(cand, timeout=_IDJ_FILTER_PER_LINE)
        except Exception:
            _log.debug("_filter_idj_playable resolve failed: line=%s",
                       t.get("line"), exc_info=True)
            ok = False
        if (ok and isinstance(cand.get("url"), str)
                and cand["url"].startswith(("http://", "https://"))):
            # 只解出地址不够：地址本身可能是 403/过期/错误页，探活
            # 一次再留线，否则菜单上留一条点进去转圈的死线。
            # resolved 结果进缓存（_resolve_idj），main 同集复用，
            # 不再重复 play()；探活 403 多为签名失效，失效重解一次。
            probe_ok = await _probe_playable_url(
                cand["url"], cand.get("headers") or {})
            if (not probe_ok
                    and _PROBE_LAST_STATUS.get(cand["url"]) == 403
                    and cand.get("_idj_orig")
                    and time.monotonic() < deadline):
                try:
                    from play_proxy import (invalidate_idj_resolved,
                                            restore_idj_unresolved)
                    invalidate_idj_resolved(cand)
                    if restore_idj_unresolved(cand):
                        ok = await _resolve_idj(
                            cand, timeout=_IDJ_FILTER_PER_LINE)
                        if ok and str(cand.get("url") or "").startswith(
                                ("http://", "https://")):
                            probe_ok = await _probe_playable_url(
                                cand["url"], cand.get("headers") or {})
                except (ImportError, AttributeError, TypeError, ValueError,
                        httpx.HTTPError, OSError):
                    _log.debug("idj filter 403 re-resolve failed",
                               exc_info=True)
            if probe_ok:
                kept.append(t)
            else:
                _log.info("idj line filtered out as unplayable (probe failed): line=%s",
                          t.get("line"))
        else:
            _log.info("idj line filtered out as unplayable: line=%s",
                      t.get("line"))
    if not kept:
        # 一条都没解出：fail-open，原样返回全部，不把菜单置空。
        _log.warning("idj playable filter kept none, keeping all lines")
        return targets
    return kept


async def _ensure_playable(picked: dict, request: Request,
                           auto: bool = False) -> dict:
    """取流前确保目标可播。

    - auto=True（播放器自动起播，非用户手动切线）且开启最快线：先试可信
      预测线零竞速直出（trusted_predicted_target，记忆新鲜且够快时直接
      用该线、跳过竞速）；不可信/缺失时并行竞速选最快线。
    - 否则（用户手动选了某条线）且固定线直出开（默认）：直接用该线，不先探活；
      已知坏线仍故障切换到首个可用线。开关关时恢复旧行为：先探当前线，
      失败才记忆坏线并故障切换到首个可用线。
    返回应播放的 picked（可能已换成另一线路）。"""
    from app import _autofail_on, _fastest_on, _fixed_line_direct_on, _line_is_bad, _race_fastest, _resolve_if_needed  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    if not picked or not picked.get("online_guid"):
        return picked
    if playback_mode(picked) == "client_direct":
        return picked  # .db 直连单线：不竞速、不探活、不换线
    # idj1 插件不竞速：插件 play() 是串行 sidecar 调用，竞速测不出
    # 真实流速，反而把多个插件调用排进队列拖慢起播；跳过预测直出与
    # 并行竞速，只按顺序探活当前线，失败再顺序故障切换（下方 _find_playable）。
    if (auto and _autofail_on() and _fastest_on()
            and playback_mode(picked) not in ("idj", "poolpy")):
        direct = trusted_predicted_target(picked)
        if direct is not None:
            _log.info("预测零竞速直出: 《%s》%s 选用 %s，跳过竞速",
                      picked.get("title"), picked.get("ep_title") or "",
                      direct.get("line"))
            return direct
        winner = await _race_fastest(picked, request)
        if winner is not None:
            return winner
        # 竞速全失败：退回常规故障切换（探当前线/换线）
    if not _autofail_on():
        await _resolve_if_needed(picked, request)
        return picked
    if not auto and _fixed_line_direct_on():
        # 固定线直出（解冻第 1 项）：用户手动选线直接用该线，不再先探活，
        # 零新增同步网络等待；已知坏线仍按现有故障切换走 _find_playable，
        # 绝不返回已知死链。未探过的线不预判死活，真正死活由下游取清单
        # 失败换线（_serve_normal）与首分片验活兜底。
        if _line_is_bad(picked):
            good = await _find_playable(picked, request, skip_current=True)
            if good is not None:
                _log.info("手动选线为已知坏线，切换到可用线路: %s -> %s",
                          picked.get("line"), good.get("line"))
                return good
        return picked
    cur_bad = _line_is_bad(picked)
    if not cur_bad:
        if await _probe_target(picked, request):
            return picked
        _mark_line_bad(picked)
        _log.warning("线路不可用，自动换线: %s 《%s》%s",
                     picked.get("line"), picked.get("title"),
                     picked.get("ep_title"))
    good = await _find_playable(picked, request, skip_current=True)
    if good is not None:
        _log.info("自动切换到可用线路: %s -> %s", picked.get("line"), good.get("line"))
        return good
    # 所有真实线路都不可用：静默兜底到网盘高清线。
    # 网盘线是虚拟手动线（不在 store、不参与竞速/测速），只有到这一步才
    # arm —— 平时不触发搜索/转存，也就不会提前弹扫码。
    fallback = await _pansou_fallback_target(picked)
    if fallback is not None:
        _log.info("真实线路全不可用，静默兜底到网盘高清线: %s",
                  picked.get("line"))
        return fallback
    return picked


async def _pansou_fallback_target(picked: dict):
    """所有真实线路失效时的网盘高清兜底目标（不可用时返回 None）。

    触发条件严格：只在 _ensure_playable 走完真实线路故障切换仍无解时调用。
    这样网盘线不参与日常竞速、不会被主动优先选中，也不会提前要求扫码；
    只有当前线路真的卡死/失效时才被静默拉起。
    """
    try:
        from app import PANSOU_LINE, _pansou_available, _pansou_manual_arm, \
            _pansou_manual_target
    except Exception:
        return None
    if not _pansou_available():
        return None
    if picked.get("line") == PANSOU_LINE:
        return None
    try:
        idx = int(picked.get("index", 0) or 0)
    except (TypeError, ValueError):
        idx = 0
    title = picked.get("title") or picked.get("ep_title") or ""
    try:
        if title:
            _pansou_manual_arm(picked.get("media_guid") or "", title, idx)
    except Exception:
        _log.debug("pansou fallback arm failed", exc_info=True)
    return dict(_pansou_manual_target(idx),
                media_guid=picked.get("media_guid") or "",
                online_guid=picked.get("online_guid") or "",
                index=idx, title=title)


async def _resolve_if_needed(picked: dict, request: Request) -> dict:
    t0 = time.monotonic()
    try:
        return await _resolve_if_needed_inner(picked, request)
    finally:
        _stage_mark(request, "resolve", (time.monotonic() - t0) * 1000)


async def _resolve_if_needed_inner(picked: dict, request: Request) -> dict:
    """把播放页(/share/<id>)或 302 跳转地址解析成真实媒体地址（原地更新）。"""

    # 私有解析函数不在此无条件导入（③）：公开剥离后 app 无此符号，
    # 无条件导入会让公开版任何播放解析都 ImportError；改在下方各
    # PRIVATE 块内就地导入，剥离时导入与使用同删。
    from app import _resolve_idj, ext_client
    if playback_mode(picked) == "client_direct":
        return picked  # .db 直连：原始地址不解析、不改写
    # 红果线（官方同款）：整库 HEVC，Web/App 播放器直链 MP4 会转圈报错；
    # 默认给 resolver 地址补 mode=hls，内核转码 H.264 HLS 分片。
    _hg_url = str(picked.get("url") or "")
    if "hongguo_web" in _hg_url and "mode=" not in _hg_url:
        picked["url"] = _hg_url + ("&" if "?" in _hg_url else "?") + "mode=hls"
        # 预热下一集：后台请求 ep+1 清单，触发解密+转码，切集少等。
        try:
            import asyncio as _aio, re as _re
            _m = _re.search(r"/play/([^/]+)/(\d+)\.m3u8", _hg_url)
            if _m:
                _next = _hg_url[:_m.start(2)] + str(int(_m.group(2)) + 1) + _hg_url[_m.end(2):]
                _next += ("&" if "?" in _next else "?") + "mode=hls"
                async def _prewarm(u=_next):
                    # 延迟预热：转码单并发，立即预热下一集会淘汰当前集
                    # worker，首播反复失败；等当前集大概率产完再预热。
                    await _aio.sleep(50)
                    try:
                        import httpx as _hx
                        async with _hx.AsyncClient(timeout=20, trust_env=False) as _c:
                            await _c.get(u)
                    except (ImportError, AttributeError, TypeError, ValueError, OSError):
                        _log.debug("hongguo next-ep prewarm failed", exc_info=True)
                _aio.create_task(_prewarm())
        except (ImportError, AttributeError, TypeError, ValueError):
            _log.debug("hongguo prewarm schedule failed", exc_info=True)
    target_mode = playback_mode(picked)
    if target_mode == "poolpy":
        # 源池 py 集：沙盒子进程 playerContent 解析直链
        try:
            import sourcepool as _pool
            token = _pool.parse_poolpy_url(picked.get("url") or "")
            if token:
                got = await _pool.py_play(
                    token.get("pool") or "snapshot",
                    int(token.get("sid") or 0),
                    str(token.get("flag") or ""),
                    str(token.get("id") or ""))
                picked["url"] = got["url"]
                if got.get("headers"):
                    picked["headers"] = got["headers"]
                picked["direct"] = True
                picked["m3u8"] = bool(re.search(
                    r"\.m3u8(\?|$)", got["url"], re.I))
            else:
                picked["resolve_error"] = True
                picked["resolve_error_code"] = "poolpy_token_invalid"
                picked["resolve_error_msg"] = "py 集令牌无效"
        except (ValueError, RuntimeError, TimeoutError, OSError) as exc:
            _log.debug("poolpy resolve failed", exc_info=True)
            picked["resolve_error"] = True
            picked["resolve_error_code"] = "poolpy_resolve_failed"
            picked["resolve_error_msg"] = f"py 解析失败：{exc}"[:200]
        return picked
    if target_mode == "idj":
        if not await _resolve_idj(picked):
            return picked
    # >>> PRIVATE:DRPY
    if features.DRPY and target_mode == "drpy":
        from app import _resolve_drpy
        await _resolve_drpy(picked)
    # <<< PRIVATE:DRPY
    # >>> PRIVATE:DDUO
    elif target_mode == "xsrc" and features.DDUO:
        from app import _resolve_dduo_with_fallback
        await _resolve_dduo_with_fallback(picked, request)
    # <<< PRIVATE:DDUO
    if playback_mode(picked) == "redirect":
        real = await providers.resolve_redirect(
            ext_client(request), picked["url"],
            (picked.get("headers") or {}).get("Referer", ""))
        if real:
            picked["url"] = real
            picked["redirect"] = False
            picked["m3u8"] = bool(re.search(r"\.m3u8(\?|$)", real, re.I))
            picked.pop("resolve_error", None)
            picked.pop("resolve_error_code", None)
            picked.pop("resolve_error_msg", None)
        else:
            # 2A/P1-D3：跳转解析失败即定论，不占位转圈。
            picked["resolve_error"] = True
            picked["resolve_error_code"] = "redirect_resolve_failed"
            picked["resolve_error_msg"] = "跳转解析失败：未得到真实播放地址"
    if picked and picked.get("resolve"):
        # 网盘分享链接：先走转存分支（上游同款），失败再退回网页嗅探。
        # 顺序不能反 —— providers.resolve_share 只认网页播放页，对网盘分享
        # 链接必然抓不到 m3u8。
        _pan_done = False
        # >>> PRIVATE:PAN
        try:
            from app import _resolve_pan_share  # noqa: E402 延迟导入：避免与 app.py 循环导入
            _pan_done = await _resolve_pan_share(picked)
        except Exception:
            _log.debug("_resolve_pan_share failed", exc_info=True)
        # <<< PRIVATE:PAN
        if not _pan_done:
            real = await providers.resolve_share(
                ext_client(request), picked["url"],
                (picked.get("headers") or {}).get("Referer", ""))
            if real:
                picked["url"] = real
                picked["resolve"] = False
                picked.pop("resolve_error", None)
                picked.pop("resolve_error_code", None)
                picked.pop("resolve_error_msg", None)
            else:
                # 2A/P1-D3：网盘转存与网页嗅探均失败即定论，不占位转圈。
                picked["resolve_error"] = True
                picked["resolve_error_code"] = "share_resolve_failed"
                picked["resolve_error_msg"] = "分享链接解析失败：未找到可播地址"
    return picked


async def _probe_direct_media(request, url: str, headers: dict) -> bool:
    """无后缀地址是不是媒体直链：Range bytes=0-0 探一次上游，只读首字节。

    影探4K 的 pan.wo.cn /openapi/download?fid=… 与 cmecloud 裸对象 key
    既无 .mp4 也无 .m3u8 后缀；后缀判 mp4 失效时靠这次探测把直链判出来，
    回 _NOT_HLS 走 302 到 direct。探测失败（超时/异常/4xx/非媒体）一律
    返回 False，按原逻辑继续（仍可能取到无后缀清单），绝不卡死。
    """
    try:
        from app import ext_client  # noqa: E402 延迟导入：避免与 app.py 循环导入
        client = ext_client(request)
        probe_headers = dict(headers or {})
        probe_headers["Range"] = "bytes=0-0"
        req = client.build_request("GET", url, headers=probe_headers,
                                   timeout=_PROBE_DIRECT_TIMEOUT)
        resp = await client.send(req, stream=True, follow_redirects=True)
        try:
            status = int(getattr(resp, "status_code", 0) or 0)
            if status >= 400:
                return False
            ctype = str((resp.headers or {}).get("content-type", "")).lower()
            if ctype.startswith("video/") or ctype.startswith("audio/"):
                return True
            first = b""
            try:
                async for chunk in resp.aiter_bytes(64):
                    first = bytes(chunk or b"")[:64]
                    break
            except Exception:
                _log.debug("probe direct media read failed", exc_info=True)
                first = b""
            head = first.lstrip(b"\xef\xbb\xbf \t\r\n")
            if head.startswith(b"#EXTM3U"):
                return False
            if len(first) >= 8 and first[4:8] == b"ftyp":
                return True
            if "content-range" in (resp.headers or {}):
                if ctype.startswith(("application/vnd.apple.mpegurl",
                                     "application/x-mpegurl",
                                     "text/plain", "text/html")):
                    return False
                return True
            return False
        finally:
            try:
                await resp.aclose()
            except Exception:
                _log.debug("probe response close failed", exc_info=True)
                pass
    except Exception:
        _log.debug("probe direct media failed", exc_info=True)
        return False
