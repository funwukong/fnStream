"""preset/main 路由实现（阶段 3 从 hls_race.py 拆出）。"""
from __future__ import annotations

import asyncio
import re
import time
import urllib.parse

from fastapi import Request
from fastapi.responses import RedirectResponse, Response

import features
import httpx
import sourcehealth
from playback_target import is_slow_line as target_is_slow_line
from playback_target import mode as playback_mode
from playback_target import needs_special_resolution
from fnlog import get_logger
from line_state import (_autofail_on, _mid_switch_note_fail,
                        _mid_switch_note_ok, _remember_ep_bitrate,
                        idj_note_explicit_line, reorder_idj_start_targets, _episode_candidates, _line_is_bad,
                        _line_score, _mark_line_bad, _maybe_mid_switch,
                        _ordered_candidates, _race_candidates,
                        _remember_fast, _remember_speed)
from playlist_build import (_MAIN_SERVE_BG_FAILS, _MAIN_SERVE_BG_FAILS_MAX,
                            _MAIN_SLOW_PENALTY, _MAIN_SLOW_PENALTY_MAX,
                            _MAIN_SLOW_PENALTY_TTL,
                            _remember_episode_duration, _MAIN_SERVE_FUT,
                            _build_playlist_body, _cached_playlist_seconds,
                            _get_playlist_cached, _playlist_cache_key,
                            _playlist_total_seconds, _warm_playlist)
from playlist_cache import (_NOT_HLS, _PLAYLIST_CACHE, _PLAYLIST_NEG,
                            _playlist_cache_drop, _url_shape)
from probe import (_bounded_put, _find_playable, _resurrect_start, _get_state, _log_play_stage, _now,
                   _probe_latency, _set_state, _stage_mark, _stage_snapshot)
from resolve_line import (_ensure_playable, _filter_idj_playable,
                          _pansou_fallback_target, _resolve_if_needed)
from seg_support import (_direct_to_placeholder, _ph_key,
                         _placeholder_budget_check, _placeholder_budget_clear,
                         _placeholder_master_response, _placeholder_or_502,
                         _placeholder_playlist_response, _variant_stream_inf)
from seg_serve import _FETCH_TOTAL_BUDGET, _FETCH_TOTAL_BUDGET_FAST, _err_response

_log = get_logger("app")

ONLINE_PREFIX = "/v/media/online"


def _main_serve_fut_done(bk: str, fut: asyncio.Future):
    """_MAIN_SERVE_FUT 的 done 回调工厂。

    两件事，缺一不可：
    1. 取回异常：fut 若以异常结束，在此取回并记日志/统计（_MAIN_SERVE_BG_FAILS），
       不再等 GC 时才报 "Future exception was never retrieved"。已超时的等待者
       早已拿到占位，这里只记日志，不把异常抛回给任何人。
    2. 仅当字典里仍是同一个 future 才清理：窄窗口下若同键已建新 fut，无条件
       pop 会删掉新 fut，致单飞失效、后台重复启动昂贵解析。
    """
    def _drop(done: asyncio.Future) -> None:
        if not done.cancelled():
            exc = done.exception()
            if exc is not None:
                _bounded_put(_MAIN_SERVE_BG_FAILS, bk,
                             _MAIN_SERVE_BG_FAILS.get(bk, 0) + 1,
                             _MAIN_SERVE_BG_FAILS_MAX)
                _log.warning("慢线后台取流失败 %s: %s", bk, exc, exc_info=exc)
            else:
                _MAIN_SLOW_PENALTY.pop(bk, None)
        if _MAIN_SERVE_FUT.get(bk) is fut:
            _MAIN_SERVE_FUT.pop(bk, None)
    return _drop
# 仅【慢源】（爬虫/drpy/专有解码/小雅，常需十几秒解析）才用短预算先占位；普通
# CMS 直链不用预算、直接等出正片（恢复秒播），只在真正抓不到时才回占位。
# 配置 key：main_ready_budget（DEFAULTS 默认 2.4）；每次取 main 时经
# _main_slow_budget() 实时读取并夹取 [0.8, 2.8]，POST 改值即时生效，无需重启。
def _main_slow_budget() -> float:
    """慢线起播预算（秒）：每次实时读配置并夹取 [0.8, 2.8]，非法值回落 2.4。"""
    from app import config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        return config.main_ready_budget()
    except Exception:
        _log.debug("_main_slow_budget failed", exc_info=True)
        return 2.4


def _is_slow_line(p: dict) -> bool:
    """兼容入口：慢线判定统一由 playback_target 提供。"""
    return target_is_slow_line(p)


async def hls_preset_impl(mg: str, request: Request):
    _t0 = time.monotonic()
    _set_state(request, _play_stages={})
    resp = await _hls_preset_inner(mg, request)
    _total = (time.monotonic() - _t0) * 1000
    _picked = _get_state(request, "_failover_picked") \
        or _get_state(request, "_stage_picked")
    _src = _get_state(request, "_seg_source", "") or ""
    _log_play_stage(
        "preset", mg, _picked, request,
        placeholder=bool(resp.headers.get("X-fnmedia-Placeholder")),
        total_ms=_total, first_byte_ms=_total,
        outcome=f"{resp.status_code}" + (f":{_src}" if _src else ""))
    return resp


async def _hls_preset_inner(mg: str, request: Request):
    from app import _await_pending_chart, _chart_key_open, _denied_lib_response, _dodge_known_bad, _fastest_on, _online_target_viewable, _pan_match, _pick_episode, _viewer_ctx, app, chart_guid_by_media, remembered_fast_line, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    from app import PANSOU_LABEL, PANSOU_LINE, _pansou_available, _pansou_manual_target, _pansou_mark_real_play, _pansou_mark_user_pick, _pansou_reset  # noqa: E402,F401 PanSou 手动线
    idx0 = int(request.query_params.get("index", 0) or 0)
    # 用户手切网盘线的意图必须【最先】登记：影片此刻可能尚未绑定，下面
    # _pick_episode 为空会直接回占位 master 提前返回；若标记放在那之后，首次进
    # 播放页就会漏登记，导致 main 误判“非手切”回落 CMS、网盘线永远 arm 不起来。
    explicit_line = request.query_params.get("line")
    if explicit_line == PANSOU_LINE:
        _pansou_mark_user_pick(mg)
    elif explicit_line:
        # 播放器带着一条真实线路来拉流 = 这部片正在用真实线路播放（正常起播
        # 或从网盘线切回来都走这里）。登记「本片有真实起播证据」，作为之后
        # 从清晰度菜单切网盘线的前提。
        _pansou_mark_real_play(mg)
        # 播放页手切到任何“非网盘线”都要清掉网盘手切意图，否则后续不带
        # line 的 main/preset 请求会被残留意图反复拉回网盘线（表现为从网盘线
        # 切其他线路后放不出来、又被弹回网盘线）。
        _pansou_reset(mg)
    # direct/mp4 取流失败回跳入口：直接给占位 master，不再枚举可能同样失效的线路
    if request.query_params.get("ph") == "1":
        return _placeholder_master_response(idx0)
    failed_g = await _await_pending_chart(mg)
    picked = _pick_episode(mg, request)
    if not picked:
        # P0-3：未绑定榜单片且榜单库打不开时不给占位 master，直接 -6（403）。
        chart_g = chart_guid_by_media(mg)
        if chart_g and not _chart_key_open(request, chart_g, _ctx=_viewer_ctx(request)):
            return _denied_lib_response(status_code=403)
        # 线路未就绪：回占位 master，由 main(phwait) 继续等待并自动切正片；
        # 播放器先进入加载页，不弹“播放出错”、线路菜单不被锁死（上游 v0.2.65）。
        return _placeholder_master_response(idx0)
    # P0-3：已知在线标题但打不开任一归属库时直接 -6（403）。
    if _online_target_viewable(request, picked, mg, _ctx=_viewer_ctx(request)) is False:
        return _denied_lib_response(status_code=403)
    # .db 直连播放：旧 preset 链接 302 原始地址，不出变体菜单、
    # 不竞速、不占位（_pick_episode 已按当前配置动态打
    # client_direct，brief 烘焙标记同样命中；仅 http(s)）。
    if playback_mode(picked) == "client_direct" and str(
            picked.get("url") or "").startswith(("http://", "https://")):
        return RedirectResponse(str(picked["url"]), status_code=302,
                                headers={"Cache-Control": "no-store"})
    # 起播即跳过已知坏线（用户显式选线除外）
    picked = _dodge_known_bad(picked, request)
    _set_state(request, _stage_picked=picked)
    if request.query_params.get("line"):
        idj_note_explicit_line(picked, request.query_params.get("line"))
    # 注意：此处不 await _resolve_if_needed —— preset 只输出线路变体菜单，
    # 播放页/跳转/专有解码延迟到该线路被选中取 main 时再做，避免拖慢首屏。
    # play/play 选定线路后会带 line/index；此时只输出该线路，避免与清晰度菜单重复
    explicit_line = request.query_params.get("line")
    if explicit_line:
        # _pick_episode 已按 line/index 解析出该线路完整 target（含
        # redirect/resolve/xsrc 标志）；这里原样使用，真正解析推迟到取 main 时。
        targets = [picked]
    else:
        targets = store.target_lines(picked)
    # 用户手动指定 PanSou 高清线：只输出这一条（真正搜索+转存延迟到拉占位分片时）。
    # 意图已在函数入口（picked 早退之前）登记；此处直接输出网盘单变体。
    # 线路墙卡种子（picked 本身就是手动 target）同样只输出这一条。
    if explicit_line == PANSOU_LINE or picked.get("_pansou_manual"):
        _pq = urllib.parse.urlencode(
            {"line": PANSOU_LINE, "index": int(picked.get("index", 0) or 0)})
        master = ("#EXTM3U\n#EXT-X-VERSION:3\n"
                  f'#EXT-X-STREAM-INF:BANDWIDTH=1,PROGRAM-ID=1,NAME="{PANSOU_LABEL}"\n'
                  f"main.m3u8?{_pq}\n")
        return Response(master, media_type="application/vnd.apple.mpegurl")
    # 菜单末尾【全局】追加一条“网盘高清（PanSou）”手动线（驱动模块在时）。
    # 任何起播入口都要加，保证所有线路菜单都能看到它。它不进全局搜索、
    # 不参与测速、不自动触发，只有用户手动切到它才转存。
    if _pansou_available() and not any(t.get("_pansou_manual") for t in targets):
        targets.append(_pansou_manual_target(int(picked.get("index", 0) or 0)))
    # 起播速度优先：preset 只枚举候选线路，不在关键路径解析播放页/302/专有解码，
    # 那些动作延迟到该线路真正被选中取 main 时才做。
    hls_targets = []
    # 任何可按需解析的专有直链都要进菜单，死活在 main 探测。
    for t in targets:
        if t.get("m3u8") or re.search(r"\.(m3u8|mp4)(\?|$)", t.get("url", ""), re.I) \
                or t.get("resolve") or t.get("redirect") or needs_special_resolution(t) \
                or t.get("_pansou_manual"):
            hls_targets.append(t)
    if not hls_targets:
        return _err_response("no hls line", 404, "no_hls_line")
    # idj1 只显示可播线路：有 idj 线时逐条解析，只保留能解出真实
    # 媒体地址的 idj 线；非 idj 线不受影响。用户已显式选线时不滤
    # （单条线是用户自己的选择，死活由 main 判定）。
    if not explicit_line and any(t.get("idj") for t in hls_targets):
        hls_targets = await _filter_idj_playable(hls_targets)

    # 分辨率探测模块已搁置：线路菜单只显示线路名，不追加分辨率标签。
    idx = int(picked.get("index", 0) or 0)

    # 自动起播：把上一次竞速选出的最快线排到首位（稳定用线）；用户显式选线时不动顺序
    # 冻结：最快线记忆仍是首要顺序；线路卡的种子只作次级 tiebreak，绝不盖过最快线。
    # idj1 插件不竞速：首变体不带 auto=1（main 见 auto=1 才会跑竞速），
    # 菜单也不按最快线记忆排序。
    auto_mode = ((not explicit_line) and _fastest_on()
                 and playback_mode(picked) != "idj")
    seed_line = request.query_params.get("seed_line") or ""
    if auto_mode:
        fast = remembered_fast_line(picked)
        if fast or seed_line:
            hls_targets.sort(key=lambda t: (
                bool(t.get("_pansou_manual")),
                t["line"] != fast if fast else True,
                t["line"] != seed_line if seed_line else True))
    else:
        # 手动/菜单模式：网盘线（高质量原画）排在在线线之前，便于直接选到网盘资源；
        # 但 PanSou 手动线（需搜索+转存）永远排最后，绝不作默认。
        hls_targets.sort(key=lambda t: (
            bool(t.get("_pansou_manual")),
            0 if _pan_match(str(t.get("url") or "")) else 1))

    # 修 bug「idj慢线有实测吞吐却永不换线」：idj 不竞速，默认线
    # 实测吞吐 < 码率一半时把同集其他线排到首变体（下次起播自动
    # 换线）；显式选线/种子线（手切）不动，冷却/手切在 helper 内。
    if not explicit_line and not seed_line and not auto_mode:
        hls_targets = reorder_idj_start_targets(picked, hls_targets)

    def variant_uri(t: dict, is_auto_first: bool = False) -> str:
        q = {"index": idx, "line": t["line"]}
        # 仅播放器自动起播的首选变体带 auto=1（取 main 时触发竞速选最快线）；
        # 用户手动切到的其它变体不带，严格尊重其选择
        if is_auto_first:
            q["auto"] = "1"
            if seed_line:
                # 种子首变体不 pin line：main 见到 auto=1 且无显式 line 才会
                # 真正跑并行竞速（_race_fastest）；种子经 seed_line 参与候选排序。
                q.pop("line")
                q["seed_line"] = seed_line
        return "main.m3u8?" + urllib.parse.urlencode(q)

    if len(hls_targets) == 1:
        # 单线路：无 RESOLUTION 的单一变体（分辨率探测已搁置，不再写死占位分辨率）
        master = ("#EXTM3U\n#EXT-X-VERSION:3\n"
                  "#EXT-X-STREAM-INF:BANDWIDTH=2000000\n"
                  f"{variant_uri(hls_targets[0], auto_mode)}\n")
    else:
        # 多线路：无 RESOLUTION 的变体，飞牛 HLS 播放器呈现为可切换「线路」
        out = ["#EXTM3U", "#EXT-X-VERSION:3"]
        for i, t in enumerate(hls_targets):
            out.append(_variant_stream_inf(t, i))
            # 仅首个（自动起播）变体带 auto=1
            out.append(variant_uri(t, auto_mode and i == 0))
        master = "\n".join(out) + "\n"
    return Response(master, media_type="application/vnd.apple.mpegurl")


def _is_media_playlist(text: str) -> bool:
    return "#EXTINF" in text or "#EXT-X-TARGETDURATION" in text


def _variant_bandwidth_bps(text: str) -> int:
    """master 首变体的 BANDWIDTH（bps），无则 0。"""
    lines = (text or "").splitlines()
    for i, raw in enumerate(lines):
        ln = raw.strip()
        if ln.startswith("#EXT-X-STREAM-INF"):
            m = re.search(r"BANDWIDTH=(\d+)", ln)
            # 只认紧跟变体 URI 的那条（首变体，与 _first_variant 一致）
            if m and any(x.strip() and not x.strip().startswith("#")
                         for x in lines[i + 1:]):
                return int(m.group(1))
            return 0
    return 0


def _first_variant(text: str, base: str) -> str | None:
    """从 master 播放列表里取第一个变体（子 m3u8）的绝对地址。"""
    uri = None
    for raw in text.splitlines():
        s = raw.strip()
        if not s or s.startswith("#"):
            continue
        uri = s
        break
    if not uri:
        return None
    return urllib.parse.urljoin(base, uri)


# 取清单/分片单次操作的总耗时上限（秒，2A/P1-D5）：_fetch_playlist 与
# 分片重试共享该预算，不再按“次数×单次超时”累到 120–135 秒。


async def _fetch_playlist(request: Request, url: str, headers: dict,
                          tries: int = 3, timeout: float = 15.0,
                          picked: dict | None = None,
                          deadline: float | None = None):
    t0 = time.monotonic()
    try:
        return await _fetch_playlist_inner(
            request, url, headers, tries=tries, timeout=timeout,
            picked=picked, deadline=deadline)
    finally:
        _stage_mark(request, "playlist", (time.monotonic() - t0) * 1000)


async def _fetch_playlist_inner(request: Request, url: str, headers: dict,
                                tries: int = 3, timeout: float = 15.0,
                                picked: dict | None = None,
                                deadline: float | None = None):
    """抓取并跟随嵌套 master，返回最终媒体列表文本与其基准 URL。失败返回 (None,url)。

    失败原因记到 picked["_fetch_fail_reason"]（异常类型名或 HTTP <状态码>），
    供播放链诊断用；picked 为 None 时只记日志。
    deadline：总耗时上限（loop.time() 绝对时间戳）；不传时默认 60 秒
    （2A/P1-D5）。网盘 45s 超时只在首次尝试足额使用，后续尝试受剩余
    预算压缩，总耗时封顶 60 秒。
    """
    # 网盘播放代理首次需转存+实时换链，给更宽裕的超时
    from app import ext_get_retry  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    if "/v/api/ext/pan/" in url and timeout <= 15.0:
        timeout = 45.0
    if deadline is None:
        deadline = asyncio.get_running_loop().time() + (
            _FETCH_TOTAL_BUDGET if "/v/api/ext/pan/" in url
            else _FETCH_TOTAL_BUDGET_FAST)
    cur, text = url, None
    for _ in range(4):
        try:
            # 必须传 timeout（网盘线路上面算出的 45s）；写死 15.0 会让
            # 转存耗时 16~19s 的网盘清单被砍掉 → 换线 → 「该线路文件不存在」。
            r = await ext_get_retry(request, cur, headers, tries=tries,
                                    timeout=timeout, deadline=deadline)
        except Exception as exc:
            # 抓取失败即整表失败，调用方据此换线；记异常类型与 URL 形态，不记完整地址。
            _log.warning("playlist fetch failed: error=%s url=%s m3u8=%s",
                         type(exc).__name__, _url_shape(cur),
                         bool(picked.get("m3u8")) if picked else None)
            if isinstance(picked, dict):
                picked["_fetch_fail_reason"] = type(exc).__name__
            return None, cur
        if r.status_code != 200:
            _log.warning("playlist fetch failed: error=HTTP %s url=%s m3u8=%s",
                         r.status_code, _url_shape(cur),
                         bool(picked.get("m3u8")) if picked else None)
            if isinstance(picked, dict):
                picked["_fetch_fail_reason"] = f"HTTP {r.status_code}"
                if r.status_code == 403:
                    # idj resolved 签名失效：失效缓存，调用方重解
                    try:
                        from play_proxy import invalidate_idj_resolved
                        invalidate_idj_resolved(picked)
                    except (ImportError, AttributeError, TypeError,
                            ValueError):
                        _log.debug("invalidate idj on playlist 403 failed",
                                   exc_info=True)
            return None, cur
        text = r.text
        if _is_media_playlist(text):
            break
        # master 变体码率捕获（idj 慢线判定用）：跟随首变体前记下
        # 其 BANDWIDTH，不改选变体逻辑（竞速/选线判定不动）。
        if isinstance(picked, dict):
            _bw = _variant_bandwidth_bps(text)
            if _bw:
                picked["_bandwidth_bps"] = _bw
                _remember_ep_bitrate(picked, _bw / 8.0 / 1024.0)
        nxt = _first_variant(text, cur)
        if not nxt or nxt == cur:
            break
        cur = nxt
    return text, cur


async def hls_main_impl(mg: str, request: Request):
    _t0 = time.monotonic()
    _set_state(request, _play_stages={})
    resp = await _hls_main_inner(mg, request)
    _total = (time.monotonic() - _t0) * 1000
    _picked = _get_state(request, "_failover_picked") \
        or _get_state(request, "_stage_picked")
    _src = _get_state(request, "_seg_source", "") or ""
    _log_play_stage(
        "main", mg, _picked, request,
        placeholder=bool(resp.headers.get("X-fnmedia-Placeholder")),
        total_ms=_total, first_byte_ms=_total,
        outcome=f"{resp.status_code}" + (f":{_src}" if _src else ""))
    return resp


async def _hls_main_inner(mg: str, request: Request):
    from app import _autofail_on, _await_pending_chart, _chart_key_open, _denied_lib_response, _dodge_known_bad, _ensure_playable, _get_playlist_cached, _main_slow_budget, _online_target_viewable, _pick_episode, _verify_rewritten_first_seg, _viewer_ctx, app, chart_guid_by_media  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    from app import (_PANSOU_MAN_SNAP, _pansou_manual_arm,  # noqa
                     _pansou_manual_state, _pansou_reset, store)
    from pansou import _pansou_snapshot  # noqa: E402 PanSou 手动线
    _req_t0 = time.time()  # hls_main 入口处、任何分支之前（上游 v1.0.0）

    def _budget_left(floor: float) -> float:
        # 首次 main 的总预算：从请求进入起计，含绑定等待、选线、dodge 等前置耗时。
        # 时钟用 time.time()（墙钟），与 _PLAYLIST_CACHE 的时间戳口径一致。
        # 预算每次实时读配置（_main_slow_budget），改值即时生效。
        from app import _main_slow_budget  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        return max(floor, _main_slow_budget() - (time.time() - _req_t0))

    phwait = request.query_params.get("phwait") == "1"
    failed_g = await _await_pending_chart(mg)
    picked = _pick_episode(mg, request)
    if not picked:
        # P0-3：未绑定榜单片且榜单库打不开时不给占位，直接 -6（403）。
        chart_g = chart_guid_by_media(mg)
        if chart_g and not _chart_key_open(request, chart_g, _ctx=_viewer_ctx(request)):
            return _denied_lib_response(status_code=403)
        # 占位自修复通道（上游 v0.2.65/v0.2.70）：只有显式 phwait 的准备通道保留占位，
        # 期间一律回占位 HLS（200），绝不返回 4xx/5xx 锁死菜单；普通 main 仍按
        # v0.2.42 不用无限占位掩盖“未找到片源”。
        if phwait:
            return _placeholder_or_502(mg)
        if failed_g:
            return Response("暂无可用在线片源", status_code=503)
        return Response("not found", status_code=404)
    # P0-3：已知在线标题但打不开任一归属库时直接 -6（403）。
    if _online_target_viewable(request, picked, mg, _ctx=_viewer_ctx(request)) is False:
        return _denied_lib_response(status_code=403)
    # .db 直连播放：旧 main 链接 302 原始地址，不抓清单不去广告
    # （动态判定/烘焙标记统一走 client_direct，仅 http(s)）。
    if playback_mode(picked) == "client_direct" and str(
            picked.get("url") or "").startswith(("http://", "https://")):
        return RedirectResponse(str(picked["url"]), status_code=302,
                                headers={"Cache-Control": "no-store"})
    explicit_line = request.query_params.get("line")
    auto_play = request.query_params.get("auto") == "1" and not explicit_line
    request.state._play_mg = mg  # 供探测复用播放列表构建、填充缓存
    # 起播即跳过已知坏线（用户显式选线除外），避免无谓探测延迟
    # （与上游一致：dodge 在分发前，不在 _serve_normal 内。）
    picked = _dodge_known_bad(picked, request)
    _set_state(request, _stage_picked=picked, _main_timed_out=False)
    if explicit_line:
        idj_note_explicit_line(picked, explicit_line)

    async def _serve_normal(picked: dict):
        # P0（2026-12-18 日志复盘）：解析失败是定论，没有自愈可能。旧实现带着
        # resolve_error 继续 _ensure_playable / 取清单，日志里表现为 TV 每 2 秒
        # 重拉 main 得到 200 占位与 502 交替（idj-b7fc4e165f2640 线 url=1），
        # 反复触发 sidecar 解析。这里入口即定论：标坏线 + 直接 502。
        if picked.get("resolve_error"):
            _mark_line_bad(picked)
            return Response(picked.get("resolve_error_msg") or "规则解析失败",
                            status_code=502)
        # 整条“解析+换线+建清单”服务逻辑（上游 v1.0.0 _serve_normal）。
        # 解冻第 3 项：pick_faster_line（播放中静默换线）已接线——见下方
        # _maybe_mid_switch；_cached_sibling_playlist 仍是冻结功能，本次不搬。
        # 线路健康探测 + 自动选最快线
        from app import _autofail_on, _ensure_playable, _get_playlist_cached, _pick_episode, _verify_rewritten_first_seg  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        # 播放中静默换线（解冻第 3 项）：_mid_switched_from 记换线前的原线，
        # 新线取不到清单时回退它重试一次（见下方 body is None 分支）。
        _mid_switched_from = None
        if _autofail_on():
            picked = await _ensure_playable(picked, request, auto=auto_play)
            # 若自动换到了别的线路，后续 _pick_episode 仍按 query 的旧线解析；用换好的目标
            request.state._failover_picked = picked
            # 当前线在播放中劣化时静默切到同集更快的线：仅 auto 起播可换，
            # 用户手动选线（auto=False）不动，开关关时不动；首播无分片历史不换
            _switched = _maybe_mid_switch(picked, auto_play)
            if _switched is not None:
                _mid_switched_from = picked
                picked = _switched
                request.state._failover_picked = picked



        body = await _get_playlist_cached(mg, picked, request)
        if body is None and _mid_switched_from is not None:
            # 静默换过去的新线取不到清单：记一次换线失败，回退原线重试一次；
            # 原线也取不到时再走下面既有失败路径（不再无限换线）。
            _mid_switch_note_fail(picked)
            _log.info("静默换线失败，回退原线 %s -> %s",
                      picked.get("line"), _mid_switched_from.get("line"))
            picked = _mid_switched_from
            _mid_switched_from = None
            request.state._failover_picked = picked
            body = await _get_playlist_cached(mg, picked, request)
        if body is None:
            # 当前线抓取失败：记忆并自动换一条已探测可用的线路重试一次
            if _autofail_on():
                _mark_line_bad(picked)
                alt = await _find_playable(picked, request, skip_current=True)
                if alt is not None:
                    _log.info("播放列表抓取失败，自动换线 %s -> %s",
                              picked.get("line"), alt.get("line"))
                    picked = alt
                    request.state._failover_picked = alt
                    # 小雅等非 HLS 直链

                    body = await _get_playlist_cached(mg, picked, request)
        if body is None:
            # 解析失败（规则详情为空/不可播/需 X5）时直接给硬错误：
            # 慢线占位会让客户端一直转圈，而解析失败没有"后台自愈"的可能。
            # resolve_error 由解析链写入（无写入方时该分支不触发，属预留钩子）。
            if picked.get("resolve_error"):
                # P0：解析失败是定论（不是瞬时抖动），记坏线让后续起播直接
                # 绕过（_dodge_known_bad），避免同一条死线被 TV 每 2 秒重试。
                _mark_line_bad(picked)
                return Response(picked.get("resolve_error_msg") or "规则解析失败",
                                status_code=502)
            # 上游 v0.2.42/v0.2.70：普通 CMS 抓流失败直接报错，不返回假 HLS 造成无限占位；
            # 爬虫等慢源仍保留占位自愈通道（后台找线，下次轮询切正片）。
            if _is_slow_line(picked):
                return _placeholder_or_502(mg, _ph_key(mg, picked))

            return _err_response("fetch fail upstream", 502,
                                 "fetch_fail")
        if _mid_switched_from is not None:
            # 静默换线成功出流：清零该集失败计数（下次劣化可再换）
            _mid_switch_note_ok(picked)
        if body is _NOT_HLS:

            # 预判为 HLS、解析后实为 mp4：302 到直链代理（direct 复用已解析结果）
            q = urllib.parse.urlencode({"line": picked["line"], "index": picked["index"]})
            _placeholder_budget_clear(_ph_key(mg, picked))
            return RedirectResponse(f"{ONLINE_PREFIX}/{mg}/direct?{q}", status_code=302)
        # 真实时长（resume3-duration）：手头已是最终媒体清单，EXTINF 求和
        # 后缓存到集记录上，供下次 play/info / stream/list / play/list
        # 直接用，不新增请求；失败（0）不影响播放。
        _remember_episode_duration(
            picked.get("online_guid", ""), picked.get("index", 0),
            _playlist_total_seconds(body))
        # 清单活、分片死（如某源 CDN 删流）：先在已解析清单上验首个分片，失败则
        # 标记坏线，并启动「按片名全网回源」后台任务。回源较慢，首个请求不阻塞到
        # 网关超时，而是让客户端（本就每 3 秒重试）在后台找到可播源后的下一次请求
        # 经 _MEDIA_REDIRECT 命中新记录。
        _verify_ok = True
        if _autofail_on():
            _verify_ok = await _verify_rewritten_first_seg(
                body, request, picked)
            if (not _verify_ok
                    and picked.get("_verify_status") == 403
                    and picked.get("_idj_orig")):
                # 首分片 403 = idj 签名失效：失效已做，重解+重建
                # 清单+再验活一次，不直接判坏线全网回源。
                try:
                    from play_proxy import restore_idj_unresolved
                    _playlist_cache_drop(_playlist_cache_key(picked))
                    if restore_idj_unresolved(picked):
                        body2 = await _get_playlist_cached(
                            mg, picked, request)
                        if body2 and body2 is not _NOT_HLS and \
                                await _verify_rewritten_first_seg(
                                    body2, request, picked):
                            body = body2
                            _verify_ok = True
                except (ImportError, AttributeError, TypeError, ValueError,
                        KeyError, httpx.HTTPError, OSError):
                    _log.debug("verify 403 idj re-resolve failed",
                               exc_info=True)
        if _autofail_on() and not _verify_ok:
            _mark_line_bad(picked)
            status = await _resurrect_start(picked, mg)
            if status == "ok":
                alt = _pick_episode(mg, request)
                if alt:
                    body2 = await _get_playlist_cached(mg, alt, request)
                    if body2 and body2 is not _NOT_HLS:

                        _placeholder_budget_clear(_ph_key(mg, alt))
                        return Response(body2, media_type="application/vnd.apple.mpegurl",
                                        headers={"Cache-Control": "no-cache",
                                                 "Access-Control-Allow-Origin": "*"})
            if status == "fail":

                return _err_response(
                    "暂无可播线路（该源分片已失效，且未找到其他可用源）",
                    502, "no_line_alive")
            # running：慢源回直播式占位（200），播放器周期重拉 main 即转正，不弹错；
            # 普通源仍让客户端 3 秒后重试，不返回占位视频（上游 v0.2.42）。
            if _is_slow_line(picked):

                return _placeholder_or_502(mg, _ph_key(mg, picked))
            # running：让客户端稍候重试，不返回错误清单

            return Response("正在为你寻找可用线路…", status_code=503,
                            headers={"Retry-After": "3",
                                     "Access-Control-Allow-Origin": "*"})
        _sk = sourcehealth.source_key_of(picked.get("line"), picked)
        if _sk:
            # 播出成功：取流域复活（只清取流级计数，搜索级计数不动）。
            sourcehealth.record(_sk, True, level="stream")

        _placeholder_budget_clear(_ph_key(mg, picked))
        return Response(body, media_type="application/vnd.apple.mpegurl",
                        headers={"Cache-Control": "no-cache",
                                 "Access-Control-Allow-Origin": "*"})

    # ===== 手动 PanSou 高清线：必须有真实手切意图才搜索/转存 =====
    # _pick_episode 在无意图时已把该线剥掉，不会走到这里；走到这里即手切。
    # PanSou 变体 BANDWIDTH=1 最低，自适应码率不会选它；这里只待命（带片名），
    # 真正搜索/转存发生在播放器拉占位分片时（placeholder kick），绝不在
    # main 里阻塞搜索（main 会被菜单预取）。
    if picked.get("_pansou_manual"):
        _pidx = int(picked.get("index", 0) or 0)
        if _pansou_manual_state(mg) == "ready":
            # 同 _pick_episode：过期快照直接丢弃，退回占位等重转存。
            _snap = _pansou_snapshot(mg, mark_stale=True)
            if _snap:
                _np = dict(_snap, index=_pidx)
                _np.setdefault("online_guid", picked.get("online_guid") or "")
                _np.setdefault("kind", picked.get("kind") or "title")
                _np.setdefault("title", picked.get("title") or "")
                request.state._failover_picked = _np
                request.state._play_mg = mg
                return await _serve_normal(_np)
        _title = picked.get("title") or ""
        if not _title:
            try:
                _base = store.resolve_media_guid(mg)
                if _base:
                    _title = _base.get("title") or _base.get("ep_title") or ""
                    if not _title and _base.get("online_guid"):
                        _rec = store.get_title_by_guid(_base["online_guid"])
                        _title = (_rec or {}).get("title") or ""
            except Exception:
                _log.debug("hls_main pansou title failed", exc_info=True)
        if _title:
            _pansou_manual_arm(mg, _title, _pidx)
        return _placeholder_or_502(mg, _ph_key(mg, picked))

    # 起播策略（上游 v1.0.0）：
    #  - 普通 CMS 直链：同步等到真清单，每次 main 独立执行，不做外层单飞合并，
    #    否则前一次探测卡住时，后续重试全部挂在同一个 _serve_normal 上。
    #  - 仅爬虫/drpy/专有解码/小雅这类慢源：短预算到点先回占位、后台自愈，
    #    播放器周期重拉转正片。
    if picked.get("resolve_error"):
        # 同上：解析已失败（例如 preset 阶段已解过且失败），外层不再起后台任务
        # 或给占位，直接 502 让播放器换线。
        _mark_line_bad(picked)
        return Response(picked.get("resolve_error_msg") or "规则解析失败",
                        status_code=502)
    slow_source = _is_slow_line(picked)
    if not slow_source:
        # v0.2.42：普通 CMS 每次 main 独立执行。不要在外层再做单飞合并，
        # 否则前一次探测卡住时，后续重试全部挂在同一个 _serve_normal 上。
        return await _serve_normal(picked)
    # 仅慢源保留单飞与短预算自愈，避免后台重复启动昂贵转存/爬虫任务。
    bk = f"{mg}|{picked.get('line')}|{picked.get('index', 0)}"
    fut = _MAIN_SERVE_FUT.get(bk)
    _existed = fut is not None
    if fut is None:
        fut = asyncio.ensure_future(_serve_normal(picked))
        _MAIN_SERVE_FUT[bk] = fut
        fut.add_done_callback(_main_serve_fut_done(bk, fut))

        def _bg_stage_log(_f, _mg=mg, _picked=picked, _req=request,
                          _t0=_req_t0):
            # 外层已超时回占位时，后台完成再打一条正片分段，
            # 与占位那条 placeholder=1 对照验收。
            try:
                if getattr(_req.state, "_main_timed_out", False):
                    _resp = _f.result() if not _f.cancelled() else None
                    _log_play_stage(
                        "main", _mg,
                        getattr(_req.state, "_failover_picked", _picked),
                        _req,
                        placeholder=bool(_resp is not None and _resp.headers.get(
                            "X-fnmedia-Placeholder")),
                        total_ms=(time.time() - _t0) * 1000,
                        first_byte_ms=(time.time() - _t0) * 1000,
                        outcome=f"bg_done:{getattr(_resp, 'status_code', '-')}")
            except (AttributeError, TypeError, ValueError,
                    asyncio.CancelledError):
                _log.debug("bg stage log failed", exc_info=True)
        fut.add_done_callback(_bg_stage_log)
    try:
        if _existed:
            # P0：后续轮询不再白等 0.3s。后台任务仍在跑时立即回占位，
            # 把事件循环/连接槽让给海报、清单和分片请求（日志里同 mg
            # 连续多次 2403ms 占位即源于此）；完成则下一次轮询转正片。
            if not fut.done():
                _set_state(request, _main_timed_out=True)
                return _placeholder_or_502(mg, bk)
            return fut.result()
        # 首个请求仍按慢线预算有界等待，超时回占位但后台任务继续。
        _pen = _MAIN_SLOW_PENALTY.get(bk)
        _budget_s = _budget_left(floor=0.2)
        if _pen and time.monotonic() - _pen < _MAIN_SLOW_PENALTY_TTL:
            _budget_s = max(0.2, _budget_s * 0.5)
        return await asyncio.wait_for(
            asyncio.shield(fut), timeout=_budget_s)
    except asyncio.TimeoutError:
        _set_state(request, _main_timed_out=True)
        _bounded_put(_MAIN_SLOW_PENALTY, bk, time.monotonic(),
                     _MAIN_SLOW_PENALTY_MAX)
        # 解析已失败（picked 上已有原因）时不再给占位：解析失败没有自愈可能。
        if picked.get("resolve_error"):
            return Response(picked.get("resolve_error_msg") or "规则解析失败",
                            status_code=502)
        return _placeholder_or_502(mg, bk)


def _cors_preflight() -> Response:
    """播放路径的 CORS 预检：移动/TV 等跨域客户端在拉 m3u8/seg/key 前可能先发
    OPTIONS。必须由本服务直接应答标准 CORS 头，不能兜底透传给官方后端（后者不带
    CORS 头，会导致客户端判定跨域失败、报 http error）。"""
    return Response(status_code=204, headers={
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
        "Access-Control-Allow-Headers": "*",
        "Access-Control-Max-Age": "3600",
        "Content-Length": "0",
    })


async def hls_cors_preflight_impl(rest: str):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return _cors_preflight()
