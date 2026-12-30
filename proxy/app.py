#!/usr/bin/env python3
"""飞流 fnStream 主代理（FastAPI）。

链路：nginx(/v) -> 本代理(UDS) -> trim-media 官方后端(upstream UDS)
策略：
  - 搜索 GET /v/api/v1/search/list   透传本地结果 + 追加在线资源
  - 详情 GET /v/api/v1/item/<guid>   在线 guid 返回伪造详情
  - 播放 POST /play/info、GET /stream/list、POST /stream、POST /play/play
                                     在线 guid/media_guid 返回伪造链路
  - 流   GET /v/media/online/<mg>/*  HLS 代理（重写 m3u8 分片/密钥）
  - 海报 GET /v/online/poster        外站海报同源代理
  - 其余全部原样透传官方后端
"""
from __future__ import annotations

import asyncio
import base64
import copy
import hashlib
import json
import os
import re
import threading
import time
import urllib.parse
import zlib
from collections import OrderedDict
from contextlib import asynccontextmanager
from pathlib import Path


def _monotonic() -> float:
    """进程内缓存 TTL 统一用单调钟：墙钟可能被 NTP 回拨，单调钟不受影响。
    只用于缓存时间戳/TTL 比较；对外展示的墙钟时间仍用 time.time()。"""
    return time.monotonic()


import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import (HTMLResponse, JSONResponse, RedirectResponse,
                               StreamingResponse, FileResponse)

import features
# 构建戳（打包时由 build.sh 生成 proxy/build_info.py；源码树里没有时为开发版）
try:
    import build_info as _build_info
    BUILD_LABEL = getattr(_build_info, "BUILD_LABEL", "dev")
except ImportError:  # 源码树无 build_info.py 时为开发版
    BUILD_LABEL = "dev"
import providers
from search_merge import (has_title_match as _has_title_match,
                          match_rank as _match_rank,
                          merge_briefs as _merge_briefs_impl,
                          norm_title as _norm_title,
                          rank_briefs as _rank_briefs)
import netutil
import catalog_cards
import poster_badge
import sourcehealth
# 上游 v0.2.68/69 移植：本片线路预测（linepredict）+ 榜单绑定持久化（chartbind）。
# 零竞速直出（解冻第 2 项）：可信预测线在 _ensure_playable 直接起播、跳过竞速
# （见 trusted_predicted_target）；不可信时仍走竞速，预测线在竞速内只作优先
# 种子，竞速最快线记忆仍只由竞速胜者写（见 _race_candidates / _remember_fast）；
# 持久化绑定只作起播种子，恢复后仍走竞速（见 _persist_chart_binding）。
import linepredict
import chartbind
import t4
from t4_service import T4Service
from t4_media import T4Media
import t4_metadata
from t4_browser import T4Browser, LIB_GUID as T4_LIB_GUID, LIB_TITLE as T4_LIB_TITLE
import client as clientmod
import live as livemod
import inject as inj
import config as cfgmod
import adfilter as adfilter_mod
from config import config
import hot as hotmod
from hot import hot_cache
import charts as chartmod
from charts import chart_cache
import hgdj as hgdjmod
import catalog as catalogmod
from catalog import catalog
import catalog as catalogmod
from catalog import catalog
from catalog import catalog
import history as histmod
from history import history
import resume_diag as resume_diagmod
import marks as marksmod
from marks import marks
# P2：追剧提醒 / 域名自愈 / 元数据补全
from follow import follow_list
import domain_heal as domain_heal_mod
import metadata as metadata_mod
import vlibs as vlibsmod
import fnusers as fnusersmod
import libfilter as libfiltermod
import admin_auth as admin_authmod
from app_utils import (
    _BACKGROUND_TASKS,
    _BACKGROUND_TASK_HISTORY,
    _BACKGROUND_TASK_HISTORY_LIMIT,
    _register_background_task,
    _managed_task,
    _background_task_snapshot,
    _background_task_history,
    _dedupe_media_cards,
    UPSTREAM_SOCK,
    SELF_BASE,
    SELF_SOCK,
    SELF_HOST,
    ONLINE_PREFIX,
    _CHART_DETAIL_WAIT,
    _T4_DETAIL_WAIT,
    _IDJ_DETAIL_WAIT,
    _CHART_PLAY_WAIT,
    _merge_briefs,
    _DNS_TTL,
    _DNS_MAX,
    _dns_cache,
    _dns_lock,
    _real_getaddrinfo,
    _cached_getaddrinfo,
    _self_url,
    _AGG_CACHE,
    _AGG_INFLIGHT,
    AGG_CACHE_TTL,
    AGG_CACHE_EMPTY_TTL,
    _AGG_CACHE_MAX,
    _AGG_CACHE_MAX_BYTES,
    _AGG_BYTES,
    _AGG_BYTES_TOTAL,
    _search_cache,
    _search_inflight)
from catalog_subcat import (
    _should_online,
    _brief_line_flags,
    _format_speed_badge,
    _brief_best_speed,
    _poster_speed_badge_on,
    _brief_speed_badge,
    _line_speed_badge,
    _brief_poster_badged,
    _chart_rows_all,
    _catalog_card,
    _catalog_filter,
    _page_args,
    _catalog_subcat_empty,
    _catalog_subcat_list,
    _catalog_subcat_detail,
    _json_from_upstream)
from app_middleware import (
    _bounded_put,
    _sampled_log,
    _diagnostic_query,
    _access_impl,
    _LIVE_STAGES,
    _LIVE_MERGE_PATHS,
    _SAFE_ERROR_PATHS,
    _empty_item_list_payload,
    _safe_error_payload,
    _DETACHED_WINDOW_MAX,
    _DETACHED_WINDOW_TASKS,
    _keep_window_task,
    _live_stage,
    _live_title_for,
    _live_record,
    up_client,
    ext_client,
    poster_client,
    _RETRY_STATUS,
    _RETRIABLE_EXC,
    ext_get_retry,
    _HOP_HEADERS,
    _UPSTREAM_CORS_HEADERS,
    _safe_response_headers,
    forward_upstream,
    forward_upstream_streaming,
    _AGGREGATE_SEARCH_BUDGET,
    _SEARCH_RESCUE_BUDGET,
    _SEARCH_RESCUE_MIN)
from standalone_libs import (_PAN_LINKSTART_RE, _PAN_PROVIDERS, _pan_match,
    _PANSOU_MAN_SNAP, _pansou_snapshot, PANSOU_LABEL, PANSOU_LINE,
    _is_pansou_line_name, _pansou_available, _pansou_is_user_pick,
    _pansou_login_qr_png, _pansou_manual_arm, _pansou_manual_kick,
    _pansou_manual_state, _pansou_manual_target, _pansou_mark_real_play,
    _pansou_mark_user_pick, _pansou_real_played, _pansou_clear_user_pick,
    _pansou_reset, _PanUnsupported, 
    standalone_lib_guid,
    standalone_source_of,
    hgdj_enabled,
    _hongguo_standalone_count,
    standalone_sources_active,
    _catalog_card_posters,
    _CATALOG_POSTER_METRICS,
    _CATALOG_POSTER_METRICS_LOCK,
    _catalog_poster_metrics,
    _schedule_catalog_card_warm,
    standalone_lib_name,
    _sync_guoapp_live_source,
    _zhibo_active,
    _ZHIBO_BRIEFS_LOCK,
    _copy_zhibo_brief,
    _zhibo_briefs,
    _ZHIBO_REFRESHING,
    _zhibo_kick_refresh,
    _PanUnsupported,
    charts_enabled,
    catalog_enabled,
    any_virtual_lib_enabled)
# >>> PRIVATE:CATVOD
from standalone_libs import _xlib_active_cats, _xlib_cat, _xlib_on  # noqa: E402,F401
# <<< PRIVATE:CATVOD
from chart_bind import (_FOLDER_BIND_FUT, 
    chart_card,
    prewarm_persist_mode,
    _persist_chart_binding,
    _restore_chart_bindings,
    _CHART_VARIANT_SUFFIX_RE,
    _chart_title_rank,
    _chart_binding_matches,
    start_resolve_chart,
    resolve_chart,
    _FOLDER_VARIANT_SUFFIX_RE,
    _folder_title_rank,
    _pick_folder_brief,
    _FOLDER_BIND_WAIT,
    _CATALOG_WINDOW_WAIT,
    _FOLDER_FAST_SOFT,
    _FOLDER_FAST_HARD,
    _FOLDER_EARLY_WAIT,
    _FOLDER_EARLY_RESULTS,
    _folder_bind_wait,
    _folder_title_hint,
    _schedule_folder_full_fallback,
    _start_folder_bind,
    prefetch_folder_binding,
    ensure_folder_bound)
from aggregate_search import (
    _agg_entry_bytes,
    _agg_cache_clear,
    _agg_cache_drop,
    _rebuild_agg_bytes,
    _agg_cache_put,
    trim_search_caches,
    T4_STREAM_READY_BUDGET,
    _aggregate_briefs,
    __aggregate_briefs_inner,
    online_search,
    _search_card,
    _card_title,
    _cards_have_match,
    _augment_cached_titles,
    _CJK_RE,
    _CJK_ONLY_RE,
    _PINYIN_SEP_RE,
    _query_kind)
from app_lifespan import (
    _pan_cache_cleanup_once,
    _HEALTH_THREAD_STOP,
    _start_thread_health_server,
    _stop_thread_health_server,
    _loop_lag_probe,
    loop_lag_snapshot,
    lifespan,
    HOT_PREWARM_CONCURRENCY,
    HOT_PREWARM_BUDGET_SECONDS,
    _PREWARM_ACTIVE,
    _prewarm_try_acquire,
    _prewarm_release,
    _prewarm_catalog,
    _prewarm_catalog_inner,
    _prewarm_ai_adult_first_page,
    schedule_prewarm_title,
    startup_prewarm_hot,
    _hot_worker)
from poster_serve import (
    _poster_upstream_get,
    _poster_get_retry,
    _load_poster_image,
    _serve_online_poster)
from browse_probe import (
    _browse_probe_global_sem,
    _browse_probe_rate_ok,
    _browse_probe_stats,
    _browse_probe_enabled,
    _browse_probe_guids,
    _browse_probe_worker,
    _browse_probe_task_done,
    _schedule_browse_probe,
    _LIVE_BROWSE_LOCK,
    _live_browse_enter,
    _live_browse_leave,
    _live_browse_is_active)
from item_routes import (_ensure_resume_duration, _IDJ_DETAIL_FUT,
    _AI_ADULT_WINDOW_WAIT_DEFAULT as _AI_ADULT_WINDOW_WAIT,
    _catalog_window_wait,
    _line_season_guid,
    _parse_line_season_guid,
    _line_folder_guid,
    _parse_line_folder_guid,
    _cat_folder_guid,
    _parse_cat_folder_guid,
    _line_item_guid,
    _parse_line_item_guid,
    _vod_directory_card,
    _vod_resume_index,
    _provider_display,
    _vod_pansou_card,
    _line_source_key,
    _vod_line_card,
    _seeded_media_target,
    _vod_folder_detail,
    _vod_line_detail,
    _ensure_idj_folder_detail,
    _vod_line_folder,
    _mirror_item_ts,
    _diag_play_info,
    _diag_record_canon_key,
    _vod_play_info_from_snapshot,
    _vod_play_info,
    _ensure_title_detail,
    _ensure_playable_detail,
    _log_play_miss,
    _normalize_line_index,
    _pending_chart_put,
    _normalize_history_guid,
    _record_item_guid,
    _resolve_play_guid,
    _play_payload_guid,
    item_list_impl,
    search_list_impl,
    _load_t4_detail,
    _merge_idj_detail,
    _load_idj_detail_once,
    _load_idj_detail,
    _t4_media_url,
    _t4_play_response,
    t4_range_impl,
    t4_resource_impl,
    item_detail_impl,
    season_list_impl,
    episode_list_impl)
from mediadb_list import (
    _mediadb_list_cache_key,
    _mediadb_list_cache_get,
    _mediadb_list_cache_get_stale,
    _mediadb_list_cache_put,
    _invalidate_mediadb_list_cache,
    _schedule_mediadb_refresh,
    _kick_chart_refresh_background,
    _standalone_card_posters,
    _run_card_poster_jobs,
    _build_mediadb_virtual_cards,
    _build_mediadb_virtual_cards_inner,
    mediadb_list_impl,
    mdb_detail_impl,
    mediadb_sum_impl)
from viewer_acl import (_MEDIADB_CARD_BUDGET_S, _MEDIADB_LIST_CACHE_TTL_S, _MEDIADB_LIST_CACHE_STALE_S, _MEDIADB_LIST_CACHE_MAX, _MEDIADB_LIST_CACHE, _MEDIADB_REFRESHING, _MEDIADB_REFRESH_FAIL, _MEDIADB_REFRESH_FAIL_COOLDOWN_S, _CHART_KICK_COOLDOWN_S, _MEDIADB_CFG_KEYS, CATALOG_LIB_GUIDS, CHART_LIB_GUIDS, HOT_LEGACY_GUID,
                        HOT_LIB_GUIDS, _CAT_FOLDER_PREFIX, _LINE_FOLDER_PREFIX,
                        _LINE_ITEM_PREFIX, _LINE_SEASON_PREFIX,
    _ViewerCtx,
    _viewer_ctx,
    _vkey_for_guid,
    _viewer_can_open_lib,
    _lib_guid_for_key,
    _viewer_can_open_key,
    _brief_viewable,
    _denied_lib_response,
    _chart_extra_keys,
    _chart_key_open,
    _online_guid_viewable,
    _online_target_viewable,
    _favorite_viewable)
import updater
from store import (store, make_guid, media_guid, video_guid, is_online_guid,
                   season_guid, episode_guid, ep_media_guid, ep_video_guid)

t4_service = T4Service(store, config)
t4_media = T4Media()
t4_browser = T4Browser(store, config)

# 在线热门按内容拆成 4 个虚拟媒体库。guid 由固定串 md5 派生，保持稳定。
HOT_CATEGORIES = [
    ("movie",   "🌐在线电影", "Movie"),
    ("tv",      "🌐在线剧集", "TV"),
    ("anime",   "🌐在线动漫", "Mix"),
    ("variety", "🌐在线综艺", "Mix"),
]
HOT_GUID_CAT = {g: c for c, g in HOT_LIB_GUIDS.items()}
# 兼容历史单库 guid：旧链接/旧缓存仍可打开，映射到剧集库。
HOT_DEFAULT_TITLE = "🌐在线热门"

# 真实榜单虚拟媒体库（方案 B：豆瓣周榜/推荐做展示，点击时按需搜源解析播放）。
CHART_GUID_CAT = {g: c for c, g in CHART_LIB_GUIDS.items()}
# chart guid -> 已解析（挂载到 store）的可播放 brief
_chart_resolved: dict[str, dict] = {}
_CHART_RESOLVED_MAX = 400  # 榜单每轮条目有限；跨轮累积时淘汰最旧（store 仍有落库）
_chart_resolving: dict[str, asyncio.Future] = {}
# 秒进播放页时，榜单片可能尚未绑定；暂记 media_guid -> chart guid，
# 让播放页内的 stream/play/HLS 请求能找到同一个后台绑定任务，而不是漏给官方后端。
_PENDING_MEDIA_CHART: dict[str, str] = {}
# 已确认暂无可播源的榜单片：短时间内不要反复全网搜索（TTL 10 分钟）。
_CHART_FAILED_TS: dict[str, float] = {}
_CHART_FAILED_MAX = 400  # 失败标记条数上限：淘汰最旧（成功时已逐条 pop）
_CHART_FAILED_TTL = 10 * 60

# 海量分类片库（方案 C：按资源站分类深翻，每类数千部，无限滚动）。
CATALOG_GUID_CAT = {g: c for c, g in CATALOG_LIB_GUIDS.items()}

# —— 单源独立媒体库：每个启用 standalone 的源生成一张库卡片 ——
_STANDALONE_PREFIX = "fnmedia-standalone:"


def _client_of(request: Request) -> clientmod.Client:
    """从请求 UA 解析客户端画像（TV/iOS/Android/Web）。"""
    return clientmod.parse_user_agent(request.headers.get("user-agent", ""))


def chart_guid_by_media(mg: str) -> str:
    """识别 media_guid 是否属于榜单/热门片（包括秒进时尚未绑定完成的）。"""
    og = _PENDING_MEDIA_CHART.get(mg) or store.online_guid_by_media(mg)
    return og if og and chart_cache.is_chart_guid(og) else ""


def _instant_play_response(mg: str, body_video_guid: str = ""):
    """榜单源尚未绑定时的瞬时播放返回：先把播放器带进加载页，真正匹配延后到 preset。"""
    play_link = f"{ONLINE_PREFIX}/{mg}/preset.m3u8?index=0"
    return JSONResponse({"code": 0, "msg": "", "data": {
        "audio_guid": "", "audio_index": -1, "hls_time": 6,
        "is_subtitle_external": 0, "media_guid": mg,
        "play_link": play_link, "subtitle_guid": "", "subtitle_index": -1,
        "subtitle_link": "", "video_guid": body_video_guid or vg_for(mg),
        "video_index": 0, "wrapper": "HLS",
        "non_fatal_errno": None, "video_encoder": "",
        "not_supported_resolution": "", "supported_highest_resolution": ""}})


def _instant_stream_payload(mg: str):
    """与 _instant_play_response 配套：只返回最小可播元数据，绝不等待搜源。"""
    f = {
        "guid": mg, "path": "在线/加载中.m3u8", "file_name": "加载中.m3u8",
        "size": 0, "timestamp": 0, "type": 1, "sort_num": 0, "can_play": 1,
        "play_error": "", "create_time": 0, "update_time": 0,
        "parent_fv_guid": "", "file_birth_time": 0, "progress_thumb_hash_dir": "",
    }
    v = {
        "media_guid": mg, "title": "", "guid": vg_for(mg),
        "resolution_type": "1080p", "color_range_type": "SDR",
        "codec_name": "h264", "codec_type": "video", "color_range": "tv",
        "profile": "High", "index": 0, "width": 1920, "height": 1080,
        "coded_width": 0, "coded_height": 0, "display_aspect_ratio": "16:9",
        "pix_fmt": "yuv420p", "level": "40", "color_space": "",
        "color_transfer": "", "color_primaries": "", "duration": 0,
        "dv_profile": 0, "refs": 1, "r_frame_rate": "25 fps",
        "avg_frame_rate": "25 fps", "bits_per_raw_sample": "8", "bps": 0,
        "progressive": 1, "bit_depth": 8, "wrapper": "HLS",
        "create_time": 0, "update_time": 0, "rotation": 0, "ext1": 0,
        "is_bluray": False,
    }
    return {
        "files": [f], "video_streams": [v], "audio_streams": [],
        "subtitle_streams": [], "qualities": [], "cloud_storage_info": None,
    }


def _instant_stream_response(mg: str):
    return JSONResponse({"code": 0, "msg": "",
                         "data": _instant_stream_payload(mg)})


def is_hot_guid(guid: str) -> bool:
    return guid in HOT_GUID_CAT or guid == HOT_LEGACY_GUID


def b64e(u: str) -> str:
    return base64.urlsafe_b64encode(u.encode()).decode().rstrip("=")


def b64d(s: str) -> str:
    return base64.urlsafe_b64decode(s + "=" * (-len(s) % 4)).decode()


try:
    from fastjson import ORJSONResponse as _ORJSONResponse
except ImportError:  # pragma: no cover
    _ORJSONResponse = None
app = FastAPI(lifespan=lifespan,
              **({"default_response_class": _ORJSONResponse}
                 if _ORJSONResponse is not None else {}))

import logging
from fnlog import get_logger, setup_logging
setup_logging()  # P0：级别由 FNMEDIA_LOG_LEVEL 控制，默认 INFO；另写 state/logs/ 轮转文件
_log = get_logger("app")
# 关闭 httpx/httpcore 每条请求一行的 INFO 噪音（建库/资源站轮询会刷爆日志）；
# 保留我们自己在 uvicorn/fnmedia logger 中打印的访问日志。
for _noisy in ("httpx", "httpcore", "httpcore.http11", "httpcore.connection",
               "httpcore._sync.connection", "httpcore._async.connection"):
    logging.getLogger(_noisy).setLevel(logging.WARNING)


# P1-14 高频日志采样：中间件与 mediadb/list 原先每请求 1 条 INFO，
# 建库/资源站轮询会刷爆日志。默认只记 debug；每 100 次采样 1 条 info
# 保留心跳，慢请求（>=1s）与错误（>=400）每次都记 info，保证异常可观测。
_ACCESS_SLOW_MS = 1000
_LOG_SAMPLE: dict[str, int] = {}
_LOG_SAMPLE_MAX = 1000  # 兜底上限：key 数量实际有限，防异常路径无限增长


@app.middleware("http")
async def _access(request: Request, call_next):
    return await _access_impl(request, call_next)


@app.get("/v/api/v1/tag/genres")
async def tag_genres(request: Request):
    return await forward_upstream(request)


@app.get("/v/api/v1/tag/iso3166")
async def tag_iso3166(request: Request):
    return await forward_upstream(request)


@app.get("/v/api/v1/tag/list")
async def tag_list(request: Request):
    return await forward_upstream(request)


# P2 拆分：虚拟库注入：向飞牛原生媒体库/搜索注入在线库（xlib 行与播放）。已移入 proxy/lib_inject.py；以下重导出（对外 import 名称不变）。
from lib_inject import _XLIB_EP_MAP, _XLIB_MEDIA_MAP, _XLIB_MEDIA_REVERSE, _all_virtual_lib_guids, _canonical_lib_guid, _xlib_browse_rows, _xlib_direct_redirect, _xlib_ep_guid, _xlib_files_for, _xlib_play_info, _xlib_play_link, _xlib_recover_media, _xlib_recovery_index, _xlib_register_media, _xlib_resolve_media, _xlib_row, _xlib_season_guid, _xlib_stream_payload, _xlib_stream_response


@app.get("/v/api/v1/mediadb/list")
async def mediadb_list(request: Request):
    return await mediadb_list_impl(request)


@app.get("/v/api/v1/mdb/{guid}")
async def mdb_detail(guid: str, request: Request):
    return await mdb_detail_impl(guid, request)


@app.get("/v/api/v1/mediadb/sum")
async def mediadb_sum(request: Request):
    return await mediadb_sum_impl(request)


@app.api_route("/v/api/v1/item/list", methods=["GET", "POST"])
async def item_list(request: Request):
    return await item_list_impl(request)


@app.get("/v/api/v1/search/list")
async def search_list(request: Request):
    return await search_list_impl(request)


@app.api_route(f"{ONLINE_PREFIX}/{{mg}}/t4", methods=["GET", "HEAD"])
async def t4_range(mg: str, request: Request):
    return await t4_range_impl(mg, request)


@app.api_route("/v/media/t4-resource/{token}", methods=["GET", "HEAD"])
async def t4_resource(token: str, request: Request):
    return await t4_resource_impl(token, request)


@app.get("/v/api/v1/item/{guid}")
async def item_detail(guid: str, request: Request):
    return await item_detail_impl(guid, request)


@app.get("/v/api/v1/season/list/{guid}")
async def season_list_route(guid: str, request: Request):
    return await season_list_impl(guid, request)


@app.get("/v/api/v1/episode/list/{guid}")
async def episode_list_route(guid: str, request: Request):
    return await episode_list_impl(guid, request)


# 播放链已拆到 play_proxy（v1.2.9）：显式再导出，保持 app.<name> 的既有引用
# 与测试 patch 点不变；路由在原有位置 extend，注册顺序与拆分前一致。
from play_proxy import (  # noqa: E402
    annotations,
    _log,
    ONLINE_PREFIX,
    play_router,
    stream_list,
    stream_list_post,
    _stream_list_impl,
    _online_card_meta,
    _is_online_item_guid,
    _apply_marks,
    _attach_related,
    _mark_lib_keys,
    _mark_extra,
    item_favorite_add,
    item_favorite_del,
    item_watched_set,
    item_watched_del,
    _favorite_card,
    favorite_list,
    _online_play_info,
    play_info,
    _skip_mark_guid,
    play_set_config_by_item,
    ext_skip_marks_get,
    ext_skip_marks_delete,
    _pansou_real_lines,
    _pansou_pick_usable,
    _pansou_switch_allowed,
    _line_choices,
    _stable_line_bitrate,
    _stable_line_of_bitrate,
    _line_bitrate,
    _line_of_bitrate,
    _qualities,
    _t4_selected_target,
    stream_post,
    media_range,
    _guess_wrapper,
    play_play,
    hgdj_media_proxy,
    direct_proxy,
    vg_for,
    person_list,
    _history_snapshot,
    _history_from_snapshot,
    play_record,
    play_record_delete,
    play_list,
    media_p,
    _line_key_match,
    _request_without_line,
    _pick_episode,
    _client_direct_only,
    _dodge_known_bad,
    _await_pending_chart,
    _seg_url,
    _safe_index,
    _idj_source_for,
    _resolve_idj,
)
app.router.routes.extend(play_router.routes)

# 私有符号再导出必须与 play_proxy 内的 PRIVATE 块对齐（全面分析
# 第一批③）：此前 _resolve_pan_share 等写在上方无条件导入表里，
# 公开剥离删掉定义后 import app 直接 ImportError、公开版起不来。
# 现按特性分块导入，剥离时导入与定义同删，公开版可正常启动；
# 完整版行为不变（app.<name> 引用与测试 patch 点保留）。
# >>> PRIVATE:PAN
from play_proxy import _resolve_pan_share  # noqa: E402,F401
# <<< PRIVATE:PAN
# >>> PRIVATE:DDUO
from play_proxy import (  # noqa: E402,F401
    _DDUO_CACHE_TTL, _DDUO_DECODE_CACHE, _resolve_dduo,
    _resolve_dduo_with_fallback)
# <<< PRIVATE:DDUO
# >>> PRIVATE:CATVOD
from play_proxy import _resolve_catvod  # noqa: E402,F401
# <<< PRIVATE:CATVOD
# >>> PRIVATE:DRPY
from play_proxy import _drpy_source_for, _resolve_drpy  # noqa: E402,F401
# <<< PRIVATE:DRPY

# ------------------------------------------------------- 收藏 / 已看（本地接管）













































from line_identity import bitrate as _stable_line_bitrate, line_of_bitrate as _stable_line_of_bitrate








































# 在线 RPC 不交给官方文件任务；T4 HLS 切线更新独立播放会话。


# ------------------------------------------------------------- HLS 代理



# >>> PRIVATE:PAN
# <<< PRIVATE:PAN














# >>> PRIVATE:DDUO
_DDUO_DECODE_CACHE: dict[str, tuple[float, str]] = {}
_DDUO_CACHE_TTL = 50 * 60  # 解出的地址多为带时效签名，缓存不到 1 小时




# <<< PRIVATE:DDUO


# >>> PRIVATE:CATVOD
# <<< PRIVATE:CATVOD

# >>> PRIVATE:DRPY


# <<< PRIVATE:DRPY





# ===== 播放线路健康探测与自动换线 =====
# 问题背景：用户手动切到某条坏线（文件已删/网盘无此集/源站失效）后，插件只是把该线
# 302/下发，从不校验死活，播放器一直报错；坏线也不会被记忆，退出重放仍黏在该线。
# 方案：①坏线短时记忆 ②起播/取流前并行探测同集各候选线路，自动切到首个可用线路。
# P2 拆分：HLS 播放链路与线路竞速：探活、复活、竞速、播放列表、HLS 路由。已移入 proxy/hls_race.py；以下重导出（对外 import 名称不变）。
from hls_race import _DURATION_MAX_SECONDS, _DURATION_PROBE_TIMEOUT, _EXTINF_RE, _GROUP_CN, _HLS_LONG_URL, _HLS_REG, _HLS_REG_MAX, _HLS_REG_TTL, _LINE_BAD, _LINE_BAD_TTL, _LINE_FAST, _LINE_FAST_TTL, _LINE_SPEED, _MAIN_SERVE_BG_FAILS, _MAIN_SERVE_FUT, _MEDIA_REDIRECT, _NOT_HLS, _PH_DIR, _PH_SEG_DUR, _PH_SEG_TS, _PH_WIN, _PLAYLIST_CACHE, _PLAYLIST_FUT, _PLAYLIST_TTL, _PROBE_MAX_CANDIDATES, _PROBE_RANGE, _PROBE_TIMEOUT, _PROVIDER_CN, _RACE_CONCURRENCY, _RESURRECT_FAIL, _RESURRECT_FAIL_TTL, _RESURRECT_FUT, _SEG_OK_CACHE, _SEG_OK_TTL, _SPEED_GOOD, _SPEED_PRIOR, _attach_play_duration, _autofail_on, _build_playlist_body, _cached_playlist_seconds, _cors_preflight, _decode_tok, _direct_to_placeholder, _domain_heal_enabled, _dduo_strip_referer, _ensure_playable, _episode_candidates, _episode_key, _fastest_on, _fetch_playlist, _find_playable, _first_variant, _fixed_line_direct_on, _friendly_line, _get_playlist_cached, _hls_reg_get, _hls_reg_put, _http_head_ok, _inject_hls_start, _is_media_playlist, _is_slow_line, _line_bad_key, _line_display_name, _line_is_bad, _line_score, _line_speed, _main_serve_fut_done, _main_slow_budget, _mark_line_bad, _MID_SWITCH_FAILS, _MID_SWITCH_FAIL_TTL, _MID_SWITCH_MAX_FAILS, _maybe_mid_switch, _mid_switch_failures, _mid_switch_note_fail, _mid_switch_note_ok, _mid_switch_on, _ordered_candidates, _placeholder_master_response, _placeholder_playlist_response, _placeholder_ts_response, _pick_mid_switch_target, _play_duration_for, _playlist_cache_key, _playlist_total_seconds, _probe_latency, _probe_target, _race_candidates, _remember_episode_duration, _remember_fast, _remember_speed, _resolve_if_needed, _resurrect_start, _resurrect_worker, _skip_adjusted_duration, _skip_seconds, _source_health_enabled, _trim_playlist, _try_stream_segment, _verify_rewritten_first_seg, _warm_playlist, _zero_race_on, hls_compact, hls_cors_preflight, hls_main, hls_preset, hls_seg, placeholder_ts, remembered_fast_line, trusted_predicted_target, hls_router
app.router.routes.extend(hls_router.routes)


# ===== 浏览时探活（解冻第 4 项）=====
# linepredict 模块 docstring 早就承诺“浏览海报 / 搜索结果时，对首屏可见影片的
# 少数候选线做一次轻量探测”，但浏览路径上一直没有调用点：唯一的预热在播放信息
# 路径（_prewarm_from_info → _warm_playlist，只预热默认线播放列表，不探线路）。
# 这里补上浏览这一级：列表 handler 返回前只调度后台任务、不等待；探活跑完把
# 每部片延迟最低的线写进 linepredict 记忆，供后续排序与起播作种子。
# 写向冻结：只写 linepredict.remember；绝不写 _LINE_FAST（只有竞速胜者能写），
# 也不写 _LINE_SPEED（那是真实播放吞吐，2KB 探活量不出吞吐）；失败只记日志，
# 不标坏线（一次轻量探测失败不等于线路已死，坏线标记仍只走 _mark_line_bad）。
_BROWSE_PROBE_MAX_TITLES = 6        # 单次浏览最多探活的影片数（首屏前几部）
_BROWSE_PROBE_CONCURRENCY = 2       # 全局探活并发上限（见下，全 worker 共用）
_BROWSE_PROBE_PER_LINE_TIMEOUT = 3.0  # 单线探测超时（秒，载入慢优化：慢线不值得等）
_BROWSE_PROBE_BUDGET = 3.0          # 单次浏览探活总预算（秒）：12s 预算真机全超时烧满拖前台
_BROWSE_PROBE_TASKS: set[asyncio.Task] = set()  # 在途浏览探活任务（仅跟踪，不作他用）
# 直播前台优先计数（唯一真源在本模块：browse_probe/item_routes 经
# app 动态读写，直接写 appmod._LIVE_BROWSE_ACTIVE 即生效；逻辑见
# browse_probe._live_browse_enter/leave/is_active）。
_LIVE_BROWSE_ACTIVE = 0
# 全局预算（全面分析第一批⑥）：此前每个列表请求各起一个 worker、
# 各带一份 3 路信号量，连续翻页/多端浏览时探活并发无界叠加，与
# 播放抢 ext 连接与源站带宽。现三道全局闸，播放优先：
# 1) 全局信号量（按事件循环一份）：所有 worker 合计同时探活 ≤3 路，
#    ext 池 200 宽下探活永远只是零头，播放连接不受挤压；
# 2) worker 上限：同时在途 worker ≥2 时新列表直接跳过调度（探活是
#    锦上添花的预测，丢弃无害，下次浏览再探）；
# 3) 速率预算：每分钟新起探活 ≤120 次（约 6~7 个列表的量），
#    防异常客户端高频刷列表把探活打成扫描。
_BROWSE_PROBE_MAX_WORKERS = 2
_BROWSE_PROBE_RATE_PER_MIN = 60
_BROWSE_PROBE_SEMS: dict[int, asyncio.Semaphore] = {}
_BROWSE_PROBE_STARTS: list[float] = []  # 近一分钟探活启动时间戳
_BROWSE_PROBE_STATS = {"scheduled": 0, "skipped_workers": 0,
                       "skipped_rate": 0, "probes": 0,
                       "skipped_foreground": 0, "skipped_circuit": 0}





async def _race_fastest(picked: dict, request: Request) -> dict | None:
    """并行竞速探测候选线路；先成功者胜（默认高质量线给小幅领先优势）。

    返回胜出的已解析目标（HLS 胜者会再构建播放列表缓存）；全部失败返回 None。"""
    cands = _race_candidates(
        picked, request.query_params.get("seed_line") or "")
    if not cands:
        return None
    default = store.best_line(picked.get("online_guid", ""))
    try:
        timeout = float(config.read("line_fastest_timeout",4.0))
        prefer = float(config.read("line_fastest_prefer",0.25))
    except Exception:
        timeout, prefer = 4.0, 0.25
    sem = asyncio.Semaphore(_RACE_CONCURRENCY)
    # 总预算从入口起算：已知快线单探耗时计入 timeout，不再
    # 单探满 timeout 后竞速再起一轮 timeout（最坏 2 倍起播
    # 等待，与下方“总预算不放大”注释矛盾，复核确证 R1）。
    _race_start = asyncio.get_running_loop().time()
    _race_deadline = _race_start + max(0.0, timeout)
    # 排队轮转（P1）：候选上限（默认 6）> 并发（4）时，第 5/6 个候选
    # 排在信号量后。旧语义单探超时与总等待同为 timeout：第一波 4 条
    # 全挂满 timeout 时，总等待同时到期，排队候选未被探就被取消，
    # 明明有好线也判全失败。现把总预算 timeout 按波次均分：每条探
    # 测上限 = timeout / ceil(候选数/并发)，第一波最迟在切片到期时
    # 让出槽位，排队候选必在预算内轮到、且探满一个切片；总预算仍是
    # timeout 不放大（全挂时起播等待不变）。取舍：候选多于并发时
    # 第一波单探上限变短（如 6 候选/4 并发/4s → 每条 2s），2~4s
    # 才响应的慢好线会被切片切掉——换全部候选都有机会被探；候选
    # ≤并发时切片=timeout，行为与旧版逐字一致。
    _waves = max(1, -(-len(cands) // _RACE_CONCURRENCY))
    _probe_slice = timeout / _waves

    def _record_stream(cand: dict, lat: float | None) -> bool:
        """竞速结果写回取流级健康度（第一阶段）：成功记 ok+延迟，
        确定性失败记失败；超时/取消/瞬时失败不记。返回是否确定性失败。
        取消的落选任务根本不会走到这里（见下方任务回收）。"""
        deterministic = (lat is None and cand.get("_probe_outcome")
                         == "deterministic")
        if lat is None and not deterministic:
            return False
        sk = sourcehealth.source_key_of(cand.get("line"), cand)
        if sk:
            sourcehealth.record(sk, lat is not None, lat or 0.0,
                                level="stream")
        return deterministic

    async def run(cand: dict):
        cand.pop("_probe_outcome", None)  # 复用 cand 时旧结论不串轮
        async with sem:
            lat = await asyncio.wait_for(
                _probe_latency(cand, request, build_hls=False),
                timeout=_probe_slice)
        return cand, lat

    async def finish(winner: dict, wlat: float, n_ok: int) -> dict:
        """选定胜者后：记最快线 + 预热改写后的播放列表（main 取流零额外抓取）。"""
        _remember_fast(picked, winner["line"], wlat)
        if re.search(r"\.m3u8(\?|$)", winner.get("url", "").split("?", 1)[0], re.I):
            mg = getattr(request.state, "_play_mg", "") if hasattr(request, "state") else ""
            if mg:
                await _get_playlist_cached(mg, winner, request)
        _log.info("线路竞速: 《%s》%s 选中 %s (%.2fs, %d 候选, 实测%.0fKB/s)",
                  picked.get("title"), picked.get("ep_title") or "",
                  winner.get("line"), wlat, n_ok, _line_speed(winner))
        return winner

    # ① 已知吞吐达标的线：单发直探，成功即用，不再并发竞速。
    #    慢源上 6 条线并发会互相抢带宽，单发反而更快更稳。
    known = [c for c in cands if _line_speed(c) >= _SPEED_GOOD]
    if known:
        best = known[0]
        best.pop("_probe_outcome", None)
        try:
            lat = await asyncio.wait_for(
                _probe_latency(best, request, build_hls=False),
                timeout=max(0.01, _race_deadline
                            - asyncio.get_running_loop().time()))
        except Exception:
            _log.debug("probe latency failed", exc_info=True)
            lat = None
        deterministic = _record_stream(best, lat)
        if lat is not None:
            _LINE_BAD.pop(_line_bad_key(best), None)
            return await finish(best, lat, 1)
        # 瞬时失败不标坏线（可能只是抖动），但仍移除本轮候选继续竞速
        if deterministic:
            _mark_line_bad(best)
        cands = [c for c in cands if c is not best]
        if not cands:
            return None

    # ② 没有吞吐数据：并行竞速，拿到第一个可用候选就取消其余。
    #    不能用 gather —— gather 要等最慢的候选（或等满 timeout），13 条线路的
    #    片子实测起播 11.7s，绝大部分时间耗在等注定落选的慢候选上。
    # 已知快线单探失败被移除后候选数变了，按剩余候选与
    # 剩余预算重算切片（已耗时间不重给）。
    _remaining = _race_deadline - asyncio.get_running_loop().time()
    if _remaining <= 0:
        return None
    _waves = max(1, -(-len(cands) // _RACE_CONCURRENCY))
    _probe_slice = _remaining / _waves
    ok: list[tuple[dict, float]] = []
    tasks = [asyncio.create_task(run(c)) for c in cands]
    _task_cand = dict(zip(tasks, cands))
    try:
        pending = set(tasks)
        _loop = asyncio.get_running_loop()
        _deadline = _race_deadline
        _grace_until: float | None = None
        while pending:
            # prefer 宽限（P1）：旧语义首个成功即退出，eff 里的
            # prefer 折扣只对同批完成者生效——默认线慢 0.1s 完成也
            # 永远轮不到折扣，prefer 形同虚设。现首胜后若默认线仍
            # 在探，多等至多 prefer 秒让它完成再比 eff；默认线已
            # 完成/已是胜者/无默认线则不等待，first-success-wins
            # 不变，额外等待上限就是 prefer 本身。
            _until = _grace_until if _grace_until is not None else _deadline
            _remain = _until - _loop.time()
            if _remain <= 0:
                break
            finished, pending = await asyncio.wait(
                pending, timeout=_remain,
                return_when=asyncio.FIRST_COMPLETED)
            if not finished:
                break
            for t in finished:
                try:
                    r = t.result()
                except Exception:
                    continue
                if r is not None and r[1] is not None:
                    ok.append(r)
            if ok and _grace_until is None:
                _default_pending = bool(default) and any(
                    _task_cand[t].get("line") == default for t in pending)
                if not _default_pending or prefer <= 0:
                    break
                _grace_until = min(_deadline, _loop.time() + prefer)
            elif _grace_until is not None and not any(
                    _task_cand[t].get("line") == default for t in pending):
                break  # 默认线已出结果，宽限提前结束
    finally:
        for t in tasks:
            if not t.done():
                t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    # 回收已完成任务写回健康度：成功（含已完成但非胜者）记 ok，
    # 确定性失败记失败；被取消的落选任务、超时/异常任务不记。
    deterministic_failed: list[dict] = []
    seen_ok = {id(c) for c, _ in ok}
    for cand, task in zip(cands, tasks):
        if task.cancelled() or not task.done():
            continue
        if task.exception() is not None:
            continue  # 超时/连接异常等瞬时失败：不记、不标坏
        _cand, lat = task.result()
        if lat is not None and id(cand) not in seen_ok:
            ok.append((cand, lat))  # 取消间隙刚完成的成功同样有效
            seen_ok.add(id(cand))
        if _record_stream(cand, lat):
            deterministic_failed.append(cand)
    for c, _ in ok:
        _LINE_BAD.pop(_line_bad_key(c), None)  # 探活成功，清掉可能的旧坏线标记
    if not ok:
        # 全失败不全标坏（第一阶段）：只标确定性失败，超时/瞬时
        # 失败不标，避免本地抖动/上游整体故障误伤全部线路 5 分钟。
        for c in deterministic_failed:
            _mark_line_bad(c)
        return None

    def eff(item):
        c, lat = item
        return lat - (prefer if default and c["line"] == default else 0.0)

    winner, wlat = min(ok, key=eff)
    return await finish(winner, wlat, len(ok))


# P2 拆分：本段亦已移入 proxy/hls_race.py（重导出见上）。


# 海报纯逻辑层已拆到 poster_proxy（v1.2.8）：这里显式再导出，保持
# app.<name> 的既有引用与测试 patch 点不变（路由与抓图仍在下方本模块）。
from poster_proxy import (  # noqa: E402
    _POSTER_DEADLINE_S, _POSTER_DISK_DIR, _POSTER_DISK_MAX_BYTES_DEFAULT,
    _POSTER_DISK_TTL, _POSTER_FALLBACK_JPEG_B64, _POSTER_NETWORK_ERRORS,
    _POSTER_OK_BYTES, _POSTER_PER_TRY_TIMEOUT_S,
    _POSTER_OK_CACHE, _POSTER_OK_MAX_BYTES, _POSTER_OK_MAX_ITEMS,
    _POSTER_OK_TTL, _POSTER_SUFFIX_RE, _decode_poster_tok, _poster_disk_enabled,
    _poster_disk_gc, _poster_disk_path, _poster_disk_read, _poster_disk_write,
    _poster_fallback, _poster_fetch_headers, _poster_ok_drop, _poster_ok_get,
    _poster_ok_put, _sniff_image, _split_poster_suffix, poster_queue, reset_ok_cache,
)


@app.get("/online/{tok_path:path}")
async def online_poster_short(tok_path: str, request: Request):
    return await _serve_online_poster(tok_path, request)


@app.get("/v/api/v1/sys/img/online/{tok_path:path}")
async def online_poster(tok_path: str, request: Request):
    return await _serve_online_poster(tok_path, request)


@app.get("/_ext/healthz")
async def healthz():
    return {"ok": True, "service": "fnstream", "upstream": _up_status(),
            "loop_lag": loop_lag_snapshot()}


def _up_status() -> str:
    return "unknown"


# ------------------------------------------------------------- 管理 API

# P2 拆分：管理 API（/v/api/ext/* 管理端点）。已移入 proxy/admin_api.py；以下重导出（对外 import 名称不变）。
from admin_api import _ADMIN_LOGIN_LIMITER, _admin_client_key, _admin_limiter_from_config, _cache_sizes, _is_pure_cms, _schedule_routes_refresh, _virtual_lib_list, admin_page, ext_account_acl, ext_account_defaults, ext_accounts, ext_adfilter_replace_rules, ext_adfilter_status, ext_adfilter_toggle, ext_admin_login, ext_admin_token_rotate, ext_admin_token_status, ext_cache_clear, ext_cache_status, ext_continue, ext_diag_resume, ext_favorite_enrich, ext_follow_check, ext_follow_list, ext_follow_set, ext_hot_refresh, ext_import_subscription, ext_import_tvbox, ext_junk_keywords, ext_lib_order, ext_lib_pin, ext_lib_visibility, ext_libs, ext_live, ext_live_clear, ext_local_libs, ext_online, ext_set_config, ext_set_source_proxy, ext_set_subscription_proxy, ext_source_add, ext_source_delete, ext_source_export, ext_source_heal, ext_source_health, ext_source_health_check, ext_source_health_reset, ext_source_import_file, ext_source_loose, ext_source_priority, ext_source_restore, ext_source_refresh, ext_source_standalone, ext_source_test, ext_source_test_all, ext_source_update, ext_status, ext_titles_cache, ext_titles_cache_clear, ext_update_check, ext_update_now, ext_update_status, ext_whoami, linepredict_config, linepredict_reset, linepredict_status, source_health, source_health_reset, admin_router
from admin_api import AdminDenied, admin_denied_response
app.add_exception_handler(AdminDenied, admin_denied_response)
app.router.routes.extend(admin_router.routes)


# ------------------------------------------------------------- Web 首页 per-lib 用户数据
@app.post("/v/api/v1/user/getData")
async def user_get_data(request: Request):
    """虚拟库的 per-lib 用户数据：官方后端不认识虚拟库 guid，透传会回
    ``code=-6``，网页端首页把该库显示成“网络异常”。虚拟库一律本地回
    code0 空数据；真实本地库仍透传官方。

    Web 用 ``{key: <库guid>, lan}``，App 用 ``{guid}``，两种形状都要识别。
    """
    try:
        body = await request.json()
    except Exception:  # noqa: BLE001
        _log.debug("user/getData body read failed", exc_info=True)
        body = {}
    guid = str((body or {}).get("guid") or (body or {}).get("key") or "")
    if guid and _vkey_for_guid(guid):
        return JSONResponse({"code": 0, "msg": "", "data": {}})
    return await forward_upstream(request)


# ------------------------------------------------------------- 兜底透传

@app.api_route("/{full_path:path}",
               methods=["GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"])
async def catch_all(request: Request, full_path: str):
    # 本地视频/文件等大响应必须流式透传（不缓冲整文件），避免打满内存拖死系统；
    # 该函数内部对普通 JSON 自动回落到缓冲透传。
    return await forward_upstream_streaming(request)
