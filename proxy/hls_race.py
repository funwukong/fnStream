#!/usr/bin/env python3
"""HLS 播放链路与线路竞速：探活、复活、竞速、播放列表、HLS 路由。

P2 拆分：从 proxy/app.py 抽出（行为零变化）。本模块不得反向依赖 app.py
的运行时单例；与 app.py 共享的名字在各函数内经 ``from app import ...``
延迟导入（避免循环导入，同时保留测试对 appmod.<name> 的 patch 点）。
"""
from __future__ import annotations

from fastapi.responses import FileResponse
from pathlib import Path
from fastapi.responses import RedirectResponse
from fastapi import Request
from fastapi import Response
from fastapi.responses import StreamingResponse
import asyncio
import features
import httpx
import importlib
import inject as inj
import linepredict
import providers
import segprefetch
import re
import sourcehealth
import time
import urllib.parse

from fnlog import get_logger
# 与 app.ONLINE_PREFIX 同值（路由装饰器在定义时求值，无法经 app 懒取）。
ONLINE_PREFIX = "/v/media/online"

from fastapi import APIRouter

hls_router = APIRouter()

from play_routes import (_cors_preflight, _fetch_playlist,
                         _fetch_playlist_inner, _first_variant,
                         _hls_main_inner, _hls_preset_inner,
                         _is_media_playlist, _is_slow_line,
                         _main_serve_fut_done, _main_slow_budget,
                         _variant_bandwidth_bps, hls_cors_preflight_impl,
                         hls_main_impl, hls_preset_impl)
from resolve_line import (_ensure_playable, _filter_idj_playable,
                          _pansou_fallback_target, _probe_direct_media,
                          _probe_playable_url, _resolve_if_needed,
                          _resolve_if_needed_inner)
from seg_serve import (_FETCH_TOTAL_BUDGET, _FETCH_TOTAL_BUDGET_FAST, _err_response,_cached_seg_response, _hls_seg_inner, _range_416,
                       _seg_cache_want, _seg_direct_enabled, _seg_direct_hosts,
                       _seg_direct_ok, _serve_seg_tee, _try_stream_segment,
                       hls_compact_impl, hls_seg_impl)
from playlist_build import (_MAIN_SERVE_FUT, _MAIN_SERVE_BG_FAILS, _MAIN_SERVE_BG_FAILS_MAX, _MAIN_SLOW_PENALTY, _MAIN_SLOW_PENALTY_MAX, _MAIN_SLOW_PENALTY_TTL, _DURATION_MAX_SECONDS, _DURATION_PROBE_TIMEOUT,
                            _attach_play_duration, _build_playlist_body,
                            _cached_playlist_seconds, _dduo_strip_referer,
                            _get_playlist_cached, _inject_hls_start,
                            _play_duration_for, _playlist_cache_key,
                            _playlist_total_seconds,
                            _register_seg_durations,
                            _remember_episode_duration, _skip_adjusted_duration,
                            _skip_applies_to_brief, _skip_seconds,
                            _trim_playlist, _warm_playlist)
from probe import (_EXTINF_RE, _SEG_TEE_MAX_BYTES, _SEG_TEE_MAX_ACTIVE, _SEG_TEE_MAX_TOTAL_BYTES, _SEG_TEE, _MEDIA_REDIRECT, _MEDIA_REDIRECT_MAX, _RESURRECT_FAIL_MAX, _FIRST_SEG_EXPECT, _RESURRECT_FAIL, _RESURRECT_FAIL_TTL,
                   _RESURRECT_FUT, _SEG_OK_CACHE, _SEG_OK_TTL, _SegTee,
                   _bounded_put, _consume_first_seg, _find_playable,
                   _first_seg_url_of, _get_state, _http_head_ok,
                   _log_play_stage, _mark_first_seg, _now,
                   _parse_range_header, _probe_latency, _probe_target,
                   _resurrect_start, _resurrect_worker, _seg_tee_pump,
                   _set_state, _stage_mark, _stage_snapshot,
                   _verify_first_seg_inner, _verify_rewritten_first_seg)
from seg_support import (_GROUP_CN, _PROVIDER_CN, _SEG_DUR,
                         _friendly_line, _line_display_name, _PH_DIR, _PH_SEG_DUR, _PH_SEG_TS, _PH_WIN,
                         _SEG_PREFETCH_SEM, _SEG_PREFETCH_SUPPRESS,
                         _SEG_PREFETCH_TASKS, _direct_to_placeholder,
                         _ph_key, _placeholder_budget_check,
                         _placeholder_budget_clear,
                         _placeholder_master_response, _placeholder_or_502,
                         _placeholder_playlist_response,
                         _placeholder_ts_response, _prefetch_suppress_key,
                         _seg_chain_entries, _seg_kick_prefetch,
                         _seg_prefetch_admitted, _seg_prefetch_slots,
                         _seg_prefetch_suppress, _seg_prefetch_task,
                         _seg_prefetch_want, _variant_stream_inf,
                         placeholder_ts_impl)
from playlist_cache import (_PLAYLIST_TTL_VOD, _PLAYLIST_MAX_BYTES, _PLAYLIST_SIZE, _PLAYLIST_BYTES, _HLS_REG_MAX_BYTES, _HLS_REG_SIZE, _HLS_REG_BYTES, _NOT_HLS, _PROBE_DIRECT_TIMEOUT, _HLS_LONG_URL, _HLS_REG, _HLS_REG_MAX,
                            _HLS_REG_TTL, _PLAYLIST_CACHE, _PLAYLIST_FUT,
                            _PLAYLIST_NEG, _PLAYLIST_NEG_TTL, _PLAYLIST_NEG_MAX, _playlist_neg_put, _PLAYLIST_TTL,
                            _cache_budget_bytes, _hls_reg_drop, _hls_reg_get,
                            _hls_reg_put, _playlist_cache_drop,
                            _playlist_cache_put, _playlist_ttl_cfg,
                            _playlist_ttl_for, _rebuild_hls_reg_bytes,
                            _rebuild_playlist_bytes, _url_shape,
                            trim_playlist_caches)
from line_state import (_PROBE_LAST_STATUS, _IDJ_FILTER_PER_LINE, _IDJ_FILTER_TOTAL, _IDJ_PROBE_TIMEOUT, _RACE_CONCURRENCY, _PROBE_TIMEOUT, _PROBE_MAX_CANDIDATES, _PROBE_RANGE, _EP_BITRATE_TTL, _IDJ_SWITCH_COOLDOWN, _IDJ_HAND_TTL,
                        _EP_BITRATE, _LINE_BAD, _LINE_BAD_TTL,
                        _SPEED_GOOD, _SPEED_PRIOR, _autofail_on,
                        _domain_heal_enabled, _episode_candidates,
                        _line_bad_key, _line_is_bad, _mark_line_bad,
                        _ordered_candidates, _source_health_enabled, _IDJ_AUTO_LINE, _IDJ_HAND_PICK,
                        _IDJ_LAST_SERVED, _LINE_SPEED, _ep_bitrate,
                        _ep_line_key, _episode_key, _idj_hand_line,
                        _line_known_slow, _line_score, _line_speed,
                        _remember_ep_bitrate, _remember_speed,
                        choose_idj_start_line, clear_idj_slow_state,
                        _LINE_FAST, _LINE_FAST_TTL, _MID_SWITCH_FAILS,
                        _MID_SWITCH_FAIL_TTL, _MID_SWITCH_MAX_FAILS,
                        _fastest_on, _fixed_line_direct_on,
                        _maybe_mid_switch, _mid_switch_failures,
                        _mid_switch_note_fail, _mid_switch_note_ok,
                        _mid_switch_on, _pick_mid_switch_target,
                        _race_candidates, _remember_fast, _zero_race_on,
                        remembered_fast_line, trusted_predicted_target,
                        idj_note_explicit_line, note_idj_hand_pick,
                        note_idj_served, reorder_idj_start_targets)
from playback_target import (is_slow_line as target_is_slow_line,
                             mode as playback_mode,
                             needs_special_resolution)

_log = get_logger("app")  # 与 app._log 同一 logger 对象


@hls_router.get(f"{ONLINE_PREFIX}/{{mg}}/preset.m3u8")
async def hls_preset(mg: str, request: Request):
    return await hls_preset_impl(mg, request)


@hls_router.get(f"{ONLINE_PREFIX}/{{mg}}/main.m3u8")
async def hls_main(mg: str, request: Request):
    return await hls_main_impl(mg, request)


@hls_router.options(f"{ONLINE_PREFIX}/{{rest:path}}")
async def hls_cors_preflight(rest: str):
    return await hls_cors_preflight_impl(rest)


@hls_router.get(f"{ONLINE_PREFIX}/{{mg}}/_placeholder/placeholder.ts")
async def placeholder_ts(mg: str, request: Request):
    return await placeholder_ts_impl(mg, request)


@hls_router.get(f"{ONLINE_PREFIX}/{{mg}}/seg")
async def hls_seg(mg: str, request: Request):
    return await hls_seg_impl(mg, request)


@hls_router.get(f"{ONLINE_PREFIX}/{{mg}}/hls")
async def hls_compact(mg: str, request: Request):
    return await hls_compact_impl(mg, request)


def _decode_tok(tok: str) -> str:
    from app import b64d  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    tok = tok.split(".", 1)[0]
    return b64d(tok)

