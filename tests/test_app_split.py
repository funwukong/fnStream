"""P2 拆分回归：app.py 拆分后路由表、重导出与 TURBO 冻结保持不变。

路由基线在拆分前（v1.1.0，a86ec8b）从 app.app.routes 抓取；新版 Starlette
的 include_router 以 _IncludedRouter 占位，故比对时先展平。
"""
from __future__ import annotations

import hashlib
import importlib
import inspect
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as appmod

BASELINE_ROUTES = [
    (('GET', 'HEAD'), '/openapi.json'),
    (('GET', 'HEAD'), '/docs'),
    (('GET', 'HEAD'), '/docs/oauth2-redirect'),
    (('GET', 'HEAD'), '/redoc'),
    (('GET',), '/v/api/v1/tag/genres'),
    (('GET',), '/v/api/v1/tag/iso3166'),
    (('GET',), '/v/api/v1/tag/list'),
    (('GET',), '/v/api/v1/mediadb/list'),
    (('GET',), '/v/api/v1/mdb/{guid}'),
    (('GET',), '/v/api/v1/mediadb/sum'),
    (('GET', 'POST'), '/v/api/v1/item/list'),
    (('GET',), '/v/api/v1/search/list'),
    (('GET', 'HEAD'), '/v/media/online/{mg}/t4'),
    (('GET', 'HEAD'), '/v/media/t4-resource/{token}'),
    (('GET',), '/v/api/v1/item/{guid}'),
    (('GET',), '/v/api/v1/season/list/{guid}'),
    (('GET',), '/v/api/v1/episode/list/{guid}'),
    (('GET',), '/v/api/v1/stream/list/{guid}'),
    (('POST',), '/v/api/v1/stream/list'),
    (('PUT',), '/v/api/v1/item/favorite'),
    (('DELETE',), '/v/api/v1/item/favorite'),
    (('POST',), '/v/api/v1/item/watched'),
    (('DELETE',), '/v/api/v1/item/watched'),
    (('POST',), '/v/api/v1/favorite/list'),
    (('POST',), '/v/api/v1/play/info'),
    (('POST',), '/v/api/v1/play/setConfigByItem'),
    (('GET',), '/v/api/ext/skip-marks'),
    (('DELETE',), '/v/api/ext/skip-marks'),
    (('POST',), '/v/api/v1/stream'),
    (('GET', 'HEAD'), '/v/api/v1/media/range/{mg}'),
    (('POST',), '/v/api/v1/play/play'),
    (('GET', 'HEAD'), '/v/media/online/hgdj/{series_guid}.mp4'),
    (('GET',), '/v/media/online/{mg}/direct'),
    (('POST',), '/v/api/v1/person/list/{guid}'),
    (('POST',), '/v/api/v1/play/record'),
    (('DELETE',), '/v/api/v1/play/record'),
    (('GET',), '/v/api/v1/play/list'),
    (('POST',), '/v/api/v1/media/p'),
    (('GET',), '/v/media/online/{mg}/preset.m3u8'),
    (('GET',), '/v/media/online/{mg}/main.m3u8'),
    (('OPTIONS',), '/v/media/online/{rest:path}'),
    (('GET',), '/v/media/online/{mg}/_placeholder/placeholder.ts'),
    (('GET',), '/v/media/online/{mg}/seg'),
    (('GET',), '/v/media/online/{mg}/hls'),
    (('GET',), '/online/{tok_path:path}'),
    (('GET',), '/v/api/v1/sys/img/online/{tok_path:path}'),
    (('GET',), '/_ext/healthz'),
    (('GET',), '/v/api/ext/whoami'),
    (('GET',), '/v/api/ext/live'),
    (('POST',), '/v/api/ext/live/clear'),
    (('GET',), '/v/api/ext/titles-cache'),
    (('POST',), '/v/api/ext/titles-cache/clear'),
    (('GET',), '/v/api/ext/cache'),
    (('GET',), '/v/api/ext/cache/memory'),
    (('POST',), '/v/api/ext/cache/clear'),
    (('GET',), '/v/api/ext/admin/token'),
    (('POST',), '/v/api/ext/admin/login'),
    (('POST',), '/v/api/ext/admin/token/rotate'),
    (('POST',), '/v/api/ext/admin/token/custom'),
    (('POST',), '/v/api/ext/admin/token/reveal'),
    (('POST',), '/v/api/ext/admin/token/display'),
    (('GET',), '/v/api/ext/config/export'),
    (('GET',), '/v/api/ext/cache/auto-clear'),
    (('GET',), '/v/api/ext/source-quality'),
    (('GET',), '/v/api/ext/install-check'),
    (('POST',), '/v/api/ext/install-check/acceptance/start'),
    (('POST',), '/v/api/ext/install-check/acceptance/clear'),
    (('GET',), '/v/api/ext/install-check/report'),
    (('GET',), '/v/api/ext/status'),
    (('GET',), '/v/api/ext/poster-diagnostics'),
    (('GET',), '/v/api/ext/diag/resume'),
    (('GET',), '/v/api/ext/continue'),
    (('GET',), '/v/api/ext/follow'),
    (('POST',), '/v/api/ext/follow'),
    (('POST',), '/v/api/ext/follow/check'),
    (('GET',), '/v/api/ext/source-health'),
    (('POST',), '/v/api/ext/source-health/reset'),
    (('POST',), '/v/api/ext/source/heal'),
    (('POST',), '/v/api/ext/favorite/enrich'),
    (('GET',), '/v/api/ext/update/check'),
    (('GET',), '/v/api/ext/update/status'),
    (('POST',), '/v/api/ext/update/now'),
    (('POST',), '/v/api/ext/source/priority'),
    (('GET',), '/v/api/ext/libs'),
    (('POST',), '/v/api/ext/lib/pin'),
    (('GET',), '/v/api/ext/accounts'),
    (('POST',), '/v/api/ext/account/acl'),
    (('POST',), '/v/api/ext/account/defaults'),
    (('GET',), '/v/api/ext/local-libs'),
    (('POST',), '/v/api/ext/lib/visibility'),
    (('POST',), '/v/api/ext/lib/order'),
    (('POST',), '/v/api/ext/hot/refresh'),
    (('GET',), '/v/api/ext/stats/library-checkup'),
    (('GET',), '/v/api/ext/stats/viewing'),
    (('POST',), '/v/api/ext/hgdj/diagnose'),
    (('POST',), '/v/api/ext/hgdj/install-node'),
    (('POST',), '/v/api/ext/hgdj/refresh'),
    (('GET',), '/v/api/ext/zhibo/status'),
    (('POST',), '/v/api/ext/zhibo/config'),
    (('POST',), '/v/api/ext/zhibo/refresh'),
    (('POST',), '/v/api/ext/zhibo/subscription/add'),
    (('POST',), '/v/api/ext/zhibo/subscription/toggle'),
    (('POST',), '/v/api/ext/zhibo/subscription/remove'),
    (('POST',), '/v/api/ext/zhibo/subscription/refresh'),
    (('POST',), '/v/api/ext/zhibo/probe'),
    (('GET',), '/v/api/ext/zhibo/tv/channels'),
    (('GET',), '/v/api/ext/device/zhibo/channels'),
    (('GET',), '/v/api/ext/online'),
    (('POST',), '/v/api/ext/config/restore-preview'),
    (('POST',), '/v/api/ext/config/restore'),
    (('POST',), '/v/api/ext/config/reset'),
    (('POST',), '/v/api/ext/config/reset-subscriptions'),
    (('GET',), '/v/api/ext/config'),
    (('POST',), '/v/api/ext/config'),
    (('POST',), '/v/api/ext/subscription-proxy'),
    (('POST',), '/v/api/ext/junk-keywords'),
    (('POST',), '/v/api/ext/source-proxy'),
    (('POST',), '/v/api/ext/source/add'),
    (('POST',), '/v/api/ext/source/standalone'),
    (('POST',), '/v/api/ext/source/loose-filter'),
    (('POST',), '/v/api/ext/source/adult'),
    (('POST',), '/v/api/ext/source/delete'),
    (('POST',), '/v/api/ext/source/restore'),
    (('POST',), '/v/api/ext/source/refresh'),
    (('POST',), '/v/api/ext/source/diagnose'),
    (('POST',), '/v/api/ext/t4/diagnose'),
    (('POST',), '/v/api/ext/source/test'),
    (('POST',), '/v/api/ext/source/test-all'),
    (('POST',), '/v/api/ext/source/health-check'),
    (('POST',), '/v/api/ext/source/probe/start'),
    (('GET',), '/v/api/ext/source/probe/status'),
    (('POST',), '/v/api/ext/source/probe/cancel'),
    (('POST',), '/v/api/ext/source/cleanup-dead'),
    (('POST',), '/v/api/ext/source/duplicates'),
    (('GET',), '/v/api/ext/source/export'),
    # idj1 插件导入与启停（实际注册在 CMS 导入之前）
    (('POST',), '/v/api/ext/source/import-idj'),
    (('GET',), '/v/api/ext/idj/status'),
    (('POST',), '/v/api/ext/idj/subscription-update'),
    (('POST',), '/v/api/ext/idj/subscription-remove'),
    (('POST',), '/v/api/ext/idj/bulk-toggle'),
    (('POST',), '/v/api/ext/idj/health-probe'),
    (('POST',), '/v/api/ext/idj/dedupe'),
    (('POST',), '/v/api/ext/idj/standalone-clear'),
    (('POST',), '/v/api/ext/idj/remote-toggle'),
    (('POST',), '/v/api/ext/idj/remote-remove'),
    (('GET',), '/v/api/ext/guoapp/status'),
    (('POST',), '/v/api/ext/guoapp/subscription'),
    (('POST',), '/v/api/ext/guoapp/install'),
    (('POST',), '/v/api/ext/guoapp/toggle'),
    (('POST',), '/v/api/ext/guoapp/remove'),
    (('POST',), '/v/api/ext/guoapp/check-updates'),
    (('POST',), '/v/api/ext/guoapp/health-probe'),
    (('POST',), '/v/api/ext/sub/bulk'),
    (('POST',), '/v/api/ext/source/import-file'),
    (('POST',), '/v/api/ext/source/update'),
    (('POST',), '/v/api/ext/source/import-tvbox'),
    (('POST',), '/v/api/ext/source/import-subscription'),
    (('POST',), '/v/api/ext/source/import-script-url'),
    (('GET',), '/v/api/ext/subscriptions'),
    (('POST',), '/v/api/ext/subscriptions/refresh-days'),
    (('POST',), '/v/api/ext/subscriptions/refresh'),
    (('GET',), '/v/api/ext/adfilter/status'),
    (('POST',), '/v/api/ext/adfilter/toggle'),
    (('POST',), '/v/api/ext/adfilter/rules'),
    (('POST',), '/v/api/ext/adfilter/user-rules'),
    (('GET',), '/v/online-admin'),
    (('GET',), '/v/api/ext/catvod/credentials'),
    (('POST',), '/v/api/ext/catvod/credentials'),
    (('GET',), '/v/ext/xlib/play'),
    (('GET',), '/v/api/ext/drpy/status'),
    (('GET',), '/v/api/ext/drpy/home'),
    (('GET',), '/v/api/ext/drpy/category'),
    (('GET',), '/v/api/ext/drpy/detail'),
    (('GET',), '/v/api/ext/drpy/play'),
    (('GET',), '/v/api/ext/drpy/remote'),
    (('POST',), '/v/api/ext/drpy/remote-toggle'),
    (('POST',), '/v/api/ext/drpy/remote-remove'),
    (('POST',), '/v/api/ext/drpy/remote-retry'),
    (('GET',), '/v/api/ext/source-health'),
    (('POST',), '/v/api/ext/source-health/reset'),
    (('GET',), '/v/api/ext/linepredict'),
    (('POST',), '/v/api/ext/linepredict/config'),
    (('POST',), '/v/api/ext/linepredict/reset'),
    (('POST',), '/v/api/ext/pan/cache/clear'),
    (('GET',), '/v/api/ext/pan/status'),
    (('POST',), '/v/api/ext/pan/detect'),
    (('POST',), '/v/api/ext/pan/qr/start'),
    (('POST',), '/v/api/ext/pan/uc/qr/start'),
    (('POST',), '/v/api/ext/pan/ali/qr/start'),
    (('POST',), '/v/api/ext/pan/ali/cred'),
    (('GET',), '/v/api/ext/pan/page'),
    (('POST',), '/v/api/ext/pan/qr/poll'),
    (('POST',), '/v/api/ext/pan/uc/qr/poll'),
    (('POST',), '/v/api/ext/pan/ali/qr/poll'),
    (('POST',), '/v/api/ext/pan/cookie'),
    (('POST',), '/v/api/ext/pan/uc/cookie'),
    (('POST',), '/v/api/ext/pan/ali/cookie'),
    (('POST',), '/v/api/ext/pan/resolve'),
    (('POST',), '/v/api/ext/pan/uc/resolve'),
    (('POST',), '/v/api/ext/pan/ali/resolve'),
    # 2026-11-12 上游同步第 3 批新增：PanSou 手动贴分享链接 + 状态查询。
    (('POST',), '/v/api/ext/pansou/share'),
    (('GET',), '/v/api/ext/pansou/status'),
    (('GET',), '/v/api/ext/pan/list'),
    (('GET',), '/v/api/ext/pan/uc/list'),
    (('GET',), '/v/api/ext/pan/ali/list'),
    (('POST',), '/v/api/ext/pan/logout'),
    (('POST',), '/v/api/ext/pan/uc/logout'),
    (('POST',), '/v/api/ext/pan/ali/logout'),
    (('GET', 'HEAD'), '/v/api/ext/pan/play'),
    (('GET', 'HEAD'), '/v/api/ext/pan/uc/play'),
    (('GET', 'HEAD'), '/v/api/ext/pan/ali/play'),
    # 片库健康检查域（admin_health，挂在网盘域之后）
    (('GET',), '/v/api/ext/healthcheck/status'),
    (('POST',), '/v/api/ext/healthcheck/run'),
    (('POST',), '/v/api/ext/healthcheck/cancel'),
    (('POST',), '/v/api/ext/healthcheck/disable-dead'),
    (('GET',), '/v/api/ext/healthcheck/report.md'),
    # 本地 .db 独立库（admin_dblib）：上传/列表/启停/删除/改名/浏览
    (('GET',), '/v/api/ext/dblib/list'),
    (('POST',), '/v/api/ext/dblib/upload'),
    (('POST',), '/v/api/ext/dblib/toggle'),
    (('POST',), '/v/api/ext/dblib/remove'),
    (('POST',), '/v/api/ext/dblib/update'),
    (('GET',), '/v/api/ext/dblib/browse'),
    # 源池（admin_sourcepool，新增模块）：统一源表/体检/聚合/双池/导出
    (('GET',), '/v/api/ext/sourcepool/overview'),
    (('GET',), '/v/api/ext/sourcepool/source'),
    (('POST',), '/v/api/ext/sourcepool/toggle'),
    (('POST',), '/v/api/ext/sourcepool/delete-source'),
    (('POST',), '/v/api/ext/sourcepool/recover'),
    (('POST',), '/v/api/ext/sourcepool/check'),
    (('POST',), '/v/api/ext/sourcepool/collect'),
    (('POST',), '/v/api/ext/sourcepool/cancel'),
    (('GET',), '/v/api/ext/sourcepool/browse'),
    (('GET',), '/v/api/ext/sourcepool/video'),
    (('GET',), '/v/api/ext/sourcepool/integrity'),
    (('GET',), '/v/api/ext/sourcepool/pending-corrections'),
    (('POST',), '/v/api/ext/sourcepool/correct-cat'),
    (('POST',), '/v/api/ext/sourcepool/merge-videos'),
    (('POST',), '/v/api/ext/sourcepool/split-line'),
    (('POST',), '/v/api/ext/sourcepool/remove-correction'),
    (('POST',), '/v/api/ext/sourcepool/resolve'),
    (('POST',), '/v/api/ext/sourcepool/py-play'),
    (('GET',), '/v/api/ext/sourcepool/hls.js'),
    (('GET',), '/v/api/ext/sourcepool/stream'),
    (('POST',), '/v/api/ext/sourcepool/reverse'),
    (('POST',), '/v/api/ext/sourcepool/switch'),
    (('POST',), '/v/api/ext/sourcepool/settings'),
    (('POST',), '/v/api/ext/sourcepool/snapshot-url'),
    (('POST',), '/v/api/ext/sourcepool/snapshot-upload'),
    (('GET',), '/v/api/ext/sourcepool/export-info'),
    (('GET',), '/v/api/ext/sourcepool/export.json'),
    # 设备配对（admin_device）：pair 换令牌 + 管理端点
    (('POST',), '/v/api/ext/device/pair'),
    (('GET',), '/v/api/ext/device/accounts'),
    (('POST',), '/v/api/ext/device/code'),
    (('GET',), '/v/api/ext/device/devices'),
    (('POST',), '/v/api/ext/device/revoke'),
    # 飞牛连接扫码推送（admin_device）：建会话/轮询/领取/取消/
    # 手机推送/确认页
    (('POST',), '/v/api/ext/device/tmdb'),
    # FongMi 插件路线（admin_fongmi）：配置/直播/EPG 出口+合并
    (('GET',), '/v/api/ext/fongmi/config.json'),
    (('GET',), '/v/api/ext/fongmi/live.m3u'),
    (('GET',), '/v/api/ext/fongmi/live.txt'),
    (('GET',), '/v/api/ext/fongmi/epg.xml'),
    (('GET',), '/v/api/ext/fongmi/spider.jar'),
    (('POST',), '/v/api/ext/fongmi/merge'),
    (('POST',), '/v/api/ext/fongmi/config-url'),
    # v1.2.28：Web 版虚拟库 user/getData 本地拦截（必须在 catch_all 之前）
    (('POST',), '/v/api/v1/user/getData'),
    (('DELETE', 'GET', 'HEAD', 'OPTIONS', 'PATCH', 'POST', 'PUT'), '/{full_path:path}'),
]


def _flat_routes():
    out = []
    def walk(rs):
        for r in rs:
            sub = getattr(r, "original_router", None)
            if sub is not None:
                walk(sub.routes)
            else:
                out.append(r)
    walk(appmod.app.routes)
    return [(tuple(sorted(r.methods)) if getattr(r, "methods", None) else (),
             getattr(r, "path", "")) for r in out]


def test_route_table_unchanged():
    assert _flat_routes() == BASELINE_ROUTES


def test_split_modules_import_standalone():
    import admin_api
    panmatch = importlib.import_module("panmatch")
    import hls_race
    import lib_inject
    assert admin_api.admin_router is not None
    assert len(hls_race.hls_router.routes) == 6
    # admin_router 含 admin_cache 子路由（_IncludedRouter 占位），展平后计数
    def _count(rs):
        return sum(_count(r.original_router.routes)
                   if getattr(r, "original_router", None) is not None else 1
                   for r in rs)
    assert _count(admin_api.admin_router.routes) == 215  # 222 -6 飞牛连接扫码推送（已去掉）-1 自用接入状态路由（已剔除）；原 +6 扫码推送 +7 FongMi 出口； +3 直播测活/TV列表； +5 设备配对； +24 源池（含快照池源删除/纠错/完整性/线路规则）； +1 海报诊断； 上游139 +7 zhibo 直播 +1 自定义令牌 +7 guoapp +1 订阅批量 +5 片库健康检查 +1 单脚本URL导入 +2 资源站清理/重复检测 +6 本地.db独立库（Python 站源 7 路由已下线）
    assert panmatch._pan_match is appmod._pan_match
    assert lib_inject._all_virtual_lib_guids is appmod._all_virtual_lib_guids
    assert hls_race._ensure_playable is appmod._ensure_playable
    assert admin_api.ext_status is appmod.ext_status


def test_reexports_present():
    for name in ("_pan_match",
                 "_all_virtual_lib_guids", "_xlib_play_info",
                 "_XLIB_MEDIA_REVERSE",
                 "_race_candidates", "_ensure_playable", "_LINE_FAST_TTL",
                 "_RACE_CONCURRENCY", "_SPEED_PRIOR", "_SPEED_GOOD",
                 "remembered_fast_line", "hls_router",
                 "ext_status", "ext_continue", "ext_diag_resume",
                 "ext_source_add", "ext_follow_check", "admin_router"):
        assert hasattr(appmod, name), f"missing re-export {name}"


def test_log_object_shared():
    import hls_race
    import lib_inject
    assert appmod._log is lib_inject._log
    assert appmod._log is hls_race._log


def test_turbo_freeze_after_split():
    assert appmod._LINE_FAST_TTL == 600.0
    assert appmod._RACE_CONCURRENCY == 4
    assert appmod._SPEED_PRIOR == 150.0
    assert appmod._SPEED_GOOD == 200.0
    # _race_fastest 本体留在 app.py（第一阶段授权改动：竞速结果写回
    # 取流健康度 + 全失败只标确定性坏线；P1 授权改动：排队候选按波次
    # 切片轮转 + prefer 宽限等待，总预算/并发/first-success 不变，
    # 哈希随之更新，见 test_gaps_play 与 test_p1_async_save_race）
    assert appmod._race_fastest.__module__ == "app"
    digest = hashlib.sha256(
        inspect.getsource(appmod._race_fastest).encode()).hexdigest()
    assert digest == "1e94696340f21169b55088a0a593224a67f61bfbed84d1adbb86b3f963c29175"
    import hls_race
    assert hls_race.ONLINE_PREFIX == appmod.ONLINE_PREFIX


def test_upstream_sock_is_plain_str():
    """lifespan 把 UPSTREAM_SOCK 传给 httpx uds=，必须是真 str（代理对象会 TypeError，v6 真机 502）。"""
    import app_lifespan
    assert isinstance(app_lifespan.UPSTREAM_SOCK, str)
