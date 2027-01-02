"""F 组第 5 项：config 白名单全量分类 + 布尔归一化覆盖。

- 每个 config DEFAULTS 键（79 个）必须恰好属于一类：
  WHITELIST（ext_set_config 的 allowed 集，可写）、
  DEDICATED（有专用端点/专用方法写）、
  NOT_WRITABLE（故意不可写：内部版本/元数据/无管理端点的只读默认）。
- 白名单里 DEFAULTS 值为 bool 的键，在 ext_set_config 内必须有
  ``patch["k"] = bool(...)`` 归一化（否则 "false"/0/"" 等原样落盘）。
- 白名单集合本身从 admin_api.py 源码 AST 提取，不在测试里手抄一份
  假集合对照——改了源码白名单却不改测试分类，测试必须失败。
"""
from __future__ import annotations

import ast
import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import admin_auth
import app as appmod
from admin_requests import post_admin
import config as config_mod

ADMIN_API = Path(__file__).resolve().parent.parent / "proxy" / "admin_config.py"

# ---------------- 配置键分类：管理 API 可写/专用/只读键 ----------------

WHITELIST = {
    "extension_enabled",
    "max_per_keyword", "filter_junk", "junk_keywords", "online_first",
    "hot_library_enabled", "hot_library_title", "hot_limit",
    "hot_per_source", "hot_pages_per_source", "hot_refresh_interval",
    "catalog_library_enabled", "t4_library_enabled",
    "welfare_library_enabled", "prefer_quality_source",
    "line_fastest", "line_fastest_max", "line_fastest_timeout",
    "line_fastest_prefer", "line_autofail", "fixed_line_direct",
    "linepredict_zero_race", "mid_playback_switch", "browse_probe",
    "poster_speed_badge", "main_ready_budget", "folder_bind_wait",
    "prewarm_mode",
    "skip_intro_enabled", "skip_intro_seconds",
    "skip_outro_enabled", "skip_outro_seconds",
    "pan_cache_cleanup_enabled", "pan_cache_ttl_hours",
    "pan_cache_ttl_days", "update_proxy", "updater_include_prerelease",
    "tmdb_enabled", "tmdb_language", "tmdb_timeout", "tmdb_api_key",
    "pansou_enabled", "pansou_url", "pansou_cloud_types",
    "pansou_src", "pansou_timeout", "pansou_limit",
    "pan_lib_enabled",
    "poster_mirror_hosts",
    "source_sort_mode", "source_user_order",
    "source_pinned", "source_tags",
    "auto_cache_clear_enabled", "auto_cache_clear_hours",
    "follow_enabled", "source_health_enabled", "domain_heal_enabled",
    "metadata_enabled", "related_enabled",
    # 内存缓存预算：档位 + 九个 _mb 键（批C 统一账）
    "cache_budget_profile", "agg_cache_mb", "playlist_cache_mb",
    "hls_reg_cache_mb", "poster_cache_mb", "item_list_cache_mb",
    "seg_tee_cache_mb", "chartbind_cache_mb", "seg_prefetch_cache_mb",
    "mediadb_list_cache_mb", "poster_disk_cache_mb",
    "seg_direct_enabled", "seg_direct_hosts",
    "playlist_ttl_vod", "playlist_ttl_live",
    # 独立库按分类建库开关/全局卡数上限
    "standalone_cat_libs_enabled", "standalone_cat_libs_max",
    # SSRF 局域网自建源白名单（6-12）
    "allow_private_sources", "private_source_hosts",
}

DEDICATED = {
    # ext_set_config 内 body["sources"] 专用分支处理
    "sources",
    # remove_source / restore_builtin 内部维护
    "removed_ids",
    # POST /v/api/ext/linepredict/config
    "linepredict_enabled", "linepredict_max_lines", "linepredict_ttl_min",
    # POST /v/api/ext/source/priority
    "source_priority",
    # POST /v/api/ext/lib/pin
    "pinned_libs",
    # POST /v/api/ext/lib/visibility（vlibs.set_hidden）
    "lib_hidden",
    # POST /v/api/ext/lib/order（vlibs.set_order）
    "lib_order", "lib_placement", "lib_anchor",
    # POST /v/api/ext/account/acl（vlibs.set_account_acl）
    "lib_acl",
    # POST /v/api/ext/account/defaults
    "acl_default_visible", "acl_default_online",
    # POST /v/api/ext/subscription-proxy
    "subscription_proxy",
    # POST /v/api/ext/source-proxy
    "source_proxy", "source_proxy_mode",
    # POST /v/api/ext/adfilter/toggle（ad_filter_enabled 经 adfilter.set_enabled）
    "ad_filter_enabled", "ad_filter_dynamic", "ad_filter_sps",
    # POST /v/api/ext/adfilter/user-rules（用户自定义去广告规则）
    "ad_rules",
    # POST /v/api/ext/admin/token/rotate（令牌原文只走轮换路径）
    "admin_token",
    # POST /v/api/ext/zhibo/config（直播开关/类别/测活）
    "zhibo_enabled", "zhibo_auto_refresh", "zhibo_hide_dead",
    "zhibo_direct", "zhibo_ua", "zhibo_ua_auto_proxy",
    "zhibo_subscriptions", "zhibo_categories", "zhibo_categories_v2",
    "zhibo_hidden_categories", "zhibo_selected_categories",
    "zhibo_groups_v3_migrated",
    "zhibo_probe_enabled", "zhibo_probe_interval_hours",
}

NOT_WRITABLE = {
    # 内部迁移版本，不可由管理端改写
    "config_version",
    # 令牌元数据：轮换/校验逻辑内部维护，无管理端写入口
    "admin_token_created_at", "admin_token_previous",
    "admin_token_previous_expires_at", "admin_token_grace_hours",
    "admin_token_max_age_days", "admin_setup_done",
    # 登录限流阈值：无管理端写入口，改动需改代码/默认值
    "admin_auth_max_failures", "admin_auth_lockout_seconds",
    "admin_auth_window_seconds",
    # v1→v2 自动翻转标记（P1-B2）：迁移内部维护，用户改 acl 默认时
    # save() 清掉，无管理端写入口
    "acl_v2_auto",
    # P2 功能开关：只有读端门控，无管理端写入口。
    "auto_best_source",
    # 域名自愈备用表：只有 heal 端点读取，无管理端写入口
    "source_domain_backups",
    # （红果已移除：hgdj_* 三键删默认+进 _DEPRECATED，不再分类）
    # TMDB 接口地址为内部默认值，不由管理端改写。
    "tmdb_api_base", "tmdb_image_base",
    # 标题缓存性能调参：无管理端写入口，改动需改代码/默认值
    "titles_cache_max_entries", "titles_cache_max_mb",
    "titles_flush_debounce",
}


def _extract_allowed_and_boolnorm() -> tuple[set[str], set[str]]:
    """从 ext_set_config 源码 AST 提取 allowed 集与 bool() 归一化键。"""
    tree = ast.parse(ADMIN_API.read_text(encoding="utf-8"))
    fn = next(n for n in ast.walk(tree)
              if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
              and n.name == "ext_set_config")
    allowed: set[str] = set()
    boolnorm: set[str] = set()
    for node in ast.walk(fn):
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            tgt = node.targets[0]
            if (isinstance(tgt, ast.Name) and tgt.id == "allowed"
                    and isinstance(node.value, ast.Set)):
                allowed |= {e.value for e in node.value.elts
                            if isinstance(e, ast.Constant)}
            if (isinstance(tgt, ast.Subscript)
                    and isinstance(tgt.value, ast.Name)
                    and tgt.value.id == "patch"
                    and isinstance(tgt.slice, ast.Constant)
                    and isinstance(node.value, ast.Call)
                    and isinstance(node.value.func, ast.Name)
                    and node.value.func.id == "bool"):
                boolnorm.add(tgt.slice.value)
        if isinstance(node, ast.For) and isinstance(node.target, ast.Name) \
                and node.target.id == "_bk" and isinstance(node.iter, ast.Tuple):
            keys = {elt.value for elt in node.iter.elts
                    if isinstance(elt, ast.Constant) and isinstance(elt.value, str)}
            for child in ast.walk(node):
                if not isinstance(child, ast.Assign) or len(child.targets) != 1:
                    continue
                target = child.targets[0]
                value = child.value
                if (isinstance(target, ast.Subscript)
                        and isinstance(target.value, ast.Name)
                        and target.value.id == "patch"
                        and isinstance(target.slice, ast.Name)
                        and target.slice.id == "_bk"
                        and isinstance(value, ast.Call)
                        and isinstance(value.func, ast.Name)
                        and value.func.id == "bool"):
                    boolnorm |= keys
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call):
            call = node.value
            if (isinstance(call.func, ast.Attribute)
                    and isinstance(call.func.value, ast.Name)
                    and call.func.value.id == "allowed"):
                if call.func.attr == "add" and call.args \
                        and isinstance(call.args[0], ast.Constant):
                    allowed.add(call.args[0].value)
                elif call.func.attr == "update" and call.args \
                        and isinstance(call.args[0], ast.Set):
                    allowed |= {e.value for e in call.args[0].elts
                                if isinstance(e, ast.Constant)}
    return allowed, boolnorm


def test_defaults_fully_classified():
    keys = set(config_mod.DEFAULTS)
    # 79 → 77：2026-11-12 upstream-merge 去 guard，删 guard_zone_enabled /
    # guard_native_enabled 两项默认配置。
    # 105 → 106：v1.2.13 新增 catalog_subcat_enabled；
    # 106 → 105：v1.2.30 二级卡下线，删除该键。
    # 105 → 106：首次登录取令牌入口新增 admin_setup_done。
    # 106 → 107：P1-B2 新增 acl_v2_auto（v1→v2 自动翻转标记）。
    # 107 → 108：P1-A10 新增 updater_include_prerelease（自更新是否提示预发布版）。
    # 108 → 109：红果剧场内嵌引擎新增 hgdj_cache_max_mb（解密缓存上限）。
    # 117 → 121：直播全局 UA/自动代理/自动刷新/类别迁移标记 4 键
    # 121 → 119：删死键 zhibo_sections / zhibo_refresh_hours（无人读，
    # 老配置经 _DEPRECATED 清除）。
    # 119 → 116：红果模块移除，删 hgdj_enabled/hgdj_url/hgdj_cache_max_mb。
    # 117 → 119：独立库按分类建库开关/上限 2 键
    # 119 → 121：资源站置顶/标签 source_pinned / source_tags 2 键
    # 137 → 133：剔除自用接入 4 键（enabled/download_dir/uid/is_admin）
    assert len(keys) == 133  # 131 +直播实际分组勾选集/迁移标记 2 键
    assert WHITELIST & DEDICATED == set()
    assert WHITELIST & NOT_WRITABLE == set()
    assert DEDICATED & NOT_WRITABLE == set()
    assert WHITELIST | DEDICATED | NOT_WRITABLE == keys, (
        "未分类的键: %s；多余的键: %s"
        % (sorted(keys - WHITELIST - DEDICATED - NOT_WRITABLE),
           sorted(WHITELIST | DEDICATED | NOT_WRITABLE - keys)))


def test_whitelist_matches_source():
    allowed, _ = _extract_allowed_and_boolnorm()
    assert allowed == WHITELIST, (
        "源码白名单与分类表不一致：源码多 %s，分类表多 %s"
        % (sorted(allowed - WHITELIST), sorted(WHITELIST - allowed)))


def test_every_whitelist_bool_key_is_normalized():
    _, boolnorm = _extract_allowed_and_boolnorm()
    bool_keys = {k for k in WHITELIST
                 if isinstance(config_mod.DEFAULTS[k], bool)}
    assert bool_keys, "白名单里没有布尔键？分类表可能错了"
    assert bool_keys <= boolnorm, (
        "缺少 bool() 归一化的白名单布尔键: %s" % sorted(bool_keys - boolnorm))


# ---------------- 功能：布尔归一化真实落盘 ----------------

def _fresh_env(tmp_path, monkeypatch):
    cfg_state = tmp_path / "config.json"
    monkeypatch.setattr(config_mod, "_STATE", cfg_state)
    cfg = config_mod.Config()
    monkeypatch.setattr(appmod, "config", cfg)
    monkeypatch.setattr(config_mod, "config", cfg)
    monkeypatch.setattr(appmod, "_ADMIN_LOGIN_LIMITER",
                        admin_auth.LoginAttemptLimiter())
    monkeypatch.setattr(appmod, "_schedule_routes_refresh", lambda: None)
    return cfg


@pytest.mark.parametrize("key", sorted(
    k for k in WHITELIST if isinstance(config_mod.DEFAULTS[k], bool)))
def test_whitelist_bool_key_normalized_end_to_end(
        tmp_path, monkeypatch, key):
    """0 / "" / 1 等非 bool 输入经 POST /v/api/ext/config 后必须存为严格 bool。"""
    cfg = _fresh_env(tmp_path, monkeypatch)
    with TestClient(appmod.app, raise_server_exceptions=False) as cli:
        for raw, want in ((0, False), ("", False), (1, True)):
            r = post_admin(cli, "/v/api/ext/config", json={key: raw})
            assert r.status_code == 200 and r.json()["code"] == 0, (key, raw)
            got = cfg.get()[key]
            assert got is want, (key, raw, got)


def test_non_whitelist_key_is_ignored(tmp_path, monkeypatch):
    """白名单外的键即使 POST 也不落盘（分类表 NOT_WRITABLE/DEDICATED 的约束）。"""
    cfg = _fresh_env(tmp_path, monkeypatch)
    with TestClient(appmod.app, raise_server_exceptions=False) as cli:
        r = post_admin(cli, "/v/api/ext/config",
                     json={"auto_best_source": False,
                           "config_version": 99})
        assert r.status_code == 200 and r.json()["code"] == 0
    assert cfg.get()["auto_best_source"] is True
    assert cfg.get()["config_version"] == config_mod.CONFIG_VERSION
