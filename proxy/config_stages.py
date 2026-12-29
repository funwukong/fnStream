from __future__ import annotations

import json
from pathlib import Path


def read_raw(state: Path, restore_backup):
    try:
        raw = json.loads(state.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError("config root is not an object")
        return raw, False, False
    except FileNotFoundError:
        return {}, True, False
    except (OSError, ValueError):  # 读失败/坏 JSON/根非对象 → 走备份恢复
        raw = restore_backup() or {}
        return raw, False, bool(raw)


def merge_sources(defaults, saved, removed, normalize, retired_id):
    retired = {retired_id} if isinstance(retired_id, str) else set(retired_id or ())
    saved_by_id = {s.get("id"): s for s in (saved or [])
                   if isinstance(s, dict) and s.get("id") not in retired}
    merged = []
    builtin_ids = {s.get("id") for s in defaults}
    for source in defaults:
        if source.get("id") in removed:
            continue
        merged.append(normalize(source, builtin=True,
                                override=saved_by_id.get(source.get("id"), {})))
    merged_ids = {s.get("id") for s in merged}
    for sid, source in saved_by_id.items():
        if sid in builtin_ids or sid in removed or sid in merged_ids:
            continue
        merged.append(normalize(source, builtin=bool(source.get("builtin")),
                                override=source))
        merged_ids.add(sid)
    return merged


def migrate_versions(cfg: dict, raw: dict, *, stored_version: int | None,
                      version_known: bool, version_missing: bool,
                      current_version: int, log,
                      fresh_install: bool = False) -> dict:
    migrated = False
    acl_migrated = False
    version_normalized = False
    if fresh_install:
        # 全新安装（无存量配置）：直接用当前版本默认值（ACL fail-closed），
        # 不跑 v1→v2→v3 迁移链——迁移链是给存量用户翻值的，跑在新装上
        # 会把默认翻成 fail-open，与 DEFAULTS/安全预期相反。
        cfg["config_version"] = current_version
        cfg["acl_v2_auto"] = False
        log.info("fresh install: using current defaults, skipping migrations")
    elif not version_known:
        log.warning("config_version unparsable (%r), skipping migrations; normalizing to %d",
                    raw.get("config_version"), current_version)
        cfg["config_version"] = current_version
        migrated = version_normalized = True
    elif stored_version > current_version:
        log.warning("config_version %d is newer than supported %d; skipping migration",
                    stored_version, current_version)
    else:
        cur = stored_version
        if cur < 2:
            cfg["acl_default_visible"] = False
            cfg["acl_default_online"] = False
            # 该值是迁移自动翻出来的，非用户显式选择（P1-B2）。
            cfg["acl_v2_auto"] = True
            cfg["config_version"] = 2
            cur = 2; migrated = acl_migrated = True
            log.info("config migration v1->v2: fail-closed defaults")
        if cur < 3:
            # 只翻转“从未被用户显式改过”的值：acl_v2_auto 为 False 表示
            # 用户在管理页改过这两项，不再翻（P1-B2）。键缺失时按 True
            # 处理（旧 v2 配置无该标记，沿用旧行为翻回 True）。
            if cfg.get("acl_v2_auto", True):
                cfg["acl_default_visible"] = True
                cfg["acl_default_online"] = True
            cfg["acl_v2_auto"] = False
            cfg["config_version"] = 3
            migrated = acl_migrated = True
            log.info("config migration v2->v3: fail-open defaults")
        else:
            log.info("config migration skipped: stored version %d is current", stored_version)
    keys = []
    if migrated:
        keys.extend(("hot_limit", "hot_per_source", "hot_pages_per_source"))
    if acl_migrated:
        keys.extend(("acl_default_visible", "acl_default_online", "acl_v2_auto",
                     "config_version"))
    if version_normalized:
        keys.append("config_version")
    if keys:
        raw.update({key: cfg[key] for key in dict.fromkeys(keys) if key in cfg})
    return {"migrated": migrated, "acl_migrated": acl_migrated,
            "version_normalized": version_normalized}


# 历史公开默认令牌（与 admin_auth.DEFAULT_TOKEN 保持一致）：仅用于识别
# 存量配置并强制轮换，绝不再作为新令牌写入。
LEGACY_DEFAULT_TOKEN = "fnstream"


def maintain_admin_token(cfg: dict, *, now: int, new_token, log) -> bool:
    """Ensure current token metadata; return whether a persist is needed."""
    changed = False
    if not cfg.get("admin_token") or cfg.get("admin_token") == LEGACY_DEFAULT_TOKEN:
        # 安装即生成随机令牌（owner 决定）：管理页登录框直接显示，
        # 复制登录；登录后可自行修改，不修改也可。改过之后不再显示。
        cfg["admin_token"] = new_token()
        cfg["admin_token_created_at"] = now
        cfg["admin_token_customized"] = False
        log.warning("已生成随机管理令牌，打开管理页即可复制登录，"
                    "登录后可自行修改")
        return True
    if "admin_token_customized" not in cfg:
        # 存量令牌（升级前已存在）：视为已自定义，管理页不显示原文。
        cfg["admin_token_customized"] = True
        changed = True
    if not cfg.get("admin_token_created_at"):
        cfg["admin_token_created_at"] = now
        changed = True
    expiry = cfg.get("admin_token_previous_expires_at") or 0
    if cfg.get("admin_token_previous") and expiry and int(expiry) <= now:
        cfg["admin_token_previous"] = ""
        cfg["admin_token_previous_expires_at"] = 0
        changed = True
    return changed
