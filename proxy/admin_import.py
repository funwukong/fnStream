"""导入/订阅/adfilter 域（阶段 3 从 admin_api.py 拆出）。"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import ipaddress
import json
import os
import re
import socket
import time
from urllib.parse import urljoin, urlsplit

import httpx
from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse

import features
import providers
from admin_common import (_plugin_ack_gate, _require_admin_write,
                          clean_source_id_list, clean_source_tags)
from fnlog import get_logger

_log = get_logger("app")

router = APIRouter(dependencies=[Depends(_require_admin_write)])


@router.post("/v/api/ext/source/import-file")
async def ext_source_import_file(request: Request):
    """从导出的 JSON（或含 sources 数组的兼容结构）批量导入纯 CMS 源。
    自动去重（按规范化 API），返回新增/跳过计数；jar/爬虫条目忽略并计数。"""
    from app import _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    raw = body.get("sources")
    if raw is None and isinstance(body.get("data"), dict):
        raw = body["data"].get("sources")
    idj_raw = body.get("idj_sources")
    if idj_raw is None and isinstance(body.get("data"), dict):
        idj_raw = body["data"].get("idj_sources")
    idj_scripts = body.get("idj_scripts")
    if idj_scripts is None and isinstance(body.get("data"), dict):
        idj_scripts = body["data"].get("idj_scripts")
    if not isinstance(raw, list):
        return JSONResponse({"code": 400, "msg": "JSON 需含 sources 数组"},
                            status_code=400)
    added, skipped, noncms = 0, 0, 0
    idj_report = {"candidates": 0, "added": 0, "updated": 0, "added_names": []}
    if isinstance(idj_raw, list) and idj_raw:
        rows = [x for x in idj_raw if isinstance(x, dict)]
        # 先按导出包恢复脚本与 registry（带 site 元数据），再注册资源站行；
        # site/script_b64 不写进 config（脚本正文不进配置文件）。
        try:
            import idj as _idjmod
            await asyncio.to_thread(
                _idjmod.import_payload, rows, idj_scripts or {})
        except Exception:  # noqa: BLE001
            _log.debug("import-file: idj payload restore failed", exc_info=True)
        clean_rows = []
        for x in rows:
            y = dict(x)
            y.pop("site", None)
            y.pop("script_b64", None)
            clean_rows.append(y)
        idj_report = await asyncio.to_thread(
            config.import_idj_sources, clean_rows)
    for it in raw:
        if not isinstance(it, dict):
            continue
        api = str(it.get("api", "")).strip()
        name = str(it.get("name", "")).strip()
        if not api.startswith(("http://", "https://")):
            noncms += 1
            continue
        # 兼容 TVBox 形态：带 jar/csp/type!=0/1 的不当作纯 CMS
        if it.get("jar") or str(it.get("type", "")).strip() not in ("", "0", "1", 0, 1):
            noncms += 1
            continue
        ok, _info = await asyncio.to_thread(
            config.add_source, name, api,
            bool(it.get("enabled", True)),
            bool(it.get("standalone", False)))
        if ok:
            added += 1
            if it.get("loose_filter"):
                # fork 适配：上游的 config.save({sid: {...}}) 在本 fork 是
                # no-op（save 只认已有顶层键），改用 fork 已有的 set_loose_filter。
                try:
                    sid = config.make_custom_id(api)
                    await asyncio.to_thread(
                        config.set_loose_filter, sid, True)
                except Exception:
                    _log.debug("ext_source_import_file failed", exc_info=True)
                    pass
        else:
            skipped += 1
    # source_meta（顶层或 data 内）：源导入完再应用，校验口径与
    # admin_config 一致（只保留已知 id 等）；旧文件无 meta 跳过，
    # 只应用 meta 中实际出现的键，不清掉现有置顶/标签。
    meta_raw = body.get("source_meta")
    if meta_raw is None and isinstance(body.get("data"), dict):
        meta_raw = body["data"].get("source_meta")
    meta_counts = {"pinned": 0, "tags": 0, "tag_count": 0,
                   "user_order": 0, "priority": 0, "sort_mode": None}
    if isinstance(meta_raw, dict) and meta_raw:
        known = {str(x.get("id") or "") for x in config.all_sources()}
        patch: dict = {}
        if "pinned" in meta_raw:
            patch["source_pinned"] = clean_source_id_list(
                meta_raw.get("pinned"), known, limit=500)
            meta_counts["pinned"] = len(patch["source_pinned"])
        if "tags" in meta_raw:
            patch["source_tags"] = clean_source_tags(
                meta_raw.get("tags"), known)
            meta_counts["tags"] = len(patch["source_tags"])
            meta_counts["tag_count"] = sum(
                len(v) for v in patch["source_tags"].values())
        if "user_order" in meta_raw:
            patch["source_user_order"] = clean_source_id_list(
                meta_raw.get("user_order"), known, limit=500)
            meta_counts["user_order"] = len(patch["source_user_order"])
        if "sort_mode" in meta_raw:
            mode = str(meta_raw.get("sort_mode") or "auto").strip().lower()
            patch["source_sort_mode"] = \
                mode if mode in ("auto", "user") else "auto"
            meta_counts["sort_mode"] = patch["source_sort_mode"]
        if "priority" in meta_raw:
            prio: dict[str, int] = {}
            raw_prio = meta_raw.get("priority")
            if isinstance(raw_prio, dict):
                for sid, val in raw_prio.items():
                    sid_s = str(sid or "").strip()
                    if sid_s not in known:
                        continue
                    try:
                        prio[sid_s] = max(-100, min(100, int(val)))
                    except (TypeError, ValueError):
                        continue
            patch["source_priority"] = prio
            meta_counts["priority"] = len(prio)
        if patch:
            await config.save_async(patch)
    _agg_cache_clear()
    if added or idj_report.get("added") or idj_report.get("updated"):
        _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": {"added": added, "skipped": skipped,
                                            "ignored_noncms": noncms,
                                            "idj": idj_report,
                                            "meta": meta_counts,
                                            "source_meta": meta_counts}}


@router.post("/v/api/ext/source/update")
async def ext_source_update(request: Request):
    """编辑资源站名称 / 订阅(API)链接。自定义源可改链接（id 随地址哈希重建），
    内置源仅允许改名。改后清搜索缓存并刷新海量库路由。"""
    from app import _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    sid = str(body.get("id", ""))
    cur = next((s for s in config.all_sources() if s["id"] == sid), None)
    if not cur:
        return JSONResponse({"code": 404, "msg": "源不存在"}, status_code=404)
    name = body.get("name") if body.get("name") is not None else None
    api = body.get("api") if body.get("api") is not None else None
    try:
        ok, info = await asyncio.to_thread(
            config.update_source, sid, name=name, api=api)
    except Exception as exc:
        _log.debug("ext_source_update failed", exc_info=True)
        return JSONResponse({"code": 500, "msg": str(exc)}, status_code=500)
    if not ok:
        return JSONResponse({"code": 400, "msg": info}, status_code=400)
    _agg_cache_clear()
    _schedule_routes_refresh()
    return {"code": 0, "msg": "ok", "data": {"id": info}}


@router.post("/v/api/ext/source/import-tvbox")
async def ext_import_tvbox(request: Request):
    """导入 TVBox 配置中的 CMS 与远程 T4 源。

    入参：{url?} 或 {text?}，外加 standalone（可选）。对候选源做轻量探测，
    CMS 探测通过后导入；T4 只登记来源，不预运行插件。
    """
    from app import _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    import tvbox as tvboxmod
    body = await request.json()
    standalone = bool(body.get("standalone"))
    try:
        if body.get("url"):
            sites, _subs = await tvboxmod.load_remote(str(body["url"]).strip())
        elif body.get("text"):
            cfg = tvboxmod.parse_config_text(str(body["text"]))
            if not cfg:
                return JSONResponse({"code": 400, "msg": "无法解析配置（需为 JSON 或其 base64）"},
                                    status_code=400)
            sites = tvboxmod.extract_sites(cfg)
        else:
            return JSONResponse({"code": 400, "msg": "缺少 url 或 text"}, status_code=400)
    except Exception as exc:
        _log.debug("ext_import_tvbox failed", exc_info=True)
        return JSONResponse({"code": 502, "msg": f"获取配置失败：{type(exc).__name__}"},
                            status_code=502)

    candidates: list[dict] = []
    t4_candidates: list[dict] = []
    seen_api: set[str] = set()
    skipped: list[str] = []
    for s in sites:
        status, norm = tvboxmod.classify_site(s)
        if status == "add_t4":
            t4_candidates.append(norm)
            continue
        if not norm:
            nm = str(s.get("name") or s.get("key") or s.get("api") or "未命名")
            if nm not in skipped:
                skipped.append(nm[:20])
            continue
        key = norm["api"].rstrip("/").lower()
        if key in seen_api:
            continue
        seen_api.add(key)
        candidates.append(norm)

    existing = {s.get("api", "").rstrip("/").lower() for s in config.all_sources()}
    added_names, dup = [], 0
    # 并发探测，最多导入 40 个可用源，避免一次性拉爆
    sem = asyncio.Semaphore(8)

    async def check(c):
        async with sem:
            try:
                probe = await asyncio.wait_for(
                    providers.probe_source(c["api"], timeout=8.0), timeout=10)
            except Exception:
                _log.debug("check failed", exc_info=True)
                probe = {"ok": False}
            return c, probe

    checked = await asyncio.gather(*[check(c) for c in candidates[:60]])
    for c, probe in checked:
        key = c["api"].rstrip("/").lower()
        if key in existing:
            dup += 1
            continue
        if not probe.get("ok"):
            skipped.append(c["name"][:20])
            continue
        ok, info = await asyncio.to_thread(
            config.add_source, c["name"], c["api"], True, standalone)
        if ok:
            added_names.append(c["name"])
            existing.add(key)
        else:
            dup += 1
        if len(added_names) >= 40:
            break
    t4_report = await asyncio.to_thread(
        config.import_t4_sources, t4_candidates)
    if added_names or t4_report["added"]:
        _agg_cache_clear()
        if standalone:
            _schedule_routes_refresh()
        else:
            # 新源加入后也刷新一次聚合路由，便于海量库覆盖
            _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": {
        "scanned": len(sites),
        "candidates": len(candidates),
        "added": len(added_names) + t4_report["added"],
        "added_names": added_names + t4_report["added_names"],
        "t4": t4_report,
        "duplicate": dup,
        "skipped": len(skipped),
        "skipped_detail": skipped[:40],
    }}


@router.post("/v/api/ext/source/import-subscription")
async def ext_import_subscription(request: Request):
    """统一导入 TVBox / 影视仓 / OK影视 订阅（一个入口，自动分类、导入即可用）。

    入参：{url?} 或 {text?}，可选 standalone（CMS 源是否同时作独立媒体库）。

    一份订阅一次解析，按运行时分流：
      - 标准苹果CMS（type 0/1）：轻量探测通过后加入自定义源，立即可搜可播；
      - csp_*Guard 加固源：已移除，归入跳过并给出原因；
      - 其余爬虫 / 网盘 / 直播：跳过并给出原因。
    返回分类报告。
    """
    from app import _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    import tvbox as tvboxmod
    body = await request.json()
    standalone = bool(body.get("standalone"))

    try:
        if body.get("builtin"):
            # 内置推荐订阅（如一键导入饭太硬）：在 tvbox 内完成多镜像尝试与解密。
            _builtin = str(body["builtin"]).strip().lower()
            if _builtin == "fantaiying":
                raw_sites, _spider, _base, _used = await tvboxmod.load_fantaiying()
                _subs, _rules = 0, []
            elif _builtin in ("cat_lite", "catlite", "mao_lite"):
                # 内置轻量猫源：纯苹果CMS，无 jar/爬虫，零运行时，full/lite 通用。
                raw_sites, _spider, _base, _used = tvboxmod.load_cat_lite_sync()
                _subs, _rules = 0, []
            else:
                return JSONResponse({"code": 400, "msg": f"未知内置订阅：{_builtin}"},
                                    status_code=400)
        elif body.get("url"):
            raw_sites, _subs, _spider, _base, _rules = await tvboxmod.load_subscription_full(
                url=str(body["url"]).strip())
        elif body.get("text"):
            raw_sites, _subs, _spider, _base, _rules = await tvboxmod.load_subscription_full(
                text=str(body["text"]))
        else:
            return JSONResponse({"code": 400, "msg": "缺少 url 或 text"},
                                status_code=400)
    except Exception as exc:
        _log.debug("ext_import_subscription failed", exc_info=True)
        return JSONResponse({"code": 502,
                             "msg": f"获取/解析订阅失败：{type(exc).__name__}"},
                            status_code=502)

    # 合并订阅自带的 m3u8 去广告规则（TVBox/OK影视 Pro rules），去重持久化
    ad_rules_added = 0
    try:
        import adfilter as _adfilter
        ad_rules_added = await asyncio.to_thread(
            _adfilter.merge_subscription_rules, _rules or [])
    except Exception:
        _log.info("merge ad rules failed", exc_info=True)

    groups = tvboxmod.classify_subscription(raw_sites, _spider, _base)
    t4_report = await asyncio.to_thread(
        config.import_t4_sources, groups.get("t4", []))
    cms_cands = groups["cms"]
    drpy_items = groups.get("drpy", [])
    skipped = list(groups["skipped"])

    # ---------- 苹果 CMS：并发探测，通过即加入并启用 ----------
    existing = {s.get("api", "").rstrip("/").lower() for s in config.all_sources()}
    cms_added, cms_dup = [], 0
    cms_failed: list[str] = []
    sem = asyncio.Semaphore(8)

    async def _probe(c):
        async with sem:
            try:
                pr = await asyncio.wait_for(
                    providers.probe_source(c["api"], timeout=8.0), timeout=10)
            except Exception:
                _log.debug("_probe failed", exc_info=True)
                pr = {"ok": False}
            return c, pr

    checked = await asyncio.gather(*[_probe(c) for c in cms_cands[:80]])
    for c, pr in checked:
        key = c["api"].rstrip("/").lower()
        if key in existing:
            cms_dup += 1
            continue
        if not pr.get("ok"):
            cms_failed.append(c["name"][:20])
            continue
        ok, _info = await asyncio.to_thread(
            config.add_source, c["name"], c["api"], True, standalone)
        if ok:
            cms_added.append(c["name"])
            existing.add(key)
        else:
            cms_dup += 1
        if len(cms_added) >= 60:
            break
    for nm in cms_failed:
        tag = nm + "|探测不可达"
        if not any(x.get("name") == nm and x.get("reason") == "探测不可达"
                   for x in skipped):
            skipped.append({"name": nm, "reason": "探测不可达"})

    # ---------- 导入后复核：失效源自动删除 + 风险源删除 ----------
    # 1) 风险源（网盘类）：即便能跑也默认拖慢聚合、缺登录态即报错 —— 直接删。
    # 2) 本轮新增但探活已失效的源：从配置里删掉（不是禁用）。
    deleted: list[dict] = []
    try:
        from tvbox import _PAN_API as _RISK_RE  # 风险源特征（网盘类）
        import re as _re
        risky = [s for s in config.all_sources()
                 if _RISK_RE.search(str(s.get("api") or ""))]
        if risky:
            gone = await asyncio.to_thread(
                config.remove_sources,
                [s.get("api") or "" for s in risky])
            for s in risky:
                deleted.append({"name": s.get("name") or "", "api": s.get("api") or "",
                                "reason": "风险源（网盘类），已自动删除"})
            try:
                await asyncio.to_thread(config.load)
            except Exception:
                _log.debug("ext_import_subscription failed", exc_info=True)
    except Exception:
        _log.debug("ext_import_subscription failed", exc_info=True)
        pass

    # ---------- 远程 drpyS（CSP Jar 爬虫已移除） ----------
    drpy_report = None
    # >>> PRIVATE:DRPY
    if features.DRPY and drpy_items:
        import drpy as _drpym
        try:
            res = await asyncio.to_thread(_drpym.import_remote, drpy_items, "smart")
            drpy_report = {"added": res["added"], "updated": res["updated"],
                           "items": res["items"]}
        except Exception as exc:  # noqa: BLE001
            _log.debug("ext_import_subscription failed", exc_info=True)
            drpy_report = {"error": f"远程DRPY导入失败：{type(exc).__name__}"}
        try:
            await asyncio.to_thread(config.load)
        except Exception:
            _log.debug("ext_import_subscription failed", exc_info=True)
            pass
    elif drpy_items:
        drpy_report = {"skipped_build": True}
    # <<< PRIVATE:DRPY

    if cms_added or t4_report["added"] \
            or (drpy_report and drpy_report.get("added")):
        _agg_cache_clear()
        _schedule_routes_refresh()

    # 订阅登记（移植上游 beta.3，B8）：url 导入成功后记入刷新调度，失败保留旧源；
    # text/builtin 导入不登记（无稳定刷新地址）。
    # 注意：上游原文此处 `import subscriptions as _subs` 会把上文的子订阅计数
    # _subs 重绑定为模块，导致 "subscriptions" 字段无法序列化；fork 用独立别名。
    sub_url = str(body.get("url") or "").strip()
    if sub_url:
        import subscriptions as _subsmod
        _subsmod.register(sub_url, name=str(body.get("name") or ""),
                          refresh_days=body.get("refresh_days", 1))

    return {"code": 0, "msg": "", "data": {
        "scanned": len(raw_sites),
        "subscriptions": _subs,
        "t4": t4_report,
        "cms": {
            "candidates": len(cms_cands),
            "added": len(cms_added),
            "added_names": cms_added,
            "duplicate": cms_dup,
        },
        "drpy": drpy_report,
        "skipped": len(skipped),
        "skipped_detail": skipped[:60],
        "ad_rules_added": ad_rules_added,
        # 导入后自动清理掉的源（失效 / 风险源）
        "deleted": len(deleted),
        "deleted_detail": deleted[:60],
    }}


# —— 单脚本 URL 导入（第 6 项）：drpy 规则 .js / idj 整包·manifest·裸 .js ——
# 订阅导入已有（TVBox 订阅带 drpy、idj 订阅带插件），这里补「只有一个
# 脚本 URL」的直达入口。拉取走本文件的安全拉取器：仅 http(s)、禁凭证、
# 私网/回环/链路本地/保留地址拒绝（含 DNS 解析结果与每一跳重定向）、
# 8MB 流式上限、连接/读超时+总时限、TLS 校验、trust_env=False；
# 用户配了订阅代理时经代理拉取（代理端解析域名，本地只校验字面主机，
# 与 subfetch 口径一致）。DNS 校验与实际连接之间仍有重绑定窗口
# （与 idj._validate_download_url 同口径），不在此做 IP 钉连以免
# 破坏 TLS SNI/证书校验。
_SCRIPT_URL_MAX_BYTES = 8 * 1024 * 1024
_SCRIPT_URL_DEADLINE_S = 30.0
_SCRIPT_URL_MAX_REDIRECTS = 5
_FAKE_IP_NET = ipaddress.ip_network("198.18.0.0/15")


class _ScriptUrlRejected(ValueError):
    """URL 本身不合规（SSRF/协议/凭证）→ 400。"""


class _ScriptUrlFetchError(RuntimeError):
    """拉取失败（网络/HTTP/超限）→ 502。"""


def _script_url_resolve(host: str) -> list[str]:
    infos = socket.getaddrinfo(host, None, proto=socket.IPPROTO_TCP)
    return [str(info[4][0]) for info in infos if info[4]]


def _validate_script_url(url: str, *, resolve_dns: bool = True,
                         resolver=None) -> str:
    """校验脚本 URL，返回原样 URL；不合规抛 _ScriptUrlRejected。"""
    try:
        parts = urlsplit(str(url or "").strip())
    except ValueError:
        raise _ScriptUrlRejected("脚本 URL 无效") from None
    if parts.scheme not in ("http", "https"):
        raise _ScriptUrlRejected("脚本 URL 只支持 http(s)")
    if parts.username or parts.password:
        raise _ScriptUrlRejected("脚本 URL 不可携带凭证")
    host = (parts.hostname or "").strip().lower()
    if not host:
        raise _ScriptUrlRejected("脚本 URL 无主机名")
    if host == "localhost" or host.endswith(
            (".local", ".lan", ".internal", ".home.arpa")):
        raise _ScriptUrlRejected(f"脚本 URL 禁内网主机: {host}")
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        ip = None
    if ip is not None:
        if not ip.is_global:
            raise _ScriptUrlRejected(f"脚本 URL 禁私网地址: {host}")
        return str(url).strip()
    if resolve_dns:
        try:
            resolved = (resolver or _script_url_resolve)(host)
        except (OSError, UnicodeError) as exc:
            raise _ScriptUrlFetchError(
                f"脚本 URL 域名解析失败: {host}") from exc
        if not resolved:
            raise _ScriptUrlFetchError(f"脚本 URL 域名解析为空: {host}")
        for raw in resolved:
            try:
                rip = ipaddress.ip_address(raw)
            except ValueError:
                continue
            # 198.18/15 是 Clash fake-ip 应答段（连接进代理隧道），
            # 与 idj 下载校验同口径放行；其余非全局一律拒绝。
            if not rip.is_global and rip not in _FAKE_IP_NET:
                raise _ScriptUrlRejected(
                    f"脚本 URL 解析到私网地址: {host} -> {rip}")
    return str(url).strip()


def _fetch_script_url_once(url: str, *, proxy: str = "",
                           transport=None, resolver=None) -> tuple[bytes, str]:
    """单候选拉取（手动跟重定向、逐跳校验、流式限长）。"""
    deadline = time.monotonic() + _SCRIPT_URL_DEADLINE_S
    current = _validate_script_url(url, resolve_dns=not proxy,
                                   resolver=resolver)
    kw = {"timeout": httpx.Timeout(15.0, connect=5.0),
          "verify": True, "trust_env": False,
          "follow_redirects": False,
          "headers": {"User-Agent": "fnStream/1.4.0"}}
    if proxy:
        kw["proxy"] = proxy
    if transport is not None:
        kw["transport"] = transport
    try:
        with httpx.Client(**kw) as client:
            for _hop in range(_SCRIPT_URL_MAX_REDIRECTS + 1):
                with client.stream("GET", current) as resp:
                    if resp.status_code in (301, 302, 303, 307, 308):
                        loc = resp.headers.get("location") or ""
                        if not loc:
                            raise _ScriptUrlFetchError(
                                f"脚本 URL 重定向无 Location（HTTP "
                                f"{resp.status_code}）")
                        current = _validate_script_url(
                            urljoin(current, loc),
                            resolve_dns=not proxy, resolver=resolver)
                        continue
                    if resp.status_code >= 400:
                        raise _ScriptUrlFetchError(
                            f"脚本 URL 请求失败（HTTP {resp.status_code}）")
                    declared = resp.headers.get("content-length") or ""
                    if declared.isdigit() and int(declared) \
                            > _SCRIPT_URL_MAX_BYTES:
                        raise _ScriptUrlFetchError(
                            "脚本超过 8MB 上限")
                    chunks, total = [], 0
                    for chunk in resp.iter_bytes(65536):
                        total += len(chunk)
                        if total > _SCRIPT_URL_MAX_BYTES:
                            raise _ScriptUrlFetchError(
                                "脚本超过 8MB 上限")
                        if time.monotonic() > deadline:
                            raise _ScriptUrlFetchError(
                                "脚本拉取超时（30 秒）")
                        chunks.append(chunk)
                    blob = b"".join(chunks)
                    if not blob:
                        raise _ScriptUrlFetchError("脚本 URL 返回空内容")
                    return blob, current
            raise _ScriptUrlFetchError("脚本 URL 重定向次数过多")
    except (_ScriptUrlRejected, _ScriptUrlFetchError):
        raise
    except httpx.HTTPError as exc:
        raise _ScriptUrlFetchError(
            f"脚本拉取失败（{type(exc).__name__}）") from exc


def _fetch_script_url(url: str, *, transport=None,
                      resolver=None) -> tuple[bytes, str]:
    """安全拉取脚本；GitHub raw 直连失败时试国内镜像（逐个校验）。"""
    proxy = ""
    try:
        import subfetch as _sf
        proxy = _sf.subscription_proxy()
        candidates = _sf.github_mirror_candidates(str(url or "").strip())
    except (ImportError, AttributeError, TypeError, ValueError):
        _log.debug("script url mirror candidates failed", exc_info=True)
        candidates = [str(url or "").strip()]
    last = None
    for cand in candidates:
        try:
            return _fetch_script_url_once(
                cand, proxy=proxy, transport=transport, resolver=resolver)
        except _ScriptUrlRejected:
            raise  # SSRF 拒绝不靠镜像绕过
        except _ScriptUrlFetchError as exc:
            last = exc
            continue
    raise last or _ScriptUrlFetchError("脚本拉取失败")


def _script_url_name(url: str, given: str) -> str:
    name = str(given or "").strip()[:60]
    if name:
        return name
    stem = urlsplit(url).path.rpartition("/")[2]
    stem = re.sub(r"\.(js|json|idjplugin|txt)$", "", stem, flags=re.I)
    return (stem or "脚本源")[:60]


# >>> PRIVATE:DRPY
def _install_drpy_script(name: str, url: str, blob: bytes) -> dict:
    """drpy 单脚本落盘+登记：先把已安全拉取的字节写到 import_remote
    预期的脚本路径，再走 import_remote 登记（脚本就绪则不再下载，
    避免二次不安全拉取）。key 公式与 drpy.import_remote 同式。"""
    import drpy as _drpym
    key = "r" + hashlib.sha1(url.encode()).hexdigest()[:12]
    spath = _drpym._script_path(key)
    os.makedirs(os.path.dirname(spath), exist_ok=True)
    tmp = f"{spath}.tmp-{os.getpid()}"
    try:
        with open(tmp, "wb") as fh:
            fh.write(blob)
        os.chmod(tmp, 0o644)  # sidecar 以 nobody 读脚本
        os.replace(tmp, spath)
    except OSError:
        try:
            os.unlink(tmp)
        except OSError:
            _log.debug("drpy script tmp cleanup failed", exc_info=True)
        raise
    res = _drpym.import_remote(
        [{"name": name, "ext": url, "engine": ""}], "smart")
    item = (res.get("items") or [{}])[0]
    return {"kind": "drpy", "key": key, "name": item.get("name") or name,
            "enabled": bool(item.get("enabled")),
            "script_ready": bool(item.get("script_ready")),
            "added": res.get("added", 0), "updated": res.get("updated", 0)}
# <<< PRIVATE:DRPY


def _install_idj_script(name: str, url: str, blob: bytes,
                        final_url: str) -> dict:
    """idj 单脚本：整包 JSON / 裸 manifest（拉同目录 entry）/ 裸 .js
    （合成最小 manifest，permissions 为空=沙箱只禁私网/IP 直连）。"""
    import idj as _idjmod
    text = blob.decode("utf-8", "replace")
    origin = {"kind": "script_url", "url": url}
    stripped = text.lstrip()
    if stripped.startswith("{"):
        try:
            obj = json.loads(text)
        except ValueError:
            raise _ScriptUrlRejected(
                "脚本 URL 返回的 JSON 无法解析") from None
        if not isinstance(obj, dict):
            raise _ScriptUrlRejected("脚本 URL 返回的 JSON 顶层须为对象")
        if "plugins" in obj:
            raise _ScriptUrlRejected(
                "这是 idj 订阅（plugins 数组），请用上方订阅 URL 导入")
        if "sites" in obj:
            raise _ScriptUrlRejected(
                "这是 TVBox 配置（sites 数组），请用上方订阅 URL 导入")
        if "manifest" in obj and "files" in obj:
            items = _idjmod.import_bundle(text, name, origin=origin)
        elif "entry" in obj or "permissions" in obj or "id" in obj:
            entry = str(obj.get("entry") or "main.js")
            entry_blob, _ef = _fetch_script_url(urljoin(final_url, entry))
            entry_text = entry_blob.decode("utf-8", "replace")
            if entry_text.lstrip().startswith("{") \
                    and '"manifest"' in entry_text[:2000]:
                items = _idjmod.import_bundle(entry_text, name,
                                              origin=origin)
            else:
                bundle = json.dumps(
                    {"manifest": obj, "files": {entry: entry_text}},
                    ensure_ascii=False)
                items = _idjmod.import_bundle(bundle, name, origin=origin)
        else:
            raise _ScriptUrlRejected(
                "无法识别的 JSON：需为 .idjplugin 整包或插件 manifest")
    else:
        manifest = {
            "id": "url-" + hashlib.sha1(url.encode()).hexdigest()[:12],
            "name": name, "version": "", "entry": "main.js",
            "type": "video",
            "permissions": {"http": [], "media": []},
        }
        bundle = json.dumps(
            {"manifest": manifest, "files": {"main.js": text}},
            ensure_ascii=False)
        items = _idjmod.import_bundle(bundle, name, origin=origin)
    item = (items or [{}])[0]
    import config as _cfgmod
    sources = _cfgmod.config.import_idj_sources(_idjmod.remote_sources())
    return {"kind": "idj", "key": item.get("key") or "",
            "name": item.get("name") or name,
            "enabled": bool(item.get("enabled")),
            "change": item.get("change") or "",
            "integrity_verified": bool(item.get("integrity_verified")),
            "sources": sources}


def _detect_script_kind(blob: bytes) -> str:
    text = blob[:65536].decode("utf-8", "replace")
    if text.lstrip().startswith("{"):
        return "idj"
    if re.search(r"\bvar\s+rule\b|\brule\s*=\s*\{", text):
        return "drpy"
    if "export default" in text or "export {" in text:
        return "idj"
    return ""


def _import_script_url(kind: str, url: str, name: str) -> dict:
    """拉取+识别+落盘登记（同步，调用方 to_thread）。"""
    blob, final_url = _fetch_script_url(url)
    detected = _detect_script_kind(blob)
    kind = str(kind or "auto").strip().lower()
    if kind in ("", "auto"):
        kind = detected
        if not kind:
            raise _ScriptUrlRejected(
                "无法自动识别脚本类型，请选择 drpy 或 idj 后重试")
    if kind not in ("drpy", "idj"):
        raise _ScriptUrlRejected(f"未知脚本类型: {kind}")
    if kind == "drpy" and not features.DRPY:
        raise _ScriptUrlRejected("当前构建无 DRPY 运行时，无法导入")
    if kind == "idj" and not features.IDJ:
        raise _ScriptUrlRejected("当前构建无 idj 运行时，无法导入")
    disp = _script_url_name(final_url, name)
    if kind == "drpy":
        if blob.lstrip().startswith(b"{"):
            raise _ScriptUrlRejected(
                "drpy 脚本应为 JS 规则文件，URL 返回的是 JSON")
        out = _install_drpy_script(disp, url, blob)
    else:
        out = _install_idj_script(disp, url, blob, final_url)
    out.update({"url": url, "final_url": final_url,
                "bytes": len(blob), "detected": detected})
    return out


async def _probe_imported_script(result: dict) -> dict:
    """导入后测活（可选）：失败只报告不回滚导入。"""
    kind, key = result.get("kind"), result.get("key") or ""
    try:
        if kind == "idj":
            import idj as _idjmod
            data = await asyncio.to_thread(
                _idjmod.health_probe, [key], budget=30.0)
            row = (data.get("results") or [{}])[0]
            return {"ok": bool(row.get("ok")),
                    "count": int(row.get("count") or 0),
                    "ms": row.get("ms"),
                    "error": str(row.get("error") or "")}
        src = {"id": "drpy-sub-" + key, "name": result.get("name") or key,
               "api": f"drpy://sub/{key}.js", "drpy": True,
               "enabled": True}
        titles, _total = await providers.drpy_standalone_window(
            src, 0, 22, wait=15.0)
        return {"ok": bool(titles), "count": len(titles),
                "error": "" if titles else "home/category 无数据（0 条）"}
    except (OSError, RuntimeError, ValueError, TypeError,
            AttributeError, asyncio.TimeoutError) as exc:
        _log.debug("script url probe failed: %s %s", kind, key,
                   exc_info=True)
        return {"ok": False, "count": 0, "error": str(exc)[:160]}


@router.post("/v/api/ext/source/import-script-url")
async def ext_import_script_url(request: Request):
    """单脚本 URL 导入：{kind?:auto|drpy|idj, url, name?, probe?,
    ack_plugin_risk:true}。drpy 规则 .js、idj 整包/manifest/裸 .js
    均可；未确认权限声明返回 428（与 idj/guoapp 导入同门）。"""
    from app import _agg_cache_clear, _schedule_routes_refresh
    body = await request.json() or {}
    gate = _plugin_ack_gate(body)
    if gate is not None:
        return gate
    url = str(body.get("url") or "").strip()
    if not url:
        return JSONResponse({"code": 400, "msg": "缺少脚本 URL"},
                            status_code=400)
    try:
        result = await asyncio.to_thread(
            _import_script_url, str(body.get("kind") or "auto"), url,
            str(body.get("name") or ""))
    except _ScriptUrlRejected as exc:
        return JSONResponse({"code": 400, "msg": str(exc)},
                            status_code=400)
    except _ScriptUrlFetchError as exc:
        return JSONResponse({"code": 502, "msg": str(exc)},
                            status_code=502)
    except (OSError, RuntimeError, ValueError, KeyError,
            TypeError, AttributeError) as exc:
        _log.debug("ext_import_script_url failed", exc_info=True)
        return JSONResponse(
            {"code": 502, "msg": f"脚本导入失败：{type(exc).__name__}: {exc}"},
            status_code=502)
    if body.get("probe") is True:
        result["probe"] = await _probe_imported_script(result)
    _agg_cache_clear()
    _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": result}


@router.get("/v/api/ext/subscriptions")
async def ext_subscriptions_list():
    """已登记订阅列表（刷新周期/失败计数/最后错误）。移植上游 beta.3（B8）。"""
    import subscriptions as _subs
    return {"code": 0, "msg": "", "data": _subs.list_subscriptions()}


@router.post("/v/api/ext/subscriptions/refresh-days")
async def ext_subscriptions_refresh_days(request: Request):
    """设置某订阅的刷新周期（天；0=纯手动）。移植上游 beta.3（B8）。"""
    import subscriptions as _subs
    body = await request.json()
    url = str(body.get("url") or "").strip()
    if not url:
        return JSONResponse({"code": 400, "msg": "缺少 url", "data": None},
                            status_code=400)
    return {"code": 0, "msg": "", "data": await asyncio.to_thread(
        _subs.set_refresh_days, url, body.get("refresh_days", 0))}


@router.post("/v/api/ext/subscriptions/refresh")
async def ext_subscriptions_refresh_now():
    """手动触发一次到期的订阅刷新（与后台调度共用同一导入路径；
    手动成功会清除失败暂停状态）。移植上游 beta.3（B8）。"""
    import subscriptions as _subs

    async def _refresh(url: str):
        class _Req:
            async def json(self):
                return {"url": url}
        resp = await ext_import_subscription(_Req())
        # fork 的 ext_import_subscription 成功返回 dict，失败返回 JSONResponse
        code = resp.get("code") if isinstance(resp, dict) else 502
        if code != 0:
            msg = resp.get("msg") if isinstance(resp, dict) else ""
            raise RuntimeError(msg or "订阅刷新失败")
    return {"code": 0, "msg": "", "data": await _subs.refresh_due(_refresh)}


@router.get("/v/api/ext/adfilter/status")
async def ext_adfilter_status():
    """m3u8 去广告状态：总开关 + 动态检测 + 已合并的订阅规则组数/域名数。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    import adfilter as _adf
    st = _adf.stats()
    st["dynamic"] = _adf._dynamic_enabled()
    _ur, _ue = _adf.user_rules()
    st["user_rules"] = [r["raw"] for r in _ur]
    st["user_rule_errors"] = _ue
    st["vendor_rules"] = [{"name": r["name"], "desc": r["desc"]}
                          for r in _adf.VENDOR_AD_RULES]
    st["sps"] = _adf.sps_enabled()
    # 附带各规则组的名称/域名，便于管理页展示。必须给生效规则
    # （内置+本地订阅合并）：此前只给本地 _load_rules()，没导入过
    # 订阅规则时管理页显示「尚无规则」，用户以为去广告规则没了，
    # 实际内置 18 组仍在生效（修 bug「去广告规则入口消失」）。
    _local_sigs = {(tuple(sorted(g.get("hosts") or [])),
                    tuple(g.get("regex") or []))
                   for g in _adf._load_rules()}
    st["groups"] = [{"name": g.get("name", ""),
                     "hosts": g.get("hosts", []),
                     "regex": len(g.get("regex", [])),
                     "source": ("订阅" if (tuple(sorted(g.get("hosts") or [])),
                                           tuple(g.get("regex") or []))
                                in _local_sigs else "内置")}
                    for g in _adf.effective_rules()]
    return {"code": 0, "msg": "", "data": st}


@router.post("/v/api/ext/adfilter/toggle")
async def ext_adfilter_toggle(request: Request):
    """开关 m3u8 去广告。body: {"enabled":bool} / {"dynamic":bool} / {"sps":bool}"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    import adfilter as _adf
    body = await request.json()
    if "dynamic" in body:
        await config.save_async(
            {"ad_filter_dynamic": bool(body.get("dynamic"))})
    if "sps" in body:
        await config.save_async({"ad_filter_sps": bool(body.get("sps"))})
        if not bool(body.get("sps")):
            _adf.reset_sps_cache()
    if "enabled" in body:
        await asyncio.to_thread(
            _adf.set_enabled, bool(body.get("enabled")))
    return {"code": 0, "msg": "",
            "data": {"enabled": _adf.enabled(),
                     "dynamic": _adf._dynamic_enabled(),
                     "sps": _adf.sps_enabled()}}


@router.post("/v/api/ext/adfilter/rules")
async def ext_adfilter_replace_rules(request: Request):
    """整体替换去广告规则（高级）。body: {"rules":[{name,hosts[],regex[]}]}"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    import adfilter as _adf
    body = await request.json()
    n = await asyncio.to_thread(
        _adf.replace_rules, body.get("rules") or [])
    return {"code": 0, "msg": "", "data": {"groups": n}}


@router.post("/v/api/ext/adfilter/user-rules")
async def ext_adfilter_user_rules(request: Request):
    """保存用户自定义去广告规则。body: {"rules":["domain:..", ...]} 或 {"text":"一行一条"}"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    import adfilter as _adf
    body = await request.json()
    raw = body.get("rules")
    if raw is None:
        raw = str(body.get("text") or "").splitlines()
    saved, errors = await asyncio.to_thread(
        _adf.save_user_rules, raw if isinstance(raw, list) else [])
    return {"code": 0, "msg": "", "data": {"user_rules": saved, "errors": errors}}
