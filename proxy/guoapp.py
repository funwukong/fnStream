#!/usr/bin/env python3
"""guoapp 模块订阅式安装（完整版特性，与 idj 同属 PRIVATE:IDJ）。

与 idj 的区别：订阅只拉**目录**（模块清单），不自动全装；用户在管理台
勾选想要的模块才下载安装，未装模块不运行。已装模块每 24 小时自动检测
更新（拉目录比对版本/sha256，有新版自动更新，失败保留旧版），未装模块
不自动装。

运行形态：模块脚本与 idj 插件同存 state/idj/sub/、同注册进 config.sources
（kind="idj"、engine="guoapp"），sidecar 按 site.engine 分流到
guoapp_host.mjs（同步 host 垫片 + 契约映射），搜索/独立库/详情/播放链
全部复用 idj 现有路径，不新增源类型。

直播频道 zhibo 特殊接入：勾选安装后同步登记为飞流直播库托管订阅
（channels.json + 独立 epg.json 配对、多镜像、EPG 过期跳过、15 分钟
刷新，类别勾选/UA/直连代理等直播机制同样生效）；停用同步停用、
删除同步移除。未安装时直播库无此源，不内置频道。

订阅格式（两种）：
  1. guoapp 索引：{modules:[{id,name,version,repo,tag,path,sha256:{...}}]}
     （如 zhao-zg/index 的 index.json，文件经 raw.githubusercontent 拉取
     并校验 sha256）；
  2. 通用清单：{name, modules:[{id,name,version,manifest:<url|相对>}]}
     manifest 同目录取 main.js（或 entry 字段指定）。
"""
from __future__ import annotations

import hashlib
import json
import os
import threading
import time
from pathlib import Path

import httpx

import idj as _idj
import zhibo as _zhibo_live

from fnlog import get_logger as _get_logger

_log = _get_logger("guoapp")

DEFAULT_SUBSCRIPTION = (
    "https://raw.githubusercontent.com/zhao-zg/index/main/index.json")
UPDATE_INTERVAL_S = 24 * 3600  # 自动检测更新间隔（池田 2026-12-16 定规）

# zhibo 直播模块 -> 飞流直播库托管订阅。频道/节目单地址与模块
# main.js 内置镜像一致（main 分支滚动更新，不随模块 tag 冻结）；
# 只有用户勾选安装 zhibo 后才登记，未装不拉、不显示。
LIVE_MODULE_ID = "zhibo"
LIVE_SUB_ID = "guoapp_zhibo"
LIVE_CHANNEL_URLS = (
    "https://raw.githubusercontent.com/zhao-zg/zhibo/main/channels.json",
    "https://fastly.jsdelivr.net/gh/zhao-zg/zhibo@main/channels.json",
    "https://cdn.jsdelivr.net/gh/zhao-zg/zhibo@main/channels.json",
)
LIVE_EPG_URLS = (
    "https://raw.githubusercontent.com/zhao-zg/zhibo/main/epg.json",
    "https://cdn.jsdelivr.net/gh/zhao-zg/zhibo@main/epg.json",
    "https://fastly.jsdelivr.net/gh/zhao-zg/zhibo@main/epg.json",
    "https://testingcf.jsdelivr.net/gh/zhao-zg/zhibo@main/epg.json",
)
LIVE_REFRESH_MINUTES = 15

_STATE_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "state", "guoapp")
_LOCK = threading.RLock()

# 已实测模块（本机桥接验证：home/search/detail/play 链路）；其余如实标未实测。
_VERIFIED = {
    "crdj91": "已实测：目录/搜索/详情/播放通",
    "heitao": "已实测：目录/搜索/详情通；播放被源站会员拦截（待真机验）",
    "zhibo": "已实测：安装/目录/详情/多线路播放通；接入飞流直播库带节目单",
    "duanju51": "已实测：目录/详情/播放通",
    "duanju57": "已实测：目录通",
    "guoguo": "已实测：目录通",
    "hgdju": "已实测：目录/详情/播放通",
    "huangdou": "已实测：目录通（首连较慢）",
    "huanghuo": "已实测：目录通",
    "huangju": "已实测：目录/搜索通",
    "huangguoai": "已实测：目录通",
    "idj-ffv1": "已实测：目录通",
    "nyku": "已实测：目录通",
    "huangguo-video": "已实测：源站 403 拦截（本机出口），待真机验",
}


def _catalog_path() -> str:
    return os.path.join(_STATE_DIR, "catalog.json")


def _read_catalog() -> dict:
    try:
        data = json.loads(Path(_catalog_path()).read_text(encoding="utf-8"))
        if isinstance(data, dict) and isinstance(data.get("subs"), dict):
            return data
    except (OSError, ValueError):
        _log.debug("guoapp catalog read failed", exc_info=True)
    return {"subs": {}}


def _write_catalog(data: dict) -> None:
    Path(_STATE_DIR).mkdir(parents=True, exist_ok=True)
    tmp = Path(_catalog_path()).with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1),
                   encoding="utf-8")
    tmp.replace(Path(_catalog_path()))


def _entry_urls(entry: dict, sub_url: str) -> tuple[str, str]:
    """目录条目 → (manifest_url, main_js_url)。"""
    repo = str(entry.get("repo") or "").strip()
    tag = str(entry.get("tag") or "main").strip()
    # path 缺失 = 模块文件在仓库根目录（如 zhibo 及 mnyyds 单仓模块，
    # 索引里 11 个无 path 条目实测均为根目录布局）；此前默认拼 id 子
    # 目录，manifest 下载必 404，表现为「安装失败 404」。
    path = str(entry.get("path") or "").strip().strip("/")
    if repo:
        base = f"https://raw.githubusercontent.com/{repo}/{tag}"
        if path:
            base += "/" + path
        return base + "/manifest.json", base + "/main.js"
    murl = str(entry.get("manifest") or "").strip()
    if murl.startswith(("http://", "https://")):
        base = murl.rpartition("/")[0]
    elif murl and sub_url:
        base = sub_url.rpartition("/")[0] + "/" + murl.rpartition("/")[0].strip("/")
        murl = base + "/" + murl.rpartition("/")[2]
    else:
        return "", ""
    entry_name = str(entry.get("entry") or "main.js").strip() or "main.js"
    return murl, base + "/" + entry_name


def _normalize_entry(raw: dict, sub_url: str) -> dict | None:
    mid = str(raw.get("id") or "").strip()
    if not mid:
        return None
    murl, eurl = _entry_urls(raw, sub_url)
    if not murl or not eurl:
        return None
    sha = raw.get("sha256") if isinstance(raw.get("sha256"), dict) else {}
    return {
        "id": mid,
        "name": str(raw.get("name") or mid),
        "version": str(raw.get("version") or ""),
        "description": str(raw.get("description") or "")[:300],
        "adult": bool(raw.get("adult", False)),
        # 订阅条目自带 type/shortDrama 保留作安装回退（此前丢弃，
        # manifest 不写 shortDrama 时 type 恒 video，ai_adult 不入选）。
        "type": str(raw.get("type") or raw.get("kind") or "").strip(),
        "shortDrama": bool(raw.get("shortDrama")
                           or raw.get("short_drama")),
        "api": raw.get("api"),
        "manifest_url": murl,
        "entry_url": eurl,
        "sha256": {str(k): str(v) for k, v in sha.items()},
        "sub_url": sub_url,
        "compat": _VERIFIED.get(mid, "未实测"),
    }


def _download_bytes(url: str, what: str) -> bytes:
    """下载并把 httpx 网络异常转成可读 ValueError。

    httpx.HTTPError 不是 OSError/ValueError，此前直接逃逸出 install()，
    管理端点变 500、前端只看到一串 JSON 解析错误，表现为「勾选了却
    没安装」且无明确原因。统一在这里转成带地址的中文错误。
    """
    try:
        return _idj._download_bytes(url, timeout=30.0)
    except httpx.HTTPStatusError as exc:
        raise ValueError(
            f"{what}下载失败 HTTP {exc.response.status_code}: {url}") from exc
    except httpx.HTTPError as exc:
        raise ValueError(
            f"{what}下载失败（网络不通/超时）: {url}（{exc}）") from exc


def fetch_subscription(url: str) -> dict:
    """拉订阅目录并落盘（只更新目录，不安装任何模块）。"""
    url = str(url or "").strip() or DEFAULT_SUBSCRIPTION
    body = _download_bytes(url, "订阅目录").decode("utf-8", "replace")
    obj = _idj._loads_json(body, "guoapp 订阅")
    if not isinstance(obj, dict) or not isinstance(obj.get("modules"), list):
        raise ValueError("订阅缺少 modules 数组（不是 guoapp 模块清单）")
    modules = [e for e in (_normalize_entry(m, url)
                           for m in obj["modules"] if isinstance(m, dict)) if e]
    with _LOCK:
        cat = _read_catalog()
        prev = cat["subs"].get(url) or {}
        cat["subs"][url] = {
            "url": url,
            "name": str(obj.get("name") or prev.get("name") or "guoapp 模块"),
            "modules": modules,
            "last_check": int(time.time()),
            "last_result": prev.get("last_result") or "",
            "error": "",
        }
        _write_catalog(cat)
    return {"url": url, "count": len(modules)}


def _catalog_modules(cat: dict) -> list[dict]:
    """全部订阅目录合并（同 id 先到先得，顺序按订阅记录）。"""
    out, seen = [], set()
    for sub in cat["subs"].values():
        for m in sub.get("modules") or []:
            if m.get("id") in seen:
                continue
            seen.add(m.get("id"))
            out.append(m)
    return out


def _installed() -> dict[str, dict]:
    """已装 guoapp 模块：module_id -> {key, version, enabled, standalone...}"""
    reg = _idj._read_registry()
    cfg_rows = _idj._config_idj_rows()
    out = {}
    for key, r in reg.items():
        site = r.get("site") or {}
        if str(site.get("engine") or "") != "guoapp":
            continue
        mid = str(site.get("guoapp_module_id") or "")
        if not mid:
            continue
        row = cfg_rows.get("idj-" + key) or {}
        out[mid] = {
            "key": key,
            "name": r.get("name") or mid,
            "version": str(site.get("version") or ""),
            "enabled": bool(row.get("enabled", r.get("enabled"))),
            "config_present": bool(row),
            "standalone": bool(row.get("standalone")),
            # 内容判定：manifest 显式 adult 为准（显式 false 不被
            # 目录/旧 site 标记误标 18+），无显式标记才看 site。
            "adult": (bool((site.get("guoapp_manifest") or {}).get("adult"))
                      if isinstance(site.get("guoapp_manifest"), dict)
                      and "adult" in site["guoapp_manifest"]
                      else bool(site.get("adult"))),
            "sub_url": str(site.get("guoapp_sub") or ""),
            "sha256_main": str(site.get("guoapp_sha256_main") or ""),
            "last_update": str(site.get("guoapp_last_update") or ""),
        }
    return out



def sync_live_source(*, refresh: bool = False) -> dict:
    """把 zhibo 模块安装状态同步到飞流直播库托管订阅。

    已装且 config 源行存在：登记/更新托管订阅（启用位随模块）；
    未装或源行已被删：移除托管订阅及落盘频道/EPG。refresh=True
    时登记后立即拉一次 channels+epg（安装时用，失败只记录不
    影响模块安装结果）。存量已装 zhibo 靠 status()/直播库打开时
    调用本函数自动补登记，不用重装。
    """
    try:
        inst = _installed().get(LIVE_MODULE_ID)
        if not inst or not inst.get("config_present"):
            removed = _zhibo_live.remove_managed_subscription(LIVE_SUB_ID)
            return {"installed": False, "enabled": False,
                    "registered": False, "removed": bool(removed),
                    "channels": 0, "epg_channels": 0, "error": ""}
        _zhibo_live.upsert_managed_subscription(
            sub_id=LIVE_SUB_ID,
            name="直播频道（guoapp zhibo）",
            url=LIVE_CHANNEL_URLS[0],
            mirror_urls=list(LIVE_CHANNEL_URLS[1:]),
            epg_urls=list(LIVE_EPG_URLS),
            origin="guoapp", module_id=LIVE_MODULE_ID,
            enabled_flag=bool(inst.get("enabled")),
            refresh_minutes=LIVE_REFRESH_MINUTES)
        error = ""
        if refresh and inst.get("enabled"):
            _zhibo_live.refresh_subscriptions(only_id=LIVE_SUB_ID)
        row = next((x for x in _zhibo_live.subscription_status()
                    if x["id"] == LIVE_SUB_ID), {})
        if row.get("last_ok") is False:
            error = str(row.get("last_error") or "")
        return {"installed": True, "enabled": bool(inst.get("enabled")),
                "registered": True, "removed": False,
                "channels": int(row.get("channels") or 0),
                "epg_channels": int(row.get("epg_channels") or 0),
                "error": error}
    except (ImportError, OSError, ValueError, RuntimeError,
            TypeError, KeyError) as exc:
        _log.warning("guoapp zhibo live sync failed err=%s", exc)
        return {"installed": False, "enabled": False,
                "registered": False, "removed": False,
                "channels": 0, "epg_channels": 0,
                "error": str(exc)[:200]}


def _catalog_health_path() -> str:
    return os.path.join(_STATE_DIR, "catalog_health.json")


def catalog_health() -> dict:
    """未安装模块检测结果（manifest 可达/延时/失败原因），落盘重启不丢。"""
    try:
        data = json.loads(Path(_catalog_health_path()).read_text(
            encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        _log.debug("guoapp catalog health read failed", exc_info=True)
        return {}


def _save_catalog_health(rows: dict) -> None:
    if not rows:
        return
    with _LOCK:
        data = catalog_health()
        data.update(rows)
        Path(_STATE_DIR).mkdir(parents=True, exist_ok=True)
        tmp = Path(_catalog_health_path()).with_suffix(".tmp")
        tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1),
                       encoding="utf-8")
        tmp.replace(Path(_catalog_health_path()))


def _probe_catalog_entry(entry: dict, timeout: float = 8.0) -> dict:
    """未安装模块检测：拉 manifest 并解析（不安装、不运行模块代码）。

    延时=manifest 拉取耗时；失败原因归类超时/403/解析失败/其它。
    这只证明模块文件可达，不证明装上后 home 能出数据，管理台
    文案如实标注「未装·文件可达」。
    """
    t0 = time.monotonic()
    base = {"id": entry["id"], "key": "", "name": entry["name"],
            "installed": False, "enabled": False, "standalone": False}
    try:
        raw = _idj._download_bytes(entry["manifest_url"], timeout=timeout)
        manifest = _idj._loads_json(raw.decode("utf-8", "replace"),
                                    "guoapp manifest")
        if not isinstance(manifest, dict):
            raise ValueError("manifest 不是合法 JSON 对象")
        return {**base, "ok": True,
                "ms": int((time.monotonic() - t0) * 1000),
                "count": 0, "error": "", "reason": "",
                "transient": False}
    except (ValueError, OSError, RuntimeError, httpx.HTTPError) as exc:
        _log.debug("guoapp catalog probe failed: %s", entry["id"],
                   exc_info=True)
        err = str(exc)[:200]
        return {**base, "ok": False,
                "ms": int((time.monotonic() - t0) * 1000),
                "count": 0, "error": err,
                "reason": _idj.failure_reason(err),
                "transient": _idj._is_transient_sidecar_error(exc)}


def catalog_probe(module_ids: list[str] | None = None, *,
                  timeout: float = 8.0, progress=None) -> dict:
    """检测未安装 guoapp 模块（8 路并发拉 manifest，不安装不运行）。"""
    from concurrent.futures import ThreadPoolExecutor, as_completed
    cat = _read_catalog()
    installed = _installed()
    entries = [m for m in _catalog_modules(cat)
               if m["id"] not in installed
               and (not module_ids or m["id"] in set(module_ids))]
    if not entries:
        return {"results": [], "skipped": [], "skipped_details": [],
                "ok_count": 0, "fail_count": 0}
    outcomes: dict[int, dict] = {}
    done = 0
    with ThreadPoolExecutor(max_workers=min(8, len(entries)),
                            thread_name_prefix="guo-catalog-probe") as ex:
        futs = {ex.submit(_probe_catalog_entry, e, timeout): i
                for i, e in enumerate(entries)}
        for fut in as_completed(futs):
            outcomes[futs[fut]] = fut.result()
            done += 1
            if progress:
                progress(done, len(entries))
    results = [outcomes[i] for i in range(len(entries))]
    _save_catalog_health({
        r["id"]: {"ok": r["ok"], "ms": r["ms"], "at": int(time.time()),
                  "error": r["error"], "reason": r["reason"],
                  "method": "manifest", "installed": False}
        for r in results})
    return {"results": results, "skipped": [], "skipped_details": [],
            "ok_count": sum(1 for r in results if r["ok"]),
            "fail_count": sum(1 for r in results if not r["ok"])}


def status() -> dict:
    live_source = sync_live_source()
    cat = _read_catalog()
    installed = _installed()
    # 健康结果与 idj 共用同一份 health.json（guoapp 模块同在 idj
    # registry，idj「健康探测」本来就覆盖它们）；这里带出来供
    # guoapp 卡片直接显示，不用去 idj 列表里找。
    health = _idj.health_snapshot()
    cat_health = catalog_health()
    for inst in installed.values():
        inst["health"] = health.get(inst["key"]) or None
    modules = []
    for m in _catalog_modules(cat):
        inst = installed.get(m["id"])
        row = dict(m)
        row["installed"] = bool(inst)
        if inst:
            # 已装模块 adult 按内容（manifest）判定，不用目录标注，
            # 非成人模块不在管理台/独立库带 18+ 标记。
            row["adult"] = bool(inst.get("adult"))
        row["installed_version"] = inst["version"] if inst else ""
        row["enabled"] = bool(inst and inst["enabled"])
        row["standalone"] = bool(inst and inst.get("standalone"))
        row["key"] = inst["key"] if inst else ""
        row["health"] = inst["health"] if inst else (
            cat_health.get(m["id"]) or None)
        row["update_available"] = bool(inst) and _is_newer(m, inst)
        row["live_library"] = bool(
            m["id"] == LIVE_MODULE_ID and live_source.get("registered"))
        # 来源与更新状态（修 bug「idj来源与更新状态无法识别」）：
        # 来源订阅按目录条目 sub_url 对应订阅记录；更新状态与现有
        # 24 小时检测同口径——目录是检测/拉取时落盘的快照，有更新
        # 按 _is_newer（sha/版本），已是最新只在检测过且无错误时标，
        # 检测失败/从未检测如实标未知/未检测，不编造。
        sub = (cat.get("subs") or {}).get(m.get("sub_url") or "") or {}
        row["source_kind"] = "guoapp"
        row["source_name"] = str(sub.get("name") or "")
        row["source_url"] = str(m.get("sub_url") or "")
        row["catalog_version"] = str(m.get("version") or "")
        row["update_checked_at"] = int(sub.get("last_check") or 0)
        if not inst:
            row["update_state"] = "not_installed"
        elif row["update_available"]:
            row["update_state"] = "available"
        elif sub.get("error"):
            row["update_state"] = "check_failed"
        elif row["update_checked_at"]:
            row["update_state"] = "current"
        else:
            row["update_state"] = "unchecked"
        modules.append(row)
    _state_by_id = {r["id"]: r for r in modules}
    for mid, inst in installed.items():
        row = _state_by_id.get(mid)
        inst["source_kind"] = "guoapp"
        inst["source_url"] = str(inst.get("sub_url") or "")
        inst["source_name"] = str((row or {}).get("source_name") or "")
        # 已装但目录里没有（订阅已删/目录未拉）：更新状态未知。
        inst["update_state"] = (row or {}).get("update_state") or "unknown"
        inst["update_checked_at"] = int(
            (row or {}).get("update_checked_at") or 0)
        inst["catalog_version"] = str(
            (row or {}).get("catalog_version") or "")
    subs = []
    for sub_url, sub in cat["subs"].items():
        subs.append({
            # 订阅记录落盘时 url 只在 dict key 里，旧版 status 回
            # None 导致前端无法按线路对应来源，这里兜底回填。
            "url": sub.get("url") or sub_url, "name": sub.get("name"),
            "count": len(sub.get("modules") or []),
            "last_check": sub.get("last_check") or 0,
            "last_result": sub.get("last_result") or "",
            "error": sub.get("error") or "",
        })
    return {
        "subscriptions": subs,
        "modules": modules,
        "installed": [dict(v, id=k) for k, v in installed.items()],
        "default_subscription": DEFAULT_SUBSCRIPTION,
        "update_interval_hours": UPDATE_INTERVAL_S // 3600,
        "live_source": live_source,
    }


def _is_newer(entry: dict, inst: dict) -> bool:
    sha = (entry.get("sha256") or {}).get("main.js") or ""
    if sha and inst.get("sha256_main"):
        return sha != inst["sha256_main"]
    return bool(entry.get("version")) and entry["version"] != inst.get("version")


def _alt_layout_urls(entry: dict) -> tuple[str, str] | None:
    """另一种目录布局的 (manifest, main.js)：根目录 <-> <id> 子目录。

    旧版目录里无 path 模块的 URL 已拼错成子目录并落盘，用户不刷新
    订阅直接勾选仍会 404；安装时 404 自动换布局重试一次自愈。
    """
    murl, eurl = entry["manifest_url"], entry["entry_url"]
    seg = "/" + str(entry["id"]) + "/"
    if seg in murl:
        # 替换最后一段：仓库名可能与模块 id 相同（zhao-zg/zhibo/.../zhibo/）
        def _strip(u: str) -> str:
            i = u.rfind(seg)
            return u[:i] + "/" + u[i + len(seg):] if i >= 0 else u
        return _strip(murl), _strip(eurl)
    if murl.endswith("/manifest.json") and eurl.endswith("/main.js"):
        return (murl[:-len("manifest.json")] + str(entry["id"])
                + "/manifest.json",
                eurl[:-len("main.js")] + str(entry["id"]) + "/main.js")
    return None


def _install_entry(entry: dict) -> dict:
    """下载并安装单个模块（勾选安装/自动更新共用）。失败抛错，旧版不动。"""
    try:
        mbytes = _download_bytes(entry["manifest_url"],
                                 f"{entry['id']} manifest")
        sbytes = _download_bytes(entry["entry_url"],
                                 f"{entry['id']} main.js")
    except ValueError as exc:
        alt = _alt_layout_urls(entry) if "404" in str(exc) else None
        if not alt:
            raise
        _log.info("guoapp %s 下载 404，换目录布局重试: %s",
                  entry["id"], alt[0])
        mbytes = _download_bytes(alt[0], f"{entry['id']} manifest")
        sbytes = _download_bytes(alt[1], f"{entry['id']} main.js")
    sha = entry.get("sha256") or {}
    # sha256 按原始字节校验：先 decode(replace) 再 encode 会改掉非法
    # UTF-8 字节，校验必挂且误报「校验不一致」。
    for fname, data in (("manifest.json", mbytes), ("main.js", sbytes)):
        want = sha.get(fname)
        if want and hashlib.sha256(data).hexdigest() != want:
            raise ValueError(f"{entry['id']} {fname} sha256 校验不一致")
    mtext = mbytes.decode("utf-8", "replace")
    source = sbytes.decode("utf-8", "replace")
    manifest = _idj._loads_json(mtext, "guoapp manifest")
    if not isinstance(manifest, dict):
        raise ValueError(f"{entry['id']} manifest 不是合法 JSON")
    hosts = []
    for k in ("hosts", "hostSuffixes", "aliases"):
        if isinstance(manifest.get(k), list):
            hosts.extend(str(x) for x in manifest[k])
    # type/adult：manifest 为主、订阅条目回退（与 idj 同口径，
    # 见 idj._resolve_type_adult）；旧目录缓存条目可能没有
    # type/shortDrama 键，用 .get 兜底。
    _entry_type = str(entry.get("type") or "").strip()
    if entry.get("shortDrama") and _entry_type in ("", "video"):
        _entry_type = "shortdrama"
    _typ, _adult = _idj._resolve_type_adult(
        manifest, _entry_type, bool(entry.get("adult")))
    adapted = {
        "id": "guoapp:" + entry["id"],
        "name": str(manifest.get("name") or entry["name"]),
        "version": str(manifest.get("version") or entry["version"]),
        "adult": _adult,
        "type": _typ,
        "entry": "main.js",
        "permissions": {"http": hosts},
    }
    if "adult" in manifest:
        adapted["adult"] = bool(manifest.get("adult"))
    _sub_name = str((_read_catalog().get("subs") or {}).get(
        entry["sub_url"], {}).get("name") or "")
    with _LOCK:
        reg = _idj._read_registry()
        item = _idj._install(
            entry["name"], adapted, source, reg,
            engine="guoapp", default_enabled=True,
            origin={"kind": "guoapp", "name": _sub_name,
                    "url": entry["sub_url"],
                    "manifest_url": entry.get("manifest_url") or ""},
            extra_site={
                "guoapp_manifest": manifest,
                "guoapp_module_id": entry["id"],
                "guoapp_sub": entry["sub_url"],
                "guoapp_sha256_main": sha.get("main.js") or hashlib.sha256(
                    sbytes).hexdigest(),
                "guoapp_last_update": time.strftime("%Y-%m-%d %H:%M:%S"),
            })
        _idj._write_registry(reg)
        _idj._prune_orphan_scripts(reg)
    return item


def install(module_ids: list[str]) -> dict:
    """勾选安装：只装指定模块，未勾选的不装不运行。"""
    cat = _read_catalog()
    by_id = {m["id"]: m for m in _catalog_modules(cat)}
    done, errors = [], []
    for mid in module_ids:
        entry = by_id.get(str(mid))
        if not entry:
            errors.append({"id": str(mid), "error": "目录里没有这个模块，先刷新订阅"})
            continue
        try:
            item = _install_entry(entry)
            row = {"id": mid, "name": entry["name"],
                   "version": entry["version"], "key": item["key"],
                   "change": item["change"]}
            if str(mid) == LIVE_MODULE_ID:
                # 登记直播库托管订阅并立即拉 channels+epg；
                # 拉取失败只记录，模块本身仍算安装成功。
                row["live"] = sync_live_source(refresh=True)
            done.append(row)
        except (ValueError, OSError, RuntimeError, KeyError, TypeError,
                httpx.HTTPError) as exc:
            _log.warning("guoapp install failed id=%s err=%s", mid, exc)
            errors.append({"id": str(mid), "error": str(exc)[:200]})
    _log.info("guoapp 导入完成: added=%d updated=%d errors=%d",
              sum(1 for r in done if r.get("change") == "add"),
              sum(1 for r in done if r.get("change") == "updated"),
              len(errors))
    return {"installed": done, "errors": errors}


def uninstall(module_id: str) -> bool:
    inst = _installed().get(str(module_id))
    if not inst:
        if str(module_id) == LIVE_MODULE_ID:
            sync_live_source()
        return False
    ok = _idj.remove_remote(inst["key"])
    if ok and str(module_id) == LIVE_MODULE_ID:
        sync_live_source()
    return ok


def health_probe(module_ids: list[str] | None = None, *,
                 per_timeout: float = 15.0, budget: float = 300.0) -> dict:
    """guoapp 健康检测：已装跑 home，未装测 manifest 可达（不安装）。

    并发=sidecar 池-1（默认 3 路）；home 超时 15s（旧 30s）。

    与 idj 健康探测同一结果存储（_call 自动记 health.json）；
    home 返回 0 条也算不健康。旧注释「sidecar 串行」已过时
    （进程池默认 4，不同模块可并行）；真机日志 14 次探测
    p50≈10.7s、max 30s，串行是主因。结果按入参顺序返回。
    每条带 key/enabled/standalone/transient 与 skipped_details，
    与 idj 探测同口径供管理端自动删除判定（拥堵/超时不误删）；
    本函数只探测不删除。
    """
    from concurrent.futures import ThreadPoolExecutor, as_completed
    installed = _installed()
    catalog = {m["id"]: m for m in _catalog_modules(_read_catalog())}
    want = ([str(x) for x in module_ids] if module_ids
            else list(installed.keys()))
    deadline = time.monotonic() + budget
    if not want:
        return {"results": [], "skipped": [], "skipped_details": [],
                "ok_count": 0, "fail_count": 0}
    gate = threading.Condition()
    gate_state = {"next": 0}

    def _one(index: int, mid: str):
        with gate:
            while gate_state["next"] != index:
                gate.wait()
            gate_state["next"] += 1
            gate.notify_all()
        inst = installed.get(mid)
        if not inst:
            entry = catalog.get(mid)
            if entry:  # 未安装也检测：manifest 可达/延时，不安装不运行
                result = _probe_catalog_entry(entry)
                _save_catalog_health({mid: {
                    "ok": result["ok"], "ms": result["ms"],
                    "at": int(time.time()), "error": result["error"],
                    "reason": result["reason"], "method": "manifest",
                    "installed": False}})
                return index, result, None
            return index, None, {"key": mid, "id": mid, "name": mid,
                                 "reason": "目录里没有，未删除"}
        if time.monotonic() >= deadline:
            return index, None, {"key": inst["key"], "id": mid,
                                 "name": inst["name"],
                                 "reason": "探测预算到期跳过，未删除"}
        source = {"id": "idj-" + inst["key"], "kind": "idj",
                  "_script_key": inst["key"], "name": inst["name"]}
        flags = {"key": inst["key"],
                 "enabled": bool(inst.get("enabled")),
                 "standalone": bool(inst.get("standalone"))}
        t0 = time.monotonic()
        try:
            res = _idj.home(source, timeout=per_timeout)
            rows = (res.get("items") or []) if isinstance(res, dict) \
                else (res or [])
            ms = int((time.monotonic() - t0) * 1000)
            if rows:
                return index, {"id": mid, "name": inst["name"], "ok": True,
                               "ms": ms, "count": len(rows), "error": "",
                               "reason": "", "installed": True,
                               "transient": False, **flags}, None
            _idj._record_health(inst["key"], False, ms,
                                "home 无数据（0 条，源站可能拦截或暂无内容）", "home")
            return index, {"id": mid, "name": inst["name"], "ok": False,
                           "ms": ms, "count": 0, "transient": False,
                           "reason": "空数据", "installed": True,
                           "error": "home 无数据（0 条，源站可能拦截或暂无内容）",
                           **flags}, None
        except (ValueError, OSError, RuntimeError, KeyError, TypeError,
                httpx.HTTPError) as exc:
            _log.debug("guoapp health probe failed: %s", mid, exc_info=True)
            return index, {"id": mid, "name": inst["name"], "ok": False,
                           "ms": int((time.monotonic() - t0) * 1000),
                           "count": 0, "error": str(exc)[:200],
                           "reason": _idj.failure_reason(str(exc)),
                           "installed": True,
                           # 此前 guoapp 探测不标 transient，超时会被
                           # 当真失败误删；与 idj 同判定。
                           "transient": _idj._is_transient_sidecar_error(exc),
                           **flags}, None

    outcomes: dict[int, tuple] = {}
    with ThreadPoolExecutor(max_workers=_idj.probe_workers(len(want)),
                            thread_name_prefix="guoapp-probe") as ex:
        futures = [ex.submit(_one, i, m) for i, m in enumerate(want)]
        for fut in as_completed(futures):
            index, result, skipped_id = fut.result()
            outcomes[index] = (result, skipped_id)
    results, skipped, skipped_details = [], [], []
    for i in range(len(want)):
        result, skipped_detail = outcomes[i]
        if result is not None:
            results.append(result)
        if skipped_detail is not None:
            skipped.append(skipped_detail["id"])
            skipped_details.append(skipped_detail)
    _idj.flush_health()
    return {"results": results, "skipped": skipped,
            "skipped_details": skipped_details,
            "ok_count": sum(1 for r in results if r["ok"]),
            "fail_count": sum(1 for r in results if not r["ok"])}


def set_enabled(module_id: str, on: bool) -> bool:
    inst = _installed().get(str(module_id))
    if not inst:
        return False
    ok = _idj.set_remote_enabled(inst["key"], bool(on))
    if ok and str(module_id) == LIVE_MODULE_ID:
        sync_live_source()
    return ok


def check_updates() -> dict:
    """自动/手动检测更新：刷新全部订阅目录，已装模块有新版自动更新。

    未装模块只更新目录、绝不自动装；单模块更新失败保留旧版并记录结果。
    """
    cat = _read_catalog()
    urls = list(cat["subs"].keys()) or [DEFAULT_SUBSCRIPTION]
    updated, failed, checked = [], [], 0
    for url in urls:
        try:
            fetch_subscription(url)
        except (ValueError, OSError, RuntimeError, httpx.HTTPError) as exc:
            _log.warning("guoapp subscription refresh failed url=%s err=%s",
                         url, exc)
            with _LOCK:
                cat = _read_catalog()
                sub = cat["subs"].setdefault(url, {"url": url, "modules": []})
                sub["last_check"] = int(time.time())
                sub["error"] = str(exc)[:200]
                sub["last_result"] = "目录刷新失败，保留旧目录"
                _write_catalog(cat)
            failed.append({"id": "", "error": f"订阅刷新失败：{exc}"[:200]})
    cat = _read_catalog()
    by_id = {m["id"]: m for m in _catalog_modules(cat)}
    for mid, inst in _installed().items():
        checked += 1
        entry = by_id.get(mid)
        if not entry or not _is_newer(entry, inst):
            continue
        try:
            _install_entry(entry)
            updated.append({"id": mid, "name": entry["name"],
                            "from": inst["version"], "to": entry["version"]})
            _log.info("guoapp 模块已自动更新: %s %s -> %s",
                      mid, inst["version"], entry["version"])
        except (ValueError, OSError, RuntimeError, KeyError, TypeError,
                httpx.HTTPError) as exc:
            _log.warning("guoapp auto-update failed id=%s err=%s", mid, exc)
            failed.append({"id": mid, "error": str(exc)[:200]})
    result = (f"检测 {checked} 个已装模块，更新 {len(updated)} 个"
              + (f"，失败 {len(failed)} 个（保留旧版）" if failed else ""))
    with _LOCK:
        cat = _read_catalog()
        for sub in cat["subs"].values():
            sub["last_check"] = int(time.time())
            sub["last_result"] = result
            if not failed:
                sub["error"] = ""
        _write_catalog(cat)
    live_source = sync_live_source()
    return {"checked": checked, "updated": updated, "failed": failed,
            "result": result, "last_check": int(time.time()),
            "live_source": live_source}


def due_for_check(now: float | None = None) -> bool:
    """距上次检测满 24 小时（或从未检测且已有订阅/已装模块）才到期。"""
    cat = _read_catalog()
    if not cat["subs"] and not _installed():
        return False
    last = max((int(s.get("last_check") or 0)
                for s in cat["subs"].values()), default=0)
    return (now or time.time()) - last >= UPDATE_INTERVAL_S
