#!/usr/bin/env python3
"""idj1 插件（.idjplugin / manifest+entry.js）的桥接（完整版特性 IDJ）。

idj1 是 iDuanJu 定义的插件协议：单文件 JS ``export default { home, category,
search, detail, play, ... }`` + ``host.*`` 宿主 RPC。本桥：

* 导入（订阅 JSON / .idjplugin 整包 / 裸 manifest+entry）到 assets/drpy/idj/sub/；
* 复用 drpy.py 的进程内 Node sidecar（JSONL，engine="idj" 分流到 idj_host.mjs）；
* 把插件输出映射为飞牛 OnlineTitle/Episode 结构供搜索/详情/播放链使用。

与 drpy 同级共用 sidecar 串行队列与 source_health 冷却，不新增运行时。
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import shutil
import threading
import time
from pathlib import Path

import httpx
import statejson

from fnlog import get_logger as _get_logger

_log = _get_logger("idj")

_ASSET = os.path.join(os.path.dirname(os.path.abspath(__file__)), "assets", "drpy")
# 插件脚本放 state/ 而不是应用目录：fpk 升级会整目录替换 app，
# 放 assets 里会导致升级后全部 idj 源“脚本未就绪”。
_LEGACY_SUB_DIR = os.path.join(_ASSET, "idj", "sub")
_DEFAULT_SUB_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "state", "idj", "sub")
_SUB_DIR = _DEFAULT_SUB_DIR
_REG = os.path.join(_SUB_DIR, "plugins.json")
# 订阅源记录与插件健康记录都放 state/idj/sub/，随插件脚本一起跨升级保留；
# 与 plugins.json 分开，避免高频健康写入与导入写 registry 互相覆盖。
# 路径每次按 _SUB_DIR 派生（测试会改 _SUB_DIR 隔离目录）。
_HEALTH_LOCK = threading.RLock()
_HEALTH_CACHE: dict | None = None
_HEALTH_WRITTEN_AT: dict[str, float] = {}
_MAX_SCRIPT = 8 * 1024 * 1024
_MIGRATED = False


def _migrate_legacy() -> None:
    """旧版把脚本放在 proxy/assets/drpy/idj/sub；首次启动搬到 state/idj/sub。"""
    global _MIGRATED
    if _MIGRATED:
        return
    try:
        if os.path.abspath(_SUB_DIR) != os.path.abspath(_DEFAULT_SUB_DIR):
            return
        _MIGRATED = True
        if os.path.exists(_REG) or not os.path.isdir(_LEGACY_SUB_DIR):
            return
        if not os.path.exists(os.path.join(_LEGACY_SUB_DIR, "plugins.json")):
            return
        Path(_SUB_DIR).mkdir(parents=True, exist_ok=True)
        copied = 0
        for fn in os.listdir(_LEGACY_SUB_DIR):
            src = os.path.join(_LEGACY_SUB_DIR, fn)
            dst = os.path.join(_SUB_DIR, fn)
            if os.path.isfile(src) and not os.path.exists(dst):
                shutil.copy2(src, dst)
                copied += 1
        _log.info("idj scripts migrated to state dir: %s files", copied)
    except OSError:
        _log.debug("idj legacy migration failed", exc_info=True)


def _read_registry() -> dict:
    _migrate_legacy()
    data = statejson.read_json(_REG, {}, backup_fallback=True,
                               want_dict=True)
    return data if isinstance(data, dict) else {}


def _write_registry(reg: dict) -> None:
    # 与降权 sidecar 共享目录，须 0644（见 statejson 盘点）
    statejson.atomic_write_json(_REG, reg, indent=1, backup=True,
                                mode=statejson.MODE_SHARED)


def _atomic_write_json(path: str, data, *, backup: bool = False) -> None:
    statejson.atomic_write_json(path, data, indent=1, backup=backup,
                                mode=statejson.MODE_SHARED)


def _subs_path() -> str:
    return os.path.join(_SUB_DIR, "subscriptions.json")


def _health_path() -> str:
    return os.path.join(_SUB_DIR, "health.json")


def subscriptions() -> list[dict]:
    """已保存的订阅源（URL 导入时自动记录），供一键更新。"""
    data = statejson.read_json(_subs_path(), {}, backup_fallback=True)
    rows = data.get("subscriptions") if isinstance(data, dict) else data
    return [dict(x) for x in rows if isinstance(x, dict) and x.get("url")] \
        if isinstance(rows, list) else []


def _record_subscription(url: str, *, name: str = "", result: dict | None = None,
                         error: str = "") -> None:
    """记录/更新一个订阅源的导入结果（成功或失败都记，管理页可见）。"""
    url = str(url or "").strip()
    if not url:
        return
    rows = subscriptions()
    row = next((x for x in rows if x.get("url") == url), None)
    if row is None:
        row = {"url": url}
        rows.append(row)
    if name:
        row["name"] = name
    row["last_checked_at"] = int(time.time())
    if error:
        row["last_error"] = error[:200]
    else:
        row["last_error"] = ""
        row["last_import_at"] = int(time.time())
        if result is not None:
            row["last_added"] = int(result.get("added") or 0)
            row["last_updated"] = int(result.get("updated") or 0)
            row["last_errors"] = len(result.get("errors") or [])
            row["plugin_count"] = len(result.get("items") or [])
    try:
        _atomic_write_json(_subs_path(), {"subscriptions": rows}, backup=True)
    except OSError:
        _log.debug("idj subscription record failed", exc_info=True)


def remove_subscription(url: str) -> bool:
    url = str(url or "").strip()
    rows = subscriptions()
    kept = [x for x in rows if x.get("url") != url]
    if len(kept) == len(rows):
        return False
    try:
        _atomic_write_json(_subs_path(), {"subscriptions": kept}, backup=True)
    except OSError:
        _log.debug("idj subscription remove failed", exc_info=True)
        return False
    return True


def _read_health() -> dict:
    global _HEALTH_CACHE
    with _HEALTH_LOCK:
        if _HEALTH_CACHE is not None:
            return _HEALTH_CACHE
        data = statejson.read_json(_health_path(), {}, want_dict=True)
        _HEALTH_CACHE = data if isinstance(data, dict) else {}
        return _HEALTH_CACHE


FAILED_RETEST_DELAY_S = 3600  # 失败自动复测间隔（1 小时，只复测一次）


def failure_reason(error: str = "", *, count: int | None = None) -> str:
    """失败原因归类（管理台标注）：超时/403/空数据/解析失败/其它。

    只按错误文案与条数判定，不编造：0 条明确是空数据；403/Forbidden
    是源站拦截；timeout/超时/队列繁忙是超时；JSON/解析/HTML 是解析
    失败；其余原样归「其它失败」并保留 error 原文供查看。
    """
    msg = str(error or "")
    low = msg.lower()
    if count == 0 or "无数据" in msg or "0 条" in msg:
        return "空数据"
    if "403" in msg or "forbidden" in low:
        return "403 拦截"
    if ("timeout" in low or "timed out" in low or "超时" in msg
            or "队列繁忙" in msg or "sidecarbusy" in low):
        return "超时"
    if ("json" in low or "解析" in msg or "html" in low
            or "不是合法" in msg or "unexpected" in low):
        return "解析失败"
    return "其它失败" if msg else ""


def probe_workers(want: int) -> int:
    """探活并发：sidecar 池留 1 个进程给前台打开/播放，其余全用。

    默认池 4 → 探活 3 路（旧固定 2 路，提速约 50%）；小内存池
    1/2 → 1 路不抢前台；大池封顶 4 路防 CPU 饱和饿死事件循环。
    """
    try:
        import drpy
        pool = int(drpy.pool_size())
    except (ImportError, RuntimeError, TypeError, ValueError):
        _log.debug("probe workers pool size failed", exc_info=True)
        pool = 4
    return max(1, min(4, pool - 1, max(1, want)))


def flush_health() -> None:
    """健康记录立即落盘（探活结束调用，延时重启不丢）。"""
    with _HEALTH_LOCK:
        try:
            _atomic_write_json(_health_path(), _read_health())
        except OSError:
            _log.debug("idj health flush failed", exc_info=True)


def health_snapshot() -> dict:
    with _HEALTH_LOCK:
        return {k: dict(v) for k, v in _read_health().items()
                if isinstance(v, dict)}


# 修 bug「停用/失效插件影片停在库卡不能播放」：失效只认非瞬态真失败，
# 超时/拥堵是慢源不算失效、不移除，自动复测恢复后照常显示。
_INVALID_REASONS = frozenset({"空数据", "解析失败", "403 拦截"})


def invalid_keys() -> list[str]:
    """健康记录为非瞬态真失败的插件 key（影片应从库中移除）。"""
    out = []
    for k, v in health_snapshot().items():
        if not isinstance(v, dict) or v.get("ok") is not False:
            continue
        reason = str(v.get("reason") or failure_reason(v.get("error") or ""))
        if reason in _INVALID_REASONS:
            out.append(k)
    return out


def _record_health(key: str, ok: bool, ms: float, error: str = "",
                   method: str = "") -> None:
    """记录一次插件调用结果。落盘节流：状态变化立即写，同状态 30 秒写一次，
    避免搜索扇出时每调一次就重写文件。"""
    if not key:
        return
    now = time.time()
    with _HEALTH_LOCK:
        data = _read_health()
        old = data.get(key) or {}
        row = {"ok": bool(ok), "ms": int(ms), "at": int(now),
               "method": method, "error": str(error or "")[:160],
               "reason": "" if ok else failure_reason(error),
               # 失败记下次自动复测时刻（落盘，重启后仍可据此复测）；
               # 成功清零。复测恢复后排序自动排回前面。
               "next_retest_at": 0 if ok else int(now) + FAILED_RETEST_DELAY_S}
        if ok:
            row["last_ok_at"] = int(now)
        elif old.get("last_ok_at"):
            row["last_ok_at"] = old["last_ok_at"]
        data[key] = row
        if (old.get("ok") == row["ok"]
                and now - _HEALTH_WRITTEN_AT.get(key, 0.0) < 30.0):
            return
        _HEALTH_WRITTEN_AT[key] = now
        try:
            _atomic_write_json(_health_path(), data)
        except OSError:
            _log.debug("idj health write failed", exc_info=True)


def _forget_health(key: str) -> None:
    """删除插件时同步清健康记录（内存缓存 + health.json 落盘）。

    修 bug「idj健康检查失败插件残留难管理」：此前 remove_remote 只删
    registry/脚本/config 行，health.json 里失败记录残留，unhealthy_keys
    仍把已删插件算不健康、重装同 key 还带着旧失败状态。
    """
    key = str(key or "")
    if not key:
        return
    with _HEALTH_LOCK:
        data = _read_health()
        _HEALTH_WRITTEN_AT.pop(key, None)
        if key not in data:
            return
        data.pop(key, None)
        try:
            _atomic_write_json(_health_path(), data)
        except OSError:
            _log.debug("idj health forget write failed", exc_info=True)


def health_rank(key: str) -> tuple:
    """搜索排队优先级：健康且快的最前，未探测居中，失败的最后。"""
    row = _read_health().get(str(key or "")) or {}
    if row.get("ok"):
        return (0, int(row.get("ms") or 99999))
    if not row:
        return (1, 0)
    return (2, int(row.get("ms") or 0))


def _loads_json(text: str, what: str):
    """解析订阅/manifest/整包 JSON；返回网页或坏 JSON 时给可读原因。

    订阅地址失效后常被站点回落到主页 HTML，旧实现只报 JSON 解析错误，
    用户看不出是地址死了（2026-12-12 xduo /idj/ 路径消失即此情形）。
    """
    body = str(text or "").lstrip("\ufeff \t\r\n")
    if body.startswith("<"):
        raise ValueError(
            f"{what}返回的是网页（HTML）而非 JSON，地址可能已失效或迁移，"
            "请确认新的订阅地址")
    try:
        return json.loads(body)
    except ValueError:
        _log.debug("idj json parse failed: %s", what, exc_info=True)
        raise ValueError(
            f"{what}不是合法 JSON，地址可能已失效或迁移，请确认新的订阅地址"
        ) from None


def _script_path(key: str) -> str:
    return os.path.join(_SUB_DIR, key + ".js")


def _prune_orphan_scripts(reg: dict) -> list[str]:
    """Delete plugin scripts no longer referenced by the registry (item F).

    A plugin upgrade changes the derived key (id|version|md5), so the old
    <key>.js stays on disk forever. Registry is the single source of truth.
    """
    keep = {str(k) + ".js" for k in reg}
    removed: list[str] = []
    try:
        names = os.listdir(_SUB_DIR)
    except OSError:
        return removed
    for fn in names:
        if not fn.endswith(".js") or fn in keep:
            continue
        try:
            os.unlink(os.path.join(_SUB_DIR, fn))
            removed.append(fn)
        except OSError:
            _log.debug("idj prune failed: %s", fn, exc_info=True)
    if removed:
        _log.info("idj pruned orphan scripts: %s", ", ".join(sorted(removed)))
    return removed


def _sha256_b64(data: bytes) -> str:
    return "sha256-" + base64.b64encode(hashlib.sha256(data).digest()).decode()


def _plugin_id(manifest: dict) -> str:
    pid = str(manifest.get("id") or "").strip()
    if pid:
        return pid
    n = str(manifest.get("name") or "idj")
    return "idj-" + hashlib.md5(n.encode()).hexdigest()[:10]


def _check_integrity(manifest: dict, entry: str, source: str) -> bool:
    """校验入口源码哈希；缺声明则跳过比对。

    两种声明形态都见于真实订阅（2026-12-15 某公开订阅28 个插件中
    11 个为前者、17 个为后者）：
      - 裸字符串：``integrity: "sha256-<base64>"``，即入口文件哈希；
      - 对象：``integrity: {files: {<entry>: "sha256-<base64>"}}``。
    旧实现只认对象形态，对字符串调 .get 抛 AttributeError，且该异常
    不在导入循环的单条捕获名单里，整批导入直接 502。

    返回 True=已校验通过，False=无声明（未校验）。无声明的插件仍可安装
    （多数第三方订阅无 integrity，默认拒绝会断掉现有订阅），但 _install
    会把 integrity_verified=False 记进 registry 与返回结果，管理页可
    明确标注“未校验”（P1-D6）。
    """
    integ = manifest.get("integrity")
    if isinstance(integ, str):
        declared = integ.strip() or None
    elif isinstance(integ, dict):
        files = integ.get("files")
        declared = files.get(entry) if isinstance(files, dict) else None
    else:
        declared = None
    if not declared:
        _log.warning("idj 插件无 integrity 声明，未校验: %s",
                     str(manifest.get("name") or manifest.get("id") or entry))
        return False
    actual = _sha256_b64(source.encode("utf-8"))
    if declared != actual:
        raise ValueError(f"插件校验失败：{entry} 的哈希与 manifest 声明不一致")
    return True


_LIVE_PLUGIN_TYPES = {"live", "zhibo", "iptv"}


def _is_live_plugin(*dicts) -> bool:
    """电视直播模块已切除：live/zhibo/iptv 类型与 guoapp zhibo
    模块一律不枚举、不安装（存量 registry 只忽略不删除）。"""
    for d in dicts:
        if not isinstance(d, dict):
            continue
        if str(d.get("guoapp_module_id") or d.get("module_id") or "") == "zhibo":
            return True
        if str(d.get("id") or "") == "zhibo" and str(
                d.get("engine") or "") in ("", "guoapp", "idj"):
            # manifest/site 的 id=zhibo 即直播模块；普通源行 id 已在
            # config 层拦截，这里只判插件形态。
            if "type" in d or "entry" in d or "guoapp_module_id" in d:
                return True
        if str(d.get("type") or d.get("kind") or "").strip().lower() \
                in _LIVE_PLUGIN_TYPES:
            return True
    return False

def _resolve_type_adult(manifest: dict, fallback_type: str = "",
                        fallback_adult: bool = False) -> tuple[str, bool]:
    """type/adult 判定：manifest 为主，订阅条目自带值回退补齐。

    此前只认 manifest：订阅条目写了 type=shortdrama/adult=true、
    manifest 没写 type（默认 video）时，安装后 type=video/adult=False，
    ai_adult 合成入选（kind=idj+adult+短剧 type）永远进不去。
    口径：manifest 显式短剧 type 或 shortDrama 优先；manifest type
    缺失/为默认 video 而订阅条目给了非 video type 时用订阅值；
    adult 按内容判定：manifest 显式写了 adult（true/false）以
    manifest 为准——显式 false 的非成人模块不能被订阅目录的
    adult=true 误标成 18+（修 bug「非成人guoapp独立库误加18+
    图标」）；manifest 没写 adult 时才用订阅条目回退。
    """
    mtype = str(manifest.get("type") or "").strip()
    ftype = str(fallback_type or "").strip()
    if manifest.get("shortDrama") and mtype in ("", "video"):
        mtype = "shortdrama"
    if mtype in ("", "video") and ftype and ftype != "video":
        typ = ftype
    else:
        typ = mtype or ftype or "video"
    if "adult" in manifest:
        adult = bool(manifest.get("adult"))
    else:
        adult = bool(fallback_adult)
    return typ, adult


def content_adult_for_key(key: str) -> bool | None:
    """已装插件的内容成人判定（manifest 显式 adult），无显式标记回 None。

    存量安装的 config 行 adult 可能是旧口径（目录 adult=true 覆盖
    manifest 显式 false）误标的；独立库图标按内容判定，调用方拿到
    非 None 时以此为准，不再看 config 行的旧标记。
    """
    site = (_read_registry().get(str(key or "")) or {}).get("site") or {}
    # 两 engine 都存三态 manifest_adult（True/False/None=manifest
    # 没写）；存量 guoapp 只有 guoapp_manifest 时回退读它。
    if "manifest_adult" in site:
        v = site.get("manifest_adult")
        return None if v is None else bool(v)
    man = site.get("guoapp_manifest")
    if isinstance(man, dict) and "adult" in man:
        return bool(man.get("adult"))
    return None


def manifest_adult_state(key: str) -> tuple[bool, bool | None]:
    """(注册表有此插件, manifest_adult 三态)。

    修 bug「adult存量config行manifest_adult不自愈」的读侧：注册表
    已是新口径（manifest 没写=None / 显式 false）而 config 行还残留
    旧 true 时，图标判定以注册表为准，不必等重装。注册表无此插件
    （孤儿 config 行）回 (False, None)，调用方回退 config 行。
    """
    entry = _read_registry().get(str(key or ""))
    if not isinstance(entry, dict):
        return False, None
    site = entry.get("site") or {}
    if "manifest_adult" in site:
        v = site.get("manifest_adult")
        return True, (None if v is None else bool(v))
    man = site.get("guoapp_manifest")
    if isinstance(man, dict) and "adult" in man:
        return True, bool(man.get("adult"))
    # 存量注册表无三态字段：manifest 没写过 adult 的旧形态，
    # 严格口径不带图标（与 content_adult_for_key 回 None 同义，
    # 但此处能区分「插件在、没标记」与「插件不在」）。
    return True, None


def _site_for(manifest: dict, entry_source: str, key: str,
              engine: str = "idj", fallback_type: str = "",
              fallback_adult: bool = False) -> dict:
    """manifest + 入口源码 → sidecar site dict。

    integrity 由调用方 _install 事先校验（避免重复记日志），这里只组装 site。
    fallback_type/fallback_adult 为订阅条目自带分类，manifest 没写时回退。
    """
    entry = str(manifest.get("entry") or "main.js")
    perms = manifest.get("permissions")
    if not isinstance(perms, dict):
        perms = {}
    pid = _plugin_id(manifest)
    typ, adult = _resolve_type_adult(manifest, fallback_type,
                                     fallback_adult)
    return {
        "id": pid,
        "name": str(manifest.get("name") or pid),
        "version": str(manifest.get("version") or ""),
        "engine": engine,
        # 绝对路径：宿主对绝对路径直接读取，升级/目录变化不受影响。
        "script": _script_path(key),
        "entry": entry,
        "permissions": {
            # 域名表必须是数组；写成裸字符串时逐字拆开会生成假域名表。
            "http": [str(x) for x in perms["http"]]
            if isinstance(perms.get("http"), (list, tuple)) else [],
            "media": [str(x) for x in perms["media"]]
            if isinstance(perms.get("media"), (list, tuple)) else [],
        },
        # 真实订阅里 settings 有写成空数组的；宿主侧按对象读，统一归一。
        "settings": manifest["settings"]
        if isinstance(manifest.get("settings"), dict) else {},
        "type": typ,
        "adult": adult,
        # 三态内容标记：仅 manifest 显式 adult 才有值，订阅标注
        # 回退不算（严格版图标口径，见 standalone_lib_name）。
        "manifest_adult": (bool(manifest.get("adult"))
                           if "adult" in manifest else None),
    }


_DNS_CACHE: dict[str, tuple[float, list | None]] = {}
_DNS_CACHE_LOCK = threading.Lock()
_DNS_CACHE_TTL = 600.0
_DNS_TIMEOUT = 2.5


def _resolve_host_cached(host: str, port: int) -> list | None:
    """getaddrinfo 带超时与 10 分钟缓存；失败/超时回 None。

    getaddrinfo 本身无超时参数，慢 DNS 会把下载线程挂住远超
    httpx 超时；放守护线程里 join 上限，超时即放弃（线程自行
    结束，不阻塞调用方）。只缓存成功结果：失败/超时也缓存会
    给 SSRF 校验开窗——先让 DNS 超时（校验放行），缓存期内
    域名再解析到内网也不复检。缓存设上限防无界增长。
    """
    import socket
    now = time.monotonic()
    with _DNS_CACHE_LOCK:
        hit = _DNS_CACHE.get(host)
        if hit and now - hit[0] < _DNS_CACHE_TTL:
            return hit[1]
    box: dict = {}

    def _run():
        try:
            box["infos"] = socket.getaddrinfo(
                host, port, proto=socket.IPPROTO_TCP)
        except (socket.gaierror, OSError):
            box["infos"] = None

    th = threading.Thread(target=_run, daemon=True,
                          name=f"dns-resolve:{host}")
    th.start()
    th.join(_DNS_TIMEOUT)
    infos = box.get("infos") if not th.is_alive() else None
    if infos:
        with _DNS_CACHE_LOCK:
            if len(_DNS_CACHE) >= 512:
                for _old in list(_DNS_CACHE)[:256]:
                    _DNS_CACHE.pop(_old, None)
            _DNS_CACHE[host] = (now, infos)
    return infos


def _validate_download_url(url: str) -> None:
    """下载前 SSRF 拦截（P1-D6），与运行时沙箱 idj_host.mjs 的
    checkAllowed 同口径：只许 http(s)、禁 URL 凭证、禁 IP 直连、
    禁 localhost/内网后缀；域名解析后逐个 IP 校验（防 DNS 指向内网）。
    端口不校验（自建订阅常用非标准端口，端口本身不是 SSRF 向量）。
    DNS 解析失败时放行（httpx 自会报错），不因 DNS 抖动误杀正常下载。
    """
    import ipaddress
    from urllib.parse import urlsplit
    try:
        parts = urlsplit(url)
    except ValueError:
        raise ValueError(f"下载地址无效: {url}")
    if parts.scheme not in ("http", "https"):
        raise ValueError(f"下载地址只支持 http(s): {url}")
    if parts.username or parts.password:
        raise ValueError("下载地址不可携带凭证")
    host = (parts.hostname or "").strip().lower()
    if not host:
        raise ValueError(f"下载地址无主机名: {url}")
    if (host == "localhost" or host.endswith((".local", ".lan", ".internal"))
            or host.endswith(".home.arpa")):
        raise ValueError(f"下载地址禁内网主机: {host}")
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        ip = None
    if ip is not None:
        # 沙箱禁一切 IP 直连（含公网 IP），防 DNS 重绑定与直连探测。
        raise ValueError(f"下载地址禁 IP 直连，请用域名: {host}")
    # 域名：解析后逐个 IP 校验（防 DNS 指向内网）。解析带超时+
    # 按 host 缓存（修 bug「guoapp未装检测DNS校验无超时拖慢
    # 一键测试」：225 个模块同几个 host 逐个无超时解析，整轮
    # 259 秒；缓存后同 host 只解析一次，单次上限 2.5 秒，
    # 超时按解析失败放行，httpx 自会报错/走代理）。
    infos = _resolve_host_cached(
        host, 443 if parts.scheme == "https" else 80)
    if infos is None:
        return  # 解析失败/超时时放行，httpx 自会报错
    for info in infos:
        sockaddr = info[4]
        if not sockaddr:
            continue
        try:
            rip = ipaddress.ip_address(sockaddr[0])
        except ValueError:
            continue
        # 198.18.0.0/15 是基准测试段，Clash 等代理的 fake-ip DNS 用它
        # 应答公网域名，连接会进代理隧道而非内网；不放行则 fake-ip
        # 环境下订阅/manifest 下载全灭。该段不是真实内网地址。
        if not rip.is_global and rip not in ipaddress.ip_network("198.18.0.0/15"):
            raise ValueError(f"下载地址解析到内网 IP: {host} -> {rip}")


def _download_bytes(url: str, timeout: float = 15.0) -> bytes:
    """拉取订阅/manifest/入口 JS 原始字节（sha256 校验须按字节算）。"""
    _validate_download_url(url)
    with httpx.Client(timeout=timeout, follow_redirects=True,
                      headers={"User-Agent": "fnStream/1.4.0"}) as c:
        r = c.get(url)
        r.raise_for_status()
        data = r.content
        if len(data) > _MAX_SCRIPT:
            raise ValueError(f"响应超过 {_MAX_SCRIPT // 1024 // 1024}MB 上限: {url}")
        return data


def _download(url: str, timeout: float = 15.0) -> str:
    """拉取订阅/manifest/入口 JS。"""
    return _download_bytes(url, timeout=timeout).decode("utf-8", "replace")


def parse_bundle(text: str) -> tuple[dict, str]:
    """.idjplugin 整包（JSON {manifest, files:{entry: src}}）→ (manifest, source)。"""
    obj = _loads_json(text, ".idjplugin 整包")
    if not isinstance(obj, dict) or "manifest" not in obj:
        raise ValueError("不是合法的 .idjplugin（需要 {\"manifest\":…, \"files\":…}）")
    manifest = obj["manifest"]
    if not isinstance(manifest, dict):
        raise ValueError("不是合法的 .idjplugin（manifest 必须是对象）")
    files = obj.get("files")
    if not isinstance(files, dict):
        files = {}
    entry = str(manifest.get("entry") or "main.js")
    source = files.get(entry)
    if not isinstance(source, str):
        raise ValueError(f"缺少入口文件 {entry}")
    return manifest, source


def _entry_md5(manifest: dict, source: str) -> str:
    return hashlib.md5(source.encode("utf-8")).hexdigest()


def _normalize_origin(origin: dict | None) -> dict:
    """来源记录归一：只保留可核实字段，无来源返回 {}（不编造）。

    修 bug「idj来源与更新状态无法识别」：此前 registry 不记插件来自
    哪个订阅，管理台无从标注；存量插件无此记录时如实标未记录，
    重新导入/更新后才有来源。
    """
    if not isinstance(origin, dict):
        return {}
    out = {}
    for k in ("kind", "name", "url", "manifest_url"):
        v = str(origin.get(k) or "").strip()
        if v:
            out[k] = v[:500]
    for k in ("installed_at", "updated_at"):
        try:
            ts = int(origin.get(k) or 0)
        except (TypeError, ValueError):
            ts = 0
        if ts > 0:
            out[k] = ts
    return out


def _install(name: str, manifest: dict, source: str,
             reg: dict, *, action: str = "add", engine: str = "idj",
             default_enabled: bool = False,
             extra_site: dict | None = None,
             fallback_type: str = "",
             fallback_adult: bool = False,
             origin: dict | None = None) -> dict:
    """校验 integrity → 写脚本落盘 → 更新 registry → 注册进 config.sources。

    单一事实来源 = config.sources：导入后插件即出现在「资源站」列表，可单独
    启用/停用/删除（走既有 /v/api/ext/config 与 source/delete 路径）。
    origin 记录来源订阅/线路与安装/更新时刻，供管理台标注来源与
    更新状态；升版继承首次安装时刻，来源以本次导入为准。
    """
    if _is_live_plugin(manifest, extra_site or {}) or \
            str(fallback_type or "").strip().lower() in _LIVE_PLUGIN_TYPES:
        raise ValueError("电视直播模块已移除")
    verified = _check_integrity(manifest, str(manifest.get("entry") or "main.js"), source)
    key = hashlib.sha1(
        (str(manifest.get("id") or "") + "|" + str(manifest.get("version") or "") +
         "|" + _entry_md5(manifest, source)).encode()).hexdigest()[:14]
    spath = _script_path(key)
    Path(_SUB_DIR).mkdir(parents=True, exist_ok=True)
    Path(spath).write_text(source, encoding="utf-8")
    site = _site_for(manifest, source, key, engine=engine,
                     fallback_type=fallback_type,
                     fallback_adult=fallback_adult)
    if extra_site:
        site.update(extra_site)
    disp = name or str(manifest.get("name") or site["id"])
    # 同插件 id 的旧版（key 含版本号，升版必换 key）：替换而非并存，
    # 否则新旧两份一起进搜索，旧的坏了还占 sidecar 队列。
    # 启用位与独立库标记从旧版继承，用户不用升版后重新勾。
    old_keys = [k for k, r in reg.items()
                if k != key and str((r.get("site") or {}).get("id") or "")
                == site["id"]]
    cfg_rows = _config_idj_rows()
    # 来源合并：本次导入来源为准，首次安装时刻从旧版继承；
    # 本次没给来源（如旧调用方）保留旧记录，不清掉已识别来源。
    _prev = reg.get(key) or (reg.get(old_keys[0]) if old_keys else None) or {}
    _prev_origin = _normalize_origin(
        _prev.get("origin") or (_prev.get("site") or {}).get("origin"))
    _now = int(time.time())
    merged_origin = _normalize_origin(origin) or {
        k: v for k, v in _prev_origin.items()
        if k not in ("installed_at", "updated_at")}
    if merged_origin:
        merged_origin["installed_at"] = int(
            _prev_origin.get("installed_at") or _now)
        merged_origin["updated_at"] = _now
        # site 内也存一份：配置导出/恢复带 site，来源不丢。
        site["origin"] = dict(merged_origin)
    if key in reg:
        reg[key].update({"name": disp, "script": f"idj/sub/{key}.js",
                         "site": site, "enabled": bool(reg[key].get("enabled", True)),
                         "integrity_verified": verified,
                         "origin": merged_origin})
        # 同 key 重装/更新不算新上传；已启用更不标新。
        if reg[key]["enabled"]:
            reg[key]["is_new"] = False
        en = reg[key]["enabled"]
        change = "updated"
    else:
        en = bool(default_enabled)
        if old_keys:
            old_row = cfg_rows.get("idj-" + old_keys[0]) or {}
            en = bool(old_row.get(
                "enabled", reg[old_keys[0]].get("enabled", True)))
        reg[key] = {"key": key, "name": disp, "script": f"idj/sub/{key}.js",
                    "site": site, "enabled": en,
                    "integrity_verified": verified,
                    "origin": merged_origin,
                    # 新上传 idj 插件标「新」并在管理台排最底（启用后
                    # 消失、按延时置顶）；升版继承启用位的不算新，
                    # guoapp 勾选安装即启用也不标新。存量无此字段=不新。
                    "is_new": bool(engine == "idj" and not old_keys
                                   and not en)}
        change = "updated" if old_keys else action
    standalone = bool((cfg_rows.get("idj-" + key) or {}).get("standalone")) or any(
        bool((cfg_rows.get("idj-" + k) or {}).get("standalone"))
        for k in old_keys)
    # 同步到 config.sources（kind=idj，保留 _script_key 关联）
    _register_in_config(site, key, disp, en)
    replaced = []
    for old_key in old_keys:
        replaced.append(str(reg.pop(old_key, {}).get("name") or old_key))
        _remove_config_source("idj-" + old_key)
        _forget_health(old_key)
        try:
            os.unlink(_script_path(old_key))
        except OSError:
            _log.debug("idj old script unlink failed: %s", old_key,
                       exc_info=True)
    if standalone:
        _set_config_standalone("idj-" + key, True)
    if replaced:
        _log.info("idj 插件升版替换旧版: %s -> %s (%s)",
                  ", ".join(replaced), disp, site.get("version") or "?")
    return {"key": key, "name": disp, "enabled": en, "change": change,
            "version": site.get("version") or "",
            "plugin_id": site["id"], "replaced": replaced,
            "integrity_verified": verified,
            "origin": dict(merged_origin)}


def _config_idj_rows() -> dict:
    try:
        from config import config as _cfg
        return {str(x.get("id")): dict(x) for x in _cfg.all_sources()
                if str(x.get("kind") or "") == "idj"}
    except (ImportError, OSError, RuntimeError):
        _log.debug("_config_idj_rows failed", exc_info=True)
        return {}


def _remove_config_source(sid: str) -> None:
    # 直接删 config 行，不走 remove_remote：registry 正在批量导入的内存
    # 副本里，remove_remote 读磁盘旧 registry 会把中间状态写回。
    try:
        from config import config as _cfg
        _cfg.remove_source(sid)
    except (ImportError, OSError, RuntimeError):
        _log.debug("_remove_config_source failed: %s", sid, exc_info=True)


def _set_config_standalone(sid: str, on: bool) -> None:
    try:
        from config import config as _cfg
        _cfg.set_standalone(sid, bool(on))
    except (ImportError, OSError, RuntimeError):
        _log.debug("_set_config_standalone failed: %s", sid, exc_info=True)


def _config_batch():
    """config 批量落盘上下文（根因⑤）：整批导入只 fsync 一次。

    config 不可用时退回空上下文，导入主流程不受影响。"""
    try:
        from config import config as _cfg
        return _cfg.batch_persist()
    except (ImportError, AttributeError, RuntimeError):
        _log.debug("config batch unavailable", exc_info=True)
        from contextlib import nullcontext
        return nullcontext()


def _register_in_config(site: dict, key: str, disp: str, enabled: bool) -> None:
    """把插件写进 config.sources（存在则更新；id = idj-<key>）。"""
    try:
        from config import config as _cfg
        row = {
            "id": f"idj-{key}",
            "name": disp,
            "api": f"idj://{key}",
            "kind": "idj",
            "engine": str(site.get("engine") or "idj"),
            "enabled": bool(enabled),
            "builtin": False,
            "standalone": False,
            "adult": bool(site.get("adult")),
            "manifest_adult": site.get("manifest_adult"),
            "type": site.get("type", "video"),
            "_script_key": key,
            "permissions": site.get("permissions") or {},
            "settings": site.get("settings") or {},
        }
        _cfg.import_idj_sources([row])
    except Exception:
        _log.debug("_register_in_config failed", exc_info=True)


def import_bundle(bundle_text: str, name: str = "",
                  _quiet: bool = False,
                  origin: dict | None = None) -> list[dict]:
    """导入单个 .idjplugin 整包。"""
    manifest, source = parse_bundle(bundle_text)
    reg = _read_registry()
    with _config_batch():
        out = [_install(name, manifest, source, reg,
                        origin=origin or {"kind": "bundle",
                                          "name": "本地整包导入"})]
    _write_registry(reg)
    _prune_orphan_scripts(reg)
    if not _quiet:
        _log.info("idj 导入完成（整包）: added=%d updated=%d errors=0",
                  sum(1 for x in out if x["change"] == "add"),
                  sum(1 for x in out if x["change"] == "updated"))
    return out


_IMPORT_WORKERS = 6
# 导入整批总预算（秒，P1-D7）：42 个插件 6 路并发时最坏 210 秒，
# 管理请求会挂数分钟；超时未完成的插件记一条错误，返回部分结果。
_IMPORT_TOTAL_BUDGET = 120.0
_FILTER_MSG = "影视库过滤：novel/music"
_LIVE_FILTER_MSG = "电视直播模块已移除"
_FILTER_TYPES = {"novel", "novel·a", "novel.a", "music"}
_FILTER_WORDS = ("novel", "小说", "music", "音乐", "mv")


def _is_filtered(name: str, ptype: str) -> bool:
    """影视库只接入视频插件：小说/音乐（含 MV）一律过滤。"""
    low = (name + " " + ptype).lower()
    return ptype in _FILTER_TYPES or any(x in low for x in _FILTER_WORDS)


def _fetch_one(p: dict, base: str) -> tuple:
    """并行阶段：解析单个订阅项的 manifest 与入口源码（不写盘）。"""
    pname = str(p.get("name") or "").strip()
    ptype = str(p.get("type") or p.get("kind") or "").strip().lower()
    if ptype in _LIVE_PLUGIN_TYPES:
        return ("filtered", pname, _LIVE_FILTER_MSG)
    if _is_filtered(pname, ptype):
        return ("filtered", pname)
    murl = str(p.get("manifest") or "").strip()
    manifest_url = ""
    if murl.startswith(("http://", "https://")):
        manifest_url = murl
        mtext = _download(murl)
        mbase = murl.rpartition("/")[0]
    elif base and murl and not murl.startswith(("/", "file:")):
        # 仅支持订阅同目录相对路径；file:// 会变成任意本地文件读取，不提供。
        mt = (base + "/" + murl.lstrip("/")) if base else murl
        manifest_url = mt
        mtext = _download(mt)
        mbase = base
    else:
        raise ValueError("manifest 地址无效（仅支持 http(s) 或订阅内相对路径）")
    manifest, source = _fetch_manifest_entry(mtext, mbase)
    mtype = str(manifest.get("type") or "video").strip().lower()
    mname = str(manifest.get("name") or pname).strip()
    if mtype in _LIVE_PLUGIN_TYPES or _is_live_plugin(manifest):
        return ("filtered", pname or mname, _LIVE_FILTER_MSG)
    if _is_filtered(mname, mtype):
        return ("filtered", pname or mname)
    # 订阅条目自带 type/adult 一并带回安装阶段作回退（manifest 没写
    # type/adult 时不丢弃订阅分类，否则 ai_adult 入选永远进不去）。
    sub_type = ptype or ("shortdrama" if p.get("shortDrama") else "")
    sub_adult = bool(p.get("adult", False))
    return ("ok", pname, manifest, source, sub_type, sub_adult,
            manifest_url)


def import_subscription(url: str, *, text: str | None = None) -> dict:
    """导入并记录订阅源（URL 导入才记录，粘贴/上传文本不记）。"""
    try:
        result = _import_subscription_inner(url, text=text)
    except (ValueError, OSError, RuntimeError) as exc:
        if url and text is None:
            _record_subscription(url, error=str(exc))
        raise
    if url and text is None:
        _record_subscription(url, name=str(result.get("name") or ""),
                             result=result)
    _log.info("idj 导入完成: name=%s added=%d updated=%d errors=%d",
              result.get("name") or "",
              int(result.get("added") or 0),
              int(result.get("updated") or 0),
              len(result.get("errors") or []))
    return result


def _import_subscription_inner(url: str, *, text: str | None = None) -> dict:
    """导入 idj 插件订阅。

    支持三类输入：
      - 订阅 JSON（{name, plugins:[{manifest: 绝对|相对}, ...] , cms:[]}）
      - .idjplugin 整包（JSON {manifest, files}）
    相对 manifest 解析到订阅地址同目录；manifest 的 entry 脚本拉同目录 <entry>
    （不存在的先试 <entry>.idjplugin）。

    下载阶段并发（_IMPORT_WORKERS 路），落盘/注册阶段串行，避免 40+ 个插件
    串行下载把管理页卡住数分钟。
    """
    from concurrent.futures import ThreadPoolExecutor

    if text is not None:
        body = text
    else:
        try:
            body = _download(url)
        except httpx.HTTPStatusError as exc:
            _log.debug("idj subscription http failed: %s", url, exc_info=True)
            raise ValueError(
                f"订阅地址请求失败（HTTP {exc.response.status_code}），"
                "地址可能已失效或迁移，请确认新的订阅地址") from None
        except httpx.HTTPError as exc:
            _log.debug("idj subscription fetch failed: %s", url, exc_info=True)
            raise ValueError(
                f"订阅地址拉取失败（{type(exc).__name__}），"
                "请检查地址与网络后重试") from None
    base = url.rpartition("/")[0] if url and "/" in url else ""
    obj = _loads_json(body, "订阅地址")
    if not isinstance(obj, dict):
        raise ValueError("订阅 JSON 顶层必须是对象")
    if "plugins" not in obj and "manifest" in obj and "files" in obj:
        items = import_bundle(
            body, _quiet=True,
            origin=({"kind": "subscription", "url": url,
                     "manifest_url": url} if url and text is None
                    else {"kind": "bundle", "name": "本地整包导入"}))
        _man = obj.get("manifest")
        return {"name": str(_man.get("name") or "")
                if isinstance(_man, dict) else "",
                "added": sum(1 for x in items if x["change"] == "add"),
                "updated": sum(1 for x in items if x["change"] == "updated"),
                "items": items, "errors": []}
    if "plugins" not in obj:
        raise ValueError("订阅缺少 plugins 数组（或不是 .idjplugin 整包）")

    reg = _read_registry()
    out, errors = [], []
    todo = [p for p in (obj.get("plugins") or []) if isinstance(p, dict)]
    results: list[tuple] = []
    if todo:
        # 整批总预算 120 秒（P1-D7）：42 个插件 6 路并发时最坏 210 秒，
        # 管理请求会挂数分钟；超时未完成的插件记一条错误，返回部分结果。
        import time as _time
        _deadline = _time.monotonic() + _IMPORT_TOTAL_BUDGET
        ex = ThreadPoolExecutor(
            max_workers=min(_IMPORT_WORKERS, len(todo)))
        try:
            futures = [ex.submit(_fetch_one, p, base) for p in todo]
            for p, fut in zip(todo, futures):
                _left = _deadline - _time.monotonic()
                if _left <= 0:
                    results.append(("error", str(p.get("name") or "").strip(),
                                    TimeoutError("导入总预算 120 秒已用完")))
                    continue
                try:
                    results.append(fut.result(timeout=_left))
                except Exception as exc:  # 单条失败不影响整包
                    results.append(("error", str(p.get("name") or "").strip(), exc))
        finally:
            # 不等未完成的下载：取消排队任务，在途线程随后台完成（结果丢弃）。
            ex.shutdown(wait=False, cancel_futures=True)
    with _config_batch():
        for res in results:
            kind = res[0]
            if kind == "filtered":
                errors.append({"name": res[1],
                               "error": res[2] if len(res) > 2 else _FILTER_MSG})
                continue
            if kind == "error":
                pname, exc = res[1], res[2]
                _log.warning("idj 订阅项失败 name=%s err=%s", pname, exc)
                errors.append({"name": pname, "error": str(exc)[:120]})
                continue
            _, pname, manifest, source, sub_type, sub_adult, manifest_url = res
            try:
                out.append(_install(
                    pname, manifest, source, reg, action="add",
                    fallback_type=sub_type, fallback_adult=sub_adult,
                    origin={"kind": "subscription" if url and text is None
                            else "text",
                            "name": str(obj.get("name") or ""),
                            "url": url if text is None else "",
                            "manifest_url": manifest_url}))
            except (ValueError, OSError, RuntimeError, KeyError, TypeError,
                    AttributeError) as exc:
                # 单个插件 manifest 形态异常只记该条错误，不拖垮整批导入
                # （integrity 裸字符串曾以 AttributeError 让整批 502）。
                _log.warning("idj 订阅项安装失败 name=%s err=%s", pname, exc)
                errors.append({"name": pname, "error": str(exc)[:120]})
    _write_registry(reg)
    _prune_orphan_scripts(reg)
    return {"name": str(obj.get("name") or ""),
            "added": sum(1 for r in out if r["change"] == "add"),
            "updated": sum(1 for r in out if r["change"] == "updated"),
            "items": out, "errors": errors}


def _fetch_manifest_entry(mtext: str, base: str) -> tuple[dict, str]:
    """从 manifest 文本取入口源码（整包优先，其次同目录 entry/entry.idjplugin）。"""
    obj = _loads_json(mtext, "插件 manifest 地址")
    if not isinstance(obj, dict):
        raise ValueError("manifest 不是合法 JSON")
    if "manifest" in obj and "files" in obj:
        return parse_bundle(mtext)
    entry = str(obj.get("entry") or "main.js")
    for cand in (entry, entry + ".idjplugin"):
        try:
            src = _download(base + "/" + cand.lstrip("/"))
            return obj, src
        except httpx.HTTPError:
            continue
    files = obj.get("files") or {}
    if isinstance(files, dict) and entry in files:
        return obj, str(files[entry])
    raise ValueError(f"无法获取入口脚本 {entry}（尝试了 {entry} 与其 .idjplugin）")


def remote_sources() -> list[dict]:
    """已注册 idj 插件 → 源定义（从 config.sources 读取，脚本就绪才返回）。

    单一事实来源 = config.sources（资源站列表就是它）。enabled 以 config 为准；
    script_ready 每次都查盘。
    """
    out = []
    try:
        from config import config as _cfg
        rows = [dict(x) for x in _cfg.all_sources()
                if str(x.get("kind") or "") == "idj"]
    except (ImportError, OSError, RuntimeError):
        _log.debug("remote_sources config read failed", exc_info=True)
        rows = []
    for src in rows:
        key = str(src.get("_script_key") or "")
        if not key or not os.path.exists(_script_path(key)):
            continue
        out.append(src)
    if out:
        return out
    # 回退：config 尚未注册（降级/迁移期）时按 registry 出源，保证既有源可播。
    try:
        from config import config as _cfg
    except (ImportError, RuntimeError):
        _cfg = None
    for key, r in _read_registry().items():
        if not r.get("enabled"):
            continue
        site = r.get("site") or {}
        if _is_live_plugin(site):
            continue
        spath = _script_path(key)
        if not os.path.exists(spath):
            continue
        src = dict(site)
        src.update({
            "id": f"idj-{key}",
            "name": r.get("name") or key,
            "api": f"idj://{key}",
            "kind": "idj",
            "enabled": True,
            "builtin": False,
            "adult": bool(site.get("adult")),
            "type": site.get("type", "video"),
            "_script_key": key,
        })
        out.append(src)
    return out


def _origin_status(origin: dict, engine: str,
                   subs_by_url: dict) -> dict:
    """来源与更新状态（严谨口径，无数据不编造）。

    idj 无 24 小时自动检测（那是 guoapp 口径）：只能依据来源订阅
    记录判定「已按来源订阅导入/更新」（imported）、上次更新失败
    （check_failed）、手动导入无自动检测（manual）、来源未记录
    （unknown）；绝不凭空标「有更新/已是最新」。guoapp 的有更新/
    已是最新由 guoapp.status 按 24 小时检测目录判定，这里兜底
    行（目录已删的已装模块）标 unknown。
    """
    origin = _normalize_origin(origin)
    state, checked_at = "unknown", 0
    if engine == "guoapp":
        state = "unknown"
    elif not origin:
        state = "unknown"
    elif origin.get("kind") == "subscription" and origin.get("url"):
        sub = subs_by_url.get(origin["url"]) or {}
        last_import = int(sub.get("last_import_at") or 0)
        last_checked = int(sub.get("last_checked_at") or 0)
        if sub.get("last_error") and last_checked > last_import:
            state, checked_at = "check_failed", last_checked
        elif last_import:
            state, checked_at = "imported", last_import
        else:
            # 来源订阅记录已删/从未成功记录：来源可标，更新未检测。
            state = "unchecked"
    elif origin.get("kind") in ("bundle", "text", "restore",
                                "script_url"):
        state = "manual"
    return {
        "source_kind": origin.get("kind") or "",
        "source_name": origin.get("name") or "",
        "source_url": origin.get("url") or "",
        "manifest_url": origin.get("manifest_url") or "",
        "installed_at": int(origin.get("installed_at") or 0),
        "updated_at": int(origin.get("updated_at") or 0),
        "update_state": state,
        "update_checked_at": checked_at,
    }


def remote_status(include_all: bool = True) -> list[dict]:
    """插件列表（管理页「已安装插件」）。

    enabled 以 config.sources（资源站列表）为准——资源站行的启用/停用会
    立即反映到这里，避免双入口状态分叉。每行带来源订阅/线路与
    更新状态（见 _origin_status 口径）。
    """
    reg = _read_registry()
    cfg_rows = _config_idj_rows()
    health = health_snapshot()
    subs_by_url = {str(s.get("url") or ""): s for s in subscriptions()}
    out = []
    for key, r in reg.items():
        spath = _script_path(key)
        site = r.get("site") or {}
        if _is_live_plugin(site):
            continue
        row = cfg_rows.get("idj-" + key) or {}
        engine = str(site.get("engine") or "idj")
        origin = r.get("origin") or site.get("origin") or {}
        # guoapp 存量无 origin 记录时，site.guoapp_sub 是可核实来源。
        if not origin and engine == "guoapp" and site.get("guoapp_sub"):
            origin = {"kind": "guoapp", "url": str(site["guoapp_sub"])}
        out.append({
            "key": key,
            "id": "idj-" + key,
            "plugin_id": str(site.get("id") or ""),
            # guoapp 兜底行（目录已删）靠 module_id 走 guoapp
            # 启停/删除/测健康，不能拿 registry key 当模块 id。
            "module_id": str(site.get("guoapp_module_id") or ""),
            "name": r.get("name", key),
            "version": str(site.get("version") or ""),
            "type": site.get("type", "video"),
            "adult": bool(site.get("adult")),
            "enabled": bool(row.get("enabled", r.get("enabled"))),
            "standalone": bool(row.get("standalone")),
            "engine": engine,
            "script_ready": os.path.exists(spath) and os.path.getsize(spath) > 0,
            "script": r.get("script", ""),
            "health": health.get(key) or None,
            "is_new": bool(r.get("is_new")) and not bool(
                row.get("enabled", r.get("enabled"))),
            **_origin_status(origin, engine, subs_by_url),
        })
    return out


def set_remote_enabled(key: str, on: bool) -> bool:
    reg = _read_registry()
    if key not in reg:
        return False
    if on and _is_live_plugin((reg[key].get("site") or {})):
        return False
    if on and not (os.path.exists(_script_path(key))
                   and os.path.getsize(_script_path(key)) > 0):
        return False
    reg[key]["enabled"] = bool(on)
    if on:
        reg[key]["is_new"] = False  # 启用后「新」标记消失
    _write_registry(reg)
    # 同步 config.sources（资源站列表启用位）
    try:
        from config import config as _cfg
        _cfg.set_source_enabled(f"idj-{key}", bool(on))
    except (ImportError, OSError, RuntimeError):
        _log.debug("set_remote_enabled config sync failed", exc_info=True)
    return True


def remove_remote(key: str) -> bool:
    """删除已装插件：registry + 脚本 + 健康记录 + config 源行一并清。

    config 源行带 standalone 独立库标记，删行即同步移除独立库与
    计数（standalone_count/源计数都按现存行现算）；guoapp 已装状态
    按 registry 现算，删 registry 即回到未装。未装（不在 registry）
    返回 False，调用方不得把未装当已删除。
    """
    reg = _read_registry()
    if key not in reg:
        return False
    reg.pop(key)
    _write_registry(reg)
    try:
        os.unlink(_script_path(key))
    except OSError:
        _log.debug("remove_remote script unlink failed: %s", key,
                   exc_info=True)
    _forget_health(key)
    # 同步移除 config.sources 里的 idj 源
    try:
        from config import config as _cfg
        _cfg.remove_source(f"idj-{key}")
    except (ImportError, OSError, RuntimeError):
        _log.debug("remove_remote config sync failed", exc_info=True)
    return True


def bulk_set_enabled(keys: list[str], on: bool) -> dict:
    """批量启停：registry 与 config 各落盘一次，不逐个写 42 遍。"""
    reg = _read_registry()
    done, failed = [], []
    for key in keys:
        key = str(key or "")
        if key not in reg:
            failed.append(key)
            continue
        if on and _is_live_plugin((reg[key].get("site") or {})):
            failed.append(key)
            continue
        if on and not (os.path.exists(_script_path(key))
                       and os.path.getsize(_script_path(key)) > 0):
            failed.append(key)
            continue
        reg[key]["enabled"] = bool(on)
        if on:
            reg[key]["is_new"] = False
        done.append(key)
    if done:
        _write_registry(reg)
        try:
            from config import config as _cfg
            _cfg.set_sources_enabled(["idj-" + k for k in done], bool(on))
        except (ImportError, OSError, RuntimeError):
            _log.debug("bulk_set_enabled config sync failed", exc_info=True)
    return {"enabled": bool(on), "done": len(done), "failed": failed}


def unhealthy_keys() -> list[str]:
    """最近一次调用失败的插件 key（供一键停用坏插件）。"""
    return [k for k, v in health_snapshot().items()
            if isinstance(v, dict) and v.get("ok") is False]


def dedupe_existing() -> dict:
    """清理已并存的同插件 id 重复份（旧版升版遗留）。

    每组保留一份：优先已启用、脚本就绪、带版本号的；其余删除。
    只在管理页手动触发，不自动删。
    """
    reg = _read_registry()
    cfg_rows = _config_idj_rows()
    groups: dict[str, list[str]] = {}
    for key, r in reg.items():
        pid = str((r.get("site") or {}).get("id") or r.get("name") or key)
        groups.setdefault(pid, []).append(key)

    def _score(key: str) -> tuple:
        r = reg[key]
        row = cfg_rows.get("idj-" + key) or {}
        ready = os.path.exists(_script_path(key)) \
            and os.path.getsize(_script_path(key)) > 0
        return (bool(row.get("enabled", r.get("enabled"))), ready,
                bool((r.get("site") or {}).get("version")))

    removed = []
    for pid, keys in groups.items():
        if len(keys) < 2:
            continue
        keep = max(keys, key=_score)
        # 独立库标记转移到保留份（启用位已由 _score 优先保留已启用的）
        want_standalone = any(
            bool((cfg_rows.get("idj-" + k) or {}).get("standalone"))
            for k in keys)
        for key in keys:
            if key == keep:
                continue
            name = str(reg[key].get("name") or key)
            if remove_remote(key):
                removed.append(name)
        if want_standalone:
            _set_config_standalone("idj-" + keep, True)
    return {"removed": removed, "removed_count": len(removed)}


def clear_standalone() -> dict:
    """一键取消全部 idj 独立库标记（standalone）。"""
    try:
        from config import config as _cfg
        n = _cfg.clear_standalone(kind="idj")
    except (ImportError, OSError, RuntimeError):
        _log.debug("clear_standalone failed", exc_info=True)
        n = 0
    return {"cleared": int(n or 0)}


def _is_transient_sidecar_error(exc: BaseException | str) -> bool:
    """sidecar 队列拥堵/超时是调度问题，不是插件坏。

    这类失败不记 health.json：此前排队超时的插件全被记坏，ai_adult
    合成入选按健康冷却 10 分钟整批剔除，拥堵一次整库空十分钟。
    判定：SidecarBusy（入队截止）、TimeoutError（含 sidecar 读超时
    RunnerTimeoutError）、信封 message 里的超时/队列繁忙文案。
    """
    if isinstance(exc, TimeoutError):
        return True
    if type(exc).__name__ == "SidecarBusy":
        return True
    msg = str(exc).lower()
    return ("队列繁忙" in msg or "sidecarbusy" in msg
            or "timeout" in msg or "timed out" in msg
            or "超时" in msg)


def health_probe(keys: list[str] | None = None, *,
                 per_timeout: float = 10.0,
                 budget: float = 90.0, progress=None, stop=None) -> dict:
    """插件探活：并发=sidecar 池-1（默认 3 路，留 1 给前台）。

    旧实现串行逐个探，注释「sidecar 串行」已过时（进程池化后同插件
    不竞速、不同插件并行）。结果/skipped 按入参顺序返回；progress
    按完成数回调。预算到期/停止后未开始的记 skipped，不删除。
    search 返回 0 条算不健康（与 guoapp home 0 条同口径）。
    每条结果带 enabled/standalone/transient/reason（失败原因归类：
    超时/403/空数据/解析失败/其它）。本函数只探测不删除；管理端
    默认也不删除（2026-12-17 池田改口径：失败排最后不删除），
    仅显式 delete_failed=true 时才走旧自动删除判定。
    guoapp home 超时 15s（旧 30s，慢源拖满整轮；真机 p50≈10.7s）。
    idj search 默认超时 10s（旧 5s：实测 idj.json 55 个插件 8s
    口径过 21 个、5s 口径仅约 10 个，5s 把慢源大批误记失败）。
    """
    from concurrent.futures import ThreadPoolExecutor, as_completed
    reg = _read_registry()
    cfg_rows = _config_idj_rows()
    want = [str(k) for k in keys] if keys else list(reg.keys())
    deadline = time.monotonic() + budget
    if not want:
        return {"results": [], "skipped": [], "skipped_details": [],
                "ok_count": 0, "fail_count": 0}

    def _flags(key: str) -> dict:
        row = cfg_rows.get("idj-" + key) or {}
        return {"enabled": bool(row.get(
                    "enabled", (reg.get(key) or {}).get("enabled"))),
                "standalone": bool(row.get("standalone"))}
    # 有序进入：保证探活启动顺序与入参一致（结果可预期），进入后并行执行。
    gate = threading.Condition()
    gate_state = {"next": 0}

    def _one(index: int, key: str):
        with gate:
            while gate_state["next"] != index:
                gate.wait()
            gate_state["next"] += 1
            gate.notify_all()
        if key not in reg:
            return index, None, {"key": key, "name": key,
                                 "reason": "未安装，未删除"}
        if time.monotonic() >= deadline or (stop and stop.is_set()):
            return index, None, {
                "key": key,
                "name": str((reg.get(key) or {}).get("name") or key),
                "reason": "探测预算到期或已取消跳过，未删除"}
        source = {"id": "idj-" + key, "kind": "idj", "_script_key": key,
                  "name": reg[key].get("name") or key}
        # guoapp 模块同在 registry：用 home 判定（与 guoapp 健康检测
        # 同口径），不能用 idj search 口径误杀 home 正常/search 不通的
        # 模块——一键测试失败自动删除时尤其不能误删。
        engine = str((reg[key].get("site") or {}).get("engine") or "idj")
        t0 = time.monotonic()
        try:
            if engine == "guoapp":
                res = home(source, timeout=max(per_timeout, 15.0))
            else:
                res = search(source, "a", 1, timeout=per_timeout)
            rows = (res.get("items") or []) if isinstance(res, dict) \
                else (res or [])
            ms = int((time.monotonic() - t0) * 1000)
            if rows:
                return index, {"key": key, "name": source["name"],
                               "ok": True, "ms": ms,
                               "count": len(rows), "error": "", "reason": "",
                               "installed": True,
                               "transient": False, **_flags(key)}, None
            # 0 条算不健康（与 guoapp 一致）：_call 已按调用成功
            # 记了健康，这里覆盖为失败，ai_adult 冷却/一键停用
            # 才能认出这种「能调通但没数据」的坏插件。
            err = ("home" if engine == "guoapp" else "search") + " 无数据（0 条，源站可能拦截或暂无内容）"
            _record_health(key, False, ms, err,
                           "home" if engine == "guoapp" else "search")
            return index, {"key": key, "name": source["name"],
                           "ok": False, "ms": ms,
                           "count": 0, "error": err, "reason": "空数据",
                           "installed": True,
                           "transient": False, **_flags(key)}, None
        except (ValueError, OSError, RuntimeError, KeyError, TypeError) as exc:
            _log.debug("idj health probe failed: %s", key, exc_info=True)
            return index, {"key": key, "name": source["name"], "ok": False,
                           "ms": int((time.monotonic() - t0) * 1000),
                           "count": 0, "error": str(exc)[:160],
                           "reason": failure_reason(str(exc)),
                           "installed": True,
                           # 队列拥堵/超时是调度问题不是插件坏：
                           # 健康失败自动删除时跳过这类，避免误删好源。
                           "transient": _is_transient_sidecar_error(exc),
                           **_flags(key)}, None

    outcomes: dict[int, tuple] = {}
    done = 0
    with ThreadPoolExecutor(max_workers=probe_workers(len(want)),
                            thread_name_prefix="idj-probe") as ex:
        futures = [ex.submit(_one, i, k) for i, k in enumerate(want)]
        for fut in as_completed(futures):
            index, result, skipped_key = fut.result()
            outcomes[index] = (result, skipped_key)
            done += 1
            if progress:
                progress(done, len(want))
    results, skipped, skipped_details = [], [], []
    for i in range(len(want)):
        result, skipped_detail = outcomes[i]
        if result is not None:
            results.append(result)
        if skipped_detail is not None:
            skipped.append(skipped_detail["key"])
            skipped_details.append(skipped_detail)
    flush_health()  # 延时/失败原因立即落盘，重启后排序不丢
    return {"results": results, "skipped": skipped,
            "skipped_details": skipped_details,
            "ok_count": sum(1 for r in results if r["ok"]),
            "fail_count": sum(1 for r in results if not r["ok"])}


def _site(source: dict) -> dict:
    """providers source → sidecar site（脚本就绪性检查）。"""
    key = source.get("_script_key") or ""
    r = _read_registry().get(key) or {}
    site = dict(r.get("site") or {})
    if _is_live_plugin(site):
        raise RuntimeError("电视直播模块已移除")
    # 一律用当前 state 目录的绝对路径：旧 registry（相对路径）迁移后也能播。
    site["script"] = _script_path(key)
    site.setdefault("permissions", {})
    spath = _script_path(key)
    if not os.path.exists(spath):
        raise RuntimeError(f"idj 插件脚本缺失 {spath}")
    return site


def export_payload(rows: list[dict]) -> tuple[list[dict], dict[str, str]]:
    """导出资源站用的 idj 附件：registry site 元数据 + 脚本 base64。

    跨设备导入时脚本正文必须一起带走，否则只有 ``idj://key`` 空壳。
    """
    reg = _read_registry()
    out: list[dict] = []
    scripts: dict[str, str] = {}
    for row in rows:
        item = dict(row)
        key = str(item.get("_script_key") or "")
        _site0 = dict((reg.get(key) or {}).get("site") or {}) if key else {}
        if _is_live_plugin(item, _site0):
            continue
        if key:
            item["site"] = _site0
            spath = _script_path(key)
            try:
                if os.path.exists(spath) and os.path.getsize(spath) <= _MAX_SCRIPT:
                    scripts[key] = base64.b64encode(
                        Path(spath).read_bytes()).decode()
            except OSError:
                _log.debug("export idj script failed: %s", key, exc_info=True)
        out.append(item)
    return out, scripts


def import_payload(rows: list[dict], scripts: dict[str, str]) -> int:
    """从导出的 ``{idj_sources, idj_scripts}`` 恢复脚本与 registry 条目。"""
    if not isinstance(scripts, dict):
        return 0
    reg = _read_registry()
    by_key = {str(r.get("_script_key") or ""): r for r in rows if isinstance(r, dict)}
    restored = 0
    for key, b64 in scripts.items():
        row = by_key.get(str(key))
        if not row or not isinstance(b64, str):
            continue
        if _is_live_plugin(row, row.get("site") or {}):
            continue
        try:
            data = base64.b64decode(b64, validate=True)
        except (ValueError, TypeError):
            _log.debug("idj import: bad base64 for %s", key, exc_info=True)
            continue
        if not data or len(data) > _MAX_SCRIPT:
            continue
        try:
            Path(_SUB_DIR).mkdir(parents=True, exist_ok=True)
            Path(_script_path(str(key))).write_bytes(data)
        except OSError:
            _log.warning("idj import: write script failed: %s", key, exc_info=True)
            continue
        site = dict(row.get("site") or {})
        site.update({
            "engine": str(site.get("engine") or "idj"),
            "script": _script_path(str(key)),
            "id": site.get("id") or row.get("id") or f"idj-{key}",
            "name": site.get("name") or row.get("name") or str(key),
            "entry": site.get("entry") or "main.js",
            "permissions": site.get("permissions") or row.get("permissions") or {},
            "settings": site.get("settings") or row.get("settings") or {},
            "type": row.get("type") or site.get("type") or "video",
            "adult": bool(row.get("adult", site.get("adult", False))),
        })
        # 来源随 site 导出/恢复；旧导出无来源记录时如实标恢复导入，
        # 不编造原始订阅。
        _origin = _normalize_origin(site.get("origin")) or {
            "kind": "restore", "name": "配置导入恢复"}
        site["origin"] = dict(_origin)
        reg[str(key)] = {
            "key": str(key),
            "name": row.get("name") or site["name"],
            "script": _script_path(str(key)),
            "enabled": bool(row.get("enabled", True)),
            "site": site,
            "origin": _origin,
        }
        restored += 1
    if restored:
        _write_registry(reg)
    return restored


def _call(source: dict, method: str, arg: dict | None = None,
          timeout: float | None = None):
    import drpy
    site = _site(source)
    # 超时按方法分级（P1-D8），与 drpy._call 同口径。调用方显式给 timeout
    # 时优先（idj 可播过滤用短超时做 sidecar 内超时，见 hls_race
    # _filter_idj_playable：asyncio.wait_for 只取消等待方不取消 sidecar
    # 线程，超时的 play() 会一直占着串行锁拖垮后续线路）。
    _timeout = timeout if timeout is not None else drpy._METHOD_TIMEOUTS.get(
        method, drpy._DEFAULT_CALL_TIMEOUT)
    key = str(source.get("_script_key") or "")
    t0 = time.monotonic()
    try:
        out = drpy._sidecar.call({
            "engine": str(site.get("engine") or "idj"),
            "site": site,
            "method": method,
            "args": [arg or {}],
        }, timeout=_timeout)
    except (ValueError, OSError, RuntimeError, KeyError, TypeError) as exc:
        # 队列拥堵/超时不记插件坏（不触发 ai_adult 健康冷却误伤），
        # 其余失败照常记 health.json。
        if not _is_transient_sidecar_error(exc):
            _record_health(key, False, (time.monotonic() - t0) * 1000,
                           str(exc), method)
        raise
    # sidecar 宿主（idj_host/guoapp_host）统一回信封 {ok, result|message}，
    # 此前没解包：调用方按 {items}/{streams} 取值永远取到空，表现为
    # guoapp 健康检测全失败「home 无数据」、独立库/搜索无数据、播放无流；
    # ok=false 也被当成功记健康。统一在这里解包，失败带具体原因抛错。
    if isinstance(out, dict) and "ok" in out and (
            "result" in out or "message" in out):
        if not out.get("ok"):
            msg = str(out.get("message") or "插件调用失败")
            if not _is_transient_sidecar_error(msg):
                _record_health(key, False, (time.monotonic() - t0) * 1000,
                               msg, method)
            raise RuntimeError(msg)
        out = out.get("result")
    _record_health(key, True, (time.monotonic() - t0) * 1000, "", method)
    return out


def source_key(source: dict) -> str:
    return "idj:" + str(source.get("_script_key") or source.get("id") or "")


def search(source: dict, keyword: str, page: int = 1,
           timeout: float | None = None) -> dict:
    return _call(source, "search", {"keyword": keyword, "page": int(page)},
                 timeout=timeout)


def home(source: dict, timeout: float | None = None) -> dict:
    return _call(source, "home", {}, timeout=timeout)


def category(source: dict, tid: str, page: int = 1, filters=None,
             timeout: float | None = None) -> dict:
    return _call(source, "category",
                 {"id": tid, "page": int(page), "filters": filters or {}},
                 timeout=timeout)


def detail(source: dict, vod_id: str) -> dict:
    return _call(source, "detail", {"id": vod_id})


def play(source: dict, play_id: str, flag: str = "",
         series_id: str = "", timeout: float | None = None) -> dict:
    # 上游 play() 契约（iDuanJu iOS PluginProviders.swift:690、Android
    # PluginVideo.kt:308）：id=剧集 id、episodeId=分集 id。旧实现把分集
    # id 同时当 id 传，只读 id 的插件（如帝果）会拿错剧集而解不出流。
    return _call(source, "play",
                 {"episodeId": play_id, "id": series_id or play_id,
                  "line": flag}, timeout=timeout)


def shutdown():
    import drpy
    drpy.shutdown()
