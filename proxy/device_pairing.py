# -*- coding: utf-8 -*-
"""设备配对（安卓客户端免飞牛登录直连 fnStream）。

管理员在管理台选定飞牛账号生成 8 位配对码（5 分钟、一次一用），
设备凭码换取设备令牌；令牌绑定生成配对码时选定的账号，请求时
由中间件校验并注入该账号身份（见 app_middleware / fnusers.resolve），
成人/无权限隔离继续走既有 account_can_see，不绕过。

安全口径：
- 配对码无歧义字符集、secrets 生成，内存只存 SHA-256 哈希，
  同账号生成新码使旧未用码失效，错码限频（同 IP 连续失败锁定、
  码被猜多次即作废）。
- 设备令牌 secrets 生成，落盘只存 SHA-256 哈希
  （state/device_pairing.json，原子写 0600）；撤销立即生效。
- 配对码/设备令牌/trim token 不进日志（本模块日志不带其值）。
"""
from __future__ import annotations

import hashlib
import hmac
import os
import secrets
import threading
import time
from pathlib import Path

import fnusers as fnusersmod
import statejson as _statejson
from fnlog import get_logger

_log = get_logger("device_pairing")

CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"  # 无 I/O/0/1 歧义字符
CODE_LEN = 8
CODE_TTL_SECONDS = 300
# 码被猜多次即作废：任一未过期码累计承受的错码次数上限。
# 错码无法归属到具体某张码，故计入全部未过期码（fail-closed，
# 管理员重新生成即可）；IP 锁定另防单点爆破。
CODE_MAX_GUESSES = 10
IP_MAX_FAILURES = 5
IP_LOCKOUT_SECONDS = 300
_IP_FAILURES_MAX = 4096
_LAST_SEEN_WRITE_INTERVAL = 60.0

DEVICE_TOKEN_HEADER = "x-fnstream-device-token"
PAIR_PATH = "/v/api/ext/device/pair"
DEVICE_API_PREFIX = "/v/api/ext/device/api/v1"
DEVICE_MEDIA_PREFIX = "/v/api/ext/device/media"
# 在线海报原路径 /online/<tok>.jpg 不在 /v 下：fnOS 网关只保证
# /v 路由到 trim_media.sock，安卓直连 /online 可能不达 fnStream
# （真机登录/播放走 /v 正常、海报一直转）。设备模式海报改走
# /v/api/ext/device/online/<tok>.jpg，服务端重写回 /online 路由，
# 且必须带有效设备令牌（撤销即 401），不放宽为无令牌可取。
DEVICE_ONLINE_PREFIX = "/v/api/ext/device/online"
# 绑定账号现状短缓存：海报墙/分片高频请求此前每请求在全局锁内
# 打开官方 SQLite 全表列账号，60 并发 p50 20ms+ 串行排队。
# 设备撤销仍每请求查设备表（不缓存）立即生效；账号缓存以官方
# 库文件 (mtime_ns,size)（含 -wal）为失效键，账号删除/停用/
# 管理员标记一改库文件即失效重查，不牺牲即时性；TTL 只兜底
# 文件指纹不变的极端情况。
_ACCOUNT_CACHE_TTL = 30.0
_account_cache: dict[str, tuple] = {}
# 脱敏诊断计数（不带令牌/账号名）：区分鉴权拒绝与缓存命中。
_diag = {"auth_ok": 0, "auth_reject": 0, "account_cache_hit": 0,
         "account_cache_miss": 0}

_lock = threading.RLock()
# code_hash -> {account_guid, expires_at, guesses}
_codes: dict[str, dict] = {}
# ip -> {count, locked_until, last_at}
_ip_failures: dict[str, dict] = {}
# 落盘缓存：(path, mtime_ns, size) 变化才重读；撤销/配对即时更新内存+落盘。
_store_cache: dict = {"key": None, "data": None}


def state_path() -> Path:
    env = os.environ.get("FNM_STATE_DIR")
    base = Path(env) if env else \
        Path(__file__).resolve().parent.parent / "state"
    return base / "device_pairing.json"


def _hash(value: str) -> str:
    return hashlib.sha256((value or "").encode("utf-8")).hexdigest()


def _now(now: float | None) -> float:
    return time.time() if now is None else float(now)


def _empty_store() -> dict:
    return {"version": 1, "devices": []}


def _load_locked() -> dict:
    """读设备表（调用方持 _lock）。文件损坏 fail-closed 回空表
    （statejson 已把损坏件隔离保留），全部设备令牌随之失效。"""
    path = state_path()
    try:
        st = path.stat()
        key = (str(path), st.st_mtime_ns, st.st_size)
    except OSError:
        key = (str(path), None, None)
    if _store_cache.get("key") == key and _store_cache.get("data") is not None:
        return _store_cache["data"]
    data = _statejson.read_json(path, default=None, want_dict=True)
    if not isinstance(data, dict) or not isinstance(data.get("devices"), list):
        if key[1] is not None:
            _log.warning("device_pairing store unreadable, devices fail closed")
        data = _empty_store()
    else:
        data = {"version": 1,
                "devices": [d for d in data["devices"]
                            if isinstance(d, dict)]}
    _store_cache["key"] = key
    _store_cache["data"] = data
    return data


def _save_locked(data: dict) -> None:
    """原子写 0600（调用方持 _lock）；失败上抛由调用方回滚内存。"""
    path = state_path()
    _statejson.atomic_write_json(path, data, mode=_statejson.MODE_PRIVATE)
    try:
        st = path.stat()
        _store_cache["key"] = (str(path), st.st_mtime_ns, st.st_size)
    except OSError:
        _log.debug("device_pairing stat after save failed", exc_info=True)
        _store_cache["key"] = None
    _store_cache["data"] = data


def _prune_codes_locked(now: float) -> None:
    expired = [h for h, c in _codes.items()
               if float(c.get("expires_at") or 0) <= now]
    for h in expired:
        _codes.pop(h, None)


def _prune_ip_locked(now: float) -> None:
    stale = [ip for ip, e in _ip_failures.items()
             if float(e.get("locked_until") or 0) <= now
             and now - float(e.get("last_at") or 0) > IP_LOCKOUT_SECONDS]
    for ip in stale:
        _ip_failures.pop(ip, None)
    while len(_ip_failures) > _IP_FAILURES_MAX:
        oldest = min(_ip_failures,
                     key=lambda ip: float(
                         _ip_failures[ip].get("last_at") or 0))
        _ip_failures.pop(oldest, None)


def account_by_guid(account_guid: str) -> dict | None:
    """以官方库现状复核账号（list_users 只列 status=1 正常账号）：
    账号删除/停用即查不到，is_admin 以官方库为准。"""
    guid = str(account_guid or "")
    if not guid:
        return None
    for user in fnusersmod.list_users():
        if str(user.get("guid") or "") == guid:
            return {"guid": guid,
                    "name": str(user.get("name") or ""),
                    "is_admin": bool(user.get("is_admin"))}
    return None


def _official_db_fingerprint() -> tuple | None:
    db_dir = fnusersmod._db_dir()
    if not db_dir:
        return None
    out = []
    for name in ("trimmedia.db", "trimmedia.db-wal"):
        try:
            st = os.stat(os.path.join(db_dir, name))
            out.append((st.st_mtime_ns, st.st_size))
        except OSError:
            out.append(None)
    return tuple(out)


def _account_by_guid_cached(account_guid: str, ts: float) -> dict | None:
    guid = str(account_guid or "")
    fp = _official_db_fingerprint()
    hit = _account_cache.get(guid)
    if fp is not None and hit is not None and hit[0] == fp \
            and ts - hit[1] < _ACCOUNT_CACHE_TTL:
        _diag["account_cache_hit"] += 1
        return dict(hit[2]) if hit[2] is not None else None
    _diag["account_cache_miss"] += 1
    account = account_by_guid(guid)
    if fp is not None:
        if len(_account_cache) > 256:
            _account_cache.clear()
        _account_cache[guid] = (
            fp, ts, dict(account) if account else None)
    return account


def device_diag() -> dict:
    """设备鉴权诊断计数快照（脱敏，无令牌/账号信息）。"""
    return {**_diag, "account_cache_ttl_s": _ACCOUNT_CACHE_TTL,
            "account_cached": len(_account_cache)}


def list_accounts() -> list[dict]:
    return [{"guid": str(u.get("guid") or ""),
             "name": str(u.get("name") or ""),
             "is_admin": bool(u.get("is_admin"))}
            for u in fnusersmod.list_users() if u.get("guid")]


def generate_code(account_guid: str,
                  now: float | None = None) -> tuple[str, int] | None:
    """为选定账号生成配对码；账号不存在回 None。
    同账号旧未用码立即失效。返回 (code, expires_in)。"""
    account = account_by_guid(account_guid)
    if account is None:
        return None
    ts = _now(now)
    code = "".join(secrets.choice(CODE_ALPHABET) for _ in range(CODE_LEN))
    with _lock:
        _prune_codes_locked(ts)
        for h in [h for h, c in _codes.items()
                  if c.get("account_guid") == account["guid"]]:
            _codes.pop(h, None)
        _codes[_hash(code)] = {
            "account_guid": account["guid"],
            "expires_at": ts + CODE_TTL_SECONDS,
            "guesses": 0,
        }
    _log.info("device pairing code generated for account guid=%s",
              account["guid"][:8])
    return code, CODE_TTL_SECONDS


def _record_failure_locked(ip: str, now: float) -> None:
    _prune_ip_locked(now)
    entry = _ip_failures.setdefault(
        ip, {"count": 0, "locked_until": 0.0, "last_at": now})
    entry["count"] = int(entry.get("count") or 0) + 1
    entry["last_at"] = now
    if entry["count"] >= IP_MAX_FAILURES:
        entry["locked_until"] = now + IP_LOCKOUT_SECONDS
    # 码被猜多次即作废：错码计入全部未过期码。
    _prune_codes_locked(now)
    for h in list(_codes):
        _codes[h]["guesses"] = int(_codes[h].get("guesses") or 0) + 1
        if _codes[h]["guesses"] >= CODE_MAX_GUESSES:
            _codes.pop(h, None)


def _ip_locked_locked(ip: str, now: float) -> bool:
    entry = _ip_failures.get(ip)
    if not entry:
        return False
    if float(entry.get("locked_until") or 0) > now:
        return True
    if entry.get("locked_until"):
        # 锁定到期：计数清零，给新的机会窗口。
        entry["count"] = 0
        entry["locked_until"] = 0.0
    return False


def _clean_device_name(raw) -> str:
    name = "".join(ch for ch in str(raw or "")
                   if ch.isprintable()).strip()[:64]
    return name or "未命名设备"


class PairError(Exception):
    """配对失败（msg 直接回客户端，中文且不泄露账号信息）。"""


def pair(code: str, device_name: str, ip: str,
         now: float | None = None) -> dict:
    """凭配对码换设备令牌。成功返回
    {device_token, account_name, is_admin}；失败抛 PairError。"""
    ts = _now(now)
    normalized = "".join(str(code or "").split()).replace("-", "").upper()
    ip_key = str(ip or "unknown")
    with _lock:
        if _ip_locked_locked(ip_key, ts):
            raise PairError("尝试次数过多，请稍后再试")
        _prune_codes_locked(ts)
        entry = _codes.get(_hash(normalized)) if normalized else None
        if entry is None:
            _record_failure_locked(ip_key, ts)
            raise PairError("配对码无效或已过期")
        # 一次一用：无论后续成败先消费，防重放/并发双换。
        code_hash = _hash(normalized)
        _codes.pop(code_hash, None)
        account = account_by_guid(str(entry.get("account_guid") or ""))
        if account is None:
            _record_failure_locked(ip_key, ts)
            raise PairError("配对码无效或已过期")
        token = secrets.token_urlsafe(32)
        device = {
            "id": secrets.token_hex(8),
            "name": _clean_device_name(device_name),
            "account_guid": account["guid"],
            "account_name": account["name"],
            "token_hash": _hash(token),
            "created_at": int(ts),
            "last_seen_at": int(ts),
            "revoked": False,
            "revoked_at": 0,
        }
        data = _load_locked()
        data["devices"].append(device)
        try:
            _save_locked(data)
        except OSError:
            _log.warning("device pairing save failed", exc_info=True)
            data["devices"].remove(device)
            # 落盘失败恢复配对码，设备可重试（未过期才恢复）。
            if float(entry.get("expires_at") or 0) > ts:
                _codes[code_hash] = entry
            raise PairError("配对失败，请稍后重试") from None
        _ip_failures.pop(ip_key, None)
    _log.info("device paired id=%s account guid=%s",
              device["id"], account["guid"][:8])
    return {"device_token": token,
            "account_name": account["name"],
            "is_admin": account["is_admin"]}


def authenticate(token: str, now: float | None = None) -> dict | None:
    """校验设备令牌并复核绑定账号现状。成功返回
    {device_id, device_name, account:{known,guid,name,is_admin}}；
    无/伪造/已撤销/账号已删除停用一律 None。

    锁只罩设备表查找与节流落盘；官方账号库查询移出全局锁并
    短缓存（见 _ACCOUNT_CACHE_TTL），海报墙并发不再串行查库。
    设备撤销不走缓存：查账号后回锁复核 revoked，撤销立即生效。
    """
    raw = str(token or "").strip()
    if not raw or len(raw) > 256:
        _diag["auth_reject"] += 1
        return None
    ts = _now(now)
    token_hash = _hash(raw)
    with _lock:
        device = None
        for candidate in _load_locked()["devices"]:
            stored = str(candidate.get("token_hash") or "")
            if stored and hmac.compare_digest(stored, token_hash):
                device = dict(candidate)
                break
    if device is None or device.get("revoked"):
        _diag["auth_reject"] += 1
        return None
    account = _account_by_guid_cached(
        str(device.get("account_guid") or ""), ts)
    if account is None:
        _diag["auth_reject"] += 1
        return None
    with _lock:
        data = _load_locked()
        current = None
        for candidate in data["devices"]:
            if str(candidate.get("id") or "") == str(device.get("id") or ""):
                current = candidate
                break
        if current is None or current.get("revoked"):
            _diag["auth_reject"] += 1
            return None
        # 最后活跃节流落盘：高频分片请求不每请求写文件。
        if ts - float(current.get("last_seen_at") or 0) \
                >= _LAST_SEEN_WRITE_INTERVAL:
            current["last_seen_at"] = int(ts)
            try:
                _save_locked(data)
            except OSError:
                _log.debug("device last_seen save failed", exc_info=True)
    _diag["auth_ok"] += 1
    return {
        "device_id": str(device.get("id") or ""),
        "device_name": str(device.get("name") or ""),
        "account": {"known": True, "guid": account["guid"],
                    "name": account["name"],
                    "is_admin": account["is_admin"]},
    }


def list_devices() -> list[dict]:
    """已配对设备列表（不含令牌哈希）；账号名以官方库现状为准，
    账号已删时回落配对时快照并标 account_missing。"""
    accounts = {a["guid"]: a for a in list_accounts()}
    with _lock:
        devices = [dict(d) for d in _load_locked()["devices"]]
    out = []
    for d in devices:
        guid = str(d.get("account_guid") or "")
        account = accounts.get(guid)
        out.append({
            "id": str(d.get("id") or ""),
            "name": str(d.get("name") or ""),
            "account_guid": guid,
            "account_name": (account or {}).get("name")
                            or str(d.get("account_name") or ""),
            "is_admin": bool((account or {}).get("is_admin")),
            "account_missing": account is None,
            "created_at": int(d.get("created_at") or 0),
            "last_seen_at": int(d.get("last_seen_at") or 0),
            "revoked": bool(d.get("revoked")),
            "revoked_at": int(d.get("revoked_at") or 0),
        })
    out.sort(key=lambda d: d["created_at"], reverse=True)
    return out


def revoke(device_id: str, now: float | None = None) -> bool:
    """撤销设备（立即生效）；设备不存在回 False，已撤销回 True。"""
    ts = _now(now)
    target = str(device_id or "")
    if not target:
        return False
    with _lock:
        data = _load_locked()
        for device in data["devices"]:
            if str(device.get("id") or "") != target:
                continue
            if device.get("revoked"):
                return True
            device["revoked"] = True
            device["revoked_at"] = int(ts)
            try:
                _save_locked(data)
            except OSError:
                _log.warning("device revoke save failed", exc_info=True)
                device["revoked"] = False
                device["revoked_at"] = 0
                return False
            _log.info("device revoked id=%s", target)
            return True
    return False


def rewrite_device_path(path: str) -> str | None:
    """设备前缀 -> 既有路由路径；非设备数据前缀回 None，
    路径穿越/反斜杠等非法形态回 ""（调用方拒绝）。"""
    for prefix, target in ((DEVICE_API_PREFIX, "/v/api/v1"),
                           (DEVICE_MEDIA_PREFIX, "/v/media"),
                           (DEVICE_ONLINE_PREFIX, "/online")):
        if path == prefix:
            return target
        if path.startswith(prefix + "/"):
            rest = path[len(prefix):]
            segments = rest.split("/")
            if any(seg in (".", "..") or "\\" in seg
                   or any(ord(ch) < 32 for ch in seg)
                   for seg in segments):
                return ""
            return target + rest
    return None


def _reset_for_test() -> None:
    with _lock:
        _codes.clear()
        _ip_failures.clear()
        _store_cache["key"] = None
        _store_cache["data"] = None
        _account_cache.clear()
        for k in _diag:
            _diag[k] = 0
