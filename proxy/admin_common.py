"""管理 API 公共鉴权（阶段 3 从 admin_api.py 拆出）。

令牌提取、登录限流、写接口鉴权门、会话 cookie。各域路由模块
（admin_cache 等）与 admin_api 共用，避免循环导入。
"""
from __future__ import annotations

from fastapi.responses import JSONResponse
from fastapi import Request

import httpx

import admin_auth as admin_authmod
from fnlog import get_logger

_log = get_logger("app")

_ADMIN_LOGIN_LIMITER = admin_authmod.LoginAttemptLimiter()

def _admin_token_from_request(request: Request) -> str:
    """从请求里取管理令牌：Authorization: Bearer <token> 优先，
    其次 x-fnmedia-admin-token 头；永不从 query 取（会进访问日志）。"""
    auth = request.headers.get("authorization", "")
    if auth:
        parts = auth.split(None, 1)
        if len(parts) == 2 and parts[0].lower() == "bearer":
            return parts[1].strip()
    return (request.headers.get("x-fnmedia-admin-token", "") or "").strip()


class AdminDenied(Exception):
    def __init__(self, code: int, message: str, data: dict):
        super().__init__(message)
        self.code = code
        self.data = data


class AdminDenied(Exception):
    def __init__(self, code: int, message: str, data: dict):
        super().__init__(message)
        self.code = code
        self.data = data


async def admin_denied_response(request: Request, exc: AdminDenied):
    return JSONResponse({"code": exc.code, "msg": str(exc), "data": exc.data},
                        status_code=exc.code)


_SESSION_COOKIE = 'fnmedia_admin_session'
_SESSION_PATH = '/v/api/ext'





def _set_session(request, response, token, remember):
    response.headers['Cache-Control'] = 'no-store'
    forwarded_proto = request.headers.get('x-forwarded-proto', '').split(',', 1)[0].strip().lower()
    secure = request.url.scheme == 'https' or forwarded_proto == 'https'
    response.set_cookie(_SESSION_COOKIE, admin_authmod.issue_session(token),
                        max_age=admin_authmod.SESSION_SECONDS if remember else None,
                        path=_SESSION_PATH, secure=secure, httponly=True, samesite='strict')


async def _require_admin(request: Request):
    """校验失败必须抛出异常才能中止 FastAPI 的依赖解析。"""
    from app import config
    candidate = _admin_token_from_request(request)
    # Sec-Fetch-Site 只拒显式 cross-site（issue #28/#21）：部分浏览器/
    # 代理不带此头，硬性要求 same-origin 会让有效会话 cookie 用不上；
    # cookie 本身 SameSite=strict，CSRF 防护不受影响。
    if not candidate and request.headers.get('x-fnmedia-ui') == '1' and \
            request.headers.get('sec-fetch-site') != 'cross-site' and \
            config.valid_admin_session(request.cookies.get(_SESSION_COOKIE, '')):
        return None
    ip = _admin_client_key(request)
    limiter = _admin_limiter_from_config()
    locked, remaining = limiter.is_locked(ip, candidate)
    if locked:
        raise AdminDenied(429, "登录尝试过多，请稍后再试",
                          {"retry_after_seconds": int(remaining) + 1})
    ok, reason = config.verify_admin_token(candidate)
    if ok:
        limiter.record_success(ip, candidate)
        return None
    limiter.record_failure(ip, candidate)
    msg = {"empty": "需要管理令牌登录",
           "expired": "令牌已过期，请重新生成",
           "no_token_configured": "未配置管理令牌"}.get(reason, "令牌不正确")
    raise AdminDenied(401, msg, {"ok": False, "reason": reason})


async def _require_admin_write(request: Request):
    """P0-2 写接口鉴权门（2026-12-05 owner 重新决定上锁，取代 2026-11-09
    “不加鉴权”的决定）。GET/HEAD/OPTIONS 只读放行；登录接口放行；
    其余方法须带有效管理令牌。"""
    if request.url.path == "/v/api/ext/admin/login":
        return None
    if request.method == "POST" and request.url.path in (
            "/v/api/ext/device/pair", "/v/api/ext/device/tmdb"):
        # tmdb 补全：设备令牌鉴权在中间件+端点内完成，
        # 不用管理令牌（安卓不保存管理令牌）。
        # 设备配对换令牌：无管理令牌，凭管理员生成的配对码 +
        # 错码限频守门（device_pairing）；仅此确切路径/方法放行。
        return None
    if request.url.path == "/v/api/ext/admin/token/display":
        # 显示安装生成的随机令牌：端点内校验未被修改过才返回。
        return None
    if request.method in ("GET", "HEAD", "OPTIONS"):
        return None
    return await _require_admin(request)




def _admin_client_key(request: Request) -> str:
    """限流键用客户端 IP：X-Forwarded-For 首跳（飞牛前置代理场景），
    否则取直连对端地址；拿不到时用 "unknown"（仍有令牌指纹键兜底）。"""
    xff = request.headers.get("x-forwarded-for", "")
    if xff:
        return xff.split(",")[0].strip() or "unknown"
    try:
        if request.client and request.client.host:
            return request.client.host
    except Exception:
        _log.debug("_admin_client_key failed", exc_info=True)
        pass
    return "unknown"


def _admin_limiter_from_config():
    """按当前配置刷新限流阈值（计数不清零）。"""
    # 限流器单例经 app 重导出（测试 patch 点 appmod._ADMIN_LOGIN_LIMITER），
    # 每次现取，保证 patch 与生产是同一个对象。
    from app import _ADMIN_LOGIN_LIMITER as limiter, config  # noqa: E402
    cfg = config.get()
    limiter.configure(
        cfg.get("admin_auth_max_failures") or admin_authmod.DEFAULT_MAX_FAILURES,
        cfg.get("admin_auth_lockout_seconds") if cfg.get("admin_auth_lockout_seconds") is not None else admin_authmod.DEFAULT_LOCKOUT_SECONDS,
        cfg.get("admin_auth_window_seconds") or admin_authmod.DEFAULT_WINDOW_SECONDS)
    return limiter


# 第三方插件权限声明：idj/guoapp/drpy 插件是订阅来的 JS 代码，会在
# 降权 sidecar（nobody）里执行。导入/安装前必须由用户显式确认
# ack_plugin_risk=true，服务端未收到确认返回 428 + 本清单，
# 防止误点/脚本批量导入时无声授予代码执行。
PLUGIN_PERMISSIONS = [
    "执行订阅来源提供的 JavaScript 代码（降权用户 nobody，非 root）",
    "访问网络（包括局域网地址），请求由插件代码决定",
    "读写插件自己的状态目录与临时目录",
    "占用 CPU/内存（有堆上限与调用超时）",
]


def _plugin_ack_gate(body) -> JSONResponse | None:
    if isinstance(body, dict) and body.get("ack_plugin_risk") is True:
        return None
    return JSONResponse(
        {"code": 428,
         "msg": "导入第三方插件前请确认权限声明",
         "data": {"permissions": PLUGIN_PERMISSIONS,
                  "ack_field": "ack_plugin_risk"}},
        status_code=428)


def _heal_fetch(url: str, allow_insecure_tls: bool = False):
    """域名自愈抓取：默认严格校验 TLS。

    证书校验失败时只有调用方显式 allow_insecure_tls=True（用户确认
    该源是自签/断链）才退回 verify=False 重试，并把 insecure 标记
    返回给上层提示；否则直接抛错让该候选失败，中间人无法靠伪造
    证书把自愈结果劫持到假域名。不带任何凭据。
    返回 (status, text, insecure_used)。
    """
    import ssl as _ssl
    with httpx.Client(timeout=12, verify=True, trust_env=False) as c:
        try:
            r = c.get(url, headers={"User-Agent": "Mozilla/5.0"})
            return r.status_code, r.text, False
        except httpx.ConnectError as exc:
            ctx = getattr(exc, "__context__", None)
            ssl_err = isinstance(ctx, _ssl.SSLError) or \
                "certificate" in str(exc).lower() or "ssl" in str(exc).lower()
            if not ssl_err or not allow_insecure_tls \
                    or not url.lower().startswith("https://"):
                raise
            _log.warning("heal fetch TLS 校验失败，用户已确认不安全重试: %s", url)
            with httpx.Client(timeout=12, verify=False,
                              trust_env=False) as c2:
                r = c2.get(url, headers={"User-Agent": "Mozilla/5.0"})
                return r.status_code, r.text, True


def clean_source_id_list(raw, known: set, limit: int = 500) -> list:
    """源 id 列表校验（置顶/拖拽序/导入 meta 共用口径）：
    只保留已知 id、去重保序、上限 limit；非列表一律空。"""
    out: list[str] = []
    if not isinstance(raw, list):
        return out
    for sid in raw[:10000]:
        sid_s = str(sid or "").strip()
        if sid_s in known and sid_s not in out:
            out.append(sid_s)
            if len(out) >= limit:
                break
    return out


def clean_source_tags(raw, known: set) -> dict:
    """每源标签校验：只保留已知 id；每源 ≤8 个标签、每标签
    ≤24 字（截断）、去重保序、去空白；空标签列表不落盘。"""
    out: dict[str, list[str]] = {}
    if not isinstance(raw, dict):
        return out
    for sid, tags in raw.items():
        sid_s = str(sid or "").strip()
        if sid_s not in known or not isinstance(tags, list):
            continue
        cleaned: list[str] = []
        for tag in tags:
            t = str(tag or "").strip()[:24]
            if t and t not in cleaned:
                cleaned.append(t)
                if len(cleaned) >= 8:
                    break
        if cleaned:
            out[sid_s] = cleaned
    return out


def _sync_guoapp_live_source() -> None:
    """存量已装 guoapp zhibo 补登记直播托管订阅；公开构建无此模块时跳过。"""
    try:
        import guoapp as _guo
        _guo.sync_live_source()
    except (ImportError, AttributeError, TypeError, ValueError,
            OSError, RuntimeError):
        _log.debug("guoapp zhibo live sync failed", exc_info=True)
