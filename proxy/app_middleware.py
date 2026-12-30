"""中间件/透传（阶段 3 从 app.py 拆出）。"""
from __future__ import annotations

import asyncio
import json
import time
import urllib.parse

from fastapi import Request
from fastapi.responses import JSONResponse, Response, StreamingResponse

import device_pairing as _devicepairing
import foreground as _fg
from fnlog import get_logger

_log = get_logger("app")


class _AppProxy:
    """经 app 模块全局解析（测试 patch app.config 等仍生效）。"""

    def __init__(self, name):
        object.__setattr__(self, "_name", name)

    def _target(self):
        import app as _app
        return getattr(_app, object.__getattribute__(self, "_name"))

    def __getattr__(self, item):
        return getattr(self._target(), item)

    def __call__(self, *a, **kw):
        return self._target()(*a, **kw)

    def __float__(self):
        return float(self._target())

    def __int__(self):
        return int(self._target())

    def __add__(self, other):
        return self._target() + other

    def __radd__(self, other):
        return other + self._target()

    def __sub__(self, other):
        return self._target() - other

    def __rsub__(self, other):
        return other - self._target()

    def __mul__(self, other):
        return self._target() * other

    def __rmul__(self, other):
        return other * self._target()

    def __lt__(self, other):
        return self._target() < other

    def __le__(self, other):
        return self._target() <= other

    def __gt__(self, other):
        return self._target() > other

    def __ge__(self, other):
        return self._target() >= other

    def __eq__(self, other):
        return self._target() == other

    def __hash__(self):
        return hash(self._target())

    def __contains__(self, item):
        return item in self._target()

    def __getitem__(self, item):
        return self._target()[item]

    def __setitem__(self, item, value):
        self._target()[item] = value

    def __delitem__(self, item):
        del self._target()[item]

    def __iter__(self):
        return iter(self._target())

    def __len__(self):
        return len(self._target())

    def __bool__(self):
        return bool(self._target())

    def __str__(self):
        return str(self._target())

    def __repr__(self):
        return repr(self._target())

    def __format__(self, spec):
        return format(self._target(), spec)



ONLINE_PREFIX = "/v/media/online"
_ACCESS_SLOW_MS = _AppProxy("_ACCESS_SLOW_MS")
_LOG_SAMPLE = _AppProxy("_LOG_SAMPLE")
_LOG_SAMPLE_MAX = _AppProxy("_LOG_SAMPLE_MAX")
_client_of = _AppProxy("_client_of")
config = _AppProxy("config")
fnusersmod = _AppProxy("fnusersmod")
histmod = _AppProxy("histmod")
import httpx
livemod = _AppProxy("livemod")
marksmod = _AppProxy("marksmod")
store = _AppProxy("store")

def _bounded_put(d: dict, key, value, cap: int) -> None:
    """有界写：dict 按插入序淘汰最旧条目至 cap（分摊 O(1)，见 hls_race 同名函数）。"""
    d[key] = value
    while len(d) > cap:
        d.pop(next(iter(d)), None)


def _sampled_log(key: str, every: int = 100) -> bool:
    """该 key 的第 every 次调用返回 True（其余时间调用方记 debug）。"""
    n = _LOG_SAMPLE.get(key, 0) + 1
    _bounded_put(_LOG_SAMPLE, key, n, _LOG_SAMPLE_MAX)
    return n % every == 0


def _diagnostic_query(request: Request) -> str:
    return urllib.parse.urlencode([
        (k, "<redacted>" if k.lower() in (
            "playlink", "play-link", "token", "authorization") else v)
        for k, v in request.query_params.multi_items()])


def _is_foreground_path(p: str) -> bool:
    """前台载入路径：API/海报计入闸门；seg 分片流不计（持续播放
    不应把后台预取永久饿死，起播类 API 已计入）。"""
    if p.endswith("/seg"):
        return False
    return p.startswith(("/v/api/v1/", "/v/online/poster", "/online/",
                         "/v/api/v1/sys/img/"))


_DEVICE_MANAGEMENT_PATHS = frozenset({
    "/v/api/ext/device/pair", "/v/api/ext/device/accounts",
    "/v/api/ext/device/code", "/v/api/ext/device/devices",
    "/v/api/ext/device/revoke",
})
# 设备请求下游不再保留客户端自带身份头：身份只认配对绑定账号，
# 上游透传时由服务端现查 trim token 重新注入（见 _device_upstream）。
_DEVICE_STRIP_HEADERS = frozenset({
    b"authorization", b"cookie", b"authx", b"trim-mc-token",
    b"x-fnmedia-admin-token", b"x-fnstream-device-token",
})


def _inject_device_identity(request: Request, auth: dict) -> None:
    """注入配对绑定账号：剥客户端自带身份头，身份只认绑定账号，
    上游透传由 _prepare_upstream 现查 trim token 重新注入。"""
    request.scope["headers"] = [
        (k, v) for k, v in request.scope.get("headers", [])
        if k.lower() not in _DEVICE_STRIP_HEADERS]
    request.state.device_account = auth["account"]
    request.state.device_id = auth["device_id"]
    request.state.device_name = auth["device_name"]
    request.state.is_device_request = True


async def _device_gate(request: Request):
    """设备前缀校验+重写。返回错误响应，或 None（非设备数据路径
    或已重写 scope 路径回既有路由）。设备前缀下无/伪造/已撤销
    令牌一律 401 JSON；未知 device 子路径 404，绝不落 catch_all
    透传上游（防设备令牌头外泄到官方后端）。

    普通 /v/media/* 与 /v/api/v1/* 路径带有效设备令牌头时同样
    注入绑定账号（HLS 清单内同主机绝对路径分片不在设备前缀下，
    靠此兜底）；伪造/已撤销令牌不注入、不拒绝，按原有无身份
    行为处理，官方客户端正常请求不受影响。无令牌头时零变化、
    不查库。"""
    path = request.url.path
    if path in _DEVICE_MANAGEMENT_PATHS:
        return None
    if path in ("/v/api/ext/device/tmdb",
                "/v/api/ext/device/zhibo/channels"):
        # TMDB 补全：设备令牌鉴权后注入身份，不重写路径，
        # 落 admin_device 端点；无/伪造/撤销令牌 401。
        token = request.headers.get(
            _devicepairing.DEVICE_TOKEN_HEADER, "")
        auth = await asyncio.to_thread(
            _devicepairing.authenticate, token)
        if auth is None:
            return JSONResponse(
                {"code": 401, "msg": "设备令牌无效或已撤销",
                 "data": None}, status_code=401)
        _inject_device_identity(request, auth)
        return None
    rewritten = _devicepairing.rewrite_device_path(path)
    if rewritten is None:
        if path == "/v/api/ext/device" \
                or path.startswith("/v/api/ext/device/"):
            return JSONResponse(
                {"code": 404, "msg": "接口不存在", "data": None},
                status_code=404)
        if path.startswith(("/v/media/", "/v/api/v1/", "/online/")):
            token = request.headers.get(
                _devicepairing.DEVICE_TOKEN_HEADER, "")
            if token:
                # 设备令牌头永不向下游/上游/外站透传；校验通过才
                # 注入身份，未通过保留其余身份头原样走原有链路。
                request.scope["headers"] = [
                    (k, v) for k, v in request.scope.get("headers", [])
                    if k.lower() != b"x-fnstream-device-token"]
                auth = await asyncio.to_thread(
                    _devicepairing.authenticate, token)
                if auth is not None:
                    _inject_device_identity(request, auth)
        return None
    token = request.headers.get(_devicepairing.DEVICE_TOKEN_HEADER, "")
    auth = await asyncio.to_thread(_devicepairing.authenticate, token)
    if auth is None:
        return JSONResponse(
            {"code": 401, "msg": "设备令牌无效或已撤销", "data": None},
            status_code=401)
    if not rewritten:
        return JSONResponse(
            {"code": 400, "msg": "请求路径无效", "data": None},
            status_code=400)
    request.scope["path"] = rewritten
    request.scope["raw_path"] = urllib.parse.quote(
        rewritten, safe="/-._~!$&'()*+,;=:@%").encode("utf-8")
    _inject_device_identity(request, auth)
    return None


async def _access_impl(request: Request, call_next):
    started = time.monotonic()
    _device_error = await _device_gate(request)
    if _device_error is not None:
        return _device_error
    _fg_on = _is_foreground_path(request.url.path)
    _p = request.url.path
    if (_p.startswith(("/v/api/v1/play/", "/v/api/v1/stream/list"))
            or _p.endswith(("/preset.m3u8", "/main.m3u8"))):
        _fg.note_playback_start()
    if _fg_on:
        _fg.note_start()
        _fg.ensure_lag_monitor()
    try:
        return await _access_inner(request, call_next, started)
    finally:
        if _fg_on:
            _fg.note_end()


async def _access_inner(request: Request, call_next, started: float):
    _auth_ms = 0
    # Keep the management surface available while disabled so the extension can
    # be turned back on; all client-facing requests fall through to fnOS.
    _path = request.url.path
    if _path == "/_ext/healthz":
        # 探活只测事件循环：不读 config（锁内落盘 flock/fsync 时
        # 探活等锁会误判卡死）、不做鉴权/历史上下文。
        return await call_next(request)
    if (not bool(config.read("extension_enabled", True))
            and _path != "/v/online-admin"
            and not _path.startswith("/v/api/ext/")
            and _path != "/_ext/healthz"):
        if _path.startswith(("/v/media/", "/online/")):
            return await _AppProxy("forward_upstream_streaming")(request)
        return await _AppProxy("forward_upstream")(request)
    # 在线播放历史按飞牛账号分区（issue #5）：为本次请求设置当前用户上下文。
    # fnusers 带 30s 缓存，识别失败/无 token 落到全局分区，行为同旧版。
    # 前缀在上游四项之外另加 fork 自有读历史的两条路由（stream/list 续播、
    # ext/continue 继续观看），否则这两处会读不到已分区用户的进度。
    # 收藏 / 已看同样按账号分区（P0-3）：marks 上下文在 history 前缀之外
    # 另加 mediadb/search/favorite/ext-favorite——这些路由渲染的行会带
    # is_favorite/is_watched 角标（_apply_marks），不设上下文会读到全局分区。
    _hist_tokens = None
    _marks_tokens = None
    _hist_paths = ("/v/api/v1/play/", "/v/api/v1/item/",
                   "/v/api/v1/play", "/v/media/online",
                   "/v/api/v1/stream/list", "/v/api/ext/continue",
                   "/v/api/ext/skip-marks")
    try:
        _pth = request.url.path
        if _pth.startswith(_hist_paths + ("/v/api/v1/mediadb/",
                                          "/v/api/v1/search/",
                                          "/v/api/v1/favorite/",
                                          "/v/api/ext/favorite")):
            _t_auth = time.monotonic()
            # 账号识别缓存 loop 侧快路径（批B-5b）：命中缓存不跳
            # 线程；miss/过期才 to_thread 查库（fnusers.resolve_cached
            # 语义与 resolve 一致，见 fnusers）。
            _u = None
            _resolve_cached = getattr(fnusersmod, "resolve_cached", None)
            if callable(_resolve_cached):
                _u = _resolve_cached(request)
            if _u is None:
                _u = await asyncio.to_thread(fnusersmod.resolve, request)
            _auth_ms = int((time.monotonic() - _t_auth) * 1000)
            if _u.get("known"):
                _marks_tokens = marksmod.set_current_user(
                    _u.get("guid"), bool(_u.get("is_admin")))
                if _pth.startswith(_hist_paths):
                    _hist_tokens = histmod.set_current_user(
                        _u.get("guid"), bool(_u.get("is_admin")))
    except Exception:
        _log.debug("_access failed", exc_info=True)
        _hist_tokens = None
        _marks_tokens = None
    _t_handler = time.monotonic()
    try:
        resp = await call_next(request)
    except Exception as exc:  # noqa: BLE001
        # 虚拟库路由内部异常（分类表为空、子类页数换算、海报 token 等）以前
        # 直接冒泡成 HTTP 500；网页端把 500 统一显示成“网络异常，请检查后重试”
        # （TV/App 会显示库内空态或自行重试，所以只有网页端整页崩）。
        # 这里收敛为同构 code=-1 JSON（HTTP 200），页面能正常渲染提示。
        if not _pth.startswith(_SAFE_ERROR_PATHS):
            raise
        _log.warning(
            "virtual library handler failed: %s %s err=%s: %s",
            request.method, _pth, type(exc).__name__, exc)
        resp = JSONResponse(_safe_error_payload(_pth), status_code=200)
    finally:
        if _hist_tokens is not None:
            histmod.reset_current_user(_hist_tokens)
        if _marks_tokens is not None:
            marksmod.reset_current_user(_marks_tokens)
    p = request.url.path
    if "/api/" in p or p.startswith(ONLINE_PREFIX) or p.startswith("/v/media"):
        query = _diagnostic_query(request)
        elapsed_ms = int((time.monotonic() - started) * 1000)
        # 慢请求 / 错误每次记 info；其余每 100 次采样 1 条 info，剩下记 debug。
        # 修 bug「起播无阶段耗时无法验收」：main/seg/preset 不采样
        # （占位 200 又快又成功，采样下完全不可见），并带占位标记；
        # 分段耗时见 hls_race 的 play_stage 日志。
        _is_play_path = p.endswith(("/main.m3u8", "/preset.m3u8", "/seg"))
        _emit = (_log.info if (_is_play_path
                               or elapsed_ms >= _ACCESS_SLOW_MS
                               or resp.status_code >= 400
                               or _sampled_log("access"))
                 else _log.debug)
        _ph = 1 if resp.headers.get("X-fnmedia-Placeholder") else 0
        _handler_ms = int((time.monotonic() - _t_handler) * 1000)
        _emit("%s %s -> %s client=%s elapsed_ms=%d placeholder=%d "
              "auth_ms=%d handler_ms=%d fg_inflight=%d loop_lag_ms=%.0f",
              request.method,
              (p + ("?" + query if query else ""))[:120],
              resp.status_code, _client_of(request).label, elapsed_ms, _ph,
              _auth_ms, _handler_ms, _fg.inflight(),
              _fg.stats()["last_lag_ms"])
    _live_record(request, resp.status_code, p)
    return resp


# 实时诊断：需要展示的播放链路路径 -> 阶段标签
_LIVE_STAGES = [
    ("/v/api/v1/mediadb/list", "library", "local"),
    ("/v/api/v1/mdb/", "library", "local"),
    ("/v/api/v1/mediadb/sum", "library", "mixed"),
    ("/v/api/v1/item/list", "browse", "local"),
    ("/v/api/v1/search/list", "search", "mixed"),
    ("/v/api/v1/item/", "detail", "mixed"),
    ("/v/api/v1/season/list", "season", "local"),
    ("/v/api/v1/episode/list", "episode", "local"),
    ("/v/api/v1/stream/list", "streams", "local"),
    ("/v/api/v1/play/info", "play", "local"),
    ("/v/api/v1/stream", "play", "local"),
    ("/v/api/v1/play/play", "play", "local"),
    ("/v/api/v1/media/range/", "media", "local"),
    ("/v/api/v1/favorite/list", "favorite", "mixed"),
    ("/v/api/v1/play/list", "history", "mixed"),
]
# 即使走了官方透传，也属于“本地与官方合并”的路径（不能简单判为纯透传）
_LIVE_MERGE_PATHS = {"/v/api/v1/mediadb/list", "/v/api/v1/mediadb/sum",
                     "/v/api/v1/search/list",
                     "/v/api/v1/favorite/list", "/v/api/v1/play/list"}

# 虚拟库接口的错误兜底：这些路径一旦抛异常，飞牛网页端只会显示
# “网络异常，请检查后重试”（TV/App 会显示库内空态或自行重试）。把未捕获
# 异常收敛成同构 code=-1 JSON（HTTP 200），既保留可读原因，也不让整页崩掉。
# 收敛范围（P1-A4）：全部 /v/api/v1/* 透传类路径——官方本地播放/收藏/
# 历史等请求也可能因代理侧一个未捕获异常变 500，网页端同样显示“网络异常”。
_SAFE_ERROR_PATHS = ("/v/api/v1/",)


def _empty_item_list_payload(title: str = "在线片库",
                             category: str = "Mix",
                             dir_guid: str = "") -> dict:
    """同构空海报墙：分类深翻/绑定超时时先给客户端可渲染的空目录。"""
    return {"mdb_name": title, "mdb_category": category, "top_dir": "",
            "dir": dir_guid, "total": 0, "list": [], "jump_list": None}


def _safe_error_payload(path: str) -> dict:
    msg = "在线片库暂时不可用，请稍后重新进入"
    if path.startswith("/v/api/v1/item/list"):
        return {"code": -1, "msg": msg, "data": _empty_item_list_payload()}
    return {"code": -1, "msg": msg, "data": None}


# 网页端有界等待超时后仍在跑的翻页任务：强引用 + 完成即丢弃。
# asyncio 只对 Task 持弱引用，不登记的话可能被 GC 中途收走，
# 页缓存/游标就白翻了。
# 上限（P2-26）：脱离任务原先无上限/无超时，慢源可让任务跑数分钟且
# 越积越多。现最多保留 32 个，超限时取消最旧的未完成任务；单个任务
# 另有 60 秒总超时（调用方 wait_for 兜底）。
_DETACHED_WINDOW_TASKS: set = set()
_DETACHED_WINDOW_MAX = 32


def _keep_window_task(task) -> None:
    if len(_DETACHED_WINDOW_TASKS) >= _DETACHED_WINDOW_MAX:
        # 超限：取消最旧的未完成任务，避免无限堆积。
        for old in list(_DETACHED_WINDOW_TASKS):
            if not old.done():
                old.cancel()
                break
    _DETACHED_WINDOW_TASKS.add(task)
    task.add_done_callback(_DETACHED_WINDOW_TASKS.discard)


def _live_stage(p: str):
    for pref, stage, origin in _LIVE_STAGES:
        if p.startswith(pref):
            return stage, origin
    if p.startswith(ONLINE_PREFIX):
        if p.endswith(".m3u8"):
            return "hls", "local"
        if p.endswith("/seg"):
            return "seg", "local"
        if p.endswith("/direct"):
            return "direct", "local"
        return "media", "local"
    return None, None


def _live_title_for(path: str, query_params) -> str:
    """尽力从播放 URL 的 mg 反查片名，仅用于实时展示。"""
    try:
        if path.startswith(ONLINE_PREFIX):
            mg = path[len(ONLINE_PREFIX) + 1:].split("/", 1)[0]
            tgt = store.resolve_media_guid(mg)
            if tgt:
                return (tgt.get("ep_title") or tgt.get("title") or "")[:40]
        if path.startswith("/v/api/v1/media/range/"):
            mg = path.rsplit("/", 1)[-1]
            tgt = store.resolve_media_guid(mg)
            if tgt:
                return (tgt.get("ep_title") or tgt.get("title") or "")[:40]
    except Exception:
        _log.debug("_live_title_for failed", exc_info=True)
        pass
    return ""


def _live_record(request: Request, status: int, path: str) -> None:
    try:
        stage, default_origin = _live_stage(path)
        if not stage:
            return
        touched_up = bool(getattr(request.state, "live_upstream", False))
        origin = getattr(request.state, "live_origin", "") or (
            "mixed" if touched_up and path in _LIVE_MERGE_PATHS
            else ("upstream" if touched_up else default_origin))
        title = _live_title_for(path, request.query_params)
        ip = request.headers.get("x-real-ip") or \
            request.headers.get("x-forwarded-for", "").split(",")[0].strip() or \
            (request.client.host if request.client else "")
        note = ""
        if status >= 400:
            note = {403: "源站鉴权拒绝", 404: "无此片源/线路",
                    500: "服务端错误", 502: "上游抓取失败",
                    503: "暂无可播片源", 504: "上游超时"}.get(status, "请求失败")
            if status in (502, 504):
                try:
                    fnerr = resp.headers.get("X-Fnmedia-Error") or ""
                except AttributeError:
                    fnerr = ""
                if fnerr:
                    note = f"{note}（{fnerr}）"
        livemod.record(request.headers.get("user-agent", ""), ip,
                       request.method, path, _diagnostic_query(request), status,
                       origin, title=title, stage=stage, note=note)
    except Exception:
        _log.debug("_live_record failed", exc_info=True)
        pass  # 诊断本身绝不影响正常请求


def up_client(req: Request) -> httpx.AsyncClient:
    return req.app.state.up


def ext_client(req: Request) -> httpx.AsyncClient:
    return req.app.state.ext


def poster_client(req: Request) -> httpx.AsyncClient | None:
    """海报专用池 client；未跑 lifespan 时回退 ext 池，再不行回 None
    （ext_get_retry 见 None 自行取 ext 池；单测假 request 无 app）。"""
    state = getattr(getattr(req, "app", None), "state", None)
    client = getattr(state, "poster", None)
    # 已关闭的专用池（lifespan 退出后残留引用）回退 ext，不拿死池抓图
    if client is not None and not getattr(client, "is_closed", False):
        return client
    return getattr(state, "ext", None)


# 源站/CDN 偶发抖动（keep-alive 失效、瞬时 5xx/429、读超时）在长视频播放中必然出现。
# 一次失败就给播放器 502 会表现为“播到一半弹出播放出错”。所有外站 GET
# （m3u8、分片、密钥、直链）统一走带退避的重试。
_RETRY_STATUS = {429, 500, 502, 503, 504}
_RETRIABLE_EXC = (httpx.TimeoutException, httpx.TransportError)


async def ext_get_retry(req: Request, url: str, headers: dict | None = None,
                        *, tries: int = 3, timeout: float | None = 20.0,
                        deadline: float | None = None,
                        client: httpx.AsyncClient | None = None):
    """带重试的外站 GET。成功（2xx/3xx 或不可重试状态码）即返回；网络异常或
    可重试状态码指数退避后重试，最后一次把原始响应/异常交给调用方。
    deadline：loop.time() 绝对时间戳（2A/P1-D5）；到点即停，不再发起新尝试，
    每次尝试的超时取 min(timeout, 剩余时间)，总耗时封顶。
    client：指定连接池（如海报专用池）；缺省走 ext 池，口径不变。"""
    if client is None:
        client = _AppProxy("ext_client")(req)
    last_exc: Exception | None = None
    r = None
    loop = asyncio.get_running_loop()
    for attempt in range(tries):
        if deadline is not None and loop.time() >= deadline:
            break
        per_try = timeout
        if deadline is not None:
            remain = deadline - loop.time()
            if remain <= 0:
                break
            per_try = remain if timeout is None else min(timeout, remain)
        try:
            # 手动逐跳重定向：每跳目标过 SSRF 私网判定（字面+DNS），
            # 公网 302 到私网不再被 follow_redirects 直接带进去。
            _url = url
            _hdrs = dict(headers or {})
            for _hop in range(6):
                try:
                    r = await client.get(_url, headers=_hdrs,
                                         timeout=per_try,
                                         follow_redirects=False)
                except TypeError:
                    # 单测替身 client 不认 follow_redirects：回退旧调用
                    r = await client.get(_url, headers=_hdrs,
                                         timeout=per_try)
                    break
                if r.status_code not in (301, 302, 303, 307, 308):
                    break
                _loc = r.headers.get("location") or ""
                if not _loc:
                    break
                _next = urllib.parse.urljoin(_url, _loc)
                import netutil as _netutil
                try:
                    await _netutil.validate_public_http_url_async(_next)
                except _netutil.DnsResolveError as _dns_exc:
                    # DNS 瞬时失败按连接级失败重试，不记源死（批D-7）
                    raise httpx.ConnectError(str(_dns_exc)) from _dns_exc
                await r.aclose()
                if (urllib.parse.urlsplit(_next).netloc.lower()
                        != urllib.parse.urlsplit(_url).netloc.lower()):
                    _hdrs = {k: v for k, v in _hdrs.items()
                             if k.lower() not in ("cookie", "authorization")}
                _url = _next
            else:
                raise httpx.TooManyRedirects(
                    "ext_get_retry too many redirects")
            if r.status_code not in _RETRY_STATUS or attempt == tries - 1:
                return r
            await r.aclose()
        except _RETRIABLE_EXC as exc:
            last_exc = exc
        if attempt < tries - 1:
            await asyncio.sleep(0.25 * (2 ** attempt))
    if r is None and last_exc is None:
        raise asyncio.TimeoutError("ext_get_retry deadline exceeded before any attempt")
    if last_exc is not None:
        raise last_exc
    return r  # type: ignore[return-value]


# 透传上游响应头时必须丢弃的 hop-by-hop / 会与本代理冲突的头。
_HOP_HEADERS = {"connection", "content-length", "content-encoding",
                "transfer-encoding", "keep-alive", "upgrade", "proxy-authenticate",
                "proxy-authorization", "te", "trailers", "host",
                # server/date 由本服务 uvicorn 自行生成；透传上游会出现重复的
                # server/date 同名头，移动/TV 严格播放器可能判为非法响应（http error）。
                "server", "date"}
# 上游资源站常自带 CORS 头；若再叠加我们的 ACAO，会产生重复 Access-Control-* 头，
# 属于非法响应（同名头出现多次且可能取值冲突）。Web 端通常容忍，但移动/TV 的严格
# 播放器会直接判 “http error”。统一丢弃上游 CORS 头，由本服务单点签发。
_UPSTREAM_CORS_HEADERS = {
    "access-control-allow-origin", "access-control-allow-methods",
    "access-control-allow-headers", "access-control-allow-credentials",
    "access-control-max-age", "access-control-expose-headers",
}


def _safe_response_headers(src, drop: "set[str] | None" = None) -> "dict[str, str]":
    """把上游响应头过滤成可安全回传的 latin-1 头字典。

    关键修复：不少资源站会在 Content-Disposition / Set-Cookie / 自定义头里塞中文
    （如 filename="第一集.ts"）。HTTP 头只允许 latin-1，原值直接交给 Starlette 会抛
    UnicodeEncodeError 导致整个响应 500，播放器拉到该分片/清单即“播放出错”。
    这里：①丢 hop-by-hop 与调用方指定头；②值无法 latin-1 编码的头一律丢弃
    （Content-Disposition 对解码无意义），绝不因一个头毁掉整个播放响应。
    """
    blocked = _HOP_HEADERS | _UPSTREAM_CORS_HEADERS | (drop or set())
    out: dict[str, str] = {}
    for k, v in src.items():
        if k.lower() in blocked:
            continue
        try:
            v.encode("latin-1")
        except (UnicodeEncodeError, AttributeError):
            continue  # 非 latin-1（含中文）头：对播放无价值，丢弃
        out[k] = v
    return out


async def _prepare_upstream(request: Request, headers: dict,
                            body: bytes):
    """上游透传前处理，返回 (url, headers, body)。

    普通请求零变化（仅剥设备令牌头，永不外泄上游）。
    设备配对请求：剥客户端 Authorization/Cookie/authx/设备头，
    现查绑定账号最新有效 trim token（只读官方库、不落盘）注入
    Authorization + Trim-MC-token + Cookie mode=relay，并用
    fnmedia_authx.make_authx 签名——GET/HEAD 用 query 参数且
    实际发送 canonical query，POST 等用 JSON body 且实际发送
    签名所用序列化字节，签名与发送一致。查不到 trim token 时
    不伪造：只签 authx 上送，上游自然失败（虚拟库链路不受影响，
    mediadb 等合并路由会以虚拟库兜底）。"""
    url = "http://localhost" + request.url.path
    if request.url.query:
        url += "?" + request.url.query
    for key in [k for k in headers
                if k.lower() == "x-fnstream-device-token"]:
        headers.pop(key, None)
    account = getattr(request.state, "device_account", None)
    if not getattr(request.state, "is_device_request", False) \
            or not isinstance(account, dict):
        return url, headers, body
    for key in [k for k in headers if k.lower() in (
            "authorization", "cookie", "authx", "trim-mc-token",
            "x-fnmedia-admin-token")]:
        headers.pop(key, None)
    if getattr(request.state, "_device_trim_token_checked", False):
        trim_token = getattr(request.state, "_device_trim_token", "")
    else:
        trim_token = await asyncio.to_thread(
            fnusersmod.latest_trim_token, str(account.get("guid") or ""))
        request.state._device_trim_token = trim_token
        request.state._device_trim_token_checked = True
        if not trim_token:
            _log.warning(
                "device upstream: no valid trim token for account "
                "guid=%s path=%s (virtual libs still served)",
                str(account.get("guid") or "")[:8], request.url.path)
    if trim_token:
        headers["Authorization"] = trim_token
        headers["Trim-MC-token"] = trim_token
        headers["Cookie"] = f"mode=relay; Trim-MC-token={trim_token}"
    else:
        headers["Cookie"] = "mode=relay"
    import fnmedia_authx
    method = request.method.upper()
    path = request.url.path
    if method in ("GET", "HEAD"):
        params = dict(request.query_params.multi_items())
        authx, data = fnmedia_authx.make_authx("GET", path, params=params)
        headers["authx"] = authx
        url = "http://localhost" + path + (("?" + data) if data else "")
    elif body:
        try:
            parsed = json.loads(body.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            _log.warning(
                "device upstream: non-JSON body not authx-signed "
                "method=%s path=%s", method, path)
            return url, headers, body
        authx, data = fnmedia_authx.make_authx(method, path, body=parsed)
        headers["authx"] = authx
        for key in [k for k in headers if k.lower() == "content-type"]:
            headers.pop(key, None)
        headers["Content-Type"] = "application/json"
        body = data.encode("utf-8")
    else:
        authx, _data = fnmedia_authx.make_authx(method, path, body=None)
        headers["authx"] = authx
    return url, headers, body


async def forward_upstream(request: Request) -> Response:
    """原样透传官方后端（走 unix socket）。"""
    # 实时诊断：标记本请求接触过官方后端
    try:
        request.state.live_upstream = True
    except Exception:
        _log.debug("forward_upstream failed", exc_info=True)
        pass
    client = _AppProxy("up_client")(request)
    headers = {k: v for k, v in request.headers.items()
               if k.lower() not in ("connection", "content-length", "host")}
    headers["Host"] = "localhost"
    try:
        # request.body() 移入 try（P1-A4）：客户端断开时 body() 可能抛错，
        # 原先在 try 之外会直接冒泡成 500。
        body = await request.body()
        url, headers, body = await _prepare_upstream(request, headers, body)
        r = await client.request(request.method, url, headers=headers, content=body)
    except Exception as exc:
        _log.debug("forward_upstream failed", exc_info=True)
        return JSONResponse({"code": -1, "msg": f"upstream {type(exc).__name__}", "data": None},
                            status_code=502)
    resp_headers = _safe_response_headers(r.headers)
    return Response(content=r.content, status_code=r.status_code,
                    headers=resp_headers,
                    media_type=r.headers.get("content-type"))


async def forward_upstream_streaming(request: Request) -> Response:
    """流式原样透传官方后端：逐块转发、不缓冲整文件，支持 Range 拖动。

    本地库视频/下载等大响应必须走这里。仅在判定为大文件/媒体流时流式，
    普通 JSON 仍走缓冲版 forward_upstream（具名 JSON 路由直接调它，不受影响）。
    """
    try:
        request.state.live_upstream = True
    except Exception:
        _log.debug("forward_upstream_streaming failed", exc_info=True)
        pass
    client = _AppProxy("up_client")(request)
    headers = {k: v for k, v in request.headers.items()
               if k.lower() not in ("connection", "content-length", "host")}
    headers["Host"] = "localhost"
    # 大文件读取不能受普通 120s 总超时限制：用极宽 read 超时，连接阶段保持短超时。
    stream_timeout = httpx.Timeout(connect=10.0, read=None, write=120.0, pool=10.0)
    try:
        # request.body() 移入 try（P1-A4）：理由同 forward_upstream。
        body = await request.body()
        url, headers, body = await _prepare_upstream(request, headers, body)
        req = client.build_request(request.method, url, headers=headers, content=body,
                                   timeout=stream_timeout)
        up = await client.send(req, stream=True)
    except Exception as exc:
        _log.debug("forward_upstream_streaming failed", exc_info=True)
        return JSONResponse({"code": -1, "msg": f"upstream {type(exc).__name__}",
                             "data": None}, status_code=502)

    # 仅当能确定是“小响应”时才整包缓冲（普通 JSON API）；媒体/文件、超大响应、
    # 或大小未知（分块）一律流式，绝不把大文件读进内存。
    _SMALL_MAX = 4 * 1024 * 1024
    ct = (up.headers.get("content-type") or "").lower()
    looks_json = ("json" in ct) or ct.startswith("text/") or ct == ""
    try:
        clen = int(up.headers.get("content-length", "-1"))
    except (TypeError, ValueError):
        clen = -1
    buffer_small = (request.method != "HEAD" and looks_json
                    and 0 <= clen <= _SMALL_MAX)
    if buffer_small:
        try:
            data = await up.aread()
            resp_headers = _safe_response_headers(up.headers)
            return Response(content=data, status_code=up.status_code,
                            headers=resp_headers,
                            media_type=up.headers.get("content-type"))
        finally:
            await up.aclose()

    resp_headers = _safe_response_headers(up.headers)
    # 流式透传需保留 length/range/encoding（aiter_raw 是原始字节，与 encoding 一致），
    # 这几个被默认安全过滤丢弃，这里显式补回；播放器拖动(Range)依赖它们。
    for _k in ("content-length", "content-range", "content-encoding",
               "accept-ranges"):
        _v = up.headers.get(_k)
        if _v is not None:
            try:
                _v.encode("latin-1")
                resp_headers[_k] = _v
            except Exception:
                _log.debug("forward_upstream_streaming failed", exc_info=True)
                pass

    async def gen():
        try:
            async for chunk in up.aiter_raw(chunk_size=256 * 1024):
                if chunk:
                    yield chunk
        except Exception:
            # 客户端拖动/中断会触发取消：静默结束，连接由 finally 归还
            _log.debug("gen failed", exc_info=True)
            pass
        finally:
            await up.aclose()

    return StreamingResponse(gen(), status_code=up.status_code,
                             headers=resp_headers,
                             media_type=up.headers.get("content-type"))


# ------------------------------------------------------------- 在线搜索

# 聚合搜索总预算（秒）：无显式 timeout 时的兜底，与 T4 路径此前所用值一致。
# search_all 内已有早返回（≥25 结果且过 0.8s 即取消慢源），预算只在冷门词/
# 结果不足时兜底。显式 timeout（如媒体库搜索的 6.0s）优先，不被该值覆盖。
_AGGREGATE_SEARCH_BUDGET = 5.0
# 整词精确召回补搜：快源早返回（0.8s/25 条）可能把“只有慢源才有”的正片
# 取消掉。仅在快源结果没有同名/包含命中时，用剩余预算补一轮慢源；上限
# 2.5s、剩余不足 1.2s 就放弃，正常命中完全不触发，延迟与旧版一致。
_SEARCH_RESCUE_BUDGET = 2.5
_SEARCH_RESCUE_MIN = 1.2
