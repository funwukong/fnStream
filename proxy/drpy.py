#!/usr/bin/env python3
"""drpyS (QuickJS 风格) JS 爬虫的 Node 运行时桥接（完整版私有特性 DRPY）。

TVBox type=3 中 api 指向 drpy2 引擎（drpy2.min.js）、站点规则在 ext 的站点，
由常驻 Node sidecar 执行（见 assets/drpy/README.md）。Python 经 JSONL 通信。

与 catvod.py（JVM 纯 dex）平级；两者统一由 runner 调度。直播站点（虎牙/斗鱼）
主要用 home/category/search，播放可能依赖端上嗅探（见 drpy README 已知限制）。
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import sys
import subprocess
import threading
from pathlib import Path

import httpx

import features
import statejson
import sidecar_io
from runner_errors import RunnerTransportError, from_envelope

_log = logging.getLogger("fnmedia")

_ASSET = os.path.join(os.path.dirname(os.path.abspath(__file__)), "assets", "drpy")
_SIDECAR = os.path.join(_ASSET, "sidecar.mjs")
_REGISTER = os.path.join(_ASSET, "register.mjs")
_SUB_DIR = os.path.join(_ASSET, "sub")
_SUB_REG = os.path.join(_SUB_DIR, "remote_sites.json")

def _node() -> str:
    # Node 探测集中在 node_runtime（应用中心多版本/补装落点/PATH，带缓存）
    import node_runtime
    return node_runtime.find_node() or "node"


# drpy 引擎选择（进程级切换，改开关需重启 sidecar）：
#   DRPY_ENGINE=drpy3（默认）—— drpy3 Runtime，每站独立实例；
#   DRPY_ENGINE=drpy2 —— 老路 drpy2.min.js 单例。drpy2 全保留作 fallback。
def drpy_engine() -> str:
    return "drpy2" if os.environ.get("DRPY_ENGINE", "drpy3").strip().lower() == "drpy2" else "drpy3"


def _engine_files(engine: str) -> list[str]:
    if engine == "drpy2":
        return [os.path.join(_ASSET, "drpy2.min.js")]
    return [os.path.join(_ASSET, f) for f in (
        "drpy3.js", "drpy3-peer.js", "drpy3-globals-capture.js",
        "drpy-core-lite.min.js")]


_AVAILABLE_CACHE: tuple[float, bool] = (0.0, False)


def available() -> bool:
    # 60s 缓存：管理页状态每次刷新都同步跑 node --version（最长 8s）
    # 会卡事件循环；Node 装/卸后最多 60s 内反映。
    global _AVAILABLE_CACHE
    import time as _time
    now = _time.monotonic()
    if now - _AVAILABLE_CACHE[0] < 60.0:
        return _AVAILABLE_CACHE[1]
    ok = _available_uncached()
    _AVAILABLE_CACHE = (now, ok)
    return ok


def _available_uncached() -> bool:
    if not bool(getattr(features, "DRPY", False)):
        return False
    if not (os.path.exists(_SIDECAR) and os.path.exists(_REGISTER)):
        return False
    if not all(os.path.exists(f) for f in _engine_files(drpy_engine())):
        return False
    try:
        subprocess.run([_node(), "--version"], capture_output=True, timeout=8)
        return True
    except Exception:
        _log.debug("available failed", exc_info=True)
        return False


class SidecarBusy(RuntimeError):
    """入队等待超过截止时间：快速失败，不再无限排队拖死调用方。"""


# sidecar 环境白名单：插件是第三方代码，宿主环境里可能有代理凭据、
# NODE_OPTIONS（可注入任意模块）等，绝不整表继承。只放行运行必需项。
_ENV_ALLOW = ("PATH", "LANG", "LC_ALL", "LC_CTYPE", "TZ",
              "DRPY_HTTP_DEBUG", "DRPY_SYNC_DEBUG", "SystemRoot", "windir")


def _sidecar_env(engine: str, base: dict | None = None) -> dict:
    src = os.environ if base is None else base
    env = {k: src[k] for k in _ENV_ALLOW if src.get(k)}
    env.update({"DRPY_ENGINE": engine, "PYTHONUTF8": "1",
                "HOME": "/tmp", "TMPDIR": "/tmp"})
    if sys.platform == "win32":
        env["NODEIOENCODING"] = "utf8"
    return env


def _apply_rlimits() -> None:
    """preexec 钩子：给插件进程上资源上限（仅 POSIX）。

    只设不会误伤常驻进程的项：禁 core dump、文件描述符与单文件大小
    上限。CPU 秒数/进程数对长驻池进程不适用（会累积触发/误伤同 uid
    其它进程），内存由 Node --max-old-space-size 管。
    """
    try:
        import resource
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        cap = min(soft, 1024)
        resource.setrlimit(resource.RLIMIT_NOFILE, (cap, hard))
        fsize = 256 * 1024 * 1024
        resource.setrlimit(resource.RLIMIT_FSIZE, (fsize, fsize))
    except Exception:
        pass
# P1：超时重启后的冷却窗口（秒）。冷却期内该成员直接 SidecarBusy，
# 由池层转派其他空闲成员；池仅 1 进程时表现为快速失败而非再次 20s 超时。
_RESTART_COOLDOWN_S = 2.0


def _pool_size() -> int:
    """池进程数：FNM_DRPY_POOL 显式覆盖（夹 1..8）；默认按内存档位
    tiny=1/small=2/normal=4（上游 1.4.16 默认 4 + 1.4.14 小内存收紧）。"""
    env = os.environ.get("FNM_DRPY_POOL", "").strip()
    if env:
        try:
            return max(1, min(8, int(env)))
        except ValueError:
            _log.debug("FNM_DRPY_POOL parse failed: %s", env, exc_info=True)
            return 4
    try:
        import memguard
        return max(1, min(8, int(memguard.budget("resident", 4))))
    except (ImportError, TypeError, ValueError):
        _log.debug("pool size tier failed", exc_info=True)
        return 4


def pool_size() -> int:
    return _pool_size()


def _heap_each_mb(size: int) -> int:
    """单进程 Node heap：池总预算按进程数均分，夹 [64, 192]MB；
    FNM_NODE_HEAP_MB 可显式指定单进程值。"""
    env = os.environ.get("FNM_NODE_HEAP_MB", "").strip()
    if env.isdigit() and int(env) > 0:
        return max(32, min(1024, int(env)))
    try:
        import memguard
        total = int(memguard.budget("node_heap_mb", 384))
    except (ImportError, TypeError, ValueError):
        _log.debug("node heap budget failed", exc_info=True)
        total = 384
    return max(64, min(192, total // max(1, size)))


class Sidecar:
    """常驻 Node sidecar（单进程，JSONL，内部严格串行）。

    队列治理：入队带截止时间（拿不到锁直接 SidecarBusy 快速失败），
    等待/拒绝/耗时有指标（stats()，管理页状态可见）。旧逻辑锁外等待
    无上限，外层 wait_for 超时只取消等待方，僵尸线程继续占锁，
    一个慢插件拖死全部 drpy/idj 搜索详情播放。
    """

    def __init__(self, heap_mb: int | None = None):
        self.heap_mb = heap_mb
        self._lock = threading.Lock()
        self._proc = None
        self._seq = 0
        self._engine = None
        self._stderr_tail = None
        self._stats_lock = threading.Lock()
        self._waiting = 0
        self._calls = 0
        self._busy_rejects = 0
        self._failures = 0
        self._max_wait_ms = 0
        self._last_wait_ms = 0
        self._deprivileged = False
        self._last_restart = 0.0  # P1：最近一次重启时刻（冷却判断）
        self._restart_count = 0

    def stats(self) -> dict:
        with self._stats_lock:
            return {"waiting": self._waiting, "calls": self._calls,
                    "busy_rejects": self._busy_rejects,
                    "failures": self._failures,
                    "max_wait_ms": self._max_wait_ms,
                    "last_wait_ms": self._last_wait_ms,
                    "running": bool(self._proc and self._proc.poll() is None),
                    "deprivileged": self._deprivileged,
                    "restarts": self._restart_count}

    def _start(self):
        engine = drpy_engine()
        if self._proc and self._proc.poll() is None:
            if self._engine == engine:
                return
            self.stop()  # 引擎开关变了：重启 sidecar
        cmd = [_node()]
        if self.heap_mb:
            cmd.append(f"--max-old-space-size={int(self.heap_mb)}")
        cmd += ["--import", "./register.mjs", "sidecar.mjs"]
        env = _sidecar_env(engine)
        # 降权：第三方插件在 sidecar 内执行，root 运行等于导入订阅即
        # 授予 root 代码执行。root 启动时降到 nobody，只把插件状态目录
        # 交给它写；降权失败 fail-closed 拒绝启动，绝不静默回退 root
        # （FNMEDIA_SIDECAR_ROOT=1 可显式强制 root，排障用）。
        spawn_kw: dict = {}
        self._deprivileged = False
        if (sys.platform != "win32" and os.geteuid() == 0
                and os.environ.get("FNMEDIA_SIDECAR_ROOT") != "1"):
            try:
                for d in (os.path.join(_ASSET, "idj", "state"),
                          os.path.join(os.path.dirname(os.path.dirname(
                              os.path.abspath(__file__))), "state", "idj")):
                    os.makedirs(d, exist_ok=True)
                    os.chown(d, 65534, 65534)
                    for root_d, _dirs, files in os.walk(d):
                        os.chown(root_d, 65534, 65534)
                        for fn in files:
                            try:
                                os.chown(os.path.join(root_d, fn), 65534, 65534)
                            except OSError:
                                pass
                spawn_kw = {"user": 65534, "group": 65534}
                self._deprivileged = True
            except OSError as exc:
                raise RuntimeError(
                    "sidecar 降权准备失败，已拒绝以 root 运行第三方插件；"
                    "确需排障可设 FNMEDIA_SIDECAR_ROOT=1") from exc
        if sys.platform != "win32":
            spawn_kw["preexec_fn"] = _apply_rlimits
            spawn_kw["start_new_session"] = True
        try:
            self._proc = subprocess.Popen(
                cmd, cwd=_ASSET, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True, bufsize=1, env=env,
                encoding="utf-8", errors="replace", **spawn_kw)
        except OSError as exc:
            if self._deprivileged:
                self._deprivileged = False
                raise RuntimeError(
                    "sidecar 降权启动失败，已拒绝回退 root 运行第三方插件；"
                    "确需排障可设 FNMEDIA_SIDECAR_ROOT=1") from exc
            raise
        self._engine = engine
        # stderr 不再 DEVNULL：排空线程只留最后 20 行，崩溃时可查，写满也不阻塞。
        self._stderr_tail = sidecar_io.StderrTail(self._proc.stderr).start()

    def call(self, payload: dict, timeout: float = 90.0,
             queue_timeout: float | None = None):
        # 入队截止：默认取调用超时一半、夹在 [2, 15] 秒——排队太久的
        # 请求结果对调用方已无意义（外层多半已超时），快速失败腾位置。
        if queue_timeout is None:
            queue_timeout = max(2.0, min(15.0, timeout * 0.5))
        # P1：刚重启/刚超时的 sidecar 给一个短冷却，让同一成员上的
        # 连续请求直接快速失败，避免每个请求都吃满 timeout 再重启
        # （日志里 20s 超时 → 重启 → 下一条又 20s 的循环）。
        import time as _time
        _cool = _time.monotonic() - self._last_restart
        if self._last_restart and _cool < _RESTART_COOLDOWN_S:
            with self._stats_lock:
                self._busy_rejects += 1
            raise SidecarBusy(
                f"sidecar 重启冷却中（{_RESTART_COOLDOWN_S - _cool:.1f}s）")
        wait_started = _time.monotonic()
        with self._stats_lock:
            self._waiting += 1
        acquired = self._lock.acquire(timeout=queue_timeout)
        waited_ms = int((_time.monotonic() - wait_started) * 1000)
        with self._stats_lock:
            self._waiting -= 1
            self._last_wait_ms = waited_ms
            self._max_wait_ms = max(self._max_wait_ms, waited_ms)
            if acquired:
                self._calls += 1
            else:
                self._busy_rejects += 1
        if not acquired:
            raise SidecarBusy(
                f"sidecar 队列繁忙（等 {queue_timeout:.0f}s 未轮到）")
        try:
            return self._call_locked(payload, timeout)
        finally:
            self._lock.release()

    def _call_locked(self, payload: dict, timeout: float):
        if True:
            self._start()
            self._seq += 1
            cid = str(self._seq)
            # 超时真正下传：剩余预算随请求给 sidecar（sync_http 桥据此
            # 收紧单次 HTTP 超时），读循环也用同一 timeout 封顶（见下）。
            payload = {"id": cid, "timeout_ms": int(timeout * 1000),
                       **payload}
            try:
                self._proc.stdin.write(json.dumps(payload, ensure_ascii=False) + "\n")
                self._proc.stdin.flush()
                # 读线程 + queue.get(timeout)：卡死的爬虫不再永久 wedge。
                line = sidecar_io.readline_timeout(self._proc, timeout, "drpy")
                if not line:
                    rc = self._proc.poll()
                    tail = self._stderr_tail.text() if self._stderr_tail else ""
                    raise RuntimeError(
                        "drpy sidecar 无响应（已退出，exit=%s%s)" % (
                            rc, f"，stderr: {tail}" if tail else ""))
                resp = json.loads(line)
                if isinstance(resp, dict) and resp.get("id") not in (None, cid):
                    # 迟到响应串话：本进程协议已错位，重启该进程（池内
                    # 只拖一个成员），绝不把别人的结果当自己的返回。
                    raise RuntimeError(
                        f"sidecar 响应 id 错位（期望 {cid}，收到 "
                        f"{resp.get('id')}）")
            except Exception as exc:
                with self._stats_lock:
                    self._failures += 1
                    self._last_restart = _time.monotonic()
                # 超时/崩溃会杀掉整个 sidecar 并连累排队者，属降级事件：
                # 采样 warning（默认 INFO 可见），明细仍留 debug。
                _log.debug("call failed", exc_info=True)
                try:
                    from fnlog import warn_sampled
                    warn_sampled(_log, "sidecar_call_failed",
                                 "sidecar 调用失败并重启进程: %s: %s",
                                 type(exc).__name__, exc)
                except Exception:
                    _log.debug("warn_sampled failed", exc_info=True)
                self.stop()
                raise
            if "error" in resp:
                raise from_envelope(resp)
            return resp.get("result")

    def stop(self):
        # terminate → wait(5s) → kill，顽固进程也能收回来。
        proc, self._proc = self._proc, None
        if proc is not None:
            import time as _time
            self._last_restart = _time.monotonic()
            with self._stats_lock:
                self._restart_count += 1
        sidecar_io.stop_proc(proc)
        self._stderr_tail = None


class SidecarPool:
    """Node 进程池（上游 1.4.16 适配）：默认 4 进程，不同站点/插件并行，
    挂起站点只拖一个进程（超时只重启该成员）。

    分发：按站点身份亲和（同插件落同进程，复用已加载脚本/状态；同一
    插件调用不竞速——亲和进程忙时优先等它，池内有空闲才借道）；队列
    等待计入调用 timeout，剩余预算下传成员读循环；排队超截止抛
    SidecarBusy（健康口径：队列拥堵不记插件坏，idj 侧已按 transient
    处理，池化后保持）。
    """

    def __init__(self, size: int | None = None):
        self.size = max(1, int(size)) if size else _pool_size()
        heap = _heap_each_mb(self.size)
        self._members = [Sidecar(heap_mb=heap) for _ in range(self.size)]
        self._cond = threading.Condition()
        self._busy: set[int] = set()
        self._inflight: set[str] = set()
        self._waiting = 0
        self._busy_rejects = 0

    @staticmethod
    def _ident(payload: dict) -> str:
        site = payload.get("site") or {}
        ident = "|".join(str(site.get(k) or "") for k in
                         ("engine", "id", "script", "ext", "api"))
        return ident if ident.strip("|") else str(
            payload.get("engine") or "drpy")

    @classmethod
    def _affinity(cls, payload: dict, size: int) -> int:
        return int(hashlib.sha1(
            cls._ident(payload).encode()).hexdigest()[:8], 16) % size

    def call(self, payload: dict, timeout: float = 90.0,
             queue_timeout: float | None = None):
        import time as _time
        if queue_timeout is None:
            queue_timeout = max(2.0, min(15.0, timeout * 0.5))
        deadline = _time.monotonic() + min(queue_timeout, timeout)
        pref = self._affinity(payload, self.size)
        ident = self._ident(payload)
        idx = None
        with self._cond:
            self._waiting += 1
            try:
                while True:
                    # 同一插件/站点已有调用在途：必须等它（不竞速、
                    # 不并行同插件，状态只在一进程内演进）。
                    if ident not in self._inflight:
                        if pref not in self._busy:
                            idx = pref
                            break
                        idle = [i for i in range(self.size)
                                if i not in self._busy]
                        if idle:  # 不同站点借道空闲进程并行
                            idx = idle[0]
                            break
                    remain = deadline - _time.monotonic()
                    if remain <= 0:
                        self._busy_rejects += 1
                        raise SidecarBusy(
                            f"sidecar 池队列繁忙（{self.size} 进程全忙，"
                            f"等 {queue_timeout:.0f}s 未轮到）")
                    self._cond.wait(timeout=remain)
                self._busy.add(idx)
                self._inflight.add(ident)
            finally:
                self._waiting -= 1
        waited = queue_timeout - max(0.0, deadline - _time.monotonic()) \
            if _time.monotonic() < deadline else queue_timeout
        try:
            # 排队时间从总预算扣除，剩余真正下传读循环。
            remain_timeout = max(1.0, timeout - waited)
            try:
                return self._members[idx].call(
                    payload, timeout=remain_timeout,
                    queue_timeout=remain_timeout)
            except SidecarBusy:
                # P1：成员刚重启处于冷却 → 若池里还有别的空闲成员，
                # 换一个继续，不把一次瞬时重启放大成整池失败。
                with self._cond:
                    alt = [i for i in range(self.size)
                           if i not in self._busy and i != idx]
                if not alt:
                    raise
                with self._cond:
                    self._busy.discard(idx)
                    self._busy.add(alt[0])
                    idx = alt[0]
                return self._members[idx].call(
                    payload, timeout=remain_timeout,
                    queue_timeout=remain_timeout)
        finally:
            with self._cond:
                self._busy.discard(idx)
                self._inflight.discard(ident)
                self._cond.notify_all()

    def stats(self) -> dict:
        agg = {"waiting": 0, "calls": 0, "busy_rejects": self._busy_rejects,
               "failures": 0, "max_wait_ms": 0, "last_wait_ms": 0,
               "running": 0, "deprivileged": False,
               "pool_size": self.size}
        for m in self._members:
            s = m.stats()
            agg["waiting"] += s["waiting"]
            agg["calls"] += s["calls"]
            agg["busy_rejects"] += s["busy_rejects"]
            agg["failures"] += s["failures"]
            agg["max_wait_ms"] = max(agg["max_wait_ms"], s["max_wait_ms"])
            agg["last_wait_ms"] = max(agg["last_wait_ms"], s["last_wait_ms"])
            agg["running"] += 1 if s["running"] else 0
            agg["deprivileged"] = agg["deprivileged"] or s["deprivileged"]
        with self._cond:
            agg["waiting"] += self._waiting
            agg["busy_members"] = len(self._busy)
        return agg

    def stop(self):
        for m in self._members:
            m.stop()


_sidecar = SidecarPool()

# sidecar 调用超时按方法分级（P1-D8）：全局串行锁下，一个 90s 卡死爬虫会
# 阻塞全部 drpy/idj 请求；列表类操作 45s、播放解析 60s、其余默认 60s。
_METHOD_TIMEOUTS = {
    "home": 45.0, "homeVod": 45.0, "category": 45.0,
    "detail": 45.0, "search": 45.0, "play": 60.0,
}
_DEFAULT_CALL_TIMEOUT = 60.0


def _call(site: dict, method: str, args: list | None = None,
          timeout: float | None = None):
    _timeout = timeout if timeout is not None else _METHOD_TIMEOUTS.get(
        method, _DEFAULT_CALL_TIMEOUT)
    # 部署了独立 spider-runner 容器时（FNM_RUNNER_URL）走统一 HTTP 服务；
    # 部署了独立 spider-runner 容器时（FNM_RUNNER_URL）走统一 HTTP 服务；
    # 否则用进程内 Node sidecar。
    # 回退只针对传输层异常（httpx.*Error / RunnerTransportError）：
    # 业务 RunnerError（spider/jar/timeout）直接上抛，不再静默回退本地
    # 叠加耗时（runner 120s + 本地 90s+），也不再掩盖业务错误。
    try:
        import runner_client
    except Exception:  # noqa: BLE001
        runner_client = None
    if runner_client is not None and runner_client.enabled():
        try:
            return runner_client.invoke({"runtime": "node", "site": site,
                                         "method": method, "args": args or []})
        except (RunnerTransportError, httpx.HTTPError) as exc:
            _log.warning("外部 runner 调用失败，回退本地 Node sidecar: %s", exc)
    return _sidecar.call({
        "engine": "drpy",
        "site": site,
        "method": method,
        "args": args or [],
    }, timeout=_timeout)


# —— 高层接口（阻塞；调用方 asyncio.to_thread）——

def home(site: dict, timeout: float | None = None) -> dict:
    return _call(site, "home", timeout=timeout)


def home_vod(site: dict) -> dict:
    return _call(site, "homeVod")


def category(site: dict, tid: str, pg=1, extend: dict | None = None) -> dict:
    return _call(site, "category", [tid, int(pg) if str(pg).isdigit() else pg,
                                    False, extend or {}])


def detail(site: dict, vod_id: str, timeout: float | None = None) -> dict:
    res = _call(site, "detail", [[vod_id]], timeout=timeout)
    if isinstance(res, dict):
        lst = res.get("list") or []
        if lst:
            return lst[0]
    return res if isinstance(res, dict) else {}


def search(site: dict, keyword: str, quick: bool = False, pg=1,
           timeout: float | None = None) -> list[dict]:
    res = _call(site, "search", [keyword, quick,
                                 int(pg) if str(pg).isdigit() else pg],
                timeout=timeout)
    if isinstance(res, dict):
        return res.get("list") or []
    return res if isinstance(res, list) else []


def play(site: dict, flag: str, vid: str,
         timeout: float | None = None) -> dict:
    res = _call(site, "play", [flag, vid], timeout=timeout)
    return res if isinstance(res, dict) else {"url": str(res)}


# ---------------- 远程 drpyS 订阅源（type=3、规则在 http URL） ----------------

def _read_remote_registry() -> dict:
    try:
        return json.loads(Path(_SUB_REG).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        _log.debug("_read_remote_registry failed", exc_info=True)
        return {}


def _write_remote_registry(reg: dict) -> None:
    # sidecar（nobody）工作目录内共享文件，须 0644（见 statejson 盘点）
    statejson.atomic_write_json(_SUB_REG, reg, indent=1,
                                mode=statejson.MODE_SHARED)


def _script_path(key: str) -> str:
    return os.path.join(_SUB_DIR, key + ".js")


def import_remote(items: list[dict], enable: str = "smart") -> dict:
    """登记远程 drpy 源并下载规则脚本到 sub/<key>.js。

    items: [{name,engine,ext,searchable}]（分类器 drpy 组）。
    每个源用其规则脚本 ext 的 hash 作 key；下载 ext（规则）落盘，引擎 drpy2.min.js
    由 sidecar 按 site.api（本地 drpy://sub/<key>.js）加载时统一使用内置引擎。
    返回 {added,updated,enabled,items:[{key,name,enabled,script_ready}]}。
    """
    Path(_SUB_DIR).mkdir(parents=True, exist_ok=True)
    reg = _read_remote_registry()
    added = updated = enabled_n = 0
    out = []
    import subfetch as _sf
    for it in items:
        ext_url = str(it.get("ext") or "").strip()
        name = str(it.get("name") or "drpy").strip() or "drpy"
        if not ext_url.startswith(("http://", "https://")):
            continue
        key = "r" + hashlib.sha1(ext_url.encode()).hexdigest()[:12]
        spath = _script_path(key)
        ready = os.path.exists(spath) and os.path.getsize(spath) > 0
        if not ready:
            blob, _hit = _sf.fetch_first(_sf.github_mirror_candidates(ext_url))
            if blob:
                Path(spath).write_bytes(blob)
                ready = True
        if not ready:
            _log.warning("drpy 规则下载失败 %s", ext_url)
        rec = reg.get(key)
        if rec:
            en = bool(rec.get("enabled", False))
            reg[key].update({"name": name, "ext": ext_url,
                             "engine": it.get("engine", "")})
            updated += 1
        else:
            en = bool(ready) if enable == "smart" else bool(enable)
            reg[key] = {"key": key, "name": name, "ext": ext_url,
                        "engine": it.get("engine", ""),
                        "script": "sub/" + key + ".js", "enabled": en}
            added += 1
        if reg[key].get("enabled"):
            enabled_n += 1
        out.append({"key": key, "name": name, "enabled": reg[key]["enabled"],
                    "script_ready": ready})
    _write_remote_registry(reg)
    return {"added": added, "updated": updated, "enabled": enabled_n, "items": out}


def remote_sources() -> list[dict]:
    """远程 drpy 源定义，供 providers 合并（api=drpy://sub/<key>.js）。"""
    out = []
    for key, r in _read_remote_registry().items():
        if not r.get("enabled"):
            continue
        spath = _script_path(key)
        if not os.path.exists(spath):
            continue
        out.append({"id": "drpy-sub-" + key, "name": r.get("name", key),
                    "api": "drpy://sub/" + key + ".js",
                    "enabled": True, "xsrc": True, "drpy": True,
                    "builtin": False, "remote_drpy": True})
    return out


def remote_status() -> list[dict]:
    """全部远程 drpy 源（含未启用/脚本未就绪），供管理页。"""
    out = []
    for key, r in _read_remote_registry().items():
        spath = _script_path(key)
        out.append({
            "key": key,
            "id": "drpy-sub-" + key,
            "name": r.get("name", key),
            "enabled": bool(r.get("enabled")),
            "script_ready": os.path.exists(spath) and os.path.getsize(spath) > 0,
            "ext": r.get("ext", ""),
        })
    return out


def set_remote_enabled(key: str, on: bool) -> bool:
    reg = _read_remote_registry()
    if key not in reg:
        return False
    if on and not (os.path.exists(_script_path(key))
                   and os.path.getsize(_script_path(key)) > 0):
        return False  # 脚本未就绪不能启用
    reg[key]["enabled"] = bool(on)
    _write_remote_registry(reg)
    return True


def retry_remote_script(key: str) -> dict:
    """重新下载某远程 drpy 规则脚本（经订阅代理+镜像，源站恢复后）。"""
    import subfetch as _sf
    reg = _read_remote_registry()
    r = reg.get(key)
    if not r:
        return {"ok": False, "error": "未知远程 JS 源"}
    ext_url = r.get("ext", "")
    spath = _script_path(key)
    blob, hit = _sf.fetch_first(_sf.github_mirror_candidates(ext_url))
    if not blob:
        return {"ok": False, "error": f"下载失败：{str(hit)[:100]}"}
    Path(spath).write_bytes(blob)
    return {"ok": True, "size": len(blob)}


def remove_remote(key: str) -> bool:
    reg = _read_remote_registry()
    if key not in reg:
        return False
    reg.pop(key)
    _write_remote_registry(reg)
    try:
        os.unlink(_script_path(key))
    except OSError:
        pass
    return True


def parse_episodes(detail: dict) -> list[dict]:
    """与 catvod.parse_episodes 同构：解析 $$$/#/$ 分组剧集。"""
    froms = (detail.get("vod_play_from") or "").split("$$$")
    groups = (detail.get("vod_play_url") or "").split("$$$")
    out = []
    for gi, grp in enumerate(groups):
        line = froms[gi] if gi < len(froms) and froms[gi] else f"线路{gi+1}"
        for item in grp.split("#"):
            item = item.strip()
            if not item or "$" not in item:
                continue
            name, rest = item.split("$", 1)
            fid = rest.split("~~~", 1)[0]
            out.append({"line": line, "title": name.strip() or f"第{len(out)+1}集",
                        "id": fid})
    return out


def shutdown():
    _sidecar.stop()


def sidecar_stats() -> dict:
    """sidecar 队列指标（管理页状态用）。"""
    return _sidecar.stats()
