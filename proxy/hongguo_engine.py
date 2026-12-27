# -*- coding: utf-8 -*-
"""红果引擎子进程管理：内嵌 hongguo-web 核心（Node，见 assets/hongguo/NOTICE.md）。

「红果剧场」开关（hgdj_enabled）打开且使用内嵌引擎时，由本模块把
assets/hongguo/embedded.js 拉起为本机子进程，监听 127.0.0.1:18099，
供 hgdj.py 客户端调用；开关关闭即停。无需 Docker，Node 复用 NAS 上
的 nodejs_v24（与 drpy sidecar 同一查找顺序，见 drpy._NODE_CANDIDATES）。

状态全部落在 state/hongguo/：运行时 config.json（由内嵌模板生成）、
apikeys.json（本地密钥 + 匿名设备身份）、stream-cache/（解密缓存，
字节上限 hgdj_cache_max_mb，默认 2048MB）、engine.log。
升级 FPK 不覆盖 state，设备身份得以保留。
"""
from __future__ import annotations

import asyncio
import atexit
import json
import os
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Optional
import statejson

import httpx

import features
from config import config

try:
    from fnlog import get_logger, rotate_log_file
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

    def rotate_log_file(*a, **k):  # type: ignore
        return False


_log = get_logger("hongguo_engine")

_PROXY_DIR = Path(__file__).resolve().parent
ASSET_DIR = _PROXY_DIR / "assets" / "hongguo"
ENTRY = ASSET_DIR / "embedded.js"
CONFIG_TEMPLATE = ASSET_DIR / "server" / "config" / "config.json"
STATE_DIR = _PROXY_DIR.parent / "state" / "hongguo"
CACHE_DIR = STATE_DIR / "stream-cache"
HOST = "127.0.0.1"
PORT = 18099
BASE_URL = f"http://{HOST}:{PORT}"

# 一键补装的 Node 落点（state 内，升级 FPK 不覆盖）；
# 探测顺序集中在 node_runtime（与 drpy sidecar 共用）。
BUNDLED_NODE = STATE_DIR / "node" / "bin" / "node"
_START_MIN_INTERVAL = 10.0     # 两次拉起的最小间隔，防崩溃自旋
_HEALTH_CACHE_TTL = 5.0        # 健康检查结果缓存，避免每次调用都打 /health
_LOG_MAX_BYTES = 2 * 1024 * 1024

_lock = threading.Lock()
_proc: Optional[subprocess.Popen] = None
_resolver_proc: Optional[subprocess.Popen] = None
_api_key: str = ""
_last_start_ts: float = 0.0
_last_health_ts: float = 0.0
_last_health_ok: bool = False
_last_error: str = ""
_node_install: dict = {"state": "idle", "detail": ""}


def _find_node() -> str:
    """Node 探测走 node_runtime（带缓存）；找不到返回空串。"""
    import node_runtime
    return node_runtime.find_node()


def cache_max_mb() -> int:
    try:
        return max(0, int(config.read("hgdj_cache_max_mb", 2048) or 0))
    except (TypeError, ValueError):
        _log.debug("hgdj_cache_max_mb parse failed", exc_info=True)
        return 2048


def _write_runtime_config() -> Path:
    """由内嵌模板生成 state/hongguo/config.json（原子写，保留 upstream 段）。"""
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    try:
        cfg = json.loads(CONFIG_TEMPLATE.read_text(encoding="utf-8"))
        if not isinstance(cfg, dict):
            cfg = {}
    except (OSError, ValueError):
        _log.warning("hongguo config template unreadable, using empty", exc_info=True)
        cfg = {}
    api = cfg.get("api") if isinstance(cfg.get("api"), dict) else {}
    api.update({"host": HOST, "port": PORT})
    cfg["api"] = api
    launcher = cfg.get("launcher") if isinstance(cfg.get("launcher"), dict) else {}
    launcher["open_browser"] = False
    cfg["launcher"] = launcher
    runtime = cfg.get("runtime") if isinstance(cfg.get("runtime"), dict) else {}
    runtime["data_dir"] = str(STATE_DIR)
    cache = runtime.get("cache") if isinstance(runtime.get("cache"), dict) else {}
    cache["max_files"] = 0  # 只按字节上限清理（HONGGUO_CACHE_MAX_MB）
    runtime["cache"] = cache
    cfg["runtime"] = runtime
    out = STATE_DIR / "config.json"
    statejson.atomic_write_json(out, cfg, indent=2)
    return out


def _spawn() -> bool:
    """拉起子进程（调用方持 _lock）。成功返回 True。"""
    global _proc, _api_key, _last_start_ts, _last_error, _last_health_ok
    if not features.HONGGUO:
        return False  # 红果已移除：任何路径都不拉起引擎
    node = _find_node()
    if not node:
        _last_error = "未找到 Node 运行时（需 NAS 安装 nodejs_v24）"
        _log.warning("hongguo engine: %s", _last_error)
        return False
    if not ENTRY.is_file():
        _last_error = "内嵌引擎文件缺失（assets/hongguo/embedded.js）"
        _log.warning("hongguo engine: %s", _last_error)
        return False
    now = time.time()
    if now - _last_start_ts < _START_MIN_INTERVAL:
        return False
    _last_start_ts = now
    try:
        cfg_path = _write_runtime_config()
        # apikeys.json 由 Node 引擎写入（外部写路径），拉起前收紧 0600
        statejson.tighten_permissions(STATE_DIR / "apikeys.json")
        CACHE_DIR.mkdir(parents=True, exist_ok=True)
        log_path = STATE_DIR / "engine.log"
        # 批D-9b：大小+时间双轮转总量封顶（此前只在超 2MB 时留 .1 一份，
        # 运行中写满无上限；轮转在拉起前做，运行期靠单文件上限+下次拉起）
        rotate_log_file(log_path, max_bytes=_LOG_MAX_BYTES)
        log_f = open(log_path, "ab")
    except OSError:
        _last_error = "state/hongguo 目录不可写"
        _log.warning("hongguo engine state prepare failed", exc_info=True)
        return False
    env = dict(os.environ)
    env.update({
        "PORT": str(PORT),
        "BIND_HOST": HOST,
        "HONGGUO_DATA_DIR": str(STATE_DIR),
        "HONGGUO_KEYS_FILE": str(STATE_DIR / "apikeys.json"),
        "HONGGUO_CONFIG": str(cfg_path),
        "HONGGUO_CACHE_MAX_MB": str(cache_max_mb()),
        "HONGGUO_CACHE_MAX_FILES": "0",
        "RATE_PER_MIN": "600",
        "WEB_DIR": str(STATE_DIR / "no-web"),
    })
    try:
        _proc = subprocess.Popen(
            [node, str(ENTRY)],
            cwd=str(STATE_DIR),
            env=env,
            stdout=log_f,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )
    except OSError:
        _last_error = "Node 子进程拉起失败"
        _log.warning("hongguo engine spawn failed", exc_info=True)
        _proc = None
        return False
    finally:
        log_f.close()
    _api_key = ""
    _last_health_ok = False
    _last_error = ""
    _log.info("hongguo engine started pid=%s port=%s", _proc.pid, PORT)
    _spawn_resolver()
    return True


def _spawn_resolver() -> None:
    """拉起官方 resolver（MacCMS 映射层，127.0.0.1:18821）。

    与官方同架构：内核 compat /api/* → resolver driver
    → MacCMS provide/vod，插件登记为普通 CMS 源 + 独立库。
    """
    global _resolver_proc
    if not features.HONGGUO:
        return  # 红果已移除：不拉起 resolver（18821）
    if _resolver_proc is not None and _resolver_proc.poll() is None:
        return
    resolver_dir = _PROXY_DIR / "assets" / "hongguo-resolver"
    entry = resolver_dir / "server.py"
    if not entry.is_file():
        _log.warning("hongguo resolver entry missing: %s", entry)
        return
    env = dict(os.environ)
    env.update({"MR_HOST": "127.0.0.1", "MR_PORT": "18821"})
    try:
        rotate_log_file(STATE_DIR / "resolver.log",
                        max_bytes=_LOG_MAX_BYTES)
        log_f = open(STATE_DIR / "resolver.log", "ab")
        try:
            _resolver_proc = subprocess.Popen(
                [sys.executable, str(entry)],
                cwd=str(resolver_dir), env=env,
                stdout=log_f, stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL, start_new_session=True)
        finally:
            log_f.close()
        _log.info("hongguo resolver started pid=%s", _resolver_proc.pid)
    except OSError:
        _log.warning("hongguo resolver spawn failed", exc_info=True)
        _resolver_proc = None


def _proc_alive() -> bool:
    return _proc is not None and _proc.poll() is None


async def _health_ok() -> bool:
    global _last_health_ts, _last_health_ok
    now = time.time()
    if _last_health_ok and now - _last_health_ts < _HEALTH_CACHE_TTL:
        return True
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(3), trust_env=False) as c:
            r = await c.get(f"{BASE_URL}/health")
            ok = r.status_code == 200
    except httpx.HTTPError:
        _log.debug("hongguo engine health check failed", exc_info=True)
        ok = False
    _last_health_ts = now
    _last_health_ok = ok
    return ok


async def api_key() -> str:
    """取引擎本地密钥（/api-key 自动签发）；失败返回空串。"""
    global _api_key
    if not features.HONGGUO:
        return ""
    if _api_key:
        return _api_key
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(5), trust_env=False) as c:
            r = await c.get(f"{BASE_URL}/api-key")
            if r.status_code == 200:
                _api_key = str((r.json() or {}).get("api_key") or "")
    except (httpx.HTTPError, ValueError):
        _log.debug("hongguo engine api-key fetch failed", exc_info=True)
    return _api_key


async def ensure_running() -> bool:
    """确保引擎在跑且健康；需要时拉起并等就绪（最多约 15 秒）。

    健康优先：proxy 重启后旧引擎子进程可能仍在监听（孤儿），
    直接复用它，避免端口冲突；stop() 会按 cmdline 找回并停掉。
    """
    global _last_error
    if not features.HONGGUO:
        return False  # 红果已移除：不探活、不启动、不拉 resolver
    if await _health_ok():
        await api_key()
        _spawn_resolver()  # resolver 挂了自动拉起（poll 幂等）
        return True
    if _proc_alive():
        # 自己拉起的进程活着但不健康（卡死）：先停再重拉
        _log.warning("hongguo engine alive but unhealthy, restarting")
        stop()
    with _lock:
        if not _proc_alive():
            if not _spawn():
                return False
    for _ in range(30):
        if not _proc_alive():
            with _lock:
                if not _last_error:
                    _last_error = "引擎进程启动后退出（见 state/hongguo/engine.log）"
            _log.warning("hongguo engine exited during startup")
            return False
        if await _health_ok():
            await api_key()
            _spawn_resolver()
            return True
        await asyncio.sleep(0.5)
    _log.warning("hongguo engine health timeout")
    return False


def _orphan_pid() -> int:
    """按 /proc cmdline 找残留的内嵌引擎进程（proxy 重启后的孤儿）。"""
    needle = str(ENTRY)
    try:
        entries = os.listdir("/proc")
    except OSError:
        _log.debug("hongguo orphan scan: /proc unreadable", exc_info=True)
        return 0
    for name in entries:
        if not name.isdigit() or int(name) == os.getpid():
            continue
        try:
            with open(f"/proc/{name}/cmdline", "rb") as f:
                cmd = f.read().decode("utf-8", "ignore")
        except OSError:
            continue
        if needle in cmd:
            return int(name)
    return 0


def stop() -> None:
    """停引擎（开关关闭/进程退出时），含 proxy 重启后残留的孤儿进程。"""
    global _proc, _api_key, _last_health_ok, _resolver_proc
    with _lock:
        proc, _proc = _proc, None
        rproc, _resolver_proc = _resolver_proc, None
    if rproc is not None and rproc.poll() is None:
        try:
            rproc.terminate()
        except OSError:
            _log.debug("hongguo resolver terminate failed", exc_info=True)
    _api_key = ""
    _last_health_ok = False
    if proc is not None and proc.poll() is None:
        try:
            proc.terminate()
            proc.wait(timeout=3)
        except (OSError, subprocess.TimeoutExpired):
            _log.debug("hongguo engine terminate failed, killing", exc_info=True)
            try:
                proc.kill()
            except OSError:
                _log.debug("hongguo engine kill failed", exc_info=True)
        _log.info("hongguo engine stopped")
        return
    pid = _orphan_pid()
    if pid:
        try:
            os.kill(pid, 15)  # SIGTERM
            _log.info("hongguo engine orphan stopped pid=%s", pid)
        except OSError:
            _log.debug("hongguo engine orphan kill failed", exc_info=True)


def cache_usage() -> tuple[int, int]:
    """解密缓存 (字节数, 文件数)；目录不存在返回 (0, 0)。"""
    total = 0
    count = 0
    try:
        for p in CACHE_DIR.iterdir():
            try:
                if p.is_file():
                    total += p.stat().st_size
                    count += 1
            except OSError:
                _log.debug("hongguo cache stat failed: %s", p, exc_info=True)
    except OSError:
        _log.debug("hongguo cache dir unreadable", exc_info=True)
    return total, count


def status() -> dict:
    """管理页状态（同步、廉价，不打网络）。"""
    if not features.HONGGUO:
        # 红果已移除：报 disabled，不扫缓存目录/不探 Node；
        # pid 仍如实报残留孤儿（启动清理 stop 后应为 0）。
        pid = _proc.pid if _proc_alive() else _orphan_pid()
        return {
            "disabled": True, "enabled": False,
            "running": bool(pid), "pid": pid, "port": PORT,
            "node": "", "cache_bytes": 0, "cache_files": 0,
            "cache_max_mb": 0, "last_error": "红果模块已移除",
            "node_install": {"state": "disabled",
                             "detail": "红果模块已移除"},
            "resolver_alive": bool(
                _resolver_proc and _resolver_proc.poll() is None),
            "loadavg": [],
        }
    total, count = cache_usage()
    pid = _proc.pid if _proc_alive() else _orphan_pid()
    return {
        "running": bool(pid),
        "pid": pid,
        "port": PORT,
        "node": _find_node(),
        "cache_bytes": total,
        "cache_files": count,
        "cache_max_mb": cache_max_mb(),
        "last_error": _last_error,
        "node_install": dict(_node_install),
        "resolver_alive": bool(_resolver_proc and _resolver_proc.poll() is None),
        "loadavg": [round(x, 2) for x in os.getloadavg()] if hasattr(os, "getloadavg") else [],
    }


atexit.register(stop)


def node_version(path: str = "") -> str:
    """node --version 输出（如 v24.11.0）；失败返回空串。"""
    node = path or _find_node()
    if not node:
        return ""
    try:
        r = subprocess.run([node, "--version"], capture_output=True,
                           text=True, timeout=8)
        return (r.stdout or "").strip()
    except (OSError, subprocess.TimeoutExpired):
        _log.debug("node --version failed", exc_info=True)
        return ""


async def diagnose() -> list[dict]:
    """环境检测（引擎层）：逐项返回 {name, ok, detail}，供管理页展示。

    只做廉价检查 + 一次 /health；上游列表/取流检测在 hgdj.diagnose
    里接力（需要库内样本）。检测本身不拉起引擎——先报告现状，
    拉起由调用方在检测后决定，避免掩盖「引擎没在跑」这个事实。
    """
    if not features.HONGGUO:
        return [{"name": "红果模块", "ok": False,
                 "detail": "已移除（disabled）"}]
    checks: list[dict] = []
    node = _find_node()
    if node:
        ver = await asyncio.to_thread(node_version, node)
        checks.append({"name": "Node 运行时", "ok": bool(ver),
                       "detail": f"{node} {ver}".strip()})
    else:
        checks.append({"name": "Node 运行时", "ok": False,
                       "detail": "未找到（应用中心装 Node.js v24，或点「一键补装」）"})
    checks.append({"name": "内嵌引擎文件", "ok": ENTRY.is_file(),
                   "detail": str(ENTRY) if ENTRY.is_file() else "assets/hongguo/embedded.js 缺失"})
    try:
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        probe = STATE_DIR / ".write-probe"
        probe.write_text("ok", encoding="utf-8")
        probe.unlink()
        checks.append({"name": "状态目录可写", "ok": True, "detail": str(STATE_DIR)})
    except OSError as e:
        checks.append({"name": "状态目录可写", "ok": False,
                       "detail": f"{STATE_DIR}: {type(e).__name__}"})
    healthy = await _health_ok()
    pid = _proc.pid if _proc_alive() else _orphan_pid()
    checks.append({"name": "引擎进程/端口", "ok": healthy,
                   "detail": (f"pid={pid} {BASE_URL} 健康" if healthy
                              else f"{BASE_URL} 无响应" + (f"（pid={pid}）" if pid else ""))})
    if healthy:
        key = await api_key()
        checks.append({"name": "本地 API 密钥", "ok": bool(key),
                       "detail": "已签发" if key else "/api-key 未返回密钥"})
    total, count = cache_usage()
    checks.append({"name": "解密缓存", "ok": True,
                   "detail": f"{total // 1048576} MB / {count} 集（上限 {cache_max_mb()} MB）"})
    if _last_error:
        checks.append({"name": "最近错误", "ok": False, "detail": _last_error})
    return checks


# ---- Node 补装下载加固（批D-8b）----
# 此前 SHASUMS「拿到才校验」：镜像可下任意可执行文件；整包入内存
# 无上限；非原子落盘后 chmod 执行。现：SHASUMS 拿不到/无条目/
# 校验不一致即中止该源（两源都失败整体中止，绝不执行未验证镜像），
# 流式限长下载到 .part 并边下边哈希，原子 replace 后才解压，
# bin/node 同样 tmp+fsync+chmod+replace 原子落盘后才执行验版。
_NODE_INDEX_MAX = 2 * 1024 * 1024
_NODE_SHASUMS_MAX = 1024 * 1024
_NODE_TARBALL_MAX = 128 * 1024 * 1024
_NODE_BIN_MAX = 256 * 1024 * 1024


async def _stream_limited(client, url: str, max_bytes: int) -> bytes:
    """流式限长 GET 小文件（index/SHASUMS）；超限/非 200 抛错。"""
    async with client.stream("GET", url) as r:
        if r.status_code != 200:
            raise httpx.HTTPStatusError(
                f"HTTP {r.status_code}", request=r.request, response=r)
        chunks, got = [], 0
        async for chunk in r.aiter_bytes(64 * 1024):
            got += len(chunk)
            if got > max_bytes:
                raise ValueError(f"响应体积超限: {url}")
            chunks.append(chunk)
        return b"".join(chunks)


async def _fetch_node_shasum(client, base: str, fname: str) -> str:
    """取 SHASUMS256 中 fname 的期望摘要；拿不到/无条目抛错中止。"""
    import re as _re
    raw = await _stream_limited(client, f"{base}/SHASUMS256.txt",
                                _NODE_SHASUMS_MAX)
    for line in raw.decode("utf-8", "replace").splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[1].lstrip("*") == fname:
            digest = parts[0].strip().lower()
            if _re.fullmatch(r"[0-9a-f]{64}", digest):
                return digest
            raise ValueError("SHASUMS256 摘要格式异常")
    raise ValueError(f"SHASUMS256 无 {fname} 条目")


async def _download_node_tarball(client, base: str, fname: str,
                                 dest: Path) -> Path:
    """先验 SHASUMS 再流式限长下载到 .part，哈希一致才原子落盘。

    任一步失败抛错且不留 dest；调用方换源重试或整体中止。"""
    import hashlib
    expect = await _fetch_node_shasum(client, base, fname)
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.is_symlink():
        raise ValueError("Node 下载目标是符号链接，拒绝写入")
    part = dest.with_name(dest.name + f".part-{os.getpid()}")
    if part.is_symlink():
        part.unlink()
    h = hashlib.sha256()
    got = 0
    try:
        async with client.stream("GET", f"{base}/{fname}") as r:
            if r.status_code != 200:
                raise httpx.HTTPStatusError(
                    f"HTTP {r.status_code}", request=r.request, response=r)
            with open(part, "wb") as f:
                async for chunk in r.aiter_bytes(1 << 20):
                    got += len(chunk)
                    if got > _NODE_TARBALL_MAX:
                        raise ValueError("Node 安装包体积超限，已中止")
                    h.update(chunk)
                    f.write(chunk)
                f.flush()
                os.fsync(f.fileno())
        if got <= 5_000_000:
            raise ValueError("Node 安装包体积异常（过小）")
        if h.hexdigest() != expect:
            raise ValueError("Node 安装包 sha256 与 SHASUMS256 不一致，已中止")
        os.replace(part, dest)
    except BaseException:
        try:
            part.unlink(missing_ok=True)
        except OSError:
            _log.debug("node part cleanup failed", exc_info=True)
        raise
    return dest


async def install_node() -> dict:
    """一键补装 Node：下载官方 LTS tarball，只抽 bin/node 到 state。

    不依赖飞牛应用中心：查 nodejs.org 版本索引选最新 v24 LTS，
    官方源失败切 npmmirror；SHASUMS256 必验（拿不到/不一致即
    中止，不执行未验证镜像，批D-8b）。
    全程状态写 _node_install 供管理页轮询；已装则直接返回。
    """
    if not features.HONGGUO:
        return {"state": "disabled", "detail": "红果模块已移除"}
    if _node_install.get("state") == "running":
        return dict(_node_install)
    existing = _find_node()
    if existing and node_version(existing):
        _node_install.update(state="done",
                             detail=f"已有 Node：{existing} {node_version(existing)}")
        return dict(_node_install)
    _node_install.update(state="running", detail="查询 Node 版本…")

    async def _run() -> None:
        import hashlib
        import platform
        import tarfile
        arch = {"x86_64": "x64", "amd64": "x64",
                "aarch64": "arm64", "arm64": "arm64"}.get(
                    platform.machine().lower(), "")
        if not arch:
            _node_install.update(state="failed",
                                 detail=f"不支持的架构：{platform.machine()}")
            return
        try:
            async with httpx.AsyncClient(
                    timeout=httpx.Timeout(30, read=120),
                    follow_redirects=True) as c:
                ver = ""
                for index_url in ("https://nodejs.org/dist/index.json",
                                  "https://npmmirror.com/mirrors/node/index.json"):
                    try:
                        import json as _json
                        raw = await _stream_limited(
                            c, index_url, _NODE_INDEX_MAX)
                        for row in _json.loads(raw.decode("utf-8")):
                            v = str(row.get("version") or "")
                            if v.startswith("v24.") and row.get("lts"):
                                ver = v
                                break
                    except (httpx.HTTPError, ValueError, AttributeError):
                        _log.debug("node index fetch failed: %s", index_url,
                                   exc_info=True)
                    if ver:
                        break
                if not ver:
                    _node_install.update(state="failed",
                                         detail="查不到 Node v24 LTS 版本（网络不通？）")
                    return
                fname = f"node-{ver}-linux-{arch}.tar.xz"
                _node_install.update(detail=f"下载 {fname}…")
                STATE_DIR.mkdir(parents=True, exist_ok=True)
                tar_path = STATE_DIR / fname
                last_err = ""
                for base in (f"https://nodejs.org/dist/{ver}",
                             f"https://npmmirror.com/mirrors/node/{ver}"):
                    try:
                        await _download_node_tarball(c, base, fname, tar_path)
                        last_err = ""
                        break
                    except (httpx.HTTPError, ValueError, OSError) as exc:
                        _log.debug("node verified download failed: %s",
                                   base, exc_info=True)
                        last_err = f"{type(exc).__name__}: {exc}"
                if last_err:
                    _node_install.update(
                        state="failed",
                        detail=f"Node 下载/校验失败（未执行未验证包）：{last_err}")
                    return
            _node_install.update(detail="解压 bin/node…")
            try:
                with tarfile.open(tar_path, "r:xz") as tf:
                    member = next(
                        (m for m in tf.getmembers()
                         if m.name.endswith("/bin/node") and m.isfile()), None)
                    if member is None:
                        _node_install.update(state="failed",
                                             detail="安装包里没有 bin/node")
                        return
                    src = tf.extractfile(member)
                    if src is None:
                        _node_install.update(state="failed",
                                             detail="bin/node 解压失败")
                        return
                    # 原子落盘：tmp 流式限长写+fsync+chmod 后 replace，
                    # 落盘完成前绝不执行（批D-8b）
                    BUNDLED_NODE.parent.mkdir(parents=True, exist_ok=True)
                    if BUNDLED_NODE.is_symlink():
                        _node_install.update(state="failed",
                                             detail="Node 落点是符号链接，拒绝写入")
                        return
                    tmp_node = BUNDLED_NODE.with_name(
                        f".node.tmp-{os.getpid()}")
                    got = 0
                    try:
                        with open(tmp_node, "wb") as out:
                            while True:
                                chunk = src.read(1 << 20)
                                if not chunk:
                                    break
                                got += len(chunk)
                                if got > _NODE_BIN_MAX:
                                    raise ValueError("bin/node 体积超限")
                                out.write(chunk)
                            out.flush()
                            os.fsync(out.fileno())
                        os.chmod(tmp_node, 0o755)
                        os.replace(tmp_node, BUNDLED_NODE)
                    except BaseException:
                        tmp_node.unlink(missing_ok=True)
                        raise
            finally:
                tar_path.unlink(missing_ok=True)
            import node_runtime as _nr
            _nr.invalidate()
            ver_out = node_version(str(BUNDLED_NODE))
            if not ver_out:
                BUNDLED_NODE.unlink(missing_ok=True)
                _node_install.update(state="failed",
                                     detail="补装的 Node 无法运行（架构/库不匹配）")
                return
            _nr.invalidate()
            _node_install.update(state="done",
                                 detail=f"已补装 Node {ver_out} → {BUNDLED_NODE}")
            _log.info("hongguo node installed: %s", ver_out)
        except Exception as e:  # noqa: BLE001 补装失败只报状态不抛
            _log.warning("hongguo node install failed", exc_info=True)
            _node_install.update(state="failed",
                                 detail=f"补装失败：{type(e).__name__}: {e}")

    asyncio.get_running_loop().create_task(_run())
    return dict(_node_install)


def log_tail(lines: int = 6) -> list[str]:
    """engine.log 最后几行（诊断用，截断长行）。"""
    try:
        text = (STATE_DIR / "engine.log").read_text(
            encoding="utf-8", errors="replace")
    except OSError:
        return []
    return [ln[:300] for ln in text.splitlines()[-lines:] if ln.strip()]
