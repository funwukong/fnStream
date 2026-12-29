#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""源池 py 运行时：TVBox py 蜘蛛沙盒子进程运行。

脚本按 api 地址下载缓存（state/sourcepool/py_cache/，24h 刷新、
5MB 上限，下载逐跳 SSRF 校验），每次调用起独立子进程
（py_spider_runner.py）执行 Spider 方法，超时/输出超限杀进程。
蜘蛛代码不进主进程；父进程 root 时子进程降权 nobody 运行。
内核边界：子进程 Landlock 文件限制 + seccomp 禁 socket/exec，
网络出口经本模块 RPC 代理代发（逐跳 SSRF 校验、私网恒拒，
不随 allow_private_sources 局域网源开关放行）。
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import httpx

from fnlog import get_logger

_log = get_logger("sourcepool")
MAX_SCRIPT_BYTES = 5 * 1024 * 1024
SCRIPT_TTL_S = 24 * 3600
CALL_TIMEOUT_S = 30.0
# 父进程输出上限：蜘蛛狂刷 stdout/stderr 不能把主进程内存打爆
MAX_STDOUT_BYTES = 8 * 1024 * 1024
MAX_STDERR_BYTES = 1024 * 1024


class PySpiderError(ValueError):
    pass


def _cache_dir() -> Path:
    env = os.environ.get("FNM_STATE_DIR")
    base = Path(env) if env else \
        Path(__file__).resolve().parent.parent / "state"
    d = base / "sourcepool" / "py_cache"
    d.mkdir(parents=True, exist_ok=True)
    return d


async def _script_path(api: str) -> Path:
    api = str(api or "").strip()
    if not api.startswith(("http://", "https://")):
        raise PySpiderError("py 源 api 不是 http(s) 脚本地址")
    key = hashlib.sha256(api.encode()).hexdigest()[:24]
    path = _cache_dir() / f"{key}.py"
    if path.exists() and time.time() - path.stat().st_mtime < SCRIPT_TTL_S:
        return path
    try:
        # 逐跳 SSRF 校验且私网恒拒：与 allow_private_sources
        # 解耦（开局域网自建源不放行脚本拉内网）；手动跟随
        # 重定向每跳 _assert_public_host + peer IP 复核。
        import netutil
        from urllib.parse import urljoin
        async with httpx.AsyncClient(timeout=20, trust_env=False,
                                     follow_redirects=False) as client:
            url = api
            for _hop in range(6):
                _assert_public_host(url)
                await netutil.validate_public_http_url_async(url)
                req = client.build_request(
                    "GET", url, headers={"User-Agent": "Mozilla/5.0"})
                r = await client.send(req, stream=True,
                                      follow_redirects=False)
                try:
                    netutil._check_peer(r, url, "")
                    loc = r.headers.get("location")
                    if r.status_code in (301, 302, 303, 307, 308) \
                            and loc:
                        url = urljoin(url, loc)
                        continue
                    if r.status_code != 200:
                        raise PySpiderError(
                            f"py 脚本下载 HTTP {r.status_code}")
                    chunks, total = [], 0
                    async for chunk in r.aiter_bytes():
                        total += len(chunk)
                        if total > MAX_SCRIPT_BYTES:
                            raise PySpiderError("py 脚本超过 5MB 上限")
                        chunks.append(chunk)
                    break
                finally:
                    await r.aclose()
            else:
                raise PySpiderError("py 脚本下载重定向跳数超限")
    except PySpiderError:
        raise
    except (httpx.HTTPError, ValueError, OSError, RuntimeError,
            TimeoutError) as exc:
        # 含 netutil BlockedUrlError/DnsResolveError（ValueError 子类）
        if path.exists():
            _log.debug("py script refresh failed, use cache: %s", api,
                       exc_info=True)
            return path
        raise PySpiderError(f"py 脚本下载失败：{exc}") from exc
    data = b"".join(chunks)
    if b"class Spider" not in data:
        raise PySpiderError("py 脚本未找到 Spider 类")
    tmp = path.with_suffix(".tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)
    return path


def _nobody_ids() -> tuple[int, int] | None:
    """父进程 root 时的子进程降权目标（nobody）；非 root 返回 None。"""
    if not hasattr(os, "geteuid") or os.geteuid() != 0:
        return None
    try:
        import pwd
        rec = pwd.getpwnam("nobody")
        return int(rec.pw_uid), int(rec.pw_gid)
    except (ImportError, KeyError, OSError, ValueError):
        _log.debug("nobody account lookup failed, use 65534",
                   exc_info=True)
        return 65534, 65534

MAX_RPC_RESPONSE_BYTES = 20 * 1024 * 1024
MAX_RPC_REQUEST_BYTES = 5 * 1024 * 1024


def _assert_public_host(url: str) -> None:
    """蜘蛛出口私网恒拒：与 allow_private_sources 解耦（开局域网
    自建源不等于放行不可信蜘蛛脚本拉内网，2026-12-28 复核 P1）。"""
    import ipaddress
    import socket
    from urllib.parse import urlparse
    host = (urlparse(url).hostname or "").strip().lower()
    if not host:
        raise PySpiderError("py 蜘蛛请求地址无主机名")
    try:
        ips = [ipaddress.ip_address(host)]
    except ValueError:
        try:
            infos = socket.getaddrinfo(host, None)
        except OSError as exc:
            raise PySpiderError(f"py 蜘蛛请求 DNS 失败：{host}") from exc
        ips = []
        for info in infos:
            try:
                ips.append(ipaddress.ip_address(info[4][0]))
            except (ValueError, IndexError):
                continue
    for ip in ips:
        if ip.is_private or ip.is_loopback or ip.is_link_local \
                or ip.is_reserved or ip.is_multicast \
                or ip.is_unspecified:
            raise PySpiderError(f"py 蜘蛛禁止访问私网地址：{host}")


def _fetch_for_spider(req: dict) -> dict:
    """父进程代发蜘蛛 HTTP 请求：逐跳 SSRF 校验 + 私网恒拒 +
    响应限长。返回 {status,headers,content_b64,url} 或 {error}。"""
    url = str(req.get("url") or "")
    method = str(req.get("method") or "GET").upper()
    if method not in ("GET", "POST", "HEAD", "PUT", "DELETE"):
        return {"error": f"py 蜘蛛不支持的请求方法 {method}"}
    if not url.startswith(("http://", "https://")):
        return {"error": "py 蜘蛛只允许 http(s) 请求"}
    body = base64.b64decode(req.get("body_b64") or "")
    if len(body) > MAX_RPC_REQUEST_BYTES:
        return {"error": "py 蜘蛛请求体超过 5MB 上限"}
    headers = {str(k): str(v) for k, v in
               (req.get("headers") or {}).items()
               if str(k).lower() not in
               ("host", "content-length", "connection")}
    timeout = min(max(float(req.get("timeout") or 15), 1.0), 30.0)
    allow_redirects = req.get("allow_redirects", True) is not False
    # verify=False 只关 TLS 证书校验（IP 域名源常态），SSRF 私网
    # 逐跳校验与 peer IP 复核照常，不随之放行。
    verify = req.get("verify", True) is not False
    try:
        _assert_public_host(url)
        import netutil
        with httpx.Client(timeout=timeout, trust_env=False,
                          verify=verify,
                          follow_redirects=False) as client:
            request = client.build_request(
                method, url, headers=headers,
                content=body if body else None)
            # 重定向逐跳复核私网恒拒：safe_send_sync 的校验随
            # allow_private_sources 放行，故每跳先自查终址主机；
            # 这里用 stream 模式手动跟随以便逐跳 _assert。
            for _hop in range(6):
                _assert_public_host(str(request.url))
                # 手动跟随重定向逐跳自查（safe_send_sync 校验随
                # allow_private_sources 放行，不满足私网恒拒）；
                # peer IP 复核防 DNS 重绑定到私网。
                netutil.validate_public_http_url(str(request.url))
                r = client.send(request, stream=True,
                                follow_redirects=False)
                netutil._check_peer(r, str(request.url), "")
                try:
                    loc = r.headers.get("location")
                    if allow_redirects and r.status_code in \
                            (301, 302, 303, 307, 308) and loc:
                        from urllib.parse import urljoin
                        nxt = urljoin(str(request.url), loc)
                        _assert_public_host(nxt)
                        if r.status_code == 303:
                            method, body = "GET", b""
                        request = client.build_request(
                            method, nxt, headers=headers,
                            content=body if body else None)
                        continue
                    chunks, total = [], 0
                    for chunk in r.iter_bytes():
                        total += len(chunk)
                        if total > MAX_RPC_RESPONSE_BYTES:
                            return {"error": "py 蜘蛛响应超过 20MB 上限"}
                        chunks.append(chunk)
                    return {"status": r.status_code,
                            "headers": dict(r.headers),
                            "content_b64": base64.b64encode(
                                b"".join(chunks)).decode(),
                            "url": str(r.url)}
                finally:
                    r.close()
            return {"error": "py 蜘蛛请求重定向跳数超限"}
    except PySpiderError as exc:
        return {"error": str(exc)}
    except (httpx.HTTPError, ValueError, OSError, RuntimeError,
            TimeoutError) as exc:
        return {"error": f"py 蜘蛛请求失败：{exc}"}


def _rpc_server(req_r: int, resp_w: int) -> None:
    """RPC 通道服务线程：逐行读请求、代发、回一行 JSON。"""
    buf = b""
    try:
        while True:
            chunk = os.read(req_r, 65536)
            if not chunk:
                break
            buf += chunk
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                if not line.strip():
                    continue
                try:
                    out = _fetch_for_spider(json.loads(line.decode()))
                except (ValueError, TypeError) as exc:
                    out = {"error": f"py 蜘蛛请求格式错误：{exc}"}
                os.write(resp_w, json.dumps(out).encode() + b"\n")
    except OSError:
        _log.debug("py spider rpc channel closed", exc_info=True)
    finally:
        for fd in (req_r, resp_w):
            try:
                os.close(fd)
            except OSError:
                _log.debug("py spider rpc fd close failed",
                           exc_info=True)



def _run_sync(script: Path, method: str, args: list,
              extend: str, timeout: float) -> dict:
    runner = Path(__file__).resolve().parent / "py_spider_runner.py"
    work = _cache_dir() / script.stem
    work.mkdir(parents=True, exist_ok=True)
    drop = _nobody_ids()
    if drop:
        # work 目录归 nobody 且仅其可读写；py_cache 只给穿越（711）
        # 不给列目录。脚本源码经 stdin 传，不依赖降权后读缓存文件。
        try:
            os.chown(work, drop[0], drop[1])
            os.chmod(work, 0o700)
        except OSError:
            # 无 CAP_CHOWN 的 root（容器）chown 失败：退而放宽
            # work 目录权限让 nobody 能写缓存，Landlock 仍把
            # 蜘蛛 confine 在此目录内
            _log.debug("py work chown failed, chmod fallback",
                       exc_info=True)
            try:
                os.chmod(work, 0o777)
            except OSError:
                _log.debug("py work chmod fallback failed",
                           exc_info=True)
        try:
            os.chmod(_cache_dir(), 0o711)
            # 存量缓存文件（旧版 root 运行留下的）一并转 nobody，
            # 否则降权后蜘蛛写自己的缓存文件会权限拒绝。lchown
            # 不跟随符号链接，防蜘蛛预埋链接让 root 改外部文件归属。
            count = 0
            for root_dir, dirs, files in os.walk(work):
                for name in dirs + files:
                    count += 1
                    if count > 2000:
                        break
                    try:
                        os.lchown(os.path.join(root_dir, name),
                                  drop[0], drop[1])
                    except OSError:
                        _log.debug("py work file chown failed",
                                   exc_info=True)
                if count > 2000:
                    break
        except OSError:
            _log.debug("py work dir permission adapt failed",
                       exc_info=True)
    try:
        source = Path(script).read_bytes()
    except OSError as exc:
        raise PySpiderError(f"py 脚本缓存读取失败：{exc}") from exc
    # RPC 双管道：子进程 seccomp 禁 socket，网络经父进程代发。
    # pass_fds 保持 fd 号不变，payload 把号告诉 runner。
    req_r, req_w = os.pipe()
    resp_r, resp_w = os.pipe()
    try:
        shim_source = (Path(__file__).resolve().parent
                       / "py_crypto_shim.py").read_bytes()
    except OSError as exc:
        _log.debug("crypto shim read failed", exc_info=True)
        shim_source = b""
    payload = json.dumps({
        "script": str(script),
        "script_b64": base64.b64encode(source).decode(),
        "crypto_shim_b64": base64.b64encode(shim_source).decode(),
        "method": method, "args": args, "extend": extend,
        "cache_dir": str(work), "timeout_s": float(timeout),
        "drop_uid": drop[0] if drop else None,
        "drop_gid": drop[1] if drop else None,
        "rpc_req_fd": req_w, "rpc_resp_fd": resp_r,
        "sandbox_relaxed": os.environ.get(
            "FNSTREAM_PY_SANDBOX_RELAXED") == "1"},
        ensure_ascii=False)
    # 降权后绝对路径可能因父目录权限不可穿越，HOME/TMPDIR 用相对
    # 路径（cwd 已是 work），tempfile/缓存写都落 work 内。
    home = "." if drop else str(work)
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"),
           "HOME": home, "TMPDIR": home,
           "PYTHONIOENCODING": "utf-8", "PYTHONDONTWRITEBYTECODE": "1"}
    try:
        proc = subprocess.Popen(
            [sys.executable, str(runner)], stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            env=env, cwd=str(work), pass_fds=(req_w, resp_r))
    except OSError as exc:
        for fd in (req_r, req_w, resp_r, resp_w):
            try:
                os.close(fd)
            except OSError:
                _log.debug("py spider rpc fd close failed",
                           exc_info=True)
        raise PySpiderError(f"py 蜘蛛子进程启动失败：{exc}") from exc
    os.close(req_w)
    os.close(resp_r)
    rpc_thread = threading.Thread(
        target=_rpc_server, args=(req_r, resp_w), daemon=True)
    rpc_thread.start()
    out_buf, err_buf, over = [], [], []

    def _reader(stream, buf, cap, tag):
        total = 0
        try:
            while True:
                chunk = stream.read1(65536) \
                    if hasattr(stream, "read1") else stream.read(65536)
                if not chunk:
                    break
                total += len(chunk)
                if total > cap:
                    over.append(tag)
                    try:
                        proc.kill()
                    except OSError:
                        _log.debug("py spider kill on output cap failed",
                                   exc_info=True)
                    break
                buf.append(chunk)
        except (OSError, ValueError):
            _log.debug("py spider output reader failed", exc_info=True)

    def _writer():
        try:
            proc.stdin.write(payload.encode())
            proc.stdin.close()
        except (OSError, ValueError):
            _log.debug("py spider stdin write failed", exc_info=True)

    threads = [
        threading.Thread(target=_reader,
                         args=(proc.stdout, out_buf,
                               MAX_STDOUT_BYTES, "stdout"),
                         daemon=True),
        threading.Thread(target=_reader,
                         args=(proc.stderr, err_buf,
                               MAX_STDERR_BYTES, "stderr"),
                         daemon=True),
        threading.Thread(target=_writer, daemon=True),
    ]
    for t in threads:
        t.start()
    try:
        proc.wait(timeout=float(timeout))
    except subprocess.TimeoutExpired as exc:
        proc.kill()
        proc.wait()
        raise PySpiderError(
            f"py 蜘蛛 {method} 超时（>{timeout:.0f}s）已终止") from exc
    for t in threads:
        t.join(timeout=2)
    if over:
        raise PySpiderError(
            f"py 蜘蛛输出超过上限（{over[0]}）已终止")
    stdout = b"".join(out_buf).decode("utf-8", "replace")
    stderr = b"".join(err_buf).decode("utf-8", "replace")
    lines = [ln for ln in stdout.splitlines() if ln.strip()]
    if not lines:
        tail = stderr.strip()[-300:]
        raise PySpiderError(f"py 蜘蛛无输出（exit={proc.returncode}）{tail}")
    try:
        out = json.loads(lines[-1])
    except ValueError as exc:
        raise PySpiderError("py 蜘蛛输出不是 JSON") from exc
    if not out.get("ok"):
        raise PySpiderError(str(out.get("error") or "py 蜘蛛执行失败"))
    result = out.get("result")
    result = result if isinstance(result, dict) else {"result": result}
    log_tail = str(out.get("log") or "").strip()
    if log_tail:
        result = {**result, "_spider_log": log_tail[-500:]}
    return result


async def call(api: str, method: str, args: list | None = None, *,
               extend: str = "", timeout: float = CALL_TIMEOUT_S) -> dict:
    """调蜘蛛方法（homeContent/categoryContent/detailContent/
    playerContent/searchContent），返回 dict。extend 为源 ext
    配置，传给蜘蛛 init(extend)。"""
    script = await _script_path(api)
    return await asyncio.to_thread(
        _run_sync, script, method, list(args or []), extend,
        float(timeout))
