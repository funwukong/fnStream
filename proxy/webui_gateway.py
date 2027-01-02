#!/usr/bin/env python3
"""飞牛桌面应用网关：/app/fnstream → fnStream FastAPI Unix socket。

App Center 桌面入口使用同源 HTTPS 路径 `/app/fnstream/`，并按
ui/config 中的 gatewaySocket 连接应用根目录下的 fnstream.sock。
本进程负责：
1. 接受网关注入的 HTTP 请求；
2. 去掉 `/app/fnstream` 前缀；
3. 原样转发到主代理的 Unix socket（默认 /var/run/trim_media.sock）。

媒体播放仍走 nginx 的 /v/media 主 socket；该网关仅服务桌面管理窗口。
"""
from __future__ import annotations

import os
import socket
import sys
import threading
import time
from pathlib import Path

APP_PREFIX = "/app/fnstream"
SOCK_NAME = "fnstream.sock"
MAX_HEADER = 1 << 20
# 与后端上传上限对齐：源池快照 300MB、本地 .db 200MB，留余量。
# 此前 64MB 且整包读内存：>64MB 快照经桌面网关上传被静默断开。
MAX_BODY = 320 << 20
RELAY_TIMEOUT = 300  # 大文件上传慢链路，单次 recv 间隔上限
CONNECT_RETRY_SECONDS = 8.0  # 服务重启窗口内上游 socket 短暂缺失时重试连接


def gateway_socket_path(base: Path) -> Path:
    """FPK 安装形态：repo 与 ui 同级，socket 必须在应用根目录。"""
    parent = base.resolve().parent
    if (parent / "ui").is_dir() and base.name == "repo":
        return parent / SOCK_NAME
    run = Path("/run/fnstream")
    run.mkdir(parents=True, exist_ok=True)
    return run / SOCK_NAME


def _recv_until_headers(client: socket.socket, initial: bytes = b"") -> tuple[bytes, bytes] | None:
    data = initial
    while b"\r\n\r\n" not in data:
        if len(data) > MAX_HEADER:
            return None
        chunk = client.recv(8192)
        if not chunk:
            return None
        data += chunk
    head, body = data.split(b"\r\n\r\n", 1)
    return head, body


def _content_length(head: bytes) -> int:
    for line in head.split(b"\r\n")[1:]:
        if b":" in line:
            name, _, value = line.partition(b":")
            if name.strip().lower() == b"content-length":
                try:
                    return int(value.strip())
                except ValueError:
                    return -1
    return 0


def _is_chunked(head: bytes) -> bool:
    for line in head.split(b"\r\n")[1:]:
        if b":" in line:
            name, _, value = line.partition(b":")
            if name.strip().lower() == b"transfer-encoding" \
                    and b"chunked" in value.lower():
                return True
    return False


def _send_error(client: socket.socket, status: int, reason: str,
                msg: str) -> None:
    body = ('{"code":%d,"msg":"%s"}' % (status, msg)).encode("utf-8")
    client.sendall(f"HTTP/1.1 {status} {reason}\r\n".encode()
                   + b"Content-Type: application/json; charset=utf-8\r\n"
                   + b"Content-Length: " + str(len(body)).encode()
                   + b"\r\nConnection: close\r\n\r\n" + body)


def _send_too_large(client: socket.socket) -> None:
    _send_error(client, 413, "Payload Too Large",
                "上传超过 320MB 上限，未导入")


def _forward_body(client: socket.socket, remote: socket.socket,
                  partial: bytes, length: int, chunked: bool) -> tuple[bool, bytes]:
    """流式转发请求体（不整包进内存），超 MAX_BODY 返回 False。

    Content-Length 形态按长度转发；chunked 原样转发并解析块长
    计数封顶。partial 是读请求头时已带入的 body 前缀。返回
    (成功, 多读的下个请求前缀)，keep-alive 管线请求不丢字节。
    """
    sent = 0
    buf = partial
    if chunked:
        # 逐块解析：块头行 + 数据 + CRLF，原样转发
        while True:
            while b"\r\n" not in buf:
                chunk = client.recv(65536)
                if not chunk:
                    return False, b""
                buf += chunk
            line, buf = buf.split(b"\r\n", 1)
            try:
                size = int(line.split(b";")[0].strip() or b"0", 16)
            except ValueError:
                return False, b""
            remote.sendall(line + b"\r\n")
            if size == 0:
                # 尾部 trailer 直到空行
                while b"\r\n\r\n" not in buf and not buf.startswith(b"\r\n"):
                    chunk = client.recv(65536)
                    if not chunk:
                        break
                    buf += chunk
                # trailer 只转发到空行，其后是下个请求前缀
                if buf.startswith(b"\r\n"):
                    remote.sendall(b"\r\n")
                    return True, buf[2:]
                idx = buf.find(b"\r\n\r\n")
                remote.sendall(buf[:idx + 4])
                return True, buf[idx + 4:]
            sent += size
            if sent > MAX_BODY:
                return False, b""
            need = size + 2  # 数据 + CRLF
            while need > 0:
                if not buf:
                    buf = client.recv(min(65536, need))
                    if not buf:
                        return False, b""
                take, buf = buf[:need], buf[need:]
                remote.sendall(take)
                need -= len(take)
    if length < 0 or length > MAX_BODY:
        return False, b""
    remaining = length
    while remaining > 0:
        if not buf:
            buf = client.recv(min(65536, remaining))
            if not buf:
                return False, b""
        take, buf = buf[:remaining], buf[remaining:]
        remote.sendall(take)
        remaining -= len(take)
    return True, buf


def _rewrite_request(head: bytes, marker: str = "") -> bytes:
    lines = head.split(b"\r\n")
    parts = lines[0].split()
    if len(parts) >= 2:
        method, target = parts[0], parts[1].decode("latin-1")
        path = target.split("?", 1)[0]
        if path == APP_PREFIX or path == APP_PREFIX + "/":
            target = "/v/online-admin"
        elif path.startswith(APP_PREFIX + "/"):
            target = target[len(APP_PREFIX):]
            if not target.startswith("/"):
                target = "/" + target
        lines[0] = b" ".join([method, target.encode("latin-1"), parts[2]])

    # 逐头重建，移除 Expect 和网关注入的长度外冗余头；其余原样保留。
    rebuilt = [lines[0]]
    for line in lines[1:]:
        name = line.split(b":", 1)[0].strip().lower()
        if name in (b"expect", b"connection", b"proxy-connection",
                    b"x-fnstream-gateway"):
            continue
        rebuilt.append(line)
    if marker:
        # 本机标记：证明经桌面网关转发，主应用凭此才信 X-Trim-* 身份头
        rebuilt.append(b"X-Fnstream-Gateway: " + marker.encode("ascii"))
    # 每请求一条上游连接并明示 close：响应以分帧/关闭收尾，
    # 客户端 keep-alive 由本网关逐请求循环承接（见 _handle）。
    rebuilt.append(b"Connection: close")
    return b"\r\n".join(rebuilt) + b"\r\n\r\n"


def _pump(src: socket.socket, dst: socket.socket) -> None:
    try:
        while True:
            data = src.recv(65536)
            if not data:
                break
            dst.sendall(data)
    except OSError:
        pass
    finally:
        try:
            dst.shutdown(socket.SHUT_WR)
        except OSError:
            pass


def _connect_upstream(upstream_sock: Path) -> socket.socket:
    """连上游；重启窗口 socket 缺失/拒绝时短重试（尚未发送任何
    请求字节，重试对所有方法都安全），超时抛 OSError 由调用方
    回明示 502，不再静默断开让桌面网关只显示 Bad Gateway。"""
    deadline = time.monotonic() + CONNECT_RETRY_SECONDS
    while True:
        remote = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        remote.settimeout(RELAY_TIMEOUT)
        try:
            remote.connect(str(upstream_sock))
            return remote
        except OSError:
            remote.close()
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.25)


class _Reader:
    """带缓冲的 socket 读端：响应分帧解析不丢多读字节。"""

    def __init__(self, sock: socket.socket):
        self.sock = sock
        self.buf = b""

    def read_until(self, sep: bytes, limit: int) -> bytes | None:
        while sep not in self.buf:
            if len(self.buf) > limit:
                return None
            chunk = self.sock.recv(65536)
            if not chunk:
                return None
            self.buf += chunk
        idx = self.buf.index(sep) + len(sep)
        out, self.buf = self.buf[:idx], self.buf[idx:]
        return out

    def read_some(self, n: int) -> bytes:
        if not self.buf:
            self.buf = self.sock.recv(min(65536, n))
        out, self.buf = self.buf[:n], self.buf[n:]
        return out


def _relay_response(remote: socket.socket, client: socket.socket,
                    method: str) -> int:
    """按 HTTP 分帧把响应流式转发给客户端，返回已发送字节数。

    修 bug「Bad Gateway（慢接口经桌面网关无响应）」：此前转发完
    请求体就 shutdown(SHUT_WR) 半关上游，uvicorn 把它当客户端
    断开、取消慢请求处理，桌面网关收到空响应报 Bad Gateway；
    keep-alive 复用连接的后续请求也没人读。现不半关，响应读到
    分帧结束（Content-Length / chunked / 关闭）为止。
    上游零字节关闭返回 0，调用方可对幂等请求重试或回 502。
    """
    reader = _Reader(remote)
    sent = 0
    while True:  # 跳过 1xx 中间响应（101 除外，按关闭收尾转发）
        head = reader.read_until(b"\r\n\r\n", MAX_HEADER)
        if head is None:
            return sent
        client.sendall(head)
        sent += len(head)
        parts = head.split(b"\r\n", 1)[0].split()
        status = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 0
        if 100 <= status < 200 and status != 101:
            continue
        break
    if method == "HEAD" or status in (204, 304):
        return sent
    if _is_chunked(head):
        while True:
            line = reader.read_until(b"\r\n", MAX_HEADER)
            if line is None:
                return sent
            client.sendall(line)
            sent += len(line)
            try:
                size = int(line.split(b";")[0].strip() or b"0", 16)
            except ValueError:
                return sent
            if size == 0:  # trailer 直到空行
                while True:
                    tline = reader.read_until(b"\r\n", MAX_HEADER)
                    if tline is None:
                        return sent
                    client.sendall(tline)
                    sent += len(tline)
                    if tline == b"\r\n":
                        return sent
            need = size + 2
            while need > 0:
                data = reader.read_some(need)
                if not data:
                    return sent
                client.sendall(data)
                sent += len(data)
                need -= len(data)
    length = _content_length(head)
    if length > 0 or b"content-length:" in head.lower():
        remaining = max(0, length)
        while remaining > 0:
            data = reader.read_some(remaining)
            if not data:
                break
            client.sendall(data)
            sent += len(data)
            remaining -= len(data)
        return sent
    # 无分帧头：读到上游关闭为止（已要求 Connection: close）
    while True:
        data = reader.read_some(65536)
        if not data:
            return sent
        client.sendall(data)
        sent += len(data)


def _wants_close(head: bytes) -> bool:
    lines = head.split(b"\r\n")
    version = lines[0].rsplit(b" ", 1)[-1].decode("latin-1")
    for line in lines[1:]:
        if b":" in line:
            name, _, value = line.partition(b":")
            if name.strip().lower() == b"connection":
                v = value.lower()
                if b"close" in v:
                    return True
                if b"keep-alive" in v:
                    return False
    return version.upper() != "HTTP/1.1"


def _handle(client: socket.socket, upstream_sock: Path, marker: str = "") -> None:
    """逐请求循环：客户端 keep-alive 复用同一连接时每个请求都
    重新改写前缀、单独连上游；请求体流式转发与响应转发并发
    （大上传时上游提前回错误也不死锁）。"""
    leftover = b""
    try:
        client.settimeout(RELAY_TIMEOUT)
        while True:
            received = _recv_until_headers(client, leftover)
            if received is None:
                return
            head, partial_body = received
            leftover = b""
            parts = head.split(b"\r\n", 1)[0].split()
            method = parts[0].decode("latin-1").upper() if parts else "GET"
            length = _content_length(head)
            chunked = _is_chunked(head)
            if not chunked and (length < 0 or length > MAX_BODY):
                _send_too_large(client)
                return
            if b"\r\nexpect:" in b"\r\n" + head.lower():
                client.sendall(b"HTTP/1.1 100 Continue\r\n\r\n")
            # 幂等无体请求上游零字节关闭（重启竞态）可重试一次
            attempts = 2 if method in ("GET", "HEAD") and not chunked \
                and length == 0 else 1
            sent = 0
            for attempt in range(attempts):
                try:
                    remote = _connect_upstream(upstream_sock)
                except OSError:
                    _send_error(client, 502, "Bad Gateway",
                                "fnStream 服务重启中或未就绪，请稍后刷新")
                    return
                try:
                    remote.sendall(_rewrite_request(head, marker))
                    result: dict = {}

                    def _relay() -> None:
                        try:
                            result["sent"] = _relay_response(
                                remote, client, method)
                        except OSError:
                            result["sent"] = result.get("sent", 0)

                    t = threading.Thread(target=_relay, daemon=True)
                    t.start()
                    ok, leftover = _forward_body(
                        client, remote, partial_body, length, chunked)
                    if not ok:
                        # 客户端中断/超限：掐断上游让响应线程收尾；
                        # 已有响应字节（如上游提前 413）则以它为准
                        try:
                            remote.shutdown(socket.SHUT_RDWR)
                        except OSError:
                            pass
                    t.join()
                    sent = int(result.get("sent") or 0)
                finally:
                    remote.close()
                if sent > 0:
                    break
                if attempt + 1 < attempts:
                    time.sleep(0.5)
            if sent == 0:
                _send_error(client, 502, "Bad Gateway",
                            "fnStream 服务未返回响应，请稍后刷新")
                return
            if _wants_close(head):
                return
    except OSError:
        pass
    finally:
        try:
            client.close()
        except OSError:
            pass


def serve(gateway_sock: Path, upstream_sock: Path, marker: str = "") -> None:
    gateway_sock.parent.mkdir(parents=True, exist_ok=True)
    try:
        gateway_sock.unlink()
    except FileNotFoundError:
        pass
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(str(gateway_sock))
    # 0o660 并沿用 upstream socket 的组（nginx 所在组）：本机任意 UID
    # 不再能直达管理 API；改组失败回退 0o666 不断服务（同 supervise）。
    try:
        os.chown(gateway_sock, -1, upstream_sock.stat().st_gid)
        os.chmod(gateway_sock, 0o660)
    except OSError:
        print("[fnstream-gateway] socket 改组/改权失败，回退 0o666", flush=True)
        os.chmod(gateway_sock, 0o666)
    # 压测：100 并发慢请求时 backlog 64 会让 connect 直接 EAGAIN
    server.listen(256)
    print(f"[fnstream-gateway] {gateway_sock} -> {upstream_sock}", flush=True)
    while True:
        client, _ = server.accept()
        threading.Thread(target=_handle, args=(client, upstream_sock, marker), daemon=True).start()


def main(argv: list[str] | None = None) -> int:
    args = argv if argv is not None else sys.argv[1:]
    repo = Path(args[0]) if args else Path(__file__).resolve().parent.parent
    upstream = Path(args[1]) if len(args) > 1 else Path("/var/run/trim_media.sock")
    try:
        import gateway_marker
        marker = gateway_marker.ensure_marker(repo)
    except (ImportError, OSError):
        marker = ""
    serve(gateway_socket_path(repo), upstream, marker)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
