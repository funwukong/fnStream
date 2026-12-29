"""桌面网关回归：修 bug「Bad Gateway（慢接口经网关无响应）」。

此前网关转发完请求体就 shutdown(SHUT_WR) 半关上游，uvicorn
当客户端断开取消慢请求，桌面网关收空响应报 Bad Gateway；
keep-alive 复用连接的后续请求也没人读。用真实 Unix socket
假上游（慢响应/分帧/缺失）走完整 _handle 链验证，不 mock
被修的转发逻辑。
"""
import socket
import threading
import time
from pathlib import Path

import webui_gateway as gw


def _serve_once(sock_path: Path, handler, count=1):
    try:
        sock_path.unlink()
    except FileNotFoundError:
        pass
    srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    srv.bind(str(sock_path))
    srv.listen(8)
    srv.settimeout(10)

    def run():
        try:
            for _ in range(count):
                conn, _ = srv.accept()
                threading.Thread(target=handler, args=(conn,),
                                 daemon=True).start()
        except OSError:
            pass
        finally:
            srv.close()

    threading.Thread(target=run, daemon=True).start()
    return srv


def _read_request(conn):
    data = b""
    while b"\r\n\r\n" not in data:
        chunk = conn.recv(4096)
        if not chunk:
            break
        data += chunk
    head, _, body = data.partition(b"\r\n\r\n")
    length = gw._content_length(head)
    while len(body) < length:
        chunk = conn.recv(4096)
        if not chunk:
            break
        body += chunk
    return head, body


def _via_gateway(tmp_path, upstream_handler, requests, count=1):
    up = tmp_path / "up.sock"
    _serve_once(up, upstream_handler, count=count)
    client, server_side = socket.socketpair()
    client.settimeout(10)
    t = threading.Thread(target=gw._handle, args=(server_side, up),
                         daemon=True)
    t.start()
    out = []
    for req in requests:
        client.sendall(req)
        data = b""
        while b"\r\n\r\n" not in data or (
                b"content-length:" in data.lower()
                and len(data.split(b"\r\n\r\n", 1)[1])
                < gw._content_length(data.split(b"\r\n\r\n", 1)[0])):
            chunk = client.recv(4096)
            if not chunk:
                break
            data += chunk
        out.append(data)
    client.close()
    t.join(timeout=5)
    return out


def test_slow_upstream_not_cancelled_by_half_close(tmp_path):
    """慢接口（2s）必须拿到完整响应；半关写端会让上游读到
    EOF 后放弃响应（真机 uvicorn 表现为 Bad Gateway）。"""
    seen = {}

    def upstream(conn):
        head, _ = _read_request(conn)
        seen["head"] = head
        # 旧逻辑此处已半关：recv 立即返回 b""；新逻辑应阻塞超时
        conn.settimeout(0.5)
        try:
            seen["eof"] = conn.recv(1)
        except (socket.timeout, TimeoutError):
            seen["eof"] = None
        time.sleep(1.0)
        body = b'{"ok":true}'
        conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: "
                     + str(len(body)).encode()
                     + b"\r\nConnection: close\r\n\r\n" + body)
        conn.close()

    out = _via_gateway(
        tmp_path, upstream,
        [b"GET /app/fnstream/ HTTP/1.1\r\nHost: x\r\n\r\n"])
    assert b"200 OK" in out[0] and b'{"ok":true}' in out[0]
    assert seen["eof"] is None  # 请求期间上游没收到半关 EOF
    assert seen["head"].startswith(b"GET /v/online-admin ")


def test_keep_alive_reuse_and_post_body(tmp_path):
    def upstream(conn):
        head, body = _read_request(conn)
        payload = body or b'{"ok":1}'
        conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: "
                     + str(len(payload)).encode()
                     + b"\r\nConnection: close\r\n\r\n" + payload)
        conn.close()

    out = _via_gateway(tmp_path, upstream, [
        b"GET /app/fnstream/fast HTTP/1.1\r\nHost: x\r\n"
        b"Connection: keep-alive\r\n\r\n",
        b"POST /app/fnstream/v/api/ext/x HTTP/1.1\r\nHost: x\r\n"
        b"Content-Length: 5\r\nConnection: close\r\n\r\nhello",
    ], count=2)
    assert b'{"ok":1}' in out[0]
    assert out[1].endswith(b"hello")


def test_chunked_response_relayed(tmp_path):
    def upstream(conn):
        _read_request(conn)
        conn.sendall(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n"
                     b"Connection: close\r\n\r\n5\r\nhello\r\n0\r\n\r\n")
        conn.close()

    client, server_side = socket.socketpair()
    client.settimeout(10)
    up = tmp_path / "up.sock"
    _serve_once(up, upstream)
    t = threading.Thread(target=gw._handle, args=(server_side, up),
                         daemon=True)
    t.start()
    client.sendall(b"GET /app/fnstream/x HTTP/1.1\r\nHost: x\r\n"
                   b"Connection: close\r\n\r\n")
    data = b""
    while True:
        chunk = client.recv(4096)
        if not chunk:
            break
        data += chunk
    client.close()
    t.join(timeout=5)
    assert data.endswith(b"5\r\nhello\r\n0\r\n\r\n")


def test_upstream_missing_returns_explicit_502(tmp_path, monkeypatch):
    monkeypatch.setattr(gw, "CONNECT_RETRY_SECONDS", 0.3)
    client, server_side = socket.socketpair()
    client.settimeout(10)
    t = threading.Thread(
        target=gw._handle,
        args=(server_side, tmp_path / "missing.sock"), daemon=True)
    t.start()
    client.sendall(b"GET /app/fnstream/ HTTP/1.1\r\nHost: x\r\n\r\n")
    data = client.recv(4096)
    client.close()
    t.join(timeout=5)
    assert b"502" in data and "重启中".encode() in data
