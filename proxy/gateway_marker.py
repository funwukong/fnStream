"""桌面网关转发标记：证明请求经 fnOS 桌面网关（fnstream.sock）进来。

管理页 JS 用绝对路径 /v/... 请求，逃出 /app/fnstream 网关前缀，
网关注入的 X-Trim-Userid 到不了 status 接口，uid 自动捕获永不
发生。桌面打开时只有管理页 HTML 请求经网关、带身份头；但 HTML
请求无管理会话（cookie 路径 /v/api/ext 不覆盖），直接信
X-Trim-* 头会被局域网直连 /v/online-admin 伪造。

解法：webui_gateway 转发时剥掉客户端自带的标记头，注入本机
state 文件里的随机标记；主应用验标记通过才信网关身份头。
标记文件 0600、只在本机两进程间共享，不进配置/日志/前端。
"""
from __future__ import annotations

import hmac
import os
import secrets
from pathlib import Path

HEADER = "x-fnstream-gateway"


def marker_path(repo: Path) -> Path:
    return Path(repo) / "state" / ".gateway_marker"


def ensure_marker(repo: Path) -> str:
    """读标记，不存在则生成（0600）。失败回空串（捕获降级关闭）。"""
    p = marker_path(repo)
    try:
        v = p.read_text(encoding="ascii").strip()
        if len(v) >= 32:
            return v
    except OSError:
        pass
    v = secrets.token_urlsafe(32)
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(p, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            os.write(fd, v.encode("ascii"))
        finally:
            os.close(fd)
        return v
    except FileExistsError:
        try:
            return p.read_text(encoding="ascii").strip()
        except OSError:
            return ""
    except OSError:
        return ""


def verify_marker(repo: Path, value: str) -> bool:
    if not value:
        return False
    try:
        expected = marker_path(repo).read_text(encoding="ascii").strip()
    except OSError:
        return False
    return bool(expected) and hmac.compare_digest(expected, value.strip())
