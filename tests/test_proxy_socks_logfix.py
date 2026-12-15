"""2026-12-15 真机日志修复 + 源代理 socks/http 支持。

日志三件事：
1. supervise 探活连续 3 次失败就杀进程连环重启——进程其实活着
   （期间请求仍完成），只是事件循环被预热/海报洪峰饿死。探活
   放宽到连续 6 次并记录失败原因；启动预热加并发信号量。
2. ``Task exception was never retrieved`` ×4：聚合搜索预算到期
   取消外层任务后，shield 保护的 sidecar 阻塞任务无人 await，
   迟到的 SidecarBusy/超时异常无人回收。spawn_blocking_source
   挂 done callback 主动回收。
3. 源代理此前配置层接受 socks5/socks5h，但依赖缺 socksio，
   httpx 构造客户端即 ImportError——名义支持、实际不可用。
   现锁定 httpx[socks]，并统一地址校验与中文错误提示。

全部不真连：代理只验解析/传参/客户端构造，探活只连本地假 socket。
"""
from __future__ import annotations

import asyncio
import socket
import sys
import threading
import time
from pathlib import Path
from unittest import mock

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import config as cfgmod
import netutil
import supervise


# ---------------- 异常回收 ----------------

def _boom():
    time.sleep(0.2)  # sidecar 排队/超时是慢失败，等待方先放弃
    raise RuntimeError("sidecar 队列繁忙（等 4s 未轮到）")


def test_spawn_blocking_source_abandoned_exception_is_retrieved():
    """复刻日志场景：等待方超时放弃 shield 任务，异常不得无人回收。"""
    seen = []

    async def main():
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda _l, ctx: seen.append(ctx))
        fut = netutil.spawn_blocking_source(_boom, name="idj-search-test")
        # 等待方只等 0.01s 就放弃（等价搜索预算取消外层任务）
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(asyncio.shield(fut), timeout=0.01)
        # 让阻塞线程把异常送回来并触发 done callback
        for _ in range(100):
            if fut.done():
                break
            await asyncio.sleep(0.02)
        assert fut.done()
        await asyncio.sleep(0.05)  # callback 执行机会
        # 强制 GC 路径下若异常未回收，loop exception handler 会收到
        # "Task exception was never retrieved"
        del fut
        import gc
        gc.collect()
        await asyncio.sleep(0.05)

    asyncio.run(main())
    assert not [c for c in seen
                if "never retrieved" in str(c.get("message", ""))]


def test_spawn_blocking_source_await_still_raises():
    """callback 回收不吞异常：正常 await 的调用方照常拿到异常。"""
    async def main():
        fut = netutil.spawn_blocking_source(_boom)
        with pytest.raises(RuntimeError, match="队列繁忙"):
            await asyncio.wait_for(asyncio.shield(fut), timeout=5)

    asyncio.run(main())


def test_spawn_blocking_source_result_passthrough():
    async def main():
        fut = netutil.spawn_blocking_source(lambda a, b: a + b, 2, 3)
        assert await fut == 5

    asyncio.run(main())


# ---------------- supervise 探活 ----------------

def _serve_once(path: Path, payload: bytes | None, hold: float = 0.0):
    srv = socket.socket(socket.AF_UNIX)
    srv.bind(str(path))
    srv.listen(4)
    srv.settimeout(5)

    def run():
        try:
            while True:
                conn, _ = srv.accept()
                try:
                    conn.recv(4096)
                    if hold:
                        time.sleep(hold)
                    if payload:
                        conn.sendall(payload)
                finally:
                    conn.close()
        except OSError:
            pass
        finally:
            srv.close()

    t = threading.Thread(target=run, daemon=True)
    t.start()
    return srv


def test_health_probe_ok(tmp_path):
    path = tmp_path / "ok.sock"
    srv = _serve_once(
        path, b'HTTP/1.0 200 OK\r\nContent-Length: 12\r\n\r\n{"ok":true}')
    try:
        ok, reason = supervise.health_probe(path, timeout=3)
        assert ok is True and reason == ""
        assert supervise.health_ok(path, timeout=3) is True
    finally:
        srv.close()


def test_health_probe_silent_server_reason_mentions_starved(tmp_path):
    path = tmp_path / "silent.sock"
    srv = _serve_once(path, None, hold=2.0)
    try:
        ok, reason = supervise.health_probe(path, timeout=0.6)
        assert ok is False
        assert "无响应" in reason or "超时" in reason
    finally:
        srv.close()


def test_health_probe_missing_socket_reason(tmp_path):
    ok, reason = supervise.health_probe(tmp_path / "nope.sock", timeout=0.6)
    assert ok is False
    assert "连接失败" in reason


def test_probe_fail_limit_tolerates_busy_loop():
    # 15s 节奏 × 6 次 ≈ 90s 无响应才杀；旧值 3 次在预热洪峰下误杀。
    assert supervise.PROBE_FAIL_LIMIT >= 6
    assert supervise.PROBE_INTERVAL_SECONDS == 15.0


# ---------------- 代理校验 ----------------

@pytest.mark.parametrize("px,normalized", [
    ("", ""),
    ("http://192.168.1.2:7890", "http://192.168.1.2:7890"),
    ("https://user:pass@proxy.example.com:8443",
     "https://user:pass@proxy.example.com:8443"),
    ("socks5://127.0.0.1:1080", "socks5://127.0.0.1:1080"),
    ("socks5h://user:pass@127.0.0.1:1080",
     "socks5h://user:pass@127.0.0.1:1080"),
    ("SOCKS5H://127.0.0.1:1080/", "socks5h://127.0.0.1:1080"),
    ("http://[::1]:7890", "http://[::1]:7890"),
])
def test_validate_proxy_url_ok(px, normalized):
    ok, msg, val = netutil.validate_proxy_url(px)
    assert ok is True and msg == "" and val == normalized


@pytest.mark.parametrize("px,needle", [
    ("ftp://127.0.0.1:21", "协议"),
    ("127.0.0.1:1080", "协议"),
    ("socks5://127.0.0.1", "缺少端口"),
    ("http://:7890", "缺少主机"),
    ("socks5://127.0.0.1:99999", "端口"),
    ("socks5://127.0.0.1:abc", "端口"),
    ("http://127.0.0.1:7890/path", "路径"),
    ("http://127.0.0.1:7890?x=1", "路径"),
    ("socks5://127.0.0.1: 1080", "空格"),
])
def test_validate_proxy_url_bad(px, needle):
    ok, msg, val = netutil.validate_proxy_url(px)
    assert ok is False and val == ""
    assert needle in msg
    # 中文提示里带可照抄的格式示例
    assert "socks5h://" in msg


def test_config_setters_reject_bad_proxy_with_chinese_msg():
    for setter in (cfgmod.config.set_source_proxy,
                   cfgmod.config.set_subscription_proxy):
        ok, msg = setter("socks5://127.0.0.1")  # 缺端口，不落盘
        assert ok is False and "缺少端口" in msg


def test_config_setter_accepts_socks5h_and_normalizes():
    saved = {}

    def fake_persist(cfg):
        saved.update(cfg)

    with mock.patch.object(cfgmod.config, "_persist", fake_persist), \
            mock.patch.object(cfgmod.config, "_copy_current",
                              return_value={}):
        ok, _msg = cfgmod.config.set_source_proxy(
            "SOCKS5H://user:pass@127.0.0.1:1080/")
    assert ok is True
    assert saved["source_proxy"] == "socks5h://user:pass@127.0.0.1:1080"


# ---------------- 代理传参（不真连） ----------------

@pytest.mark.parametrize("px,scheme", [
    ("http://127.0.0.1:7890", b"http"),
    ("https://127.0.0.1:8443", b"https"),
    ("socks5://user:pass@127.0.0.1:1080", b"socks5"),
    ("socks5h://127.0.0.1:1080", b"socks5h"),
])
def test_async_and_sync_client_receive_proxy(px, scheme):
    # 构造成功即证明 socksio 在位（缺失时 httpx 抛 ImportError）；
    # 再断言 mount 的连接池确实拿到该代理 scheme/host/port。
    ac = netutil.async_client(px=px)
    try:
        assert isinstance(ac, httpx.AsyncClient)
        pool = list(ac._mounts.values())[0]._pool
        assert pool._proxy_url.scheme == scheme
        assert pool._proxy_url.host == b"127.0.0.1"
    finally:
        asyncio.run(ac.aclose())
    sc = netutil.sync_client(px=px)
    try:
        pool = list(sc._mounts.values())[0]._pool
        assert pool._proxy_url.scheme == scheme
    finally:
        sc.close()


def test_client_rejects_bad_proxy_with_chinese_msg():
    with pytest.raises(ValueError, match="缺少端口"):
        netutil.async_client(px="socks5://127.0.0.1")


def test_proxy_kwargs_normalizes():
    assert netutil._proxy_kwargs("SOCKS5://127.0.0.1:1080/") == {
        "proxy": "socks5://127.0.0.1:1080"}
    assert netutil._proxy_kwargs("") == {}


def test_admin_html_mentions_socks():
    html = (Path(__file__).resolve().parents[1]
            / "proxy" / "assets" / "admin.html").read_text(encoding="utf-8")
    assert "socks5h://192.168.x.x:1080" in html
    assert "socks5/socks5h" in html
