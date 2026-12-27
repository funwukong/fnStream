"""修 bug「.db海报蓝墙」真实链路回归。

样本 .db 991/1000 海报同 host、图床单张 1.5-1.7s：旧链路海报专用
池直连不走资源站代理、慢成功计熔断、refill 64 齐射 3 轮熔断期内
耗尽，整墙蓝占位。这里用本地真实 HTTP 图床 + 本地真实 HTTP 代理
走完整 serve 链路（不 mock 被修路径）：代理模式 on/off/auto 学习、
同 host 22 张冷墙最终回填、慢成功不熔断、refill 跨熔断冷却。
"""
from __future__ import annotations

import asyncio
import http.client
import sys
import threading
import time
import types
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as appmod
import config as cfgmod
import inject
import netutil
import poster_proxy
import poster_serve

JPEG = b"\xff\xd8\xff\xe0" + b"\x00" * 500


class _OriginHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        srv = self.server
        with srv.lock:
            srv.hits.append(self.path)
            srv.active += 1
            srv.peak = max(srv.peak, srv.active)
        try:
            if srv.delay:
                time.sleep(srv.delay)
            if srv.fail_status:
                body = b"err"
                self.send_response(srv.fail_status)
                self.send_header("Content-Type", "text/html")
            else:
                body = JPEG
                self.send_response(200)
                self.send_header("Content-Type", "image/jpeg")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        finally:
            with srv.lock:
                srv.active -= 1

    def log_message(self, *args):
        pass


class _ProxyHandler(BaseHTTPRequestHandler):
    """真实 HTTP 代理：收绝对 URI，转发到图床（poster.test 映射本地）。"""

    def do_GET(self):
        srv = self.server
        srv.hits.append(self.path)
        parts = urllib.parse.urlsplit(self.path)
        host = parts.hostname or ""
        port = parts.port or 80
        if host in ("poster.test", "127.0.0.2"):
            host, port = "127.0.0.1", srv.origin_port
        conn = http.client.HTTPConnection(host, port, timeout=5)
        try:
            conn.request("GET", parts.path or "/",
                         headers={"User-Agent": "Mozilla/5.0"})
            resp = conn.getresponse()
            body = resp.read()
            self.send_response(resp.status)
            self.send_header("Content-Type",
                             resp.getheader("Content-Type") or "image/jpeg")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        finally:
            conn.close()

    def log_message(self, *args):
        pass


def _start(handler):
    srv = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    srv.daemon_threads = True
    srv.hits = []
    srv.lock = threading.Lock()
    srv.active = 0
    srv.peak = 0
    srv.delay = 0.0
    srv.fail_status = 0
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


@pytest.fixture()
def origin():
    srv = _start(_OriginHandler)
    yield srv
    srv.shutdown()


@pytest.fixture()
def proxy(origin):
    srv = _start(_ProxyHandler)
    srv.origin_port = origin.server_address[1]
    yield srv
    srv.shutdown()


@pytest.fixture(autouse=True)
def _clean(tmp_path, monkeypatch):
    # 本地图床 127.0.0.1：1.7.3 SSRF 私网拦截须显式放行私网源
    monkeypatch.setenv("FNM_ALLOW_PRIVATE_SOURCES", "1")
    poster_proxy.reset_ok_cache()
    poster_proxy._POSTER_NEG_CACHE.clear()
    poster_serve._POSTER_REFILLING.clear()
    netutil.clear_proxy_hosts()
    monkeypatch.setattr(poster_proxy, "_POSTER_DISK_DIR",
                        tmp_path / "poster_disk")
    yield
    poster_proxy.reset_ok_cache()
    poster_proxy._POSTER_NEG_CACHE.clear()
    poster_serve._POSTER_REFILLING.clear()
    netutil.clear_proxy_hosts()


def _request(client):
    return types.SimpleNamespace(
        app=types.SimpleNamespace(
            state=types.SimpleNamespace(poster=client, ext=object())))


def _tok(url):
    return inject._poster(url).split("/online/", 1)[1]


def _set_proxy(monkeypatch, cfg):
    monkeypatch.setattr(cfgmod.config, "get", lambda: dict(cfg))


def test_refill_bounds_constants():
    assert poster_serve._POSTER_REFILL_BUDGET_S == 90.0
    assert poster_serve._POSTER_REFILL_CONCURRENCY == 4
    assert poster_serve._POSTER_REFILL_MAX_PENDING == 128


def test_poster_proxy_modes_on_off_auto_learn(origin, proxy, monkeypatch):
    """on 走代理 / off 直连 / auto 直连通不走代理、直连失败学习切代理。"""
    oport = origin.server_address[1]
    pport = proxy.server_address[1]
    cfg = {"source_proxy": f"http://127.0.0.1:{pport}",
           "source_proxy_mode": "on"}
    _set_proxy(monkeypatch, cfg)
    client = poster_proxy.make_poster_client()
    req = _request(client)

    async def run():
        try:
            # on：经代理到图床
            r = await appmod._serve_online_poster(
                _tok(f"http://127.0.0.1:{oport}/img/on.jpg"), req)
            assert r.body == JPEG
            assert len(proxy.hits) == 1 and "on.jpg" in proxy.hits[0]

            # off：配了代理也不走
            cfg["source_proxy_mode"] = "off"
            r = await appmod._serve_online_poster(
                _tok(f"http://127.0.0.1:{oport}/img/off.jpg"), req)
            assert r.body == JPEG
            assert len(proxy.hits) == 1

            # auto 直连通：不走代理
            cfg["source_proxy_mode"] = "auto"
            r = await appmod._serve_online_poster(
                _tok(f"http://127.0.0.1:{oport}/img/auto.jpg"), req)
            assert r.body == JPEG
            assert len(proxy.hits) == 1

            # auto 直连不通（127.0.0.2 无监听连接拒绝）：学习后切代理
            r = await appmod._serve_online_poster(
                _tok(f"http://127.0.0.2:{oport}/img/learn.jpg"), req)
            assert r.body == JPEG
            assert len(proxy.hits) == 2 and "learn.jpg" in proxy.hits[1]
            assert netutil.host_needs_proxy("127.0.0.2")

            # 已学习：同 host 后续直走代理
            r = await appmod._serve_online_poster(
                _tok(f"http://127.0.0.2:{oport}/img/learn2.jpg"), req)
            assert r.body == JPEG
            assert len(proxy.hits) == 3 and "learn2.jpg" in proxy.hits[2]
        finally:
            await client.aclose()

    asyncio.run(run())


def test_same_host_22_cold_wall_eventually_refills(origin, monkeypatch):
    """同 host 22 张冷墙：前台排队占位的由后台限并发回填补齐，
    图床峰值并发不超 host 上限 4（不齐射）。"""
    origin.delay = 0.6
    _set_proxy(monkeypatch, {"source_proxy": "",
                             "source_proxy_mode": "auto"})
    oport = origin.server_address[1]
    urls = [f"http://127.0.0.1:{oport}/img/{i}.jpg" for i in range(22)]
    client = poster_proxy.make_poster_client()
    req = _request(client)

    async def run():
        try:
            results = await asyncio.gather(*(
                appmod._serve_online_poster(_tok(u), req) for u in urls))
            got = sum(1 for r in results if r.body == JPEG)
            assert 0 < got < 22  # 冷墙前台确实有排队占位
            deadline = time.monotonic() + 25
            while time.monotonic() < deadline:
                if all(poster_proxy._poster_ok_get(u) is not None
                       for u in urls):
                    break
                await asyncio.sleep(0.2)
            assert all(poster_proxy._poster_ok_get(u) is not None
                       for u in urls), "22 张冷墙最终应全部回填"
            assert origin.peak <= 4
        finally:
            await client.aclose()

    asyncio.run(run())


def test_slow_success_background_does_not_circuit(origin, monkeypatch):
    """单张 3.2s 慢成功（超旧慢阈值）连续 3 张不熔断，第 4 张照常。"""
    origin.delay = 3.2
    _set_proxy(monkeypatch, {"source_proxy": "",
                             "source_proxy_mode": "auto"})
    oport = origin.server_address[1]
    client = poster_proxy.make_poster_client()
    req = _request(client)

    async def run():
        try:
            resps = await asyncio.gather(*(
                appmod._poster_upstream_get(
                    req, f"http://127.0.0.1:{oport}/img/slow{i}.jpg",
                    None, background=True) for i in range(3)))
            assert all(r is not None and r.status_code == 200
                       for r in resps)
            assert "127.0.0.1" not in poster_proxy.poster_queue().failures
            origin.delay = 0.0
            r = await appmod._poster_upstream_get(
                req, f"http://127.0.0.1:{oport}/img/after.jpg", None)
            assert r is not None and r.status_code == 200
        finally:
            await client.aclose()

    asyncio.run(run())


def test_refill_crosses_circuit_cooldown(origin, monkeypatch):
    """真失败熔断后图床恢复：refill 睡过冷却再试并回填成功，
    熔断期内不向图床齐射（目标图只被真抓 1 次）。"""
    # 1.7.3 口径 404 单图缺失不熔断整 host，用 500 触发熔断
    origin.fail_status = 500
    monkeypatch.setattr(poster_proxy, "_POSTER_CIRCUIT_COOLDOWN_S", 2.5)
    _set_proxy(monkeypatch, {"source_proxy": "",
                             "source_proxy_mode": "auto"})
    oport = origin.server_address[1]
    client = poster_proxy.make_poster_client()
    req = _request(client)
    target = f"http://127.0.0.1:{oport}/img/target.jpg"

    async def run():
        try:
            for i in range(3):
                r = await appmod._serve_online_poster(
                    _tok(f"http://127.0.0.1:{oport}/img/bad{i}.jpg"), req)
                assert r.body != JPEG
            assert poster_proxy.poster_queue().circuit_remaining(
                "127.0.0.1") > 0
            origin.fail_status = 0  # 图床恢复
            r = await appmod._serve_online_poster(_tok(target), req)
            assert r.body != JPEG  # 熔断中先占位
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                if poster_proxy._poster_ok_get(target) is not None:
                    break
                await asyncio.sleep(0.2)
            assert poster_proxy._poster_ok_get(target) is not None
            assert origin.hits.count("/img/target.jpg") == 1
        finally:
            await client.aclose()

    asyncio.run(run())
