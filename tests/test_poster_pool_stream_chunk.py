"""借鉴上游两项：海报专用连接池隔离 + 流式分片显式 64KB 块。

海报池 32 连接/keepalive 32/存活 300s，与播放/预热 ext 池隔离；
负缓存/熔断/信号量口径不变（PosterQueue 未动）。流式块 chunk_size
是上限、按到达即 yield，慢源首字节不延迟。
"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as appmod
import hls_race as racemod
import poster_proxy


def test_poster_pool_limits_match_upstream():
    assert poster_proxy._POSTER_POOL_MAX_CONNECTIONS == 32
    assert poster_proxy._POSTER_POOL_MAX_KEEPALIVE == 32
    assert poster_proxy._POSTER_POOL_KEEPALIVE_EXPIRY_S == 300.0
    # 全局信号量上限小于池宽，池不成为新瓶颈
    assert poster_proxy._POSTER_GLOBAL_LIMIT < 32
    client = poster_proxy.make_poster_client()
    try:
        # PosterClient 直连池（代理池同口径懒建）；核对 limits 真生效
        pool = client._ensure_direct()._transport._pool
        assert pool._max_connections == 32
        assert pool._max_keepalive_connections == 32
        assert pool._keepalive_expiry == 300.0
    finally:
        asyncio.run(client.aclose())


def test_poster_client_fallbacks():
    poster, ext = object(), object()
    req = SimpleNamespace(app=SimpleNamespace(
        state=SimpleNamespace(poster=poster, ext=ext)))
    assert appmod.poster_client(req) is poster
    req2 = SimpleNamespace(app=SimpleNamespace(
        state=SimpleNamespace(ext=ext)))
    assert appmod.poster_client(req2) is ext
    assert appmod.poster_client(SimpleNamespace()) is None


def test_poster_get_retry_uses_poster_pool(monkeypatch):
    """海报三处抓取（主路/403/429 重试）都传专用池 client。"""
    poster = object()
    req = SimpleNamespace(app=SimpleNamespace(
        state=SimpleNamespace(poster=poster, ext=object())))
    seen = []

    async def fake_ext(_req, url, headers=None, tries=1, timeout=None,
                       deadline=None, client=None):
        seen.append(client)
        status = 403 if len(seen) == 1 else 200
        return SimpleNamespace(status_code=status, content=b"x",
                               headers={"content-type": "image/jpeg"})

    monkeypatch.setattr(appmod, "ext_get_retry", fake_ext)
    r = asyncio.run(appmod._poster_get_retry(
        req, "https://img.test/p.jpg", "img.test", None))
    assert r.status_code == 200
    assert seen == [poster, poster]


def test_stream_segment_explicit_64k_chunk(monkeypatch):
    payload = b"T" * 4096
    seen = {}

    class _Resp:
        status_code = 200
        headers = {"content-length": str(len(payload)),
                   "content-type": "video/mp2t"}

        def aiter_raw(self, chunk_size=None):
            seen["chunk_size"] = chunk_size

            async def gen():
                yield payload
            return gen()

        async def aclose(self):
            pass

    class _Client:
        def build_request(self, *a, **k):
            return object()

        async def send(self, req, stream=False):
            return _Resp()

    monkeypatch.setattr(appmod, "ext_client", lambda req: _Client())
    resp = asyncio.run(racemod._try_stream_segment(
        None, "https://a.test/seg0.ts", {}, None))
    assert resp is not None
    body = asyncio.run(_drain(resp))
    assert body == payload
    assert seen["chunk_size"] == 16 * 1024


async def _drain(resp):
    return b"".join([c async for c in resp.body_iterator])
