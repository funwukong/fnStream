"""6-12 集成点：seg SSRF、重定向逐跳、dense generation、闸门计数。"""
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "proxy"))


def test_seg_private_url_blocked():
    import seg_serve
    from app import b64e

    class Req:
        query_params = {"u": b64e("http://127.0.0.1:5666/secret.ts")}
        headers = {}

    resp = asyncio.run(seg_serve._hls_seg_inner("mg1", Req()))
    assert resp.status_code == 403


def test_ext_get_redirect_to_private_blocked():
    import httpx
    import app_middleware as mw
    import netutil

    def handler(request):
        return httpx.Response(302, headers={
            "location": "http://192.168.1.1/admin"})

    async def run():
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            try:
                await mw.ext_get_retry(
                    None, "https://example.com/a.ts", client=client)
            except netutil.BlockedUrlError:
                return True
            return False

    assert asyncio.run(run())


def test_ext_get_redirect_public_ok():
    import httpx
    import app_middleware as mw

    def handler(request):
        if request.url.path == "/a.ts":
            return httpx.Response(302, headers={"location": "/b.ts"})
        return httpx.Response(200, content=b"ok")

    async def run():
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            r = await mw.ext_get_retry(
                None, "https://example.com/a.ts", client=client)
            return r.status_code, r.content

    assert asyncio.run(run()) == (200, b"ok")


def test_dense_save_generation_guard(tmp_path, monkeypatch):
    import catalog as catalogmod
    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path))
    cat = catalogmod.Catalog()
    cat._dense["k"] = [{"guid": "g1"}]
    gen = cat._cache_generation
    cat.reset()
    cat._save_dense(generation=gen)
    assert not (tmp_path / "catalog_dense.json").exists()


def test_playback_and_swr_gate_counts():
    import foreground as fg
    fg.note_playback_start(window_s=5)
    assert fg.busy()
    with fg.swr_leader():
        assert fg.leader_inflight() >= 1
        assert fg.busy()


def test_poster_404_and_half_open():
    import time
    import poster_proxy

    class Resp:
        def __init__(self, status=200):
            self.status_code = status
            self.content = b"\xff\xd8\xff\xe0" + b"x" * 20
            self.headers = {"content-type": "image/jpeg"}

    async def run():
        q = poster_proxy.PosterQueue()

        async def not_found():
            return Resp(404)

        for _ in range(5):
            await q.upstream("nf.test", not_found)
        assert "nf.test" not in q.failures  # 404 不熔断整 host
        # 熔断冷却到期：half-open 只放一个探针
        q.failures["bad.test"] = (3, time.monotonic() - 1)
        started = []

        async def slow_ok():
            started.append(1)
            await asyncio.sleep(0.05)
            return Resp(200)

        results = await asyncio.gather(
            q.upstream("bad.test", slow_ok),
            q.upstream("bad.test", slow_ok))
        assert len(started) == 1
        assert sum(r is not None for r in results) == 1
        assert "bad.test" not in q.failures  # 探针成功清零

    asyncio.run(run())
