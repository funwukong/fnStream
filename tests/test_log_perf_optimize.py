"""2026-12-16 日志性能优化包回归：健康探测并行/单飞、负缓存、seg join。"""
from __future__ import annotations

import asyncio
import threading
import time
from types import SimpleNamespace

import admin_api
import guoapp
import hls_race
import idj
import poster_proxy
import segprefetch
import sourcehealth


def test_idj_health_probe_parallel_order_and_progress(monkeypatch):
    keys = [f"k{i}" for i in range(8)]
    monkeypatch.setattr(idj, "_read_registry",
                        lambda: {k: {"name": k} for k in keys})
    calls = []

    def fake_search(source, *args, **kwargs):
        calls.append(source["_script_key"])
        time.sleep(0.2)
        return {"items": [{"id": "1"}]}

    monkeypatch.setattr(idj, "search", fake_search)
    progress = []
    t0 = time.monotonic()
    out = idj.health_probe(keys, progress=lambda d, t: progress.append((d, t)))
    elapsed = time.monotonic() - t0
    # 串行需 1.6s；4 路并行约 0.4s。留足调度余量仍能证明并行。
    assert elapsed < 1.0
    assert [r["key"] for r in out["results"]] == keys
    assert out["ok_count"] == 8 and out["skipped"] == []
    assert progress[-1] == (8, 8)
    assert sorted(d for d, _ in progress) == list(range(1, 9))


def test_guoapp_health_probe_parallel_order(monkeypatch):
    ids = [f"m{i}" for i in range(8)]
    installed = {m: {"key": f"key-{m}", "name": m} for m in ids}
    monkeypatch.setattr(guoapp, "_installed", lambda: installed)

    def fake_home(source, timeout=None):
        time.sleep(0.2)
        return {"items": [{"id": "1"}]}

    monkeypatch.setattr(idj, "home", fake_home)
    t0 = time.monotonic()
    out = guoapp.health_probe(ids)
    elapsed = time.monotonic() - t0
    assert elapsed < 1.0
    assert [r["id"] for r in out["results"]] == ids
    assert out["ok_count"] == 8


def test_guoapp_health_probe_endpoint_singleflight(monkeypatch):
    import app as appmod

    started = threading.Event()
    release = threading.Event()
    calls = []

    def fake_probe(ids):
        calls.append(ids)
        started.set()
        assert release.wait(5)
        return {"results": [], "skipped": [], "ok_count": 0, "fail_count": 0}

    monkeypatch.setattr(guoapp, "health_probe", fake_probe)
    monkeypatch.setattr(appmod.app, "state", SimpleNamespace(), raising=False)

    async def run():
        req = lambda ids: SimpleNamespace(
            json=lambda: asyncio.sleep(0, result={"ids": ids}))
        first = asyncio.create_task(
            admin_api.ext_guoapp_health_probe(req(["a"])))
        assert await asyncio.to_thread(started.wait, 3)
        # 同批合并：不新增探测
        second = asyncio.create_task(
            admin_api.ext_guoapp_health_probe(req(["a"])))
        await asyncio.sleep(0.05)
        # 异批 409
        conflict = await admin_api.ext_guoapp_health_probe(req(["b"]))
        assert conflict.status_code == 409
        release.set()
        assert (await first)["code"] == 0
        assert (await second)["code"] == 0
        assert calls == [["a"]]

    asyncio.run(run())


def test_poster_negative_cache_and_limits():
    poster_proxy._POSTER_NEG_CACHE.clear()
    poster_proxy._poster_neg_put("https://img.example/x.jpg")
    assert poster_proxy._poster_neg_get("https://img.example/x.jpg")
    assert not poster_proxy._poster_neg_get("https://img.example/y.jpg")
    out = poster_proxy.trim_poster_caches()
    assert out["poster_neg"] == 1
    assert not poster_proxy._poster_neg_get("https://img.example/x.jpg")
    # 一页 40~57 张同 host 海报：旧 4/12 排队 2s 占位是 2s 簇主因
    assert poster_proxy._POSTER_HOST_LIMIT == 4
    assert poster_proxy._POSTER_GLOBAL_LIMIT == 12


def test_playlist_negative_cache_trim():
    hls_race._PLAYLIST_NEG.clear()
    hls_race._PLAYLIST_NEG["k"] = time.monotonic() + 30
    out = hls_race.trim_playlist_caches()
    assert out["playlist_neg"] == 1
    assert "k" not in hls_race._PLAYLIST_NEG
    assert hls_race._PLAYLIST_NEG_TTL == 8.0


def test_segprefetch_join_and_trim():
    segprefetch.clear()
    segprefetch.try_begin("mg", "https://cdn.example/1.ts")
    assert segprefetch.is_inflight("mg", "https://cdn.example/1.ts")
    segprefetch.mark_join()
    assert segprefetch.info()["joins"] == 1
    segprefetch.end("mg", "https://cdn.example/1.ts")
    assert not segprefetch.is_inflight("mg", "https://cdn.example/1.ts")
    assert segprefetch.CACHE_TTL == 600.0
    assert segprefetch.CACHE_MAX == 512
    segprefetch.trim_cache()
    segprefetch.clear()
    assert segprefetch.info()["joins"] == 0


def test_search_circuit_faster_than_stream():
    # 搜索级 3 次熔断（慢挂死源不再长期占并发），取流级保持 5 不误杀线路
    assert sourcehealth.DEAD_FAILS == 3
    assert sourcehealth.STREAM_DEAD_FAILS == 5
