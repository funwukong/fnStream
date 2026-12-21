"""缓存预取主线回归：首屏补 detail / 下一集 / 热门预热 / 独立库快照。

覆盖纪律而非源站：全局并发门、前台优先、失败退避不永久标记、
快照版本/损坏/隐私/体积降级、重启恢复直读、按分类取窗签名。
"""
import asyncio
import json
import os
import sys
import time
from pathlib import Path
from unittest.mock import patch

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "proxy"))

import detail_prefetch  # noqa: E402
import providers  # noqa: E402
import segprefetch  # noqa: E402
import standalone_snapshot as snap  # noqa: E402


@pytest.fixture(autouse=True)
def _clean_prefetch(monkeypatch):
    detail_prefetch.clear()
    segprefetch.clear()
    for k in ("FNM_DETAIL_PREFETCH", "FNM_HOT_DETAIL_PREFETCH",
              "FNM_NEXT_EP_PREFETCH"):
        monkeypatch.delenv(k, raising=False)
    yield
    detail_prefetch.clear()
    segprefetch.clear()


async def _drain(seconds=0.6):
    await asyncio.sleep(seconds)


# ---------------- detail 门控 ----------------

def test_detail_gate_concurrency_and_done_skip():
    async def main():
        running = 0
        peak = 0

        def factory():
            async def one():
                nonlocal running, peak
                running += 1
                peak = max(peak, running)
                await asyncio.sleep(0.05)
                running -= 1
                return True
            return one()

        jobs = [(f"s:{i}", factory) for i in range(6)]
        assert detail_prefetch.schedule(jobs) == 6
        await _drain(0.5)
        info = detail_prefetch.info()
        assert peak <= 2  # 全局门默认 2
        assert info["completed"] == 6
        # 成功后 done 窗口内不重复排
        assert detail_prefetch.schedule(jobs) == 0
        assert detail_prefetch.info()["skipped_done"] == 6
    asyncio.run(main())


def test_detail_failure_backoff_not_permanent():
    async def main():
        calls = []

        def bad():
            async def one():
                calls.append(1)
                return False
            return one()

        assert detail_prefetch.schedule([("s:1", bad)]) == 1
        await _drain(0.2)
        assert detail_prefetch.info()["failed"] == 1
        # 退避窗内跳过
        assert detail_prefetch.schedule([("s:1", bad)]) == 0
        assert detail_prefetch.info()["skipped_backoff"] == 1
        # 退避到期后可再试（不永久标记），这次成功
        detail_prefetch._registry["s:1"]["next_try"] = 0.0

        def good():
            async def one():
                return True
            return one()

        assert detail_prefetch.schedule([("s:1", good)]) == 1
        await _drain(0.2)
        assert detail_prefetch.info()["completed"] == 1
    asyncio.run(main())


def test_detail_foreground_priority_and_switch(monkeypatch):
    async def main():
        done = []

        def factory():
            async def one():
                done.append(1)
                return True
            return one()

        detail_prefetch._foreground_until = time.monotonic() + 0.35
        assert detail_prefetch.schedule([("s:fg", factory)]) == 1
        await asyncio.sleep(0.1)
        assert done == []  # 前台优先：后台先让路
        await _drain(0.6)
        assert done == [1]
        monkeypatch.setenv("FNM_DETAIL_PREFETCH", "0")
        assert detail_prefetch.schedule([("s:off", factory)]) == 0
        assert detail_prefetch.info()["skipped_disabled"] == 1
    asyncio.run(main())


# ---------------- 快照模块 ----------------

def _stream(titles=3, **kw):
    return {"kind": "idj", "source_id": "idj-snap",
            "titles": [{
                "online_id": f"idj-snap:v{i}", "title": f"剧{i}",
                "poster": "https://img.example/x.jpg",
                "locator": {"kind": "idj", "source_id": "idj-snap",
                            "vod_id": f"v{i}", "loaded_at": 0,
                            "cookie": "secret"},
                "lines": {"播放": [{
                    "title": "播放", "url": f"v{i}", "idj": True,
                    "headers": {"Cookie": "secret"}}]},
            } for i in range(titles)],
            "cats": [{"id": "c1", "name": "全部", "page": 3,
                      "done": False, "fails": 1}],
            "exhausted": False, "saved_at": time.time(), **kw}


def test_snapshot_save_load_privacy_and_merge(tmp_path, monkeypatch):
    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path))
    n = snap.save_streams({"idj:idj-snap": _stream()})
    assert n > 0
    raw = (tmp_path / "standalone_snapshot.json").read_text()
    assert "secret" not in raw  # headers/locator 未知键不落盘
    assert oct((tmp_path / "standalone_snapshot.json")
               .stat().st_mode & 0o777) == "0o600"
    # 合并写：第二源不冲掉第一源
    snap.save_streams({"cms:src1": {
        "kind": "cms-merged", "source_id": "src1",
        "titles": [{"guid": "g1", "title": "片",
                    "lines": {"l": [{"title": "正片",
                                     "url": "https://cdn/x.m3u8"}]}}],
        "cats": [{"id": "movie", "name": "movie", "page": 1}],
        "total": 42, "saved_at": time.time()}})
    streams = snap.load_streams()
    assert set(streams) == {"idj:idj-snap", "cms:src1"}
    assert streams["idj:idj-snap"]["cats"][0]["page"] == 3
    assert streams["cms:src1"]["total"] == 42
    assert snap.purge_source("idj:idj-snap") is True
    assert set(snap.load_streams()) == {"cms:src1"}


def test_snapshot_corrupt_schema_and_caps(tmp_path, monkeypatch):
    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path))
    path = tmp_path / "standalone_snapshot.json"
    path.write_text("{not json")
    assert snap.load_streams() == {}
    path.write_text(json.dumps(
        {"schema": 999, "saved_at": time.time(), "streams": {}}))
    assert snap.load_streams() == {}
    path.write_text(json.dumps(
        {"schema": snap.SCHEMA_VERSION,
         "saved_at": time.time() - snap.TTL_SECONDS - 1,
         "streams": {"idj:x": _stream()}}))
    assert snap.load_streams() == {}  # 过期整份作废
    # 条目上限清洗
    cleaned = snap.sanitize_stream(_stream(titles=999))
    assert len(cleaned["titles"]) == snap.MAX_TITLES_PER_SOURCE
    monkeypatch.setenv("FNM_STANDALONE_SNAPSHOT", "0")
    assert snap.save_streams({"idj:x": _stream()}) == 0
    assert snap.load_streams() == {}


# ---------------- providers detail ----------------

def test_title_needs_detail_shapes():
    src = {"id": "idj-x", "name": "x", "kind": "idj"}
    assert providers.title_needs_detail(
        providers._idj_map_item(src, {"id": "v1", "title": "剧"}))
    movie = {"lines": {"l": [{"url": "https://cdn/x.m3u8"}]},
             "type_name": "电影", "remarks": "HD"}
    assert not providers.title_needs_detail(movie)
    tv_one = {"lines": {"l": [{"url": "https://cdn/x.m3u8"}]},
              "type_name": "电视剧", "remarks": "更新至20集"}
    assert providers.title_needs_detail(tv_one)
    loaded = {"locator": {"kind": "idj", "loaded_at": 1}, "lines": {}}
    assert not providers.title_needs_detail(loaded)


def test_schedule_detail_prefetch_applies(monkeypatch):
    async def main():
        src = {"id": "idj-prefetch-x", "name": "x", "kind": "idj"}
        title = providers._idj_map_item(src, {"id": "v9", "title": "剧9"})
        detail = providers._idj_map_detail(src, {
            "id": "v9", "title": "剧9",
            "lines": [{"name": "主线", "episodes": [
                {"id": "e1", "name": "第1集"},
                {"id": "e2", "name": "第2集"}]}]},
            fallback_id="v9")

        async def fake_fetch(source, vod_id, timeout=15.0):
            assert vod_id == "v9"
            return detail

        monkeypatch.setattr(providers, "fetch_title_detail", fake_fetch)
        t0 = time.monotonic()
        queued = providers.schedule_detail_prefetch(src, [title])
        assert queued == 1
        assert time.monotonic() - t0 < 0.2  # 不阻塞首屏
        await _drain(0.5)
        assert sum(len(v) for v in title.sources.values()) == 2
        assert title.locator["loaded_at"] == 1
        assert detail_prefetch.info()["completed"] == 1
    asyncio.run(main())


def test_hot_detail_prewarm_only_missing(monkeypatch):
    async def main():
        src = {"id": "cms-hot", "name": "热", "api": "https://x/api"}
        briefs = [
            {"guid": "g-hot-1", "online_id": "cms-hot:1",
             "title": "剧", "type_name": "电视剧", "remarks": "更新至9集",
             "lines": {"l": [{"title": "第1集",
                              "url": "https://cdn/1.m3u8"}]}},
            {"guid": "g-hot-2", "online_id": "cms-hot:2",
             "title": "片", "type_name": "电影", "remarks": "HD",
             "lines": {"l": [{"title": "正片",
                              "url": "https://cdn/2.m3u8"}]}},
        ]
        fetched = []

        async def fake_fetch(source, vod_id, timeout=15.0):
            fetched.append(vod_id)
            return providers.OnlineTitle(
                provider="cms-hot", vod_id=vod_id, title="剧",
                type_name="电视剧", year="", area="", updated="",
                remarks="", score="", poster="", overview="",
                actor="", director="",
                sources={"l": [providers.Episode(
                    title=f"第{i}集", url=f"https://cdn/{i}.m3u8",
                    direct=True) for i in range(1, 10)]})

        monkeypatch.setattr(providers, "fetch_title_detail", fake_fetch)
        assert providers.schedule_hot_detail_prewarm(briefs, [src]) == 1
        await _drain(0.5)
        assert fetched == ["1"]
    asyncio.run(main())


# ---------------- 按分类取窗 + 快照恢复 ----------------

def test_idj_window_cat_and_snapshot_restore(tmp_path, monkeypatch):
    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path))
    monkeypatch.setenv("FNM_DETAIL_PREFETCH", "0")
    src = {"id": "idj-cat-x", "name": "x", "kind": "idj"}
    providers._idj_home_cache.clear()
    providers._idj_deep.clear()
    providers._idj_home_cache["idj-cat-x"] = providers._IdjHomeCacheEntry(
        [], time.monotonic(), fut=None,
        categories=[{"id": "c1", "name": "全部"}], has_more=True)
    providers._snapshot_loaded = True

    def fake_category(source, cid, page, filters=None, timeout=None):
        assert cid == "c1"
        base = (page - 1) * 10
        return {"items": [{"id": f"v{base + i}", "title": f"剧{base + i}"}
                          for i in range(10)],
                "hasMore": page < 2}

    async def main():
        with patch("idj.category", fake_category):
            rows, total = await providers.standalone_window_cat(
                src, "c1", 0, 8, wait=2)
            assert [t.vod_id for t in rows] == [f"v{i}" for i in range(8)]
            assert total >= 16
            rows2, total2 = await providers.standalone_window_cat(
                src, "c1", 16, 8, wait=2)
            assert len(rows2) == 4
            assert total2 == 20  # exhausted 精确
        # 落盘 -> 清内存 -> 恢复直读（home/category 不应被打）
        providers._idj_deep["idj-cat-x"]["titles"] = list(
            providers._idj_deep["idj-cat-x"]["cat_windows"]["c1"]
            ["titles"])
        providers._idj_deep["idj-cat-x"]["cats"] = [
            {"id": "c1", "name": "全部", "page": 3, "done": True}]
        providers._idj_deep["idj-cat-x"]["exhausted"] = True
        assert providers.save_standalone_snapshot_now() > 0
        providers._idj_home_cache.clear()
        providers._idj_deep.clear()
        providers._snapshot_loaded = False
        warmed = []

        async def fake_warm(source, deep_target=0):
            warmed.append(source["id"])

        monkeypatch.setattr(providers, "idj_home_warm", fake_warm)
        with patch("idj.home", side_effect=AssertionError("不应拉 home")), \
                patch("idj.category",
                      side_effect=AssertionError("不应深翻")):
            rows3, total3 = await providers.idj_standalone_window(
                src, 0, 8, wait=2)
        assert len(rows3) == 8
        assert total3 == 20
        await _drain(0.2)
        assert warmed == ["idj-cat-x"]  # 后台刷新已排
    try:
        asyncio.run(main())
    finally:
        providers._idj_home_cache.clear()
        providers._idj_deep.clear()
        providers._snapshot_loaded = True


def test_catalog_window_cat_and_snapshot_restore(tmp_path, monkeypatch):
    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path))
    monkeypatch.setenv("FNM_DETAIL_PREFETCH", "0")
    from catalog import Catalog
    cat_obj = object.__new__(Catalog)
    import threading
    cat_obj._lock = threading.RLock()
    cat_obj._standalone_cache = {}
    cat_obj._standalone_inflight = {}
    cat_obj._forgotten_sources = set()
    cat_obj._updated = 1.0
    cat_obj._cache_generation = 0
    monkeypatch.setattr(cat_obj, "available",
                        lambda c, scope="agg": c in ("movie", "tv"))
    monkeypatch.setattr(cat_obj, "total", lambda c, scope="agg": 100)
    monkeypatch.setattr(cat_obj, "_source_by_id",
                        lambda sid: {"id": sid, "api": "https://x/api"})

    async def fake_cat_window(scope, c, offset, limit):
        return [{"guid": f"g{c}{i}", "title": f"{c}{i}",
                 "online_id": f"{scope}:{i}",
                 "lines": {"l": [{"title": "正片",
                                  "url": "https://cdn/x.m3u8"}]}}
                for i in range(offset, offset + limit)]

    monkeypatch.setattr(cat_obj, "_source_cat_window", fake_cat_window)

    async def main():
        rows, total = await cat_obj.standalone_window_cat(
            "src1", "movie", 0, 4)
        assert len(rows) == 4 and total == 100
        assert await cat_obj.standalone_window_cat(
            "src1", "anime", 0, 4) == ([], 0)
        # 快照恢复：merged 直读 + 后台重建已排
        snap.save_streams({"cms:src1": {
            "kind": "cms-merged", "source_id": "src1",
            "titles": [{"guid": f"gs{i}", "title": f"快照{i}",
                        "online_id": f"src1:{i}",
                        "lines": {"l": [{"title": "正片",
                                         "url": "https://cdn/x.m3u8"}]}}
                       for i in range(10)],
            "cats": [{"id": "movie", "name": "movie", "page": 1},
                     {"id": "tv", "name": "tv", "page": 1}],
            "total": 77, "saved_at": time.time()}})
        rebuilt = []
        monkeypatch.setattr(
            cat_obj, "_schedule_standalone_rebuild",
            lambda *a: rebuilt.append(a))
        rows2, total2 = await cat_obj.standalone_window("src1", 0, 6)
        assert [r["title"] for r in rows2] == [f"快照{i}"
                                               for i in range(6)]
        assert total2 == 77
        assert len(rebuilt) == 1
    asyncio.run(main())


# ---------------- 下一集预取 ----------------

def test_next_episode_prefetch_playlist_and_first_seg(monkeypatch):
    monkeypatch.setenv("FNM_NEXT_EP_PREFETCH_DELAY", "0")
    import playlist_build
    import seg_support
    from store import store as store_obj

    picked = {"online_guid": "og-next", "line": "主线", "index": 0,
              "total": 3, "url": "https://cdn/1.m3u8", "kind": "episode"}
    monkeypatch.setattr(
        store_obj, "resolve_episode",
        lambda og, line, idx: {
            "online_guid": og, "line": line, "index": idx,
            "url": f"https://cdn/{idx + 1}.m3u8", "headers": {},
            "total": 3})
    playlist_build._PLAYLIST_CACHE.clear()
    playlist_build._PLAYLIST_FUT.clear()
    playlist_build._NEXT_EP_INFLIGHT.clear()

    async def fake_playlist(mg, nxt, request):
        assert nxt["index"] == 1
        assert nxt["_next_ep_prefetch"] is True
        return "#EXTM3U\nseg-line\n"

    monkeypatch.setattr(playlist_build, "_get_playlist_cached",
                        fake_playlist)
    monkeypatch.setattr(
        playlist_build, "_seg_chain_entries",
        lambda lines: [("https://cdn/seg1.ts", None)])
    monkeypatch.setattr(seg_support, "_seg_prefetch_admitted",
                        lambda *a, **k: True)

    async def fake_seg_task(request, mg, url, dec, headers, nxt):
        segprefetch.put(mg, url, 200, {}, b"x" * 100)
        segprefetch.end(mg, url)

    monkeypatch.setattr(seg_support, "_seg_prefetch_task", fake_seg_task)

    async def main():
        assert playlist_build._schedule_next_episode_prefetch(
            "mg0", picked, object()) is True
        # 同一集重复排被去重/已热拦截
        await _drain(0.4)
        info = segprefetch.info()
        assert info["next_ep_scheduled"] == 1
        assert info["next_ep_completed"] == 1
        assert info["next_ep_first_seg"] == 1
        # 最后一集不排；预取任务自身不级联
        assert playlist_build._schedule_next_episode_prefetch(
            "mg2", dict(picked, index=2), object()) is False
        assert playlist_build._schedule_next_episode_prefetch(
            "mg1", dict(picked, index=1, _next_ep_prefetch=True),
            object()) is False
        # 开关关不排
        monkeypatch.setenv("FNM_NEXT_EP_PREFETCH", "0")
        assert playlist_build._schedule_next_episode_prefetch(
            "mg0", picked, object()) is False
    asyncio.run(main())
