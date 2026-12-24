"""旧日志冻结根因七项回归：独立库过取/remember分片/loop分片/
prewarm让路/idj批量persist/载入降级/find_brief索引。"""
import asyncio
import threading
import time

import pytest

import catalog as catalogmod
import config as cfgmod
import store as store_mod


def _brief(g, title="剧", eps=40, lines=3):
    return {"guid": g, "online_id": f"s:{g}", "title": title,
            "year": "2026", "type_name": "国产剧",
            "poster": "http://x/p.jpg",
            "lines": {f"线{li}": [
                {"title": f"第{j+1}集", "url": f"http://x/{g}-{li}-{j}.m3u8",
                 "direct": True} for j in range(eps)]
                for li in range(lines)}}


def _bare_catalog():
    cat = catalogmod.Catalog.__new__(catalogmod.Catalog)
    cat._lock = threading.RLock()
    cat._standalone_cache = {}
    cat._standalone_inflight = {}
    cat._cache_generation = 0
    cat._updated = 0.0
    cat._forgotten_sources = set()
    cat._dense = {}
    cat._page_cache = {}
    cat._seen_guids = {}
    cat._dense_content = {}
    cat._dense_count = {}
    return cat


# ① 独立库配额 + 类并发封顶 + 不足补取
def test_standalone_quota_and_concurrency():
    cat = _bare_catalog()
    cats = [f"cat{i}" for i in range(16)]
    fetched = []
    peak = inflight = 0

    async def fake_window(scope, c, offset, limit):
        nonlocal peak, inflight
        inflight += 1
        peak = max(peak, inflight)
        await asyncio.sleep(0.01)
        inflight -= 1
        fetched.append(limit)
        return [_brief(f"{c}-{i}", f"{c}片{i}", eps=1, lines=1)
                for i in range(offset, offset + limit)]

    cat._source_cat_window = fake_window
    cat.total = lambda c, s: 10000
    cat._standalone_snapshot_save = lambda *a: None
    merged, total = asyncio.run(
        cat._build_standalone_merged("src", cats, 72, 0))
    assert len(merged) >= 72
    assert sum(fetched) <= 200  # 旧版 1152
    assert max(fetched) <= 12   # ceil(72/16)+余量
    assert peak <= 3
    assert total == 16 * 10000


def test_standalone_refill_when_cats_empty():
    cat = _bare_catalog()
    cats = [f"cat{i}" for i in range(8)]

    async def fake_window(scope, c, offset, limit):
        if c not in ("cat0", "cat1"):
            return []
        return [_brief(f"{c}-{i}", f"{c}片{i}", eps=1, lines=1)
                for i in range(offset, offset + limit)]

    cat._source_cat_window = fake_window
    cat.total = lambda c, s: 1000
    cat._standalone_snapshot_save = lambda *a: None
    merged, _ = asyncio.run(
        cat._build_standalone_merged("src", cats, 72, 0))
    assert len(merged) >= 72  # 空类时扩额补取仍凑满一窗


# ② remember 分片放锁 + 索引完整 + 瘦身
def test_remember_chunked_lock_and_index():
    st = store_mod.Store.__new__(store_mod.Store)
    st.__init__()
    st._load_state = "ready"
    st._load_event.set()
    briefs = [_brief(f"g{i}", f"剧{i}") for i in range(72)]
    waits = []
    stop = False

    def reader():
        while not stop:
            t0 = time.perf_counter()
            with st._lock:
                pass
            waits.append(time.perf_counter() - t0)
            time.sleep(0.0005)

    th = threading.Thread(target=reader)
    th.start()
    st.remember_merged([dict(b) for b in briefs])
    stop = True
    th.join()
    assert max(waits) < 0.03  # 旧版整批持锁 ~85ms
    assert len(st._ep_index) == 72 * 40
    # media 索引：标题2 + 每集(3线+空线)*2
    assert len(st._media_index) == 72 * (2 + 40 * 8)
    ep = next(iter(st._ep_index.values()))
    one = next(iter(ep["_per"].values()))
    assert "resolve" not in one and "headers" not in one  # 瘦身
    target = st.resolve_media_guid(
        store_mod.ep_media_guid(ep["ep_guid"], "线1"))
    assert target and target["line"] == "线1"
    # 更新为更少集数：旧索引摘除干净
    st.remember_merged([_brief("g0", "剧0", eps=1, lines=1)])
    assert st.episode_count("g0") == 40  # 防覆盖保留全集（issue#25）


# ③ 分片合并与整批等价 + briefs 构建移出 loop
def test_chunked_merge_equivalence():
    rows = [_brief(f"g{i % 300}", f"片{i % 300}", eps=1, lines=1)
            for i in range(1000)]
    dense1, seen1 = [], set()
    catalogmod.Catalog._append_unique(
        [dict(r) for r in rows], dense1, seen1)
    dense2, seen2 = [], set()
    asyncio.run(catalogmod.Catalog._append_unique_async(
        [dict(r) for r in rows], dense2, seen2))
    assert [b["guid"] for b in dense1] == [b["guid"] for b in dense2]
    out1 = catalogmod.Catalog._merge_standalone_duplicates(
        [dict(r) for r in rows])
    out2 = asyncio.run(
        catalogmod.Catalog._merge_standalone_duplicates_async(
            [dict(r) for r in rows]))
    assert [b["guid"] for b in out1] == [b["guid"] for b in out2]


def test_briefs_from_vods_async_slim():
    cat = _bare_catalog()
    cat._enforce_dense_limits_locked = lambda keep_sk=None: None
    vods = []
    for i in range(120):
        eps = "#".join(f"第{j+1}集$http://x/{i}-{j}.m3u8"
                       for j in range(40))
        vods.append({"vod_id": i, "vod_name": f"剧{i}",
                     "type_name": "国产剧", "vod_year": "2026",
                     "vod_pic": "http://x/p.jpg",
                     "vod_play_from": "线1$$$线2",
                     "vod_play_url": eps + "$$$" + eps})
    src = {"id": "s1", "name": "S", "api": "http://x/api"}
    route = {"source_id": "s1", "type_id": 2}
    out = asyncio.run(cat._briefs_from_vods_async(
        vods, src, route, "s1", "tv"))
    assert len(out) == 120
    ep = next(iter(out[0]["lines"].values()))[0]
    assert ep["direct"] is True and "episode_key" not in ep
    assert "resolve" not in ep or ep["resolve"]


# ⑤ config 批量 persist 合并 + import 不持锁跨 fsync
def test_config_batch_persist_merges(tmp_path, monkeypatch):
    cfg = cfgmod.Config.__new__(cfgmod.Config)
    cfg._cfg = {"sources": [], "admin_token": "x"}
    cfg._mtime = 0
    cfg._rev = 0
    cfg._batch_depth = 0
    cfg._batch_dirty = False
    cfg._persist_seq = 0
    cfg._persist_written_seq = 0
    cfg._persist_lock = threading.RLock()
    cfg._copy_current = lambda: {"sources": list(cfg._cfg["sources"]),
                                 "admin_token": "x"}
    writes = []
    real_persist = cfgmod.Config._persist

    def counting_persist(self, c, backup=True):
        if getattr(self, "_batch_depth", 0) > 0:
            return real_persist(self, c, backup=backup)
        writes.append(len(c["sources"]))
        self._cfg = c
        self._persist_written_seq = self._persist_seq

    monkeypatch.setattr(cfgmod.Config, "_persist", counting_persist)
    rows = [{"id": f"idj-k{i}", "name": f"插件{i}", "api": f"idj://k{i}",
             "_script_key": f"k{i}"} for i in range(30)]
    with cfg.batch_persist():
        for r in rows:  # 逐插件注册（旧版每插件一次 fsync）
            cfg.import_idj_sources([r])
        assert writes == []  # 批量内不落盘
        assert len(cfg._cfg["sources"]) == 30  # 内存态即时可见
    assert writes == [30]  # 退出合并落盘一次


# ⑥ _ensure_loaded 有界等待降级 + 降级写入合并
def test_ensure_loaded_degraded(monkeypatch):
    monkeypatch.setattr(store_mod, "_LOAD_WAIT_S", 0.2)
    st = store_mod.Store.__new__(store_mod.Store)
    st.__init__()
    release = threading.Event()

    def slow_load():
        release.wait(5)
        st._titles_data = {"disk": _brief("disk", eps=1, lines=1)}
        st._orig_data = {"disk": "s:disk"}

    st._load = slow_load
    loader = threading.Thread(target=st._ensure_loaded)
    loader.start()
    time.sleep(0.05)
    t0 = time.perf_counter()
    st._ensure_loaded()  # 等待者：超时降级而非冻死
    assert time.perf_counter() - t0 < 1.0
    assert st._load_state == "loading"
    st.remember_merged([_brief("new1", eps=1, lines=1)])
    release.set()
    loader.join(5)
    assert st._load_state == "ready"
    assert "disk" in st._titles_data
    assert "new1" in st._titles_data  # 降级期写入未被快照覆盖


# ⑦ find_brief_by_guid 索引
def test_find_brief_index():
    cat = _bare_catalog()
    cat._dense = {f"s{i}": [_brief(f"d{i}-{j}", eps=1, lines=1)
                            for j in range(2000)] for i in range(5)}
    cat._page_cache = {("s0", "movie", 1): (
        0.0, [_brief("page-hit", eps=1, lines=1)], 600)}
    assert cat.find_brief_by_guid("page-hit")["guid"] == "page-hit"
    assert cat.find_brief_by_guid("d3-1999")["guid"] == "d3-1999"
    assert cat.find_brief_by_guid("nope") is None
    t0 = time.perf_counter()
    for _ in range(50):
        assert cat.find_brief_by_guid("nope") is None
    assert time.perf_counter() - t0 < 0.05  # 索引命中不全扫
    # dense 追加后指纹变化，新条目可查
    cat._dense["s0"].append(_brief("fresh", eps=1, lines=1))
    assert cat.find_brief_by_guid("fresh")["guid"] == "fresh"


# ④ startup prewarm 独立库：前台忙跳过 + 并发封顶 2
def test_startup_prewarm_standalone_foreground_gate():
    import app as appmod
    import foreground as fg
    from unittest.mock import AsyncMock, patch
    calls = []
    peak = inflight = 0

    async def fake_window(sid, offset, limit):
        nonlocal peak, inflight
        inflight += 1
        peak = max(peak, inflight)
        await asyncio.sleep(0.02)
        inflight -= 1
        calls.append(sid)
        return [], 0

    async def fake_sleep(sec):
        await _real_sleep(min(sec, 0.01))

    async def run(busy):
        fg._reset_for_test()
        if busy:
            fg.note_start()
        appmod._prewarm_release()
        with patch("asyncio.sleep", side_effect=fake_sleep), \
                patch.object(appmod.config, "read", return_value=True), \
                patch.object(appmod.catalog, "routes_stale",
                             return_value=False), \
                patch.object(appmod.catalog, "available",
                             return_value=False), \
                patch.object(appmod.catalog, "standalone_available",
                             return_value=True), \
                patch.object(appmod.catalog, "standalone_window",
                             side_effect=fake_window), \
                patch.object(appmod, "standalone_sources_active",
                             return_value=[{"id": f"s{i}"}
                                           for i in range(10)]), \
                patch.object(fg, "wait_idle",
                             new=AsyncMock(return_value=not busy)):
            await appmod.startup_prewarm_hot()
        fg._reset_for_test()

    _real_sleep = asyncio.sleep
    asyncio.run(run(busy=True))
    assert calls == []  # 前台忙：独立库预热整批跳过
    asyncio.run(run(busy=False))
    assert len(calls) == 10 and peak <= 2
