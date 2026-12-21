"""批次B：建库预算对齐 + 搜索热点。

建库：
- 调用方 wait_for 超时/取消只放弃等待，不取消 owner，建库后台跑完；
- 分类表请求有总时限，超时保留已拉到的、旧分类表不丢；
- 预算常量单处定义，总预算 = 各阶段之和，等待预算与之对齐。
搜索：
- 早返回判定增量维护（同名门不每轮全表重扫 has_exact）；
- 单源只解析前 12 条标题的播放地址，集数不截断；
- 可见性判定不建完整 brief，与 brief_of 后判定等价；
- rank 的 query 解析只算一次；
- 聚合结果只入库一次。
"""
from __future__ import annotations

import asyncio
import sys
import time
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import catalog as catalog_mod
import catalog_routes as routes_mod
import inject as inj
import libfilter
import providers
import search_rank

SRC = {"id": "cms", "api": "https://x.test/api.php/provide/vod/at/json"}


def _stub_catalog(monkeypatch, tmp_path, load):
    monkeypatch.setattr(catalog_mod, "ROUTE_STATE", tmp_path / "routes.json")
    monkeypatch.setattr(routes_mod, "ROUTE_STATE", tmp_path / "routes.json")

    @asynccontextmanager
    async def client(**kwargs):
        yield object()

    monkeypatch.setattr(catalog_mod.netutil, "async_client", client)
    cat = catalog_mod.Catalog()
    monkeypatch.setattr(cat, "_load_source_classes", load)
    monkeypatch.setattr(
        catalog_mod, "_fetch_category_page",
        AsyncMock(return_value=([{"vod_id": 1}], 3)))
    monkeypatch.setattr(cat, "_source_by_id", lambda sid: dict(SRC))
    monkeypatch.setattr(cat, "standalone_scopes", lambda: [])
    return cat


# ---------------- 建库预算 ----------------

def test_budget_constants_single_definition():
    total = (catalog_mod.REFRESH_CLASS_LIST_TIMEOUT
             + catalog_mod.REFRESH_PROBE_TIMEOUT
             + catalog_mod.REFRESH_RESCUE_TIMEOUT
             + catalog_mod.REFRESH_DERIVED_TIMEOUT)
    assert catalog_mod.REFRESH_TOTAL_BUDGET == total
    # 等待预算只等状态：短等小于总预算（超时不取消 owner），
    # 全等覆盖总预算 + 余量。
    assert catalog_mod.REFRESH_WAIT_TIMEOUT < total
    assert catalog_mod.REFRESH_FULL_WAIT_TIMEOUT > total
    # 调用方不再写死 90/600，统一引用 catalog 常量。
    root = Path(__file__).resolve().parents[1] / "proxy"
    for name in ("app_lifespan.py", "admin_api.py"):
        text = (root / name).read_text(encoding="utf-8")
        assert "catalogmod.REFRESH_WAIT_TIMEOUT" in text, name
        assert "refresh_routes(config.enabled_sources()), timeout=90" not in text


def test_caller_wait_timeout_does_not_cancel_owner(monkeypatch, tmp_path):
    entered, release = asyncio.Event(), asyncio.Event()
    calls = 0

    async def load(_client, source):
        nonlocal calls
        calls += 1
        entered.set()
        await release.wait()
        cat._classes[source["id"]] = [
            {"type_id": 1, "type_name": "电影", "cat": "movie"}]

    cat = _stub_catalog(monkeypatch, tmp_path, load)

    async def run():
        # 首个调用方 0.05s 等待超时：旧实现会把 owner 一并取消。
        try:
            await asyncio.wait_for(cat.refresh_routes([SRC]), timeout=0.05)
            raise AssertionError("should time out waiting")
        except (asyncio.TimeoutError, TimeoutError):
            pass
        assert entered.is_set()
        assert cat._refreshing is True
        assert cat._refresh_task is not None and not cat._refresh_task.done()
        # 第二个调用方取消等待同样不影响 owner。
        waiter = asyncio.create_task(cat.refresh_routes([SRC]))
        await asyncio.sleep(0)
        waiter.cancel()
        try:
            await waiter
        except asyncio.CancelledError:
            pass
        assert not cat._refresh_task.done()
        release.set()
        status = await asyncio.wait_for(cat.refresh_routes([SRC]), 5)
        assert status["categories"]["movie"]["routes"] == 1
        assert cat._refreshing is False
        assert calls == 1  # 单飞：全程只跑一轮

    asyncio.run(asyncio.wait_for(run(), 10))


def test_class_list_total_timeout_keeps_partial(monkeypatch, tmp_path):
    monkeypatch.setattr(catalog_mod, "REFRESH_CLASS_LIST_TIMEOUT", 0.1)
    monkeypatch.setattr(routes_mod, "REFRESH_CLASS_LIST_TIMEOUT", 0.1)
    slow = {"id": "slow", "api": "https://slow.test/api"}

    async def load(_client, source):
        if source["id"] == "slow":
            await asyncio.sleep(30)  # 分类表挂死：靠总时限取消
            return
        cat._classes[source["id"]] = [
            {"type_id": 1, "type_name": "电影", "cat": "movie"}]

    cat = _stub_catalog(monkeypatch, tmp_path, load)
    # 慢源旧分类表：超时未拉到时保留，不被清空。
    cat._classes["slow"] = [{"type_id": 9, "type_name": "电视剧", "cat": "tv"}]

    async def run():
        t0 = time.monotonic()
        status = await asyncio.wait_for(
            cat.refresh_routes([SRC, slow], force=True), 10)
        assert time.monotonic() - t0 < 5
        assert status["categories"]["movie"]["routes"] >= 1
        assert cat._classes["slow"], "旧分类表应保留"

    asyncio.run(asyncio.wait_for(run(), 15))


# ---------------- 搜索热点 ----------------

def _patch_dispatch(monkeypatch, fake):
    @asynccontextmanager
    async def client(**kwargs):
        yield object()

    monkeypatch.setattr(providers.netutil, "async_client", client)
    monkeypatch.setattr(providers, "_dispatch_search", fake)


def _src(sid):
    return {"id": sid, "api": f"https://{sid}.test/api", "enabled": True}


def test_early_return_exact_gate_incremental(monkeypatch):
    # has_exact 全表重扫不应再被早返回轮询调用。
    def boom(*a, **k):
        raise AssertionError("has_exact called in poll loop")

    monkeypatch.setattr(search_rank, "has_exact", boom)
    cancelled = asyncio.Event()

    async def fake(client, source, keyword, **kwargs):
        if source["id"] == "slow":
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                cancelled.set()
                raise
        return [SimpleNamespace(title="庆余年"),
                SimpleNamespace(title="庆余年外传"),
                SimpleNamespace(title="别的片")]

    _patch_dispatch(monkeypatch, fake)

    async def run():
        t0 = time.monotonic()
        out = await providers.search_all(
            "庆余年", [_src("fast"), _src("slow")], budget=5.0,
            early_min_wait=0, early_min_results=3)
        assert time.monotonic() - t0 < 3
        assert [t.title for t in out] == ["庆余年", "庆余年外传", "别的片"]
        assert cancelled.is_set()

    asyncio.run(asyncio.wait_for(run(), 10))


def test_early_return_waits_without_exact(monkeypatch):
    async def fake(client, source, keyword, **kwargs):
        if source["id"] == "slow":
            await asyncio.sleep(0.3)
            return [SimpleNamespace(title="庆余年")]
        return [SimpleNamespace(title=f"无关{i}") for i in range(3)]

    _patch_dispatch(monkeypatch, fake)

    async def run():
        out = await providers.search_all(
            "庆余年", [_src("fast"), _src("slow")], budget=5.0,
            early_min_wait=0, early_min_results=3)
        # 无同名命中不早返回：慢源的同名片不被取消。
        assert "庆余年" in [t.title for t in out]
        assert len(out) == 4

    asyncio.run(asyncio.wait_for(run(), 10))


def test_search_source_parses_only_twelve_titles(monkeypatch):
    monkeypatch.setattr(providers, "_source_health_enabled", lambda: False)
    vods = [{"vod_id": i, "vod_name": "", "vod_play_from": "A",
             "vod_play_url": "正片$https://cdn.test/x.m3u8"}
            for i in range(2)]
    vods += [{"vod_id": 100 + i, "vod_name": f"片{i}", "vod_play_from": "A",
              "vod_play_url": "#".join(
                  f"第{j}集$https://cdn.test/{i}/{j}.m3u8"
                  for j in range(1, 31))}
             for i in range(20)]

    class Resp:
        status_code = 200

        def json(self):
            return {"code": 1, "list": vods}

    class Client:
        async def get(self, url, params=None, headers=None, timeout=None):
            return Resp()

    calls = []
    orig = providers._map_vod

    def counting(v, source):
        calls.append(v.get("vod_id"))
        return orig(v, source)

    monkeypatch.setattr(providers, "_map_vod", counting)
    out = asyncio.run(providers.search_source(Client(), dict(SRC), "片"))
    assert len(out) == 12
    assert len(calls) == 12  # 空标题不解析、超出 12 条不解析
    # 集数不截断：选集口径不变。
    assert len(out[0].sources["A"]) == 30


def test_title_visible_matches_brief_visible():
    cases = [
        ("电影", {}), ("电视剧", {}), ("纪录片", {}),
        ("AI成人短剧", {}), ("动漫", {}),
        ("电视剧", {"kind": "t4"}), ("直播", {"kind": "zhibo"}),
    ]
    allow_sets = [set(), {"catalog:movie"}, {"catalog:tv", "standalone:cms"},
                  {"catalog:ai_adult"}, {"t4"}, {"standalone:zhibo"}]
    for type_name, locator in cases:
        title = providers._map_vod({
            "vod_id": 1, "vod_name": "片", "type_name": type_name,
            "vod_play_from": "A",
            "vod_play_url": "正片$https://cdn.test/x.m3u8"}, dict(SRC))
        title.locator = locator
        brief = inj.brief_of(title)
        for allow in allow_sets:
            can = lambda k, allow=allow: k in allow
            assert libfilter.title_visible(title, can) == \
                libfilter.brief_visible(brief, can), (type_name, locator, allow)


def test_rank_parses_query_once(monkeypatch):
    calls = []
    orig = search_rank.parse_query

    def counting(keyword):
        calls.append(keyword)
        return orig(keyword)

    monkeypatch.setattr(search_rank, "parse_query", counting)
    briefs = [{"title": f"庆余年第{i}季", "year": "2024",
               "type_name": "电视剧", "lines": {"A": []}}
              for i in range(20)]
    briefs.append({"title": "庆余年", "year": "2024",
                   "type_name": "电视剧", "lines": {"A": []}})
    ranked = search_rank.rank(briefs, "庆余年 2024 电视剧")
    assert len(calls) == 1
    assert ranked[0]["title"] == "庆余年"
    # score 口径不变（单条入口仍可用）。
    assert search_rank.score(briefs[-1], "庆余年 2024 电视剧") > 1000


def test_aggregate_remembers_once():
    text = (Path(__file__).resolve().parents[1] / "proxy" / "aggregate_search.py") \
        .read_text(encoding="utf-8")
    outer = text[text.index("async def _aggregate_briefs("):
                 text.index("async def __aggregate_briefs_inner(")]
    inner = text[text.index("async def __aggregate_briefs_inner("):
                 text.index("async def online_search(")]
    assert outer.count("store.remember_merged(") == 0
    assert inner.count("store.remember_merged") == 1
