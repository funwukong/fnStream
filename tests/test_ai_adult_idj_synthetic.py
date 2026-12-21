"""成人 idj/guoapp 合成路由喂入 ai_adult 聚合库回归。

覆盖：合成入选/剔除、健康冷却恢复、probe partial 保留旧路由、
游标自愈与空页不越界、取页预算部分返回、深翻有界、福利关不建。
"""
import asyncio
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import catalog
import catalog_defs
import catalog_routes
import config as cfgmod
import idj as idjmod


def _src(sid, **kw):
    row = {"id": sid, "name": sid, "kind": "idj", "engine": "idj",
           "enabled": True, "adult": True, "type": "shortdrama",
           "_script_key": "k-" + sid, "api": f"idj://k-{sid}"}
    row.update(kw)
    return row


def _welfare(monkeypatch, on=True):
    monkeypatch.setattr(catalog, "_welfare_on", lambda: on)
    monkeypatch.setattr(catalog_routes, "_welfare_on", lambda: on)
    monkeypatch.setattr(catalog_defs, "_welfare_on", lambda: on)


def _set_config_sources(monkeypatch, sources):
    monkeypatch.setitem(cfgmod.config._cfg, "sources", sources)


def test_synthetic_selection_and_exclusion(monkeypatch):
    _welfare(monkeypatch, True)
    sources = [
        _src("adult-idj"),
        _src("adult-guo", engine="guoapp"),
        _src("plain-short", adult=False),          # 普通短剧不进
        _src("adult-video", type="video"),          # 成人非短剧不进
        _src("adult-novel", type="novel"),
        _src("disabled", enabled=False),            # 停用剔除
        {"id": "cms", "kind": "", "enabled": True, "adult": True,
         "type": "shortdrama", "api": "http://example.invalid/at/json"},
    ]
    routes = catalog.ai_adult_synthetic_routes(sources, health={})
    assert [r["source_id"] for r in routes] == ["adult-guo", "adult-idj"] or \
        {r["source_id"] for r in routes} == {"adult-idj", "adult-guo"}
    assert all(r["kind"] == "idj" and r["synthetic"] for r in routes)
    assert all(r["pagecount"] == catalog.AI_ADULT_IDJ_MAX_PAGES
               for r in routes)
    engines = {r["source_id"]: r["engine"] for r in routes}
    assert engines == {"adult-idj": "idj", "adult-guo": "guoapp"}


def test_synthetic_welfare_off_builds_nothing(monkeypatch):
    _welfare(monkeypatch, False)
    assert catalog.ai_adult_synthetic_routes([_src("a")], health={}) == []


def test_health_cooldown_excludes_then_recovers(monkeypatch):
    _welfare(monkeypatch, True)
    now = time.time()
    sources = [_src("fast"), _src("unknown"), _src("failed"), _src("slow")]
    health = {
        "k-fast": {"ok": True, "ms": 100, "at": int(now)},
        "k-slow": {"ok": True, "ms": 900, "at": int(now)},
        "k-failed": {"ok": False, "ms": 50, "at": int(now - 60)},
    }
    routes = catalog.ai_adult_synthetic_routes(sources, health=health,
                                               now=now)
    # 健康快 > 健康慢 > 未探测；冷却期内失败剔除
    assert [r["source_id"] for r in routes] == ["fast", "slow", "unknown"]
    # 冷却到期（>10 分钟）自动恢复入选，排在最后
    later = now + catalog.AI_ADULT_IDJ_HEALTH_COOLDOWN + 1
    routes = catalog.ai_adult_synthetic_routes(sources, health=health,
                                               now=later)
    assert [r["source_id"] for r in routes] == [
        "fast", "slow", "unknown", "failed"]


def _vod(vid, name):
    return {"vod_id": vid, "vod_name": name, "vod_pic": "",
            "vod_remarks": "", "vod_play_from": "线路1",
            "vod_play_url": f"第1集$http://example.invalid/{vid}.m3u8"}


def _refresh_setup(monkeypatch, tmp_path, page_map):
    _welfare(monkeypatch, True)
    monkeypatch.setattr(catalog, "ROUTE_STATE",
                        tmp_path / "catalog_routes.json")
    monkeypatch.setattr(catalog_routes, "ROUTE_STATE",
                        tmp_path / "catalog_routes.json")
    monkeypatch.setattr(catalog, "_ai_adult_health_snapshot", lambda: {})
    monkeypatch.setattr(catalog_routes, "_ai_adult_health_snapshot", lambda: {})

    async def fake_class_list(client, source):
        return [{"type_id": 10, "type_pid": 0, "type_name": "成人黄剧"},
                {"type_id": 11, "type_pid": 0, "type_name": "AI短剧"}]

    async def fake_page(client, source, type_id, page, timeout=0):
        return page_map.get(type_id, ([], 0))

    monkeypatch.setattr(catalog, "_fetch_class_list", fake_class_list)
    monkeypatch.setattr(catalog_routes, "_fetch_class_list", fake_class_list)
    monkeypatch.setattr(catalog_defs, "_fetch_class_list", fake_class_list)
    monkeypatch.setattr(catalog, "_fetch_category_page", fake_page)
    monkeypatch.setattr(catalog_routes, "_fetch_category_page", fake_page)
    monkeypatch.setattr(catalog_defs, "_fetch_category_page", fake_page)
    cms = {"id": "s1", "name": "CMS源", "enabled": True, "adult": True,
           "api": "http://example.invalid/api.php/provide/vod/at/json"}
    sources = [cms, _src("adult-idj"), _src("adult-guo", engine="guoapp"),
               _src("plain", adult=False)]
    _set_config_sources(monkeypatch, sources)
    cat = catalog.Catalog()
    cat._dense.clear()
    monkeypatch.setattr(cat, "_source_by_id",
                        lambda sid: next((s for s in sources
                                          if s["id"] == sid), None))
    monkeypatch.setattr(cat, "standalone_scopes", lambda: [])
    return cat, sources


_AI_PAGE = ([_vod(i, f"成人情色短剧{i}") for i in range(1, 6)]
            + [_vod(i, f"总裁娇妻{i}") for i in range(6, 11)], 50)


def test_refresh_merges_synthetic_with_cms(monkeypatch, tmp_path):
    cat, sources = _refresh_setup(
        monkeypatch, tmp_path,
        {10: ([_vod(1, "显式成人短剧")], 7), 11: _AI_PAGE})
    asyncio.run(cat.refresh_routes(sources, force=True))
    routes = cat._routes[cat._scope_key(catalog.AGG_SCOPE, "ai_adult")]
    kinds = [(r["source_id"], bool(r.get("derived")), r.get("kind"))
             for r in routes]
    # 显式 CMS 在前、合成居中、派生在后；普通短剧插件不进
    assert kinds[0] == ("s1", False, None)
    assert {k[0] for k in kinds[1:3]} == {"adult-idj", "adult-guo"}
    assert kinds[-1][1] is True
    assert "plain" not in {k[0] for k in kinds}
    # total = 显式 7*20 + 合成 2*240（派生不重复计入显式口径）
    assert cat.total("ai_adult") == 7 * 20 + 2 * 240
    assert cat.pagecount("ai_adult") == 50  # 派生候选页数最深
    assert cat.available("ai_adult")
    assert cat.status()["categories"]["ai_adult"]["routes"] == len(routes)


def test_refresh_welfare_off_no_ai_adult_route(monkeypatch, tmp_path):
    cat, sources = _refresh_setup(
        monkeypatch, tmp_path, {10: ([_vod(1, "显式成人短剧")], 7)})
    _welfare(monkeypatch, False)
    asyncio.run(cat.refresh_routes(sources, force=True))
    assert not cat._routes.get(cat._scope_key(catalog.AGG_SCOPE,
                                              "ai_adult"))
    assert catalog.ai_adult_synthetic_routes(sources, health={}) == []


def test_probe_partial_retains_old_routes(monkeypatch, tmp_path):
    """probe 超时 partial：旧显式+合成路由合并保留，不整批丢。"""
    cat, sources = _refresh_setup(
        monkeypatch, tmp_path,
        {10: ([_vod(1, "显式成人短剧")], 7), 11: _AI_PAGE})
    asyncio.run(cat.refresh_routes(sources, force=True))
    key = cat._scope_key(catalog.AGG_SCOPE, "ai_adult")
    before = {r["source_id"] for r in cat._routes[key]}
    assert {"s1", "adult-idj", "adult-guo"} <= before

    # 第二轮：CMS 探测全空且首轮 probe 超时（partial）
    async def empty_page(client, source, type_id, page, timeout=0):
        return [], 0

    monkeypatch.setattr(catalog, "_fetch_category_page", empty_page)
    monkeypatch.setattr(catalog_routes, "_fetch_category_page", empty_page)
    monkeypatch.setattr(catalog_defs, "_fetch_category_page", empty_page)
    real_gather = catalog._gather_partial
    calls = {"n": 0}

    async def partial_gather(coros, timeout):
        calls["n"] += 1
        results, _to = await real_gather(coros, timeout)
        return results, calls["n"] == 1

    monkeypatch.setattr(catalog, "_gather_partial", partial_gather)
    monkeypatch.setattr(catalog_routes, "_gather_partial", partial_gather)
    asyncio.run(cat.refresh_routes(sources, force=True))
    after = {r["source_id"] for r in cat._routes[key]}
    assert {"s1", "adult-idj", "adult-guo"} <= after
    assert cat.available("ai_adult")


def test_disabled_plugin_removed_dynamically(monkeypatch):
    _welfare(monkeypatch, True)
    monkeypatch.setattr(catalog, "_ai_adult_health_snapshot", lambda: {})
    monkeypatch.setattr(catalog_routes, "_ai_adult_health_snapshot", lambda: {})
    cat = catalog.Catalog()
    cat._dense.clear()
    _set_config_sources(monkeypatch, [_src("adult-idj")])
    assert cat.available("ai_adult")
    assert cat.total("ai_adult") == 240
    assert cat.pagecount("ai_adult") == 12
    # 停用后不等重建立即剔除
    _set_config_sources(monkeypatch, [_src("adult-idj", enabled=False)])
    assert not cat.available("ai_adult")
    assert cat.total("ai_adult") == 0
    # 删除同样剔除
    _set_config_sources(monkeypatch, [])
    assert not cat.available("ai_adult")


def test_cursor_self_heal_and_empty_page_no_advance(monkeypatch):
    _welfare(monkeypatch, True)
    monkeypatch.setattr(catalog, "_ai_adult_health_snapshot", lambda: {})
    monkeypatch.setattr(catalog_routes, "_ai_adult_health_snapshot", lambda: {})
    _set_config_sources(monkeypatch, [_src("adult-idj")])
    cat = catalog.Catalog()
    cat._dense.clear()
    sk = cat._scope_key(catalog.AGG_SCOPE, "ai_adult")
    pages_seen = []

    async def empty_get_page(cat_name, page, scope=catalog.AGG_SCOPE,
                             need=0):
        pages_seen.append(page)
        return []

    monkeypatch.setattr(cat, "get_page", empty_get_page)
    # 游标中毒：dense 空却已翻到第 5 页 -> 自愈回第 1 页，
    # 空页不越界前移（下次打开仍从第 1 页翻）
    cat._scanned_page[sk] = 5
    asyncio.run(cat.get_window("ai_adult", 0, 22))
    assert pages_seen[0] == 1
    assert cat._scanned_page.get(sk, 0) == 0
    # 已有物化时空页同样不越界（插件抖动/冷却后重翻该页）
    cat._dense[sk] = [{"guid": "g1", "title": "已有"}]
    cat._scanned_page[sk] = 3
    pages_seen.clear()
    asyncio.run(cat.get_window("ai_adult", 0, 22))
    assert pages_seen[0] == 4
    assert cat._scanned_page[sk] == 3


def test_merged_page_budget_partial_and_early_stop(monkeypatch):
    """单插件失败跳过、攒够提前收手、预算内部分返回。"""
    _welfare(monkeypatch, True)
    monkeypatch.setattr(catalog, "_ai_adult_health_snapshot", lambda: {})
    monkeypatch.setattr(catalog_routes, "_ai_adult_health_snapshot", lambda: {})
    sources = [_src("bad"), _src("good"), _src("never")]
    _set_config_sources(monkeypatch, sources)
    cat = catalog.Catalog()
    cat._dense.clear()
    monkeypatch.setattr(cat, "_source_by_id",
                        lambda sid: next((s for s in sources
                                          if s["id"] == sid), None))
    calls = []

    async def fake_fetch(route, page, timeout, scope=catalog.AGG_SCOPE):
        calls.append(route["source_id"])
        if route["source_id"] == "bad":
            raise RuntimeError("plugin down")
        return [{"guid": f"g-{route['source_id']}-{i}",
                 "title": f"成人短剧{i}"} for i in range(30)]

    monkeypatch.setattr(cat, "_fetch_idj_route_page", fake_fetch)
    routes = catalog.ai_adult_synthetic_routes(sources, health={})
    # 健康序相同按 source_id：bad, good, never
    briefs = asyncio.run(cat._load_ai_adult_page(
        catalog.AGG_SCOPE, 1, 22, routes, cat._cache_generation))
    assert len(briefs) == 30
    assert calls == ["bad", "good"]  # 失败跳过 + 攒够不再取 never


def test_deep_flip_bounded_and_category_reuse(monkeypatch):
    _welfare(monkeypatch, True)
    source = _src("adult-idj")
    guo = _src("adult-guo", engine="guoapp")
    cat = catalog.Catalog()
    monkeypatch.setattr(cat, "_source_by_id",
                        lambda sid: {"adult-idj": source,
                                     "adult-guo": guo}.get(sid))
    calls = []

    def fake_home(src, timeout=None):
        calls.append(("home", src["id"]))
        return {"categories": [{"id": "c1", "name": "全部"}],
                "items": [{"id": "1", "title": "成人短剧一"}]}

    def fake_category(src, tid, page=1, filters=None, timeout=None):
        calls.append(("category", src["id"], tid, page))
        return {"items": [{"id": f"{page}1", "title": f"成人短剧{page}"}]}

    monkeypatch.setattr(idjmod, "home", fake_home)
    monkeypatch.setattr(idjmod, "category", fake_category)
    route = {"source_id": "adult-idj", "type_id": "__idj__",
             "kind": "idj", "engine": "idj"}
    briefs = asyncio.run(cat._fetch_idj_route_page(route, 1, 4.0))
    assert [b["title"] for b in briefs] == ["成人短剧一"]
    assert briefs[0]["type_name"] == "成人短剧"
    assert briefs[0]["catalog_route"]["cat"] == "ai_adult"
    assert briefs[0]["locator"]["kind"] == "idj"
    # 第 2 页复用 home 分类表走 category，不再 home
    briefs = asyncio.run(cat._fetch_idj_route_page(route, 2, 4.0))
    assert [b["title"] for b in briefs] == ["成人短剧2"]
    assert calls == [("home", "adult-idj"),
                     ("category", "adult-idj", "c1", 2)]
    # 深翻有界：第 13 页不调用插件
    assert asyncio.run(cat._fetch_idj_route_page(route, 13, 4.0)) == []
    assert len(calls) == 2
    # guoapp 同走运行时桥 category（空分类 id 由模块默认类目处理）
    groute = {"source_id": "adult-guo", "type_id": "__idj__",
              "kind": "idj", "engine": "guoapp"}
    briefs = asyncio.run(cat._fetch_idj_route_page(groute, 3, 4.0))
    assert [b["title"] for b in briefs] == ["成人短剧3"]
    assert calls[-1] == ("category", "adult-guo", "", 3)


def test_dense_fallback_on_window_timeout(monkeypatch):
    """首屏超时降级出已物化 dense，不回空墙（app 层同口径）。"""
    _welfare(monkeypatch, True)
    monkeypatch.setattr(catalog, "_ai_adult_health_snapshot", lambda: {})
    monkeypatch.setattr(catalog_routes, "_ai_adult_health_snapshot", lambda: {})
    _set_config_sources(monkeypatch, [_src("adult-idj")])
    cat = catalog.Catalog()
    sk = cat._scope_key(catalog.AGG_SCOPE, "ai_adult")
    cat._dense[sk] = [{"guid": f"g{i}", "title": f"已物化{i}"}
                      for i in range(5)]

    async def slow_page(cat_name, page, scope=catalog.AGG_SCOPE, need=0):
        await asyncio.sleep(10)
        return []

    monkeypatch.setattr(cat, "get_page", slow_page)

    async def run():
        task = asyncio.ensure_future(cat.get_window("ai_adult", 0, 22))
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=0.2)
            return None
        except asyncio.TimeoutError:
            return cat.cached_dense("ai_adult", 22)
        finally:
            task.cancel()

    dense = asyncio.run(run())
    assert [b["title"] for b in dense] == [f"已物化{i}" for i in range(5)]
