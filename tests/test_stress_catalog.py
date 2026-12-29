"""catalog 周期性 lag 修复压测（源索引/缓存/尾部预分组）。

背景：后台 catalog 刷新与每页请求里 routes_for_scope 尾部全同步
扫、_source_by_id 每探测 all_sources 拷贝+线性找、routes_stale
每页扫分类表、blocked_source_ids 无缓存、dense get_window 整表
拷贝、total/pagecount 逐次扫描，源数百上千时周期性 lag ~450ms。

本文件以最大规模模拟（2000 源 / 400 源×60 叶子 / dense 5000）
验证：热路径不再全拷贝/全扫（调用计数断言为主，时限为辅），
且口径不变（停用/失效立即反映、健康恢复立即反映、total 随
路由/dense/blocked 变化立即失效、尾部保留/种子/派生判定一致）。
"""
import asyncio
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import catalog
import catalog_defs
import catalog_dense
import catalog_routes
import idj as idjmod
from config import config as cfg


def _src(i, **kw):
    row = {"id": f"s{i}", "name": f"源{i}", "kind": "",
           "api": f"https://s{i}.example.invalid/api.php/provide/vod/at/json",
           "enabled": True, "standalone": i % 10 == 0, "adult": False}
    row.update(kw)
    return row


def _welfare(monkeypatch, on=True):
    monkeypatch.setattr(catalog, "_welfare_on", lambda: on)
    monkeypatch.setattr(catalog_routes, "_welfare_on", lambda: on)
    monkeypatch.setattr(catalog_defs, "_welfare_on", lambda: on)


# ---------------------------------------------------------- 源 id 索引
def test_source_index_no_all_sources_copy_on_hot_path(monkeypatch):
    sources = [_src(i, enabled=(i % 100 != 0)) for i in range(2000)]
    cfg.save({"sources": sources})
    cat = catalog.Catalog()
    # 预热索引后，热路径不得再 all_sources 全拷贝
    assert cat._source_by_id("s1999")["id"] == "s1999"
    calls = {"n": 0}
    real_all = cfg.all_sources

    def counting_all():
        calls["n"] += 1
        return real_all()

    monkeypatch.setattr(cfg, "all_sources", counting_all)
    t0 = time.perf_counter()
    for i in range(2000):
        assert cat._source_by_id(f"s{i}")["id"] == f"s{i}"
    assert cat._source_by_id("不存在") is None
    blocked = catalog.blocked_source_ids()
    scopes = cat.standalone_scopes()
    elapsed = time.perf_counter() - t0
    assert calls["n"] == 0, "索引命中后仍在全拷贝源表"
    assert elapsed < 1.0
    # 口径：停用源进 blocked，standalone 只含启用且未停用
    assert blocked == {f"s{i}" for i in range(0, 2000, 100)}
    assert "s0" not in scopes and "s10" in scopes
    assert len(scopes) == 200 - 20
    # 返回拷贝：改返回值不污染索引
    row = cat._source_by_id("s1")
    row["api"] = "污染"
    assert cat._source_by_id("s1")["api"] != "污染"


def test_source_index_invalidates_on_revision_and_list_replace(monkeypatch):
    cfg.save({"sources": [_src(1), _src(2)]})
    cat = catalog.Catalog()
    assert cat._source_by_id("s1")["enabled"] is True
    # 配置写（revision bump）：改 api + 停用立即反映
    cfg.save({"sources": [_src(1, api="https://new.example.invalid/x",
                               enabled=False), _src(2)]})
    assert cat._source_by_id("s1")["api"].startswith("https://new.")
    assert "s1" in catalog.blocked_source_ids()
    # 原地替换 _cfg["sources"]（不 bump revision）：列表身份失效
    monkeypatch.setitem(cfg._cfg, "sources", [_src(3)])
    assert cat._source_by_id("s1") is None
    assert cat._source_by_id("s3")["id"] == "s3"
    assert "s1" not in catalog.blocked_source_ids()


def test_blocked_health_recovery_immediate(monkeypatch):
    cfg.save({"sources": [_src(1)]})
    health = {"badkey": {"ok": False, "ms": 10, "at": int(time.time()),
                         "error": "search 无数据（0 条）",
                         "reason": "空数据"},
              "slowkey": {"ok": False, "ms": 9000, "at": int(time.time()),
                          "error": "timeout 超时", "reason": "超时"}}
    monkeypatch.setattr(idjmod, "_HEALTH_CACHE", health)
    blocked = catalog.blocked_source_ids()
    assert "idj-badkey" in blocked       # 非瞬态失效移除
    assert "idj-slowkey" not in blocked  # 慢源超时不移除
    # 健康恢复立即反映（失效部分不进 TTL 缓存）
    health["badkey"] = {"ok": True, "ms": 10, "at": int(time.time()),
                        "error": "", "reason": ""}
    assert "idj-badkey" not in catalog.blocked_source_ids()


# ---------------------------------------------------------- routes_stale
def test_routes_stale_cached_scan(monkeypatch):
    _welfare(monkeypatch, True)
    monkeypatch.setattr(idjmod, "_HEALTH_CACHE", {})
    cat = catalog.Catalog()
    cat._dense.clear()
    cats = list(catalog.CATS) + list(catalog.WELFARE_CATS)
    cat._classes = {
        f"s{i}": [{"type_id": j, "type_name": "动作片",
                   "cat": cats[j % len(cats)]} for j in range(60)]
        for i in range(400)}
    cat._routes = {cat._scope_key(catalog.AGG_SCOPE, c):
                   [{"source_id": "s0", "type_id": 1, "pagecount": 5}]
                   for c in cats}
    cat._updated = time.time() - 700  # >600s 进自愈贵分支
    real_priority = catalog._ai_adult_candidate_priority
    calls = {"n": 0}

    def counting_priority(name):
        calls["n"] += 1
        return real_priority(name)

    monkeypatch.setattr(catalog, "_ai_adult_candidate_priority",
                        counting_priority)
    assert cat.routes_stale() is False
    first_calls = calls["n"]
    assert first_calls > 0
    t0 = time.perf_counter()
    for _ in range(50):
        assert cat.routes_stale() is False
    assert calls["n"] == first_calls, "routes_stale 每页仍在全扫分类表"
    assert time.perf_counter() - t0 < 1.0
    # 指纹变化（分类表规模变）立即重算
    cat._classes["s400"] = [{"type_id": 1, "type_name": "动作片",
                             "cat": "movie"}]
    assert cat.routes_stale() is False
    assert calls["n"] > first_calls
    # 新登记源早退分支不进缓存、立即判 stale
    assert cat.routes_stale(
        [{"id": "brand-new", "api": "https://x.example.invalid"}]) is True


# ---------------------------------------------------------- total/pagecount
def test_total_pagecount_cache_and_invalidation(monkeypatch):
    _welfare(monkeypatch, True)
    monkeypatch.setattr(idjmod, "_HEALTH_CACHE", {})
    cfg.save({"sources": [_src(1), _src(2, enabled=False)]})
    cat = catalog.Catalog()
    cat._dense.clear()
    sk_movie = cat._scope_key(catalog.AGG_SCOPE, "movie")
    cat._routes = {sk_movie: [{"source_id": "s1", "type_id": 1,
                               "pagecount": 50}]}
    assert cat.pagecount("movie") == 50
    assert cat.total("movie") == 50 * catalog.PAGE_SIZE
    for _ in range(100):
        assert cat.total("movie") == 50 * catalog.PAGE_SIZE
    # 路由页数原地变化：指纹含首路由页数，立即失效
    cat._routes[sk_movie][0]["pagecount"] = 60
    assert cat.total("movie") == 60 * catalog.PAGE_SIZE
    # uhd 派生库 total=dense 可见数：blocked 与 dense 长度入指纹
    sk_uhd = cat._scope_key(catalog.AGG_SCOPE, "uhd")
    cat._dense[sk_uhd] = (
        [{"guid": f"a{i}", "catalog_source": "s1"} for i in range(2)]
        + [{"guid": f"b{i}", "catalog_source": "s2"} for i in range(3)])
    assert cat.total("uhd") == 2  # s2 停用不计
    cat._dense[sk_uhd].append({"guid": "a2", "catalog_source": "s1"})
    assert cat.total("uhd") == 3
    cfg.save({"sources": [_src(1), _src(2, enabled=True)]})
    assert cat.total("uhd") == 6  # 重新启用立即恢复计数


# ---------------------------------------------------------- dense 窗口
def test_get_window_dense_slice_and_blocked_filter(monkeypatch):
    cfg.save({"sources": [_src(1), _src(2, enabled=False)]})
    cat = catalog.Catalog()
    cat._dense.clear()
    sk = cat._scope_key(catalog.AGG_SCOPE, "movie")
    cat._dense[sk] = [{"guid": f"g{i}", "title": f"片{i}",
                       "catalog_source": "s1"} for i in range(5000)]
    rows = asyncio.run(cat.get_window("movie", 4990, 10))
    assert [r["guid"] for r in rows] == [f"g{i}" for i in range(4990, 5000)]
    rows = asyncio.run(cat.get_window("movie", 0, 5))
    assert [r["guid"] for r in rows] == [f"g{i}" for i in range(5)]
    # 一半条目来自停用源：可见窗口跳过停用、深偏移仍准确
    cat._dense[sk] = [{"guid": f"g{i}", "title": f"片{i}",
                       "catalog_source": "s1" if i % 2 == 0 else "s2"}
                      for i in range(5000)]
    rows = asyncio.run(cat.get_window("movie", 2495, 5))
    assert [r["guid"] for r in rows] == \
        [f"g{i}" for i in range(4990, 5000, 2)]
    assert cat.dense_count("movie") == 2500
    assert [b["guid"] for b in cat.cached_dense("movie", 3)] == \
        ["g0", "g2", "g4"]


def test_visible_window_unit():
    briefs = [{"guid": str(i), "catalog_source": "off" if i % 3 == 0
               else "on"} for i in range(30)]
    rows, full = catalog_dense.visible_window(briefs, 5, 5, {"off"})
    assert full and [r["guid"] for r in rows] == \
        ["8", "10", "11", "13", "14"]
    rows, full = catalog_dense.visible_window(briefs, 18, 5, {"off"})
    assert not full and [r["guid"] for r in rows] == ["28", "29"]
    rows, full = catalog_dense.visible_window(briefs, 28, 5, set())
    assert not full and [r["guid"] for r in rows] == ["28", "29"]


# ---------------------------------------------------------- 建库尾部
def _tail_kwargs(**over):
    kw = dict(probed={}, derived_routes=[], synthetic_routes=[],
              fallbacks={}, classes_snap={}, old_routes={}, sources=[],
              standalone_sids=[], probe_partial=False, welfare_on=True,
              scope_key=lambda scope, cat: f"{scope}:{cat}",
              route_signature=lambda sources: "sig",
              cms_route_signature=lambda sources: "cms-sig")
    kw.update(over)
    return kw


def test_build_routes_tail_retention_seed_derived():
    classes = {
        "s1": [{"type_id": 1, "type_name": "动作片", "cat": "movie"},
               {"type_id": 2, "type_name": "AI短剧", "cat": "shortdrama"}],
        "s2": [{"type_id": 3, "type_name": "国产剧", "cat": "tv"}],
    }
    old = {
        "__agg__:movie": [{"source_id": "s1", "type_id": 9, "pagecount": 7}],
        "__agg__:tv": [{"source_id": "s1", "type_id": 9, "pagecount": 7}],
        "s1:ai_adult": [{"source_id": "s1", "type_id": 2,
                         "type_name": "AI短剧", "pagecount": 9,
                         "derived": True, "est_total": 100}],
    }
    sources = [{"id": "s1", "enabled": True}, {"id": "s2", "enabled": True}]
    new_routes, agg, leaf_counts, near, sig, cms_sig = \
        catalog_routes._build_routes_tail(**_tail_kwargs(
            classes_snap=classes, old_routes=old, sources=sources,
            standalone_sids=["s1"]))
    # movie：探测为空但旧路由叶子还在 → 保留旧路由
    assert new_routes["__agg__:movie"][0]["pagecount"] == 7
    # tv：旧路由源无 tv 叶子 → 不保留，改用 s2 叶子种子自愈
    assert new_routes["__agg__:tv"] == [
        {"source_id": "s2", "type_id": 3, "type_name": "国产剧",
         "pagecount": catalog_routes.MAX_PAGES}]
    # 单源 ai_adult：本轮派生为空，旧派生路由候选叶子还在 → 保留
    assert new_routes["s1:ai_adult"][0]["derived"] is True
    # 单源 movie：全部叶子纳入，MAX_PAGES 兜底
    assert new_routes["s1:movie"][0]["type_id"] == 1
    assert leaf_counts["movie"] == 1 and leaf_counts["tv"] == 1
    assert sig == "sig" and cms_sig == "cms-sig"


def test_build_routes_tail_stress():
    cats = list(catalog.CATS)
    n_src, n_leaf = 400, 60
    classes = {f"s{i}": [{"type_id": j, "type_name": f"类{j}",
                          "cat": cats[j % len(cats)]}
                         for j in range(n_leaf)]
               for i in range(n_src)}
    probed = {(cat, f"s{i}"): {"source_id": f"s{i}", "type_id": 1,
                               "type_name": "类", "pagecount": i}
              for i in range(n_src) for cat in cats}
    old = {f"__agg__:{cat}": [{"source_id": f"s{i}", "type_id": 2,
                           "pagecount": 1} for i in range(n_src)]
           for cat in cats}
    sources = [{"id": f"s{i}", "enabled": True} for i in range(n_src)]
    t0 = time.perf_counter()
    new_routes, agg, leaf_counts, near, sig, cms_sig = \
        catalog_routes._build_routes_tail(**_tail_kwargs(
            probed=probed, classes_snap=classes, old_routes=old,
            sources=sources,
            standalone_sids=[f"s{i}" for i in range(0, n_src, 4)],
            probe_partial=True))
    elapsed = time.perf_counter() - t0
    # 预分组后尾部为 O(叶子+路由)：旧实现同规模为数十万次扫描
    assert elapsed < 2.0
    # 聚合按页数降序 + partial 保留旧路由合并
    movie = new_routes["__agg__:movie"]
    assert movie[0]["source_id"] == f"s{n_src - 1}"
    assert len(movie) == n_src * 2
    # 独立源每类叶子齐全
    assert new_routes["s0:movie"]
    assert leaf_counts["movie"] == n_src * sum(
        1 for j in range(n_leaf) if cats[j % len(cats)] == "movie")
