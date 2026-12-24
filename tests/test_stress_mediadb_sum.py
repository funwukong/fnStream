"""mediadb/sum 压测修复回归：批量计数移线程 + 短 TTL 缓存单飞
（ACL 过滤在缓存外）、mediadb/list 缓存隔离拷贝与同步海报批量。

背景：200 源/80 独立库全功能压测 mediadb/sum p50 12.8s 冻 loop
（逐源逐分类串行 await to_thread + catalog.total 在 loop 内扫 +
隐藏集逐 guid 整份 config 深拷贝），mediadb/list p50 200ms
（命中整份 JSON deepcopy、构造逐卡串行 to_thread 海报）。
配置用内存替身，catalog/t4/xlib 打桩，不联网。
"""
from __future__ import annotations

import asyncio
import copy
import json as _json
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as appmod
import config as config_mod
import mediadb_list as mediadb
import standalone_libs as sl

ADMIN = {"known": True, "guid": "admin-guid", "name": "admin",
         "is_admin": True}


def _cms(i):
    return {"id": f"cms{i}", "name": f"站{i}", "kind": "",
            "api": "https://cms.example.com/api.php", "enabled": True,
            "standalone": True}


@pytest.fixture()
def sum_env(monkeypatch):
    orig_cfg = copy.deepcopy(config_mod.config._cfg)
    config_mod.config._cfg = copy.deepcopy(config_mod.DEFAULTS)
    config_mod.config._cfg["standalone_cat_libs_enabled"] = True
    config_mod.config._cfg["standalone_cat_libs_max"] = 200
    mediadb._invalidate_mediadb_list_cache()

    state = {"standalone": [], "total_calls": 0, "total_sleep": 0.0,
             "catalog_on": False, "total_fail": False}

    async def _forward(request):
        return object()

    async def _payload(upstream):
        return {"code": 0, "data": {"total": 5, "local-db": 1}}

    def _total(cat, scope="__agg__"):
        state["total_calls"] += 1
        if state["total_fail"]:
            raise RuntimeError("boom")
        if state["total_sleep"]:
            time.sleep(state["total_sleep"])
        return 10 if cat == "movie" else 20

    monkeypatch.setattr(appmod, "forward_upstream", _forward)
    monkeypatch.setattr(appmod, "_json_from_upstream", _payload)
    monkeypatch.setattr(appmod, "any_virtual_lib_enabled", lambda: True)
    monkeypatch.setattr(appmod, "charts_enabled", lambda: False)
    monkeypatch.setattr(appmod, "catalog_enabled",
                        lambda: state["catalog_on"])
    monkeypatch.setattr(appmod, "_xlib_active_cats", lambda: [])
    monkeypatch.setattr(
        appmod, "standalone_sources_active",
        lambda: [dict(s) for s in state["standalone"]])
    monkeypatch.setattr(mediadb, "t4_browser",
                        SimpleNamespace(sources=lambda: []))
    monkeypatch.setattr(mediadb.catalogmod, "_welfare_on", lambda: False)
    monkeypatch.setattr(
        appmod.catalog, "available",
        lambda cat, scope="__agg__": cat in ("movie", "tv"))
    monkeypatch.setattr(appmod.catalog, "total", _total)
    monkeypatch.setattr(mediadb, "_viewer_can_open_lib",
                        lambda req, g: True)
    yield state
    mediadb._invalidate_mediadb_list_cache()
    config_mod.config._cfg = orig_cfg


def _sum_data():
    resp = asyncio.run(mediadb.mediadb_sum_impl(None))
    return _json.loads(resp.body)["data"]


def test_cat_counts_batch_caliber_and_isolation(sum_env):
    dblib_src = {"id": "db1", "kind": "dblib",
                 "db_categories": [["movie", 3], ["tv", "bad"]]}
    counts = sl.standalone_cat_counts_batch(
        [(dblib_src, "movie"), (dblib_src, "tv"), (_cms(0), "movie"),
         (_cms(0), "tv")])
    # dblib 口径不变、坏行隔离记 0；CMS 走 catalog.total 同口径
    assert counts == [3, 0, 10, 20]


def test_sum_batch_off_loop_cache_and_singleflight(sum_env):
    sum_env["standalone"] = [_cms(i) for i in range(80)]
    config_mod.config._cfg["sources"] = [dict(s)
                                         for s in sum_env["standalone"]]
    sum_env["total_sleep"] = 0.005  # 160 次计数串行约 0.8s

    async def _run():
        ticks = 0
        stop = False

        async def _ticker():
            nonlocal ticks
            while not stop:
                ticks += 1
                await asyncio.sleep(0.01)

        ticker = asyncio.ensure_future(_ticker())
        started = time.monotonic()
        results = await asyncio.gather(*(
            mediadb.mediadb_sum_impl(None) for _ in range(10)))
        elapsed = time.monotonic() - started
        stop = True
        await ticker
        return results, elapsed, ticks

    results, elapsed, ticks = asyncio.run(_run())
    # 单飞：10 个并发 sum 只算一遍（80 源 × 2 分类）
    assert sum_env["total_calls"] == 160
    # 计数在工作线程：loop 上的 ticker 全程推进，未被冻住
    assert ticks >= 20
    assert elapsed >= 0.7  # 确实跑了那批慢计数，不是抄近路
    for resp in results:
        data = _json.loads(resp.body)["data"]
        assert data[sl.standalone_cat_lib_guid("cms0", "movie")] == 10
        assert data[sl.standalone_cat_lib_guid("cms79", "tv")] == 20
        assert data["total"] == 5 + 80 * 30
        assert data["local-db"] == 1

    # TTL 内命中缓存：不再计数，结果不变
    sum_env["total_sleep"] = 0.0
    data = _sum_data()
    assert sum_env["total_calls"] == 160
    assert data["total"] == 5 + 80 * 30


def test_sum_acl_outside_cache(sum_env, monkeypatch):
    sum_env["standalone"] = [_cms(i) for i in range(3)]
    data = _sum_data()
    assert data["total"] == 5 + 3 * 30
    calls = sum_env["total_calls"]

    # 父库无权：分类计数全去掉、total 扣回，且不重算计数（缓存命中）
    parent = sl.standalone_lib_guid("cms1")
    monkeypatch.setattr(mediadb, "_viewer_can_open_lib",
                        lambda req, g: g != parent)
    data = _sum_data()
    assert sum_env["total_calls"] == calls
    assert sl.standalone_cat_lib_guid("cms1", "movie") not in data
    assert sl.standalone_cat_lib_guid("cms1", "tv") not in data
    assert data[sl.standalone_cat_lib_guid("cms0", "movie")] == 10
    assert data["total"] == 5 + 2 * 30

    # 恢复权限：同一份缓存计数重新全露，不串号
    monkeypatch.setattr(mediadb, "_viewer_can_open_lib",
                        lambda req, g: True)
    data = _sum_data()
    assert sum_env["total_calls"] == calls
    assert data["total"] == 5 + 3 * 30


def test_sum_key_changes_with_standalone_set(sum_env):
    sum_env["standalone"] = [_cms(i) for i in range(3)]
    assert _sum_data()["total"] == 5 + 3 * 30
    calls = sum_env["total_calls"]
    # 独立库集合变化 → 键变化 → 重算，不等 TTL
    sum_env["standalone"] = [_cms(0)]
    data = _sum_data()
    assert sum_env["total_calls"] > calls
    assert sl.standalone_cat_lib_guid("cms1", "movie") not in data
    assert data["total"] == 5 + 30


def test_sum_failure_not_cached(sum_env):
    sum_env["catalog_on"] = True
    sum_env["total_fail"] = True
    with pytest.raises(RuntimeError):
        _sum_data()
    # 失败不入缓存：修好后下一次重算成功
    sum_env["total_fail"] = False
    data = _sum_data()
    assert data[mediadb.CATALOG_LIB_GUIDS["movie"]] == 10
    assert data["total"] == 5 + 30


def test_list_cache_copy_isolation_without_deepcopy(sum_env):
    built = {"pinned": [], "placement": "front", "anchor": "",
             "inserted": 200,
             "rest": [{"guid": f"g{i}", "title": f"库{i}",
                       "poster": "p", "posters": ["a", "b"],
                       "category": "Mix", "sort_num": i}
                      for i in range(200)]}
    key = ("stress",)
    # 命中/入缓存不得整份 JSON deepcopy
    with patch.object(mediadb.fastjson, "deepcopy",
                      side_effect=AssertionError("deepcopy called")):
        mediadb._mediadb_list_cache_put(key, built)
        hit = mediadb._mediadb_list_cache_get(key)
    hit["rest"][0]["posters"].append("mutated")
    hit["rest"][0]["guid"] = "mutated"
    hit["rest"].clear()
    again = mediadb._mediadb_list_cache_get(key)
    assert len(again["rest"]) == 200
    assert again["rest"][0]["guid"] == "g0"
    assert again["rest"][0]["posters"] == ["a", "b"]
    # 入缓存后改原 built 也不污染缓存
    built["rest"][1]["posters"].append("mutated")
    assert mediadb._mediadb_list_cache_get(key)["rest"][1]["posters"] \
        == ["a", "b"]


def test_build_sync_poster_batch_dblib(sum_env, monkeypatch):
    import dblib as dblibmod
    config_mod.config._cfg["standalone_cat_libs_enabled"] = False
    sources = [{"id": f"db{i}", "name": f"库{i}", "kind": "dblib",
                "enabled": True, "standalone": True}
               for i in range(20)]
    sum_env["standalone"] = sources
    calls = []

    def _posters(src, limit=8):
        calls.append(src["id"])
        return [f"https://img.example.com/{src['id']}.jpg"]

    monkeypatch.setattr(dblibmod, "posters", _posters)
    built = asyncio.run(mediadb._build_mediadb_virtual_cards(
        None, dict(ADMIN)))
    cards = built["pinned"] + built["rest"]
    assert len(cards) == 20
    assert sorted(calls) == sorted(s["id"] for s in sources)
    assert all(c["posters"] for c in cards)
