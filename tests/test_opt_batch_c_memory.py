"""批C（优化6 内存预算统一账）回归。

覆盖：九项统一预算表各档数值/standard 与旧上限等价、auto 选档
边界（含新增 tiny）、item_list/seg tee/chartbind/segprefetch
按档收紧、mediadb list 估算字节上限 + LRU 淘汰、dblib 索引
memguard trim 后懒重建正确、连接池宽按档缩放、管理台内存
状态接口新字段。
"""
from __future__ import annotations

import asyncio
import sqlite3
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as _app  # noqa: F401 先导入 app 解 standalone_libs 环
import chartbind
import config as config_mod
import dblib
import item_routes
import mediadb_list
import memguard
import netutil
import poster_proxy
import probe
import segprefetch

MB = 1024 * 1024

# 统一预算前各缓存旧上限（standard 档必须逐项等价，不劣化命中）；
# mediadb 旧无字节上限，16MB 为新增封顶。
OLD_STANDARD_MB = {
    "agg_cache_mb": 128, "playlist_cache_mb": 64,
    "hls_reg_cache_mb": 64, "poster_cache_mb": 64,
    "item_list_cache_mb": 32, "seg_tee_cache_mb": 48,
    "chartbind_cache_mb": 32, "seg_prefetch_cache_mb": 24,
}


def _set_profile(monkeypatch, profile, custom=None):
    values = {"cache_budget_profile": profile}
    values.update(custom or {})
    monkeypatch.setattr(
        config_mod.config, "read",
        lambda key, default=None: values.get(key, default))


def test_budget_profiles_exact_and_standard_matches_old_caps():
    profiles = config_mod.CACHE_BUDGET_PROFILES
    assert set(profiles) == {"tiny", "low", "standard"}
    for table in profiles.values():
        assert set(table) == set(config_mod.CACHE_BUDGET_KEYS)
        # 8MB 下限纪律：任何档位单项不压到抖动区
        assert all(v >= 8 for v in table.values())
    for key, old in OLD_STANDARD_MB.items():
        assert profiles["standard"][key] == old, key
    assert profiles["standard"]["mediadb_list_cache_mb"] == 16
    # 合计：standard 472（含 mediadb 新增封顶 16；旧八项合计 456）
    assert sum(profiles["standard"].values()) == 472
    assert sum(profiles["low"].values()) == 156
    assert sum(profiles["tiny"].values()) == 84
    # 单调收紧：tiny <= low <= standard 逐项成立
    for key in config_mod.CACHE_BUDGET_KEYS:
        assert profiles["tiny"][key] <= profiles["low"][key] \
            <= profiles["standard"][key], key
    # tiny 明显收紧：预算外四项从旧固定 136MB 压到 36MB
    outside = ("item_list_cache_mb", "seg_tee_cache_mb",
               "chartbind_cache_mb", "seg_prefetch_cache_mb")
    assert sum(profiles["tiny"][k] for k in outside) == 36
    assert sum(profiles["low"][k] for k in outside) == 68


def test_auto_profile_boundaries(monkeypatch):
    _set_profile(monkeypatch, "auto")
    for ram, want in ((512, "tiny"), (1100, "tiny"), (1101, "low"),
                      (1536, "low"), (1537, "standard"),
                      (8192, "standard")):
        monkeypatch.setattr(config_mod, "_TOTAL_RAM_MB", ram)
        assert config_mod.cache_budget_profile() == want, ram
    # tiny 档九项全收紧（不再有预算外固定值漏网）
    monkeypatch.setattr(config_mod, "_TOTAL_RAM_MB", 1024)
    for key in config_mod.CACHE_BUDGET_KEYS:
        assert config_mod.cache_budget_mb(key) == \
            config_mod.CACHE_BUDGET_PROFILES["tiny"][key], key


def test_explicit_and_custom_profiles(monkeypatch):
    _set_profile(monkeypatch, "tiny")
    assert config_mod.cache_budget_mb("seg_tee_cache_mb") == 12
    _set_profile(monkeypatch, "nonsense")
    assert config_mod.cache_budget_profile() == "standard"
    assert config_mod.cache_budget_mb("seg_tee_cache_mb") == 48
    _set_profile(monkeypatch, "custom",
                 {"item_list_cache_mb": 1, "seg_tee_cache_mb": 96})
    # custom 仍守 8MB 下限夹取；未设键回落 standard 默认
    assert config_mod.cache_budget_mb("item_list_cache_mb") == 8
    assert config_mod.cache_budget_mb("seg_tee_cache_mb") == 96
    assert config_mod.cache_budget_mb("chartbind_cache_mb") == 32


def test_item_list_budget_tightens_on_tiny(monkeypatch):
    item_routes._ITEM_LIST_CACHE.clear()
    try:
        _set_profile(monkeypatch, "standard")
        for i in range(3):
            item_routes._item_list_cache_put(
                ("k", i), b"x" * (4 * MB), "normal", 200)
        assert len(item_routes._ITEM_LIST_CACHE) == 3  # 12MB < 32MB
        item_routes._ITEM_LIST_CACHE.clear()
        _set_profile(monkeypatch, "tiny")  # 8MB
        for i in range(3):
            item_routes._item_list_cache_put(
                ("k", i), b"x" * (4 * MB), "normal", 200)
        assert item_routes._item_list_cache_bytes() <= 8 * MB
        assert ("k", 2) in item_routes._ITEM_LIST_CACHE  # 最新保留
        assert ("k", 0) not in item_routes._ITEM_LIST_CACHE
    finally:
        item_routes._ITEM_LIST_CACHE.clear()


def test_tee_chartbind_segprefetch_budgets(monkeypatch):
    assert chartbind._MAX_BYTES == 32 * MB  # 未 patch 时走预算表
    for profile, tee_mb, cb_mb, sp_mb in (
            ("standard", 48, 32, 24), ("low", 24, 16, 12),
            ("tiny", 12, 8, 8)):
        _set_profile(monkeypatch, profile)
        assert probe._seg_tee_max_total_bytes() == tee_mb * MB
        assert chartbind._max_bytes() == cb_mb * MB
        monkeypatch.delenv("FNM_SEG_CACHE_MB", raising=False)
        assert segprefetch._cache_bytes_max() == sp_mb * MB
    # tee 预算创建时快照（pump 热路径不读配置）
    _set_profile(monkeypatch, "tiny")
    tee = probe._SegTee("mg", "https://cdn.test/s.ts", 200, {},
                        100, None, {}, 0.0)
    assert tee.budget == 12 * MB
    # FNM_SEG_CACHE_MB 环境覆盖保留（旧 memguard 语义）
    monkeypatch.setenv("FNM_SEG_CACHE_MB", "40")
    assert segprefetch._cache_bytes_max() == 40 * MB


def _mediadb_value(chars):
    return {"pinned": [], "rest": [{"title": "x" * chars,
                                     "guid": "g", "posters": []}]}


def test_mediadb_byte_cap_and_lru(monkeypatch):
    cache = mediadb_list._MEDIADB_LIST_CACHE
    cache.clear()
    try:
        _set_profile(monkeypatch, "tiny")  # mediadb 8MB
        # 每条估算约 3MB（1.5M 字符 * 2）
        mediadb_list._mediadb_list_cache_put(("a",), _mediadb_value(1_500_000))
        mediadb_list._mediadb_list_cache_put(("b",), _mediadb_value(1_500_000))
        assert mediadb_list._mediadb_list_cache_bytes() <= 8 * MB
        # 触碰 a 后写 c：LRU 应淘汰 b 而非 a
        assert mediadb_list._mediadb_list_cache_get(("a",)) is not None
        mediadb_list._mediadb_list_cache_put(("c",), _mediadb_value(1_500_000))
        assert ("a",) in cache and ("c",) in cache
        assert ("b",) not in cache
        assert mediadb_list._mediadb_list_cache_bytes() <= 8 * MB
        # standard 档 16MB：同三条全保留（不劣化）
        cache.clear()
        _set_profile(monkeypatch, "standard")
        for k in ("a", "b", "c"):
            mediadb_list._mediadb_list_cache_put((k,),
                                                 _mediadb_value(1_500_000))
        assert len(cache) == 3
    finally:
        cache.clear()


def _make_dblib(tmp_path, monkeypatch, sid, titles):
    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path))
    path = dblib.db_path(sid)
    path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE videos (vod_id TEXT, title TEXT,"
                " vod_pic TEXT, play_url TEXT, type_name TEXT)")
    for i, title in enumerate(titles):
        con.execute("INSERT INTO videos VALUES (?,?,?,?,?)",
                    (str(i + 1), title, "https://img.test/p.jpg",
                     f"https://cdn.test/{sid}/{i}.m3u8", "电影"))
    con.commit()
    con.close()
    return {"id": sid, "kind": "dblib", "name": sid}


def test_dblib_trim_then_lazy_rebuild(tmp_path, monkeypatch):
    dblib._INDEX_CACHE.clear()
    dblib._META_CACHE.clear()
    src_a = _make_dblib(tmp_path, monkeypatch, "db-aaa",
                        ["甲片", "乙片", "丙片"])
    src_b = _make_dblib(tmp_path, monkeypatch, "db-bbb", ["丁片", "戊片"])
    try:
        assert dblib.count(src_a) == 3
        assert dblib.count(src_b) == 2
        assert dblib.count(src_a) == 3  # LRU 触碰 a
        out = dblib.trim_memory(1)
        assert out["dblib_libs_dropped"] == 1
        assert "db-aaa" in dblib._INDEX_CACHE
        assert "db-bbb" not in dblib._INDEX_CACHE
        # 裁剪后懒重建功能正确：计数/分类/窗口一致
        assert dblib.count(src_b) == 2
        assert dblib.categories(src_b) == [("电影", 2)]
        rows, total = dblib.window(src_b, 0, 10)
        assert total == 2
        assert [r.title for r in rows] == ["丁片", "戊片"]
        out = dblib.trim_memory(2)
        assert out["dblib_libs_dropped"] == 2
        assert not dblib._INDEX_CACHE and not dblib._META_CACHE
        assert dblib.count(src_a) == 3
        rows, total = dblib.window(src_a, 0, 10)
        assert total == 3
        assert [r.title for r in rows] == ["甲片", "乙片", "丙片"]
    finally:
        dblib._INDEX_CACHE.clear()
        dblib._META_CACHE.clear()


def test_memguard_registers_dblib_and_chartbind():
    memguard.register_defaults()
    registered = memguard.describe()["registered"]
    assert "dblib" in registered and "chartbind" in registered
    # 已加载模块的 trim 回调可直接调用并返回统计
    assert set(memguard.trim_dblib(1)) == {
        "dblib_libs_dropped", "dblib_entries_dropped",
        "dblib_meta_dropped"}


def test_chartbind_trim_memory(tmp_path, monkeypatch):
    monkeypatch.setattr(chartbind, "STATE", tmp_path / "bind.json")
    store = chartbind.ChartBindStore()
    for i in range(4):
        store.remember(f"g{i}", {"title": f"片{i}", "lines": []})
    assert store.count() == 4
    out = store.trim_memory(1)
    assert out["chartbind_dropped"] == 2
    assert store.count() == 2
    assert store.get("g3") is not None
    assert store.get("g0") is None
    st = store.status()
    assert st["bytes"] > 0 and st["max_bytes"] >= 8 * MB
    store.trim_memory(2)
    assert store.count() == 0 and store.status()["bytes"] == 0


def test_pool_limits_scale_by_tier(monkeypatch):
    expect = {
        "standard": {"ext": (200, 60), "source": (64, 32),
                     "poster": (32, 32)},
        "low": {"ext": (96, 32), "source": (32, 16),
                "poster": (16, 16)},
        "tiny": {"ext": (48, 16), "source": (16, 8),
                 "poster": (12, 12)},
    }
    for profile, pools in expect.items():
        _set_profile(monkeypatch, profile)
        for name, (conn, keep) in pools.items():
            assert config_mod.pool_limits(name) == {
                "max_connections": conn,
                "max_keepalive_connections": keep}, (profile, name)
    # custom 只定缓存 MB，池宽按 standard 不意外缩没
    _set_profile(monkeypatch, "custom", {"agg_cache_mb": 8})
    assert config_mod.pool_limits("ext")["max_connections"] == 200
    # 源池/海报池创建时真按档定型
    _set_profile(monkeypatch, "tiny")
    assert netutil._pool_limits()["max_connections"] == 16
    client = poster_proxy.make_poster_client()
    try:
        pool = client._transport._pool
        assert pool._max_connections == 12
        assert pool._max_keepalive_connections == 12
    finally:
        asyncio.run(client.aclose())
    _set_profile(monkeypatch, "standard")
    client = poster_proxy.make_poster_client()
    try:
        assert client._transport._pool._max_connections == 32
    finally:
        asyncio.run(client.aclose())


def test_admin_memory_status_has_new_items(monkeypatch):
    import admin_cache
    _set_profile(monkeypatch, "low")
    out = admin_cache._memory_cache_status()
    assert out["resolved_profile"] == "low"
    assert set(out["budgets_mb"]) == set(config_mod.CACHE_BUDGET_KEYS)
    assert out["budgets_mb"]["item_list_cache_mb"] == 16
    assert out["budgets_mb"]["seg_tee_cache_mb"] == 24
    for key in ("item_list_cache_mb", "seg_tee_cache_mb",
                "chartbind_cache_mb", "seg_prefetch_cache_mb",
                "mediadb_list_cache_mb"):
        assert key in out["usage"], key
    assert out["pool_limits"]["ext"]["max_connections"] == 96
    assert out["pool_limits"]["poster"]["max_connections"] == 16
