"""网页端打开在线媒体库的稳定性契约（v1.2.14）。

真机现象：TV/App 正常，电脑浏览器打开海量库 / 二级分类 / 影片文件夹时提示
“网络异常，请检查后重试”。TV 有更长的加载态并会重试，网页端网关等不到就把
慢请求/500 统一显示成网络异常。本文件锁定五条修复：

1. 海量库首翻（分类深翻）有界等待，超时返回同构空墙而不是挂到网关超时；
   超时**不得**取消翻页任务，否则第二次刷新仍是冷启动，永远翻不出数据；
2. 海量库首页产出的影片文件夹卡是纯目录身份（path/video_guid/season 全空），
   与 T4 目录节点一致，客户端不会先按视频身份解析；
3. 影片文件夹在“尚未绑定线路”时立即返回空墙并把绑定转后台，不再同步等 8s；
4. 虚拟库路由未捕获异常收敛成同构 code=-1 JSON，网页端不再整页“网络异常”；
5. get_window 被取消后同一 (scope, cat) 的游标/页缓存可续，不被半途改坏。
"""
from __future__ import annotations

import asyncio
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as appmod
import catalog as catalogmod


def _fake_catalog(**overrides):
    base = dict(
        subgenres=lambda cat: [],
        cached_page_posters=lambda cat, n=8, scope=None: [],
        cached_dense=lambda cat, n=40, scope=None: [],
        available=lambda cat, scope=None: True,
        routes_stale=lambda *a, **kw: False,  # 现签名 routes_stale(sources)
        find_brief_by_guid=lambda guid: None,
        total=lambda cat, scope=None: 0,
        _refreshing=False,
    )
    base.update(overrides)
    return SimpleNamespace(**base)


def _run(coro):
    return asyncio.run(coro)


def _post(path, body):
    async def go():
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=appmod.app),
                base_url="http://fnmedia.test") as client:
            return await client.post(path, json=body,
                                     headers={"User-Agent": "Mozilla/5.0"})
    return _run(go())


def _patches(fake):
    return (
        patch.object(appmod, "config",
                     SimpleNamespace(read=lambda key, default=None: True,
                                     # item/list 路径现在会查源列表
                                     enabled_sources=lambda: [],
                                     all_sources=lambda: [])),
        patch.object(appmod, "catalog", fake),
        patch.object(appmod, "_viewer_can_open_lib",
                     lambda request, guid: True),
    )


def test_catalog_first_window_timeout_returns_empty_wall_fast():
    """深翻超过等待上限：立即回空墙（code=0），不把网页端挂到网关超时；
    超时不得取消翻页任务（否则第二次刷新还是冷启动）。"""
    state = {"cancelled": False, "finished": False}

    async def slow_window(cat, offset, limit, scope=catalogmod.AGG_SCOPE):
        try:
            await asyncio.sleep(0.8)
        except asyncio.CancelledError:
            state["cancelled"] = True
            raise
        state["finished"] = True
        return []

    fake = _fake_catalog(get_window=slow_window)
    p_cfg, p_cat, p_vis = _patches(fake)

    async def go():
        started = time.monotonic()
        with p_cfg, p_cat, p_vis, \
                patch.object(appmod, "_CATALOG_WINDOW_WAIT", 0.2), \
                patch.object(appmod, "_schedule_browse_probe",
                             lambda rows, request: None):
            async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=appmod.app),
                    base_url="http://fnmedia.test") as client:
                r = await client.post(
                    "/v/api/v1/item/list",
                    json={"ancestor_guid": appmod.CATALOG_LIB_GUIDS["movie"],
                          "page": 1},
                    headers={"User-Agent": "Mozilla/5.0"})
        elapsed = time.monotonic() - started
        assert r.status_code == 200
        payload = r.json()
        assert payload["code"] == 0
        assert payload["data"]["list"] == []
        assert elapsed < 5
        assert state["cancelled"] is False
        # 超时后翻页任务必须继续跑完（页缓存/游标留给下一次刷新）
        for _ in range(100):
            if state["finished"]:
                break
            await asyncio.sleep(0.02)
        assert state["finished"] is True

    _run(go())


def test_catalog_cards_are_pure_directory_identity():
    """海量库影片文件夹卡：目录身份，不带视频/文件/季集字段。"""
    row = {"guid": "g1", "video_guid": "vg1", "path": "/x/a.mp4",
           "file_name": "a.mp4", "runtime": 90, "title": "片",
           "remarks": "", "type": "Movie", "season_number": 1,
           "episode_number": 0, "can_play": 1}
    card = appmod._vod_directory_card(row)
    assert card["type"] == "Directory"
    assert card["guid"].startswith(appmod._LINE_FOLDER_PREFIX)
    assert card["can_play"] == 0
    assert card["path"] == ""
    assert card["file_name"] == ""
    assert card["video_guid"] == ""
    assert card["runtime"] == 0
    assert card["season_number"] == 0


def test_catalog_folder_does_not_block_when_unbound():
    """未绑定线路的影片文件夹：立即返回空墙，绑定转后台（不等 8s）。"""
    fake = _fake_catalog()
    folder = appmod._line_folder_guid("catalog-guid-unbound")
    p_cfg, p_cat, p_vis = _patches(fake)
    prefetch = Mock()
    with p_cfg, p_cat, p_vis, \
            patch.object(appmod.store, "get_title_by_guid",
                         lambda guid: None), \
            patch.object(appmod, "prefetch_folder_binding",
                         prefetch), \
            patch.object(appmod, "_folder_title_hint", lambda guid: "某片"):
        started = time.monotonic()
        r = _post("/v/api/v1/item/list", {
            "parent_guid": folder,
            "ancestor_guid": appmod.CATALOG_LIB_GUIDS["movie"],
            "page": 1})
    elapsed = time.monotonic() - started
    assert r.status_code == 200
    data = r.json()["data"]
    assert data["list"] == []
    # dir 回原片 guid（与上游空墙一致）；客户端用它继续轮询 parent_guid
    assert data["dir"] == "catalog-guid-unbound"
    assert data["mdb_name"] == "某片"
    assert elapsed < 3
    prefetch.assert_called_once_with(folder)


def test_virtual_library_exception_is_contained():
    """虚拟库路由内部异常 → 同构 code=-1 JSON（HTTP 200），不再 HTTP 500。"""
    def boom(cat, offset, limit, scope=catalogmod.AGG_SCOPE):
        raise RuntimeError("fixture boom")

    fake = _fake_catalog(get_window=boom)
    p_cfg, p_cat, p_vis = _patches(fake)
    with p_cfg, p_cat, p_vis, \
            patch.object(appmod, "_schedule_browse_probe",
                         lambda rows, request: None):
        r = _post("/v/api/v1/item/list",
                  {"ancestor_guid": appmod.CATALOG_LIB_GUIDS["tv"],
                   "page": 1})
    assert r.status_code == 200
    payload = r.json()
    assert payload["code"] == -1
    assert payload["data"]["list"] == []


def test_catalog_window_keeps_dense_cursor_after_cancel():
    """get_window 被取消（网页端超时）后，下一次请求接着翻，不丢已拉到的页。"""
    from catalog import Catalog

    cat = Catalog.__new__(Catalog)
    cat._cache_generation = 0
    cat._dense = {}
    cat._scanned_page = {}
    cat._dense_count = {}
    cat._seen_guids = {}
    cat._page_cache = {}
    cat._inflight = {}
    cat._window_locks = {}
    cat._enforce_dense_limits_locked = lambda keep_sk=None: None
    calls = {"n": 0}
    sk = f"{catalogmod.AGG_SCOPE}:m"

    async def extend(scope, c, need):
        calls["n"] += 1
        if calls["n"] == 1:
            cat._dense[sk] = [{"guid": "a"}, {"guid": "b"}]
            await asyncio.sleep(30)
        cat._dense.setdefault(sk, []).extend(
            [{"guid": "c"}, {"guid": "d"}])
        return len(cat._dense[sk])

    cat._extend_dense = extend

    async def run():
        task = asyncio.ensure_future(cat.get_window("m", 0, 4))
        await asyncio.sleep(0.05)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        return await asyncio.wait_for(cat.get_window("m", 0, 4), timeout=2)

    rows = _run(run())
    assert [r["guid"] for r in rows] == ["a", "b", "c", "d"]
    assert calls["n"] == 2
