"""独立库按分类建库（第 6 项）回归。

覆盖：guid 派生/反查、默认关、分类候选（CMS/福利门控/脚本源
原生分类缓存，空缓存保持混合）、全局上限整源回退、卡片替代
混合卡、ACL 沿用父库（隐藏父库则分类卡全隐）、mdb 详情、sum
计数、分类窗口取数、item 列表/详情根接线。配置用内存替身，
catalog/providers 方法打桩，不联网。
"""
from __future__ import annotations

import asyncio
import copy
import sys
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as appmod
import config as config_mod
import item_routes
import lib_inject
import mediadb_list as mediadb
import providers
import standalone_libs as sl
import viewer_acl
import vlibs as vlibsmod

ADMIN = {"known": True, "guid": "admin-guid", "name": "admin",
         "is_admin": True}
SRC = {"id": "cms1", "name": "测试站", "kind": "",
       "api": "https://cms.example.com/api.php", "enabled": True,
       "standalone": True}
SRC2 = dict(SRC, id="cms2", name="第二站")
IDJ_SRC = {"id": "idj-abc", "name": "插件", "kind": "idj",
           "api": "idj://abc", "enabled": True, "standalone": True}


class _CatLibBase(unittest.TestCase):
    def setUp(self):
        self._orig_cfg = copy.deepcopy(config_mod.config._cfg)
        config_mod.config._cfg = copy.deepcopy(config_mod.DEFAULTS)
        config_mod.config._cfg["sources"] = [dict(SRC), dict(SRC2),
                                             dict(IDJ_SRC)]
        self.avail = {("movie", "cms1"), ("tv", "cms1"),
                      ("anime", "cms1"), ("movie", "cms2")}
        self._patches = [
            patch.object(appmod.catalog, "available",
                         lambda cat, scope="__agg__":
                         (cat, scope) in self.avail),
            patch.object(appmod.catalog, "total",
                         lambda cat, scope="__agg__": 42),
            patch.object(appmod.catalog, "cached_page_posters",
                         lambda cat, n=8, scope="__agg__":
                         ["https://img.example.com/p.jpg"]),
            patch.object(appmod, "charts_enabled", lambda: False),
            patch.object(appmod, "catalog_enabled", lambda: False),
            patch.object(appmod, "_xlib_active_cats", lambda: []),
        ]
        for p in self._patches:
            p.start()
            self.addCleanup(p.stop)
        self.addCleanup(self._restore_cfg)
        # 脚本分类缓存隔离：清测试源残留，快照恢复标记钉住，
        # 避免读真实 state 快照串入分类表。
        self._orig_snapshot_loaded = providers._snapshot_loaded
        providers._snapshot_loaded = True
        providers._idj_home_cache.pop("idj-abc", None)
        providers._idj_deep.pop("idj-abc", None)
        providers._drpy_browse.pop("drpy-abc", None)
        self.addCleanup(self._restore_script_cache)
        # item/list 短缓存跨用例串结果；ASGI 不跑 lifespan，
        # app.state.ext/up 需手动给（详情 _load_t4_detail 要用）。
        item_routes._ITEM_LIST_CACHE.clear()
        item_routes._ITEM_LIST_INFLIGHT.clear()
        self._orig_ext = getattr(appmod.app.state, "ext", None)
        self._orig_up = getattr(appmod.app.state, "up", None)
        _mock = httpx.AsyncClient(transport=httpx.MockTransport(
            lambda req: httpx.Response(
                404, json={"code": -6, "msg": "不存在", "data": None})))
        appmod.app.state.ext = _mock
        appmod.app.state.up = _mock
        self.addCleanup(self._restore_app_state, _mock)

    def _restore_app_state(self, mock_client):
        asyncio.run(mock_client.aclose())
        if self._orig_ext is None:
            if hasattr(appmod.app.state, "ext"):
                delattr(appmod.app.state, "ext")
        else:
            appmod.app.state.ext = self._orig_ext
        if self._orig_up is None:
            if hasattr(appmod.app.state, "up"):
                delattr(appmod.app.state, "up")
        else:
            appmod.app.state.up = self._orig_up
        item_routes._ITEM_LIST_CACHE.clear()
        item_routes._ITEM_LIST_INFLIGHT.clear()

    def _restore_cfg(self):
        config_mod.config._cfg = self._orig_cfg
        sl._cat_guid_cache.update({"ids": None, "map": {}})

    def _restore_script_cache(self):
        providers._snapshot_loaded = self._orig_snapshot_loaded
        providers._idj_home_cache.pop("idj-abc", None)
        providers._idj_deep.pop("idj-abc", None)
        providers._drpy_browse.pop("drpy-abc", None)
        sl._cat_guid_cache.update({"ids": None, "map": {}})

    def _seed_idj_cats(self, cats=(("c1", "国产剧"), ("c2", "海外剧")),
                       titles_by_cat=None):
        """给 idj-abc 种已缓存原生分类表 (+可选分类窗条目)。"""
        providers._idj_home_cache["idj-abc"] = \
            providers._IdjHomeCacheEntry(
                [], time.monotonic(), fut=None,
                categories=[{"id": cid, "name": name}
                            for cid, name in cats],
                has_more=True)
        windows = {}
        for cid, rows in (titles_by_cat or {}).items():
            titles = []
            for vid, title in rows:
                t = providers._idj_map_item(
                    IDJ_SRC, {"id": vid, "title": title,
                              "cover": f"https://img.example.com/{vid}.jpg"})
                t.locator["cat_id"] = cid
                titles.append(t)
            windows[cid] = {"titles": titles, "seen": set(),
                            "cat": {"id": cid, "name": dict(cats)[cid],
                                    "page": 2, "done": False},
                            "exhausted": False, "fut": None}
        providers._idj_deep["idj-abc"] = {
            "titles": [], "seen": set(),
            "cats": [{"id": cid, "name": name, "page": 1, "done": False}
                     for cid, name in cats],
            "exhausted": False, "fut": None,
            "built_at": time.monotonic(), "cat_windows": windows}
        sl._cat_guid_cache.update({"ids": None, "map": {}})

    def _enable(self, max_cards=60):
        config_mod.config._cfg["standalone_cat_libs_enabled"] = True
        config_mod.config._cfg["standalone_cat_libs_max"] = max_cards


class GuidTests(_CatLibBase):
    def test_guid_distinct_and_roundtrip(self):
        g = sl.standalone_cat_lib_guid("cms1", "movie")
        self.assertNotEqual(g, sl.standalone_lib_guid("cms1"))
        self.assertNotEqual(g, sl.standalone_cat_lib_guid("cms1", "tv"))
        self.assertEqual(sl.standalone_cat_of(g), ("cms1", "movie"))
        # 父源反查：ACL/播放归属沿用父独立库
        self.assertEqual(sl.standalone_source_of(g), "cms1")
        self.assertIsNone(sl.standalone_cat_of("0" * 32))
        self.assertIsNone(sl.standalone_cat_of(""))

    def test_name(self):
        self.assertEqual(sl.standalone_cat_lib_name(SRC, "movie"),
                         "📡测试站·电影")


class PlanTests(_CatLibBase):
    def test_default_off_empty_plan(self):
        self.assertFalse(sl.standalone_cat_libs_enabled())
        plan, dropped = sl.standalone_cat_plan([SRC])
        self.assertEqual((plan, dropped), ({}, 0))

    def test_candidates_cms_and_script_cache(self):
        self._enable()
        self.assertEqual(sl.standalone_cat_candidates(SRC),
                         ["movie", "tv", "anime"])
        # 脚本源分类缓存为空：不拆卡，保持混合卡
        self.assertEqual(sl.standalone_cat_candidates(IDJ_SRC), [])
        self.assertEqual(sl.standalone_cat_candidates(
            dict(SRC, kind="zhibo")), [])
        # 原生分类表就绪后一分类一候选（idj/drpy 同口径）
        self._seed_idj_cats()
        self.assertEqual(sl.standalone_cat_candidates(IDJ_SRC),
                         ["c1", "c2"])
        providers._drpy_browse["drpy-abc"] = {
            "titles": [], "seen": set(),
            "cats": [{"id": "d1", "name": "电影", "page": 1,
                      "done": False},
                     {"id": "", "name": "全部", "page": 1,
                      "done": False}],
            "built_at": time.monotonic(), "fut": None,
            "fill_fut": None, "exhausted": False}
        drpy_src = {"id": "drpy-abc", "name": "规则", "kind": "drpy",
                    "api": "drpy://abc", "enabled": True,
                    "standalone": True}
        self.assertEqual(sl.standalone_cat_candidates(drpy_src), ["d1"])
        self.assertEqual(
            sl.standalone_cat_lib_name(IDJ_SRC, "c1"), "📡插件·国产剧")

    def test_welfare_cats_gated(self):
        self._enable()
        self.avail.add(("adult", "cms1"))
        adult_src = dict(SRC, adult=True)
        # 福利关：不建福利分类卡
        self.assertNotIn("adult", sl.standalone_cat_candidates(adult_src))
        with patch.object(appmod.catalogmod, "_welfare_on",
                          lambda: True):
            self.assertIn("adult",
                          sl.standalone_cat_candidates(adult_src))
            # 源未标 adult：福利开也不建
            self.assertNotIn("adult",
                             sl.standalone_cat_candidates(SRC))

    def test_cap_drops_whole_source_smaller_still_fits(self):
        self._enable(max_cards=1)
        plan, dropped = sl.standalone_cat_plan([SRC, SRC2])
        # cms1 需 3 张 > 上限 1：整源回退；cms2 需 1 张仍可建
        self.assertEqual(plan, {"cms2": ["movie"]})
        self.assertEqual(dropped, 1)

    def test_max_clamped(self):
        config_mod.config._cfg["standalone_cat_libs_max"] = 99999
        self.assertEqual(sl.standalone_cat_libs_max(), 200)
        config_mod.config._cfg["standalone_cat_libs_max"] = "bad"
        self.assertEqual(sl.standalone_cat_libs_max(), 60)


class CardTests(_CatLibBase):
    def _build(self, viewer=None, sources=None):
        with patch.object(appmod, "standalone_sources_active",
                          lambda: sources if sources is not None
                          else [dict(SRC)]):
            return asyncio.run(mediadb._build_mediadb_virtual_cards(
                None, viewer or dict(ADMIN)))

    def test_cards_replace_mixed_when_enabled(self):
        self._enable()
        built = self._build()
        cards = built["pinned"] + built["rest"]
        guids = [c["guid"] for c in cards]
        self.assertNotIn(sl.standalone_lib_guid("cms1"), guids)
        for cat in ("movie", "tv", "anime"):
            self.assertIn(sl.standalone_cat_lib_guid("cms1", cat), guids)
        titles = {c["guid"]: c["title"] for c in cards}
        self.assertEqual(
            titles[sl.standalone_cat_lib_guid("cms1", "tv")],
            "📡测试站·剧集")

    def test_mixed_card_when_disabled(self):
        built = self._build()
        guids = [c["guid"] for c in built["pinned"] + built["rest"]]
        self.assertIn(sl.standalone_lib_guid("cms1"), guids)
        self.assertNotIn(sl.standalone_cat_lib_guid("cms1", "movie"),
                         guids)

    def test_script_source_keeps_mixed_card(self):
        self._enable()
        # idj 卡会点火 home 预暖：打桩避免真打 sidecar
        async def _warm(*a, **kw):
            return None
        with patch.object(appmod.providers, "idj_home_warm", _warm):
            built = self._build(sources=[dict(IDJ_SRC)])
        guids = [c["guid"] for c in built["pinned"] + built["rest"]]
        self.assertIn(sl.standalone_lib_guid("idj-abc"), guids)

    def test_hidden_parent_hides_cat_cards(self):
        self._enable()
        config_mod.config._cfg["lib_hidden"] = [
            vlibsmod.make_key(vlibsmod.K_STANDALONE, "cms1")]
        built = self._build()
        guids = [c["guid"] for c in built["pinned"] + built["rest"]]
        self.assertNotIn(sl.standalone_cat_lib_guid("cms1", "movie"),
                         guids)


class ConfigSaveTests(_CatLibBase):
    def test_admin_config_allowlist_and_clamp(self):
        import admin_config

        class _Req:
            async def json(self):
                return {"standalone_cat_libs_enabled": True,
                        "standalone_cat_libs_max": 99999}
        resp = asyncio.run(admin_config.ext_set_config(_Req()))
        self.assertEqual(resp["code"], 0)
        self.assertNotIn("standalone_cat_libs_enabled",
                         resp["ignored_keys"])
        self.assertTrue(config_mod.config.read(
            "standalone_cat_libs_enabled"))
        self.assertEqual(config_mod.config.read(
            "standalone_cat_libs_max"), 200)


class DetailSumWindowTests(_CatLibBase):
    def test_mdb_detail_cat_lib(self):
        self._enable()
        guid = sl.standalone_cat_lib_guid("cms1", "movie")
        with patch.object(appmod, "standalone_sources_active",
                          lambda: [dict(SRC)]), \
                patch.object(mediadb, "_viewer_can_open_lib",
                             lambda req, g: True):
            resp = asyncio.run(mediadb.mdb_detail_impl(guid, None))
        import json as _json
        payload = _json.loads(resp.body)
        self.assertEqual(payload["code"], 0)
        self.assertEqual(payload["data"]["name"], "📡测试站·电影")
        self.assertEqual(payload["data"]["category"], "Movie")

    def test_mdb_detail_denied_when_parent_hidden(self):
        guid = sl.standalone_cat_lib_guid("cms1", "movie")

        def _can(req, g):
            return g != sl.standalone_lib_guid("cms1")
        with patch.object(mediadb, "_viewer_can_open_lib", _can):
            resp = asyncio.run(mediadb.mdb_detail_impl(guid, None))
        import json as _json
        self.assertEqual(_json.loads(resp.body)["code"], -6)

    def test_sum_counts_per_cat_and_hides_with_parent(self):
        self._enable()

        async def _forward(request):
            return object()

        async def _payload(upstream):
            return {"code": 0, "data": {"total": 5}}
        patches = [
            patch.object(appmod, "forward_upstream", _forward),
            patch.object(appmod, "_json_from_upstream", _payload),
            patch.object(appmod, "any_virtual_lib_enabled",
                         lambda: True),
            patch.object(appmod, "_all_virtual_lib_guids", lambda: set()),
            patch.object(appmod, "standalone_sources_active",
                         lambda: [dict(SRC)]),
            patch.object(mediadb, "_viewer_can_open_lib",
                         lambda req, g: True),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        import json as _json
        resp = asyncio.run(mediadb.mediadb_sum_impl(None))
        data = _json.loads(resp.body)["data"]
        for cat in ("movie", "tv", "anime"):
            self.assertEqual(
                data[sl.standalone_cat_lib_guid("cms1", cat)], 42)
        self.assertNotIn(sl.standalone_lib_guid("cms1"), data)
        self.assertEqual(data["total"], 5 + 42 * 3)
        # 父库无权：分类计数全去掉，total 同步扣回
        with patch.object(mediadb, "_viewer_can_open_lib",
                          lambda req, g:
                          g != sl.standalone_lib_guid("cms1")):
            resp = asyncio.run(mediadb.mediadb_sum_impl(None))
        data = _json.loads(resp.body)["data"]
        self.assertNotIn(sl.standalone_cat_lib_guid("cms1", "movie"),
                         data)
        self.assertEqual(data["total"], 5)

    def test_cat_window_uses_scoped_catalog_window(self):
        seen = {}

        async def _window(cat, offset, limit, scope="__agg__"):
            seen.update(cat=cat, offset=offset, limit=limit, scope=scope)
            return [{"guid": "t1", "title": "片"}]
        with patch.object(appmod.catalog, "get_window", _window):
            briefs, total = asyncio.run(
                sl.standalone_cat_window(SRC, "tv", 22, 22))
        self.assertEqual(seen, {"cat": "tv", "offset": 22, "limit": 22,
                                "scope": "cms1"})
        self.assertEqual((len(briefs), total), (1, 42))


class ScriptCatTests(_CatLibBase):
    def test_native_guid_roundtrip_acl_and_virtual_set(self):
        self._seed_idj_cats()
        g = sl.standalone_cat_lib_guid("idj-abc", "c1")
        self.assertEqual(sl.standalone_cat_of(g), ("idj-abc", "c1"))
        self.assertEqual(sl.standalone_source_of(g), "idj-abc")
        self.assertIn(("c1", g),
                      sl.standalone_cat_guids("idj-abc", IDJ_SRC))
        # viewer_acl 查表登记分类 guid → 父源（ACL 沿用父库键）
        ctx = viewer_acl._ViewerCtx(None)
        self.assertEqual(ctx._standalone_map()[g], "idj-abc")
        self.assertEqual(
            ctx.vkey_for_guid(g),
            vlibsmod.make_key(vlibsmod.K_STANDALONE, "idj-abc"))
        self.assertIn(g, lib_inject._all_virtual_lib_guids())

    def test_script_cards_replace_mixed_with_cat_posters(self):
        self._enable()
        self._seed_idj_cats(titles_by_cat={"c1": [("v1", "国产剧一")]})

        async def _warm(*a, **kw):
            return None
        with patch.object(appmod, "standalone_sources_active",
                          lambda: [dict(IDJ_SRC)]), \
                patch.object(appmod.providers, "idj_home_warm", _warm):
            built = asyncio.run(mediadb._build_mediadb_virtual_cards(
                None, dict(ADMIN)))
        cards = built["pinned"] + built["rest"]
        guids = [c["guid"] for c in cards]
        self.assertNotIn(sl.standalone_lib_guid("idj-abc"), guids)
        by_guid = {c["guid"]: c for c in cards}
        c1 = by_guid[sl.standalone_cat_lib_guid("idj-abc", "c1")]
        self.assertEqual(c1["title"], "📡插件·国产剧")
        self.assertEqual(c1["category"], "Mix")
        self.assertTrue(c1["posters"])  # 该分类已缓存条目海报
        c2 = by_guid[sl.standalone_cat_lib_guid("idj-abc", "c2")]
        self.assertEqual(c2["posters"], [])  # 不串 c1 海报

    def test_script_cap_drops_whole_source(self):
        self._enable(max_cards=1)
        self._seed_idj_cats()
        plan, dropped = sl.standalone_cat_plan([dict(IDJ_SRC)])
        self.assertEqual((plan, dropped), ({}, 1))

    def test_script_sum_counts_cached_cat_titles(self):
        self._enable()
        self._seed_idj_cats(titles_by_cat={
            "c1": [("v1", "一"), ("v2", "二")], "c2": [("v3", "三")]})

        async def _forward(request):
            return object()

        async def _payload(upstream):
            return {"code": 0, "data": {"total": 5}}

        async def _warm(*a, **kw):
            return None
        patches = [
            patch.object(appmod, "forward_upstream", _forward),
            patch.object(appmod, "_json_from_upstream", _payload),
            patch.object(appmod, "any_virtual_lib_enabled",
                         lambda: True),
            patch.object(appmod, "standalone_sources_active",
                         lambda: [dict(IDJ_SRC)]),
            patch.object(appmod.providers, "idj_home_warm", _warm),
            patch.object(mediadb, "_viewer_can_open_lib",
                         lambda req, g: True),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        import json as _json
        resp = asyncio.run(mediadb.mediadb_sum_impl(None))
        data = _json.loads(resp.body)["data"]
        self.assertEqual(
            data[sl.standalone_cat_lib_guid("idj-abc", "c1")], 2)
        self.assertEqual(
            data[sl.standalone_cat_lib_guid("idj-abc", "c2")], 1)
        self.assertNotIn(sl.standalone_lib_guid("idj-abc"), data)
        self.assertEqual(data["total"], 5 + 3)

    def test_script_cat_window_and_cached_degrade(self):
        self._seed_idj_cats(titles_by_cat={"c1": [("v1", "一")]})
        seen = {}

        async def _win(src, cat, offset, limit, wait=6.0):
            seen.update(cat=cat, offset=offset, limit=limit, wait=wait)
            t = providers._idj_map_item(
                IDJ_SRC, {"id": "v9", "title": "窗内剧"})
            return [t], 99
        with patch.object(appmod.providers, "standalone_window_cat",
                          _win), \
                patch.object(appmod.store, "remember_merged",
                             side_effect=lambda briefs: briefs):
            briefs, total = asyncio.run(
                sl.standalone_cat_window(IDJ_SRC, "c1", 0, 22, wait=3))
            self.assertEqual(seen, {"cat": "c1", "offset": 0,
                                    "limit": 22, "wait": 3})
            self.assertEqual((briefs[0]["title"], total), ("窗内剧", 99))
            # 超时降级走已缓存分类窗，不打 sidecar
            briefs, total = sl.standalone_cat_cached(
                IDJ_SRC, "c1", 0, 22)
            self.assertEqual(briefs[0]["title"], "一")
            self.assertGreaterEqual(total, 44)


class ItemRouteCatTests(_CatLibBase):
    def _asgi(self, method, path, json_body=None):
        async def go():
            async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=appmod.app),
                    base_url="http://fnmedia.test") as client:
                if method == "POST":
                    return await client.post(
                        path, json=json_body,
                        headers={"User-Agent": "Mozilla/5.0"})
                return await client.get(
                    path, headers={"User-Agent": "Mozilla/5.0"})
        return asyncio.run(go())

    def test_item_list_cat_branch_rows(self):
        self._enable()
        guid = sl.standalone_cat_lib_guid("cms1", "movie")
        brief = appmod.inj.brief_of(providers._idj_map_item(
            SRC, {"id": "v1", "title": "分类电影",
                  "cover": "https://img.example.com/v1.jpg"}))

        async def _window(src, cat, offset, limit, wait=6.0):
            self.assertEqual((src["id"], cat, offset, limit),
                             ("cms1", "movie", 0, 22))
            return [brief], 42
        with patch.object(appmod, "_viewer_can_open_lib",
                          lambda req, g: True), \
                patch.object(appmod, "standalone_sources_active",
                             lambda: [dict(SRC)]), \
                patch.object(sl, "standalone_cat_window", _window):
            resp = self._asgi("POST", "/v/api/v1/item/list",
                              {"ancestor_guid": guid, "page": 1,
                               "page_size": 22})
        data = resp.json()["data"]
        self.assertEqual(data["mdb_name"], "📡测试站·电影")
        self.assertEqual(data["mdb_category"], "Movie")
        self.assertEqual(data["total"], 42)
        row = data["list"][0]
        self.assertIn("分类电影", row["title"])
        self.assertEqual(row["ancestor_guid"], guid)
        self.assertEqual(row["ancestor_name"], "📡测试站·电影")
        self.assertEqual(row["type"], "Directory")
        self.assertEqual(row["video_guid"], "")

    def test_item_list_cat_denied_parent_forwards(self):
        guid = sl.standalone_cat_lib_guid("cms1", "movie")
        parent = sl.standalone_lib_guid("cms1")
        forwarded = []

        async def _forward(request):
            from fastapi.responses import JSONResponse
            forwarded.append(True)
            return JSONResponse({"code": -6, "msg": "此媒体库不存在",
                                 "data": None})
        with patch.object(appmod, "_viewer_can_open_lib",
                          lambda req, g: g != parent), \
                patch.object(appmod, "standalone_sources_active",
                             lambda: [dict(SRC)]), \
                patch.object(appmod, "forward_upstream", _forward):
            resp = self._asgi("POST", "/v/api/v1/item/list",
                              {"ancestor_guid": guid, "page": 1,
                               "page_size": 22})
        self.assertEqual(forwarded, [True])
        self.assertEqual(resp.json()["code"], -6)

    def test_item_list_cat_timeout_degrades_cached_dense(self):
        guid = sl.standalone_cat_lib_guid("cms1", "movie")
        brief = appmod.inj.brief_of(providers._idj_map_item(
            SRC, {"id": "v1", "title": "缓存电影"}))

        async def _slow(src, cat, offset, limit, wait=6.0):
            await asyncio.sleep(10)
            return [], 0
        with patch.object(appmod, "_viewer_can_open_lib",
                          lambda req, g: True), \
                patch.object(appmod, "standalone_sources_active",
                             lambda: [dict(SRC)]), \
                patch.object(appmod, "_CATALOG_WINDOW_WAIT", 0.05), \
                patch.object(sl, "standalone_cat_window", _slow), \
                patch.object(appmod.catalog, "cached_dense",
                             lambda cat, limit=40, scope="__agg__":
                             [brief]):
            resp = self._asgi("POST", "/v/api/v1/item/list",
                              {"ancestor_guid": guid, "page": 1,
                               "page_size": 22})
        data = resp.json()["data"]
        self.assertEqual(data["total"], 42)
        self.assertIn("缓存电影", data["list"][0]["title"])

    def test_item_detail_cat_root_name_and_total(self):
        guid = sl.standalone_cat_lib_guid("cms1", "tv")
        with patch.object(appmod, "_viewer_can_open_lib",
                          lambda req, g: True), \
                patch.object(appmod, "standalone_sources_active",
                             lambda: [dict(SRC)]):
            resp = self._asgi("GET", f"/v/api/v1/item/{guid}")
        data = resp.json()["data"]
        self.assertEqual(data["title"], "📡测试站·剧集")
        self.assertEqual(data["number_of_episodes"], 42)
        self.assertEqual(data["type"], "MediaDB")

    def test_item_detail_script_cat_root(self):
        self._seed_idj_cats(titles_by_cat={
            "c1": [("v1", "一"), ("v2", "二")]})
        guid = sl.standalone_cat_lib_guid("idj-abc", "c1")
        with patch.object(appmod, "_viewer_can_open_lib",
                          lambda req, g: True), \
                patch.object(appmod, "standalone_sources_active",
                             lambda: [dict(IDJ_SRC)]):
            resp = self._asgi("GET", f"/v/api/v1/item/{guid}")
        data = resp.json()["data"]
        self.assertEqual(data["title"], "📡插件·国产剧")
        self.assertEqual(data["number_of_episodes"], 2)


class SmallItemsTests(_CatLibBase):
    def test_origin_status_script_url_is_manual(self):
        import idj as idjmod
        out = idjmod._origin_status(
            {"kind": "script_url", "url": "https://x.example.com/a.js"},
            "idj", {})
        self.assertEqual(out["update_state"], "manual")
        self.assertEqual(out["source_kind"], "script_url")

    def test_config_export_restore_keys_include_cat_libs(self):
        import config_export
        self.assertIn("standalone_cat_libs_enabled",
                      config_export.RESTORE_KEYS)
        self.assertIn("standalone_cat_libs_max",
                      config_export.RESTORE_KEYS)


if __name__ == "__main__":
    unittest.main()
