"""mediadb/list 性能优化回归：库卡海报并行+统一预算、虚拟库短缓存
（按账号 scope 分键、配置变更失效、不缓存错误、官方透传不进缓存）、
榜单冷缓存后台刷新不在请求路径等待。

配置用内存替身（不落盘），上游用 MockTransport，身份可切换。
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
import mediadb_list as mediadbmod
import fnusers as fnusersmod
import vlibs as vlibsmod

ADMIN = {"known": True, "guid": "admin-guid", "name": "admin",
         "is_admin": True}
KID = {"known": True, "guid": "kid-guid", "name": "kid",
       "is_admin": False}
UNKNOWN = {"known": False, "guid": "", "name": "", "is_admin": False}


class _FakeChartCache:
    def __init__(self, items=None, refresh_sleep=0.0):
        self._items = items if items is not None else [{"cover": "http://x/1.jpg"}]
        self._refreshing = False
        self.refresh_calls = 0
        self.refresh_sleep = refresh_sleep

    def items(self, cat):
        return list(self._items)

    async def refresh(self, force=False):
        self.refresh_calls += 1
        self._refreshing = True
        try:
            await asyncio.sleep(self.refresh_sleep)
            return {}
        finally:
            self._refreshing = False


class _MediadbListPerfTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._orig_cfg = copy.deepcopy(config_mod.config._cfg)
        self._orig_save = config_mod.config.save
        config_mod.config._cfg = copy.deepcopy(config_mod.DEFAULTS)

        def _fake_save(patch_):
            cfg = config_mod.config.get()
            for k, v in patch_.items():
                if k in cfg:
                    cfg[k] = v
            config_mod.config._cfg = cfg

        config_mod.config.save = _fake_save
        fnusersmod._cache.clear()
        appmod._invalidate_mediadb_list_cache()
        appmod._chart_kick_last = float('-inf')
        mediadbmod._chart_kick_last = float('-inf')
        self.viewer = dict(ADMIN)
        self.official_data = [{"guid": "local-db", "title": "本地库"}]
        self.chart_cache = _FakeChartCache()

        def official(request):
            return httpx.Response(
                200, json={"code": 0, "data": copy.deepcopy(self.official_data)})

        self.upstream = httpx.AsyncClient(
            transport=httpx.MockTransport(official))
        self.addAsyncCleanup(self.upstream.aclose)
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=appmod.app),
            base_url="https://media.example.com")
        self.addAsyncCleanup(self.client.aclose)
        for name, value in (
            ("up_client", lambda request: self.upstream),
            ("charts_enabled", lambda: True),
            ("catalog_enabled", lambda: False),
            ("standalone_sources_active", lambda: []),
            ("chart_cache", self.chart_cache),
            ("_xlib_active_cats", lambda: []),
        ):
            item = patch.object(appmod, name, value)
            item.start()
            self.addCleanup(item.stop)
        item = patch.object(appmod.fnusersmod, "resolve",
                            lambda request: dict(self.viewer))
        item.start()
        self.addCleanup(item.stop)
        item = patch.object(appmod.hgdjmod, "kick_refresh", lambda: None)
        item.start()
        self.addCleanup(item.stop)

    async def asyncTearDown(self):
        appmod._invalidate_mediadb_list_cache()
        appmod._chart_kick_last = float('-inf')
        mediadbmod._chart_kick_last = float('-inf')
        config_mod.config._cfg = self._orig_cfg
        config_mod.config.save = self._orig_save
        fnusersmod._cache.clear()

    async def _list_guids(self):
        r = await self.client.get("/v/api/v1/mediadb/list")
        self.assertEqual(r.status_code, 200)
        payload = r.json()
        self.assertEqual(payload["code"], 0)
        return payload, [row["guid"] for row in payload["data"]]

    # ---------- 榜单冷缓存：不阻塞 + 后台刷新 ----------

    async def test_chart_cold_cache_does_not_block_and_kicks_background(self):
        # 刷新要 2 秒：旧实现请求路径有界等 5s 会被拖住约 2 秒。
        self.chart_cache = _FakeChartCache(items=[], refresh_sleep=2.0)
        with patch.object(appmod, "chart_cache", self.chart_cache):
            started = time.monotonic()
            _payload, guids = await self._list_guids()
            elapsed = time.monotonic() - started
            self.assertLess(elapsed, 0.8)
            # 空海报卡先出，榜单四库都在
            self.assertTrue(set(appmod.CHART_LIB_GUIDS.values()) <= set(guids))
            # 后台刷新已触发且登记在后台任务表
            for _ in range(200):
                if self.chart_cache.refresh_calls == 1:
                    break
                await asyncio.sleep(0.01)
            self.assertEqual(self.chart_cache.refresh_calls, 1)
            names = {t.get_name() for t in appmod._BACKGROUND_TASKS}
            self.assertIn("charts-refresh:mediadb", names)
            # 短缓存期内第二次请求不重复触发刷新
            await self._list_guids()
            self.assertEqual(self.chart_cache.refresh_calls, 1)
            for task in list(appmod._BACKGROUND_TASKS):
                if task.get_name() == "charts-refresh:mediadb":
                    task.cancel()
            await asyncio.sleep(0.05)

    # ---------- 短缓存：分键 / 官方不缓存 / 失效 ----------

    async def test_short_cache_per_account_scope_and_official_fresh(self):
        builds = []
        real_build = appmod._build_mediadb_virtual_cards

        async def counting_build(request, viewer):
            builds.append(viewer.get("guid"))
            return await real_build(request, viewer)

        # 子账号只允许电影榜
        vlibsmod.set_account_acl("kid-guid", ["chart:movie"])
        with patch.object(appmod, "_build_mediadb_virtual_cards",
                          counting_build):
            _p, guids = await self._list_guids()
            self.assertIn(appmod.CHART_LIB_GUIDS["movie"], guids)
            self.assertIn(appmod.CHART_LIB_GUIDS["tv"], guids)
            # 官方本地库改名后第二次请求立刻看到新名（官方不进缓存），
            # 虚拟库走短缓存不重建。
            self.official_data = [{"guid": "local-db", "title": "改名库"}]
            payload, guids = await self._list_guids()
            titles = {row["guid"]: row.get("title") for row in payload["data"]}
            self.assertEqual(titles["local-db"], "改名库")
            self.assertEqual(builds, ["admin-guid"])
            # 切子账号：独立缓存键，只看到被授权的电影榜，不串号
            self.viewer = dict(KID)
            _p, guids = await self._list_guids()
            self.assertIn(appmod.CHART_LIB_GUIDS["movie"], guids)
            self.assertNotIn(appmod.CHART_LIB_GUIDS["tv"], guids)
            # 切回管理员：命中管理员自己的缓存，不重建、仍全可见
            self.viewer = dict(ADMIN)
            _p, guids = await self._list_guids()
            self.assertIn(appmod.CHART_LIB_GUIDS["tv"], guids)
            self.assertEqual(builds, ["admin-guid", "kid-guid"])
            # 未知身份 + 默认不可见：虚拟库全隐藏，与管理员缓存不串
            config_mod.config.save({"acl_default_visible": False})
            self.viewer = dict(UNKNOWN)
            _p, guids = await self._list_guids()
            self.assertEqual(guids, ["local-db"])

    async def test_config_change_invalidates_short_cache(self):
        _p, guids = await self._list_guids()
        self.assertIn(appmod.CHART_LIB_GUIDS["movie"], guids)
        # 管理台隐藏电影榜（config 写操作）：TTL 内也必须立即生效
        vlibsmod.set_hidden("chart:movie", True)
        _p, guids = await self._list_guids()
        self.assertNotIn(appmod.CHART_LIB_GUIDS["movie"], guids)
        self.assertIn(appmod.CHART_LIB_GUIDS["tv"], guids)
        vlibsmod.set_hidden("chart:movie", False)
        _p, guids = await self._list_guids()
        self.assertIn(appmod.CHART_LIB_GUIDS["movie"], guids)

    def test_cache_key_scope_and_revision(self):
        admin_key = appmod._mediadb_list_cache_key(ADMIN)
        kid_key = appmod._mediadb_list_cache_key(KID)
        unknown_key = appmod._mediadb_list_cache_key(UNKNOWN)
        unknown2_key = appmod._mediadb_list_cache_key(
            {"known": False, "guid": "someone", "is_admin": True})
        self.assertNotEqual(admin_key, kid_key)
        self.assertNotEqual(admin_key, unknown_key)
        # 未知身份统一一档（只看默认开关，共享不串号）
        self.assertEqual(unknown_key, unknown2_key)
        # 配置代际变化 → 键变化（管理台写操作经 save 自增 revision）
        config_mod.config._rev += 1
        try:
            self.assertNotEqual(admin_key,
                                appmod._mediadb_list_cache_key(ADMIN))
        finally:
            config_mod.config._rev -= 1

    async def test_short_cache_ttl_expiry_and_deepcopy_isolation(self):
        key = ("test",)
        value = {"pinned": [], "rest": [{"guid": "g1", "posters": ["a"]}],
                 "placement": "front", "anchor": "", "inserted": 1}
        with patch.object(appmod, "_MEDIADB_LIST_CACHE_TTL_S", 0.05):
            appmod._mediadb_list_cache_put(key, value)
            hit = appmod._mediadb_list_cache_get(key)
            self.assertEqual(hit["rest"][0]["guid"], "g1")
            hit["rest"][0]["posters"].append("mutated")
            again = appmod._mediadb_list_cache_get(key)
            self.assertEqual(again["rest"][0]["posters"], ["a"])
            await asyncio.sleep(0.06)
            self.assertIsNone(appmod._mediadb_list_cache_get(key))

    async def test_error_response_not_cached(self):
        calls = []
        built = {"pinned": [], "placement": "front", "anchor": "",
                 "inserted": 1,
                 "rest": [{"guid": appmod.CHART_LIB_GUIDS["movie"],
                           "title": "电影榜", "poster": "", "posters": [],
                           "category": "Movie", "view_type": 0,
                           "poster_type": 0, "refresh_disabled": True,
                           "sort_num": 10_000_000}]}

        async def flaky_build(request, viewer):
            calls.append(1)
            if len(calls) == 1:
                raise RuntimeError("boom")
            return copy.deepcopy(built)

        with patch.object(appmod, "_build_mediadb_virtual_cards",
                          flaky_build):
            # 第一次构造失败：回退官方透传（只有本地库），且不入缓存
            _p, guids = await self._list_guids()
            self.assertEqual(guids, ["local-db"])
            # 第二次重试构造成功，虚拟库出现
            _p, guids = await self._list_guids()
            self.assertIn(appmod.CHART_LIB_GUIDS["movie"], guids)
            self.assertEqual(len(calls), 2)
            # 第三次命中短缓存，不再构造
            _p, guids = await self._list_guids()
            self.assertIn(appmod.CHART_LIB_GUIDS["movie"], guids)
            self.assertEqual(len(calls), 2)

    # ---------- 并行海报 + 统一预算 ----------

    async def test_catalog_cards_fetch_posters_in_parallel(self):
        cats = [c for c, _t, _m in appmod.catalogmod.CATALOG_CATEGORIES[:4]]
        deadlines = []

        async def fake_posters(cat, *, scope=None, limit=8, deadline=None):
            deadlines.append(deadline)
            await asyncio.sleep(0.3)
            return [f"/online/{cat}.jpg"]

        with patch.object(appmod, "charts_enabled", lambda: False), \
                patch.object(appmod, "catalog_enabled", lambda: True), \
                patch.object(appmod.catalog, "available",
                             lambda cat, scope=None: cat in cats), \
                patch.object(appmod, "_catalog_card_posters", fake_posters):
            started = time.monotonic()
            _p, guids = await self._list_guids()
            elapsed = time.monotonic() - started
        # 4 类各 0.3s：串行 1.2s，并行应在预算内完成
        self.assertLess(elapsed, 0.7)
        for cat in cats:
            self.assertIn(appmod.CATALOG_LIB_GUIDS[cat], guids)
        # 统一 deadline：所有任务拿到同一个预算点
        self.assertEqual(len(deadlines), 4)
        self.assertEqual(len(set(deadlines)), 1)

    async def test_poster_jobs_parallel_within_budget(self):
        async def job(i):
            await asyncio.sleep(0.2)
            return [f"/online/{i}.jpg"]

        cards = [{"guid": f"g{i}", "poster": "", "posters": []}
                 for i in range(20)]
        jobs = [(card, job(i), f"test-poster:{i}")
                for i, card in enumerate(cards)]
        started = time.monotonic()
        await appmod._run_card_poster_jobs(
            jobs, time.monotonic() + appmod._MEDIADB_CARD_BUDGET_S)
        elapsed = time.monotonic() - started
        # 20 个 0.2s 任务串行要 4s，并行应在 800ms 预算内全填好
        self.assertLess(elapsed, 0.6)
        self.assertEqual([c["poster"] for c in cards],
                         [f"/online/{i}.jpg" for i in range(20)])

    async def test_poster_job_over_budget_empty_card_background_fill(self):
        async def slow_job():
            await asyncio.sleep(0.5)
            return ["/online/slow.jpg"]

        card = {"guid": "slow", "poster": "", "posters": []}
        started = time.monotonic()
        tasks = await appmod._run_card_poster_jobs(
            [(card, slow_job(), "test-poster:slow")],
            time.monotonic() + 0.1)
        elapsed = time.monotonic() - started
        # 超预算先出空海报卡，不等慢任务
        self.assertLess(elapsed, 0.35)
        self.assertEqual(card["poster"], "")
        self.assertEqual(card["posters"], [])
        # 任务转后台并登记，继续跑完补缓存
        self.assertIn(tasks[0], appmod._BACKGROUND_TASKS)
        self.assertEqual(await tasks[0], ["/online/slow.jpg"])

    async def test_standalone_posters_pass_deadline_and_early_stop(self):
        seen_deadlines = []

        async def fake_posters(cat, *, scope=None, limit=8, deadline=None):
            seen_deadlines.append(deadline)
            return [f"/online/{scope}-{cat}-{i}.jpg" for i in range(8)]

        deadline = time.monotonic() + 5
        with patch.object(appmod.catalog, "available",
                          lambda cat, scope=None: True), \
                patch.object(appmod, "_catalog_card_posters", fake_posters):
            ps = await appmod._standalone_card_posters(
                {"id": "src1", "name": "源1"}, deadline)
        # 第一类凑满 8 张即停；且每类都带统一 deadline（原先漏传）
        self.assertEqual(len(ps), 8)
        self.assertEqual(seen_deadlines, [deadline])


if __name__ == "__main__":
    unittest.main()


class _MediadbConcurrentOpenTests(_MediadbListPerfTests):
    async def test_two_clients_cold_cache_build_once(self):
        """Issue #31：两个飞牛影视同时打开（冷缓存同账号），
        虚拟库卡只构造一次，两端都拿到完整列表。"""
        builds = []
        real_build = appmod._build_mediadb_virtual_cards

        async def slow_build(request, viewer):
            builds.append(viewer.get("guid"))
            await asyncio.sleep(0.3)
            return await real_build(request, viewer)

        with patch.object(appmod, "_build_mediadb_virtual_cards",
                          slow_build):
            results = await asyncio.gather(
                self._list_guids(), self._list_guids())
        self.assertEqual(builds, ["admin-guid"])
        for _payload, guids in results:
            self.assertIn(appmod.CHART_LIB_GUIDS["movie"], guids)
            self.assertIn("local-db", guids)
