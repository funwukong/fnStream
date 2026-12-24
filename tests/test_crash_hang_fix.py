"""修 bug「打开影视卡死崩溃」：预热双路重叠/建库预热无界/
健康探测占满sidecar/SWR失败无冷却/内存口径同步读proc。"""
from __future__ import annotations

import asyncio
import sys
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as appmod
import catalog as catalogmod
import catalog_dense as densemod
import memguard


class PrewarmGateTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        appmod._prewarm_release()

    def tearDown(self):
        appmod._prewarm_release()

    async def test_prewarm_catalog_skips_when_gate_held(self):
        # 启动预热占门时，hot_worker 的分类预热整轮跳过不叠加
        self.assertTrue(appmod._prewarm_try_acquire())
        with patch.object(appmod.catalog, "get_window",
                          side_effect=AssertionError("must not warm")):
            await appmod._prewarm_catalog(budget=1)
        appmod._prewarm_release()
        self.assertTrue(appmod._prewarm_try_acquire())

    async def test_startup_prewarm_releases_gate(self):
        with patch("asyncio.sleep", new=AsyncMock()), \
                patch.object(appmod.config, "read", return_value=True), \
                patch.object(appmod.catalog, "routes_stale",
                             return_value=False), \
                patch.object(appmod.catalog, "available",
                             return_value=False), \
                patch.object(appmod, "standalone_sources_active",
                             return_value=[]):
            await appmod.startup_prewarm_hot()
        self.assertFalse(appmod._PREWARM_ACTIVE)


class WarmStandaloneLimitTests(unittest.IsolatedAsyncioTestCase):
    async def test_warm_standalone_page_concurrency_capped(self):
        cat = catalogmod.Catalog.__new__(catalogmod.Catalog)
        cat._standalone_warm_sem = None
        cat._standalone_warm_sem_loop = None
        cat._source_by_id = lambda scope: {"id": scope}
        cat.available = lambda c, scope: True
        inflight = 0
        peak = 0

        async def fake_page(c, page, scope):
            nonlocal inflight, peak
            inflight += 1
            peak = max(peak, inflight)
            await asyncio.sleep(0.01)
            inflight -= 1
            return []

        cat.get_page = fake_page
        with patch.object(catalogmod, "_welfare_on", return_value=False):
            await cat.warm_standalone("src1")
        self.assertLessEqual(peak, 4)
        self.assertGreater(peak, 1)


class SwrCooldownTests(unittest.IsolatedAsyncioTestCase):
    async def test_swr_refresh_failure_cooldown(self):
        key = ("known", "u1", False)
        appmod._MEDIADB_REFRESHING.discard(key)
        appmod._MEDIADB_REFRESH_FAIL.pop(key, None)
        with patch.object(appmod, "_build_mediadb_virtual_cards",
                          new=AsyncMock(side_effect=ValueError("boom"))):
            self.assertTrue(
                appmod._schedule_mediadb_refresh(object(), {}, key))
            await asyncio.sleep(0.05)
            # 失败后冷却期内不再起刷新
            self.assertFalse(
                appmod._schedule_mediadb_refresh(object(), {}, key))
        appmod._MEDIADB_REFRESH_FAIL.pop(key, None)


class MemguardCacheTests(unittest.TestCase):
    def test_limit_mb_cached(self):
        memguard._LIMIT_CACHE = (0.0, 0)
        with patch.object(memguard, "_meminfo_mb",
                          return_value=8192) as mi, \
                patch.object(memguard, "_cgroup_mb", return_value=0):
            self.assertEqual(memguard.limit_mb(), 8192)
            self.assertEqual(memguard.limit_mb(), 8192)
            self.assertEqual(mi.call_count, 1)
        memguard._LIMIT_CACHE = (0.0, 0)


if __name__ == "__main__":
    unittest.main()
