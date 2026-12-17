"""插件独立库深翻：home 几十条 -> category 逐页累积数百。"""
import asyncio
import sys
import time
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "proxy"))

import providers  # noqa: E402


def _t(i):
    return providers._idj_map_item(
        {"id": "idj-x", "name": "x"}, {"id": f"v{i}", "title": f"剧{i}"})


class DeepTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        providers._idj_home_cache.clear()
        providers._idj_deep.clear()
        self.src = {"id": "idj-x", "name": "x", "kind": "idj"}
        providers._idj_home_cache["idj-x"] = providers._IdjHomeCacheEntry(
            [_t(i) for i in range(24)], time.monotonic(), fut=None,
            categories=[{"id": "c1", "name": "全部"}], has_more=True)

    async def test_window_deep_fills_beyond_home(self):
        calls = []

        def fake_category(source, cid, page, filters=None, timeout=None):
            calls.append((cid, page))
            base = (page - 1) * 24
            return {"items": [{"id": f"v{base + i}", "title": f"剧{base + i}"}
                              for i in range(24)],
                    "hasMore": page < 5}

        with patch("idj.category", fake_category):
            rows, total = await providers.idj_standalone_window(
                self.src, 44, 22, wait=2)
            self.assertEqual(len(rows), 22)
            self.assertGreater(total, 66)
            self.assertGreaterEqual(providers.idj_home_cached_count(self.src), 72)
            # 继续深翻到 exhausted，total 精确
            rows2, total2 = await providers.idj_standalone_window(
                self.src, 100, 22, wait=2)
            self.assertEqual(total2, 120)
            self.assertEqual(len(rows2), 20)
        self.assertTrue(calls)

    async def test_repeat_page_exhausts_not_loop(self):
        def fake_category(source, cid, page, filters=None, timeout=None):
            return {"items": [{"id": f"v{i}", "title": f"剧{i}"}
                              for i in range(24)], "hasMore": True}

        with patch("idj.category", fake_category):
            rows, total = await providers.idj_standalone_window(
                self.src, 22, 22, wait=2)
            self.assertEqual(total, 24)  # 整页无新增 -> exhausted 精确
            self.assertEqual(len(rows), 2)


if __name__ == "__main__":
    unittest.main()


class PrewarmForegroundTests(unittest.IsolatedAsyncioTestCase):
    """预热后打开目录慢：预热上限/不重复点火/当前页直读/前台让路。"""

    def setUp(self):
        providers._idj_home_cache.clear()
        providers._idj_deep.clear()
        providers._idj_deep_warm_queued.clear()
        providers._idj_foreground_until = 0.0
        self.src = {"id": "idj-x", "name": "x", "kind": "idj"}
        # home 已过期但深翻已累积 96 条（预热完成态）
        providers._idj_home_cache["idj-x"] = providers._IdjHomeCacheEntry(
            [_t(i) for i in range(24)],
            time.monotonic() - providers._IDJ_HOME_CACHE_TTL - 1,
            fut=None, categories=[{"id": "c1", "name": "全部"}],
            has_more=True)
        titles = [_t(i) for i in range(96)]
        providers._idj_deep["idj-x"] = {
            "titles": titles,
            "seen": {providers._idj_title_key(t) for t in titles},
            "cats": [{"id": "c1", "page": 5, "done": False}],
            "exhausted": False, "fut": None, "built_at": time.monotonic()}

    def test_prewarm_target_capped(self):
        self.assertLessEqual(providers.IDJ_PREWARM_DEEP_TARGET, 96)

    async def test_open_first_page_reads_accumulated_no_fetch(self):
        calls = []

        def fake_home(source, timeout=None):
            calls.append("home")
            raise AssertionError("不应重拉 home")

        def fake_category(source, cid, page, filters=None, timeout=None):
            calls.append("category")
            raise AssertionError("不应深翻")

        t0 = time.monotonic()
        with patch("idj.home", fake_home), patch("idj.category", fake_category):
            rows, total = await providers.idj_standalone_window(
                self.src, 0, 72, wait=6)
        elapsed = time.monotonic() - t0
        self.assertEqual(len(rows), 72)
        self.assertGreater(total, 96)
        self.assertEqual(calls, [])
        self.assertLess(elapsed, 0.5)  # 当前页直读，毫秒级

    async def test_warm_fresh_home_no_refetch_no_deep(self):
        providers._idj_home_cache["idj-x"].built_at = time.monotonic()
        with patch.object(providers, "_idj_home_start",
                          side_effect=AssertionError("不应点火")):
            await providers.idj_home_warm(
                self.src, deep_target=providers.IDJ_PREWARM_DEEP_TARGET)
        self.assertEqual(providers._idj_deep_warm_queued, set())

    async def test_background_fill_pauses_for_foreground(self):
        providers._idj_deep["idj-x"]["titles"] = [_t(i) for i in range(24)]
        providers._idj_deep["idj-x"]["seen"] = {
            providers._idj_title_key(t)
            for t in providers._idj_deep["idj-x"]["titles"]}
        providers._idj_foreground_until = time.monotonic() + 0.6
        calls = []

        def fake_category(source, cid, page, filters=None, timeout=None):
            calls.append(time.monotonic())
            base = (page - 1) * 24
            return {"items": [{"id": f"v{base + i}", "title": f"剧{base + i}"}
                              for i in range(24)], "hasMore": False}

        t0 = time.monotonic()
        with patch("idj.category", fake_category):
            await providers._idj_deep_fill(self.src, 48, background=True)
        self.assertTrue(calls)
        self.assertGreaterEqual(calls[0] - t0, 0.55)  # 前台窗口内未打 sidecar


class FirstPageCapTests(unittest.IsolatedAsyncioTestCase):
    """修bug「idj/guoapp独立库深翻过载」：首页<=220、翻页才刷。"""

    def setUp(self):
        providers._idj_home_cache.clear()
        providers._idj_deep.clear()
        providers._idj_deep_warm_queued.clear()
        providers._idj_foreground_until = 0.0
        self.src = {"id": "idj-x", "name": "x", "kind": "idj"}
        providers._idj_home_cache["idj-x"] = providers._IdjHomeCacheEntry(
            [_t(i) for i in range(24)], time.monotonic(), fut=None,
            categories=[{"id": "c1", "name": "全部"}], has_more=True)
        self.calls = []

    async def asyncTearDown(self):
        if providers._idj_deep_prefetch_tasks:
            await asyncio.gather(
                *list(providers._idj_deep_prefetch_tasks),
                return_exceptions=True)

    def _fake(self, pages=40, overlap=0):
        def fake_category(source, cid, page, filters=None, timeout=None):
            self.calls.append(page)
            step = 24 - overlap
            base = (page - 1) * step
            return {"items": [{"id": f"v{base + i}",
                               "title": f"剧{base + i}"}
                              for i in range(24)],
                    "hasMore": page < pages}
        return fake_category

    async def test_homepage_limit100_materializes_only_need(self):
        with patch("idj.category", self._fake()):
            rows, total = await providers.idj_standalone_window(
                self.src, 0, 100, wait=2)
        self.assertEqual(len(rows), 100)
        self.assertLessEqual(total, 220)
        st = providers._idj_deep["idj-x"]
        # 首页只填本页需求 100（不再 need+limit=200），整页超额进
        # pending，物化严格 <=100<=220
        self.assertEqual(len(st["titles"]), 100)
        self.assertLessEqual(
            len(st["titles"]) + len(st.get("pending") or []), 220)
        self.assertEqual([t.vod_id for t in rows],
                         [f"v{i}" for i in range(100)])

    async def test_homepage_huge_limit_capped_220(self):
        with patch("idj.category", self._fake()):
            rows, total = await providers.idj_standalone_window(
                self.src, 0, 500, wait=2)
        self.assertEqual(len(rows), 220)
        self.assertEqual(total, 220)
        self.assertEqual(len(providers._idj_deep["idj-x"]["titles"]), 220)

    async def test_sequential_paging_no_dup_no_gap_total_monotonic(self):
        seen_ids, totals = [], []
        with patch("idj.category", self._fake(pages=5)):
            for offset in range(0, 132, 22):
                rows, total = await providers.idj_standalone_window(
                    self.src, offset, 22, wait=2)
                if providers._idj_deep_prefetch_tasks:
                    await asyncio.gather(
                        *list(providers._idj_deep_prefetch_tasks),
                        return_exceptions=True)
                seen_ids += [t.vod_id for t in rows]
                totals.append(total)
                if offset == 0:
                    self.assertLessEqual(total, 220)
                    self.assertEqual(self.calls, [])  # 首页够页不深翻
        self.assertEqual(seen_ids, [f"v{i}" for i in range(120)])
        self.assertEqual(totals, sorted(totals))  # total 不回退
        self.assertEqual(totals[-1], 120)  # 翻完精确
        self.assertTrue(providers._idj_deep["idj-x"]["exhausted"])

    async def test_jump_page_increment_capped_220(self):
        with patch("idj.category", self._fake()):
            rows, total = await providers.idj_standalone_window(
                self.src, 1000, 22, wait=2)
            _st = providers._idj_deep["idj-x"]
            have1 = len(_st["titles"]) + len(_st.get("pending") or [])
            rows2, total2 = await providers.idj_standalone_window(
                self.src, 1000, 22, wait=2)
            _st = providers._idj_deep["idj-x"]
            have2 = len(_st["titles"]) + len(_st.get("pending") or [])
        self.assertEqual(rows, [])  # 跳页不一次深翻到 1022
        # 深翻目标增量 <=220；整页 pending 使已知数最多多一页(23)
        self.assertLessEqual(have1 - 24, 220 + 23)
        self.assertLessEqual(have2 - have1, 220 + 23)
        self.assertGreater(total, 1000)  # 地平线估算，客户端可重试续翻
        self.assertGreaterEqual(total2, total)

    async def test_empty_page_and_has_more_false_stop(self):
        def fake_empty(source, cid, page, filters=None, timeout=None):
            self.calls.append(page)
            if page == 1:
                return {"items": [{"id": f"v{i}", "title": f"剧{i}"}
                                  for i in range(24)], "hasMore": True}
            return {"items": [], "hasMore": True}

        with patch("idj.category", fake_empty):
            rows, total = await providers.idj_standalone_window(
                self.src, 22, 22, wait=2)
        self.assertEqual((len(rows), total), (2, 24))  # 空页停、精确
        self.assertEqual(self.calls, [1, 2])

    async def test_overlap_pages_dedup_no_gap(self):
        seen_ids = []
        with patch("idj.category", self._fake(pages=6, overlap=12)):
            for offset in range(0, 88, 22):
                rows, total = await providers.idj_standalone_window(
                    self.src, offset, 22, wait=2)
                if providers._idj_deep_prefetch_tasks:
                    await asyncio.gather(
                        *list(providers._idj_deep_prefetch_tasks),
                        return_exceptions=True)
                seen_ids += [t.vod_id for t in rows]
        self.assertEqual(len(seen_ids), len(set(seen_ids)))  # 不重复
        nums = sorted(int(v[1:]) for v in seen_ids)
        self.assertEqual(nums, list(range(len(nums))))  # 不漏（连续）

    def test_total_helper口径(self):
        st = {"titles": [_t(i) for i in range(96)],
              "pending": [_t(i) for i in range(96, 120)],
              "exhausted": False}
        # 未翻完：已累积与下一页地平线取大，首页封顶 220
        self.assertEqual(providers._idj_standalone_total(st, 0, 22), 120)
        self.assertEqual(providers._idj_standalone_total(st, 0, 100), 200)
        self.assertEqual(providers._idj_standalone_total(st, 100, 22), 144)
        st["exhausted"] = True
        self.assertEqual(providers._idj_standalone_total(st, 0, 22), 120)
        # 首页填充目标：max(需求,预热96) 封顶 220；翻页增量封顶
        self.assertEqual(providers._idj_standalone_fill_target(0, 22, 10), 96)
        self.assertEqual(
            providers._idj_standalone_fill_target(0, 100, 24), 100)
        self.assertEqual(
            providers._idj_standalone_fill_target(0, 500, 24), 220)
        self.assertEqual(
            providers._idj_standalone_fill_target(1000, 22, 24), 244)
