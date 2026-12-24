"""第一阶段：独立库深翻异常重试 / exhausted 语义 / 任务受管。

覆盖外部分析报告一、五节对应项：
- _idj_deep_fill 瞬时异常不置 done，
  退避 1/3/9s、连续 3 次 stalled 后 60s 冷却，成功清 fails；
- exhausted 只在本轮无异常且全部分类 done 或成功无新增时设置；
- 独立库任务经 providers registrar 登记，forget 取消在飞任务，
  prefetch 数量封顶，shutdown 统一取消。
"""
import asyncio
import sys
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "proxy"))

import providers  # noqa: E402


def _t(i, src_id="idj-x"):
    return providers._idj_map_item(
        {"id": src_id, "name": "x"}, {"id": f"v{i}", "title": f"剧{i}"})


def _page(page, n=24, has_more=True):
    base = (page - 1) * n
    return {"items": [{"id": f"v{base + i}", "title": f"剧{base + i}"}
                      for i in range(n)],
            "hasMore": has_more}


class Phase1Base(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        providers._idj_home_cache.clear()
        providers._idj_deep.clear()
        providers._idj_deep_warm_queued.clear()
        providers._idj_deep_prefetch_tasks.clear()
        providers._idj_foreground_until = 0.0
        providers._IDJ_DEEP_WARM_SEM = None
        self.src = {"id": "idj-x", "name": "x", "kind": "idj"}
        providers._idj_home_cache["idj-x"] = providers._IdjHomeCacheEntry(
            [_t(i) for i in range(24)], time.monotonic(), fut=None,
            categories=[{"id": "c1", "name": "全部"}], has_more=True)

    async def asyncTearDown(self):
        await providers.shutdown_standalone_tasks()
        providers._idj_home_cache.clear()
        providers._idj_deep.clear()


class DeepRetryTests(Phase1Base):
    async def test_category_timeout_then_next_fill_grows(self):
        calls = []

        def fake_category(source, cid, page, filters=None, timeout=None):
            calls.append(page)
            if len(calls) == 1:
                raise TimeoutError("sidecar timeout")
            return _page(page)

        with patch("idj.category", fake_category):
            st = await providers._idj_deep_fill(self.src, 72)
            cat = st["cats"][0]
            # 异常不置 done、page 不前进、不 exhausted
            self.assertFalse(cat["done"])
            self.assertEqual(cat["page"], 1)
            self.assertEqual(cat["fails"], 1)
            self.assertIn("TimeoutError", cat["last_error"])
            self.assertGreater(cat["next_try_at"], time.monotonic())
            self.assertFalse(st["exhausted"])
            self.assertEqual(len(st["titles"]), 24)
            # 退避未到期：本轮跳过，不打 sidecar
            st = await providers._idj_deep_fill(self.src, 72)
            self.assertEqual(calls, [1])
            self.assertFalse(st["exhausted"])
            # 退避到期后同页重试，继续增长且清 fails
            cat["next_try_at"] = 0.0
            st = await providers._idj_deep_fill(self.src, 72)
            self.assertEqual(calls, [1, 1, 2, 3])
            self.assertGreaterEqual(len(st["titles"]), 72)
            self.assertEqual(cat["fails"], 0)
            self.assertEqual(cat["last_error"], "")
            self.assertFalse(cat["stalled"])

    async def test_window_timeout_then_next_page_grows(self):
        calls = []

        def fake_category(source, cid, page, filters=None, timeout=None):
            calls.append(page)
            if len(calls) == 1:
                raise TimeoutError("boom")
            return _page(page)

        with patch("idj.category", fake_category):
            rows, total = await providers.idj_standalone_window(
                self.src, 22, 22, wait=2)
            self.assertEqual(len(rows), 2)       # 只剩 home 尾巴
            self.assertGreater(total, 24)        # 未 exhausted，地平线
            st = providers._idj_deep["idj-x"]
            self.assertFalse(st["exhausted"])
            st["cats"][0]["next_try_at"] = 0.0   # 模拟退避到期
            rows2, _total2 = await providers.idj_standalone_window(
                self.src, 22, 22, wait=2)
            self.assertEqual(len(rows2), 22)     # 下次翻页继续增长

    def test_backoff_sequence_and_stalled(self):
        cat = providers._deep_cat_init(
            {"id": "c1", "page": 2, "done": False})
        delays = [providers._deep_note_failure(
            cat, TimeoutError("x"), now=1000.0) for _ in range(5)]
        self.assertEqual(delays, [1.0, 3.0, 9.0, 60.0, 60.0])
        self.assertTrue(cat["stalled"])
        self.assertFalse(cat["done"])            # stalled 也不 done
        self.assertEqual(cat["page"], 2)         # page 不前进
        self.assertEqual(cat["next_try_at"], 1060.0)
        providers._deep_note_success(cat)
        self.assertEqual(
            (cat["fails"], cat["next_try_at"], cat["stalled"]),
            (0, 0.0, False))
        # 上一发 fut 未结束：退避到期也不叠加同分类请求
        class _Fut:
            def __init__(self, done):
                self._done = done

            def done(self):
                return self._done

        cat["inflight"] = _Fut(False)
        self.assertFalse(providers._deep_cat_ready(cat))
        cat["inflight"] = _Fut(True)
        self.assertTrue(providers._deep_cat_ready(cat))

    async def test_error_round_not_exhausted_multi_cat(self):
        providers._idj_home_cache["idj-x"].categories = [
            {"id": "c1", "name": "一"}, {"id": "c2", "name": "二"}]
        state = {"c1_fail": True}

        def fake_category(source, cid, page, filters=None, timeout=None):
            if cid == "c1" and state["c1_fail"]:
                raise ConnectionError("down")
            if cid == "c1":
                return {"items": [], "hasMore": True}  # 成功空页
            return _page(1)  # c2 恒重复 home

        with patch("idj.category", fake_category):
            st = await providers._idj_deep_fill(self.src, 72)
            self.assertFalse(st["exhausted"])    # 本轮有异常
            # c1 退避中、c2 成功无新增：仍不 exhausted
            st = await providers._idj_deep_fill(self.src, 72)
            self.assertFalse(st["exhausted"])
            # c1 恢复且成功空页 -> done；c2 成功无新增 -> exhausted
            state["c1_fail"] = False
            st["cats"][0]["next_try_at"] = 0.0
            st = await providers._idj_deep_fill(self.src, 72)
            self.assertTrue(st["cats"][0]["done"])
            self.assertTrue(st["exhausted"])

    async def test_success_empty_page_done_after_error(self):
        calls = []

        def fake_category(source, cid, page, filters=None, timeout=None):
            calls.append(page)
            if len(calls) == 1:
                raise RuntimeError("plugin boom")
            return {"items": [], "hasMore": True}

        with patch("idj.category", fake_category):
            st = await providers._idj_deep_fill(self.src, 72)
            self.assertFalse(st["cats"][0]["done"])   # 异常空页不 done
            self.assertFalse(st["exhausted"])
            st["cats"][0]["next_try_at"] = 0.0
            st = await providers._idj_deep_fill(self.src, 72)
            self.assertTrue(st["cats"][0]["done"])    # 成功空页才 done
            self.assertTrue(st["exhausted"])
            self.assertEqual(st["cats"][0]["fails"], 0)


class TaskRegistrarTests(Phase1Base):
    async def test_forget_cancels_inflight_fill_no_resurrect(self):
        entered = threading.Event()
        release = threading.Event()

        def fake_category(source, cid, page, filters=None, timeout=None):
            entered.set()
            release.wait(timeout=5)
            return _page(page)

        with patch("idj.category", fake_category):
            outer = asyncio.ensure_future(
                providers._idj_deep_fill(self.src, 72))
            for _ in range(100):
                if entered.is_set():
                    break
                await asyncio.sleep(0.02)
            self.assertTrue(entered.is_set())
            self.assertGreater(
                providers._standalone_task_count(), 0)
            providers.forget_idj_source("idj-x")
            with self.assertRaises(asyncio.CancelledError):
                await outer
            release.set()
            await asyncio.sleep(0.1)
            self.assertNotIn("idj-x", providers._idj_deep)
            self.assertNotIn("idj-x", providers._idj_home_cache)
            self.assertEqual(
                providers._standalone_tasks.get("idj-x"), None)

    async def test_prefetch_cap_and_cancel_all(self):
        async def sleeper():
            await asyncio.sleep(30)

        with patch.object(providers, "_STANDALONE_PREFETCH_MAX", 2):
            t1 = providers._spawn_standalone(
                sleeper(), source_id="idj-a", kind="prefetch")
            t2 = providers._spawn_standalone(
                sleeper(), source_id="idj-b", kind="prefetch")
            t3 = providers._spawn_standalone(
                sleeper(), source_id="idj-c", kind="prefetch")
            self.assertIsNotNone(t1)
            self.assertIsNotNone(t2)
            self.assertIsNone(t3)                # 超上限不点火
            self.assertEqual(
                providers._standalone_task_count("prefetch"), 2)
            self.assertEqual(providers.cancel_all_standalone_tasks(), 2)
            await asyncio.gather(t1, t2, return_exceptions=True)
            self.assertTrue(t1.cancelled() and t2.cancelled())
            self.assertEqual(providers._standalone_task_count(), 0)

    async def test_shutdown_standalone_tasks(self):
        async def sleeper():
            await asyncio.sleep(30)

        providers._spawn_standalone(
            sleeper(), source_id="idj-a", kind="fill")
        providers._spawn_standalone(
            sleeper(), source_id="drpy-b", kind="home")
        self.assertEqual(
            await providers.shutdown_standalone_tasks(), 2)
        self.assertEqual(providers._standalone_task_count(), 0)
        self.assertEqual(providers._standalone_tasks, {})



if __name__ == "__main__":
    unittest.main()
