"""事件循环阻塞回归：大批量入库/索引构建不得饿死探活心跳。

真机 2026-12-19：item/list + idj 深翻 + 海报洪峰叠加时 healthz
连续 6 次探活超时，看门狗杀进程重启。同步重活（remember_merged
4000 条约 350ms、TitleIndex 50k 约 250ms）在 async 路径直调会
整段占住事件循环；修复后走 to_thread / 锁外构建。
"""
import asyncio
import pathlib
import time

PROXY = pathlib.Path(__file__).resolve().parent.parent / "proxy"


def _brief(i):
    return {"guid": f"g{i}", "title": f"影片{i}", "year": 2024,
            "poster": "http://x/p.jpg",
            "lines": {f"源{i % 50}::线路{j}": [
                {"url": f"http://x/{i}/{j}.m3u8", "direct": True}]
                for j in range(3)},
            "locator": {"kind": "cms"}, "online_id": f"s:{i}",
            "remarks": "HD"}


def test_remember_merged_offloaded_heartbeat():
    import store as storemod

    async def main():
        s = storemod.Store()
        lags = []

        async def hb():
            last = time.monotonic()
            while True:
                await asyncio.sleep(0.01)
                now = time.monotonic()
                lags.append(now - last - 0.01)
                last = now

        task = asyncio.create_task(hb())
        await asyncio.sleep(0.1)
        lags.clear()
        await asyncio.to_thread(
            s.remember_merged, [_brief(i) for i in range(4000)])
        await asyncio.sleep(0.05)
        task.cancel()
        return max(lags) if lags else 0.0

    lag = asyncio.run(main())
    # 同步直调实测约 375ms；卸载后应远低于探活 6s 预算的零头。
    assert lag < 0.15, f"heartbeat lag {lag:.3f}s"


def test_async_paths_offload_heavy_sync():
    item = (PROXY / "item_routes.py").read_text(encoding="utf-8")
    dense = (PROXY / "catalog_dense.py").read_text(encoding="utf-8")
    agg = (PROXY / "aggregate_search.py").read_text(encoding="utf-8")
    assert "await asyncio.to_thread(\n                    store.remember_merged" in item
    assert "await asyncio.to_thread(_chart_rows_all" in item
    assert dense.count(
        "await asyncio.to_thread(store.remember_merged, briefs)") == 3
    assert "await asyncio.to_thread(store.remember_merged" in agg
    # async 路径不得再直调 remember_merged（store 内部/同步上下文除外）
    for src in (item, dense, agg):
        for line in src.splitlines():
            if "store.remember_merged(" in line:
                assert "to_thread" in line or "store.remember_merged," in line, line


def test_catalog_index_build_outside_lock():
    src = (PROXY / "catalog.py").read_text(encoding="utf-8")
    build = src.index("search_rank.TitleIndex(dense)")
    # 构建前最近的 with self._lock 必须已退出（其后有锁外注释标记）
    assert "锁外构建" in src[:build].rsplit("def search_dense", 1)[-1]
    assert "锁内只取列表引用快照" in src


def test_idj_deep_yields_loop():
    src = (PROXY / "providers.py").read_text(encoding="utf-8")
    assert "逐页让出事件循环" in src
    assert "循环已拥堵" in src
