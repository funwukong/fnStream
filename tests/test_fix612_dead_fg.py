"""fix7 死源冷却修正 + fix8 前台闸门补强回归。

7：超时/取消单独计数、按不同 cat 判定、空与网络失败分开、
冷却键加 api 指纹、手动刷新/改源清冷却、probe 轮转防饿死，
零成功条件保留。
8：wait_idle jitter 分批放行、drpy 每 cat 检查、SWR leader
计数 API、browse probe 延迟重排不丢弃、起播短时计数。
"""
import asyncio
import time

import app as appmod  # noqa: F401  先导入 app 避免循环导入顺序问题
import browse_probe
import catalog_routes as cr
import foreground
import providers


def _rec(ok=0, net=(), tmo=(), empty=(), cancelled=0, api=None):
    r = cr._dead_round_record(api)
    r["ok"] = ok
    r["net_cats"] = set(net)
    r["timeout_cats"] = set(tmo)
    r["empty_cats"] = set(empty)
    r["cancelled"] = cancelled
    return r


# ---------------- 7 死源冷却 ----------------

def test_dead_same_cat_repeated_failures_do_not_cool():
    # 单 cat 首选+rescue 多叶全失败：不同 cat 只有 1，不误冷整源
    cr._dead_source_note_round({"s1": _rec(net={"movie"})})
    assert not cr._dead_source_cooling("s1")
    # 3 个不同 cat 仍未达阈值
    cr._dead_source_note_round(
        {"s1": _rec(net={"movie", "tv", "anime"})})
    assert not cr._dead_source_cooling("s1")


def test_dead_four_distinct_cats_cool_and_success_clears():
    cr._dead_source_note_round(
        {"s1": _rec(net={"movie", "tv", "anime", "variety"})})
    assert cr._dead_source_cooling("s1")
    # 零成功条件：任一成功清冷却（哪怕同轮多 cat 失败）
    cr._dead_source_note_round(
        {"s1": _rec(ok=1, net={"movie", "tv", "anime", "variety"})})
    assert not cr._dead_source_cooling("s1")


def test_dead_empty_and_cancelled_do_not_cool():
    # 空结果：源有响应、类无内容，6 个 cat 全空也不冷
    cr._dead_source_note_round({"s1": _rec(empty={
        "movie", "tv", "anime", "variety", "kids", "music"})})
    assert not cr._dead_source_cooling("s1")
    # 预算取消：排队未发出的探测不算源死
    cr._dead_source_note_round({"s1": _rec(cancelled=20)})
    assert not cr._dead_source_cooling("s1")
    # 空+取消+少量网络失败混合仍不达不同 cat 阈值
    cr._dead_source_note_round({"s1": _rec(
        net={"movie"}, empty={"tv", "anime"}, cancelled=9)})
    assert not cr._dead_source_cooling("s1")


def test_dead_timeout_counted_separately_but_cools():
    cr._dead_source_note_round({"s1": _rec(
        tmo={"movie", "tv", "anime", "variety"}, empty={"kids"},
        cancelled=3)})
    assert cr._dead_source_cooling("s1")
    ent = next(iter(cr._DEAD_SOURCE.values()))
    assert ent["timeout_cats"] == ["anime", "movie", "tv", "variety"]
    assert ent["net_cats"] == []
    assert ent["empty_cats"] == ["kids"]
    assert ent["cancelled"] == 3
    # 网络+超时不同 cat 合并判定
    cr._dead_source_note_round({"s2": _rec(
        net={"movie", "tv"}, tmo={"anime", "variety"})})
    assert cr._dead_source_cooling("s2")
    # 同 cat 网络+超时只算一个 cat
    cr._dead_source_note_round({"s3": _rec(
        net={"movie", "tv"}, tmo={"movie", "tv", "anime"})})
    assert not cr._dead_source_cooling("s3")


def test_dead_cooldown_key_has_api_fingerprint():
    api_a = "http://a.example.com/api.php/provide/vod"
    api_b = "http://b.example.com/api.php/provide/vod"
    cr._dead_source_note_round({"s1": _rec(
        net={"movie", "tv", "anime", "variety"}, api=api_a)})
    assert cr._dead_source_cooling("s1", api=api_a)
    # 改 api 后旧冷却不跟随
    assert not cr._dead_source_cooling("s1", api=api_b)
    # 尾斜杠/大小写归一不换指纹
    assert cr._dead_source_cooling("s1", api=api_a.upper() + "/")
    # 成功只清对应指纹
    cr._dead_source_note_round({"s1": _rec(ok=1, api=api_b)})
    assert cr._dead_source_cooling("s1", api=api_a)
    cr._dead_source_note_round({"s1": _rec(ok=1, api=api_a)})
    assert not cr._dead_source_cooling("s1", api=api_a)


def test_dead_clear_and_prune_stale():
    api_a = "http://a.example.com/vod"
    cr._dead_source_note_round({
        "s1": _rec(net={"a", "b", "c", "d"}, api=api_a),
        "s2": _rec(net={"a", "b", "c", "d"}, api=api_a)})
    # 改源 prune：s1 换 api 清掉，s2 同 api 保留
    removed = cr._dead_source_prune_stale([
        {"id": "s1", "api": "http://new.example.com/vod"},
        {"id": "s2", "api": api_a}])
    assert removed == 1
    assert not cr._dead_source_cooling("s1")
    assert cr._dead_source_cooling("s2", api=api_a)
    # 删源/停用 prune：不在当前源列表的条目清掉
    assert cr._dead_source_prune_stale([]) == 1
    # 手动清：按 sid / 全部
    cr._dead_source_note_round({
        "s1": _rec(net={"a", "b", "c", "d"}, api=api_a),
        "s2": _rec(net={"a", "b", "c", "d"}, api=api_a)})
    assert cr.clear_dead_source_cooldown("s1") == 1
    assert not cr._dead_source_cooling("s1")
    assert cr._dead_source_cooling("s2")
    assert cr.clear_dead_source_cooldown() == 1
    assert not cr._dead_source_cooling("s2")


def test_dead_legacy_round_shape_compat():
    cr._dead_source_note_round({"s1": [0, 3]})
    assert not cr._dead_source_cooling("s1")
    cr._dead_source_note_round({"s1": [0, 10], "s2": [3, 2]})
    assert cr._dead_source_cooling("s1")
    assert not cr._dead_source_cooling("s2")
    cr._dead_source_note_round({"s1": [1, 0]})
    assert not cr._dead_source_cooling("s1")


def test_manual_refresh_clears_dead_cooldown():
    api = "http://a.example.com/vod"
    cr._dead_source_note_round(
        {"s1": _rec(net={"a", "b", "c", "d"}, api=api)})
    assert cr._dead_source_cooling("s1", api=api)

    class Fake(cr.RouteRefreshMixin):
        _refresh_task = None
        _refreshing = False

        def _create_background_task(self, coro, name=""):
            return asyncio.ensure_future(coro)

        async def _refresh_routes_guarded(self, sources, force):
            return {"ok": 1}

    async def run(manual):
        fake = Fake()
        return await fake.refresh_routes(
            [{"id": "s1", "api": api}], manual=manual)

    # 普通刷新不清（定时 force 也不清，退避不被每轮清零）
    assert asyncio.run(run(manual=False)) == {"ok": 1}
    assert cr._dead_source_cooling("s1", api=api)
    # 手动刷新清
    assert asyncio.run(run(manual=True)) == {"ok": 1}
    assert not cr._dead_source_cooling("s1", api=api)


def test_probe_order_rotates_and_interleaves():
    cr._PROBE_ROTATION = 0
    order = [(f"s{i}", c) for i in range(4) for c in ("movie", "tv")]
    first = cr._rotate_probe_order(order, [])
    # 交错：每源第一个 cat 都排在前 4，不被前面源的全部 cat 堵住
    assert [s for s, _ in first[:4]] == ["s0", "s1", "s2", "s3"]
    assert sorted(first) == sorted(order)
    second = cr._rotate_probe_order(order, [])
    # 轮转：下一轮源序前移，尾部源不再永远最后
    assert second[0][0] != first[0][0]
    assert sorted(second) == sorted(order)


def test_probe_order_welfare_first():
    order = [("a", "movie"), ("a", "adult"), ("b", "adult"),
             ("b", "tv")]
    out = cr._rotate_probe_order(order, ["adult"])
    assert [c for _, c in out[:2]] == ["adult", "adult"]
    assert sorted(out) == sorted(order)


# ---------------- 8 前台闸门 ----------------

def test_wait_idle_timeout_releases_in_batches():
    async def run():
        foreground.note_start()
        done_at = []

        async def waiter():
            ok = await foreground.wait_idle(timeout=0.05)
            done_at.append((time.monotonic(), ok))

        t0 = time.monotonic()
        await asyncio.gather(*[waiter() for _ in range(8)])
        foreground.note_end()
        return t0, done_at

    t0, done_at = asyncio.run(run())
    assert all(ok is False for _, ok in done_at)
    times = sorted(t - t0 for t, _ in done_at)
    # 分批放行：首尾错开（槽步长 20ms×7），不整批同刻涌出
    assert times[-1] - times[0] >= 0.08
    assert foreground.stats()["wait_timeouts"] == 8


def test_wait_idle_idle_release_staggered():
    async def run():
        foreground.note_playback_start(window_s=0.05)
        done_at = []

        async def waiter():
            ok = await foreground.wait_idle(timeout=2.0)
            done_at.append((time.monotonic(), ok))

        t0 = time.monotonic()
        await asyncio.gather(*[waiter() for _ in range(8)])
        return t0, done_at

    t0, done_at = asyncio.run(run())
    assert all(ok is True for _, ok in done_at)
    times = sorted(t - t0 for t, _ in done_at)
    assert times[-1] - times[0] >= 0.08


def test_wait_idle_no_wait_no_jitter_tax():
    async def run():
        t0 = time.monotonic()
        assert await foreground.wait_idle(timeout=1.0) is True
        return time.monotonic() - t0
    assert asyncio.run(run()) < 0.05


def test_swr_leader_counts_in_gate():
    assert not foreground.busy()
    foreground.note_swr_leader_start()
    try:
        assert foreground.busy()
        assert foreground.leader_inflight() == 1
        assert foreground.inflight() == 1
        assert asyncio.run(foreground.wait_idle(timeout=0.05)) is False
    finally:
        foreground.note_swr_leader_end()
    assert foreground.leader_inflight() == 0
    # quiet 窗口后空闲
    assert not foreground.busy(now=time.monotonic() + 10)
    with foreground.swr_leader():
        assert foreground.busy()
    assert foreground.leader_inflight() == 0
    # kind 口径
    foreground.note_start(kind="swr")
    assert foreground.busy()
    foreground.note_end(kind="swr")
    assert foreground.leader_inflight() == 0


def test_playback_short_window_counts():
    assert not foreground.playback_active()
    foreground.note_playback_start(window_s=0.15)
    assert foreground.playback_active()
    assert foreground.busy()
    assert foreground.stats()["playback_notes"] == 1

    async def run():
        t0 = time.monotonic()
        ok = await foreground.wait_playback_idle(timeout=2.0)
        return ok, time.monotonic() - t0
    ok, elapsed = asyncio.run(run())
    assert ok and elapsed >= 0.1
    assert not foreground.playback_active()


def test_browse_probe_foreground_busy_defers_not_discards(monkeypatch):
    monkeypatch.setattr(browse_probe, "_DEFER_DELAY_S", 0.05)
    monkeypatch.setattr(browse_probe, "_browse_probe_enabled",
                        lambda: True)

    async def busy_wait(timeout=10.0):
        return False
    monkeypatch.setattr(foreground, "wait_idle", busy_wait)
    orig_worker = browse_probe._browse_probe_worker
    calls = []

    async def recorder(ogs, request, _attempt=0):
        calls.append((list(ogs), _attempt))

    async def run():
        await orig_worker(["og1", "og2"], None)
        assert browse_probe._deferred_pending() == 2
        # 到期重排：换 recorder 接住 flush 的重排调用
        monkeypatch.setattr(browse_probe, "_browse_probe_worker",
                            recorder)
        await asyncio.sleep(0.3)
        assert browse_probe._deferred_pending() == 0

    try:
        asyncio.run(run())
    finally:
        browse_probe._clear_deferred_for_test()
    assert calls == [(["og1", "og2"], 1)]


def test_browse_probe_circuit_defers_not_discards(monkeypatch):
    monkeypatch.setattr(browse_probe, "_browse_probe_enabled",
                        lambda: True)
    browse_probe._circuit_note(0, 6)
    assert browse_probe._circuit_open()

    async def run():
        await browse_probe._browse_probe_worker(["og9"], None)
        assert browse_probe._deferred_pending() == 1
    try:
        asyncio.run(run())
    finally:
        browse_probe._clear_deferred_for_test()
        browse_probe._CIRCUIT.update({"fails": 0, "until": 0.0})


def test_browse_probe_defer_dedupes_and_bounds(monkeypatch):
    monkeypatch.setattr(browse_probe, "_DEFER_DELAY_S", 60.0)
    monkeypatch.setattr(browse_probe, "_DEFER_DELAY_CAP_S", 60.0)

    async def run():
        assert browse_probe._defer_browse_probe(["a", "a", "b"],
                                               None) == 2
        # 同 og 重复 defer 不重复入队
        assert browse_probe._defer_browse_probe(["a"], None) == 0
        assert browse_probe._deferred_pending() == 2
    try:
        asyncio.run(run())
    finally:
        browse_probe._clear_deferred_for_test()


def test_drpy_fill_checks_gate_per_cat(monkeypatch):
    source = {"id": "fix8-drpy", "api": "drpy://x.js", "drpy": True}
    st = providers._drpy_state(source)
    st["cats"] = [providers._deep_cat_init(
        {"id": str(i), "name": f"c{i}", "page": 1, "done": False})
        for i in range(3)]
    st["titles"] = []
    st["seen"] = set()
    st["exhausted"] = False
    gate_calls = []

    async def fake_wait(timeout=10.0):
        gate_calls.append(timeout)
        return True

    async def fake_call(fn, name, timeout, cat=None):
        return {"list": []}
    monkeypatch.setattr(foreground, "wait_idle", fake_wait)
    monkeypatch.setattr(providers, "_drpy_call", fake_call)
    try:
        asyncio.run(providers._drpy_fill(source, 10, background=True))
    finally:
        providers._drpy_browse.pop("fix8-drpy", None)
    # 每 cat 检查一次（旧实现整轮只查一次）
    assert len(gate_calls) == 3
