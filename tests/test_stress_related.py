"""详情关联作品万级池压力/回归：预筛等价性、上限与预算熔断、
dense 单遍、缓存键分桶、异步 to_thread 单飞与等待熔断。

背景：万级标题 detail p50 282ms，related_for 全池精确打分
110-500ms 在事件循环内，缓存键含 titles_version 精确值频繁失效，
dense 兜底把主池再扫一遍。本文件锁住修复后的行为口径。
"""
import asyncio
import random
import re
import threading
import time

import pytest

from related import (DEFAULT_LIMIT, MIN_SCORE, invalidate_related_cache,
                     related_cache_lookup, related_cache_stats,
                     related_cache_store, related_for, related_for_cached,
                     related_for_with_dense, _family_key)


def _b(guid, title, **kw):
    d = {"guid": guid, "title": title, "poster": "http://x/p.jpg",
         "year": "2024", "area": "内地", "actor": "", "director": "",
         "type_name": "国产剧", "catalog_cat": "tv", "score": "8.0",
         "lines": {"L1": [{"direct": True}, {"direct": True}]}}
    d.update(kw)
    return d


CUR = _b("g0", "狂飙", actor="张译/张颂文", director="徐纪周")


def _reference(brief, pool, limit=DEFAULT_LIMIT):
    """旧实现口径的独立参考打分（全池精确打分），验预筛等价性。"""
    import inject as inj
    split = re.compile(r"[,，、/／|｜;；\s]+")

    def names(s):
        return {x for x in split.split(s or "") if len(x) >= 2}

    def year(v):
        try:
            y = int(str(v or "")[:4])
        except (TypeError, ValueError):
            return 0
        return y if 1900 <= y <= 2100 else 0

    best = {}
    for cand in pool:
        if cand.get("guid") == brief.get("guid"):
            continue
        title = (cand.get("title") or "").strip()
        if not title or not (cand.get("poster") or "").strip():
            continue
        s = 0
        if _family_key(title) == _family_key(brief.get("title", "")):
            s += 60
        if cand.get("catalog_cat") and \
                cand.get("catalog_cat") == brief.get("catalog_cat"):
            s += 25
        if cand.get("type_name") and \
                cand.get("type_name") == brief.get("type_name"):
            s += 12
        if inj.fnos_type(cand) == inj.fnos_type(brief):
            s += 8
        if cand.get("area") and cand.get("area") == brief.get("area"):
            s += 8
        y1, y2 = year(brief.get("year")), year(cand.get("year"))
        if y1 and y2 and abs(y1 - y2) <= 1:
            s += 5
        s += min(20, 10 * len(names(brief.get("actor", ""))
                              & names(cand.get("actor", ""))))
        if brief.get("director") and \
                brief.get("director") == cand.get("director"):
            s += 10
        if s < MIN_SCORE:
            continue
        from metadata import normalize_title
        key = normalize_title(title)
        if key not in best or s > best[key][0]:
            best[key] = (s, cand)
    ranked = sorted(
        best.values(),
        key=lambda p: (-p[0], -float(p[1].get("score") or 0),
                       p[1].get("title", "")))
    return [c["guid"] for _, c in ranked[:limit]]


def test_prescreen_equivalent_to_reference_random_pool():
    rng = random.Random(7)
    for _trial in range(20):
        pool = []
        for i in range(800):
            pool.append(_b(
                f"g{i}",
                rng.choice(["狂飙", "流浪地球", "剧名", "漫长的季节"])
                + str(rng.randint(1, 999)),
                catalog_cat=rng.choice(["tv", "movie", "anime"]),
                type_name=rng.choice(["国产剧", "科幻片", "动漫", "综艺"]),
                area=rng.choice(["内地", "美国", "香港"]),
                year=str(rng.randint(1995, 2025)),
                actor="/".join(rng.sample(
                    ["张译", "张颂文", "李四", "王五", "张译文"],
                    rng.randint(0, 3))),
                director=rng.choice(["徐纪周", "郭帆", "某导"]),
                score=str(rng.randint(50, 99) / 10),
                poster=rng.choice(["http://x/p.jpg", ""])))
        assert [b["guid"] for b in related_for(CUR, pool)] == \
            _reference(CUR, pool)


def test_prescreen_actor_substring_false_positive_not_counted():
    # “张译文”含子串“张译”但不是同一演员：不得给同演员分。
    base = dict(catalog_cat="movie", type_name="科幻片", area="美国",
                year="1999")
    fake = _b("g1", "无关片甲", actor="张译文", director="某导", **base)
    real = _b("g2", "无关片乙", actor="张译", director="徐纪周", **base)
    out = [b["guid"] for b in related_for(CUR, [fake, real])]
    # fake 只有同类型 8 分（电影/剧集还不同型则 0）< 门槛；
    # real 同演员 10 + 同导演 10 达标。
    assert out == ["g2"]


def test_large_pool_cap_keeps_same_series_first():
    pool = [_b(f"g{i}", f"剧名{i}", actor=f"演员{i % 500}",
               director=f"导演{i % 300}", year=str(2015 + i % 10),
               score=str(5 + i % 50 / 10)) for i in range(30000)]
    pool[-1] = _b("gLAST", "狂飙2", actor="张译", score="9.0")
    t0 = time.perf_counter()
    out = related_for(CUR, pool)
    elapsed = time.perf_counter() - t0
    assert len(out) == DEFAULT_LIMIT
    assert out[0]["guid"] == "gLAST"  # 池尾同系列不被上限截掉
    # 预算熔断兜底：病态大池也不许秒级拖住（线程内执行，宽松界）。
    assert elapsed < 2.0


def test_budget_circuit_breaker_partial_scan():
    pool = [_b(f"g{i}", f"剧名{i}") for i in range(20000)]
    pool[5] = _b("g5", "狂飙2", actor="张译", score="9.0")
    before = related_cache_stats()["truncated"]
    out = related_for(CUR, pool, budget_s=0.0)
    # 预算为 0：扫完第一片即熔断，用已扫部分出结果，不抛错不空转。
    assert out and out[0]["guid"] == "g5"
    assert related_cache_stats()["truncated"] > before


def test_cap_truncation_still_ranks_by_score_then_rating():
    pool = [_b(f"g{i}", f"剧名{i}", score=str(5 + i % 10 / 10))
            for i in range(5000)]
    pool[4999] = _b("gBEST", "狂飙3", actor="张译/张颂文",
                    director="徐纪周", score="9.9")
    out = related_for(CUR, pool, cap=50)
    assert out[0]["guid"] == "gBEST"
    assert len(out) == DEFAULT_LIMIT


class _CountingPool:
    """记录迭代次数的池子：验主池只扫一遍、缓存命中不迭代。"""

    def __init__(self, items):
        self.items = items
        self.iters = 0

    def __len__(self):
        return len(self.items)

    def __iter__(self):
        self.iters += 1
        return iter(self.items)


def test_dense_supplement_scans_pool_once_and_lazy_dense():
    pool = _CountingPool([_b("g1", "狂飙2", actor="张译", score="9.0")])
    dense_calls = {"n": 0}

    def dense():
        dense_calls["n"] += 1
        return [_b("d1", "漫长的季节", score="9.5")]

    out = related_for_with_dense(CUR, pool, dense)
    assert [b["guid"] for b in out] == ["g1", "d1"]
    assert pool.iters == 1  # 旧实现合并后整池重扫 = 2 遍
    assert dense_calls["n"] == 1

    # 主池已满：dense 连拼都不拼（懒调用）。
    full = _CountingPool([_b(f"g{i}", f"剧名{i}") for i in range(30)])
    out = related_for_with_dense(CUR, full, dense)
    assert len(out) == DEFAULT_LIMIT
    assert dense_calls["n"] == 1


def test_cache_key_bucketing_large_pool_tolerates_small_churn():
    invalidate_related_cache()
    items = [_b("g1", "狂飙2")]
    # 万级池：version 小幅变化、池规模小幅变化、dense 指纹构成变化
    # 都不失效（分桶），避免浏览入库一动就全池重算。
    related_cache_store(CUR, items, pool_version=100,
                        dense_fingerprint=(1000, 1000), pool_len=10000,
                        dense_len=1500)
    hit = related_cache_lookup(CUR, pool_version=105,
                               dense_fingerprint=(1800, 300),
                               pool_len=10050, dense_len=1600)
    assert hit is not None and hit[0]["guid"] == "g1"
    # 规模翻倍档位变化或 version 跨桶：失效重算。
    assert related_cache_lookup(CUR, pool_version=100, pool_len=40000,
                                dense_len=1500) is None
    assert related_cache_lookup(CUR, pool_version=200, pool_len=10000,
                                dense_len=1500) is None
    invalidate_related_cache()


def test_cache_key_small_pool_version_bump_still_invalidates():
    # 小池桶宽 1：入库 bump 立即失效，保持既有精确口径
    # （test_memory_hotpath 的 bump 失效断言依赖此行为）。
    invalidate_related_cache()
    related_cache_store(CUR, [_b("g1", "狂飙2")], pool_version=1,
                        pool_len=200)
    assert related_cache_lookup(CUR, pool_version=1,
                                pool_len=200) is not None
    assert related_cache_lookup(CUR, pool_version=2,
                                pool_len=201) is None
    invalidate_related_cache()


def test_cached_hit_does_not_iterate_or_copy_pool():
    invalidate_related_cache()
    pool = _CountingPool([_b(f"g{i}", f"剧名{i}") for i in range(50)]
                         + [_b("gX", "狂飙2", actor="张译", score="9.0")])
    first = related_for_cached(CUR, pool, pool_version=1)
    assert first and first[0]["guid"] == "gX"
    iters_after_miss = pool.iters
    second = related_for_cached(CUR, pool, pool_version=1)
    assert [b["guid"] for b in second] == [b["guid"] for b in first]
    assert pool.iters == iters_after_miss  # 命中不扫池、不拷贝
    invalidate_related_cache()


# ---------------- 异步详情路径：to_thread + 单飞 + 等待熔断 ----------------

@pytest.fixture()
def play_proxy_stub(monkeypatch):
    import play_proxy as pp
    state = {"compute_calls": 0, "threads": set(), "sleep": 0.2}
    monkeypatch.setattr(pp, "_related_enabled", lambda: True)
    monkeypatch.setattr(pp, "_related_probe",
                        lambda brief: (None, {}))

    def fake_compute(brief, key_kw):
        state["compute_calls"] += 1
        state["threads"].add(threading.get_ident())
        time.sleep(state["sleep"])
        return [_b("g1", "狂飙2")]

    monkeypatch.setattr(pp, "_related_compute", fake_compute)
    monkeypatch.setattr(
        pp, "_set_recommendations",
        lambda data, items: data.__setitem__(
            "recommendations", [b["guid"] for b in items]))
    pp._RELATED_INFLIGHT.clear()
    yield pp, state
    pp._RELATED_INFLIGHT.clear()


def test_attach_related_async_off_loop_and_single_flight(play_proxy_stub):
    pp, state = play_proxy_stub

    async def run():
        ticks = {"n": 0}

        async def ticker():
            while True:
                ticks["n"] += 1
                await asyncio.sleep(0.01)

        task = asyncio.ensure_future(ticker())
        d1, d2 = {}, {}
        # 同 guid 并发详情：只算一次，两个都拿到推荐。
        await asyncio.gather(pp._attach_related_async(d1, CUR),
                             pp._attach_related_async(d2, CUR))
        task.cancel()
        return d1, d2, ticks["n"]

    d1, d2, ticks = asyncio.run(run())
    assert d1["recommendations"] == d2["recommendations"] == ["g1"]
    assert state["compute_calls"] == 1  # 单飞
    assert threading.get_ident() not in state["threads"]  # 不在主线程算
    assert ticks >= 5  # 等待期间事件循环没被打分堵住


def test_attach_related_async_wait_timeout_returns_detail_first(
        play_proxy_stub, monkeypatch):
    pp, state = play_proxy_stub
    state["sleep"] = 0.4
    monkeypatch.setattr(pp, "_RELATED_WAIT_S", 0.05)

    async def run():
        data = {}
        t0 = time.perf_counter()
        await pp._attach_related_async(data, CUR)
        elapsed = time.perf_counter() - t0
        # 后台任务继续跑完（进缓存由真实 _related_compute 负责），
        # 等它收尾避免跨用例残留。
        await asyncio.sleep(0.5)
        return data, elapsed

    data, elapsed = asyncio.run(run())
    assert elapsed < 0.3  # 熔断先返回，不等打分
    assert "recommendations" not in data
    assert state["compute_calls"] == 1


def test_attach_related_async_real_store_roundtrip():
    # 真实接线：probe（不拷贝池）-> to_thread 快照打分 -> 写缓存 -> 命中。
    import play_proxy as pp
    from store import store

    invalidate_related_cache()
    pool = [_b(f"g{i}", f"剧名{i}") for i in range(200)]
    pool[10] = _b("g10", "狂飙2", actor="张译", score="9.0")
    saved = dict(store._titles)
    try:
        store._titles = {b["guid"]: b for b in pool}
        data1, data2 = {}, {}
        asyncio.run(pp._attach_related_async(data1, CUR))
        assert "狂飙2" in data1["recommendations"][0]["title"]
        hits = related_cache_stats()["hits"]
        asyncio.run(pp._attach_related_async(data2, CUR))
        assert related_cache_stats()["hits"] == hits + 1
        assert [r["title"] for r in data2["recommendations"]] == \
            [r["title"] for r in data1["recommendations"]]
    finally:
        store._titles = saved
        invalidate_related_cache()
