"""片库健康检查 MVP 回归：评分/死源判定/抽样预算/落盘/一键停用。"""
from __future__ import annotations

import asyncio
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import healthcheck as hc


def _src(sid, enabled=True, builtin=False):
    return {"id": sid, "name": sid, "enabled": enabled, "builtin": builtin}


def test_classify_source_dead_and_unknown():
    now = time.time()
    assert hc.classify_source(_src("a"), None, now) == "unknown"
    assert hc.classify_source(_src("a", enabled=False),
                              {"samples": 9, "grade": 3}, now) == "disabled"
    assert hc.classify_source(
        _src("a"), {"samples": 9, "grade": 3, "dead_until": now + 60},
        now) == "dead"
    # 样本不足不误杀：1 次失败不判死
    assert hc.classify_source(
        _src("a"), {"samples": 1, "fails": 1, "success_rate": 0.0,
                    "grade": 0}, now) == "ok"
    assert hc.classify_source(
        _src("a"), {"samples": 10, "fails": 5, "success_rate": 0.2,
                    "grade": 2}, now) == "dead"
    assert hc.classify_source(
        _src("a"), {"samples": 10, "fails": 0, "success_rate": 0.9,
                    "avg_latency": 20.0, "grade": 1}, now) == "slow"


def test_check_sources_score_and_dead_issue():
    now = time.time()
    sources = [_src("ok1"), _src("dead1", builtin=True), _src("off",
                                                              enabled=False)]
    snap = {
        "ok1": {"samples": 10, "success_rate": 1.0, "avg_latency": 0.5,
                "grade": 0, "fails": 0},
        "dead1": {"samples": 10, "success_rate": 0.0, "grade": 3,
                  "fails": 6, "dead_until": now + 60},
    }
    layer = hc.check_sources(sources, snap, now)
    assert layer["enabled"] == 2
    assert [d["id"] for d in layer["dead"]] == ["dead1"]
    assert layer["dead"][0]["builtin"] is True
    assert layer["score"] == 50          # 1/2 启用源失效
    issue = [i for i in layer["issues"] if i["action"] == "disable_dead"]
    assert issue and issue[0]["ids"] == ["dead1"]


def test_check_sources_none_enabled():
    layer = hc.check_sources([_src("a", enabled=False)], {}, time.time())
    assert layer["score"] == 0 and layer["level"] == "red"


def _brief(title="片", year="2024", poster="http://x/p.jpg",
           overview="简介", url="http://x/1.m3u8"):
    return {"title": title, "year": year, "poster": poster,
            "overview": overview,
            "lines": {"l1": [{"url": url}]} if url else {}}


def test_metadata_and_duplicates():
    briefs = [_brief(), _brief(), _brief(title="乙", poster="",
                                         overview="", year="", url="")]
    meta = hc.metadata_stats(briefs)
    assert meta == {"sampled": 3, "no_poster": 1, "no_overview": 1,
                    "no_year": 1, "no_play_url": 1}
    dup = hc.duplicate_groups(briefs)
    assert dup == {"groups": 1, "extra": 1}


def test_score_titles_and_system_and_overall():
    meta = {"sampled": 50, "no_poster": 0, "no_overview": 0,
            "no_year": 0, "no_play_url": 0}
    score, issues = hc.score_titles(meta, 50, 50, {"groups": 0, "extra": 0})
    assert score == 100 and not issues
    score, issues = hc.score_titles(meta, 10, 50, {"groups": 0, "extra": 0})
    assert score < 70
    assert any(i["action"] == "clear_poster_cache" for i in issues)
    empty_score, _ = hc.score_titles(hc.metadata_stats([]), 0, 0,
                                     {"groups": 0, "extra": 0})
    assert empty_score == 60

    sys_layer = hc.check_system({
        "titles_count": 10, "titles_db_bytes": 100,
        "sqlite_integrity": True, "token_customized": True,
        "restricted_grants": 0, "acl_default_visible": False,
        "acl_default_online": False})
    assert sys_layer["score"] == 100
    bad = hc.check_system({
        "titles_count": 10, "titles_db_bytes": 100,
        "sqlite_integrity": False, "token_customized": False,
        "restricted_grants": 1, "acl_default_visible": True,
        "acl_default_online": False})
    assert bad["score"] < 40 and bad["level"] == "red"

    layers = {"sources": {"score": 100}, "titles": {"score": 100},
              "system": {"score": 100}}
    assert hc.overall_score(layers) == 100
    layers["sources"]["score"] = 0
    assert hc.overall_score(layers) == 50


def test_poster_budget_and_concurrency():
    calls = []
    inflight = 0
    peak = 0

    async def fetch(url):
        nonlocal inflight, peak
        calls.append(url)
        inflight += 1
        peak = max(peak, inflight)
        await asyncio.sleep(0.01)
        inflight -= 1
        return "bad" not in url

    urls = [f"http://x/{i}.jpg" for i in range(20)] + ["http://x/bad.jpg",
                                                        "ftp://x/1.jpg", ""]
    progress = {"done": 0}
    ok, checked, requests = asyncio.run(
        hc._check_posters(urls, budget=10, progress=progress, fetch=fetch))
    assert checked == 10 and requests == 10 and len(calls) == 10
    assert ok == 10 and progress["done"] == 10
    assert peak <= hc.CONCURRENCY


def test_history_roundtrip_and_cap(tmp_path, monkeypatch):
    monkeypatch.setattr(hc, "_STATE_PATH", tmp_path / "health.json")
    hist = [{"finished_at": i, "score": i} for i in range(40)]
    hc._save_history(hist)
    loaded = hc._load_history()
    assert len(loaded) == hc.HISTORY_KEEP
    assert loaded[-1]["score"] == 39


def test_manager_run_with_injected_inputs(tmp_path, monkeypatch):
    monkeypatch.setattr(hc, "_STATE_PATH", tmp_path / "health.json")
    now = time.time()
    inputs = {
        "sources": [_src("ok1"), _src("dead1")],
        "snap": {
            "ok1": {"samples": 10, "success_rate": 1.0,
                    "avg_latency": 0.5, "grade": 0, "fails": 0},
            "dead1": {"samples": 10, "success_rate": 0.0, "grade": 3,
                      "fails": 6, "dead_until": now + 60},
        },
        "briefs": [_brief(title=f"片{i}") for i in range(80)],
        "system": {"titles_count": 80, "titles_db_bytes": 123,
                   "sqlite_integrity": True, "token_customized": True,
                   "restricted_grants": 0, "acl_default_visible": False,
                   "acl_default_online": False},
    }
    monkeypatch.setattr(hc, "_collect_inputs", lambda: inputs)

    async def fetch(url):
        return True

    async def run():
        mgr = hc.HealthCheckManager()
        assert mgr.start(fetch=fetch)
        assert not mgr.start(fetch=fetch)       # 已在跑不重复启动
        await mgr._task
        return mgr

    mgr = asyncio.run(run())
    status = mgr.status()
    assert status["state"] == "done"
    last = status["last"]
    assert last["layers"]["titles"]["meta"]["sampled"] == hc.SAMPLE_TITLES
    assert last["requests"] == hc.SAMPLE_TITLES
    assert [d["id"] for d in last["layers"]["sources"]["dead"]] == ["dead1"]
    assert status["history"] and status["history"][-1]["score"] == last["score"]
    md = hc.render_markdown(last)
    assert "片库健康检查报告" in md and "dead1" in md


def test_disable_dead_sources(monkeypatch):
    import config as cfgmod

    class FakeCfg:
        def __init__(self):
            self.rows = [{"id": "a", "enabled": True, "builtin": True},
                         {"id": "b", "enabled": True, "builtin": False}]

        def all_sources(self):
            return [dict(r) for r in self.rows]

        def set_source_enabled(self, sid, enabled):
            for r in self.rows:
                if r["id"] == sid:
                    r["enabled"] = enabled
                    return True
            return False

    fake = FakeCfg()
    monkeypatch.setattr(cfgmod, "config", fake)
    result = hc.disable_dead_sources(["a", "missing", ""])
    assert result["done"] == ["a"]
    assert result["skipped"] == ["missing", ""]
    # 只停用不删除：行还在，可恢复
    assert len(fake.rows) == 2 and fake.rows[0]["enabled"] is False


def test_load_history_filters_non_dict_entries(tmp_path, monkeypatch):
    import json as _json
    p = tmp_path / "health.json"
    p.write_text(_json.dumps({"history": [{"score": 90}, "bad", 42, None,
                                            {"score": 80}]}),
                 encoding="utf-8")
    monkeypatch.setattr(hc, "_STATE_PATH", p)
    assert hc._load_history() == [{"score": 90}, {"score": 80}]


def test_run_attribute_error_sets_error_state(monkeypatch):
    def boom():
        raise AttributeError("simulated")
    monkeypatch.setattr(hc, "_collect_inputs", boom)

    async def run():
        mgr = hc.HealthCheckManager()
        assert mgr.start()
        await mgr._task
        return mgr

    mgr = asyncio.run(run())
    status = mgr.status()
    assert status["state"] == "error"          # 不卡 running
    assert "AttributeError" in status["error"]
