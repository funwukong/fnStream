"""P2 热路径优化回归：收藏元信息防抖落盘、dense 限额预算外提、失败复测间隔 1 小时。"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import marks as marks_mod


def test_remember_meta_defers_disk_write_until_flush(tmp_path, monkeypatch):
    monkeypatch.setattr(marks_mod, "_STATE", tmp_path / "marks.json")
    m = marks_mod.Marks()
    m.add_favorite("g1", {"title": ""}, user="u1")
    state = tmp_path / "marks.json"
    before = state.read_text(encoding="utf-8")
    # 补元信息：内存立即生效，但不在请求线程里同步重写 marks.json
    m.remember_meta("g1", {"title": "片名", "poster": "p.jpg"}, user="u1")
    assert m.favorite_records(user="u1")[0]["title"] == "片名"
    assert state.read_text(encoding="utf-8") == before
    # flush 后落盘且可被新实例读回
    m.flush()
    saved = json.loads(state.read_text(encoding="utf-8"))
    assert saved["users"]["u1"]["favorites"]["g1"]["poster"] == "p.jpg"
    assert marks_mod.Marks().favorite_records(user="u1")[0]["title"] == "片名"


def test_remember_meta_debounce_timer_persists(tmp_path, monkeypatch):
    monkeypatch.setattr(marks_mod, "_STATE", tmp_path / "marks.json")
    monkeypatch.setattr(marks_mod, "_META_FLUSH_DELAY", 0.05)
    m = marks_mod.Marks()
    m.add_favorite("g1", {"title": ""}, user="u1")
    m.remember_meta("g1", {"title": "片名"}, user="u1")
    deadline = time.time() + 3.0
    while time.time() < deadline:
        try:
            if json.loads((tmp_path / "marks.json").read_text(
                    encoding="utf-8"))["users"]["u1"]["favorites"]["g1"].get("title"):
                break
        except (OSError, ValueError, KeyError):
            pass
        time.sleep(0.02)
    saved = json.loads((tmp_path / "marks.json").read_text(encoding="utf-8"))
    assert saved["users"]["u1"]["favorites"]["g1"]["title"] == "片名"


def test_failed_retest_delay_is_one_hour(monkeypatch, tmp_path):
    import admin_api
    import idj
    monkeypatch.setattr(idj, "_health_path", lambda: str(tmp_path / "health.json"))
    idj._HEALTH_CACHE = None
    idj._record_health("k1", False, 10, "HTTP 403", "search")
    row = idj.health_snapshot()["k1"]
    assert row["next_retest_at"] - row["at"] == 3600
    assert admin_api._FAILED_RETEST_DELAY_S == 3600.0
    idj._HEALTH_CACHE = None


def test_dense_limit_budget_resolved_once_per_call(monkeypatch):
    import catalog as catmod
    import memguard
    calls = []
    real = memguard.budget
    monkeypatch.setattr(memguard, "budget",
                        lambda key, default=None: calls.append(key) or real(key, default))
    c = catmod.Catalog.__new__(catmod.Catalog)
    import threading
    c._lock = threading.RLock()
    c._dense = {f"sk{i}": [{"guid": f"g{i}-{j}"} for j in range(3)] for i in range(6)}
    c._seen_guids = {}
    c._scanned_page = {}
    c._dense_count = {}
    c._dense_content = {}
    c._enforce_dense_limits_locked()
    assert calls.count("dense_items") <= 2, calls
    assert sum(len(v) for v in c._dense.values()) == 18

def test_warn_sampled_table_is_bounded(monkeypatch):
    import logging
    import fnlog
    monkeypatch.setattr(fnlog, "_WARN_SAMPLED", {})
    monkeypatch.setattr(fnlog, "_WARN_SAMPLED_MAX", 8)
    lg = logging.getLogger("fnlog-test-bounded")
    for i in range(50):
        fnlog.warn_sampled(lg, f"k{i}", "degraded %s", i, interval=300)
    assert len(fnlog._WARN_SAMPLED) <= 8
    assert "k49" in fnlog._WARN_SAMPLED
