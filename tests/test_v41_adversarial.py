"""v41 对抗性复核回归：v40 P1-P2 改动面确证缺陷的失败场景。

每条对应复核中实跑复现的真缺陷：titles 淘汰振荡/并发 flush/
清缓存复活、healthcheck 坏历史、follow 脏数据、memguard 裁在用
缓冲、sourcehealth 时钟回拨/前跳、statejson 备份移主文件、
竞速总预算翻倍、play_proxy 断开冒泡、subscriptions RMW 互覆。
"""
import asyncio
import json
import os
import threading
import time
from types import SimpleNamespace

import pytest

import follow as followmod
import healthcheck
import memguard
import sourcehealth
import statejson
import store as storemod
import titles_db


def _brief(guid, title="T"):
    return {"guid": guid, "title": title,
            "lines": {"A": [{"url": "http://x/%s.mp4" % guid,
                             "direct": True, "title": "第1集"}]},
            "locator": {"kind": "cms"}}


def _store(tmp_path, monkeypatch, cfg=(4000, 4 * 1024 * 1024, 60.0)):
    monkeypatch.setattr(storemod, "_STATE", tmp_path / "titles.json")
    monkeypatch.setattr(storemod, "_cache_cfg", lambda: cfg)
    return storemod.Store()


# ---------------- titles：淘汰振荡 ----------------

def test_titles_evicted_rows_do_not_oscillate(tmp_path, monkeypatch):
    """条数上限 3、内存 5 条：后续 flush 不得把淘汰的 g0/g1 以
    最新 seq 重新插入并淘汰 g2/g3（db 在两组间振荡）。"""
    s = _store(tmp_path, monkeypatch, cfg=(3, 4 * 1024 * 1024, 60.0))
    try:
        s.remember_merged([_brief("g%d" % i) for i in range(5)])
        assert s.flush() is True
        keys = [k for k, _, _ in titles_db.load_all(tmp_path / "titles.db")]
        assert keys == ["g2", "g3", "g4"]
        for n in (2, 3):
            s._titles["g4"]["title"] = "T%d" % n
            s._schedule_flush(keys={"g4"})
            assert s.flush() is True
            keys = [k for k, _, _ in
                    titles_db.load_all(tmp_path / "titles.db")]
            assert keys == ["g2", "g3", "g4"], keys
        # 淘汰行显式重新入库（变脏）应写回并成为最新
        s.remember_merged([_brief("g0", title="back")])
        assert s.flush() is True
        keys = [k for k, _, _ in titles_db.load_all(tmp_path / "titles.db")]
        assert keys[-1] == "g0" and "g2" not in keys
    finally:
        s.close()


def test_titles_concurrent_flush_old_snapshot_not_overwrite(
        tmp_path, monkeypatch):
    """慢 flush 在飞时新数据写入并 flush：旧快照不得后落盘
    覆盖新数据且清脏标记（v3 永久不落盘）。"""
    s = _store(tmp_path, monkeypatch)
    real_apply = titles_db.apply_changes
    gate = threading.Event()
    entered = threading.Event()

    def slow_apply(*a, **kw):
        entered.set()
        gate.wait(timeout=5)
        return real_apply(*a, **kw)

    try:
        s.remember_merged([_brief("g1", title="v1")])
        assert s.flush() is True
        monkeypatch.setattr(storemod.titles_db, "apply_changes", slow_apply)
        s._titles["g1"]["title"] = "v2"
        s._schedule_flush(keys={"g1"})
        t = threading.Thread(target=s._flush_now)
        t.start()
        assert entered.wait(timeout=5)
        # 在飞期间写入 v3 并尝试 flush（应被 flush 互斥排队，
        # 在 v2 落盘后把 v3 写下去，而不是先写 v3 再被 v2 覆盖）
        s._titles["g1"]["title"] = "v3"
        s._schedule_flush(keys={"g1"})
        t2 = threading.Thread(target=lambda: s.flush())
        t2.start()
        time.sleep(0.2)
        gate.set()
        t.join(timeout=5)
        t2.join(timeout=5)
        monkeypatch.setattr(storemod.titles_db, "apply_changes", real_apply)
        assert s.flush() is True
        rows = {k: json.loads(b) for k, b, _ in
                titles_db.load_all(tmp_path / "titles.db")}
        assert rows["g1"]["title"] == "v3"
    finally:
        gate.set()
        monkeypatch.setattr(storemod.titles_db, "apply_changes", real_apply)
        s.close()


def test_titles_clear_all_waits_inflight_flush(tmp_path, monkeypatch):
    """清缓存时在飞 flush 不得在 unlink 后重建 titles.db 复活。"""
    s = _store(tmp_path, monkeypatch)
    real_apply = titles_db.apply_changes
    gate = threading.Event()
    entered = threading.Event()

    def slow_apply(*a, **kw):
        entered.set()
        gate.wait(timeout=5)
        return real_apply(*a, **kw)

    try:
        s.remember_merged([_brief("g1")])
        monkeypatch.setattr(storemod.titles_db, "apply_changes", slow_apply)
        t = threading.Thread(target=s._flush_now)
        t.start()
        assert entered.wait(timeout=5)
        tc = threading.Thread(target=s.clear_all)
        tc.start()
        time.sleep(0.2)
        gate.set()
        t.join(timeout=5)
        tc.join(timeout=5)
        assert not (tmp_path / "titles.db").exists()
        assert s._titles == {}
    finally:
        gate.set()
        monkeypatch.setattr(storemod.titles_db, "apply_changes", real_apply)


# ---------------- healthcheck：坏历史 ----------------

def test_healthcheck_safe_ts_and_history(tmp_path, monkeypatch):
    p = tmp_path / "health.json"
    monkeypatch.setattr(healthcheck, "_STATE_PATH", str(p))
    p.write_text(json.dumps({"history": [
        {"finished_at": 10 ** 400, "score": 1},
        {"finished_at": "bad", "score": 2},
        "not-a-dict",
        {"finished_at": 1234567890.0, "score": 3},
    ]}), encoding="utf-8")
    hist = healthcheck._load_history()
    assert [h["score"] for h in hist] == [1, 2, 3]
    assert hist[0]["finished_at"] == 0.0
    assert hist[1]["finished_at"] == 0.0
    assert hist[2]["finished_at"] == 1234567890.0
    assert healthcheck._safe_ts(float("inf")) == 0.0
    assert healthcheck._safe_ts(time.time() + 10 * 86400) == 0.0
    # render 不再被脏 finished_at 打成 500
    md = healthcheck.render_markdown(
        {"finished_at": "bad", "score": 1, "layers": {}, "issues": []})
    assert "总分" in md


def test_healthcheck_poster_invalid_url(monkeypatch):
    """脏海报 URL 抛 httpx.InvalidURL（非 HTTPError 子类）应记
    不可达，不得冒泡让 _run 卡死 running。"""
    import httpx

    async def bad_fetch(url):
        raise httpx.InvalidURL("bad url")

    progress = {"done": 0, "total": 1}
    ok, checked, _ = asyncio.run(healthcheck._check_posters(
        ["http://[::1/x.jpg"], 10, progress, fetch=bad_fetch))
    assert (ok, checked) == (0, 1)


# ---------------- follow：脏数据 ----------------

def test_follow_dirty_items_do_not_500(tmp_path):
    p = tmp_path / "follow.json"
    items = {"g%d" % i: {"guid": "g%d" % i, "updated_at": i}
             for i in range(501)}
    items["bad"] = "not-a-dict"
    items["noguid"] = {"title": "x"}
    p.write_text(json.dumps({"items": items}), encoding="utf-8")
    fl = followmod.FollowList(state_path=p)
    assert fl.follow("newguid", "t") is True
    assert fl.unfollow("newguid") is True
    assert all(isinstance(r, dict) and r.get("guid")
               for r in fl.list())


# ---------------- memguard ----------------

def test_memguard_seg_tee_keeps_draining_buf(monkeypatch):
    import sys
    import types
    probe = types.ModuleType("probe")
    tee = SimpleNamespace(done=False, error=True,
                          buf=bytearray(b"x" * 1000),
                          final_body=b"y" * 10)
    probe._SEG_TEE = {"k": tee}
    monkeypatch.setitem(sys.modules, "probe", probe)
    out = memguard.trim_seg_tee(2)
    assert out["seg_tee_dropped"] == 1
    assert len(tee.buf) == 1000          # 在 drain 的缓冲不清
    assert tee.final_body == b"y" * 10
    assert probe._SEG_TEE == {}


def test_memguard_pansou_protects_active_and_pending(monkeypatch):
    import sys
    import types
    ps = types.ModuleType("pansou")
    now = time.time()
    ps._PANSOU_SEARCH_CACHE = {}
    ps._PANSOU_SEARCH_CACHE_TTL = 60
    ps._PANSOU_STATE = {
        "pending1": {"state": "pending", "updated": 1},
        "login1": {"state": "need_login", "updated": 2},
        "dead1": {"state": "dead", "updated": 3},
        "ready1": {"state": "ready", "updated": 4},
    }
    ps._PANSOU_MAN_SNAP = {}
    # 活跃 pick 插在最前但 ts 最新：不得按插入序被删
    ps._PANSOU_USER_PICK = {
        "active": {"ts": now},
        "stale1": {"ts": now - 1000},
        "stale2": {"ts": now - 900},
        "stale3": {"ts": now - 800},
    }
    ps._PANSOU_REAL_PLAY = {}
    monkeypatch.setitem(sys.modules, "pansou", ps)
    memguard.trim_pansou(2)
    assert "pending1" in ps._PANSOU_STATE
    assert "login1" in ps._PANSOU_STATE
    assert "active" in ps._PANSOU_USER_PICK


def test_memguard_watchdog_restart_after_stop():
    memguard._WATCH["stop"] = True
    th = threading.Thread(target=lambda: time.sleep(0.5), daemon=True)
    th.start()
    old = memguard._WATCH.get("thread")
    memguard._WATCH["thread"] = th
    try:
        memguard.start_watchdog()
        assert memguard._WATCH["stop"] is False
    finally:
        memguard._WATCH["thread"] = old
        memguard._WATCH["stop"] = True
        th.join(timeout=2)


# ---------------- sourcehealth：时钟 ----------------

def test_sourcehealth_clock_rollback_keeps_history():
    sourcehealth._STATS.pop("rollback-src", None)
    t0 = 1_700_000_000.0
    for _ in range(20):
        sourcehealth.record("rollback-src", True, 20.0, now=t0)
    # 时钟回拨 30 天记一条，恢复后历史不得被清零
    sourcehealth.record("rollback-src", True, 20.0,
                        now=t0 - 30 * 86400)
    st = sourcehealth.stats("rollback-src", now=t0 + 60)
    assert st["samples"] >= 20


def test_sourcehealth_future_cooldown_clamped():
    sourcehealth._STATS.pop("future-src", None)
    t0 = 1_700_000_000.0
    for _ in range(3):
        sourcehealth.record("future-src", False, 1.0,
                            now=t0 + 30 * 86400)
    # 真实时刻查询：冷却至多夹到 DEAD_COOLDOWN_MAX，不得锁一个月
    assert sourcehealth.is_dead("future-src", now=t0) is True
    assert sourcehealth.is_dead(
        "future-src",
        now=t0 + sourcehealth.DEAD_COOLDOWN_MAX + 1) is False


# ---------------- statejson ----------------

def test_statejson_backup_failure_keeps_main(tmp_path, monkeypatch):
    p = tmp_path / "history.json"
    statejson.atomic_write_json(p, {"v": 1}, backup=True)
    real_replace = os.replace

    def failing_replace(src, dst):
        if str(dst) == str(p):
            raise OSError("disk full")
        return real_replace(src, dst)

    monkeypatch.setattr(statejson.os, "replace", failing_replace)
    with pytest.raises(OSError):
        statejson.atomic_write_json(p, {"v": 2}, backup=True)
    monkeypatch.setattr(statejson.os, "replace", real_replace)
    # 主文件仍在且为旧值（原先先移走主文件，失败后主文件缺失）
    assert json.loads(p.read_text()) == {"v": 1}


def test_statejson_sweeps_stale_tmp(tmp_path):
    p = tmp_path / "x.json"
    stale = tmp_path / ".x.json.tmp.999.1.0"
    stale.write_bytes(b"old")
    old = time.time() - 7200
    os.utime(stale, (old, old))
    statejson.atomic_write_json(p, {"v": 1})
    assert not stale.exists()
    assert json.loads(p.read_text()) == {"v": 1}


# ---------------- chartbind：落盘失败保留脏标记 ----------------

def test_chartbind_dirty_retained_on_persist_failure(monkeypatch):
    import chartbind
    bind = chartbind.__dict__.get("bind_store") or chartbind.BindStore()
    monkeypatch.setattr(bind, "_persist_locked", lambda: False)
    bind._dirty = True
    bind.flush()
    assert bind._dirty is True
    monkeypatch.setattr(bind, "_persist_locked", lambda: True)
    bind.flush()
    assert bind._dirty is False


# ---------------- 竞速总预算 ----------------

def test_race_known_fast_failure_shares_budget(monkeypatch):
    """已知快线单探挂满后，竞速阶段不得再给一整轮 timeout。"""
    import app as appmod
    cands = [{"line": "s%d::A" % i, "online_guid": "og1", "index": 0,
              "title": "片", "url": "https://x.test/v.mp4"}
             for i in range(6)]
    monkeypatch.setattr(appmod, "_race_candidates",
                        lambda picked, seed="": list(cands))
    monkeypatch.setattr(appmod.store, "best_line", lambda og: "")
    monkeypatch.setattr(
        appmod, "_line_speed",
        lambda c: 99999.0 if c["line"] == "s0::A" else 0.0)
    monkeypatch.setattr(appmod, "_remember_fast",
                        lambda picked, line, lat=None: None)
    cfg = {"line_fastest_timeout": 0.4, "line_fastest_prefer": 0.25}
    monkeypatch.setattr(appmod.config, "read",
                        lambda k, d=None: cfg.get(k, d))

    async def hang_probe(cand, request, build_hls=False):
        cand["_probe_outcome"] = "transient"
        await asyncio.sleep(5)
        return 0.01

    monkeypatch.setattr(appmod, "_probe_latency", hang_probe)
    req = SimpleNamespace(query_params={},
                          state=SimpleNamespace(_play_mg=""))
    picked = {"line": "s0::A", "online_guid": "og1", "index": 0,
              "title": "片"}
    t0 = time.monotonic()
    assert asyncio.run(appmod._race_fastest(picked, req)) is None
    assert time.monotonic() - t0 < 0.65   # 不是 2×0.4=0.8


# ---------------- play_proxy body ----------------

def test_play_proxy_json_body_disconnect_and_nondict():
    import play_proxy
    from starlette.requests import ClientDisconnect

    class Req:
        def __init__(self, payload=None, exc=None):
            self._payload = payload
            self._exc = exc

        async def body(self):
            if self._exc:
                raise self._exc
            return self._payload

    assert asyncio.run(play_proxy._json_body(
        Req(exc=ClientDisconnect()))) == {}
    assert asyncio.run(play_proxy._json_body(Req(b"[]"))) == {}
    assert asyncio.run(play_proxy._json_body(Req(b"not json"))) == {}
    assert asyncio.run(play_proxy._json_body(
        Req(b'{"guid": "g"}'))) == {"guid": "g"}


# ---------------- subscriptions RMW ----------------

def test_subscriptions_concurrent_rmw_no_lost_update(tmp_path,
                                                      monkeypatch):
    import subscriptions as subs
    monkeypatch.setattr(subs, "_STATE", tmp_path / "subscriptions.json")
    subs.register("http://a.test/sub", name="a")
    subs.register("http://b.test/sub", name="b")

    def hammer(url):
        for i in range(30):
            subs.set_refresh_days(url, i % 7)
            subs.mark_success(url)

    ts = [threading.Thread(target=hammer, args=(u,))
          for u in ("http://a.test/sub", "http://b.test/sub")]
    for t in ts:
        t.start()
    for t in ts:
        t.join(timeout=10)
    items = {r["url"]: r for r in subs.list_subscriptions()}
    assert set(items) == {"http://a.test/sub", "http://b.test/sub"}
