"""P1/P2 三项回归：memguard 补注册+看门狗隔离、titles 真增量写、
sourcehealth 健康画像衰减。"""
import json
import sqlite3
import threading
import time
from types import SimpleNamespace

import memguard
import sourcehealth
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


def _seqs(db_path):
    conn = sqlite3.connect(str(db_path))
    try:
        return dict(conn.execute("SELECT key, seq FROM titles"))
    finally:
        conn.close()


# ---------------- memguard：回调隔离与看门狗 ----------------

def test_trim_isolates_bad_callback_and_supports_noarg():
    memguard.register("t_bad_p1p2", lambda level=1: 1 / 0)
    memguard.register("t_noarg_p1p2", lambda: "ok")
    memguard.register("t_good_p1p2", lambda level=1: level)
    try:
        out = memguard.trim(2)
        assert out["t_good_p1p2"] == 2          # 坏回调不挡后续回调
        assert out["t_noarg_p1p2"] == "ok"
        assert str(out["t_bad_p1p2"]).startswith("err:")
    finally:
        for name in ("t_bad_p1p2", "t_noarg_p1p2", "t_good_p1p2"):
            memguard._TRIMS.pop(name, None)


def test_watchdog_survives_callback_and_usage_errors(monkeypatch):
    calls = {"sleep": 0, "usage": 0}
    memguard._WATCH["stop"] = False
    memguard._WATCH["errors"] = 0

    def fake_sleep(_s):
        calls["sleep"] += 1
        if calls["sleep"] >= 4:
            memguard._WATCH["stop"] = True

    def flaky_usage():
        calls["usage"] += 1
        if calls["usage"] == 1:
            raise RuntimeError("usage boom")    # 单轮异常不杀看门狗
        return 9999

    monkeypatch.setattr(memguard.time, "sleep", fake_sleep)
    monkeypatch.setattr(memguard, "usage_mb", flaky_usage)
    monkeypatch.setattr(memguard, "target_mb", lambda: 100)
    memguard.register("t_watch_bad", lambda level=1: 1 / 0)
    seen = []
    memguard.register("t_watch_ok", lambda level=1: seen.append(level))
    try:
        th = threading.Thread(target=memguard._watch_loop, args=(5.0,))
        th.start()
        th.join(timeout=5)
        assert not th.is_alive()                # 正常停机而非异常死亡
        assert memguard._WATCH["errors"] >= 1
        assert seen, "异常轮之后看门狗应继续裁剪"
    finally:
        memguard._WATCH["stop"] = True
        memguard._TRIMS.pop("t_watch_bad", None)
        memguard._TRIMS.pop("t_watch_ok", None)


def test_register_defaults_covers_big_caches():
    memguard.register_defaults()
    for name in ("standalone_cache", "line_state", "seg_ok_cache",
                 "seg_tee", "store", "item_list", "mediadb", "pansou",
                 "zhibo"):
        assert name in memguard._TRIMS


def test_trim_big_caches_level1_and_level2():
    import catalog as catmod
    import item_routes
    import line_state
    import pansou
    import probe
    import viewer_acl

    now_m = time.monotonic()
    now_t = time.time()
    cat = catmod.catalog
    saved = (dict(cat._standalone_cache), dict(line_state._LINE_SPEED),
             dict(probe._SEG_OK_CACHE), dict(probe._SEG_TEE),
             dict(item_routes._ITEM_LIST_CACHE),
             dict(viewer_acl._MEDIADB_LIST_CACHE),
             dict(pansou._PANSOU_SEARCH_CACHE),
             dict(pansou._PANSOU_STATE))
    try:
        with cat._lock:
            cat._standalone_cache.clear()
            for i in range(4):
                cat._standalone_cache["s%d" % i] = {
                    "merged": [{}] * 10, "total": 10, "cats": (),
                    "updated": 0, "built_at": now_t + i}
        out = memguard.trim_standalone_cache(1)
        assert out["standalone_scopes"] == 2
        assert sorted(cat._standalone_cache) == ["s2", "s3"]  # 丢最旧
        out = memguard.trim_standalone_cache(2)
        assert out["standalone_scopes"] == 2 and not cat._standalone_cache

        line_state._LINE_SPEED.clear()
        line_state._LINE_SPEED["expired"] = (10.0, now_m - 7200)
        for i in range(8):
            line_state._LINE_SPEED["l%d" % i] = (10.0, now_m + i)
        memguard.trim_line_state(1)
        assert "expired" not in line_state._LINE_SPEED
        assert len(line_state._LINE_SPEED) == 6      # 过期 + 最旧 1/4

        probe._SEG_OK_CACHE.clear()
        probe._SEG_OK_CACHE["old"] = now_m - 3600
        for i in range(4):
            probe._SEG_OK_CACHE["u%d" % i] = now_m + i
        memguard.trim_seg_ok_cache(1)
        assert "old" not in probe._SEG_OK_CACHE
        assert len(probe._SEG_OK_CACHE) == 2

        active = SimpleNamespace(done=False, error=False,
                                 buf=bytearray(b"x" * 100),
                                 final_body=None)
        done = SimpleNamespace(done=True, error=False,
                               buf=bytearray(b"y" * 50),
                               final_body=b"z" * 10)
        probe._SEG_TEE.clear()
        probe._SEG_TEE[("mg", "active")] = active
        probe._SEG_TEE[("mg", "done")] = done
        out = memguard.trim_seg_tee(2)
        assert out["seg_tee_dropped"] == 1
        assert probe._SEG_TEE[("mg", "active")] is active  # 在播不动
        assert len(active.buf) == 100

        item_routes._ITEM_LIST_CACHE.clear()
        item_routes._ITEM_LIST_CACHE["old"] = (now_m - 3600, b"{}")
        for i in range(4):
            item_routes._ITEM_LIST_CACHE["k%d" % i] = (now_m + i, b"{}")
        memguard.trim_item_list(1)
        assert len(item_routes._ITEM_LIST_CACHE) == 2

        viewer_acl._MEDIADB_LIST_CACHE.clear()
        viewer_acl._MEDIADB_LIST_CACHE[("old",)] = (now_m - 3600, {})
        for i in range(4):
            viewer_acl._MEDIADB_LIST_CACHE[("k%d" % i,)] = (now_m + i, {})
        memguard.trim_mediadb(1)
        assert len(viewer_acl._MEDIADB_LIST_CACHE) == 2

        pansou._PANSOU_SEARCH_CACHE.clear()
        pansou._PANSOU_SEARCH_CACHE[("old",)] = (now_t - 3600, ["x"])
        for i in range(4):
            pansou._PANSOU_SEARCH_CACHE[("k%d" % i,)] = (now_t + i, ["x"])
        pansou._PANSOU_STATE.clear()
        for i in range(4):
            pansou._PANSOU_STATE["mg%d" % i] = {"state": "ready"}
        memguard.trim_pansou(1)
        assert len(pansou._PANSOU_SEARCH_CACHE) == 2
        assert len(pansou._PANSOU_STATE) == 4        # level1 不动状态
        memguard.trim_pansou(2)
        assert len(pansou._PANSOU_STATE) == 2        # level2 丢一半
    finally:
        # 原地恢复：其它模块持有同一 dict 引用，不能重绑
        for d, orig in zip(
                (cat._standalone_cache, line_state._LINE_SPEED,
                 probe._SEG_OK_CACHE, probe._SEG_TEE,
                 item_routes._ITEM_LIST_CACHE,
                 viewer_acl._MEDIADB_LIST_CACHE,
                 pansou._PANSOU_SEARCH_CACHE, pansou._PANSOU_STATE),
                saved):
            d.clear()
            d.update(orig)


def test_store_trim_memory_levels(tmp_path, monkeypatch):
    s = _store(tmp_path, monkeypatch)
    try:
        s.remember_merged([_brief("g1")])
        for i in range(10):
            s._detail_cache["cms:v%d" % i] = object()
            s._play["p%d" % i] = {"ts": time.time() + i}
        s._play["expired"] = {"ts": time.time() - 90000}
        out = s.trim_memory(1)
        assert out["detail_dropped"] == 5
        assert "expired" not in s._play and len(s._play) == 10
        assert "g1" in s._titles                     # 本体不动
        out = s.trim_memory(2)
        assert not s._detail_cache and len(s._play) == 5
    finally:
        s.close()


# ---------------- titles：真增量写 ----------------

def test_apply_changes_only_touches_changed_rows(tmp_path):
    db = tmp_path / "titles.db"
    titles_db.apply_changes(db, [("a", '{"t":1}', "o:a"),
                                 ("b", '{"t":2}', "o:b"),
                                 ("c", '{"t":3}', "o:c")], [])
    before = _seqs(db)
    titles_db.apply_changes(db, [("b", '{"t":22}', "o:b")], ["a"])
    after = _seqs(db)
    assert set(after) == {"b", "c"}
    assert after["c"] == before["c"]                 # 未变化行 seq 不动
    assert after["b"] > before["b"]                  # 变化行追加队尾
    rows = {k: b for k, b, _ in titles_db.load_all(db)}
    assert json.loads(rows["b"])["t"] == 22


def test_apply_changes_cap_eviction_count_and_bytes(tmp_path):
    db = tmp_path / "titles.db"
    rows = [("k%d" % i, json.dumps({"t": "x" * 100}), "") for i in range(10)]
    result = titles_db.apply_changes(db, rows, [], max_n=4)
    assert sorted(result["evicted"]) == ["k%d" % i for i in range(6)]
    assert [k for k, _, _ in titles_db.load_all(db)] == \
        ["k6", "k7", "k8", "k9"]
    # 字节上限：预算 0.92*max_bytes，逐行约 108B，只留得下约 4 行
    result = titles_db.apply_changes(db, [], [], max_bytes=500)
    assert len(titles_db.load_all(db)) <= 4
    assert result["evicted"]


def test_apply_changes_vacuum_reclaims_freelist(tmp_path):
    db = tmp_path / "titles.db"
    big = json.dumps({"t": "x" * 4000})
    titles_db.apply_changes(
        db, [("k%d" % i, big, "") for i in range(400)], [])
    size_before = db.stat().st_size
    result = titles_db.apply_changes(
        db, [], ["k%d" % i for i in range(390)])
    assert result["vacuumed"] is True
    assert db.stat().st_size < size_before // 2
    assert len(titles_db.load_all(db)) == 10


def test_store_flush_only_serializes_changed(tmp_path, monkeypatch):
    s = _store(tmp_path, monkeypatch)
    try:
        s.remember_merged([_brief("g%d" % i) for i in range(50)])
        assert s.flush() is True
        seqs_before = _seqs(tmp_path / "titles.db")
        # 账本只存 (字节数, 16B 指纹)，不是第二份全量 JSON
        assert all(isinstance(v, tuple) and isinstance(v[0], int)
                   and isinstance(v[1], bytes) and len(v[1]) == 16
                   for v in s._persisted.values())

        dumps_calls = {"n": 0}
        orig_dumps = json.dumps

        def counting_dumps(*a, **kw):
            dumps_calls["n"] += 1
            return orig_dumps(*a, **kw)

        s.remember_merged([_brief("g7", title="T2")])
        monkeypatch.setattr(storemod.json, "dumps", counting_dumps)
        assert s.flush() is True
        monkeypatch.setattr(storemod.json, "dumps", orig_dumps)
        # 改 1 条只序列化个位数次，不再全量 50 条 dumps diff
        assert dumps_calls["n"] <= 3
        seqs_after = _seqs(tmp_path / "titles.db")
        assert seqs_after["g8"] == seqs_before["g8"]     # 未变化行不动
        assert seqs_after["g7"] > seqs_before["g7"]
        rows = {k: json.loads(b) for k, b, _ in
                titles_db.load_all(tmp_path / "titles.db")}
        assert rows["g7"]["title"] == "T2" and len(rows) == 50
    finally:
        s.close()


def test_store_flush_external_pop_and_inplace_mutation(tmp_path,
                                                        monkeypatch):
    s = _store(tmp_path, monkeypatch)
    try:
        s.remember_merged([_brief("g1"), _brief("g2"), _brief("g3")])
        assert s.flush() is True
        seqs_before = _seqs(tmp_path / "titles.db")
        # 外部直接 pop（强制刷新路径）+ 另一条变化触发落盘：
        # key 集差兜底删除 g1，不复活
        s._titles.pop("g1")
        s._orig.pop("g1", None)
        s.remember_merged([_brief("g2", title="T2")])
        assert s.flush() is True
        assert sorted(k for k, _, _ in
                      titles_db.load_all(tmp_path / "titles.db")) == \
            ["g2", "g3"]
        # 原地改 brief + 无参 _schedule_flush（时长记忆路径）：
        # 指纹对账只写变化行，g3 的 seq 不动
        s._titles["g2"]["duration"] = 123
        s._schedule_flush()
        assert s.flush() is True
        rows = {k: json.loads(b) for k, b, _ in
                titles_db.load_all(tmp_path / "titles.db")}
        assert rows["g2"]["duration"] == 123
        assert _seqs(tmp_path / "titles.db")["g3"] == seqs_before["g3"]
    finally:
        s.close()


def test_store_flush_rebuilds_deleted_db(tmp_path, monkeypatch):
    s = _store(tmp_path, monkeypatch)
    try:
        s.remember_merged([_brief("g1"), _brief("g2")])
        assert s.flush() is True
        (tmp_path / "titles.db").unlink()
        s.remember_merged([_brief("g3")])
        assert s.flush() is True
        assert sorted(k for k, _, _ in
                      titles_db.load_all(tmp_path / "titles.db")) == \
            ["g1", "g2", "g3"]       # 账本失效全量重建，不只写 g3
    finally:
        s.close()


def test_store_flush_byte_cap_evicts_oldest(tmp_path, monkeypatch):
    # 每条 brief 约 150B，字节预算约 460B：只留最新几条
    s = _store(tmp_path, monkeypatch, cfg=(4000, 500, 60.0))
    try:
        s.remember_merged([_brief("g%d" % i) for i in range(10)])
        assert s.flush() is True
        keys = [k for k, _, _ in titles_db.load_all(tmp_path / "titles.db")]
        assert keys and keys[-1] == "g9" and "g0" not in keys
        # 账本含淘汰行指纹（防下轮振荡重插），db 行 = 账本 - 淘汰
        assert set(keys) == set(s._persisted) - s._evicted_keys
        assert len(s._titles) == 10              # 内存不动
    finally:
        s.close()


# ---------------- sourcehealth：衰减 ----------------

def test_health_decay_recovers_slow_source():
    sourcehealth._STATS.pop("slow-src", None)   # 隔离存量 state 锚点
    t0 = 1_000_000.0
    for _ in range(20):
        sourcehealth.record("slow-src", True, 20.0, now=t0)
    assert sourcehealth.weight("slow-src", now=t0)[0] == 1   # 慢源等级
    t1 = t0 + 3 * sourcehealth.HALF_LIFE
    # 闲置 3 个半衰期：有效样本 20->2.5，等级自动放松
    assert sourcehealth.stats("slow-src", now=t1)["samples"] == 2
    assert sourcehealth.weight("slow-src", now=t1)[0] == 0
    # 变快后新样本权重相对旧账大，平均延迟快速回落（无衰减时
    # 20 条 20s 旧账会把 3 条 0.2s 新样本平均仍压在 17s+）
    for _ in range(3):
        sourcehealth.record("slow-src", True, 0.2, now=t1)
    avg = sourcehealth.weight("slow-src", now=t1)[1]
    assert avg < 10.0


def test_health_decay_both_levels_independent():
    sourcehealth._STATS.pop("dual-src", None)   # 隔离存量 state 锚点
    t0 = 1_000_000.0
    for _ in range(20):
        sourcehealth.record("dual-src", False, 1.0, now=t0)
        sourcehealth.record("dual-src", True, 0.5, level="stream",
                            now=t0)
    t1 = t0 + 6 * sourcehealth.HALF_LIFE
    # 搜索级旧账衰减殆尽回中性；取流级同样衰减但互不串扰
    assert sourcehealth.weight("dual-src", now=t1) == (1, 5.0, 1.0)
    assert sourcehealth.weight("dual-src", now=t1, level="stream") == \
        (1, 5.0, 1.0)
    assert sourcehealth.display_grade("dual-src", now=t1) is None
    # 新样本只刷新本级锚点，另一级继续衰减
    sourcehealth.record("dual-src", True, 0.3, now=t1)
    assert sourcehealth.weight("dual-src", now=t1)[0] == 0
    assert sourcehealth.weight("dual-src", now=t1, level="stream") == \
        (1, 5.0, 1.0)


def test_health_old_data_compat_no_instant_wipe(tmp_path, monkeypatch):
    # 旧数据无 updated_at 且 last_ok 是远古时间：升级不清零权重
    old = {"legacy": {"n": 10, "ok": 9, "lat": 5.0, "fails": 0,
                      "last_ok": 1.0, "last_fail": 0.0, "dead_until": 0.0}}
    path = tmp_path / "source_health.json"
    path.write_text(json.dumps(old), encoding="utf-8")
    monkeypatch.setattr(sourcehealth, "_STATE_PATH", str(path))
    loaded = sourcehealth._load()
    assert loaded["legacy"]["updated_at"] > 1.0
    with sourcehealth._LOCK:
        sourcehealth._STATS["legacy"] = loaded["legacy"]
    st = sourcehealth.stats("legacy")
    assert st["samples"] == 10 and st["success_rate"] == 0.9
    # 落盘再读回：锚点持久化，衰减不因重启重置
    sourcehealth.flush()
    reloaded = sourcehealth._load()
    assert reloaded["legacy"]["updated_at"] == \
        loaded["legacy"]["updated_at"]


def test_health_dead_cooldown_not_decayed():
    t0 = 1_000_000.0
    for _ in range(sourcehealth.DEAD_FAILS):
        sourcehealth.record("dead-src2", False, 1.0, now=t0)
    assert sourcehealth.is_dead("dead-src2", now=t0 + 60)
    assert sourcehealth.weight("dead-src2", now=t0 + 60)[0] == 3
    # 冷却到期后可试探（衰减不延长也不缩短冷却）
    assert not sourcehealth.is_dead(
        "dead-src2", now=t0 + sourcehealth.DEAD_COOLDOWN + 1)
