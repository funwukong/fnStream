"""资源站列表后端：失败原因/质量状态/选中测活/清理死源/置顶标签/
重复检测/导出导入 source_meta 回归。"""
from __future__ import annotations

import asyncio
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import admin_config  # noqa: E402
import admin_import  # noqa: E402
import admin_source  # noqa: E402
import admin_status  # noqa: E402
import app as appmod  # noqa: E402
import config as cfgmod  # noqa: E402
import providers  # noqa: E402
import source_probe  # noqa: E402
import sourcehealth  # noqa: E402


class _FakeRequest:
    def __init__(self, body):
        self._body = body
        self.headers = {}
        self.cookies = {}

    async def json(self):
        return self._body


def _src(sid, enabled=True, builtin=False, api=None, name=None):
    return {"id": sid, "name": name or sid, "enabled": enabled,
            "builtin": builtin, "standalone": False,
            "api": api or f"https://{sid}.example.com/api.php"}


def _set_sources(sources, **cfg):
    c = appmod.config
    c._cfg["sources"] = [dict(s) for s in sources]
    c._cfg.setdefault("source_pinned", [])
    c._cfg.setdefault("source_tags", {})
    for k, v in cfg.items():
        c._cfg[k] = v
    return c


# ---------------------------------------------------------- 1 失败原因

def test_record_reason_truncate_and_success_keeps_history():
    long_reason = "连不上" * 100
    sourcehealth.record("s1", False, 1.0, now=1000.0, reason=long_reason)
    st = sourcehealth.stats("s1", now=1000.0)
    assert st["last_fail_reason"] == long_reason[:160]
    assert st["last_fail"] == 1000.0 and st["last_ok"] == 0
    # 成功不清历史失败原因，靠 last_ok > last_fail 区分已恢复
    sourcehealth.record("s1", True, 0.5, now=2000.0)
    st = sourcehealth.stats("s1", now=2000.0)
    assert st["last_fail_reason"] == long_reason[:160]
    assert st["last_ok"] == 2000.0 and st["last_fail"] == 1000.0
    # 取流级独立存原因，不串搜索级
    sourcehealth.record("s1", False, level="stream", now=3000.0,
                        reason="取流 403")
    st = sourcehealth.stats("s1", now=3000.0)
    assert st["stream_last_fail_reason"] == "取流 403"
    assert st["last_fail_reason"] == long_reason[:160]
    snap = sourcehealth.snapshot()
    assert snap["s1"]["last_fail_reason"] == long_reason[:160]
    assert snap["s1"]["stream_last_fail_reason"] == "取流 403"
    # 无 reason 的失败不抹掉已有原因
    sourcehealth.record("s1", False, now=4000.0)
    assert sourcehealth.stats("s1", now=4000.0)["last_fail_reason"] \
        == long_reason[:160]


def test_source_probe_records_fail_reason(monkeypatch):
    async def fake_dead(source):
        return {"alive": False, "ok": True, "elapsed_ms": 10, "count": 0,
                "error": "ConnectError", "reason": "连接超时", "hit": "",
                "tried": []}
    monkeypatch.setattr(source_probe, "_probe_impl", fake_dead)

    async def run():
        await source_probe.start([_src("p1")], concurrency=1, limit=0,
                                 disable_sink=None)
        await source_probe.wait()
    asyncio.run(run())
    assert sourcehealth.stats("p1")["last_fail_reason"] == "连接超时"


def test_health_check_records_fail_reason(monkeypatch):
    _set_sources([_src("h1")])

    async def fake_probe(s):
        return {"alive": False, "ok": True, "elapsed_ms": 5, "count": 0,
                "error": "", "reason": "搜不到任何结果", "hit": "",
                "tried": [], "status": 200, "sample": ""}
    monkeypatch.setattr(providers, "probe_any_source", fake_probe)
    r = asyncio.run(admin_source.ext_source_health_check(_FakeRequest(
        {"auto_disable": False, "auto_disable_risk": False})))
    assert r["code"] == 0
    assert sourcehealth.stats("h1")["last_fail_reason"] == "搜不到任何结果"


# ---------------------------------------------------------- 2 source-quality

def test_source_quality_status_fails_pinned_tags():
    _set_sources(
        [_src("ok1"), _src("dead1"), _src("off1", enabled=False),
         _src("new1")],
        source_pinned=["ok1"], source_tags={"ok1": ["高清", "备用"]})
    for _ in range(3):
        sourcehealth.record("ok1", True, 0.2)
    for _ in range(3):
        sourcehealth.record("dead1", False, 1.0, reason="DNS 失败")
    r = asyncio.run(admin_status.ext_source_quality())
    rows = {x["id"]: x for x in r["data"]["sources"]}
    assert rows["ok1"]["status"] == "ok"
    assert rows["ok1"]["pinned"] is True
    assert rows["ok1"]["tags"] == ["高清", "备用"]
    assert rows["dead1"]["status"] == "dead"
    assert rows["dead1"]["fails"] == 3
    assert rows["dead1"]["last_fail"] > 0
    assert rows["dead1"]["last_fail_reason"] == "DNS 失败"
    assert rows["dead1"]["pinned"] is False and rows["dead1"]["tags"] == []
    assert rows["off1"]["status"] == "disabled"
    assert rows["new1"]["status"] == "unknown"
    # 旧字段兼容
    for row in rows.values():
        for k in ("label", "score", "cls", "grade", "samples",
                  "success_rate", "avg_latency", "last_ok", "dead_until",
                  "dead_count", "priority", "enabled"):
            assert k in row


# ---------------------------------------------------------- 3 选中测活

def test_probe_start_ids_selected_no_disable(monkeypatch):
    _set_sources([_src("a"), _src("b"), _src("c")])
    captured = {}

    async def fake_start(targets, concurrency=4, limit=0,
                         disable_sink=None):
        captured.update(targets=[t["id"] for t in targets],
                        concurrency=concurrency, sink=disable_sink)
        return {"running": True, "total": len(targets)}
    monkeypatch.setattr(source_probe, "start", fake_start)
    r = asyncio.run(admin_source.ext_source_probe_start(_FakeRequest(
        {"ids": ["c", "a", "c", "ghost"], "concurrency": 99})))
    assert r["code"] == 0
    assert captured["targets"] == ["c", "a"]       # ids 顺序、去重、忽略未知
    assert captured["sink"] is None                # 绝不删除/停用
    assert captured["concurrency"] == 8            # 限并发 1-8
    r = asyncio.run(admin_source.ext_source_probe_start(
        _FakeRequest({"ids": []})))
    assert r.status_code == 400
    r = asyncio.run(admin_source.ext_source_probe_start(
        _FakeRequest({"ids": "a"})))
    assert r.status_code == 400


# ---------------------------------------------------------- 4 清理死源

def test_cleanup_dead_with_ids(monkeypatch):
    c = _set_sources([_src("a"), _src("b", enabled=False),
                      _src("builtin1", builtin=True)])
    refreshed = []
    monkeypatch.setattr(admin_source, "_schedule_routes_refresh",
                        lambda: refreshed.append(1))
    monkeypatch.setattr(appmod, "_agg_cache_clear",
                        lambda: refreshed.append(2))
    r = asyncio.run(admin_source.ext_source_cleanup_dead(_FakeRequest(
        {"ids": ["a", "b", "ghost", "builtin1"]})))
    data = r["data"]
    assert data["done"] == ["a", "builtin1"]
    assert data["skipped"] == ["b", "ghost"]
    assert data["dead"] == [
        {"id": "a", "name": "a", "builtin": False},
        {"id": "builtin1", "name": "builtin1", "builtin": True}]
    enabled = {s["id"]: s["enabled"] for s in c.all_sources()}
    assert enabled == {"a": False, "b": False, "builtin1": False}
    assert len(c.all_sources()) == 3               # 只停用不删除
    assert refreshed == [2, 1]                     # 清缓存 + 调度刷新


def test_cleanup_dead_no_ids_uses_healthcheck(monkeypatch):
    c = _set_sources([_src("ok1"), _src("dead1"), _src("new1"),
                      _src("offdead", enabled=False)])
    monkeypatch.setattr(admin_source, "_schedule_routes_refresh",
                        lambda: None)
    monkeypatch.setattr(appmod, "_agg_cache_clear", lambda: None)
    for _ in range(3):
        sourcehealth.record("ok1", True, 0.2)
        sourcehealth.record("dead1", False, 1.0, reason="x")
        sourcehealth.record("offdead", False, 1.0, reason="x")
    r = asyncio.run(admin_source.ext_source_cleanup_dead(_FakeRequest({})))
    assert r["data"]["done"] == ["dead1"]
    assert [d["id"] for d in r["data"]["dead"]] == ["dead1"]
    enabled = {s["id"]: s["enabled"] for s in c.all_sources()}
    assert enabled["ok1"] and enabled["new1"] and not enabled["dead1"]
    # ids=[] 无选中：不动任何源（防误清）
    r = asyncio.run(admin_source.ext_source_cleanup_dead(
        _FakeRequest({"ids": []})))
    assert r["data"] == {"done": [], "skipped": [], "dead": []}


# ---------------------------------------------------------- 5 置顶/标签配置

def test_defaults_and_admin_config_validation():
    assert cfgmod.DEFAULTS["source_pinned"] == []
    assert cfgmod.DEFAULTS["source_tags"] == {}
    c = _set_sources([_src("a"), _src("b")])
    r = asyncio.run(admin_config.ext_set_config(_FakeRequest({
        "source_pinned": ["b", "ghost", "b", "a"],
        "source_tags": {
            "a": [" 高清 ", "高清", "", "x" * 30] + [f"t{i}" for i in range(9)],
            "ghost": ["x"], "b": "notalist"},
    })))
    assert r["code"] == 0
    assert c.read("source_pinned") == ["b", "a"]
    tags = c.read("source_tags")
    assert set(tags) == {"a"}
    assert tags["a"][:2] == ["高清", "x" * 24]
    assert len(tags["a"]) == 8
    # 非法形态回落空，不落脏数据
    asyncio.run(admin_config.ext_set_config(_FakeRequest(
        {"source_pinned": "a", "source_tags": ["a"]})))
    assert c.read("source_pinned") == [] and c.read("source_tags") == {}


def _title(provider, name):
    ep = providers.Episode(title="第1集", url="https://x.example.com/1.m3u8",
                           direct=True)
    return providers.OnlineTitle(
        provider=provider, vod_id=name, title=name, type_name="电影",
        year="2024", area="", updated="", remarks="", score="",
        poster="", overview="", actor="", director="",
        sources={"线路1": [ep]})


def test_aggregate_pinned_first_both_modes(monkeypatch):
    import aggregate_search
    _set_sources([_src("pin1"), _src("pin2"), _src("other")],
                 source_pinned=["pin2", "pin1"],
                 source_user_order=["other", "pin1", "pin2"],
                 source_priority={"other": 100})
    titles = [_title("other", "丙片"), _title("pin1", "甲片"),
              _title("pin2", "乙片")]

    async def fake_search_all(keyword, sources, **kw):
        return list(titles)
    monkeypatch.setattr(providers, "search_all", fake_search_all)
    monkeypatch.setattr(appmod.store, "remember_merged",
                        lambda briefs: briefs)
    for mode in ("auto", "user"):
        appmod.config._cfg["source_sort_mode"] = mode
        briefs = asyncio.run(
            aggregate_search.__aggregate_briefs_inner("片"))
        assert [b["title"] for b in briefs] == ["乙片", "甲片", "丙片"], mode


# ---------------------------------------------------------- 6 重复检测

def test_duplicate_groups_exact_and_host():
    sources = [
        _src("a", api="HTTPS://Example.COM:443/api.php/"),
        _src("b", api="https://example.com/api.php"),
        _src("c", api="https://example.com/other.php"),
        _src("d", api="http://example.com:80/api.php"),
        _src("e", api="https://solo.example.com/api.php"),
        _src("f", enabled=False, api="https://solo.example.com/api.php/"),
        _src("g", api="idj://abc"),
    ]
    groups = admin_source.duplicate_groups(
        sources, grades={"a": 3, "b": 0, "e": 3, "f": 0})
    exact = [g for g in groups if g["kind"] == "exact"]
    host = [g for g in groups if g["kind"] == "host"]
    assert [g["ids"] for g in exact] == [["a", "b"], ["e", "f"]]
    # keep：启用优先于 grade（f grade 低但已停用，保 e）；
    # 同启用时 grade 低优先（保 b 不保 a）
    assert exact[0]["keep_id"] == "b"
    assert exact[0]["disable_ids"] == ["a"]
    assert exact[1]["keep_id"] == "e"
    assert len(host) == 1
    assert host[0]["key"] == "example.com"
    assert host[0]["ids"] == ["a", "b", "c", "d"]
    assert host[0]["keep_id"] == "b"
    assert host[0]["names"] and host[0]["apis"]


def test_duplicates_endpoint(monkeypatch):
    _set_sources([_src("a", api="https://x.example.com/api.php"),
                  _src("b", api="https://x.example.com/api.php/")])
    r = asyncio.run(admin_source.ext_source_duplicates(_FakeRequest({})))
    assert r["code"] == 0
    groups = r["data"]["groups"]
    assert len(groups) == 1 and groups[0]["kind"] == "exact"
    assert groups[0]["keep_id"] == "a"            # grade 相同按列表序


# ---------------------------------------------------------- 7 导出/导入 meta

def test_export_import_source_meta_roundtrip():
    c = _set_sources([_src("a"), _src("b")],
                     source_pinned=["b"], source_tags={"a": ["高清"]},
                     source_user_order=["b", "a"], source_sort_mode="user",
                     source_priority={"a": 5})
    r = asyncio.run(admin_source.ext_source_export())
    meta = r["data"]["source_meta"]
    assert meta == {"pinned": ["b"], "tags": {"a": ["高清"]},
                    "user_order": ["b", "a"], "sort_mode": "user",
                    "priority": {"a": 5}}
    # 清空后从 data 内 meta 导入恢复（未知 id 过滤）
    c._cfg.update(source_pinned=[], source_tags={}, source_user_order=[],
                  source_sort_mode="auto", source_priority={})
    meta2 = dict(meta, pinned=["b", "ghost"])
    r = asyncio.run(admin_import.ext_source_import_file(_FakeRequest(
        {"data": {"sources": [], "source_meta": meta2}})))
    assert r["data"]["meta"]["pinned"] == 1
    assert r["data"]["meta"]["tags"] == 1
    assert r["data"]["meta"]["user_order"] == 2
    assert r["data"]["meta"]["priority"] == 1
    assert r["data"]["meta"]["sort_mode"] == "user"
    assert c.read("source_pinned") == ["b"]
    assert c.read("source_tags") == {"a": ["高清"]}
    assert c.read("source_user_order") == ["b", "a"]
    assert c.read("source_sort_mode") == "user"
    assert c.read("source_priority") == {"a": 5}
    # 顶层 meta 同样接受；旧文件无 meta 兼容且不动现有 meta
    r = asyncio.run(admin_import.ext_source_import_file(_FakeRequest(
        {"sources": [], "source_meta": {"pinned": ["a"]}})))
    assert r["data"]["meta"]["pinned"] == 1
    assert c.read("source_pinned") == ["a"]
    assert c.read("source_tags") == {"a": ["高清"]}
    r = asyncio.run(admin_import.ext_source_import_file(_FakeRequest(
        {"sources": []})))
    assert r["data"]["meta"]["pinned"] == 0
    assert r["data"]["meta"]["sort_mode"] is None
    assert c.read("source_pinned") == ["a"]


def test_aggregate_user_drag_order_first_is_priority(monkeypatch):
    """拖拽序首位搜索最优先（旧实现 reverse 下序号大者优先，方向反了）。"""
    import aggregate_search
    _set_sources([_src("a"), _src("b"), _src("c")],
                 source_pinned=[], source_sort_mode="user",
                 source_user_order=["b", "a"])
    titles = [_title("a", "甲片"), _title("b", "乙片"), _title("c", "丙片")]

    async def fake_search_all(keyword, sources, **kw):
        return list(titles)
    monkeypatch.setattr(providers, "search_all", fake_search_all)
    monkeypatch.setattr(appmod.store, "remember_merged",
                        lambda briefs: briefs)
    briefs = asyncio.run(aggregate_search.__aggregate_briefs_inner("片"))
    assert [b["title"] for b in briefs][:2] == ["乙片", "甲片"]
