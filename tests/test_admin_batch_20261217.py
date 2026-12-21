"""管理台批次（2026-12-17 池田确认）：一键测试含未装/不删除/延时
排序/启用置顶/新上传置底/资源站管理 idj-guoapp + 七项建议
（延时持久化、失败原因、批量、搜索过滤、失败自动复测、
独立库入口统一、新标记）。"""
from __future__ import annotations

import asyncio
import json
import subprocess
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
HTML = (ROOT / "proxy" / "assets" / "admin.html").read_text(encoding="utf-8")


def _isolate(monkeypatch, tmp_path):
    import idj
    monkeypatch.setattr(idj, "_SUB_DIR", str(tmp_path / "sub"))
    monkeypatch.setattr(idj, "_REG", str(tmp_path / "sub" / "plugins.json"))
    idj._HEALTH_CACHE = None
    idj._HEALTH_WRITTEN_AT.clear()
    return idj


# ---------------------------------------------------------- 排序（实跑 JS）

def test_sort_order_enabled_top_new_bottom_failed_last():
    start = HTML.index("function subTier(r)")
    end = HTML.index("function subFiltered()")
    js = HTML[start:end] + """
const H=(ok,ms)=>({ok,ms});
const rows=[
 {name:"failEnabled",installed:true,enabled:true,health:H(false,10)},
 {name:"newOld",installed:true,enabled:false,isNew:true,installedAt:100,health:H(true,50)},
 {name:"uninstOk",installed:false,enabled:false,health:H(true,30)},
 {name:"enSlow",installed:true,enabled:true,health:H(true,900)},
 {name:"disOk",installed:true,enabled:false,health:H(true,20)},
 {name:"newNew",installed:true,enabled:false,isNew:true,installedAt:200},
 {name:"enFast",installed:true,enabled:true,health:H(true,100)},
 {name:"enUnprobed",installed:true,enabled:true},
 {name:"disUnprobed",installed:true,enabled:false},
 {name:"uninstUnprobed",installed:false,enabled:false},
 {name:"failDis",installed:true,enabled:false,health:H(false,5)},
 {name:"failUninst",installed:false,enabled:false,health:H(false,1)},
 {name:"newEnabled",installed:true,enabled:true,isNew:true,health:H(true,50)},
];
console.log(subSortRows(rows).map(r=>r.name).join(","));
"""
    out = subprocess.run(["node", "-e", js], capture_output=True,
                         text=True, timeout=30)
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip().split(",") == [
        "newEnabled", "enFast", "enSlow",      # 启用延时升序置顶
        "enUnprobed",                          # 启用未探测
        "disOk", "disUnprobed",                # 未启用延时/未探测
        "uninstOk", "uninstUnprobed",          # 未安装
        "newNew", "newOld",                    # 新上传置底段（新→旧）
        "failEnabled", "failDis", "failUninst",  # 失败最后
    ]


def test_ui_controls_present():
    for token in ("批量启用", "批量停用", "批量删除", "批量设独立库",
                  "只看失败", "只看新上传", 'class="subPick"',
                  "function subBulk(action)", "/v/api/ext/sub/bulk",
                  "新</span>", "失败·", "未装·文件可达",
                  "10 分钟后自动复测", "测延时"):
        assert token in HTML, token
    # 一键测试无确认弹窗
    seg = HTML[HTML.index("async function idjHealthProbe()"):]
    seg = seg[:seg.index("\n}")]
    assert "confirm(" not in seg
    seg2 = HTML[HTML.index("async function subHealthOne"):]
    seg2 = seg2[:seg2.index("async function guoUpdateOne")]
    assert "confirm(" not in seg2


# ---------------------------------------------------------- 失败原因/持久化

def test_failure_reason_classes():
    import idj
    assert idj.failure_reason("请求超时") == "超时"
    assert idj.failure_reason("HTTP 403 Forbidden") == "403 拦截"
    assert idj.failure_reason("home 无数据（0 条）") == "空数据"
    assert idj.failure_reason("x", count=0) == "空数据"
    assert idj.failure_reason("不是合法 JSON") == "解析失败"
    assert idj.failure_reason("boom") == "其它失败"


def test_health_persisted_with_reason_and_retest(monkeypatch, tmp_path):
    idj = _isolate(monkeypatch, tmp_path)
    idj._record_health("k1", False, 123, "HTTP 403", "search")
    idj.flush_health()
    data = json.loads(Path(idj._health_path()).read_text(encoding="utf-8"))
    assert data["k1"]["ms"] == 123 and data["k1"]["reason"] == "403 拦截"
    assert data["k1"]["next_retest_at"] > data["k1"]["at"]
    # 模拟重启：清缓存后从盘读回
    idj._HEALTH_CACHE = None
    assert idj.health_snapshot()["k1"]["reason"] == "403 拦截"
    idj._record_health("k1", True, 50, "", "search")
    idj.flush_health()
    data = json.loads(Path(idj._health_path()).read_text(encoding="utf-8"))
    assert data["k1"]["next_retest_at"] == 0
    idj._HEALTH_CACHE = None


def test_probe_workers_leave_foreground(monkeypatch):
    import drpy
    import idj
    monkeypatch.setattr(drpy, "pool_size", lambda: 4)
    assert idj.probe_workers(100) == 3
    monkeypatch.setattr(drpy, "pool_size", lambda: 2)
    assert idj.probe_workers(100) == 1
    monkeypatch.setattr(drpy, "pool_size", lambda: 8)
    assert idj.probe_workers(100) == 4
    assert idj.probe_workers(1) == 1


# ---------------------------------------------------------- 未安装检测

def test_catalog_probe_uninstalled_persisted(monkeypatch, tmp_path):
    import guoapp
    import idj
    monkeypatch.setattr(guoapp, "_STATE_DIR", str(tmp_path))
    monkeypatch.setattr(guoapp, "_installed", lambda: {})
    monkeypatch.setattr(guoapp, "_read_catalog", lambda: {"subs": {
        "u": {"modules": [
            {"id": "a", "name": "甲", "manifest_url": "https://x/a.json"},
            {"id": "b", "name": "乙", "manifest_url": "https://x/b.json"},
        ]}}})

    def fake_dl(url, timeout=15.0):
        assert timeout == 8.0
        if url.endswith("a.json"):
            return b'{"id":"a"}'
        raise ValueError("下载失败 HTTP 403")

    monkeypatch.setattr(idj, "_download_bytes", fake_dl)
    out = guoapp.catalog_probe()
    rows = {r["id"]: r for r in out["results"]}
    assert rows["a"]["ok"] is True and rows["a"]["installed"] is False
    assert rows["b"]["ok"] is False and rows["b"]["reason"] == "403 拦截"
    saved = guoapp.catalog_health()
    assert saved["a"]["ok"] is True and saved["b"]["reason"] == "403 拦截"
    # status 未装行带检测结果
    monkeypatch.setattr(guoapp, "sync_live_source", lambda: {})
    monkeypatch.setattr(idj, "health_snapshot", lambda: {})
    mods = {m["id"]: m for m in guoapp.status()["modules"]}
    assert mods["a"]["health"]["ok"] is True
    assert mods["b"]["health"]["reason"] == "403 拦截"


def test_guoapp_probe_single_uninstalled(monkeypatch, tmp_path):
    import guoapp
    monkeypatch.setattr(guoapp, "_STATE_DIR", str(tmp_path))
    monkeypatch.setattr(guoapp, "_installed", lambda: {})
    monkeypatch.setattr(guoapp, "_read_catalog", lambda: {"subs": {
        "u": {"modules": [{"id": "a", "name": "甲",
                           "manifest_url": "https://x/a.json"}]}}})
    monkeypatch.setattr(guoapp, "_probe_catalog_entry",
                        lambda e, timeout=8.0: {
                            "id": "a", "key": "", "name": "甲",
                            "installed": False, "enabled": False,
                            "standalone": False, "ok": True, "ms": 12,
                            "count": 0, "error": "", "reason": "",
                            "transient": False})
    out = guoapp.health_probe(["a", "nope"])
    assert out["results"][0]["ok"] is True
    assert out["results"][0]["installed"] is False
    assert out["skipped"] == ["nope"]


# ---------------------------------------------------------- 新标记

def test_new_flag_lifecycle(monkeypatch, tmp_path):
    idj = _isolate(monkeypatch, tmp_path)
    monkeypatch.setattr(idj, "_config_idj_rows", lambda: {})
    monkeypatch.setattr(idj, "_register_in_config", lambda *a: None)
    import base64
    import hashlib
    src = "export default {home(){return {items:[{id:'1'}]}}};"
    h = "sha256-" + base64.b64encode(
        hashlib.sha256(src.encode()).digest()).decode()
    bundle = {"manifest": {"schema": 1, "id": "com.idj.new",
                           "name": "新插件", "version": "1.0.0",
                           "type": "video", "entry": "main.js",
                           "permissions": {"http": ["example.test"]},
                           "integrity": {"files": {"main.js": h}}},
              "files": {"main.js": src}}
    item = idj.import_bundle(json.dumps(bundle))[0]
    row = idj.remote_status()[0]
    assert row["is_new"] is True and row["enabled"] is False
    # 启用后标记消失
    monkeypatch.setattr(idj, "_config_idj_rows",
                        lambda: {"idj-" + item["key"]: {"enabled": True}})
    assert idj.set_remote_enabled(item["key"], True) is True
    assert idj.remote_status()[0]["is_new"] is False
    idj._HEALTH_CACHE = None


# ---------------------------------------------------------- 批量/复测/资源站

def test_sub_bulk_actions(monkeypatch):
    import admin_api
    import guoapp
    import idj
    calls = []
    monkeypatch.setattr(idj, "set_remote_enabled",
                        lambda k, on: calls.append(("en", k, on)) or True)
    monkeypatch.setattr(guoapp, "set_enabled",
                        lambda i, on: calls.append(("guo", i, on)) or True)
    monkeypatch.setattr(idj, "remove_remote",
                        lambda k: calls.append(("del", k)) or True)
    import admin_idj
    monkeypatch.setattr(admin_idj, "_forget_deleted_idj_sources",
                        lambda keys: calls.append(("forget", tuple(keys))))
    monkeypatch.setattr(admin_idj, "_sync_guoapp_live_source", lambda: None)
    import app as appmod
    monkeypatch.setattr(appmod, "_schedule_routes_refresh", lambda: None)

    def req(body):
        return SimpleNamespace(json=lambda: asyncio.sleep(0, result=body))

    out = asyncio.run(admin_api.ext_sub_bulk(req({
        "action": "enable",
        "items": [{"kind": "idj", "key": "k1", "name": "甲"},
                  {"kind": "guoapp", "key": "k2", "guo_id": "g1",
                   "name": "乙"}]})))
    assert out["data"]["done"] == 2 and out["data"]["failed"] == []
    assert ("en", "k1", True) in calls and ("guo", "g1", True) in calls
    out = asyncio.run(admin_api.ext_sub_bulk(req({
        "action": "delete",
        "items": [{"kind": "idj", "key": "k1", "name": "甲"}]})))
    assert out["data"]["done"] == 1
    assert ("forget", ("k1",)) in calls
    out = asyncio.run(admin_api.ext_sub_bulk(req({
        "action": "bogus", "items": []})))
    assert out.status_code == 400


def test_failed_retest_scheduled_once(monkeypatch):
    import admin_api
    import app as appmod
    import idj
    state = SimpleNamespace()
    monkeypatch.setattr(appmod, "app", SimpleNamespace(state=state))
    tasks = []

    def fake_managed(coro, name=""):
        tasks.append(name)
        return asyncio.ensure_future(coro)

    monkeypatch.setattr(appmod, "_managed_task", fake_managed)
    probed = []
    monkeypatch.setattr(idj, "health_probe",
                        lambda keys, budget=0: probed.append(list(keys)) or
                        {"ok_count": 1, "fail_count": 0})

    async def run():
        assert admin_api._schedule_failed_retest(["k1"], delay=0) == 1
        assert admin_api._schedule_failed_retest(["k1"], delay=0) == 0
        await asyncio.sleep(0.2)

    asyncio.run(run())
    assert probed == [["k1"]] and tasks == ["idj-failed-retest"]


def test_resource_site_test_dispatches_idj(monkeypatch):
    import admin_api
    import app as appmod
    import idj
    src = {"id": "idj-k1", "kind": "idj", "engine": "guoapp",
           "api": "idj://k1", "_script_key": "k1", "name": "模块"}
    monkeypatch.setattr(appmod.config, "all_sources", lambda: [src])
    monkeypatch.setattr(idj, "health_probe", lambda keys: {
        "results": [{"key": "k1", "ok": True, "ms": 88, "count": 3,
                     "error": "", "reason": ""}]})
    req = SimpleNamespace(json=lambda: asyncio.sleep(
        0, result={"id": "idj-k1"}))
    out = asyncio.run(admin_api.ext_source_test(req))
    assert out["data"]["ok"] is True
    assert out["data"]["elapsed_ms"] == 88
    assert out["data"]["count"] == 3


def test_one_click_includes_uninstalled(monkeypatch):
    import admin_api
    import guoapp
    import idj
    monkeypatch.setattr(idj, "health_probe",
                        lambda keys, progress=None, stop=None, budget=0: {
                            "results": [{"key": "k1", "name": "已装",
                                         "ok": True, "ms": 10}],
                            "skipped": [], "ok_count": 1,
                            "fail_count": 0})
    monkeypatch.setattr(guoapp, "catalog_probe", lambda: {
        "results": [{"id": "g1", "key": "", "name": "未装",
                     "ok": False, "ms": 20, "reason": "超时",
                     "installed": False}],
        "skipped": [], "ok_count": 0, "fail_count": 1})
    import admin_idj
    monkeypatch.setattr(admin_idj, "_schedule_failed_retest",
                        lambda keys: 0)
    status = {"state": "running", "done": 0, "total": 0}
    result = asyncio.run(admin_api._run_idj_probe(
        None, status, False, True))
    assert status["uninstalled_count"] == 1
    assert status["ok_count"] == 1 and status["fail_count"] == 1
    assert [r["name"] for r in result["results"]] == ["已装", "未装"]
    assert "deleted" not in result
