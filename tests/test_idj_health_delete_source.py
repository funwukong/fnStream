"""修 bug「idj健康检查失败插件残留难管理」+「idj来源与更新状态无法识别」。

健康：单独测与一键同口径删真失败；拥堵/超时、未启用、未装、跳过、
健康正常不删；删除同步 registry/脚本/健康/config/独立库缓存。
来源：idj 记录来源订阅/线路，存量无记录不编造；guoapp 更新状态
与 24 小时检测同口径。
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
HTML = (ROOT / "proxy" / "assets" / "admin.html").read_text(encoding="utf-8")


def _bundle(version="1.0.0", pid="com.idj.test.x", name="测试插件"):
    src = "export default {home(){return {items:[{id:'1'}]}}};"
    h = "sha256-" + base64.b64encode(
        hashlib.sha256(src.encode()).digest()).decode()
    return {"manifest": {"schema": 1, "id": pid, "name": name,
                         "version": version, "type": "video",
                         "entry": "main.js",
                         "permissions": {"http": ["example.test"]},
                         "integrity": {"files": {"main.js": h}}},
            "files": {"main.js": src}}


def _isolate_idj(monkeypatch, tmp_path):
    import idj
    monkeypatch.setattr(idj, "_SUB_DIR", str(tmp_path / "sub"))
    monkeypatch.setattr(idj, "_REG", str(tmp_path / "sub" / "plugins.json"))
    idj._HEALTH_CACHE = None
    idj._HEALTH_WRITTEN_AT.clear()
    return idj


# --------------------------------------------------------------- 探测口径

def test_idj_probe_flags_transient_enabled_skipped(monkeypatch, tmp_path):
    idj = _isolate_idj(monkeypatch, tmp_path)
    idj._write_registry({
        "bad": {"name": "坏源", "enabled": True, "site": {}},
        "busy": {"name": "拥堵源", "enabled": True, "site": {}},
        "off": {"name": "未启用源", "enabled": False, "site": {}},
    })
    monkeypatch.setattr(idj, "_config_idj_rows", lambda: {
        "idj-bad": {"enabled": True, "standalone": True},
        "idj-busy": {"enabled": True},
        "idj-off": {"enabled": False},
    })

    def fake_search(source, *a, **k):
        key = source["_script_key"]
        if key == "busy":
            raise RuntimeError("sidecar 队列繁忙（等 2s 未轮到）")
        if key == "off":
            raise TimeoutError("drpy sidecar 超时")
        return {"items": []}  # 0 条真失败

    monkeypatch.setattr(idj, "search", fake_search)
    out = idj.health_probe(["bad", "busy", "off", "nope"])
    rows = {r["key"]: r for r in out["results"]}
    assert rows["bad"]["ok"] is False and rows["bad"]["transient"] is False
    assert rows["bad"]["enabled"] is True and rows["bad"]["standalone"] is True
    assert rows["busy"]["transient"] is True
    assert rows["off"]["transient"] is True and rows["off"]["enabled"] is False
    assert out["skipped"] == ["nope"]
    assert out["skipped_details"][0]["reason"] == "未安装，未删除"
    idj._HEALTH_CACHE = None


def test_guoapp_probe_flags_transient_and_key(monkeypatch):
    import guoapp
    import idj
    monkeypatch.setattr(guoapp, "_installed", lambda: {
        "alpha": {"key": "k-alpha", "name": "甲", "enabled": True,
                  "standalone": False},
        "beta": {"key": "k-beta", "name": "乙", "enabled": False,
                 "standalone": False},
    })

    def fake_home(source, timeout=None):
        if source["_script_key"] == "k-alpha":
            raise RuntimeError("请求超时：example.test")
        return {"items": []}

    monkeypatch.setattr(idj, "home", fake_home)
    monkeypatch.setattr(idj, "_record_health", lambda *a, **k: None)
    out = guoapp.health_probe(["alpha", "beta", "nope"])
    rows = {r["id"]: r for r in out["results"]}
    # 此前 guoapp 不标 transient，超时会被当真失败误删
    assert rows["alpha"]["transient"] is True
    assert rows["alpha"]["key"] == "k-alpha"
    assert rows["beta"]["transient"] is False
    assert rows["beta"]["enabled"] is False
    assert out["skipped_details"][0]["reason"] == "目录里没有，未删除"


# --------------------------------------------------------------- 删除判定

def _probe_result():
    return {"results": [
                {"key": "ok1", "name": "好源", "ok": True, "ms": 1,
                 "count": 2, "error": "", "transient": False},
                {"key": "bad1", "name": "坏源", "ok": False, "ms": 1,
                 "count": 0, "error": "search 无数据", "transient": False},
                {"key": "busy1", "name": "拥堵源", "ok": False, "ms": 1,
                 "count": 0, "error": "队列繁忙", "transient": True},
                {"key": "off1", "name": "未启用源", "ok": False, "ms": 1,
                 "count": 0, "error": "boom", "transient": False},
                {"key": "gone1", "name": "未装源", "ok": False, "ms": 1,
                 "count": 0, "error": "boom", "transient": False}],
            "skipped": ["skip1"],
            "skipped_details": [{"key": "skip1", "name": "跳过源",
                                 "reason": "探测预算到期或已取消跳过，未删除"}],
            "ok_count": 1, "fail_count": 4}


def test_delete_failed_matrix_only_enabled_real_failure(monkeypatch):
    import admin_api
    import idj
    monkeypatch.setattr(idj, "remote_status", lambda: [
        {"key": "ok1", "enabled": True},
        {"key": "bad1", "enabled": True},
        {"key": "busy1", "enabled": True},
        {"key": "off1", "enabled": False},
        # gone1 不在 registry = 未安装
    ])
    removed, forgotten = [], []
    monkeypatch.setattr(idj, "remove_remote",
                        lambda k: removed.append(k) or True)
    import admin_idj
    monkeypatch.setattr(admin_idj, "_forget_deleted_idj_sources",
                        lambda keys: forgotten.extend(keys))
    out = asyncio.run(admin_api._delete_failed_probe_results(_probe_result()))
    assert removed == ["bad1"] and forgotten == ["bad1"]
    assert out["deleted"] == ["坏源"] and out["deleted_count"] == 1
    reasons = {x["name"]: x["reason"] for x in out["retained"]}
    assert reasons == {
        "拥堵源": "拥堵或超时，未删除",
        "未启用源": "未启用，未删除",
        "未装源": "未安装，未删除",
        "跳过源": "探测预算到期或已取消跳过，未删除",
    }
    rows = {r["key"]: r for r in out["results"]}
    assert rows["bad1"]["deleted"] is True
    assert rows["ok1"]["retain_reason"] == "健康正常"
    assert rows["off1"]["deleted"] is False


def test_idj_endpoint_defaults_keep_and_explicit_delete(monkeypatch):
    import admin_api
    import app as appmod
    import idj
    monkeypatch.setattr(appmod, "app",
                        SimpleNamespace(state=SimpleNamespace()))
    budgets = []

    def fake_probe(keys, progress=None, stop=None, budget=90.0):
        budgets.append(budget)
        return _probe_result()

    removed = []
    monkeypatch.setattr(idj, "health_probe", fake_probe)
    monkeypatch.setattr(idj, "remote_status", lambda: [
        {"key": "bad1", "enabled": True},
        {"key": "off1", "enabled": False}])
    monkeypatch.setattr(idj, "remove_remote",
                        lambda k: removed.append(k) or True)
    import admin_idj
    monkeypatch.setattr(admin_idj, "_forget_deleted_idj_sources",
                        lambda keys: None)

    def req(body):
        return SimpleNamespace(
            json=lambda: asyncio.sleep(0, result=body))

    # 新口径：默认不删除（失败排最后）；预算按单项给足
    out = asyncio.run(admin_api.ext_idj_health_probe(
        req({"keys": ["bad1"]})))
    assert "deleted" not in out["data"] and removed == []
    assert budgets == [180.0]
    # 显式 true 才走旧自动删除判定
    out = asyncio.run(admin_api.ext_idj_health_probe(
        req({"keys": ["bad1"], "delete_failed": True})))
    assert out["data"]["deleted"] == ["坏源"] and removed == ["bad1"]


def test_guoapp_endpoint_defaults_keep_failed(monkeypatch):
    import admin_api
    import app as appmod
    import guoapp
    import idj
    monkeypatch.setattr(appmod.app, "state", SimpleNamespace(),
                        raising=False)
    monkeypatch.setattr(guoapp, "health_probe", lambda ids: {
        "results": [
            {"id": "bad", "key": "k-bad", "name": "坏模块", "ok": False,
             "ms": 1, "count": 0, "error": "home 无数据",
             "transient": False, "enabled": True},
            {"id": "busy", "key": "k-busy", "name": "拥堵模块",
             "ok": False, "ms": 1, "count": 0, "error": "超时",
             "transient": True, "enabled": True}],
        "skipped": [], "skipped_details": [],
        "ok_count": 0, "fail_count": 2})
    removed = []
    monkeypatch.setattr(idj, "remote_status", lambda: [
        {"key": "k-bad", "enabled": True},
        {"key": "k-busy", "enabled": True}])
    monkeypatch.setattr(idj, "remove_remote",
                        lambda k: removed.append(k) or True)
    import admin_idj
    monkeypatch.setattr(admin_idj, "_forget_deleted_idj_sources",
                        lambda keys: None)
    req = SimpleNamespace(json=lambda: asyncio.sleep(
        0, result={"ids": ["bad", "busy"]}))
    # 新口径默认不删除
    out = asyncio.run(admin_api.ext_guoapp_health_probe(req))
    assert removed == [] and "deleted" not in out["data"]


# --------------------------------------------------------------- 同步清理

def test_remove_remote_purges_health_script_config(monkeypatch, tmp_path):
    idj = _isolate_idj(monkeypatch, tmp_path)
    import config as cfgmod
    idj._write_registry({"k1": {"name": "坏源", "enabled": True,
                                "site": {"id": "p1", "version": "1"}}})
    Path(idj._script_path("k1")).parent.mkdir(parents=True, exist_ok=True)
    Path(idj._script_path("k1")).write_text("//x", encoding="utf-8")
    idj._record_health("k1", False, 10, "boom", "search")
    assert idj.health_snapshot()["k1"]["ok"] is False
    removed_rows = []

    class FakeCfg:
        def remove_source(self, sid):
            removed_rows.append(sid)
            return True, "ok"

    monkeypatch.setattr(cfgmod, "config", FakeCfg())
    assert idj.remove_remote("k1") is True
    assert idj._read_registry() == {}
    assert not Path(idj._script_path("k1")).exists()
    assert idj.health_snapshot() == {}
    assert json.loads(Path(idj._health_path()).read_text(
        encoding="utf-8")) == {}
    # config 源行（含独立库标记）同步移除；未装再删不误删
    assert removed_rows == ["idj-k1"]
    assert idj.remove_remote("k1") is False
    idj._HEALTH_CACHE = None


def test_forget_caches_providers_and_catalog():
    import catalog as catalogmod
    import providers
    providers._idj_home_cache["idj-k1"] = providers._IdjHomeCacheEntry(
        [], 0.0)
    providers._idj_deep["idj-k1"] = {"titles": [object()]}
    providers._idj_deep_warm_queued.add("idj-k1")
    assert providers.forget_idj_source("idj-k1") == 3
    assert "idj-k1" not in providers._idj_home_cache
    assert providers.idj_home_cached_count({"id": "idj-k1"}) == 0

    cat = catalogmod.catalog
    cat._idj_categories["idj-k1"] = (0.0, ["c1"])
    cat._standalone_cache["idj-k1"] = {"merged": [], "total": 9}
    try:
        assert cat.forget_source("idj-k1") == 2
        assert "idj-k1" not in cat._standalone_cache
        assert "idj-k1" in cat._forgotten_sources
    finally:
        cat._forgotten_sources.discard("idj-k1")


def test_home_inflight_writeback_after_forget_no_resurrect(monkeypatch):
    import providers
    providers._idj_home_cache.clear()
    providers._idj_deep.clear()
    started, release = asyncio.Event(), asyncio.Event()

    async def fake_fetch(source):
        started.set()
        await release.wait()
        return ([SimpleNamespace(title="旧首屏")], [], False)

    monkeypatch.setattr(providers, "_idj_home_fetch", fake_fetch)

    async def run():
        fut = providers._idj_home_start({"id": "idj-k9"})
        await asyncio.wait_for(started.wait(), 3)
        providers.forget_idj_source("idj-k9")
        release.set()
        # 第一阶段任务受管：forget 直接取消在飞 home 任务
        # （此前靠占位身份校验防回写、任务本身跑完）。
        try:
            await asyncio.wait_for(fut, 3)
            raise AssertionError("forget 应取消在飞 home 任务")
        except asyncio.CancelledError:
            pass
        assert "idj-k9" not in providers._idj_home_cache

    asyncio.run(run())
    providers._idj_home_cache.clear()


# --------------------------------------------------------------- 来源/更新

def test_origin_bundle_and_legacy_unknown(monkeypatch, tmp_path):
    idj = _isolate_idj(monkeypatch, tmp_path)
    monkeypatch.setattr(idj, "_config_idj_rows", lambda: {})
    monkeypatch.setattr(idj, "_register_in_config", lambda *a: None)
    item = idj.import_bundle(json.dumps(_bundle()))[0]
    assert item["origin"]["kind"] == "bundle"
    rows = {r["key"]: r for r in idj.remote_status()}
    row = rows[item["key"]]
    assert row["source_kind"] == "bundle"
    assert row["source_name"] == "本地整包导入"
    assert row["update_state"] == "manual"
    assert row["version"] == "1.0.0" and row["installed_at"] > 0
    # 存量无 origin：如实未记录/未知，不编造来源与更新状态
    reg = idj._read_registry()
    reg["legacy"] = {"name": "存量", "enabled": True,
                     "site": {"id": "old", "version": "0.9"}}
    idj._write_registry(reg)
    legacy = {r["key"]: r for r in idj.remote_status()}["legacy"]
    assert legacy["source_name"] == "" and legacy["source_url"] == ""
    assert legacy["update_state"] == "unknown"
    idj._HEALTH_CACHE = None


def test_origin_subscription_imported_state(monkeypatch, tmp_path):
    idj = _isolate_idj(monkeypatch, tmp_path)
    monkeypatch.setattr(idj, "_config_idj_rows", lambda: {})
    monkeypatch.setattr(idj, "_register_in_config", lambda *a: None)
    sub = {"name": "短剧订阅", "plugins": [{
        "name": "测试插件", "type": "video",
        "manifest": "https://example.test/idj/manifest.json"}]}

    def fake_download(url, timeout=15.0):
        if url.endswith("sub.json"):
            return json.dumps(sub)
        if url.endswith("manifest.json"):
            return json.dumps(_bundle())
        if url.endswith("main.js"):
            return _bundle()["files"]["main.js"]
        raise AssertionError(url)

    with patch.object(idj, "_download", side_effect=fake_download):
        res = idj.import_subscription("https://example.test/sub.json")
    assert res["added"] == 1
    row = idj.remote_status()[0]
    assert row["source_kind"] == "subscription"
    assert row["source_name"] == "短剧订阅"
    assert row["source_url"] == "https://example.test/sub.json"
    assert row["manifest_url"] == "https://example.test/idj/manifest.json"
    # 已按来源订阅导入/更新（上次导入时刻），不冒充 24h 检测的已是最新
    assert row["update_state"] == "imported"
    assert row["update_checked_at"] > 0
    idj._HEALTH_CACHE = None


def test_guoapp_status_source_and_update_states(monkeypatch):
    import guoapp
    cat = {"subs": {
        "https://example.test/index.json": {
            "name": "guo目录", "last_check": 123456, "error": "",
            "modules": [
                {"id": "cur", "name": "已最新", "version": "1.0",
                 "sub_url": "https://example.test/index.json",
                 "manifest_url": "https://example.test/cur.json",
                 "sha256": {"main.js": "aaa"}},
                {"id": "new", "name": "有更新", "version": "2.0",
                 "sub_url": "https://example.test/index.json",
                 "manifest_url": "https://example.test/new.json",
                 "sha256": {"main.js": "bbb"}},
                {"id": "fresh", "name": "未装", "version": "1.0",
                 "sub_url": "https://example.test/index.json",
                 "manifest_url": "https://example.test/f.json",
                 "sha256": {}},
            ]},
        "https://example.test/bad.json": {
            "name": "坏目录", "last_check": 123999,
            "error": "订阅刷新失败",
            "modules": [
                {"id": "err", "name": "检测失败", "version": "1.0",
                 "sub_url": "https://example.test/bad.json",
                 "manifest_url": "https://example.test/e.json",
                 "sha256": {"main.js": "ccc"}},
            ]},
    }}
    installed = {
        "cur": {"key": "k1", "name": "已最新", "version": "1.0",
                "enabled": True, "standalone": False,
                "sub_url": "https://example.test/index.json",
                "sha256_main": "aaa"},
        "new": {"key": "k2", "name": "有更新", "version": "1.0",
                "enabled": True, "standalone": False,
                "sub_url": "https://example.test/index.json",
                "sha256_main": "old"},
        "err": {"key": "k3", "name": "检测失败", "version": "1.0",
                "enabled": True, "standalone": False,
                "sub_url": "https://example.test/bad.json",
                "sha256_main": "ccc"},
        "orphan": {"key": "k4", "name": "目录无", "version": "1.0",
                   "enabled": True, "standalone": False,
                   "sub_url": "https://example.test/gone.json",
                   "sha256_main": "ddd"},
    }
    monkeypatch.setattr(guoapp, "_read_catalog", lambda: cat)
    monkeypatch.setattr(guoapp, "_installed", lambda: installed)
    monkeypatch.setattr(guoapp, "sync_live_source", lambda: {})
    import idj
    monkeypatch.setattr(idj, "health_snapshot", lambda: {})
    out = guoapp.status()
    mods = {m["id"]: m for m in out["modules"]}
    assert mods["cur"]["update_state"] == "current"
    assert mods["cur"]["source_name"] == "guo目录"
    assert mods["cur"]["update_checked_at"] == 123456
    assert mods["new"]["update_state"] == "available"
    assert mods["new"]["catalog_version"] == "2.0"
    assert mods["fresh"]["update_state"] == "not_installed"
    assert mods["err"]["update_state"] == "check_failed"
    inst = {x["id"]: x for x in out["installed"]}
    assert inst["orphan"]["update_state"] == "unknown"
    # 订阅 url 从 dict key 兜底，不再回 None
    assert {s["url"] for s in out["subscriptions"]} == {
        "https://example.test/index.json",
        "https://example.test/bad.json"}


def test_admin_ui_labels_and_delete_visible():
    # 来源/更新标注
    assert "function subSourceLabel(r)" in HTML
    assert "function subUpdateLabel(r)" in HTML
    assert "来源未记录" in HTML and "更新状态未知" in HTML
    assert "已是最新" in HTML and "有更新" in HTML
    assert "已按来源订阅更新至" in HTML
    assert "source_name" in HTML and "update_state" in HTML
    # 新口径：失败排最后不删除、无弹窗、含未安装
    assert 'delete_failed:true' not in HTML
    assert "失败排最后不删除" in HTML
    assert "include_uninstalled:true" in HTML
    assert "一键测试（含未安装）" in HTML
    assert "guoId:x.module_id||null" in HTML
