"""统一订阅安装：延时排序 + 一键测试不删除 + 独立库无数据修复。"""
from __future__ import annotations

import asyncio
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "proxy"))
HTML = (ROOT / "proxy" / "assets" / "admin.html").read_text(encoding="utf-8")


def test_smart_sort_and_one_click_keep_ui():
    # 排序分档：启用延时置顶 → 未启用延时 → 未安装 → 新上传置底 → 失败最后
    assert "function subTier(r)" in HTML
    assert "function subSortRows(rows)" in HTML
    assert "if(failed)return 6;" in HTML
    assert "if(r.isNew&&!r.enabled)return 5;" in HTML
    assert "已启用按延时低到高置顶" in HTML
    # 一键测试无弹窗、含未安装、不删除 + 完成后清筛选全部显示
    assert "一键测试（含未安装）" in HTML
    assert "include_uninstalled:true" in HTML
    assert "delete_failed:true" not in HTML
    assert 'sf.value="all"' in HTML
    assert "失败排最后不删除" in HTML


def test_probe_delete_failed_only_real_failures(monkeypatch):
    import admin_api
    import idj

    def fake_probe(keys, progress=None, stop=None, budget=90.0):
        assert budget == 600.0  # 一键测试给足预算探完全部
        return {"results": [
                    {"key": "ok1", "name": "好源", "ok": True, "ms": 10,
                     "count": 3, "error": ""},
                    {"key": "bad1", "name": "坏源", "ok": False, "ms": 20,
                     "count": 0, "error": "home 无数据"},
                    {"key": "busy1", "name": "拥堵源", "ok": False, "ms": 30,
                     "count": 0, "error": "sidecar 队列繁忙",
                     "transient": True}],
                "skipped": ["skip1"], "ok_count": 1, "fail_count": 2}

    removed = []
    monkeypatch.setattr(idj, "health_probe", fake_probe)
    monkeypatch.setattr(idj, "remote_status", lambda: [
        {"key": "ok1", "enabled": True},
        {"key": "bad1", "enabled": True},
        {"key": "busy1", "enabled": True}])
    monkeypatch.setattr(idj, "remove_remote",
                        lambda k: removed.append(k) or True)
    import admin_idj
    monkeypatch.setattr(admin_idj, "_forget_deleted_idj_sources",
                        lambda keys: None)
    status = {"state": "running", "done": 0, "total": 0}
    result = asyncio.run(admin_api._run_idj_probe(None, status, True))
    # 只删实测失败的已装源；拥堵/跳过/正常都不删
    assert removed == ["bad1"]
    assert result["deleted"] == ["坏源"]
    assert status["deleted_count"] == 1
    # 保留原因明示：拥堵不删、跳过不删
    reasons = {x["name"]: x["reason"] for x in result["retained"]}
    assert reasons["拥堵源"] == "拥堵或超时，未删除"
    assert reasons["skip1"] == "跳过，未删除"
    assert status["state"] == "completed"


def test_probe_without_delete_flag_keeps_failed(monkeypatch):
    import admin_api
    import idj

    monkeypatch.setattr(idj, "health_probe", lambda *a, **k: {
        "results": [{"key": "bad1", "name": "坏源", "ok": False,
                     "ms": 1, "count": 0, "error": "x"}],
        "skipped": [], "ok_count": 0, "fail_count": 1})
    removed = []
    monkeypatch.setattr(idj, "remove_remote",
                        lambda k: removed.append(k) or True)
    status = {"state": "running", "done": 0, "total": 0}
    asyncio.run(admin_api._run_idj_probe(None, status))
    assert removed == []
    assert "deleted_count" not in status


def test_guoapp_probe_uses_home_not_search(monkeypatch, tmp_path):
    import idj as idjmod

    monkeypatch.setattr(idjmod, "_REG", str(tmp_path / "plugins.json"))
    monkeypatch.setattr(idjmod, "_SUB_DIR", str(tmp_path))
    idjmod._HEALTH_CACHE = None
    idjmod._write_registry(
        {"g1": {"name": "guo模块", "site": {"engine": "guoapp"}}})
    with patch.object(idjmod, "home",
                      return_value={"items": [{"id": "1"}]}) as home, \
            patch.object(idjmod, "search",
                         side_effect=AssertionError("guoapp 不该走 search")):
        out = idjmod.health_probe(["g1"])
    assert home.called
    assert out["ok_count"] == 1
    idjmod._HEALTH_CACHE = None


def test_standalone_home_stale_cache_survives_failed_refresh():
    import providers

    providers._idj_home_cache.clear()
    src = {"id": "idj-stale", "name": "s", "kind": "idj"}
    providers._idj_home_cache["idj-stale"] = providers._IdjHomeCacheEntry(
        [SimpleNamespace(title="旧首屏")],
        time.monotonic() - providers._IDJ_HOME_CACHE_TTL - 1, fut=None)

    async def empty(_src):
        return []

    async def go():
        with patch.object(providers, "_idj_home_fetch", empty):
            return await providers.idj_home_quick(src, wait=1.0)

    titles = asyncio.run(go())
    assert [t.title for t in titles] == ["旧首屏"]
    assert providers.idj_home_cached_count(src) == 1
    providers._idj_home_cache.clear()


def test_admin_set_standalone_auto_enables(monkeypatch):
    """管理台勾独立库即启用（idj 默认不启用时否则没库/打开无数据）；
    config.set_standalone 本身不联动（升版标志继承不受污染）。"""
    import admin_api
    import app as appmod

    calls = []

    class FakeCfg:
        def all_sources(self):
            return [{"id": "idj-k1", "kind": "idj", "enabled": False}]

        def set_standalone(self, sid, on):
            calls.append(("standalone", sid, on))
            return True, "ok"

        def set_source_enabled(self, sid, on):
            calls.append(("enabled", sid, on))
            return True

    monkeypatch.setattr(appmod, "config", FakeCfg())
    monkeypatch.setattr(appmod, "_schedule_routes_refresh", lambda: None)
    import admin_source
    monkeypatch.setattr(admin_source, "_sync_guoapp_live_source", lambda: None)
    import idj as idjmod
    monkeypatch.setattr(idjmod, "set_remote_enabled",
                        lambda k, on: calls.append(("registry", k, on)) or True)

    class Req:
        async def json(self):
            return {"id": "idj-k1", "standalone": True}

    resp = asyncio.run(admin_api.ext_source_standalone(Req()))
    assert resp["code"] == 0
    assert ("standalone", "idj-k1", True) in calls
    assert ("enabled", "idj-k1", True) in calls
    assert ("registry", "k1", True) in calls
