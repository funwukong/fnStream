import asyncio
import threading
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

import admin_api
import app as appmod
import idj


def test_catalog_progress_during_and_after_startup(monkeypatch):
    state = appmod.app.state
    monkeypatch.setattr(state, "startup_warm", SimpleNamespace(done=lambda: False), raising=False)
    monkeypatch.setattr(state, "catalog_prewarm", True, raising=False)
    monkeypatch.setattr(admin_api.catalog, "_refreshing", True)
    client = TestClient(appmod.app)
    path = "/v/api/ext/status"
    progress = client.get(path, params={"catalog_only": True}).json()
    assert progress["startup_prewarm"] and progress["catalog_prewarm"]
    assert progress["catalog"]["refreshing"] and progress["catalog"]["categories"]
    assert set(progress["config"]) == {"catalog_library_enabled"}
    assert "search_metrics" not in progress
    state.startup_warm = SimpleNamespace(done=lambda: True)
    state.catalog_prewarm = False
    admin_api.catalog._refreshing = False
    status = client.get(path).json()
    assert not status["startup_prewarm"] and not status["catalog_prewarm"]
    assert not status["catalog"]["refreshing"] and "search_metrics" in status


@pytest.fixture
def probe_env(monkeypatch):
    monkeypatch.setattr(appmod, "app", SimpleNamespace(state=SimpleNamespace()))
    monkeypatch.setattr(idj, "_read_registry", lambda: {"first": {}, "second": {}})


def test_probe_progress_single_worker_and_legacy_result(probe_env, monkeypatch):
    started, release = threading.Event(), threading.Event()
    calls = []

    def search(source, *args, **kwargs):
        calls.append(source["id"])
        if len(calls) == 2:
            started.set()
            assert release.wait(5)
            raise RuntimeError("offline")
        # 健康口径：search 0 条算不健康（与 guoapp 一致），
        # 健康的那家须返回非空 items。
        return {"items": [{"id": "1"}]}

    async def background():
        return {"background": True}

    async def legacy():
        return {}

    async def run():
        request = SimpleNamespace(json=background)
        result = await admin_api.ext_idj_health_probe(request)
        assert result["data"]["state"] == "running"
        try:
            assert await asyncio.to_thread(started.wait, 3)
            status = await admin_api.ext_idj_status(probe_only=True)
            assert status["data"]["probe"] == {"state": "running", "done": 1, "total": 2}
            await admin_api.ext_idj_health_probe(request)
            waiter = asyncio.create_task(admin_api.ext_idj_health_probe(SimpleNamespace(json=legacy)))
            await asyncio.sleep(0)
        finally:
            release.set()
        result = await waiter
        assert len(result["data"]["results"]) == 2
        assert calls == ["idj-first", "idj-second"]
        # 健康探测默认删真失败；second 未启用（registry 无 enabled、
        # config 无行）保留并明示原因，不误删。
        assert admin_api._probe_snapshot() == {
            "state": "completed", "done": 2, "total": 2,
            "ok_count": 1, "fail_count": 1, "skipped_count": 0,
            "deleted_count": 0, "deleted": [],
            "retained": [{"key": "second", "name": "second",
                          "reason": "未启用，未删除",
                          "error": "offline"}],
            "retained_count": 1}

    monkeypatch.setattr(idj, "search", search)
    asyncio.run(run())


def test_probe_shutdown_skips_remaining_work(probe_env, monkeypatch):
    stop = threading.Event()
    stop.set()
    assert idj.health_probe(stop=stop)["skipped"] == ["first", "second"]
    assert idj.health_probe(budget=0)["skipped"] == ["first", "second"]


def test_probe_reports_worker_failure(probe_env, monkeypatch):
    def fail(*args, **kwargs):
        raise RuntimeError("offline")

    monkeypatch.setattr(idj, "health_probe", fail)
    status = {"state": "running"}
    with pytest.raises(RuntimeError):
        asyncio.run(admin_api._run_idj_probe(None, status))
    assert status == {"state": "failed"}
