"""红果开启触发路由重建时，成人源瞬时抓取失败不得抹掉 ai_adult 路由。

真机反馈：未开红果时 AI成人短剧建库 4000+；打开红果后显示
「暂无可用分类」。红果引擎启动期 CPU 占用高，同期触发的
refresh_routes 里成人源分类表/分类页探测容易超时，旧实现会把
失败结果当空分类落盘，整类路由被替换掉。
"""
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import catalog
import catalog_routes
import catalog_defs
import catalog_routes


def _sources():
    return [
        {"id": "adult1", "name": "成人源", "enabled": True, "adult": True,
         "standalone": True,
         "api": "http://example.invalid/api.php/provide/vod/at/json"},
        {"id": "hongguo", "name": "红果短剧", "enabled": True,
         "standalone": True, "builtin": True,
         "api": "http://127.0.0.1:18821/s/hongguo_web/provide/vod/at/json"},
    ]


def _setup(monkeypatch, tmp_path, state):
    monkeypatch.setattr(catalog, "_welfare_on", lambda: True)
    monkeypatch.setattr(catalog_routes, "_welfare_on", lambda: True)
    monkeypatch.setattr(catalog_defs, "_welfare_on", lambda: True)
    monkeypatch.setattr(catalog, "ROUTE_STATE", tmp_path / "catalog_routes.json")
    monkeypatch.setattr(catalog_routes, "ROUTE_STATE", tmp_path / "catalog_routes.json")

    async def fake_class_list(client, source):
        if source["id"] == "hongguo":
            return [{"type_id": 1, "type_pid": 0, "type_name": "真人短剧"}]
        if state["adult_fail"]:
            raise TimeoutError("adult source busy while hongguo starts")
        return [
            {"type_id": 100, "type_pid": 0, "type_name": "AI成人短剧"},
            {"type_id": 101, "type_pid": 100, "type_name": "都市"},
        ]

    async def fake_page(client, source, type_id, page, timeout=0):
        if source["id"] == "adult1" and state["adult_fail"]:
            return ([], 0)
        return ([{"vod_id": 1, "vod_name": "测试片", "vod_pic": "",
                  "vod_remarks": ""}], 200)

    monkeypatch.setattr(catalog, "_fetch_class_list", fake_class_list)
    monkeypatch.setattr(catalog_routes, "_fetch_class_list", fake_class_list)
    monkeypatch.setattr(catalog_defs, "_fetch_class_list", fake_class_list)
    monkeypatch.setattr(catalog, "_fetch_category_page", fake_page)
    monkeypatch.setattr(catalog_routes, "_fetch_category_page", fake_page)
    monkeypatch.setattr(catalog_defs, "_fetch_category_page", fake_page)
    sources = _sources()
    cat = catalog.Catalog()
    monkeypatch.setattr(cat, "_source_by_id",
                        lambda sid: next((s for s in sources
                                          if s["id"] == sid), None))
    monkeypatch.setattr(cat, "standalone_scopes",
                        lambda: ["adult1", "hongguo"])
    return cat, sources


def test_ai_adult_route_survives_hongguo_refresh_failure(monkeypatch, tmp_path):
    state = {"adult_fail": False}
    cat, sources = _setup(monkeypatch, tmp_path, state)
    asyncio.run(cat.refresh_routes(sources, force=True))
    assert cat.available("ai_adult")
    assert cat.total("ai_adult") >= 4000

    # 打开红果触发重建，成人源这一轮抓取超时/空页。
    state["adult_fail"] = True
    asyncio.run(cat.refresh_routes(sources, force=True))
    assert cat.available("ai_adult"), "瞬时失败不应抹掉 ai_adult 路由"
    assert cat.total("ai_adult") >= 4000


def test_ai_adult_route_removed_when_source_disabled(monkeypatch, tmp_path):
    """保留旧路由不能妨碍用户真正停用成人源后下架。"""
    state = {"adult_fail": False}
    cat, sources = _setup(monkeypatch, tmp_path, state)
    asyncio.run(cat.refresh_routes(sources, force=True))
    assert cat.available("ai_adult")

    only_hongguo = [s for s in sources if s["id"] == "hongguo"]
    asyncio.run(cat.refresh_routes(only_hongguo, force=True))
    assert not cat.available("ai_adult")
