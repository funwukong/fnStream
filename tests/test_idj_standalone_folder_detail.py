"""idj/guoapp 独立库空墙 + ai_adult 条目点开无数据回归。

真机（2026-12-16）：AI成人短剧 1800 条有显示，点开「少妇白洁」
详情无数据；guoapp/红果短剧（连季）独立库打开空墙。两处根因：
1. 独立库把 idj_home_quick 的 OnlineTitle 对象直接喂给要 brief
   dict 的 search_item，TypeError 被 except 吞成 total=0 空墙；
2. 线路文件夹不懒加载 idj detail，占位线路（direct=False）被
   target_lines 过滤，线路墙恒空。
"""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as appmod
import client as clientmod
import providers

SRC = {"id": "idj-hongguo", "name": "红果短剧（连季）", "kind": "idj",
       "engine": "guoapp", "enabled": True, "standalone": True,
       "adult": True, "type": "shortdrama"}


def _title():
    return providers._idj_map_item(
        SRC, {"id": "v1", "title": "少妇白洁",
              "cover": "https://img.test/p.jpg", "remarks": "更新至10集"})


def _placeholder_brief():
    return appmod.inj.brief_of(_title())


def _loaded_brief():
    b = _placeholder_brief()
    b["locator"] = dict(b["locator"], loaded_at=1)
    b["lines"] = {"idj-hongguo::播放": [
        {"title": "第1集", "url": "e1", "direct": True, "idj": True,
         "play_from": "idj-hongguo"}]}
    return b


def test_standalone_idj_library_lists_titles():
    async def go():
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=appmod.app),
                base_url="http://fnmedia.test") as client:
            return await client.post(
                "/v/api/v1/item/list",
                json={"ancestor_guid": appmod.standalone_lib_guid(SRC["id"]),
                      "page": 1, "page_size": 22},
                headers={"User-Agent": "Mozilla/5.0"})

    with patch.object(appmod, "_viewer_can_open_lib",
                      lambda request, guid: True), \
            patch.object(appmod, "standalone_sources_active",
                         return_value=[SRC]), \
            patch.object(appmod.config, "all_sources", return_value=[SRC]), \
            patch.object(appmod.providers, "idj_home_quick",
                         new=AsyncMock(return_value=[_title()])), \
            patch.object(appmod.store, "remember_merged",
                         side_effect=lambda briefs: briefs):
        resp = asyncio.run(go())
    data = resp.json()["data"]
    assert data["total"] == 1
    assert len(data["list"]) == 1
    assert "少妇白洁" in data["list"][0]["title"]
    assert data["list"][0]["type"] == "Directory"


def test_ai_adult_folder_loads_idj_detail_before_line_wall():
    placeholder, loaded = _placeholder_brief(), _loaded_brief()
    state = {"loaded": False}

    async def fake_load(guid):
        state["loaded"] = True
        return True

    def get_title(guid):
        return loaded if state["loaded"] else placeholder

    body = {"ancestor_guid": appmod.CATALOG_LIB_GUIDS["ai_adult"]}
    with patch.object(appmod.store, "get_title_by_guid",
                      side_effect=get_title), \
            patch.object(appmod, "_load_idj_detail", side_effect=fake_load), \
            patch.object(appmod.store, "target_lines", return_value=[
                {"line": "idj-hongguo::播放", "url": "e1", "m3u8": False,
                 "resolve": False}]):
        resp = asyncio.run(appmod._vod_line_folder(
            placeholder["guid"], body, clientmod.Client(kind="web")))
    data = json.loads(resp.body)["data"]
    assert state["loaded"] is True
    assert data["total"] == 1
    assert len(data["list"]) == 1


def test_folder_shows_loading_hint_when_detail_pending():
    placeholder = _placeholder_brief()
    body = {"ancestor_guid": appmod.CATALOG_LIB_GUIDS["ai_adult"]}
    with patch.object(appmod.store, "get_title_by_guid",
                      return_value=placeholder), \
            patch.object(appmod, "_load_idj_detail",
                         new=AsyncMock(return_value=False)), \
            patch.object(appmod.store, "target_lines", return_value=[]):
        resp = asyncio.run(appmod._vod_line_folder(
            placeholder["guid"], body, clientmod.Client(kind="web")))
    payload = json.loads(resp.body)
    assert payload["data"]["total"] == 0
    assert "加载中" in payload["data"]["mdb_name"]
    assert "加载中" in payload["msg"]


def test_standalone_idj_library_detail_opens():
    """点入独立库先请求 item/<库guid>：此前误用 body 变量 NameError，
    code=-1 显「无效的参数」，idj/guoapp 六个库全打不开。"""
    async def go():
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=appmod.app),
                base_url="http://fnmedia.test") as client:
            return await client.get(
                f"/v/api/v1/item/{appmod.standalone_lib_guid(SRC['id'])}",
                headers={"User-Agent": "Mozilla/5.0"})

    with patch.object(appmod, "_viewer_can_open_lib",
                      lambda request, guid: True), \
            patch.object(appmod, "standalone_sources_active",
                         return_value=[SRC]), \
            patch.object(appmod.config, "all_sources", return_value=[SRC]), \
            patch.object(appmod, "_load_t4_detail",
                         new=AsyncMock(return_value=None)), \
            patch.object(appmod.providers, "idj_home_cached_count",
                         return_value=96):
        resp = asyncio.run(go())
    payload = resp.json()
    assert payload["code"] == 0
    assert payload["data"]["type"] == "MediaDB"
    assert payload["data"]["number_of_episodes"] == 96


def test_hongguo_count_never_placeholder_10000():
    """红果已移除：计数恒 0（不报占位 10000），且不再 kick_refresh。"""
    with patch.object(appmod.hgdjmod, "total", return_value=727), \
            patch.object(appmod.hgdjmod, "kick_refresh") as kick, \
            patch.object(appmod.catalog, "dense_count", return_value=3):
        assert appmod._hongguo_standalone_count() == 0
    kick.assert_not_called()
