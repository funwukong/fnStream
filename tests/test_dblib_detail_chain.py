"""修 bug「.db没播放详情页」真实链路回归（不 mock 被修路径）。

根因三处：①库卡包 Directory 线路文件夹，点开只有线路墙、
详情 can_play=0 无播放页；②冷态（重启/淘汰/历史直达）
_ensure_idj_folder_detail 把 .db 冷重建结果丢弃、
_ensure_playable_detail 不重建，详情/选集/play/info/stream
冷态恒 404；③直连开关不刷存量 brief 标记，续播走旧口径。
另清审计必修：.db 读接口令牌、通用删除清 brief。
"""
from __future__ import annotations

import inspect
import sys
import unittest
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from admin_requests import get_admin, post_admin
from test_dblib import SAMPLE_ZIP, DbLibE2ETests  # 先导入 app，避免环形导入

_DbLibBase = DbLibE2ETests
del DbLibE2ETests  # 只借 setup，不在本文件重复收集

import item_routes
import standalone_libs
import store as storemod


class DetailChainTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.t = _DbLibBase("test_synthetic_full_chain")
        await self.t.asyncSetUp()
        self.client = self.t.client
        self.store = self.t.store

    async def asyncTearDown(self):
        while self.t._cleanups:
            fn, args, kwargs = self.t._cleanups.pop()
            out = fn(*args, **kwargs)
            if inspect.isawaitable(out):
                await out

    def _cold(self):
        self.store._titles.clear()
        self.store._orig.clear()
        self.store._rebuild_index()
        item_routes._ITEM_LIST_CACHE.clear()

    @pytest.mark.skipif(not SAMPLE_ZIP.is_file(),
                        reason="样本 zip 不在本机")
    async def test_sample_card_direct_detail_and_cold_chain(self):
        r = await self.t._upload(SAMPLE_ZIP.read_bytes(), SAMPLE_ZIP.name)
        self.assertEqual(r.status_code, 200, r.text[:300])
        sid = r.json()["data"]["id"]
        browse = await self.t._browse(sid, page=1, page_size=5)
        card = browse["list"][0]
        # 直达详情卡：不是 Directory 文件夹，可播、带 play_item_guid
        self.assertIn(card["type"], ("Movie", "TV"))
        self.assertEqual(card["can_play"], 1)
        self.assertEqual(card["play_item_guid"], card["guid"])
        self.assertFalse(card["guid"].startswith("fnmedia-line-folder:"))
        og = card["guid"]
        detail = (await self.client.get(
            f"/v/api/v1/item/{og}")).json()["data"]
        self.assertEqual(detail["can_play"], 1)
        self.assertTrue(detail["posters"])
        self.assertTrue(detail["overview"])
        mg = storemod.media_guid(og)
        play = (await self.client.post("/v/api/v1/play/play", json={
            "media_guid": mg,
            "video_guid": storemod.video_guid(og)})).json()["data"]
        self.assertIn("preset.m3u8", play["play_link"])
        # 冷态各入口首打（重启/淘汰/历史直达）不得 404
        for label, make in [
            ("folder detail", lambda: self.client.get(
                f"/v/api/v1/item/fnmedia-line-folder:{og}")),
            ("line folder", lambda: self.client.post(
                "/v/api/v1/item/list",
                json={"ancestor_guid": f"fnmedia-line-folder:{og}",
                      "parent_guid": f"fnmedia-line-folder:{og}",
                      "page": 1, "page_size": 22})),
            ("play/info", lambda: self.client.post(
                "/v/api/v1/play/info", json={"item_guid": og})),
            ("stream/list", lambda: self.client.get(
                f"/v/api/v1/stream/list/{og}")),
            ("play/play media", lambda: self.client.post(
                "/v/api/v1/play/play",
                json={"media_guid": mg,
                      "video_guid": storemod.video_guid(og)})),
            ("bare detail", lambda: self.client.get(
                f"/v/api/v1/item/{og}")),
        ]:
            self._cold()
            resp = await make()
            self.assertEqual(resp.status_code, 200,
                             f"{label}: {resp.text[:200]}")
            self.assertEqual(resp.json()["code"], 0, label)

    async def test_series_detail_episodes_and_cold(self):
        rows = [{"vod_id": f"s{i}", "title": f"详情剧 第{i}集",
                 "type_name": "国产剧", "vod_year": "2025",
                 "vod_content": "剧简介",
                 "vod_pic": "https://img.example/s.jpg",
                 "play_url": f"{self.t.media.base}/media/list.m3u8?e={i}"}
                for i in range(1, 4)]
        r = await self.t._upload(self.t._synthetic(rows), "详情剧库.db")
        sid = r.json()["data"]["id"]
        browse = await self.t._browse(sid, page=1, page_size=5)
        self.assertEqual(browse["total"], 1)
        card = browse["list"][0]
        self.assertEqual(card["type"], "TV")
        self.assertEqual(card["number_of_episodes"], 3)
        og = card["guid"]
        detail = (await self.client.get(
            f"/v/api/v1/item/{og}")).json()["data"]
        self.assertEqual((detail["type"], detail["number_of_episodes"],
                          detail["can_play"]), ("TV", 3, 1))
        seasons = (await self.client.get(
            f"/v/api/v1/season/list/{og}")).json()["data"]
        self.assertEqual(len(seasons), 1)
        sg = seasons[0]["guid"]
        eps = (await self.client.get(
            f"/v/api/v1/episode/list/{sg}")).json()["data"]
        self.assertEqual([e["episode_number"] for e in eps], [1, 2, 3])
        # 第 2 集 play_link 带 index=1
        play = (await self.client.post("/v/api/v1/play/play", json={
            "media_guid": eps[1]["media_guid"],
            "video_guid": eps[1]["video_guid"]})).json()["data"]
        self.assertIn("preset.m3u8", play["play_link"])
        self.assertIn("index=1", play["play_link"])
        # 冷态季/集/play 首打
        for label, make in [
            ("episode season", lambda: self.client.get(
                f"/v/api/v1/episode/list/{sg}")),
            ("episode tv", lambda: self.client.get(
                f"/v/api/v1/episode/list/{og}")),
            ("season list", lambda: self.client.get(
                f"/v/api/v1/season/list/{og}")),
            ("play/info tv", lambda: self.client.post(
                "/v/api/v1/play/info", json={"item_guid": og})),
        ]:
            self._cold()
            resp = await make()
            self.assertEqual(resp.status_code, 200,
                             f"{label}: {resp.text[:200]}")
            self.assertEqual(resp.json()["code"], 0, label)
            if label.startswith("episode"):
                self.assertEqual(len(resp.json()["data"]), 3, label)

    async def test_direct_toggle_refreshes_resume_without_rebrowse(self):
        r = await self.t._upload(self.t._synthetic(), "直连刷新库.db")
        sid = r.json()["data"]["id"]
        browse = await self.t._browse(sid, keyword="本地测试片甲")
        og = browse["list"][0]["guid"]
        mg = storemod.media_guid(og)

        async def play_link():
            return (await self.client.post("/v/api/v1/play/play", json={
                "media_guid": mg,
                "video_guid": storemod.video_guid(og)})
                    ).json()["data"]["play_link"]

        self.assertIn("preset.m3u8", await play_link())
        await post_admin(self.client, "/v/api/ext/dblib/update",
                         json={"id": sid, "direct_play": True})
        # 不重进库、直接续播落点即原地址
        self.assertEqual(await play_link(),
                         f"{self.t.media.base}/media/list.m3u8")
        await post_admin(self.client, "/v/api/ext/dblib/update",
                         json={"id": sid, "direct_play": False})
        self.assertIn("preset.m3u8", await play_link())

    async def test_read_endpoints_require_admin_and_generic_delete(self):
        r = await self.t._upload(self.t._synthetic(), "令牌库.db")
        sid = r.json()["data"]["id"]
        browse = await self.t._browse(sid)
        og = browse["list"][0]["guid"]
        for path in ("/v/api/ext/dblib/list",
                     f"/v/api/ext/dblib/browse?id={sid}"):
            resp = await self.client.get(path)
            self.assertEqual(resp.status_code, 401, path)
            resp = await get_admin(self.client, path)
            self.assertEqual(resp.status_code, 200, path)
        # 通用源管理删除清存量 brief（旧详情/播放不再可达）
        resp = await post_admin(self.client, "/v/api/ext/source/delete",
                                json={"id": sid})
        self.assertEqual(resp.json()["code"], 0)
        self.assertIsNone(self.store.get_title_by_guid(og))
        detail = await self.client.get(f"/v/api/v1/item/{og}")
        self.assertEqual(detail.status_code, 404)

    async def test_adult_toggle_purge_cold_detail_rebuilds(self):
        r = await self.t._upload(self.t._synthetic(), "成人切换库.db")
        sid = r.json()["data"]["id"]
        browse = await self.t._browse(sid, keyword="本地测试片甲")
        og = browse["list"][0]["guid"]
        await post_admin(self.client, "/v/api/ext/dblib/update",
                         json={"id": sid, "adult": True})
        # purge 后续播/收藏直达经本地反查重建，不 404
        detail = await self.client.get(f"/v/api/v1/item/{og}")
        self.assertEqual(detail.status_code, 200, detail.text[:200])
        self.assertEqual(detail.json()["data"]["can_play"], 1)
        lib_guid = standalone_libs.standalone_lib_guid(sid)
        libs = (await self.client.get(
            "/v/api/v1/mediadb/list")).json()["data"]
        self.assertTrue(any(x["guid"] == lib_guid for x in libs))

    async def test_bulk_disable_dblib_clears_brief(self):
        r = await self.t._upload(self.t._synthetic(), "批量停用库.db")
        sid = r.json()["data"]["id"]
        browse = await self.t._browse(sid)
        og = browse["list"][0]["guid"]
        self.assertIsNotNone(self.store.get_title_by_guid(og))
        resp = await post_admin(
            self.client, "/v/api/ext/config",
            json={"sources": [{"id": sid, "enabled": False}]})
        self.assertEqual(resp.json()["code"], 0, resp.text[:200])
        self.assertIsNone(self.store.get_title_by_guid(og))
        detail = await self.client.get(f"/v/api/v1/item/{og}")
        self.assertEqual(detail.status_code, 404)
