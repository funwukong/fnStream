"""本地 .db 独立库端到端：真实样本 zip 导入 1000 条 + 合成库全链路。

覆盖：上传（.db/.zip、200MB 上限、坏文件明示报错、写端点令牌）、
默认命名去日期前缀、多库各成独立库、分类筛选/分页、库内搜索、
全局搜索（成人勾选隔离/不勾不带 🔞）、详情（海报/年份/简介/分类）、
播放 preset/main/分片走代理链路、停用消失/启用恢复、删除、同名
重传覆盖保 guid、字段别名。样本内容成人向：只断言结构计数，
不把标题写进断言信息。
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, quote, urlsplit

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as appmod
import config as configmod
import dblib
import history as histmod
import item_routes
import playback_target
import providers
import standalone_libs
import store as storemod
from admin_requests import get_admin, post_admin

SAMPLE_ZIP = Path(os.environ.get(
    "FNSTREAM_DBLIB_SAMPLE",
    str(Path.home() / "workspace/user/files/12___6_5on7.zip")))
SEG = b"\x47" * 188


def _make_db(path: Path, rows: list[dict], columns=None) -> bytes:
    columns = columns or ["vod_id", "title", "vod_pic", "play_url",
                          "vod_play_url", "vod_content", "type_name",
                          "vod_year", "vod_remarks", "content_type"]
    Path(path).unlink(missing_ok=True)
    con = sqlite3.connect(path)
    con.execute(f"CREATE TABLE videos ({', '.join(columns)})")
    for row in rows:
        con.execute(
            f"INSERT INTO videos VALUES ({', '.join('?' * len(columns))})",
            [row.get(c, "") for c in columns])
    con.commit()
    con.close()
    return path.read_bytes()


class _MediaServer:
    def __init__(self):
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def do_GET(self):
                if self.path == "/media/list.m3u8":
                    body = ("#EXTM3U\n#EXT-X-VERSION:3\n"
                            "#EXT-X-TARGETDURATION:6\n"
                            "#EXTINF:6.0,\nseg.ts\n#EXT-X-ENDLIST\n").encode()
                    ctype = "application/vnd.apple.mpegurl"
                elif self.path == "/media/seg.ts":
                    body, ctype = SEG, "video/mp2t"
                elif self.path == "/media/poster.jpg":
                    body, ctype = b"\xff\xd8\xff\xe0poster", "image/jpeg"
                else:
                    body, ctype = b"nf", "text/plain"
                    self.send_response(404)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                self.send_response(200)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(
            target=lambda: self.server.serve_forever(poll_interval=0.02),
            daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.server.server_port}"

    def stop(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


class DbLibUnitTests(unittest.TestCase):
    def test_default_name_strips_date_prefix(self):
        self.assertEqual(dblib.default_name("12.21.2瑟影视.db"), "瑟影视")
        self.assertEqual(dblib.default_name("2026-12-21-电影库.db"), "电影库")
        self.assertEqual(dblib.default_name("20261221_剧集.zip"), "剧集")
        self.assertEqual(dblib.default_name("我的片库.db"), "我的片库")

    def test_field_aliases_and_missing_columns(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "a.db"
            con = sqlite3.connect(p)
            con.execute("CREATE TABLE movies (id TEXT, name TEXT, pic TEXT,"
                        " url TEXT, category TEXT, year TEXT,"
                        " description TEXT)")
            con.execute("INSERT INTO movies VALUES ('7','别名片',"
                        "'https://img.example/p.jpg',"
                        "'https://cdn.example/a.m3u8','剧情','2025','简介')")
            con.commit()
            con.close()
            meta = dblib.inspect_db(p)
            self.assertEqual(meta["count"], 1)
            self.assertEqual(meta["fields"]["title"], "name")
            self.assertEqual(meta["fields"]["play_url"], "url")
            self.assertEqual(meta["categories"], [["剧情", 1]])

            bad = Path(td) / "bad.db"
            con = sqlite3.connect(bad)
            con.execute("CREATE TABLE videos (vod_id TEXT, title TEXT)")
            con.execute("INSERT INTO videos VALUES ('1','无播放列')")
            con.commit()
            con.close()
            with self.assertRaises(dblib.DbLibError) as ctx:
                dblib.inspect_db(bad)
            self.assertIn("play_url", str(ctx.exception))

            notdb = Path(td) / "x.db"
            notdb.write_bytes(b"hello")
            with self.assertRaises(dblib.DbLibError):
                dblib.inspect_db(notdb)


class DbLibE2ETests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.media = _MediaServer()
        self.addCleanup(self.media.stop)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.tmp = Path(temp.name)
        env = patch.dict(os.environ, {"FNM_STATE_DIR": str(self.tmp),
                                      "FNM_ALLOW_PRIVATE_SOURCES": "1"})
        env.start()
        self.addCleanup(env.stop)
        for module, filename in [(configmod, "config"), (storemod, "titles"),
                                 (histmod, "history")]:
            item = patch.object(module, "_STATE",
                                self.tmp / (filename + ".json"))
            item.start()
            self.addCleanup(item.stop)
        self.config = configmod.Config()
        self.config.save({"sources": [], "removed_ids": []})
        self.store = storemod.Store()
        self.addCleanup(self.store.close)
        self.history = histmod.History()
        for module, name, value in [
            (appmod, "config", self.config), (appmod, "store", self.store),
            (appmod, "history", self.history),
            (storemod, "store", self.store),
            (configmod, "config", self.config),
            (appmod, "_schedule_routes_refresh", lambda: None),
        ]:
            item = patch.object(module, name, value)
            item.start()
            self.addCleanup(item.stop)
        admin = patch.object(appmod.fnusersmod, "resolve", return_value={
            "known": True, "guid": "admin-guid", "name": "admin",
            "is_admin": True, "token": "tok-admin"})
        admin.start()
        self.addCleanup(admin.stop)
        appmod._AGG_CACHE.clear()
        appmod._AGG_INFLIGHT.clear()
        appmod._PLAYLIST_CACHE.clear()
        item_routes._ITEM_LIST_CACHE.clear()
        refreshing = patch.object(appmod.chart_cache, "_refreshing", True)
        refreshing.start()
        self.addCleanup(refreshing.stop)

        def upstream(request):
            path = request.url.path
            if path == "/v/api/v1/mediadb/list":
                return httpx.Response(200, json={"code": 0, "data": [
                    {"guid": "local-db", "title": "本地库"}]})
            if path == "/v/api/v1/mediadb/sum":
                return httpx.Response(200, json={"code": 0, "data": {
                    "local-db": 1, "total": 1}})
            if path == "/v/api/v1/search/list":
                return httpx.Response(200, json={"code": 0, "data": []})
            return httpx.Response(404, json={"code": -1, "msg": "nf",
                                             "data": None})

        self.up = httpx.AsyncClient(transport=httpx.MockTransport(upstream))
        self.addAsyncCleanup(self.up.aclose)
        self.network = httpx.AsyncClient(trust_env=False, timeout=10)
        self.addAsyncCleanup(self.network.aclose)
        appmod.app.state.ext = self.network
        appmod.app.state.up = self.up
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=appmod.app),
            base_url="http://fnmedia.test")
        self.addAsyncCleanup(self.client.aclose)

    def _token(self):
        return {"x-fnmedia-admin-token": self.config.read("admin_token"),
                "Content-Type": "application/octet-stream"}

    async def _upload(self, data: bytes, filename: str, name: str = "",
                      adult: bool = False):
        qs = f"filename={quote(filename)}&adult={'1' if adult else '0'}"
        if name:
            qs += f"&name={quote(name)}"
        return await self.client.post(
            f"/v/api/ext/dblib/upload?{qs}", content=data,
            headers=self._token())

    def _synthetic(self, rows=None) -> bytes:
        rows = rows if rows is not None else [
            {"vod_id": "a1", "title": "本地测试片甲", "type_name": "剧情",
             "vod_year": "2024", "vod_content": "甲简介",
             "vod_pic": "https://img.example/a.jpg",
             "play_url": f"{self.media.base}/media/list.m3u8"},
            {"vod_id": "a2", "title": "本地测试片乙", "type_name": "喜剧",
             "vod_year": "2023", "vod_content": "乙简介",
             "vod_pic": "https://img.example/b.jpg",
             "play_url": "https://cdn.example/b.m3u8"},
            {"vod_id": "a3", "title": "另一部剧情片", "type_name": "剧情",
             "vod_year": "2022", "vod_content": "丙简介",
             "vod_pic": "https://img.example/c.jpg",
             "vod_play_url": "正片$https://cdn.example/c.m3u8"},
        ]
        return _make_db(self.tmp / "synthetic.db", rows)

    async def _browse(self, sid: str, **body):
        lib_guid = standalone_libs.standalone_lib_guid(sid)
        payload = {"ancestor_guid": lib_guid, "page": 1, "page_size": 22}
        payload.update(body)
        r = await self.client.post("/v/api/v1/item/list", json=payload)
        self.assertEqual(r.status_code, 200, r.text[:300])
        return r.json()["data"]

    @staticmethod
    def _guids(browse) -> set:
        # 独立库列表行是直达详情卡（裸 guid）；旧文件夹前缀兼容剥离
        return {str(x["guid"]).removeprefix("fnmedia-line-folder:")
                for x in browse["list"]}

    @pytest.mark.skipif(not SAMPLE_ZIP.is_file(),
                        reason="样本 zip 不在本机")
    async def test_sample_zip_import_1000(self):
        r = await self._upload(SAMPLE_ZIP.read_bytes(), SAMPLE_ZIP.name)
        self.assertEqual(r.status_code, 200, r.text[:300])
        data = r.json()["data"]
        self.assertEqual(data["count"], 995)  # 1000 行同剧合并 995 卡
        self.assertEqual(data["total_rows"], 1000)
        self.assertEqual(data["skipped"], 0)
        self.assertEqual(len(data["categories"]), 39)
        self.assertEqual(sum(c[1] for c in data["categories"]), 995)
        self.assertEqual(data["name"], "瑟影视")  # 去日期前缀
        self.assertFalse(data["adult"])
        self.assertFalse(data["poster_missing"])
        self.assertEqual(data["poster_usable"], 995)
        sid = data["id"]
        # 分页：两页不重叠，total 准确
        page1 = await self._browse(sid, page=1, page_size=22)
        page2 = await self._browse(sid, page=2, page_size=22)
        self.assertEqual(page1["total"], 995)
        self.assertEqual(len(page1["list"]), 22)
        # 海报墙每卡带海报 token（真机「库出来海报没出来」回归）
        self.assertTrue(all(x["poster"].startswith("/online/")
                            for x in page1["list"]))
        self.assertFalse(self._guids(page1) & self._guids(page2))
        # 分类筛选：最大分类计数与导入统计一致
        cat, cat_n = max(data["categories"], key=lambda c: c[1])
        filtered = await self._browse(sid, type_name=cat, page_size=5)
        self.assertEqual(filtered["total"], cat_n)
        self.assertEqual(len(filtered["list"]), 5)
        # 详情：海报/年份/简介/分类齐全（只验结构不复述标题）
        guid = next(iter(self._guids(page1)))
        detail = (await self.client.get(
            f"/v/api/v1/item/{guid}")).json()["data"]
        self.assertTrue(detail["posters"])
        self.assertTrue(detail["release_date"])
        self.assertTrue(detail["overview"])
        self.assertTrue(detail["genres"])
        # guid 约定 md5("on_<provider>_<vodid>")
        brief = self.store.get_title_by_guid(guid)
        vod_id = brief["online_id"].split(":", 1)[1]
        self.assertEqual(guid, hashlib.md5(
            f"on_{sid}_{vod_id}".encode()).hexdigest())
        # 播放 preset 生成走代理链路（不直连源站）
        mg = storemod.media_guid(guid)
        play = (await self.client.post("/v/api/v1/play/play", json={
            "media_guid": mg,
            "video_guid": storemod.video_guid(guid)})).json()["data"]
        self.assertIn(f"/v/media/online/{mg}/preset.m3u8",
                      play["play_link"])
        preset = await self.client.get(
            urlsplit(play["play_link"]).path
            + "?" + urlsplit(play["play_link"]).query)
        self.assertEqual(preset.status_code, 200)
        self.assertIn("#EXTM3U", preset.text)
        self.assertIn("main.m3u8", preset.text)
        # 库卡与计数
        libs = (await self.client.get(
            "/v/api/v1/mediadb/list")).json()["data"]
        card = next(x for x in libs if x["guid"]
                    == standalone_libs.standalone_lib_guid(sid))
        self.assertNotIn("🔞", card["title"])
        self.assertTrue(card["poster"].startswith("/online/"))
        self.assertTrue(card["posters"])
        total = (await self.client.get(
            "/v/api/v1/mediadb/sum")).json()["data"]
        self.assertEqual(
            total[standalone_libs.standalone_lib_guid(sid)], 995)

    async def test_synthetic_full_chain(self):
        # 写端点无令牌拒绝
        r = await self.client.post(
            "/v/api/ext/dblib/upload?filename=x.db", content=b"x")
        self.assertEqual(r.status_code, 401)
        # 坏文件明示报错
        r = await self._upload(b"not a db", "坏.db")
        self.assertEqual(r.status_code, 400)
        self.assertIn("SQLite", r.json()["msg"])
        # 正常导入（非成人：不带 🔞，进全局搜索）
        r = await self._upload(self._synthetic(), "2026.12.21测试库.db")
        self.assertEqual(r.status_code, 200, r.text[:300])
        data = r.json()["data"]
        self.assertEqual((data["name"], data["count"]), ("测试库", 3))
        sid = data["id"]
        browse = await self._browse(sid, type_name="剧情")
        self.assertEqual(browse["total"], 2)
        search_in = await self._browse(sid, keyword="测试片乙")
        self.assertEqual(search_in["total"], 1)
        rows = (await self.client.get(
            "/v/api/v1/search/list",
            params={"q": "本地测试片甲"})).json()["data"]
        self.assertTrue(any("本地测试片甲" in x["title"] for x in rows),
                        rows)
        guid = next(x["guid"] for x in rows
                    if "本地测试片甲" in x["title"])
        # 播放全链：preset -> main 重写 -> 分片代理（mock 上游分片）
        mg = storemod.media_guid(guid)
        play = (await self.client.post("/v/api/v1/play/play", json={
            "media_guid": mg,
            "video_guid": storemod.video_guid(guid)})).json()["data"]
        self.assertIn("preset.m3u8", play["play_link"])
        main = await self.client.get(
            f"/v/media/online/{mg}/main.m3u8",
            params={"index": 0, "line": "本地库"})
        self.assertEqual(main.status_code, 200, main.text[:200])
        self.assertNotIn("127.0.0.1", main.text)
        seg_line = next(ln for ln in main.text.splitlines()
                        if "/seg?u=" in ln)
        seg = await self.client.get(seg_line)
        self.assertEqual(seg.content, SEG)
        # 停用：库/搜索/详情同步消失
        r = await post_admin(self.client, "/v/api/ext/dblib/toggle",
                             json={"id": sid, "enabled": False})
        self.assertEqual(r.json()["code"], 0)
        rows = (await self.client.get(
            "/v/api/v1/search/list",
            params={"q": "本地测试片甲"})).json()["data"]
        self.assertFalse(any("本地测试片甲" in x["title"] for x in rows))
        detail = await self.client.get(f"/v/api/v1/item/{guid}")
        self.assertEqual(detail.status_code, 404)
        libs = (await self.client.get(
            "/v/api/v1/mediadb/list")).json()["data"]
        self.assertFalse(any(x["guid"]
                             == standalone_libs.standalone_lib_guid(sid)
                             for x in libs))
        # 启用恢复：同一 guid 回来
        await post_admin(self.client, "/v/api/ext/dblib/toggle",
                         json={"id": sid, "enabled": True})
        browse = await self._browse(sid)
        self.assertEqual(browse["total"], 3)
        self.assertIn(guid, self._guids(browse))
        # 同名重传覆盖：条数更新、vod_id 相同 guid 不变
        rows_v2 = [
            {"vod_id": "a1", "title": "本地测试片甲改", "type_name": "剧情",
             "vod_year": "2024", "vod_content": "新简介",
             "vod_pic": "https://img.example/a.jpg",
             "play_url": "https://cdn.example/a2.m3u8"},
            {"vod_id": "a9", "title": "新增片", "type_name": "剧情",
             "vod_year": "2026", "vod_content": "",
             "vod_pic": "", "play_url": "https://cdn.example/a9.m3u8"},
        ]
        r = await self._upload(self._synthetic(rows_v2), "测试库.db")
        data2 = r.json()["data"]
        self.assertTrue(data2["overwritten"])
        self.assertEqual((data2["id"], data2["count"]), (sid, 2))
        browse = await self._browse(sid)
        self.assertIn(guid, self._guids(browse))
        # 改名不改 id/guid
        r = await post_admin(self.client, "/v/api/ext/dblib/update",
                             json={"id": sid, "name": "改名库"})
        self.assertEqual(r.json()["data"]["name"], "改名库")
        browse = await self._browse(sid)
        self.assertIn(guid, self._guids(browse))
        # 删除：文件与源行一并消失
        r = await post_admin(self.client, "/v/api/ext/dblib/remove",
                             json={"id": sid})
        self.assertEqual(r.json()["code"], 0)
        self.assertFalse(dblib.db_path(sid).exists())
        libs = (await get_admin(self.client,
            "/v/api/ext/dblib/list")).json()["data"]["libs"]
        self.assertEqual(libs, [])

    async def test_adult_checkbox_isolation_and_icon(self):
        # 导入处无成人勾选：即使旧调用带 adult=1 也默认不勾、不带图标
        r = await self._upload(self._synthetic(), "成人测试.db", adult=True)
        data = r.json()["data"]
        self.assertFalse(data["adult"])
        sid = data["id"]
        libs = (await self.client.get(
            "/v/api/v1/mediadb/list")).json()["data"]
        card = next(x for x in libs if x["guid"]
                    == standalone_libs.standalone_lib_guid(sid))
        self.assertNotIn("🔞", card["title"])
        rows = (await self.client.get(
            "/v/api/v1/search/list",
            params={"q": "本地测试片甲"})).json()["data"]
        self.assertTrue(any("本地测试片甲" in x["title"] for x in rows))
        # 管理台文案：导入处无勾选，列表里是「启用成人库显示」
        admin_html = (Path(__file__).resolve().parents[1]
                      / "proxy/assets/admin.html").read_text(
                          encoding="utf-8")
        self.assertNotIn("dblibAdult", admin_html)
        self.assertIn("启用成人库显示", admin_html)
        # 说明保留到「可改名」为止；无库时列表整块不出现
        self.assertIn("可改名。</p>", admin_html)
        self.assertNotIn("暂无本地 .db 库", admin_html)
        self.assertIn('box.style.display="none"', admin_html)
        # 已导入列表勾「启用成人库显示」才带 🔞 并隔离
        await post_admin(self.client, "/v/api/ext/dblib/update",
                         json={"id": sid, "adult": True})
        libs = (await self.client.get(
            "/v/api/v1/mediadb/list")).json()["data"]
        card = next(x for x in libs if x["guid"]
                    == standalone_libs.standalone_lib_guid(sid))
        self.assertIn("🔞", card["title"])
        rows = (await self.client.get(
            "/v/api/v1/search/list",
            params={"q": "本地测试片甲"})).json()["data"]
        self.assertFalse(any("本地测试片甲" in x["title"] for x in rows))
        browse = await self._browse(sid, keyword="本地测试片甲")
        self.assertEqual(browse["total"], 1)
        # 同名重传保留列表开关状态，不重置
        r = await self._upload(self._synthetic(), "成人测试.db",
                               adult=False)
        self.assertTrue(r.json()["data"]["adult"])
        # 取消勾选恢复：去图标、回全局搜索
        await post_admin(self.client, "/v/api/ext/dblib/update",
                         json={"id": sid, "adult": False})
        libs = (await self.client.get(
            "/v/api/v1/mediadb/list")).json()["data"]
        card = next(x for x in libs if x["guid"]
                    == standalone_libs.standalone_lib_guid(sid))
        self.assertNotIn("🔞", card["title"])
        rows = (await self.client.get(
            "/v/api/v1/search/list",
            params={"q": "本地测试片甲"})).json()["data"]
        self.assertTrue(any("本地测试片甲" in x["title"] for x in rows))

    async def test_direct_play_switch_real_chain(self):
        # 默认代理：play_link 走 preset；勾「直连播放」后各入口给原地址；
        # 取消恢复代理；同名重传保留开关。
        r = await self._upload(self._synthetic(), "直连测试.db")
        data = r.json()["data"]
        self.assertFalse(data["direct_play"])
        sid = data["id"]
        admin_html = (Path(__file__).resolve().parents[1]
                      / "proxy/assets/admin.html").read_text(
                          encoding="utf-8")
        self.assertIn("直连播放", admin_html)
        browse = await self._browse(sid, keyword="本地测试片甲")
        guid = next(iter(self._guids(browse)))
        mg = storemod.media_guid(guid)
        origin = f"{self.media.base}/media/list.m3u8"

        async def play_link():
            play = (await self.client.post("/v/api/v1/play/play", json={
                "media_guid": mg,
                "video_guid": storemod.video_guid(guid)})).json()["data"]
            return play["play_link"]

        self.assertIn("preset.m3u8", await play_link())
        # 勾直连
        r = await post_admin(self.client, "/v/api/ext/dblib/update",
                             json={"id": sid, "direct_play": True})
        self.assertTrue(r.json()["data"]["direct_play"])
        libs = (await get_admin(self.client,
            "/v/api/ext/dblib/list")).json()["data"]["libs"]
        self.assertTrue(libs[0]["direct_play"])
        await self._browse(sid, keyword="本地测试片甲")
        self.assertEqual(await play_link(), origin)
        # media/range、preset、main、direct 旧链接一律 302 原地址
        for path in (f"/v/api/v1/media/range/{mg}",
                     f"/v/media/online/{mg}/preset.m3u8?index=0&line=本地库",
                     f"/v/media/online/{mg}/main.m3u8?index=0&line=本地库",
                     f"/v/media/online/{mg}/direct?index=0&line=本地库"):
            resp = await self.client.get(path, follow_redirects=False)
            self.assertEqual(resp.status_code, 302, path)
            self.assertEqual(resp.headers["location"], origin, path)
        # 同名重传保留直连开关
        r = await self._upload(self._synthetic(), "直连测试.db")
        self.assertTrue(r.json()["data"]["direct_play"])
        # 取消恢复代理
        await post_admin(self.client, "/v/api/ext/dblib/update",
                         json={"id": sid, "direct_play": False})
        await self._browse(sid, keyword="本地测试片甲")
        self.assertIn("preset.m3u8", await play_link())

    async def test_poster_and_play_variants_real_chain(self):
        # 真机形态：协议相对海报、无扩展名/mov 播放、JSON 播放值、
        # 签名 URL 带 $。此前海报空白、播放集被可播过滤吃掉。
        host = self.media.base.split("://", 1)[1]
        rows = [
            {"vod_id": "v1", "title": "变体片一", "type_name": "剧情",
             "vod_pic": f"//{host}/media/poster.jpg",
             "play_url": f"{self.media.base}/media/list.m3u8"},
            {"vod_id": "v2", "title": "变体片二", "type_name": "剧情",
             "vod_pic": f'["{self.media.base}/media/poster.jpg"]',
             "play_url": "https://cdn.example/play?id=9&sig=a$b"},
            {"vod_id": "v3", "title": "变体片三", "type_name": "剧情",
             "vod_pic": "",
             "vod_play_url": "正片$https://cdn.example/a.mov"},
        ]
        r = await self._upload(self._synthetic(rows), "变体库.db")
        self.assertEqual(r.status_code, 200, r.text[:300])
        sid = r.json()["data"]["id"]
        browse = await self._browse(sid)
        self.assertEqual(browse["total"], 3)
        for row in browse["list"][:2]:
            self.assertTrue(row["poster"].startswith("/online/"), row)
        # 海报 token 真实抓图（本地媒体服务）
        poster_path = browse["list"][0]["poster"]
        img = await self.client.get(poster_path)
        self.assertEqual(img.status_code, 200)
        self.assertIn("image", img.headers.get("content-type", ""))
        # 库根详情带海报
        lib_guid = standalone_libs.standalone_lib_guid(sid)
        root = (await self.client.get(
            f"/v/api/v1/item/{lib_guid}")).json()["data"]
        self.assertTrue(root["poster"].startswith("/online/"))
        # 管理台浏览：海报 token + 播放线路摘要
        admin = (await get_admin(self.client,
            "/v/api/ext/dblib/browse", params={"id": sid})).json()["data"]
        self.assertTrue(admin["list"][0]["poster"].startswith("/online/"))
        self.assertTrue(all(x["lines"] and x["lines"][0]["playable"]
                            for x in admin["list"]))
        # 无扩展名播放地址进 store 索引（target_lines 不为空）
        guid2 = next(g for g in self._guids(browse)
                     if (self.store.get_title_by_guid(g) or {})
                     .get("title") == "变体片二")
        brief2 = self.store.get_title_by_guid(guid2)
        target = self.store.resolve_episode(guid2)
        self.assertIsNotNone(target)
        self.assertIn("sig=a$b", target["url"])
        self.assertTrue(self.store.target_lines(target))
        self.assertTrue(brief2["poster"].startswith("http"))
        # TV 旧线路墙卡必须带 poster（此前只有 posters 被白名单剥掉）；
        # 新卡直达详情，旧文件夹 guid 兼容路径仍验
        folder = "fnmedia-line-folder:" + browse["list"][0]["guid"]
        tv = await self.client.post(
            "/v/api/v1/item/list",
            json={"ancestor_guid": folder, "page": 1, "page_size": 22},
            headers={"User-Agent": "trim.media TV AndroidTV"})
        tv_rows = tv.json()["data"]["list"]
        self.assertTrue(tv_rows and tv_rows[0]["poster"].startswith(
            "/online/"), tv_rows)
        # 冷 brief（淘汰/重启）详情反查本地库重建，不透传 404
        self.assertIsNotNone(dblib.find_by_guid(
            guid2, self.config.all_sources()))
        self.store._titles.pop(guid2, None)
        self.store._orig.pop(guid2, None)
        self.store._rebuild_index()
        cold = await self.client.get(f"/v/api/v1/item/{guid2}")
        self.assertEqual(cold.status_code, 200, cold.text[:300])
        self.assertTrue(cold.json()["data"]["posters"].startswith(
            "/online/"))

    async def test_no_vod_id_detail_and_without_rowid(self):
        cols = ["title", "vod_pic", "play_url", "type_name"]
        rows = [{"title": f"无id片{i}", "vod_pic": "",
                 "play_url": f"https://cdn.example/{i}.m3u8",
                 "type_name": "剧情"} for i in range(3)]
        data = _make_db(self.tmp / "noid.db", rows, columns=cols)
        r = await self._upload(data, "无id库.db")
        self.assertEqual(r.status_code, 200, r.text[:300])
        sid = r.json()["data"]["id"]
        src = next(s for s in self.config.all_sources()
                   if s["id"] == sid)
        # rowid 定位：第二条详情不是第一条
        self.assertEqual(dblib.detail(src, "2").title, "无id片1")
        # WITHOUT ROWID 且无 id 列：明示报错不建空库
        p = self.tmp / "wor.db"
        con = sqlite3.connect(p)
        con.execute("CREATE TABLE videos (title TEXT PRIMARY KEY,"
                    " play_url TEXT) WITHOUT ROWID")
        con.execute("INSERT INTO videos VALUES ('片',"
                    " 'https://cdn.example/a.m3u8')")
        con.commit()
        con.close()
        r = await self._upload(p.read_bytes(), "无rowid.db")
        self.assertEqual(r.status_code, 400)
        self.assertIn("WITHOUT ROWID", r.json()["msg"])

    async def test_series_episodes_grouped_and_selectable(self):
        base = self.media.base
        rows = [
            # 单行多集 + $$$ 多线路（vod_play_from 对齐），play_url 同址去重
            {"vod_id": "s1", "title": "单行剧", "type_name": "电视剧",
             "vod_pic": "https://img.example/s.jpg",
             "play_url": "https://cdn.example/a1.m3u8",
             "vod_play_url":
                 "第2集$https://cdn.example/a2.m3u8"
                 "#第1集$https://cdn.example/a1.m3u8"
                 "$$$第1集$https://cdn.example/b1.m3u8"
                 "#第2集$https://cdn.example/b2.m3u8",
             "vod_play_from": "线路甲$$$线路乙"},
            # 同剧多行（乱序、类型写电影也不能吞选集）
            {"vod_id": "m2", "title": "长剧 第2集", "type_name": "电影",
             "vod_pic": "https://img.example/m.jpg",
             "play_url": f"{base}/media/list.m3u8"},
            {"vod_id": "m1", "title": "长剧 第1集", "type_name": "电影",
             "vod_pic": "https://img.example/m.jpg",
             "play_url": "https://cdn.example/m1.m3u8"},
            {"vod_id": "m3", "title": "长剧 第3集", "type_name": "电影",
             "vod_pic": "https://img.example/m.jpg",
             "play_url": "https://cdn.example/m3.m3u8"},
            # 第二季单独成卡
            {"vod_id": "n1", "title": "长剧 S02E01", "type_name": "电视剧",
             "play_url": "https://cdn.example/n1.m3u8"},
            {"vod_id": "n2", "title": "长剧 S02E02", "type_name": "电视剧",
             "play_url": "https://cdn.example/n2.m3u8"},
            # 同 vod_id 多行各带一集（旧实现只取第一行丢集）
            {"vod_id": "dup", "title": "同id剧 第1集",
             "type_name": "电视剧",
             "play_url": "https://cdn.example/d1.m3u8"},
            {"vod_id": "dup", "title": "同id剧 第2集",
             "type_name": "电视剧",
             "play_url": "https://cdn.example/d2.m3u8"},
            # 电影同名/续集不误合并
            {"vod_id": "f1", "title": "同名片", "type_name": "电影",
             "play_url": "https://cdn.example/f1.m3u8"},
            {"vod_id": "f2", "title": "同名片", "type_name": "电影",
             "play_url": "https://cdn.example/f2.m3u8"},
            {"vod_id": "f3", "title": "同名片 第2部", "type_name": "电影",
             "play_url": "https://cdn.example/f3.m3u8"},
        ]
        cols = ["vod_id", "title", "vod_pic", "play_url", "vod_play_url",
                "vod_play_from", "vod_content", "type_name", "vod_year",
                "vod_remarks", "content_type"]
        data = _make_db(self.tmp / "series.db", rows, columns=cols)
        r = await self._upload(data, "剧集库.db")
        self.assertEqual(r.status_code, 200, r.text[:300])
        payload = r.json()["data"]
        sid = payload["id"]
        # 11 行 -> 7 张卡（单行剧/长剧/长剧第二季/同id剧/3 部电影）
        self.assertEqual(payload["count"], 7)
        self.assertEqual(payload["total_rows"], 11)
        browse = await self._browse(sid, page_size=22)
        self.assertEqual(browse["total"], 7)
        titles = [x["title"] for x in browse["list"]]
        self.assertEqual(sum(t.startswith("长剧 ·")
                             for t in titles), 1, titles)
        src = next(s for s in self.config.all_sources()
                   if s["id"] == sid)
        # 库内搜索同剧只出一张卡
        hits = dblib.search(src, "长剧")
        self.assertEqual([t.title for t in hits],
                         ["长剧", "长剧 第2季"])
        series = hits[0]
        self.assertEqual(series.remarks, "全3集")
        eps = next(iter(series.sources.values()))
        self.assertEqual([e.title for e in eps],
                         ["第1集", "第2集", "第3集"])
        # 成员行旧 id 直达整剧
        self.assertEqual(dblib.detail(src, "m2").title, "长剧")
        member_guid = hashlib.md5(f"on_{sid}_m2".encode()).hexdigest()
        self.assertEqual(
            dblib.find_by_guid(member_guid,
                               self.config.all_sources()).title, "长剧")
        # 单行多线路：线名对齐、集序整理、play_url 同址不重复成集
        single = dblib.detail(src, "s1")
        self.assertEqual(list(single.sources), ["线路甲", "线路乙"])
        for line_eps in single.sources.values():
            self.assertEqual([e.title for e in line_eps],
                             ["第1集", "第2集"])
        # 详情 TV + season/episode 选集墙
        guid = storemod.make_guid(series)
        detail = (await self.client.get(
            f"/v/api/v1/item/{guid}")).json()["data"]
        self.assertEqual(detail["type"], "TV")
        self.assertEqual(detail["number_of_episodes"], 3)
        seasons = (await self.client.get(
            f"/v/api/v1/season/list/{guid}")).json()["data"]
        self.assertEqual(len(seasons), 1)
        episodes = (await self.client.get(
            f"/v/api/v1/episode/list/{seasons[0]['guid']}"
        )).json()["data"]
        self.assertEqual([e["title"] for e in episodes],
                         ["第1集", "第2集", "第3集"])
        self.assertEqual([e["episode_number"] for e in episodes],
                         [1, 2, 3])
        # 切集：第 2 集解析到第 2 集地址，集 guid 互不相同（进度按集）
        target = self.store.resolve_episode(guid, ep_index=1)
        self.assertIn("/media/list.m3u8", target["url"])
        self.assertEqual(target["index"], 1)
        self.assertEqual(target["total"], 3)
        ep_guids = [e["guid"] for e in episodes]
        self.assertEqual(len(set(ep_guids)), 3)
        # 电影同名仍是 3 张独立卡
        movies = dblib.search(src, "同名片")
        self.assertEqual(len(movies), 3)

    async def test_no_poster_placeholder_and_tmdb_priority(self):
        # 无海报列 / 海报列全空 / 相对路径 / 非 http 形态：墙、详情、
        # TV 线路墙、库卡、管理台都不能空白；导入提示明示无海报。
        cols = ["vod_id", "title", "play_url", "type_name", "vod_year"]
        rows = [
            {"vod_id": "p1", "title": "无海报电影", "type_name": "剧情",
             "vod_year": "2024",
             "play_url": f"{self.media.base}/media/list.m3u8"},
            {"vod_id": "p2", "title": "无海报剧集 第1集",
             "type_name": "电视剧", "vod_year": "2024",
             "play_url": "https://cdn.example/p2.m3u8"},
            {"vod_id": "p3", "title": "无海报剧集 第2集",
             "type_name": "电视剧", "vod_year": "2024",
             "play_url": "https://cdn.example/p3.m3u8"},
        ]
        data = _make_db(self.tmp / "noposter.db", rows, columns=cols)
        r = await self._upload(data, "无海报库.db")
        self.assertEqual(r.status_code, 200, r.text[:300])
        payload = r.json()["data"]
        self.assertEqual(payload["poster_field"], "")
        self.assertTrue(payload["poster_missing"])
        self.assertEqual(payload["poster_usable"], 0)
        self.assertIn("无海报列", payload["poster_notice"])
        sid = payload["id"]
        browse = await self._browse(sid)
        self.assertEqual(browse["total"], 2)  # 剧集两行合并一张卡
        self.assertTrue(all(x["poster"].startswith("/online/")
                            for x in browse["list"]), browse["list"])
        img = await self.client.get(browse["list"][0]["poster"])
        self.assertEqual(img.status_code, 200)
        self.assertIn("image/", img.headers.get("content-type", ""))
        self.assertGreater(len(img.content), 1000)
        guid = next(iter(self._guids(browse)))
        detail = (await self.client.get(
            f"/v/api/v1/item/{guid}")).json()["data"]
        self.assertTrue(detail["posters"].startswith("/online/"), detail)
        self.assertTrue(detail["backdrops"].startswith("/online/"))
        # TV 旧线路墙卡海报不空白（旧文件夹 guid 兼容）
        folder = "fnmedia-line-folder:" + browse["list"][0]["guid"]
        tv = await self.client.post(
            "/v/api/v1/item/list",
            json={"ancestor_guid": folder, "page": 1, "page_size": 22},
            headers={"User-Agent": "trim.media TV AndroidTV"})
        tv_rows = tv.json()["data"]["list"]
        self.assertTrue(tv_rows and tv_rows[0]["poster"].startswith(
            "/online/"), tv_rows)
        # 库卡与库根详情有封面
        libs = (await self.client.get(
            "/v/api/v1/mediadb/list")).json()["data"]
        card = next(x for x in libs if x["guid"]
                    == standalone_libs.standalone_lib_guid(sid))
        self.assertTrue(card["poster"].startswith("/online/"), card)
        self.assertTrue(card["posters"])
        root = (await self.client.get(
            "/v/api/v1/item/"
            + standalone_libs.standalone_lib_guid(sid))).json()["data"]
        self.assertTrue(root["poster"].startswith("/online/"), root)
        # 管理台浏览同样不空白，且明示原始海报缺失
        admin = (await get_admin(self.client,
            "/v/api/ext/dblib/browse", params={"id": sid})).json()["data"]
        self.assertTrue(all(x["poster"].startswith("/online/")
                            for x in admin["list"]))
        self.assertTrue(all(not x["poster_raw"] for x in admin["list"]))

        # 海报列存在但全空/相对/非 http：同样占位，提示无可用海报
        rows2 = [
            {"vod_id": "q1", "title": "空海报片", "type_name": "剧情",
             "vod_pic": "", "play_url": "https://cdn.example/q1.m3u8"},
            {"vod_id": "q2", "title": "相对海报片", "type_name": "剧情",
             "vod_pic": "poster/q2.jpg",
             "play_url": "https://cdn.example/q2.m3u8"},
            {"vod_id": "q3", "title": "本地海报片", "type_name": "剧情",
             "vod_pic": "file:///mnt/poster/q3.jpg",
             "play_url": "https://cdn.example/q3.m3u8"},
        ]
        r = await self._upload(self._synthetic(rows2), "坏海报库.db")
        payload2 = r.json()["data"]
        self.assertEqual(payload2["poster_field"], "vod_pic")
        self.assertTrue(payload2["poster_missing"])
        self.assertEqual(payload2["poster_usable"], 0)
        self.assertIn("无可用海报", payload2["poster_notice"])
        browse2 = await self._browse(payload2["id"])
        self.assertTrue(all(x["poster"].startswith("/online/")
                            for x in browse2["list"]))

        # TMDB 有 Key 时优先补真海报（详情触发 + 缓存回墙），
        # 成人库不外查只占位。
        import asyncio as _asyncio
        from unittest.mock import AsyncMock
        import tmdb_client
        self.config.save({"tmdb_enabled": True,
                          "tmdb_api_key": "test-key"})
        lookup = AsyncMock(return_value={
            "poster": "https://image.tmdb.org/t/p/original/tmdb-p1.jpg",
            "backdrop": "", "overview": "", "original_title": "",
            "release_date": "", "tmdb_id": 1, "vote_average": 0})
        with patch.object(tmdb_client, "lookup", lookup):
            detail = (await self.client.get(
                f"/v/api/v1/item/{guid}")).json()["data"]
            self.assertTrue(detail["posters"].startswith("/online/"))
            import base64 as _b64
            tok = detail["posters"].split("/online/", 1)[1]
            tok = tok.split(".jpg", 1)[0]
            raw = _b64.urlsafe_b64decode(
                tok + "=" * (-len(tok) % 4)).decode()
            self.assertIn("image.tmdb.org", raw)
            # 缓存回墙：重浏览不再被空海报覆盖
            browse = await self._browse(sid)
            posters = [x["poster"] for x in browse["list"]]
            raws = []
            for p in posters:
                t = p.split("/online/", 1)[1].split(".jpg", 1)[0]
                raws.append(_b64.urlsafe_b64decode(
                    t + "=" * (-len(t) % 4)).decode())
            self.assertTrue(any("image.tmdb.org" in x for x in raws),
                            raws)
            # 成人库：不外查 TMDB，详情仍占位不空白
            await post_admin(self.client, "/v/api/ext/dblib/update",
                             json={"id": payload2["id"], "adult": True})
            browse2 = await self._browse(payload2["id"])
            guid2 = next(iter(self._guids(browse2)))
            await _asyncio.sleep(0.2)  # 等海报墙后台补图落定
            calls_before = lookup.await_count
            detail2 = (await self.client.get(
                f"/v/api/v1/item/{guid2}")).json()["data"]
            await _asyncio.sleep(0.05)
            self.assertEqual(lookup.await_count, calls_before)
            self.assertTrue(detail2["posters"].startswith("/online/"))


    async def test_direct_play_checkbox(self):
        # 默认关：list 返回 direct_play=False，播放走 preset 代理链。
        rows = [
            {"vod_id": "d1", "title": "直连测试片", "type_name": "剧情",
             "vod_pic": "https://img.example/d.jpg",
             "play_url": f"{self.media.base}/media/list.m3u8"},
            {"vod_id": "d2", "title": "直连电影", "type_name": "剧情",
             "vod_pic": "https://img.example/e.jpg",
             "play_url": "https://cdn.example/movie.mp4"},
        ]
        r = await self._upload(self._synthetic(rows), "直连库.db")
        self.assertEqual(r.status_code, 200, r.text[:300])
        data = r.json()["data"]
        sid = data["id"]
        self.assertFalse(data["direct_play"])
        libs = (await get_admin(self.client,
            "/v/api/ext/dblib/list")).json()["data"]["libs"]
        self.assertFalse(libs[0]["direct_play"])
        browse = await self._browse(sid)
        guid = next(g for g in self._guids(browse)
                    if (self.store.get_title_by_guid(g) or {})
                    .get("title") == "直连测试片")
        mg = storemod.media_guid(guid)
        raw = f"{self.media.base}/media/list.m3u8"
        play = (await self.client.post("/v/api/v1/play/play", json={
            "media_guid": mg,
            "video_guid": storemod.video_guid(guid)})).json()["data"]
        self.assertIn("preset.m3u8", play["play_link"])
        # 管理台有直连勾选与说明
        admin_html = (Path(__file__).resolve().parents[1]
                      / "proxy/assets/admin.html").read_text(
                          encoding="utf-8")
        self.assertIn("directDblib", admin_html)
        self.assertIn("不经代理/去广告/竞速", admin_html)
        # 勾直连：持久化 + list 返回，切换即时生效（不重启不重浏览）
        r = await post_admin(self.client, "/v/api/ext/dblib/update",
                             json={"id": sid, "direct_play": True})
        self.assertTrue(r.json()["data"]["direct_play"])
        src = next(s for s in self.config.all_sources()
                   if s["id"] == sid)
        self.assertTrue(src["direct_play"])
        libs = (await get_admin(self.client,
            "/v/api/ext/dblib/list")).json()["data"]["libs"]
        self.assertTrue(libs[0]["direct_play"])
        # play/play 直给原始地址，未改写
        play = (await self.client.post("/v/api/v1/play/play", json={
            "media_guid": mg,
            "video_guid": storemod.video_guid(guid)})).json()["data"]
        self.assertEqual(play["play_link"], raw)
        self.assertEqual(play["wrapper"], "HLS")
        # 旧 preset/main/direct/media-range 链接一律 302 原始地址
        for path in (f"/v/media/online/{mg}/preset.m3u8",
                     f"/v/media/online/{mg}/main.m3u8",
                     f"/v/media/online/{mg}/direct",
                     f"/v/api/v1/media/range/{mg}"):
            resp = await self.client.get(path)
            self.assertEqual(resp.status_code, 302, path)
            self.assertEqual(resp.headers["location"], raw, path)
        # mp4 同样直给原始地址
        guid2 = next(g for g in self._guids(browse)
                     if (self.store.get_title_by_guid(g) or {})
                     .get("title") == "直连电影")
        play2 = (await self.client.post("/v/api/v1/play/play", json={
            "media_guid": storemod.media_guid(guid2),
            "video_guid": storemod.video_guid(guid2)})).json()["data"]
        self.assertEqual(play2["play_link"],
                         "https://cdn.example/movie.mp4")
        self.assertEqual(play2["wrapper"], "MP4")
        # 同名重传保留直连开关
        r = await self._upload(self._synthetic(rows), "直连库.db")
        self.assertTrue(r.json()["data"]["direct_play"])
        # 取消勾选即时恢复旧路径
        await post_admin(self.client, "/v/api/ext/dblib/update",
                         json={"id": sid, "direct_play": False})
        await self._browse(sid)  # 重传清 brief 后浏览重建（既有行为）
        play = (await self.client.post("/v/api/v1/play/play", json={
            "media_guid": mg,
            "video_guid": storemod.video_guid(guid)})).json()["data"]
        self.assertIn("preset.m3u8", play["play_link"])
        # playback_target 优先级：client_direct 胜 dblib 代理判定
        self.assertEqual(playback_target.mode(
            {"dblib": True, "client_direct": True, "m3u8": True}),
            "client_direct")
        self.assertEqual(playback_target.mode(
            {"dblib": True, "m3u8": True}), "hls")
        self.assertEqual(playback_target.mode(
            {"dblib": True, "m3u8": False}), "direct")
        # helper：线路名前缀认源、多库不串开关、非 http 不直连
        sources = [
            {"id": "db-a", "kind": "dblib", "direct_play": True},
            {"id": "db-b", "kind": "dblib", "direct_play": False},
        ]
        t = {"dblib": True, "line": "db-b::本地库",
             "url": "https://cdn.example/a.m3u8"}
        self.assertFalse(dblib.apply_direct_play(
            t, sources, provider="db-a"))
        self.assertNotIn("client_direct", t)
        t = {"dblib": True, "line": "db-a::本地库",
             "url": "https://cdn.example/a.m3u8"}
        self.assertTrue(dblib.apply_direct_play(t, sources))
        self.assertTrue(t["client_direct"])
        t = {"dblib": True, "line": "本地库",
             "url": "ftp://cdn.example/a.m3u8"}
        self.assertFalse(dblib.apply_direct_play(
            t, sources, provider="db-a"))

    async def test_oversize_rejected(self):
        with patch.object(dblib, "MAX_BYTES", 1024):
            r = await self._upload(b"x" * 2048, "大.db")
        self.assertEqual(r.status_code, 400)
        self.assertIn("200MB", r.json()["msg"])

    async def test_multiple_libs_coexist(self):
        r1 = await self._upload(self._synthetic(), "库一.db")
        r2 = await self._upload(self._synthetic(), "库二.db")
        self.assertNotEqual(r1.json()["data"]["id"],
                            r2.json()["data"]["id"])
        libs = (await get_admin(self.client,
            "/v/api/ext/dblib/list")).json()["data"]["libs"]
        self.assertEqual(len(libs), 2)
        for lib in libs:
            browse = await self._browse(lib["id"])
            self.assertEqual(browse["total"], 3)
