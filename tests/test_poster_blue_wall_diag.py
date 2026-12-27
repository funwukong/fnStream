"""修 bug「.db海报蓝墙（诊断批）」真实链路回归。

池田截图 12.21 影视 1000 条海报全蓝紫占位：图床对裸 UA 403、
首屏同 host 现抓排队占位、客户端不自动重刷。本批：完整浏览器
UA+Accept、403 带本站 Referer 重试、refill 并发 4、导入/库列表/
开库预热首屏、占位 no-cache、管理台海报诊断、成人勾选契约钉死。
全部走真实 HTTP 图床 + 真实导入/列表/token 抓图，不 mock 被修路径。
"""
from __future__ import annotations

import asyncio
import os
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.parse import quote

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as appmod
import config as configmod
import history as histmod
import item_routes
import poster_proxy
import poster_serve
import standalone_libs
from admin_requests import get_admin
import store as storemod

JPEG = b"\xff\xd8\xff\xe0" + b"\x11" * 400


class _Origin:
    """真实图床：无完整 UA 403；/referer.jpg 无本站 Referer 403。"""

    def __init__(self):
        outer = self
        self.hits = []  # (path, ua, accept, referer)
        self.lock = threading.Lock()
        self.delay = 0.25

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                ua = self.headers.get("User-Agent", "")
                accept = self.headers.get("Accept", "")
                referer = self.headers.get("Referer", "")
                with outer.lock:
                    outer.hits.append((self.path, ua, accept, referer))
                if outer.delay:
                    time.sleep(outer.delay)
                status, body, ctype = 200, JPEG, "image/jpeg"
                if "Chrome/" not in ua or "image/" not in accept:
                    status, body, ctype = 403, b"forbidden", "text/html"
                elif self.path.startswith("/referer") and \
                        not referer.startswith("http://127.0.0.1"):
                    status, body, ctype = 403, b"hotlink", "text/html"
                elif self.path.startswith("/bad"):
                    status, body, ctype = 404, b"nf", "text/html"
                self.send_response(status)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever,
                                       daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.server.server_port}"

    def stop(self):
        self.server.shutdown()
        self.server.server_close()


def _make_db(path: Path, rows) -> bytes:
    cols = ["vod_id", "title", "vod_pic", "play_url", "type_name",
            "vod_year", "vod_remarks"]
    Path(path).unlink(missing_ok=True)
    con = sqlite3.connect(path)
    con.execute(f"CREATE TABLE videos ({', '.join(cols)})")
    for row in rows:
        con.execute(
            f"INSERT INTO videos VALUES ({', '.join('?' * len(cols))})",
            [row.get(c, "") for c in cols])
    con.commit()
    con.close()
    return path.read_bytes()


class PosterBlueWallDiagTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.origin = _Origin()
        self.addCleanup(self.origin.stop)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.tmp = Path(temp.name)
        env = patch.dict(os.environ, {"FNM_STATE_DIR": str(self.tmp),
                                      "FNM_ALLOW_PRIVATE_SOURCES": "1"})
        env.start()
        self.addCleanup(env.stop)
        for module, filename in [(configmod, "config"),
                                 (storemod, "titles"),
                                 (histmod, "history")]:
            item = patch.object(module, "_STATE",
                                self.tmp / (filename + ".json"))
            item.start()
            self.addCleanup(item.stop)
        self.config = configmod.Config()
        self.config.save({"sources": [], "removed_ids": [],
                          "source_proxy": "",
                          "source_proxy_mode": "off"})
        self.store = storemod.Store()
        self.addCleanup(self.store.close)
        self.history = histmod.History()
        for module, name, value in [
                (appmod, "config", self.config),
                (appmod, "store", self.store),
                (appmod, "history", self.history),
                (storemod, "store", self.store),
                (configmod, "config", self.config),
                (appmod, "_schedule_routes_refresh", lambda: None)]:
            item = patch.object(module, name, value)
            item.start()
            self.addCleanup(item.stop)
        admin = patch.object(appmod.fnusersmod, "resolve", return_value={
            "known": True, "guid": "admin-guid", "name": "admin",
            "is_admin": True, "token": "tok-admin"})
        admin.start()
        self.addCleanup(admin.stop)
        appmod._AGG_CACHE.clear()
        item_routes._ITEM_LIST_CACHE.clear()
        poster_proxy.reset_ok_cache()
        poster_proxy.reset_poster_counters()
        poster_serve._POSTER_REFILLING.clear()
        poster_serve._POSTER_PREWARMED_AT.clear()
        disk = patch.object(poster_proxy, "_POSTER_DISK_DIR",
                            self.tmp / "poster_disk")
        disk.start()
        self.addCleanup(disk.stop)
        self.network = httpx.AsyncClient(trust_env=False, timeout=10)
        self.addAsyncCleanup(self.network.aclose)
        appmod.app.state.ext = self.network
        appmod.app.state.up = self.network
        # 全量时 app.state.poster 可能已被先行用例 lifespan 关闭，
        # 残留死池会让 poster_client 回退假 ext；每用例换新专用池。
        appmod.app.state.poster = poster_proxy.make_poster_client()
        self.addAsyncCleanup(appmod.app.state.poster.aclose)
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=appmod.app),
            base_url="http://fnmedia.test")
        self.addAsyncCleanup(self.client.aclose)

    async def _upload(self, data: bytes, filename: str):
        return await self.client.post(
            f"/v/api/ext/dblib/upload?filename={quote(filename)}&adult=0",
            content=data,
            headers={"x-fnmedia-admin-token":
                     self.config.read("admin_token"),
                     "Content-Type": "application/octet-stream"})

    async def test_import_list_poster_tokens_real_fetch_count(self):
        """导入 24 条同 host 海报 → 开库列表 → token 真抓图计数。

        导入后预热 + 开库预热应让首屏绝大多数最终为真图（非占位），
        且图床收到的全是完整 UA + 图片 Accept。"""
        rows = [{"vod_id": f"v{i}", "title": f"蓝墙测试片{i}",
                 "type_name": "剧情", "vod_year": "2024",
                 "vod_pic": f"{self.origin.base}/img/{i}.jpg",
                 "play_url": "https://cdn.example/x.m3u8"}
                for i in range(24)]
        r = await self._upload(_make_db(self.tmp / "a.db", rows),
                               "蓝墙测试.db")
        self.assertEqual(r.status_code, 200, r.text[:300])
        data = r.json()["data"]
        self.assertEqual((data["count"], data["poster_usable"]), (24, 24))
        sid = data["id"]
        # 管理台库列表（触发预热）+ 客户端开库列表
        libs = (await get_admin(self.client,
            "/v/api/ext/dblib/list")).json()["data"]["libs"]
        self.assertEqual(len(libs), 1)
        browse = (await self.client.post("/v/api/v1/item/list", json={
            "ancestor_guid": standalone_libs.standalone_lib_guid(sid),
            "page": 1, "page_size": 24})).json()["data"]
        self.assertEqual(browse["total"], 24)
        posters = [x["poster"] for x in browse["list"]]
        self.assertTrue(all(p.startswith("/online/") for p in posters))
        # 等预热/回填补齐后逐张走 token 真抓（命中正缓存也算真图）
        deadline = time.monotonic() + 20
        got = 0
        while time.monotonic() < deadline:
            resps = await asyncio.gather(*(
                self.client.get(p) for p in posters))
            got = sum(1 for x in resps if x.content == JPEG)
            if got == 24:
                break
            await asyncio.sleep(0.5)
        self.assertEqual(got, 24, f"首屏真图 {got}/24")
        self.assertTrue(self.origin.hits)
        for _path, ua, accept, _ref in self.origin.hits:
            self.assertIn("Chrome/", ua)
            self.assertIn("image/", accept)

    async def test_403_referer_retry_and_diagnostics(self):
        """403 防盗链带本站 Referer 重试成功；真失败进诊断接口。"""
        import inject
        self.origin.delay = 0
        tok = inject._poster(
            f"{self.origin.base}/referer.jpg").split("/online/", 1)[1]
        r = await appmod._serve_online_poster(
            tok, _Req(appmod.app.state.poster))
        if r.body != JPEG:  # 全量负载下排队占位时按重进语义再取一次
            await asyncio.sleep(0.5)
            r = await appmod._serve_online_poster(
                tok, _Req(appmod.app.state.poster))
        self.assertEqual(r.body, JPEG)
        hits = [h for h in self.origin.hits
                if h[0].startswith("/referer")]
        self.assertGreaterEqual(len(hits), 2)  # 首抓 403 + Referer 重试 200
        self.assertTrue(any(h[3].startswith("http://127.0.0.1") for h in hits))
        # 真失败（404）→ 占位 no-cache + 诊断可见 host/原因/状态码
        tok = inject._poster(
            f"{self.origin.base}/bad.jpg").split("/online/", 1)[1]
        r = await appmod._serve_online_poster(
            tok, _Req(appmod.app.state.poster))
        self.assertNotEqual(r.body, JPEG)
        self.assertIn("no-cache", r.headers.get("cache-control", ""))
        diag = (await self.client.get(
            "/v/api/ext/poster-diagnostics")).json()["data"]
        self.assertEqual(diag["proxy_mode"], "off")
        self.assertFalse(diag["proxy_configured"])
        fails = [f for f in diag["recent_failures"]
                 if f["host"] == "127.0.0.1" and f["status"] == 404]
        self.assertTrue(fails, diag["recent_failures"])
        self.assertEqual(fails[0]["reason"], "fetch_fail")
        self.assertGreaterEqual(diag["counters"]["fetch_fail"], 1)
        self.assertEqual(diag["refill"]["concurrency"], 4)

    def test_adult_checkbox_contract_and_diag_card(self):
        """成人勾选契约钉死：导入处无勾选、说明到「可改名」截断、
        勾选只在已导入库列表；诊断卡在管理台。"""
        html = (Path(__file__).resolve().parents[1]
                / "proxy/assets/admin.html").read_text(encoding="utf-8")
        start = html.index("本地 .db 独立库")
        card = html[start:html.index("④ 虚拟库位置与排序", start)]
        self.assertIn("可改名。</p>", card)
        self.assertNotIn("启用成人库显示", card)
        self.assertNotIn("dblibAdult", html)
        self.assertNotIn('type="checkbox"', card)
        # 上传固定 adult:"0"，勾选只出现于已导入列表渲染（loadDblibs）
        self.assertIn('adult:"0"', html)
        self.assertEqual(html.count("启用成人库显示"), 3)  # 列表+确认+toast
        load = html[html.index("async function loadDblibs"):]
        self.assertIn("启用成人库显示", load[:3000])
        # 海报诊断卡 + 接口
        self.assertIn('id="posterDiag"', html)
        self.assertIn("/v/api/ext/poster-diagnostics", html)
        self.assertIn("loadPosterDiag", html)


class _Req:
    def __init__(self, client):
        import types
        self.app = types.SimpleNamespace(
            state=types.SimpleNamespace(poster=client, ext=object()))
        self.query_params = {}
