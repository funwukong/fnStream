"""iOS 转封装（ios_remux）定向测试。

覆盖：
- 判定矩阵：仅 iOS + 不兼容容器才转；非 iOS/兼容格式/HLS 零影响。
- ffmpeg 缺失/启动失败/并发已满/非 http 源一律降级 None（回原路径）。
- 客户端断开后进程组被杀、并发槽释放，不泄漏。
- 真 ffmpeg（在位时）把 MKV 渐进转成 fMP4（ftyp+moof）。
- 路由接入：iOS+MKV 的 play/play 与 media/range 直达 direct；
  安卓同片仍走 preset；direct 在 ffmpeg 缺失时原样透传（含 Range），
  非 iOS direct 根本不碰转封装。

只测进程内逻辑与本地假源，不碰真实网络与飞牛。
"""
from __future__ import annotations

import asyncio
import copy
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import ios_remux

IOS_UA = "1.12.2 (com.trim.media.ios; build:1122011; iOS 27.2) Flutter/3.11.5"
ANDROID_UA = "Dalvik/2.1.0 (Linux; U; Android 15; V2203A)"
TV_UA = "1.4.2 (com.trim.tv; build:14209; Android 35) okHttp/4.9.0"


class NeedsRemuxTests(unittest.TestCase):
    def test_ios_incompatible_containers(self):
        for url in ("https://cdn.example.com/a.mkv",
                    "https://cdn.example.com/a.MKV?token=1",
                    "https://cdn.example.com/a.avi",
                    "https://cdn.example.com/a.wmv",
                    "https://cdn.example.com/a.flv",
                    "https://cdn.example.com/a.webm",
                    "https://cdn.example.com/a.rmvb",
                    "https://cdn.example.com/a.m2ts"):
            self.assertTrue(ios_remux.needs_remux("ios", url), url)

    def test_ios_compatible_and_hls_untouched(self):
        for url in ("https://cdn.example.com/a.mp4",
                    "https://cdn.example.com/a.mov",
                    "https://cdn.example.com/a.m4v",
                    "https://cdn.example.com/a.m3u8",
                    "https://cdn.example.com/a.mp4?x=.mkv"):
            self.assertFalse(ios_remux.needs_remux("ios", url), url)

    def test_non_ios_never_remux(self):
        for kind in ("android", "tv", "web", "unknown"):
            self.assertFalse(
                ios_remux.needs_remux(kind, "https://x/a.mkv"), kind)

    def test_content_type_fallback_only_without_ext(self):
        self.assertTrue(ios_remux.needs_remux(
            "ios", "https://cdn.example.com/play?id=1",
            "video/x-matroska"))
        self.assertFalse(ios_remux.needs_remux(
            "ios", "https://cdn.example.com/a.mp4", "video/x-matroska"))
        self.assertFalse(ios_remux.needs_remux(
            "ios", "https://cdn.example.com/play?id=1", "video/mp4"))

    def test_kill_switch(self):
        with patch.dict(os.environ, {"FNM_IOS_REMUX": "0"}):
            self.assertFalse(ios_remux.needs_remux("ios", "https://x/a.mkv"))

    def test_should_divert_requires_resolved_url_and_ffmpeg(self):
        target = {"url": "https://x/a.mkv"}
        with patch.object(ios_remux, "ffmpeg_path", return_value="/bin/ffmpeg"):
            self.assertTrue(ios_remux.should_divert("ios", target))
            self.assertFalse(ios_remux.should_divert("android", target))
            self.assertFalse(ios_remux.should_divert(
                "ios", {"url": "https://x/a.mkv", "resolve": True}))
            self.assertFalse(ios_remux.should_divert(
                "ios", {"url": "https://x/a.mp4"}))
        with patch.object(ios_remux, "ffmpeg_path", return_value=None):
            self.assertFalse(ios_remux.should_divert("ios", target))


class BuildCmdTests(unittest.TestCase):
    def test_copy_and_fragmented_mp4(self):
        cmd = ios_remux.build_cmd("/usr/bin/ffmpeg", "https://x/a.mkv", {})
        self.assertIn("copy", cmd)
        self.assertNotIn("libx264", cmd)
        movflags = cmd[cmd.index("-movflags") + 1]
        self.assertIn("empty_moov", movflags)
        self.assertIn("frag_keyframe", movflags)
        self.assertEqual(cmd[-1], "pipe:1")
        self.assertEqual(cmd[cmd.index("-i") + 1], "https://x/a.mkv")

    def test_headers_whitelist_and_crlf_cleaned(self):
        cmd = ios_remux.build_cmd(
            "ffmpeg", "https://x/a.mkv",
            {"User-Agent": "UA/1.0", "Referer": "https://ref/\r\nX-Evil: 1",
             "Range": "bytes=0-99", "Host": "evil.example",
             "Cookie": "sid=abc"})
        blob = cmd[cmd.index("-headers") + 1]
        self.assertIn("User-Agent: UA/1.0", blob)
        self.assertIn("Cookie: sid=abc", blob)
        self.assertNotIn("Range", blob)
        self.assertNotIn("evil.example", blob)
        # CRLF 被清洗，注入的头不能另起一行
        self.assertNotIn("\r\nX-Evil", blob)


def _fake_ffmpeg(tmp: str, body: str) -> str:
    path = Path(tmp) / "fake-ffmpeg.sh"
    path.write_text("#!/bin/sh\n" + body)
    path.chmod(0o755)
    return str(path)


class TryRemuxTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.assertEqual(ios_remux._active, 0)

    async def test_missing_ffmpeg_degrades(self):
        with patch.dict(os.environ,
                        {"FNM_FFMPEG": "/nonexistent/ffmpeg"}):
            resp = await ios_remux.try_remux_response("https://x/a.mkv")
        self.assertIsNone(resp)
        self.assertEqual(ios_remux._active, 0)

    async def test_non_http_degrades(self):
        resp = await ios_remux.try_remux_response("file:///etc/passwd.mkv")
        self.assertIsNone(resp)

    async def test_ffmpeg_immediate_failure_degrades(self):
        fake = _fake_ffmpeg(self._tmp.name, "echo boom >&2\nexit 3\n")
        with patch.dict(os.environ, {"FNM_FFMPEG": fake}):
            resp = await ios_remux.try_remux_response("https://x/a.mkv")
        self.assertIsNone(resp)
        self.assertEqual(ios_remux._active, 0)

    async def test_first_byte_timeout_degrades_and_kills(self):
        fake = _fake_ffmpeg(self._tmp.name, "sleep 30\n")
        with patch.dict(os.environ, {"FNM_FFMPEG": fake}):
            resp = await ios_remux.try_remux_response(
                "https://x/a.mkv", first_byte_timeout=0.5)
        self.assertIsNone(resp)
        self.assertEqual(ios_remux._active, 0)
        await self._assert_no_fake_left(fake)

    async def test_concurrency_cap_degrades_then_recovers(self):
        fake = _fake_ffmpeg(
            self._tmp.name, "printf 'ftyp-bytes'\nsleep 30\n")
        env = {"FNM_FFMPEG": fake, "FNM_IOS_REMUX_MAX": "1"}
        with patch.dict(os.environ, env):
            first = await ios_remux.try_remux_response("https://x/a.mkv")
            self.assertIsNotNone(first)
            try:
                self.assertEqual(first.headers["x-fnmedia-remux"], "ios-fmp4")
                self.assertEqual(first.headers["accept-ranges"], "none")
                second = await ios_remux.try_remux_response(
                    "https://x/b.mkv")
                self.assertIsNone(second)  # 满了降级，不排队不报错
            finally:
                await first.body_iterator.__anext__()
                await first.body_iterator.aclose()
            self.assertEqual(ios_remux._active, 0)
            await self._assert_no_fake_left(fake)

    async def test_never_consumed_response_reaped_by_watchdog(self):
        # 生成器从未迭代时 finally 不执行，看门狗必须回收进程与槽位
        fake = _fake_ffmpeg(
            self._tmp.name, "printf 'ftyp-bytes'\nsleep 30\n")
        env = {"FNM_FFMPEG": fake, "FNM_IOS_REMUX_START_TIMEOUT": "0.2"}
        with patch.dict(os.environ, env):
            resp = await ios_remux.try_remux_response("https://x/a.mkv")
            self.assertIsNotNone(resp)
            await resp.body_iterator.aclose()  # 未启动即关闭
            for _ in range(40):
                if ios_remux._active == 0:
                    break
                await asyncio.sleep(0.1)
            self.assertEqual(ios_remux._active, 0)
            await self._assert_no_fake_left(fake)

    async def test_disconnect_kills_process_group(self):
        fake = _fake_ffmpeg(
            self._tmp.name, "printf 'ftyp-bytes'\nsleep 30\n")
        with patch.dict(os.environ, {"FNM_FFMPEG": fake}):
            resp = await ios_remux.try_remux_response("https://x/a.mkv")
            self.assertIsNotNone(resp)
            chunk = await resp.body_iterator.__anext__()
            self.assertIn(b"ftyp", chunk)
            await resp.body_iterator.aclose()  # 模拟客户端断开
        self.assertEqual(ios_remux._active, 0)
        await self._assert_no_fake_left(fake)

    async def _assert_no_fake_left(self, fake: str):
        for _ in range(40):
            out = subprocess.run(["pgrep", "-f", fake],
                                 capture_output=True, text=True)
            if out.returncode != 0:
                return
            await asyncio.sleep(0.1)
        self.fail(f"fake ffmpeg 进程泄漏: {fake}")


@unittest.skipUnless(shutil.which("ffmpeg"), "ffmpeg 不在位")
class RealFfmpegTests(unittest.IsolatedAsyncioTestCase):
    async def test_mkv_to_fragmented_mp4(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "clip.mkv"
            subprocess.run(
                ["ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
                 "-f", "lavfi", "-i", "testsrc=duration=2:size=320x240:rate=15",
                 "-f", "lavfi", "-i", "sine=frequency=440:duration=2",
                 "-c:v", "libx264", "-pix_fmt", "yuv420p", "-c:a", "aac",
                 "-shortest", str(src)],
                check=True, timeout=60)
            handler = partial(SimpleHTTPRequestHandler, directory=tmp)
            server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
            threading.Thread(target=server.serve_forever,
                             daemon=True).start()
            try:
                url = f"http://127.0.0.1:{server.server_port}/clip.mkv"
                with patch.dict(os.environ, {"FNM_FFMPEG": ""}):
                    resp = await ios_remux.try_remux_response(url)
                self.assertIsNotNone(resp)
                body = b""
                async for chunk in resp.body_iterator:
                    body += chunk
            finally:
                server.shutdown()
            self.assertIn(b"ftyp", body[:64])
            self.assertIn(b"moof", body)  # fragmented，非整文件 moov
            self.assertEqual(ios_remux._active, 0)


def _brief(guid, url):
    return {
        "guid": guid, "online_id": f"src1:vod-{guid}", "title": "片",
        "type_name": "电影", "year": "2024", "poster": "http://x/p.jpg",
        "overview": "", "remarks": "", "score": "", "actor": "",
        "director": "", "area": "", "locator": {},
        "lines": {"src1::线路1": [
            {"name": "正片", "title": "正片", "direct": True, "url": url}]},
    }


class RouteIntegrationTests(unittest.IsolatedAsyncioTestCase):
    """路由层：iOS+MKV 直达 direct；非 iOS 与兼容格式原路径。"""

    async def asyncSetUp(self):
        import app as appmod
        import config as configmod
        import history as histmod
        import marks as marksmod
        import store as storemod
        from marks import Marks
        from store import media_guid
        self.appmod = appmod
        self.media_guid = media_guid
        self.patches = []

        def _patch(obj, name, value=None, **kw):
            p = patch.object(obj, name, **kw) if kw \
                else patch.object(obj, name, value)
            p.start()
            self.patches.append(p)

        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        for module, filename in [(configmod, "config"), (storemod, "titles"),
                                 (histmod, "history"), (marksmod, "marks")]:
            _patch(module, "_STATE", Path(temp.name) / (filename + ".json"))
        config = configmod.Config()
        config.save({"sources": [], "removed_ids": []})
        self.store = storemod.Store()
        self.addCleanup(self.store.close)
        for module, name, value in [
            (appmod, "config", config), (appmod, "store", self.store),
            (appmod, "history", histmod.History()),
            (appmod, "marks", Marks()),
            (storemod, "store", self.store),
            (appmod, "_schedule_routes_refresh", lambda: None),
            (appmod, "_autofail_on", lambda: False),
        ]:
            _patch(module, name, value)

        async def _noop_detail(client, guid, **kw):
            return None

        _patch(appmod, "t4_service",
               SimpleNamespace(ensure_detail=_noop_detail))
        _patch(appmod, "chart_cache", SimpleNamespace(
            items=lambda cat: [], is_chart_guid=lambda g: False,
            get_guid=lambda g: None))
        _patch(appmod.fnusersmod, "resolve", return_value={
            "known": True, "guid": "admin-guid", "name": "admin",
            "is_admin": True, "token": "tok"})
        _patch(appmod.vlibsmod, "account_can_see",
               lambda user, key: True)
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=appmod.app),
            base_url="http://test")
        self.addAsyncCleanup(self.client.aclose)
        self.store.remember_merged([
            copy.deepcopy(_brief("online:mkv-a",
                                 "https://cdn.example.com/movie.mkv")),
            copy.deepcopy(_brief("online:hls-a",
                                 "https://cdn.example.com/movie.m3u8")),
        ])
        self.mg_mkv = media_guid("online:mkv-a")
        self.mg_hls = media_guid("online:hls-a")

    async def asyncTearDown(self):
        for p in reversed(self.patches):
            p.stop()

    async def _play_link(self, mg, ua):
        r = await self.client.post(
            "/v/api/v1/play/play", json={"media_guid": mg},
            headers={"user-agent": ua})
        assert r.json()["code"] == 0, r.text
        return r.json()["data"]

    async def test_ios_mkv_play_link_goes_direct_mp4(self):
        with patch.object(ios_remux, "ffmpeg_path",
                          return_value="/usr/bin/ffmpeg"):
            data = await self._play_link(self.mg_mkv, IOS_UA)
        self.assertIn("/direct?", data["play_link"])
        self.assertEqual(data["wrapper"], "MP4")

    async def test_android_tv_mkv_unchanged_preset(self):
        with patch.object(ios_remux, "ffmpeg_path",
                          return_value="/usr/bin/ffmpeg"):
            for ua in (ANDROID_UA, TV_UA):
                data = await self._play_link(self.mg_mkv, ua)
                self.assertIn("preset.m3u8", data["play_link"], ua)
                self.assertEqual(data["wrapper"], "HLS", ua)

    async def test_ios_hls_unchanged_preset(self):
        with patch.object(ios_remux, "ffmpeg_path",
                          return_value="/usr/bin/ffmpeg"):
            data = await self._play_link(self.mg_hls, IOS_UA)
        self.assertIn("preset.m3u8", data["play_link"])
        self.assertEqual(data["wrapper"], "HLS")

    async def test_ios_mkv_without_ffmpeg_unchanged_preset(self):
        with patch.object(ios_remux, "ffmpeg_path", return_value=None):
            data = await self._play_link(self.mg_mkv, IOS_UA)
        self.assertIn("preset.m3u8", data["play_link"])

    async def test_media_range_ios_mkv_direct_android_preset(self):
        with patch.object(ios_remux, "ffmpeg_path",
                          return_value="/usr/bin/ffmpeg"):
            r = await self.client.get(
                f"/v/api/v1/media/range/{self.mg_mkv}",
                headers={"user-agent": IOS_UA}, follow_redirects=False)
            self.assertEqual(r.status_code, 302)
            self.assertIn("/direct?", r.headers["location"])
            r = await self.client.get(
                f"/v/api/v1/media/range/{self.mg_mkv}",
                headers={"user-agent": ANDROID_UA}, follow_redirects=False)
            self.assertEqual(r.status_code, 302)
            self.assertIn("preset.m3u8", r.headers["location"])

    def _fake_ext_client(self, seen):
        class _Resp:
            status_code = 206
            headers = {"content-type": "video/x-matroska",
                       "content-range": "bytes 0-3/4"}

            async def aiter_raw(self):
                yield b"mkv!"

            async def aclose(self):
                pass

        class _Client:
            def build_request(self, method, url, headers=None):
                seen.update(method=method, url=url, headers=headers or {})
                return SimpleNamespace()

            async def send(self, req, stream=False):
                return _Resp()

        return lambda request: _Client()

    async def test_direct_ios_mkv_ffmpeg_missing_passthrough_range(self):
        seen = {}
        with patch.object(self.appmod, "ext_client",
                          self._fake_ext_client(seen)), \
                patch.dict(os.environ,
                           {"FNM_FFMPEG": "/nonexistent/ffmpeg"}):
            r = await self.client.get(
                f"/v/media/online/{self.mg_mkv}/direct",
                headers={"user-agent": IOS_UA, "range": "bytes=0-3"})
        self.assertEqual(r.status_code, 206)
        self.assertEqual(r.content, b"mkv!")
        self.assertEqual(seen["headers"].get("Range"), "bytes=0-3")

    async def test_direct_non_ios_mkv_never_touches_remux(self):
        seen = {}
        spy = AsyncMock(return_value=None)
        with patch.object(self.appmod, "ext_client",
                          self._fake_ext_client(seen)), \
                patch.object(ios_remux, "try_remux_response", spy):
            r = await self.client.get(
                f"/v/media/online/{self.mg_mkv}/direct",
                headers={"user-agent": ANDROID_UA})
        self.assertEqual(r.content, b"mkv!")
        spy.assert_not_awaited()

    async def test_direct_ios_mkv_uses_remux_response(self):
        from fastapi.responses import StreamingResponse

        async def gen():
            yield b"fmp4-bytes"

        fake_resp = StreamingResponse(
            gen(), media_type="video/mp4",
            headers={"X-fnmedia-Remux": "ios-fmp4"})
        spy = AsyncMock(return_value=fake_resp)
        boom = lambda request: (_ for _ in ()).throw(  # noqa: E731
            AssertionError("转封装命中时不应再走直通取流"))
        with patch.object(self.appmod, "ext_client", boom), \
                patch.object(ios_remux, "try_remux_response", spy):
            r = await self.client.get(
                f"/v/media/online/{self.mg_mkv}/direct",
                headers={"user-agent": IOS_UA, "range": "bytes=0-1"})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.content, b"fmp4-bytes")
        self.assertEqual(r.headers["x-fnmedia-remux"], "ios-fmp4")
        spy.assert_awaited_once()
        # Range 不透传给转封装（生成流无字节范围语义）
        _url, fwd = spy.await_args.args
        self.assertNotIn("Range", fwd)


if __name__ == "__main__":
    unittest.main()
