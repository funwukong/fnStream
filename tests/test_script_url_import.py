"""单脚本 URL 导入（第 6 项）回归。

覆盖：ack 428 门、SSRF 校验（协议/凭证/私网 IP/localhost/DNS
解析到私网/fake-ip 放行）、重定向逐跳校验、8MB 限长、类型
自动识别、drpy 落盘后登记不二次下载、idj 裸 JS 合成 manifest、
订阅形 JSON 拒绝并指路、测活可选。
网络全部用 MockTransport / 打桩，不出网。
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import admin_import as ai
import app as appmod
import config as config_mod

PUBLIC = lambda host: ["93.184.216.34"]  # noqa: E731


class ValidateTests(unittest.TestCase):
    def test_rejects_bad_scheme_creds_private_localhost(self):
        for url in ("ftp://example.com/a.js",
                    "file:///etc/passwd",
                    "https://user:pass@example.com/a.js",
                    "http://127.0.0.1/a.js",
                    "http://192.168.1.10/a.js",
                    "http://10.0.0.5/a.js",
                    "http://[::1]/a.js",
                    "http://localhost/a.js",
                    "http://nas.local/a.js",
                    "http://svc.internal/a.js"):
            with self.assertRaises(ai._ScriptUrlRejected, msg=url):
                ai._validate_script_url(url, resolver=PUBLIC)

    def test_dns_resolving_to_private_rejected(self):
        with self.assertRaises(ai._ScriptUrlRejected):
            ai._validate_script_url(
                "https://evil.example.com/a.js",
                resolver=lambda host: ["93.184.216.34", "192.168.0.1"])

    def test_public_and_fake_ip_allowed(self):
        self.assertTrue(ai._validate_script_url(
            "https://example.com/a.js", resolver=PUBLIC))
        # Clash fake-ip 段放行（与 idj 下载校验同口径）
        self.assertTrue(ai._validate_script_url(
            "https://example.com/a.js",
            resolver=lambda host: ["198.18.0.7"]))
        self.assertTrue(ai._validate_script_url(
            "https://93.184.216.34/a.js", resolver=PUBLIC))


class FetchTests(unittest.TestCase):
    def _fetch(self, handler, url="https://example.com/rule.js"):
        transport = httpx.MockTransport(handler)
        with patch("subfetch.subscription_proxy", lambda: ""):
            return ai._fetch_script_url(url, transport=transport,
                                        resolver=PUBLIC)

    def test_fetch_ok(self):
        blob, final = self._fetch(
            lambda req: httpx.Response(200, content=b"var rule={}"))
        self.assertEqual(blob, b"var rule={}")
        self.assertEqual(final, "https://example.com/rule.js")

    def test_redirect_to_private_rejected(self):
        def handler(req):
            return httpx.Response(
                302, headers={"location": "http://127.0.0.1/admin"})
        with self.assertRaises(ai._ScriptUrlRejected):
            self._fetch(handler)

    def test_redirect_followed_and_validated(self):
        def handler(req):
            if req.url.path == "/rule.js":
                return httpx.Response(
                    302, headers={"location": "/real.js"})
            return httpx.Response(200, content=b"var rule={}")
        blob, final = self._fetch(handler)
        self.assertEqual(final, "https://example.com/real.js")
        self.assertTrue(blob)

    def test_size_cap_content_length_and_stream(self):
        big = b"x" * (ai._SCRIPT_URL_MAX_BYTES + 1)
        with self.assertRaises(ai._ScriptUrlFetchError):
            self._fetch(lambda req: httpx.Response(200, content=big))

    def test_http_error_is_fetch_error(self):
        with self.assertRaises(ai._ScriptUrlFetchError):
            self._fetch(lambda req: httpx.Response(404, content=b"no"))


class DetectTests(unittest.TestCase):
    def test_detect(self):
        self.assertEqual(ai._detect_script_kind(b"var rule = {}"),
                         "drpy")
        self.assertEqual(
            ai._detect_script_kind(b"export default {home(){}}"), "idj")
        self.assertEqual(ai._detect_script_kind(b'{"manifest":{}}'),
                         "idj")
        self.assertEqual(ai._detect_script_kind(b"hello"), "")


class InstallTests(unittest.TestCase):
    def test_drpy_writes_blob_then_registers_without_download(self):
        import drpy as drpymod
        url = "https://example.com/rule.js"
        blob = b"var rule={title:'x'}"
        with tempfile.TemporaryDirectory() as td:
            spath = str(Path(td) / "sub" / "x.js")
            seen = {}

            def fake_import_remote(items, enable="smart"):
                # 登记时脚本必须已落盘（import_remote 见就绪不再下载）
                seen["items"] = items
                seen["on_disk"] = Path(spath).read_bytes()
                return {"added": 1, "updated": 0, "items": [
                    {"key": "k", "name": items[0]["name"],
                     "enabled": True, "script_ready": True}]}
            with patch.object(drpymod, "_script_path",
                              lambda key: spath), \
                    patch.object(drpymod, "import_remote",
                                 fake_import_remote):
                out = ai._install_drpy_script("规则", url, blob)
            self.assertEqual(seen["on_disk"], blob)
            self.assertEqual(seen["items"][0]["ext"], url)
            self.assertEqual(
                out["key"],
                "r" + hashlib.sha1(url.encode()).hexdigest()[:12])
            self.assertTrue(out["enabled"] and out["script_ready"])

    def test_idj_bare_js_synthesizes_manifest(self):
        import idj as idjmod
        captured = {}

        def fake_bundle(text, name="", origin=None):
            captured["bundle"] = json.loads(text)
            captured["origin"] = origin
            return [{"key": "abc", "name": name, "enabled": False,
                     "change": "add", "integrity_verified": False}]
        with patch.object(idjmod, "import_bundle", fake_bundle), \
                patch.object(idjmod, "remote_sources", lambda: []), \
                patch.object(config_mod.config, "import_idj_sources",
                             lambda rows: {"added": 0}):
            out = ai._install_idj_script(
                "裸插件", "https://example.com/p.js",
                b"export default {}", "https://example.com/p.js")
        manifest = captured["bundle"]["manifest"]
        self.assertEqual(manifest["entry"], "main.js")
        self.assertEqual(manifest["permissions"],
                         {"http": [], "media": []})
        self.assertEqual(captured["bundle"]["files"]["main.js"],
                         "export default {}")
        self.assertEqual(captured["origin"]["kind"], "script_url")
        self.assertEqual(out["key"], "abc")

    def test_idj_subscription_shape_rejected_with_guidance(self):
        with self.assertRaises(ai._ScriptUrlRejected) as ctx:
            ai._install_idj_script(
                "x", "https://example.com/sub.json",
                b'{"plugins": []}', "https://example.com/sub.json")
        self.assertIn("订阅", str(ctx.exception))


class _FakeRequest:
    def __init__(self, body):
        self._body = body

    async def json(self):
        return self._body


class EndpointTests(unittest.TestCase):
    def test_without_ack_returns_428(self):
        resp = asyncio.run(ai.ext_import_script_url(_FakeRequest(
            {"url": "https://example.com/rule.js"})))
        self.assertEqual(resp.status_code, 428)

    def test_import_and_optional_probe(self):
        result = {"kind": "drpy", "key": "rk", "name": "规则",
                  "enabled": True}
        with patch.object(ai, "_import_script_url",
                          lambda kind, url, name: dict(result)), \
                patch.object(appmod, "_agg_cache_clear", lambda: None), \
                patch.object(appmod, "_schedule_routes_refresh",
                             lambda: None):
            # 不测活：响应无 probe 字段
            resp = asyncio.run(ai.ext_import_script_url(_FakeRequest(
                {"url": "https://example.com/rule.js",
                 "ack_plugin_risk": True})))
            self.assertEqual(resp["code"], 0)
            self.assertNotIn("probe", resp["data"])
            # 测活：probe 结果并入响应，失败也不回滚（code 仍 0）
            async def fake_probe(res):
                return {"ok": False, "count": 0, "error": "无数据"}
            with patch.object(ai, "_probe_imported_script", fake_probe):
                resp = asyncio.run(ai.ext_import_script_url(
                    _FakeRequest(
                        {"url": "https://example.com/rule.js",
                         "ack_plugin_risk": True, "probe": True})))
            self.assertEqual(resp["code"], 0)
            self.assertFalse(resp["data"]["probe"]["ok"])

    def test_ssrf_rejected_maps_to_400(self):
        def boom(kind, url, name):
            raise ai._ScriptUrlRejected("脚本 URL 禁私网地址")
        with patch.object(ai, "_import_script_url", boom):
            resp = asyncio.run(ai.ext_import_script_url(_FakeRequest(
                {"url": "http://127.0.0.1/a.js",
                 "ack_plugin_risk": True})))
        self.assertEqual(resp.status_code, 400)


if __name__ == "__main__":
    unittest.main()
