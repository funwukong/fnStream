"""idj 导入接口回归：ext_import_idj 必须能解析 config 绑定（v1.2.18 NameError 修复）。"""
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "proxy"))

import admin_api  # noqa: E402


class _FakeRequest:
    def __init__(self, body):
        self._body = body

    async def json(self):
        return self._body


class ImportIdjEndpointTests(unittest.IsolatedAsyncioTestCase):
    async def test_url_import_returns_import_report(self):
        fake = {"added": 2, "updated": 0, "items": [], "errors": []}
        with patch("idj.import_subscription", return_value=fake), \
                patch("idj.remote_sources", return_value=[]), \
                patch("app._schedule_routes_refresh"):
            res = await admin_api.ext_import_idj(
                _FakeRequest({"url": "https://example.invalid/sub.json", "ack_plugin_risk": True}))
        self.assertEqual(res["code"], 0)
        self.assertEqual(res["data"]["import"], fake)
        self.assertIn("sources", res["data"])

    async def test_text_bundle_import_returns_items(self):
        bundle = '{"manifest": {"id": "x"}, "files": {"main.js": "export default {}"}}'
        with patch("idj.import_bundle", return_value=[{"key": "k", "change": "add"}]), \
                patch("idj.remote_sources", return_value=[]), \
                patch("app._schedule_routes_refresh"):
            res = await admin_api.ext_import_idj(_FakeRequest({"text": bundle, "ack_plugin_risk": True}))
        self.assertEqual(res["code"], 0)
        self.assertEqual(len(res["data"]["import"]["items"]), 1)


if __name__ == "__main__":
    unittest.main()


class PluginAckGateTests(unittest.IsolatedAsyncioTestCase):
    async def test_import_without_ack_returns_428(self):
        res = await admin_api.ext_import_idj(
            _FakeRequest({"url": "https://example.invalid/sub.json"}))
        self.assertEqual(res.status_code, 428)
