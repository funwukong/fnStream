"""回归：manifest.integrity 为裸字符串时的订阅导入（2026-12-15 线上 502）。

真实订阅（某公开订阅，28 个插件）里两种 integrity
形态并存：17 个是 {"files": {"main.js": "sha256-..."}}，11 个是裸字符串
"sha256-..."（即入口文件哈希）。旧 _check_integrity 只认对象形态，
对字符串调 .get 抛 AttributeError，又不在导入循环的单条捕获名单里，
整批导入直接失败。样本已脱敏为 example.com 形态，假响应不依赖网络。
"""
from __future__ import annotations

import base64
import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "proxy"))

import idj as idjmod

SRC = "export default { home() { return {items: []}; } };\n"


def _hash(src: str = SRC) -> str:
    return "sha256-" + base64.b64encode(
        hashlib.sha256(src.encode()).digest()).decode()


def _bundle(integrity, *, pid="com.example.str-integrity", settings=None):
    manifest = {
        "schema": 1, "id": pid, "name": "脱敏示例插件", "version": "1.0.0",
        "type": "shortdrama", "adult": True, "entry": "main.js",
        "permissions": {"http": ["example.com"], "media": ["example.com"]},
        "integrity": integrity,
    }
    if settings is not None:
        manifest["settings"] = settings
    return {"manifest": manifest, "files": {"main.js": SRC}}


class StrIntegrityTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self._old_sub, self._old_reg = idjmod._SUB_DIR, idjmod._REG
        idjmod._SUB_DIR = str(Path(self._tmp.name))
        idjmod._REG = str(Path(self._tmp.name) / "plugins.json")

    def tearDown(self):
        idjmod._SUB_DIR, idjmod._REG = self._old_sub, self._old_reg
        self._tmp.cleanup()

    def test_str_integrity_verified(self):
        m, src = idjmod.parse_bundle(json.dumps(_bundle(_hash())))
        self.assertTrue(idjmod._check_integrity(m, "main.js", src))

    def test_str_integrity_mismatch_rejected(self):
        bad = "sha256-" + base64.b64encode(b"\0" * 32).decode()
        with self.assertRaises(ValueError):
            idjmod.import_bundle(json.dumps(_bundle(bad)))

    def test_dict_integrity_still_verified(self):
        m, src = idjmod.parse_bundle(
            json.dumps(_bundle({"files": {"main.js": _hash()}})))
        self.assertTrue(idjmod._check_integrity(m, "main.js", src))

    def test_odd_integrity_shapes_are_unverified_not_crash(self):
        for integ in (None, "", 123, [], {"files": "main.js"}, {}):
            m, src = idjmod.parse_bundle(json.dumps(_bundle(integ)))
            self.assertFalse(idjmod._check_integrity(m, "main.js", src))

    def test_subscription_mixed_integrity_shapes_imports_all(self):
        """复刻线上形态：订阅 plugins[].manifest 为绝对 URL 字符串，
        一半指向裸字符串 integrity 的整包、一半指向对象形态。"""
        bundles = {
            "https://example.com/sub/TOKEN/a.idjplugin":
                _bundle(_hash(), pid="com.example.a", settings=[]),
            "https://example.com/sub/TOKEN/b.idjplugin":
                _bundle({"files": {"main.js": _hash()}},
                        pid="com.example.b"),
        }
        sub = {"name": "脱敏订阅", "plugins": [
            {"name": "插件A", "type": "shortdrama",
             "manifest": "https://example.com/sub/TOKEN/a.idjplugin"},
            {"name": "插件B", "type": "shortdrama",
             "manifest": "https://example.com/sub/TOKEN/b.idjplugin"},
        ]}

        def fake_download(url, timeout=15.0):
            return json.dumps(bundles[url])

        with patch.object(idjmod, "_download", side_effect=fake_download):
            res = idjmod.import_subscription("", text=json.dumps(sub))
        self.assertEqual(res["errors"], [])
        self.assertEqual(res["added"], 2)
        self.assertTrue(all(x["integrity_verified"] for x in res["items"]))
        # settings 写成空数组时归一为对象，不把数组透传给宿主。
        reg = idjmod._read_registry()
        self.assertTrue(all(
            isinstance(r["site"]["settings"], dict) for r in reg.values()))

    def test_bundle_manifest_not_dict_is_value_error(self):
        bad = {"manifest": "https://example.com/manifest.json",
               "files": {"main.js": SRC}}
        with self.assertRaises(ValueError):
            idjmod.parse_bundle(json.dumps(bad))


if __name__ == "__main__":
    unittest.main()
