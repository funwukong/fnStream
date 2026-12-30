"""管理台：福利开关勾选即保存 + idj/guoapp 合并订阅安装区。"""
from __future__ import annotations

import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HTML = (ROOT / "proxy" / "assets" / "admin.html").read_text(encoding="utf-8")


class WelfareInstantSaveTests(unittest.TestCase):
    def test_welfare_checkbox_saves_on_change_no_save_button(self):
        self.assertIn('id="welfareEnabled" onchange="saveWelfareCfg()"', HTML)
        self.assertNotIn("保存扩展设置", HTML)
        # dirty 追踪对带 onchange 的 checkbox 放行，离开页面不再提示未保存
        self.assertIn('e.target.type==="checkbox"&&e.target.hasAttribute("onchange")',
                      HTML)

    def test_welfare_save_failure_reverts_checkbox(self):
        self.assertIn("el.checked=!el.checked", HTML)


class UnifiedSubInstallTests(unittest.TestCase):
    def test_single_card_with_both_subscriptions(self):
        self.assertIn("订阅安装（idj + guoapp）", HTML)
        self.assertNotIn("idj1 插件订阅（.idjplugin）", HTML)
        self.assertNotIn("guoapp 模块（订阅式安装）", HTML)
        # 两边订阅地址输入与默认索引保留
        self.assertIn('id="idjSubUrl"', HTML)
        self.assertIn('id="guoSubUrl"', HTML)
        self.assertIn("留空用默认索引 zhao-zg/index", HTML)
        self.assertIn('id="subMgmt"', HTML)
        self.assertNotIn('id="idjMgmt"', HTML)
        self.assertNotIn('id="guoMgmt"', HTML)

    def test_unified_list_controls(self):
        for token in ("function subRows()", "function renderSubInstall()",
                      "subHealthOne(this,", "subStandalone(this,",
                      "测延时", "独立库", "勾选安装",
                      "renderSubBanner", "可更新到"):
            self.assertIn(token, HTML)

    def test_existing_behaviors_kept(self):
        for token in ("新导入", "默认不启用", "每 24 小时自动检测更新",
                      "guoPickInstall", "安装失败，见上方原因",
                      "直播频道 zhibo", "idjUpdateSubs", "guoCheckUpdates"):
            self.assertIn(token, HTML)


if __name__ == "__main__":
    unittest.main()


class LiveRenameAndOriginTests(unittest.TestCase):
    def test_catalog_live_renamed_guid_unchanged(self):
        import sys
        sys.path.insert(0, str(ROOT / "proxy"))
        import catalog
        import vlibs
        self.assertEqual(catalog.catalog_title("live"), "直播视频")
        self.assertEqual(vlibs.CATALOG_CAT_LABEL["live"], "直播视频")
        self.assertEqual(catalog.CATALOG_GUIDS["live"],
                         "465e85f3a6cb1a4ce5d4e397de29384b")
        self.assertEqual(catalog.classify("电视直播"), "live")

    def test_merge_channels_origins_distinguished(self):
        import sys
        sys.path.insert(0, str(ROOT / "proxy"))
        import zhibo
        guo = [{"id": "g1", "name": "CCTV-1",
                "lines": [{"url": "https://g.example/1.m3u8", "alive": 1}]},
               {"id": "g2", "name": "湖南卫视",
                "lines": [{"url": "https://g.example/hn.m3u8", "alive": 1}]}]
        custom = [{"id": "c1", "name": "中央1台",
                   "lines": [{"url": "https://c.example/1.m3u8",
                              "alive": 1}]},
                  {"id": "c2", "name": "北京卫视",
                   "lines": [{"url": "https://c.example/bj.m3u8",
                              "alive": 1}]}]
        merged = zhibo.merge_channels([(guo, False, "guoapp"),
                                       (custom, True, "custom")])
        by_name = {r["name"]: r for r in merged}
        self.assertEqual(by_name["CCTV-1"]["_origins"],
                         ["guoapp", "custom"])
        self.assertEqual(by_name["湖南卫视"]["_origins"], ["guoapp"])
        self.assertEqual(by_name["北京卫视"]["_origins"], ["custom"])
        line_origins = {ln["_origin"] for ln in by_name["CCTV-1"]["lines"]}
        self.assertEqual(line_origins, {"guoapp", "custom"})

    def test_admin_live_groups_and_labels(self):
        for token in ("guoapp 安装的直播", "自定义订阅直播",
                      "guoapp安装", "channels_guoapp", "channels_custom", "zhiboProbe"):
            self.assertIn(token, HTML)
