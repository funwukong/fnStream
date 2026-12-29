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
                      "idjUpdateSubs", "guoCheckUpdates"):
            self.assertIn(token, HTML)


if __name__ == "__main__":
    unittest.main()


class LiveRemovedTests(unittest.TestCase):
    def test_catalog_live_removed(self):
        import sys
        sys.path.insert(0, str(ROOT / "proxy"))
        import catalog
        import vlibs
        self.assertNotIn("live", catalog.CATALOG_GUIDS)
        self.assertNotIn("live", vlibs.CATALOG_CAT_LABEL)
        self.assertIn("465e85f3a6cb1a4ce5d4e397de29384b",
                      catalog.REMOVED_CATALOG_GUIDS)
        self.assertIsNone(catalog.classify("电视直播"))

    def test_admin_has_no_live_surface(self):
        for token in ("直播频道", "zhibo", "loadZhibo", "channels_guoapp",
                      "channels_custom"):
            self.assertNotIn(token, HTML)
