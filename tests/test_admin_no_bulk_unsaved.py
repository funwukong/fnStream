"""管理台：删订阅安装「筛选内全部启用/停用」+ 切页去掉未保存弹窗。

保存口径（严谨核查后定）：保持原口径、不自动保存——勾选类
（checkbox 带 onchange）即时保存；带「保存」按钮卡片的文本改动
仍须手动保存，圆点（dirty）保留到保存成功才清。自动保存会把
代理地址/令牌等半成品值替用户落盘，不安全，故不采用。
"""
from __future__ import annotations

import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HTML = (ROOT / "proxy" / "assets" / "admin.html").read_text(encoding="utf-8")


class NoBulkToggleTests(unittest.TestCase):
    def test_bulk_buttons_and_dead_code_gone(self):
        for token in ("筛选内全部启用", "筛选内全部停用",
                      "idjBulkToggle", "idjFiltered"):
            self.assertNotIn(token, HTML)

    def test_filter_and_single_toggle_kept(self):
        # 筛选功能保留
        for token in ('id="subSearch"', 'id="subFilter"',
                      "function subFiltered()", "function renderSubInstall()",
                      "oninput=\"renderSubInstall()\"",
                      "onchange=\"renderSubInstall()\""):
            self.assertIn(token, HTML)
        # 单项启停照常（idj / guoapp 各自即时保存、失败回滚勾选）
        self.assertIn("async function idjToggle(el,encKey)", HTML)
        self.assertIn('"/v/api/ext/idj/remote-toggle"', HTML)
        self.assertIn("async function guoToggle(el,encId)", HTML)
        self.assertIn('"/v/api/ext/guoapp/toggle"', HTML)
        # 「停用不健康」仍走 bulk-toggle 接口（scope 口径），未误删
        self.assertIn('"/v/api/ext/idj/bulk-toggle",{scope:"unhealthy"',
                      HTML)


class NoUnsavedPromptTests(unittest.TestCase):
    def test_switch_page_no_confirm_no_dirty_clear(self):
        self.assertNotIn("本页有未保存的修改", HTML)
        self.assertNotIn("切走将不保存", HTML)
        self.assertNotIn("dirtyHere", HTML)
        handler = re.search(
            r'\$\$\("\[data-page\]"\)\.forEach\(button=>button'
            r'\.addEventListener\("click",\(\)=>\{(.*?)\}\)\);',
            HTML, re.S)
        self.assertIsNotNone(handler)
        body = handler.group(1)
        self.assertNotIn("confirm", body)
        self.assertNotIn("_dirtyCards", body)  # 切页不清圆点
        self.assertIn("switchPage(page)", body)

    def test_dirty_dot_kept_and_cleared_on_save_success(self):
        # 圆点样式与 dirty 追踪保留；勾选即保存不标 dirty
        self.assertIn(".card.dirty button.primary::after", HTML)
        self.assertIn(
            'e.target.type==="checkbox"&&e.target.hasAttribute("onchange")',
            HTML)
        # 点「保存」记卡片、紧随 jpost 成功才清（原注释称自动清除
        # 但实际只有 saveAdvTmdb 调 markClean，现补齐通用机制）
        self.assertIn("_savePendingCard", HTML)
        self.assertIn("pending&&j&&j.code===0", HTML)


_HARNESS = r"""
const handlers={};
global.document={addEventListener:(t,f)=>{handlers[t]=f;}};
let fetchCode=0;
global.fetch=async()=>({json:async()=>({code:fetchCode})});
global.showAdminLogin=()=>{};
let now=1000000; Date.now=()=>now;
__BLOCK__
function mkCard(){
  const btn={textContent:"保存",closest:s=>s==="button"?btn:card};
  const card={classList:{_s:new Set(),
      add(c){this._s.add(c);},remove(c){this._s.delete(c);},
      contains(c){return this._s.has(c);}},
    querySelectorAll:()=>[btn]};
  btn._card=card; return {card,btn};
}
const assert=require("assert");
(async()=>{
  const {card,btn}=mkCard();
  const input={type:"text",closest:s=>s===".card"?card:null,
               hasAttribute:()=>false};
  handlers.input({target:input});
  assert(card.classList.contains("dirty"),"文本改动应标 dirty");
  // 勾选即保存类不标 dirty
  const {card:card2}=mkCard();
  handlers.input({target:{type:"checkbox",
    closest:s=>s===".card"?card2:null,hasAttribute:()=>true}});
  assert(!card2.classList.contains("dirty"),"checkbox onchange 不标 dirty");
  // 保存失败不清圆点
  handlers.click({target:btn}); fetchCode=1;
  await jpost("/x",{});
  assert(card.classList.contains("dirty"),"保存失败应保留圆点");
  // 保存成功清圆点
  handlers.click({target:btn}); fetchCode=0;
  await jpost("/x",{});
  assert(!card.classList.contains("dirty"),"保存成功应清圆点");
  // 校验未过（点了保存没发 jpost）后无关 jpost 不得误清
  handlers.input({target:input});
  handlers.click({target:btn});
  handlers.click({target:{closest:()=>null}}); // 点别处重置 pending
  fetchCode=0; await jpost("/unrelated",{});
  assert(card.classList.contains("dirty"),"无关 jpost 不得误清圆点");
  // pending 过期（确认框久等）不清，保守保留
  handlers.click({target:btn}); now+=3000;
  await jpost("/x",{});
  assert(card.classList.contains("dirty"),"pending 过期应保留圆点");
  console.log("ok");
})().catch(e=>{console.error(e);process.exit(1);});
"""


class DirtySaveBehaviorTests(unittest.TestCase):
    def test_dirty_save_logic_with_node(self):
        node = shutil.which("node")
        if not node:
            self.skipTest("本机无 node，跳过 JS 行为检查")
        block = re.search(
            r"(/\* 保存模型统一.*?\n\})\n\n/\* ---------- 外观与导航",
            HTML, re.S)
        self.assertIsNotNone(block, "找不到保存模型代码块")
        script = _HARNESS.replace("__BLOCK__", block.group(1))
        with tempfile.NamedTemporaryFile(
                "w", suffix=".js", delete=False, encoding="utf-8") as f:
            f.write(script)
            path = f.name
        try:
            r = subprocess.run([node, path], capture_output=True,
                               text=True, timeout=60)
        finally:
            Path(path).unlink(missing_ok=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("ok", r.stdout)


if __name__ == "__main__":
    unittest.main()
