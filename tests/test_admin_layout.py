"""管理台布局优化 1-7 回归：锚点目录 / 粘性保存栏 / 概览层级 /
分组折叠 / 危险区 / 移动端底栏 / 骨架空状态。

纯布局层断言：只用主题 CSS 变量、不新增后端接口、不做批量保存、
不触碰令牌卡（折叠与保存栏均排除 tokenCard / adminLoginWrap）。
"""
import os
import re
import shutil
import subprocess
import tempfile

import pytest

ROOT = os.path.join(os.path.dirname(__file__), "..")
UI = os.path.join(ROOT, "proxy", "assets", "admin.html")


def _src() -> str:
    return open(UI, encoding="utf-8").read()


def _layout_js(src: str) -> str:
    m = re.search(r"/\* ---------- 管理台布局.*?\ninit\(\)\.catch", src, re.S)
    assert m, "找不到管理台布局 JS 块"
    return m.group(0)


def _layout_css(src: str) -> str:
    m = re.search(r"/\* ---- 管理台布局.*?</style>", src, re.S)
    assert m, "找不到管理台布局 CSS 块"
    return m.group(0)


# ---------------- 1. 页内锚点导航 ----------------

def test_anchor_nav_structure():
    src = _src()
    css = _layout_css(src)
    assert ".card-nav{position:sticky" in css
    assert "overflow-x:auto" in css  # 目录条横滚，移动端不挤压
    assert ".card{scroll-margin-top:var(--anchor-offset)}" in css
    js = _layout_js(src)
    assert "IntersectionObserver" in js
    assert "layBuildNav" in js and "card-chip" in js
    # 跳过隐藏卡与登录卡
    assert 'c.id!=="adminLoginWrap"' in js
    assert 'c.style.display!=="none"' in js
    # 平滑滚动 + reduced-motion 降级瞬时
    assert 'behavior:reduced?"auto":"smooth"' in js
    # 页面切换刷新目录（try 包裹，旧测试桩无此函数也不炸）
    assert "try{layoutOnPage(page);}catch(e){}" in src
    # 卡片动态增删/显隐刷新
    assert "MutationObserver" in js


# ---------------- 2. 粘性保存栏 ----------------

def test_save_bar_per_card_no_bulk():
    src = _src()
    assert 'id="saveBar" class="save-bar" hidden' in src
    js = _layout_js(src)
    assert "layDirty" in js and "layRenderSaveBar" in js
    # 逐卡保存：复用该卡现有保存按钮 click，不引入批量保存
    assert "btn.click();layWatchSaved(card)" in js
    assert 'textContent="全部保存"' not in js
    assert 'textContent="保存全部"' not in js
    # 脏检测排除：令牌卡 / 搜索框 / 只读 / 文件 / onchange 即时生效
    for token in ('card.id==="tokenCard"', 'card.id==="adminLoginWrap"',
                  '"kw","kwAdd","kwArea"', "el.readOnly", '"file"',
                  'el.hasAttribute("onchange")'):
        assert token in js, token
    # 只对有保存按钮的卡生效；保存后以 dirty 圆点清除为完成信号
    assert "laySaveButtons" in js and "/保存/.test(b.textContent)" in js
    assert 'card.classList.contains("dirty")' in js
    # 预测字段归到「保存预测设置」，不误触发「保存播放设置」
    assert "保存预测设置" in js


def test_save_bar_field_exclusion_with_node():
    node = shutil.which("node")
    if not node:
        pytest.skip("本机无 node，跳过 JS 行为检查")
    js = _layout_js(_src())
    fns = []
    for name in ("laySaveButtons", "layPickSaveBtn", "layFieldExcluded"):
        m = re.search(r"function %s\(.*?\n\}\n" % name, js, re.S)
        assert m, name
        fns.append(m.group(0))
    script = (
        "global.Node={DOCUMENT_POSITION_FOLLOWING:4};\n"
        + "\n".join(fns)
        + """
function field(o){return Object.assign({id:"",type:"text",readOnly:false,
  disabled:false,matches:s=>s==="input,select,textarea",
  hasAttribute:()=>false,compareDocumentPosition:()=>4},o);}
const card={id:"",querySelectorAll:()=>[btnA,btnB]};
const btnA={textContent:"保存播放设置",closest:()=>null};
const btnB={textContent:"保存预测设置",closest:()=>null};
const assert=require("assert");
assert.strictEqual(layPickSaveBtn(card,field({id:"linePredictMax"})),btnB);
assert.strictEqual(layPickSaveBtn(card,field({id:"fastestMax"})),btnA);
assert(layFieldExcluded(field({id:"kw"}),card),"搜索/过滤框排除");
assert(layFieldExcluded(field({type:"file"}),card),"文件排除");
assert(layFieldExcluded(field({readOnly:true}),card),"只读排除");
assert(layFieldExcluded(field({hasAttribute:()=>true}),card),"onchange 即时类排除");
assert(layFieldExcluded(field({}),{id:"tokenCard"}),"令牌卡排除");
assert(!layFieldExcluded(field({id:"srcProxyUrl"}),card),"普通设置字段不排除");
console.log("save bar logic ok");
""")
    with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False,
                                     encoding="utf-8") as f:
        f.write(script)
        path = f.name
    try:
        r = subprocess.run([node, path], capture_output=True,
                           text=True, timeout=60)
    finally:
        os.unlink(path)
    assert r.returncode == 0, r.stderr
    assert "save bar logic ok" in r.stdout


# ---------------- 3. 概览层级 ----------------

def test_overview_hierarchy():
    src = _src()
    page = re.search(r'id="page-overview"(.*?)id="page-library"', src, re.S)
    assert page
    body = page.group(1)
    order = ["飞流服务", "片库健康检查", "ovUpdSummary", "统计",
             "虚拟媒体库", "界面与排序", "实时播放诊断", "运行诊断"]
    pos = [body.index(t) for t in order]
    assert pos == sorted(pos), "概览顺序应为服务/健康/版本摘要置顶"
    assert body.count('class="card hero"') == 3
    # 版本摘要复用既有更新检查，不新增后端接口
    js = _layout_js(src)
    assert "loadUpdate(false)" in js
    assert "/v/api" not in js, "布局层不得新增后端接口调用"


# ---------------- 4. 卡片分组折叠 ----------------

def test_group_collapse():
    src = _src()
    js = _layout_js(src)
    assert "LAY_GROUPS" in js
    for page in ("overview", "library", "sources", "importsub",
                 "search", "about"):
        assert page + ":[" in js, page
    # 折叠状态记 localStorage（key 带页面+卡标题），刷新恢复
    assert '"fnstream-card-collapse:"+layPageName(card)+":"+layTitle(card)' in js
    assert "localStorage.setItem" in js and "localStorage.getItem" in js
    # 常用默认展开、高级默认折叠；概览非 hero 卡默认折叠
    assert "LAY_ADVANCED" in js and "高级设置" in js
    assert 'layPageName(card)==="overview"&&!card.classList.contains("hero")' in js
    # 已有 details.card 兼容：toggle 事件持久化
    assert 'card.tagName==="DETAILS"' in js
    assert 'addEventListener("toggle"' in js
    # 锚点跳转到折叠卡自动展开
    assert "layExpandCard(card);" in js
    # 令牌卡不包裹折叠
    assert 'card.id==="tokenCard"' in js


# ---------------- 5. 危险区隔离 ----------------

def test_danger_zone():
    src = _src()
    js = _layout_js(src)
    assert "layEnsureDanger" in js and "danger-zone" in js
    assert "一键重置|运行缓存清理" in js
    assert "清空预测缓存" in js
    css = _layout_css(src)
    assert ".danger-zone{border-color:var(--err)" in css
    # 二次确认沿用现有 confirm，未改功能逻辑
    assert 'confirm("确定一键重置？' in src
    assert 'confirm("清空已预测的本片最快线缓存？' in src
    # 代理清空是上下文内可逆操作，不移入危险区
    assert "srcProxyClearBtn" not in js
    assert "subProxyClearBtn" not in js


# ---------------- 6. 移动端底栏导航 ----------------

def test_bottom_nav_all_pages():
    src = _src()
    nav = re.search(r'id="bottomNav".*?</nav>', src, re.S)
    assert nav
    pages = re.findall(r'data-page="(\w+)"', nav.group(0))
    assert pages == ["overview", "library", "sources", "importsub",
                     "scanlogin", "xiaoya", "search", "about"]
    css = _layout_css(src)
    # 横滚可达 + 安全区 + 保存栏避让底栏
    assert ".bottom-nav{overflow-x:auto" in css
    assert "bottom:calc(72px + env(safe-area-inset-bottom))" in css
    # active 同步沿用 switchPage 对全部 [data-page] 的切换
    assert '$$("[data-page]")' in src


# ---------------- 7. 骨架屏 / 空状态 ----------------

def test_skeleton_and_empty_state():
    src = _src()
    css = _layout_css(src)
    assert "@keyframes skeleton-shine" in css
    assert ".empty-state{" in css
    # reduced-motion 降级
    assert re.search(r"prefers-reduced-motion:reduce\)\{\s*\.skeleton"
                     r"\{animation:none\}", css)
    js = _layout_js(src)
    assert "layScanPlaceholders" in js
    assert "LAY_GUIDES" in js and "hcBody" in js and "t4Rows" in js
    # 令牌卡占位文案不触碰
    assert "#tokenCard,#adminLoginWrap" in js


# ---------------- 9 主题变量 ----------------

def test_layout_css_uses_theme_vars_only():
    css = _layout_css(_src())
    assert not re.search(r"#[0-9a-fA-F]{3,8}\b", css), \
        "布局 CSS 不得硬编码颜色，须用主题变量"
    for var in ("var(--card)", "var(--inset)", "var(--line)",
                "var(--muted)", "var(--accent)", "var(--accent-soft)",
                "var(--err)", "var(--err-soft)"):
        assert var in css, var
