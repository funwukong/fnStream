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
    order = ["飞流服务", "设备配对", "片库健康检查", "ovUpdSummary", "统计",
             "虚拟媒体库", "界面与排序", "实时播放诊断", "运行诊断"]
    pos = [body.index(t) for t in order]
    assert pos == sorted(pos), "概览顺序应为服务/健康/版本摘要置顶"
    assert body.count('class="card hero"') == 4  # +设备配对卡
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
    # 源池已合并进资源站页内页签，底栏只留「资源站」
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


# ---------------- 10 源池控制台对齐 AiniBox 截图 ----------------

def test_sourcepool_console_alignment():
    src = _src()
    # 四页签 + 顶部操作栏 + 状态行
    for tab in ("health", "aggregate", "import", "export"):
        assert f'id="poolTab-{tab}"' in src
        assert f'id="poolPanel-{tab}"' in src
    for label in ("源池控制台", "复制局域网地址", "刷新列表", "导出优质源订阅",
                  "源健康池", "片库聚合", "导入资源", "策略与导出",
                  "全量快速体检", "全量深度体检", "一键导入 fnStream 现有源",
                  "启用聚合片库独立订阅", "仅加入订阅管理", "打开订阅管理",
                  "轻载保护中", "当前片库"):
        assert label in src, label
    # 统计卡对齐截图口径 + 任务进度卡
    for label in ("最近存活源", "py / CMS / 其它", "池内聚合影片",
                  "片-源关联数", "体检样本总数", "poolTaskCard",
                  "pool-taskbar", "实测"):
        assert label in src, label
    # 聚合分类 chips + 海报占位首字 + 源数/分数徽标
    assert "POOL_CATS" in src and "poolCatChip" in src
    assert "pool-poster" in src and 'class="badge"' in src
    assert "暂无影片" in src


# ---------------- 11 源管理合并：源池并入资源站页签 ----------------

def test_sourcepool_merged_into_sources_page():
    src = _src()
    # 导航只留「资源站」：侧栏+底栏均无源池导航项，无独立源池页
    assert 'data-page="sourcepool"' not in src
    assert 'id="page-sourcepool"' not in src
    sidebar = re.search(r'id="nav".*?</nav>', src, re.S)
    assert sidebar
    assert re.findall(r'data-page="(\w+)"', sidebar.group(0)) == [
        "overview", "library", "sources", "importsub",
        "scanlogin", "xiaoya", "search", "about"]
    # 资源站页内页签「源列表 / 源池」，源池四页签内容在资源站页内
    page = src[src.index('id="page-sources"'):src.index('id="page-importsub"')]
    for token in ('id="srcTab-list"', 'id="srcTab-pool"', ">源列表<",
                  'id="srcPanel-pool"', 'id="title-sourcepool"',
                  'id="poolTab-health"', 'id="poolTab-aggregate"',
                  'id="poolTab-import"', 'id="poolTab-export"',
                  'id="poolPanel-health"', 'id="poolPanel-aggregate"',
                  'id="poolPanel-import"', 'id="poolPanel-export"',
                  'id="srcRows"', 'id="healthRows"'):
        assert token in page, token
    # 页签顺序：源列表/源池页签在源列表卡之前，源池区在健康画像之后
    assert page.index('id="srcTab-list"') < page.index('id="srcRows"')
    assert page.index('id="healthRows"') < page.index('id="srcPanel-pool"')
    # 源池模式靠 CSS 隐藏源列表卡/分组头/锚点目录，卡片仍直属页面
    assert "#srcPanel-pool{display:none}" in src
    assert "#page-sources.src-pool-mode #srcPanel-pool{display:block}" in src
    assert "#page-sources.src-pool-mode>.card" in src
    # 旧 data-page=sourcepool 跳转兼容：switchPage 映射到资源站+源池页签
    assert 'const toPool=page==="sourcepool"' in src
    assert 'if(toPool)page="sources"' in src
    assert 'srcTab(toPool?"pool":SRC_TAB)' in src
    assert "function srcTab(t)" in src


def test_probe_entries_converge_to_sourcepool():
    src = _src()
    # 全部测速轻量保留；批量/复活/选中走源池快检，CMS 批量走源池深检
    assert 'onclick="testAll()"' in src and "全部测速" in src
    assert "批量探活（源池快检）" in src
    assert "复活探测（源池快检）" in src
    assert "选中测活（源池快检）" in src
    assert "CMS 批量体检（源池深检）" in src
    assert "测活统一走源池体检" in src
    # 委托实现：本地池 + 源池 check 接口 + 跳源池健康页签
    assert "async function srcPoolCheck(mode,ids,label)" in src
    assert 'jpost("/v/api/ext/sourcepool/check",body)' in src
    assert 'srcPoolCheck("fast",null,"批量探活")' in src
    assert 'srcPoolCheck("fast",rowIds' in src
    assert 'srcPoolCheck("deep",null,"CMS 批量体检")' in src
    assert 'poolTab("health");srcTab("pool")' in src
    # 旧探活实现与后端接口保留（不删接口），UI 入口不再调用
    assert "async function sourceProbeStartLegacy(scope,ids)" in src
    assert "async function cmsHealthCheckLegacy()" in src
    assert '"/v/api/ext/source/probe/start"' in src
    assert '"/v/api/ext/source/health-check"' in src


def test_health_score_unified_with_sourcepool():
    src = _src()
    # 徽章优先源池健康分（同一分数），无数据回退原画像并明示
    assert "POOL_Q[src.id]" in src
    assert "健康分 ${esc(p.score)}" in src
    assert "与源池页签同一分数" in src
    assert "无源池数据·原画像" in src
    assert "源池未测·原画像" in src
    # 本地池健康分按 ext_key=配置源 id 拉取，只读不弹登录
    assert "async function loadPoolHealth(force)" in src
    assert 'fetch("/v/api/ext/sourcepool/overview?pool=local"' in src
    assert "if(x.ext_key)map[x.ext_key]=x" in src
    # 健康画像表同分列 + 回退明示
    assert "健康分（源池）" in src
    assert "POOL_Q[s.key]" in src
    assert "健康分优先显示源池健康分（同一分数）" in src


def test_poolcat_lib_window_wired_in_item_routes():
    """源池数据分流进现有虚拟库卡：catalog 分支合并源池段，
    不再出源池独立库卡；mediadb 计数并入虚拟库卡。"""
    from pathlib import Path
    root = Path(__file__).resolve().parents[1] / "proxy"
    item = (root / "item_routes.py").read_text(encoding="utf-8")
    assert "catalog_pool_window" in item and "merge_positions" in item
    assert item.index("catalog_pool_count") > item.index(
        "海量分类片库")
    media = (root / "mediadb_list.py").read_text(encoding="utf-8")
    assert "_pool_catalog_counts" in media
    assert '("dblib", "zhibo", "poolcat")' not in media
    standalone = (root / "standalone_libs.py").read_text(
        encoding="utf-8")
    assert '!= "poolcat"' in standalone
