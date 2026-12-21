"""资源站列表 8 项前端回归：健康徽章 / 勾选测活 / 清理死源 / 置顶 /
标签分组 / 筛选增强 / 源列表备份 / 重复检测。

纯前端断言 + node 行为检查（筛选/分组/顺序合并/徽章），不依赖后端
新接口是否已落地，只按约定路径与字段对接。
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


def _fn(src: str, name: str) -> str:
    m = re.search(r"(?:async )?function %s\(.*?\n\}\n" % name, src, re.S)
    assert m, name
    return m.group(0)


# ---------------- 1. 健康徽章 ----------------

def test_health_badge_status_and_title():
    src = _src()
    assert "function srcQualityHtml(src)" in src
    assert "function srcStatusOf(s)" in src
    for status, label in (("ok", "健康"), ("slow", "慢"),
                          ("degraded", "失败率高"), ("dead", "死源"),
                          ("unknown", "未知"), ("disabled", "已停用")):
        assert f'{status}:"{label}"' in src, status
        assert f".qbadge.st-{status}" in src, status
    # 延迟/成功率小字 + title 含样本/连失败/最近失败原因/熔断次数
    assert 'class="src-q-sub"' in src
    for token in ("样本 ${q.samples", "连失败 ${q.fails",
                  "最近失败原因 ${q.last_fail_reason", "熔断 ${q.dead_count",
                  "成功率 ${esc(rate)}"):
        assert token in src, token
    # 质量列在连通性列之前，徽章首帧即渲染、拉到画像后刷新
    row = _fn(src, "srcRowHtml")
    assert row.index('data-sq=') < row.index("data-st")
    assert "srcQualityHtml(src)" in row
    assert 'fetch("/v/api/ext/source-quality")' in src
    assert "function loadSrcQuality()" in src


# ---------------- 2. 勾选 + 选中测活 ----------------

def test_selection_and_selected_probe():
    src = _src()
    for html_id in ("srcSelAll", "srcSelCount", "srcSelProbeBtn",
                    "srcProbeBarWrap", "srcProbeBar", "srcProbeResult"):
        assert f'id="{html_id}"' in src, html_id
    assert 'onchange="toggleSrcSelectAll(this.checked)"' in src
    assert "全选当前筛选" in src
    assert 'class="sel"' in src
    # 无选中禁用
    assert 'id="srcSelProbeBtn" onclick="sourceProbeSelected()" disabled' in src
    assert "b.disabled=!n||SRC_PROBE_ACTIVE" in src
    # 选中测活传 ids + concurrency 4（不删源）；全部/复活保留 scope
    assert "{ids:ids,concurrency:4}" in src
    assert 'scope:scope||"all"' in src
    assert '"/v/api/ext/source/probe/start"' in src
    assert '"/v/api/ext/source/probe/status"' in src
    assert '"/v/api/ext/source/probe/cancel"' in src
    assert "setInterval(sourceProbePoll,1000)" in src
    # 进度条 + 完成汇总（成功/失败/未定论 + 成功按延迟排序）
    assert "function srcProbeProgressUI(d)" in src
    assert "function srcProbeSummary(d)" in src
    assert "成功 ${okN} · 失败 ${failN} · 未定论 ${unkN}" in src
    assert ".sort((a,b)=>(a.elapsed_ms||0)-(b.elapsed_ms||0))" in src
    assert "成功（按延迟）" in src
    # 行内状态保留到重渲染，测完刷新徽章
    assert "SRC_ST[x.id]={html:html,cls:cls}" in src
    assert "renderSources();}catch(e){}" in src


# ---------------- 3. 一键清理死源 ----------------

def test_cleanup_dead_sources():
    src = _src()
    assert 'id="srcCleanupBtn"' in src
    assert 'onclick="cleanupDeadSources()"' in src
    assert '"/v/api/ext/source/cleanup-dead"' in src
    body = _fn(src, "cleanupDeadSources")
    # 有勾选传勾选 ids、无勾选按后端判定，文案区分
    assert "清理勾选的 ${ids.length} 个源" in body
    assert "当前判定死源约 ${est} 个" in body
    assert body.count("只停用不删除") >= 2
    assert body.count("恢复内置源") >= 2
    assert "confirm(" in body
    helper = _fn(src, "cleanupDeadByIds")
    assert "ids&&ids.length?{ids:ids}:{}" in helper
    assert "await loadStatus();" in helper and "renderSources();" in helper
    assert "已停用 ${doneN} 个死源" in helper


# ---------------- 4. 置顶 + 拖拽合并完整顺序 ----------------

def test_pin_and_drag_merge_order():
    src = _src()
    assert "data-pin" in src and "src-pinned" in src and "📌 置顶" in src
    pin = _fn(src, "toggleSrcPin")
    assert '{source_pinned:next}' in pin
    assert "CFG.source_pinned=next" in pin
    # 置顶排最前
    assert "pinned.has(b.id)?1:0" in src
    # 拖拽保存合并完整顺序，未显示源不丢
    assert "function mergeSrcOrder(visibleIds)" in src
    assert "const ids=mergeSrcOrder(visible)" in src
    assert "{source_user_order:ids}" in src
    assert "CFG.source_user_order=ids" in src
    # CFG 缺键兜底：回落 source-quality 的 pinned
    assert "SRC_Q[id].pinned" in src


# ---------------- 5. 标签 / 分组 ----------------

def test_tags_and_grouping():
    src = _src()
    assert 'id="srcGroupMode"' in src
    for value in ("none", "tag", "type"):
        assert f'<option value="{value}">' in src, value
    assert "按标签分组" in src and "按类型分组" in src
    assert "data-tags" in src and "src-tag-edit" in src
    edit = _fn(src, "editSrcTags")
    assert "prompt(" in edit and "逗号分隔" in edit
    assert "{source_tags:next}" in edit
    assert "CFG.source_tags=next" in edit
    # 组头可折叠 + localStorage 记折叠 + 无标签归未分组
    assert "data-group-toggle" in src
    assert "fnstream-src-group-collapse" in src
    assert '"未分组"' in src
    assert "function srcRenderItems(list)" in src
    assert "function toggleSrcGroup(ck)" in src


# ---------------- 6. 筛选增强 ----------------

def test_filter_enhancements():
    src = _src()
    assert "筛选：名称 / 接口地址 / 标签" in src
    assert 'id="srcTypeFilter"' in src
    for value in ("cms", "idj", "guoapp", "drpy", "t4",
                  "standalone", "builtin", "custom"):
        assert f'<option value="{value}">' in src, value
    for value in ("ok", "slow", "degraded", "dead", "unknown",
                  "disabled", "suspect", "circuit"):
        assert f'<option value="{value}">' in src, value
    assert "function onSrcTypeFilter(v)" in src
    assert "function onSrcGroupMode(v)" in src
    # 搜索匹配标签；状态用 SRC_Q status；熔断中独立于死源
    assert "srcTagsOf(s).join" in src
    assert "srcStatusOf(s)!==SRC_ENABLED" in src
    assert 'SRC_ENABLED==="circuit"&&!srcDeadNow(s.id)' in src
    assert "function srcTypeOf(s)" in src


# ---------------- 7. 源列表备份导入导出 ----------------

def test_source_backup_import_export():
    src = _src()
    assert "导出源列表备份 JSON（含置顶 / 标签 / 顺序）" in src
    assert "导入源列表备份 JSON（含置顶 / 标签 / 顺序）" in src
    assert "导出备份" in src and "导入备份" in src
    assert "function exportCmsSources()" in src
    assert "function importCmsFile(input)" in src
    assert "r.data.source_meta" in src
    assert "srcMetaText(d.meta)" in src
    assert "导入源列表备份完成" in src
    assert "function srcMetaText(meta)" in src


# ---------------- 8. 重复检测 ----------------

def test_duplicate_detection():
    src = _src()
    assert 'id="srcDupBtn"' in src and 'id="srcDupResult"' in src
    assert 'onclick="checkDuplicateSources()"' in src
    assert '"/v/api/ext/source/duplicates"' in src
    assert "完全重复" in src and "同主机" in src
    assert "没有发现重复源" in src
    merge = _fn(src, "mergeDuplicateGroup")
    assert "confirm(" in merge
    assert "只停用不删除" in merge
    assert "cleanupDeadByIds(ids)" in merge
    assert "g.disable_ids" in src and "g.keep_id" in src


# ---------------- 性能 / 主题 / 移动端 ----------------

def test_chunked_render_delegation_and_theme_vars():
    src = _src()
    # 分帧渲染 + 事件委托保持
    assert "SRC_CHUNK" in src and "requestAnimationFrame" in src
    assert "gen!==SRC_GEN" in src
    assert "function bindSrcDelegate()" in src
    assert "tb.dataset.bound" in src
    assert '$$("#srcRows tr").forEach(tr=>{' not in src
    # 新增 CSS 只用主题变量，无硬编码颜色
    m = re.search(r"/\* ---- 资源站列表增强.*?\n/\* ---- 源行拖拽", src, re.S)
    assert m, "找不到资源站列表增强 CSS 块"
    css = m.group(0)
    assert not re.search(r"#[0-9a-fA-F]{3,8}\b", css), \
        "新增 CSS 不得硬编码颜色，须用主题变量"
    for var in ("var(--accent)", "var(--accent-soft)", "var(--muted)",
                "var(--line)", "var(--inset)", "var(--err)", "var(--warn)"):
        assert var in css, var
    # 移动端：表格横滚 + 工具栏换行
    assert ".src-wrap table{width:100%;min-width:760px" in src
    assert ".src-toolbar{display:flex;flex-wrap:wrap" in src
    assert "@media(max-width:760px)" in css


# ---------------- node 行为检查 ----------------

def test_source_list_logic_with_node():
    node = shutil.which("node")
    if not node:
        pytest.skip("本机无 node，跳过 JS 行为检查")
    src = _src()
    start = src.index("let SRC_FILTER")
    end = src.index("function renderSources()")
    block = src[start:end]
    script = r"""
let CFG={sources:[
 {id:'a',name:'甲站',api:'https://a.example/api',enabled:true,builtin:true},
 {id:'b',name:'乙站',api:'https://b.example/api',enabled:true,standalone:true},
 {id:'c',name:'丙插件',api:'idj://c',enabled:true,kind:'idj'},
 {id:'d',name:'丁模块',api:'idj://d',enabled:true,kind:'idj',engine:'guoapp'},
 {id:'e',name:'戊脚本',api:'https://e.example/x.js',enabled:false,drpy:true},
 {id:'f',name:'己远程',api:'https://f.example/t4',enabled:true,kind:'t4'},
],source_pinned:['b'],source_tags:{a:['电影','高清'],b:['剧集']},
 source_user_order:['a','b','c','d','e','f']};
let rendered=0;function renderSources(){rendered++;}
const els={};let $=(id)=>els[id]||(els[id]={textContent:'',disabled:false,
  checked:false,indeterminate:false,style:{}});
let $$=()=>[];
function esc(s){return String(s==null?'':s).replace(/[&<>"]/g,
  c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));}
const FEAT_ADULT=false,FEAT_DDUO=false;
const _ls={};const localStorage={getItem:k=>_ls[k]||null,
  setItem:(k,v)=>{_ls[k]=v;}};
""" + block + r"""
const assert=require('assert');
SRC_Q={
 a:{status:'ok',score:90,samples:10,fails:0,avg_latency:0.8,
    success_rate:0.9,dead_count:0,last_fail_reason:'',last_ok:1700000000},
 b:{status:'slow',score:60,samples:8,fails:2,avg_latency:3.2,
    success_rate:0.75,dead_count:1,last_fail_reason:'超时',last_ok:1700000000},
 c:{status:'degraded',score:30,samples:9,fails:6,avg_latency:1.5,
    success_rate:0.33,dead_count:2,last_fail_reason:'403',last_ok:1700000000},
 d:{status:'dead',score:0,samples:12,fails:12,avg_latency:5,
    success_rate:0,dead_count:3,last_fail_reason:'连接拒绝',
    last_ok:0,dead_until:Date.now()/1000+3600},
 f:{status:'unknown',score:null,samples:0},
};
/* 置顶排最前 */
assert.strictEqual(srcFiltered()[0].id,'b','pinned first');
/* 搜索匹配标签 */
onSrcFilter('高清');
assert.deepStrictEqual(srcFiltered().map(s=>s.id),['a'],'tag search');
onSrcFilter('');
/* 类型筛选 */
const byType=t=>{SRC_TYPE=t;return srcFiltered().map(s=>s.id);};
assert.deepStrictEqual(byType('cms').sort(),['a','b']);
assert.deepStrictEqual(byType('idj'),['c']);
assert.deepStrictEqual(byType('guoapp'),['d']);
assert.deepStrictEqual(byType('drpy'),['e']);
assert.deepStrictEqual(byType('t4'),['f']);
assert.deepStrictEqual(byType('standalone'),['b']);
assert.deepStrictEqual(byType('builtin'),['a']);
assert.ok(byType('custom').includes('c')&&!byType('custom').includes('a'));
SRC_TYPE='all';
/* 状态筛选（SRC_Q status） */
const byStatus=t=>{SRC_ENABLED=t;return srcFiltered().map(s=>s.id);};
assert.deepStrictEqual(byStatus('ok'),['a']);
assert.deepStrictEqual(byStatus('slow'),['b']);
assert.deepStrictEqual(byStatus('degraded'),['c']);
assert.deepStrictEqual(byStatus('dead'),['d']);
assert.deepStrictEqual(byStatus('unknown'),['f']);
assert.deepStrictEqual(byStatus('disabled'),['e'],'disabled != unknown');
assert.deepStrictEqual(byStatus('circuit'),['d'],'circuit = dead_until future');
assert.deepStrictEqual(byStatus('suspect'),['d']);
SRC_ENABLED='all';
/* 健康徽章：状态 + 延迟/成功率小字 + title 明细 */
const badge=srcQualityHtml(CFG.sources[1]);
assert.ok(badge.includes('>慢</span>'),badge);
assert.ok(badge.includes('3.2s · 成功率 75%'),badge);
for(const t of ['样本 8','连失败 2','最近失败原因 超时','熔断 1 次'])
  assert.ok(badge.includes(t),t+' in '+badge);
assert.ok(srcQualityHtml(CFG.sources[5]).includes('>未知</span>'));
assert.ok(srcQualityHtml(CFG.sources[4]).includes('>已停用</span>'));
/* 行渲染：勾选/置顶/标签/质量列 */
SRC_SELECTED.add('a');
const row=srcRowHtml(CFG.sources[1]);
assert.ok(row.includes('class="src-pinned"')&&row.includes('📌 置顶'),row);
assert.ok(row.includes('data-pin')&&row.includes('data-tags'),row);
assert.ok(row.includes('<span class="src-tag">剧集</span>'),row);
assert.ok(srcRowHtml(CFG.sources[0]).includes('class="sel" checked'));
SRC_SELECTED.clear();
/* 全选当前筛选 + 计数/按钮禁用 */
onSrcFilter('站');
toggleSrcSelectAll(true);
assert.strictEqual(SRC_SELECTED.size,2,'select filtered only');
assert.strictEqual(els.srcSelCount.textContent,'已选 2');
assert.strictEqual(els.srcSelProbeBtn.disabled,false);
toggleSrcSelectAll(false);
assert.strictEqual(SRC_SELECTED.size,0);
assert.strictEqual(els.srcSelProbeBtn.disabled,true,'no selection disabled');
onSrcFilter('');
/* 分组：按标签（无标签未分组）/ 折叠记 localStorage */
SRC_GROUP='tag';
let items=srcRenderItems(srcFiltered());
let heads=items.filter(x=>typeof x==='string');
assert.ok(heads.some(h=>h.includes('电影')),'tag group head');
assert.ok(heads.some(h=>h.includes('未分组')),'untagged group');
toggleSrcGroup('tag:电影');
items=srcRenderItems(srcFiltered());
assert.ok(!items.some(x=>x&&x.id==='a'),'collapsed rows hidden');
assert.ok(items.some(x=>typeof x==='string'&&x.includes('已折叠')));
toggleSrcGroup('tag:电影');
SRC_GROUP='type';
heads=srcRenderItems(srcFiltered()).filter(x=>typeof x==='string');
for(const t of ['CMS','idj 插件','guoapp 模块','drpy','T4'])
  assert.ok(heads.some(h=>h.includes(t)),'type group '+t);
SRC_GROUP='none';
/* 拖拽合并：子集顺序不丢未显示源位置 */
assert.deepStrictEqual(mergeSrcOrder(['d','b']),
  ['a','d','c','b','e','f'],'merge keeps hidden positions');
assert.deepStrictEqual(mergeSrcOrder(['f','e','d','c','b','a']),
  ['f','e','d','c','b','a'],'full reverse');
console.log('source list logic ok');
"""
    with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False,
                                     encoding="utf-8") as fh:
        fh.write(script)
        path = fh.name
    try:
        r = subprocess.run([node, path], capture_output=True,
                           text=True, timeout=60)
    finally:
        os.unlink(path)
    assert r.returncode == 0, r.stderr
    assert "source list logic ok" in r.stdout


def test_meta_text_with_node():
    node = shutil.which("node")
    if not node:
        pytest.skip("本机无 node，跳过 JS 行为检查")
    src = _src()
    script = (_fn(src, "srcCountOf") + _fn(src, "srcMetaText") + r"""
const assert=require('assert');
assert.strictEqual(srcMetaText(null),'');
assert.strictEqual(srcMetaText(undefined),'');
assert.strictEqual(srcMetaText({pinned:2,tags:3,order:9}),
  '，含置顶 2 / 标签 3 / 顺序 9');
assert.strictEqual(srcMetaText({source_pinned:['a'],
  source_tags:{a:['x'],b:['y']},source_user_order:['a','b','c']}),
  '，含置顶 1 / 标签 2 / 顺序 3');
console.log('meta text ok');
""")
    with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False,
                                     encoding="utf-8") as fh:
        fh.write(script)
        path = fh.name
    try:
        r = subprocess.run([node, path], capture_output=True,
                           text=True, timeout=60)
    finally:
        os.unlink(path)
    assert r.returncode == 0, r.stderr
    assert "meta text ok" in r.stdout
