"""Exercise the real pre-paint theme script with mocked browser state."""
import re

from test_admin_ui_p1 import _node_ok, _src


def test_admin_theme_restores_switches_and_resets():
    head = _src().split("</head>", 1)[0]
    bootstrap = re.search(r"<script>(.*?)</script>", head, re.S).group(1)
    assert head.index(bootstrap) < head.index("<style>")
    _node_ok(r'''
const assert = require('node:assert/strict');
const key = 'fnstream.admin.theme.v1';
const root = {dataset:{}, style:new Map()};
root.style.setProperty = root.style.set.bind(root.style);
const system = {matches:true, addEventListener(_, fn){this.change = fn;}};
const window = {matchMedia:()=>system, addEventListener(type, fn){this[type] = fn;}};
const document = {documentElement:root};
const store = new Map([['unrelated','untouched'], ['fnmedia-ext.admin.theme.v1', JSON.stringify({
  mode:'light', palette:'custom', custom:'#FFFF00'
})]]);
let blocked = false;
Object.defineProperty(window, 'localStorage', {get(){
  if(blocked) throw new Error('storage blocked');
  return {getItem:k=>store.get(k), setItem:(k,v)=>store.set(k,v), removeItem:k=>store.delete(k)};
}});
''' + bootstrap + r'''
// 旧版 palette:'custom' 迁移：深海玻璃主题 + 自定义强调色覆盖。
assert.deepEqual(adminTheme.get(), {mode:'light', palette:'deepSea', custom:'#ffff00', customOn:true});
assert.equal(root.dataset.theme, 'light');
assert.equal(root.style.get('--accent-on'), '#000');
assert.equal(root.style.get('--accent-fill'), '#ffff00');
assert.equal(adminTheme.validHex('#123'), false);
const feedback = [];
adminTheme.subscribe(saved=>feedback.push(saved));
adminTheme.set({mode:'dark', palette:'deepSea', customOn:false});
assert.equal(root.dataset.theme, 'dark');
assert.equal(root.dataset.themeStyle, 'deepSea');
assert.equal(root.style.get('--accent-fill'), '#0d9488');
// 旧 palette 值迁移到最接近的新主题，不报错。
for(const [oldTheme, expected] of Object.entries({
  indigo:'deepSea', teal:'deepSea', slate:'deepSea',
  appleSky:'appleLight', appleSunset:'appleLight', appleMidnight:'midnightGold',
  appleDark:'midnightGold',
  harmonyAurora:'liquidGlass', harmonyDream:'liquidGlass'
})){
  adminTheme.set({palette:oldTheme});
  assert.equal(adminTheme.get().palette, expected, oldTheme);
}
assert.equal(JSON.parse(store.get(key)).custom, '#ffff00');
system.matches = false;
system.change();
assert.equal(root.dataset.theme, 'dark');
adminTheme.set({mode:'system'});
assert.equal(root.dataset.theme, 'light');
system.matches = true;
system.change();
assert.equal(root.dataset.theme, 'dark');
store.set(key, JSON.stringify({mode:'invalid', palette:['deepSea'], custom:'not a color'}));
window.storage({key});
assert.deepEqual(adminTheme.get(), {mode:'system', palette:'liquidGlass', custom:'#0a84ff', customOn:false});
store.set(key, '{broken');
window.storage({key});
assert.equal(root.style.get('--accent-fill'), '#0a84ff');
blocked = true;
adminTheme.set({mode:'light', custom:'#000000', customOn:true});
assert.equal(root.style.get('--accent-on'), '#fff');
assert.equal(root.dataset.theme, 'light');
assert.equal(feedback.at(-1), false);
blocked = false;
adminTheme.reset();
assert.equal(store.has(key), false);
assert.equal(store.get('unrelated'), 'untouched');
assert.equal(root.dataset.theme, 'dark');
assert.equal(root.dataset.themeStyle, 'liquidGlass');
assert.equal(root.style.get('--accent-fill'), '#0a84ff');
assert.equal(feedback.at(-1), true);

// 苹果深色已移除：旧选择迁移到午夜金；午夜金本身即深色主题（黑金预览），
// 浅色模式下也按深色呈现，不变暖白；苹果浅色同理强制浅色。
// 切回其他主题后模式偏好恢复生效。
adminTheme.set({mode:'light', palette:'appleDark', customOn:false});
assert.equal(adminTheme.get().palette, 'midnightGold');
assert.equal(root.dataset.theme, 'dark');
adminTheme.set({palette:'liquidGlass'});
assert.equal(root.dataset.theme, 'light');
adminTheme.set({mode:'dark', palette:'appleLight'});
assert.equal(root.dataset.theme, 'light');
adminTheme.set({palette:'liquidGlass'});
assert.equal(root.dataset.theme, 'dark');

// Derived ink and button labels meet normal-text contrast in both modes.
function rgb(value){
  if(value.startsWith('rgb')) return value.match(/\d+/g).map(Number);
  const hex = value.slice(1);
  return (hex.length === 3 ? [...hex].map(c=>c+c) : hex.match(/../g)).map(c=>parseInt(c,16));
}
function lum(value){
  return rgb(value).map(n=>n/255).map(n=>n<=.04045?n/12.92:((n+.055)/1.055)**2.4)
    .reduce((acc,n,i)=>acc+n*[.2126,.7152,.0722][i],0);
}
function assertContrast(fg,bg){
  const [a,b] = [lum(fg),lum(bg)];
  assert.ok((Math.max(a,b)+.05)/(Math.min(a,b)+.05)>=4.5, `${fg} on ${bg}`);
}
for(const [mode,surfaces] of Object.entries({
  light:['#fff','#f4f6fb','#f7f8fc'], dark:['#171c28','#10131c','#1e2433']
})){
  for(const custom of [...Object.values(adminTheme.presets), '#ffffff', '#000000', '#777777', '#ffff00']){
    adminTheme.set({mode, custom, customOn:true});
    for(const surface of [...surfaces,root.style.get('--accent-soft')]){
      assertContrast(root.style.get('--accent'),surface);
    }
    assertContrast(root.style.get('--accent-on'),root.style.get('--accent-fill'));
  }
}
''')


def test_nine_builtin_themes_are_available_and_accessible():
    src = _src()
    themes = {
        "liquidGlass": "Liquid Glass 液态玻璃", "bento": "Bento 便当格",
        "material3": "Material 3 Expressive", "neumorphism": "Neumorphism 新拟态",
        "deepSea": "深海玻璃", "ricePaper": "宣纸极简",
        "appleLight": "苹果浅色", "matcha": "抹茶奶油", "midnightGold": "午夜金",
    }
    presets = src.split("const presets = {", 1)[1].split("};", 1)[0]
    for palette, label in themes.items():
        assert f'data-palette="{palette}"' in src
        assert label in src
        assert palette in presets
        assert f"data-theme-style={palette}" in src
    # 旧 14 种强调色与 family 风格已全部移除（仅迁移映射保留旧名）。
    for old in ("靛青", "鸿蒙星耀", "清透蓝", 'name="themeFamily"'):
        assert old not in src
    assert src.count('class="theme-swatch"') == 9
    assert "苹果深色" not in src
    assert "prefers-reduced-motion" in src
    # 玻璃模糊只给侧栏/页头/底栏/弹窗，卡片不加 backdrop-filter（滚动流畅）。
    glass = src.split("backdrop-filter:blur", 1)[0].rsplit("/* 玻璃主题", 1)[1]
    assert ".card" not in glass
    assert "prefers-reduced-transparency" in src


def test_extension_switch_is_present_on_overview():
    src = _src()
    assert 'id="extensionEnabled" onchange="saveExtensionEnabled()"' in src
    assert 'id="extensionEnabledMsg"' in src
    assert 'CFG.extension_enabled!==false' in src
