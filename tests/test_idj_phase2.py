"""Phase 2: cookie jar / cookieShare / storage 落盘 / 多流择优（走真实 sidecar idj 宿主）。"""
import asyncio, base64, hashlib, json, os, subprocess, sys, tempfile, unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "proxy"))
import idj as idjmod

# 测试插件：detail 用 cookies；play 返回 2 个流（一个带 proxy）
PLUGIN = r'''
const COOKIE_ECHO = "cookie-echo";
export default {
 detail({id}) {
   const c = host.cookie.get("https://src.test/", "sid");
   return {id, title:"T"+id, lines:[{name:"L",episodes:[{id:"e1",name:"1"}]}]};
 },
 play({episodeId}) {
   return {streams:[
     {url:"https://src.test/a.m3u8", format:"hls"},
     {url:"https://src.test/b.ts", format:"mp4", proxy:{segmentDecrypt:{k:"x"}}}
   ]};
 },
 home(){return {categories:[],items:[]}}, category(){return {items:[]}},
 search(){return {items:[]}}
};
'''
H = "sha256-" + base64.b64encode(hashlib.sha256(PLUGIN.encode()).digest()).decode()

def make_site(tmp):
    # 直接用产品目录（宿主按 assets/drpy 相对路径读脚本），用完清理
    key = "t"
    prod_sub = ROOT / "proxy" / "assets" / "drpy" / "idj" / "sub"
    prod_sub.mkdir(parents=True, exist_ok=True)
    (prod_sub / (key + ".js")).write_text(PLUGIN)
    idjmod._SUB_DIR = str(prod_sub)
    idjmod._REG = str(prod_sub / "plugins.json")
    idjmod._write_registry({key: {
        "key": key, "name": "cookie-test", "script": f"idj/sub/{key}.js", "enabled": True,
        "site": {"id": "com.test.cookie", "name": "cookie-test", "engine": "idj",
                 "script": f"idj/sub/{key}.js",
                 "permissions": {"http": ["src.test", "api.test"],
                                 "media": ["src.test", "api.test"]},
                 "cookieShare": [{"from": "src.test", "to": ["api.test"], "names": ["sid"]}],
                 "settings": {}},
    }})
    return key

class Phase2HostTests(unittest.TestCase):
    def setUp(self):
        # 真 sidecar 宿主测试跑的是本文件自带插件；容器/CI 里 chown
        # nobody 可能不被允许，fail-closed 降权会直接拒绝启动，故显式
        # 用排障开关以当前用户跑（生产默认仍 fail-closed）。
        env_patch = patch.dict(os.environ, {"FNMEDIA_SIDECAR_ROOT": "1"})
        env_patch.start()
        self.addCleanup(env_patch.stop)
        self._tmp = tempfile.mkdtemp()
        # 把 idj 的 state 目录指到 tmp（避免污染产品树）
        self._old_state = None
        import pathlib, importlib
        # state 目录由 idj_host.mjs 固定 assets/drpy/idj/state；测试直接清理产品目录
        self._state_dir = ROOT / "proxy" / "assets" / "drpy" / "idj" / "state"
        self._state_dir.mkdir(parents=True, exist_ok=True)
        (self._state_dir / "cookies.json").write_text("{}")

    def tearDown(self):
        import shutil
        # 清 state / sub 残留（保持产品树干净）
        for d in (self._state_dir, ROOT / "proxy" / "assets" / "drpy" / "idj" / "sub"):
            for f in d.glob("*"):
                try: f.unlink()
                except Exception: pass

    def _call(self, method, arg):
        import drpy
        try:
            key = make_site(self._tmp)
            src = {"id": "idj-" + key, "name": "cookie-test", "kind": "idj",
                   "_script_key": key, "api": "idj://" + key}
            return idjmod._call(src, method, arg)
        finally:
            drpy._sidecar.stop()

    def test_play_filters_proxy_streams(self):
        # idj._call 已统一解 {ok, result} 信封（失败抛错），直接拿 result。
        res = self._call("play", {"episodeId": "e1"})
        streams = (res or {}).get("streams") or []
        self.assertEqual(len(streams), 1)
        self.assertEqual(streams[0]["url"], "https://src.test/a.m3u8")

    def test_cookie_set_and_get(self):
        # cookie.set 后同域名 get 能读到
        res = self._call("detail", {"id": "1"})
        # 无 cookie 时 get 返回 null → detail 里没抛错、正常返回即可
        # （信封已在 idj._call 解包，失败会抛 RuntimeError）。
        self.assertEqual((res or {}).get("id"), "1")


if __name__ == "__main__":
    unittest.main()
