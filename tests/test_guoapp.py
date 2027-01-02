"""guoapp 订阅式安装离线契约：目录/勾选安装/自动更新/失败保留旧版。"""
from __future__ import annotations

import hashlib
import json
import os
import time
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "proxy"))

import config as cfgmod
import guoapp as guomod
import idj as idjmod
import zhibo as zhibomod

SUB = "https://example.test/guo/index.json"


def _manifest(mid, version):
    return json.dumps({
        "id": mid, "name": mid + "名", "version": version, "adult": True,
        "shortDrama": True, "hosts": ["example.test"],
        "baseUrl": "https://example.test",
    })


def _main(mid, version):
    return f"// {mid} {version}\nmodule.exports = {{}};\n"


def _index(entries):
    return json.dumps({"format": 1, "modules": entries})


def _entry(mid, version):
    man, main = _manifest(mid, version), _main(mid, version)
    return {
        "id": mid, "name": mid + "名", "version": version, "adult": True,
        "repo": "o/r", "tag": "v1", "path": mid,
        "sha256": {
            "manifest.json": hashlib.sha256(man.encode()).hexdigest(),
            "main.js": hashlib.sha256(main.encode()).hexdigest(),
        },
    }, man, main


class GuoappTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self._old = (cfgmod._STATE, cfgmod.config, idjmod._SUB_DIR,
                     idjmod._REG, guomod._STATE_DIR)
        cfgmod._STATE = root / "config.json"
        idjmod._SUB_DIR = str(root / "idj_sub")
        idjmod._REG = str(root / "plugins.json")
        guomod._STATE_DIR = str(root / "guoapp")
        cfgmod.config = cfgmod.Config()
        self._old_state_dir = os.environ.get("FNM_STATE_DIR")
        os.environ["FNM_STATE_DIR"] = str(root)
        zhibomod._reset_for_test()
        self.files = {}
        e1, m1, j1 = _entry("alpha", "1.0.0")
        e2, m2, j2 = _entry("beta", "1.0.0")
        self.files[SUB] = _index([e1, e2])
        for mid, man, main in (("alpha", m1, j1), ("beta", m2, j2)):
            base = f"https://raw.githubusercontent.com/o/r/v1/{mid}"
            self.files[base + "/manifest.json"] = man
            self.files[base + "/main.js"] = main

    def tearDown(self):
        zhibomod._reset_for_test()
        if self._old_state_dir is None:
            os.environ.pop("FNM_STATE_DIR", None)
        else:
            os.environ["FNM_STATE_DIR"] = self._old_state_dir
        (cfgmod._STATE, cfgmod.config, idjmod._SUB_DIR,
         idjmod._REG, guomod._STATE_DIR) = self._old
        self._tmp.cleanup()

    def _dl(self, url, timeout=15.0):
        if url not in self.files:
            raise ValueError("404 " + url)
        data = self.files[url]
        return data if isinstance(data, bytes) else data.encode()

    def _live_fetch(self, url, fetcher=None):
        now_ms = int(time.time() * 1000)
        url = url.split("?", 1)[0]
        if url.endswith("channels.json"):
            return {"channels": [{
                "id": "live_cctv1", "name": "CCTV-1", "section": "央卫视",
                "logo": "", "lines": [{
                    "url": "https://b.example/cctv1.m3u8",
                    "kind": "M3U8", "alive": 1, "kbs": 2000}]}]}
        if url.endswith("epg.json"):
            return {"channels": {"live_cctv1": [
                [now_ms - 30 * 60000, 60, "正在播节目"],
                [now_ms + 30 * 60000, 60, "下一个节目"]]}}
        raise OSError("404 " + url)

    def test_catalog_only_no_auto_install(self):
        with patch.object(idjmod, "_download_bytes", self._dl):
            out = guomod.fetch_subscription(SUB)
        self.assertEqual(out["count"], 2)
        st = guomod.status()
        self.assertEqual(len(st["modules"]), 2)
        self.assertEqual(st["installed"], [])
        self.assertFalse(any(m["installed"] for m in st["modules"]))

    def test_install_checked_only_and_enabled(self):
        with patch.object(idjmod, "_download_bytes", self._dl):
            guomod.fetch_subscription(SUB)
            out = guomod.install(["alpha"])
        self.assertEqual(len(out["installed"]), 1)
        self.assertEqual(out["errors"], [])
        st = guomod.status()
        by_id = {m["id"]: m for m in st["modules"]}
        self.assertTrue(by_id["alpha"]["installed"])
        self.assertTrue(by_id["alpha"]["enabled"])
        self.assertFalse(by_id["beta"]["installed"])
        rows = [x for x in cfgmod.config.all_sources()
                if x.get("kind") == "idj"]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["engine"], "guoapp")
        self.assertTrue(rows[0]["enabled"])

    def test_install_type_adult_fallback_to_catalog_entry(self):
        # 目录条目自带 type/adult、manifest 不写 adult/shortDrama：
        # 安装后须保留短剧+成人，否则 ai_adult 合成入选进不去。
        e, man, main = _entry("gamma", "1.0.0")
        e["type"] = "shortdrama"
        e["adult"] = True
        man_obj = json.loads(man)
        man_obj.pop("adult")
        man_obj.pop("shortDrama")
        man = json.dumps(man_obj)
        e["sha256"]["manifest.json"] = hashlib.sha256(
            man.encode()).hexdigest()
        self.files[SUB] = _index([e])
        base = "https://raw.githubusercontent.com/o/r/v1/gamma"
        self.files[base + "/manifest.json"] = man
        self.files[base + "/main.js"] = main
        with patch.object(idjmod, "_download_bytes", self._dl):
            guomod.fetch_subscription(SUB)
            out = guomod.install(["gamma"])
        self.assertEqual(out["errors"], [])
        rows = [x for x in cfgmod.config.all_sources()
                if x.get("kind") == "idj"]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["type"], "shortdrama")
        self.assertTrue(rows[0]["adult"])

    def test_toggle_and_uninstall(self):
        with patch.object(idjmod, "_download_bytes", self._dl):
            guomod.fetch_subscription(SUB)
            guomod.install(["alpha"])
        self.assertTrue(guomod.set_enabled("alpha", False))
        self.assertFalse(guomod.status()["installed"][0]["enabled"])
        self.assertTrue(guomod.uninstall("alpha"))
        self.assertEqual(guomod.status()["installed"], [])

    def test_check_updates_auto_updates_installed_only(self):
        with patch.object(idjmod, "_download_bytes", self._dl):
            guomod.fetch_subscription(SUB)
            guomod.install(["alpha"])
            # alpha/beta 都出新版：只更新已装的 alpha，beta 不自动装
            e1, m1, j1 = _entry("alpha", "1.0.1")
            e2, m2, j2 = _entry("beta", "1.0.1")
            self.files[SUB] = _index([e1, e2])
            for mid, man, main in (("alpha", m1, j1), ("beta", m2, j2)):
                base = f"https://raw.githubusercontent.com/o/r/v1/{mid}"
                self.files[base + "/manifest.json"] = man
                self.files[base + "/main.js"] = main
            out = guomod.check_updates()
        self.assertEqual([u["id"] for u in out["updated"]], ["alpha"])
        st = guomod.status()
        by_id = {m["id"]: m for m in st["modules"]}
        self.assertEqual(by_id["alpha"]["installed_version"], "1.0.1")
        self.assertFalse(by_id["beta"]["installed"])
        self.assertTrue(st["subscriptions"][0]["last_check"])
        self.assertIn("更新 1 个", st["subscriptions"][0]["last_result"])

    def test_update_failure_keeps_old_version(self):
        with patch.object(idjmod, "_download_bytes", self._dl):
            guomod.fetch_subscription(SUB)
            guomod.install(["alpha"])
            e1, _m1, _j1 = _entry("alpha", "1.0.1")
            self.files[SUB] = _index([e1])
            # main.js 内容与 sha256 不符 -> 更新失败保留旧版
            base = "https://raw.githubusercontent.com/o/r/v1/alpha"
            self.files[base + "/manifest.json"] = _manifest("alpha", "1.0.1")
            self.files[base + "/main.js"] = "// tampered\n"
            out = guomod.check_updates()
        self.assertEqual(out["updated"], [])
        self.assertEqual(len(out["failed"]), 1)
        st = guomod.status()
        self.assertEqual(st["installed"][0]["version"], "1.0.0")

    def test_install_download_network_error_reported_not_raised(self):
        # 真机回归：httpx.ConnectError 不是 OSError/ValueError，此前逃逸
        # 出 install() 变管理端点 500，用户只见「勾选了却没安装」。
        import httpx

        def dl(url, timeout=15.0):
            if url == SUB:
                return self.files[url].encode()
            raise httpx.ConnectError(
                "connection failed", request=httpx.Request("GET", url))

        with patch.object(idjmod, "_download_bytes", dl):
            guomod.fetch_subscription(SUB)
            out = guomod.install(["alpha"])
        self.assertEqual(out["installed"], [])
        self.assertEqual(len(out["errors"]), 1)
        self.assertIn("下载失败", out["errors"][0]["error"])
        self.assertEqual(guomod.status()["installed"], [])

    def test_install_sha256_checked_on_raw_bytes(self):
        # main.js 含非法 UTF-8 字节：按原始字节算 sha 应通过，
        # 先 decode(replace) 再 encode 校验必挂。
        e, man, _main = _entry("alpha", "1.0.0")
        raw_main = b"// \xff\xfe binary-ish\nmodule.exports={};\n"
        e["sha256"]["main.js"] = hashlib.sha256(raw_main).hexdigest()
        self.files[SUB] = _index([e])
        base = "https://raw.githubusercontent.com/o/r/v1/alpha"
        self.files[base + "/main.js"] = raw_main
        with patch.object(idjmod, "_download_bytes", self._dl):
            guomod.fetch_subscription(SUB)
            out = guomod.install(["alpha"])
        self.assertEqual(out["errors"], [])
        self.assertEqual(len(out["installed"]), 1)

    def test_health_probe_home_ok_empty_and_error(self):
        with patch.object(idjmod, "_download_bytes", self._dl):
            guomod.fetch_subscription(SUB)
            guomod.install(["alpha", "beta"])
        homes = {
            "alpha": {"items": [{"id": "1"}, {"id": "2"}]},
            "beta": {"items": []},
        }
        by_key = {v["key"]: k for k, v in guomod._installed().items()}

        def fake_home(source, timeout=None):
            return homes[by_key[source["_script_key"]]]

        with patch.object(idjmod, "home", fake_home):
            out = guomod.health_probe()
        self.assertEqual(out["ok_count"], 1)
        self.assertEqual(out["fail_count"], 1)
        res = {r["id"]: r for r in out["results"]}
        self.assertTrue(res["alpha"]["ok"])
        self.assertEqual(res["alpha"]["count"], 2)
        self.assertFalse(res["beta"]["ok"])
        self.assertIn("无数据", res["beta"]["error"])
        # 结果进同一份 health 存储，status 直接带出
        st = {m["id"]: m for m in guomod.status()["modules"]}
        self.assertFalse(st["beta"]["health"]["ok"])

        def boom(source, timeout=None):
            raise RuntimeError("sidecar 超时")

        with patch.object(idjmod, "home", boom):
            out = guomod.health_probe(["alpha", "nope"])
        self.assertEqual(out["fail_count"], 1)
        self.assertIn("sidecar 超时", out["results"][0]["error"])
        self.assertEqual(out["skipped"], ["nope"])

    def test_admin_ui_check_installs_and_health_entry(self):
        html = (ROOT / "proxy/assets/admin.html").read_text(encoding="utf-8")
        self.assertIn('onchange="guoPickInstall(this)"', html)
        self.assertIn("guoHealthProbe()", html)
        self.assertIn("/v/api/ext/guoapp/health-probe", html)
        # 安装失败不能再无条件 toast 成功
        self.assertNotIn('msg.innerHTML=h;toast("guoapp 模块安装完成")', html)

    def test_install_root_layout_no_path(self):
        # 真机回归：zhibo 等单仓模块索引无 path、文件在仓库根目录，
        # 此前默认拼 <id> 子目录 -> manifest 404 安装失败。
        e, man, main = _entry("zhibo", "2.0.3")
        del e["path"]
        e["repo"], e["tag"] = "zhao-zg/zhibo", "v2.0.3"
        self.files[SUB] = _index([e])
        base = "https://raw.githubusercontent.com/zhao-zg/zhibo/v2.0.3"
        self.files[base + "/manifest.json"] = man
        self.files[base + "/main.js"] = main
        with patch.object(idjmod, "_download_bytes", self._dl), \
                patch.object(zhibomod, "_fetch_text", self._live_fetch):
            guomod.fetch_subscription(SUB)
            mod = guomod.status()["modules"][0]
            self.assertEqual(mod["manifest_url"],
                             base + "/manifest.json")
            out = guomod.install(["zhibo"])
        self.assertEqual(out["errors"], [])
        self.assertEqual(len(out["installed"]), 1)

    def test_install_404_falls_back_to_other_layout(self):
        # 旧目录已落盘拼错的子目录 URL：不刷新订阅勾选，404 时
        # 自动换根目录布局重试。
        e, man, main = _entry("zhibo", "2.0.3")
        del e["path"]
        e["repo"], e["tag"] = "zhao-zg/zhibo", "v2.0.3"
        self.files[SUB] = _index([e])
        base = "https://raw.githubusercontent.com/zhao-zg/zhibo/v2.0.3"
        self.files[base + "/manifest.json"] = man
        self.files[base + "/main.js"] = main
        with patch.object(idjmod, "_download_bytes", self._dl):
            guomod.fetch_subscription(SUB)
            cat = guomod._read_catalog()
            for sub in cat["subs"].values():
                for m in sub["modules"]:
                    m["manifest_url"] = base + "/zhibo/manifest.json"
                    m["entry_url"] = base + "/zhibo/main.js"
            guomod._write_catalog(cat)
            with patch.object(zhibomod, "_fetch_text", self._live_fetch):
                out = guomod.install(["zhibo"])
        self.assertEqual(out["errors"], [])
        self.assertEqual(len(out["installed"]), 1)

    def test_call_unwraps_ok_envelope_and_raises_message(self):
        # 真机回归：sidecar 宿主回 {ok,result} 信封未解包，guoapp
        # 健康检测全报「home 无数据」、独立库/搜索/播放全空。
        with patch.object(idjmod, "_download_bytes", self._dl):
            guomod.fetch_subscription(SUB)
            guomod.install(["alpha"])
        inst = guomod._installed()["alpha"]
        src = {"id": "idj-" + inst["key"], "kind": "idj",
               "_script_key": inst["key"], "name": inst["name"]}
        import drpy
        ok_env = {"ok": True, "result": {"items": [{"id": "1"}]}}
        with patch.object(drpy._sidecar, "call", return_value=ok_env):
            self.assertEqual(idjmod.home(src), {"items": [{"id": "1"}]})
        bad_env = {"ok": False, "code": "E_INTERNAL",
                   "message": "host.randomBytes is not a function"}
        with patch.object(drpy._sidecar, "call", return_value=bad_env):
            with self.assertRaisesRegex(RuntimeError, "randomBytes"):
                idjmod.home(src)
        health = idjmod.health_snapshot()[inst["key"]]
        self.assertFalse(health["ok"])
        self.assertIn("randomBytes", health["error"])

    def test_zhibo_install_registers_live_library_with_epg(self):
        e, man, main = _entry("zhibo", "2.0.3")
        del e["path"]
        e["repo"], e["tag"] = "zhao-zg/zhibo", "v2.0.3"
        self.files[SUB] = _index([e])
        base = "https://raw.githubusercontent.com/zhao-zg/zhibo/v2.0.3"
        self.files[base + "/manifest.json"] = man
        self.files[base + "/main.js"] = main
        # 未安装：直播库无托管源（不内置频道）。
        self.assertEqual(zhibomod.subscriptions(), [])
        with patch.object(idjmod, "_download_bytes", self._dl), \
                patch.object(zhibomod, "_fetch_text", self._live_fetch):
            guomod.fetch_subscription(SUB)
            out = guomod.install(["zhibo"])
        self.assertEqual(out["errors"], [])
        live = out["installed"][0]["live"]
        self.assertTrue(live["registered"])
        self.assertEqual(live["channels"], 1)
        self.assertEqual(live["epg_channels"], 1)
        # 新分组默认未勾选：勾选实际分组后才进直播库。
        self.assertEqual(zhibomod.channels(), [])
        _groups = [c["name"] for c in zhibomod.status()["categories"]
                   if not c["stale"]]
        cfgmod.config.save({"zhibo_selected_categories": _groups,
                            "zhibo_groups_v3_migrated": True})
        self.assertIn("CCTV-1", [c["name"] for c in zhibomod.channels()])
        cur, nxt = zhibomod.epg_now_next("live_cctv1")
        self.assertEqual(cur["title"], "正在播节目")
        self.assertEqual(nxt["title"], "下一个节目")
        st = guomod.status()
        self.assertTrue(st["modules"][0]["live_library"])
        self.assertTrue(st["live_source"]["registered"])
        # 存量补登记：托管订阅被清掉后 status 自动补回。
        zhibomod.remove_managed_subscription("guoapp_zhibo")
        self.assertEqual(zhibomod.subscriptions(), [])
        self.assertTrue(guomod.status()["live_source"]["registered"])
        # 停用同步停用托管订阅；删除同步移除。
        self.assertTrue(guomod.set_enabled("zhibo", False))
        self.assertFalse(zhibomod.subscriptions()[0]["enabled"])
        self.assertEqual(zhibomod.channels(), [])
        self.assertTrue(guomod.set_enabled("zhibo", True))
        self.assertTrue(zhibomod.subscriptions()[0]["enabled"])
        self.assertTrue(guomod.uninstall("zhibo"))
        self.assertEqual(zhibomod.subscriptions(), [])
        self.assertEqual(zhibomod.channels(), [])

    def test_due_for_check_24h(self):
        self.assertFalse(guomod.due_for_check())
        with patch.object(idjmod, "_download_bytes", self._dl):
            guomod.fetch_subscription(SUB)
        last = guomod.status()["subscriptions"][0]["last_check"]
        self.assertFalse(guomod.due_for_check(now=last + 3600))
        self.assertTrue(guomod.due_for_check(now=last + 24 * 3600))
        self.assertEqual(guomod.UPDATE_INTERVAL_S, 24 * 3600)


if __name__ == "__main__":
    unittest.main()
