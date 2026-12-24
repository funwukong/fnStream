"""九项合并 A 组回归（1.7.0 适配，源自 1.6.1 后未推送九项）。

1. idj 健康默认超时 5s→10s（慢源误记失败）。
2. guoapp 未装检测 DNS 校验无超时：2.5s 上限 + 按 host 缓存。
3. 黄豆 guoapp cats.map 宿主兼容：categories() 多形态归一。
4. guoapp adult 潜伏隐患：manifest 没写 adult 不存
   manifest_adult=true（目录回退只进业务 adult）。
5. adult 存量自愈：config 同 key 合并白名单含 manifest_adult/
   engine；idj.manifest_adult_state 供独立库图标读侧以注册表为准
   （standalone_libs 接线不在本组文件范围）。
"""
from __future__ import annotations

import inspect
import json
import shutil
import socket
import subprocess
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _isolate_idj(monkeypatch, tmp_path):
    import idj
    monkeypatch.setattr(idj, "_SUB_DIR", str(tmp_path / "sub"))
    monkeypatch.setattr(idj, "_REG", str(tmp_path / "sub" / "plugins.json"))
    idj._HEALTH_CACHE = None
    idj._HEALTH_WRITTEN_AT.clear()
    return idj


# ---------------------------------------------------------- 1. 健康 10s

def test_idj_health_default_timeout_relaxed():
    import idj
    sig = inspect.signature(idj.health_probe)
    assert sig.parameters["per_timeout"].default == 10.0


# ---------------------------------------------------------- 2. DNS 超时+缓存

def test_dns_resolve_cached_and_timeout(monkeypatch):
    import idj
    idj._DNS_CACHE.clear()
    calls = []

    def fake_gai(host, port, proto=0):
        calls.append(host)
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "",
                 ("93.184.216.34", port))]

    monkeypatch.setattr(socket, "getaddrinfo", fake_gai)
    assert idj._resolve_host_cached("example.test", 443)
    assert idj._resolve_host_cached("example.test", 443)
    assert calls == ["example.test"]  # 同 host 只解析一次
    idj._validate_download_url("https://example.test/x.json")
    assert calls == ["example.test"]  # 校验走缓存，不再解析

    def slow_gai(host, port, proto=0):
        time.sleep(5)
        return []

    monkeypatch.setattr(socket, "getaddrinfo", slow_gai)
    monkeypatch.setattr(idj, "_DNS_TIMEOUT", 0.2)
    t0 = time.monotonic()
    assert idj._resolve_host_cached("slow.test", 443) is None
    assert time.monotonic() - t0 < 2.0  # 不被慢 DNS 挂住
    # 超时按解析失败放行校验（httpx 自会报错），不误杀
    idj._validate_download_url("https://slow.test/x.json")
    idj._DNS_CACHE.clear()


def test_dns_cached_private_ip_still_blocked(monkeypatch):
    """缓存不能绕过 SSRF：解析到内网仍拦截。"""
    import idj
    idj._DNS_CACHE.clear()
    monkeypatch.setattr(
        socket, "getaddrinfo",
        lambda host, port, proto=0: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "",
             ("192.168.1.5", port))])
    with pytest.raises(ValueError, match="内网"):
        idj._validate_download_url("https://evil.test/x.json")
    idj._DNS_CACHE.clear()


# ---------------------------------------------------------- 3. 黄豆 cats

def test_guoapp_cats_normalize_dict_shape():
    src = (ROOT / "proxy/assets/drpy/guoapp_host.mjs").read_text(
        encoding="utf-8")
    assert "function normCats" in src
    assert "modCats(mod)" in src
    # 旧直调 cats.map 已移除（注释里提及不算）
    body = "\n".join(ln for ln in src.splitlines()
                     if not ln.strip().startswith("//"))
    assert "cats.map" not in body


@pytest.mark.skipif(shutil.which("node") is None, reason="无 node")
def test_guoapp_normcats_shapes_functional():
    """抽 normCats 实跑多形态：字典（黄豆）/数组/包裹/垃圾值。"""
    src = (ROOT / "proxy/assets/drpy/guoapp_host.mjs").read_text(
        encoding="utf-8")
    start = src.index("function normCats")
    end = src.index("function modCats")
    script = src[start:end] + """
const cases = [
  {a: "电影", b: {name: "剧集"}},                 // 黄豆字典形态
  [{id: 1, name: "电影"}, {value: "2", title: "剧集"}, "3"],
  {categories: [{id: "x", label: "综艺"}]},
  {items: [{id: "y", name: "动漫"}]},
  null, undefined, 42, "nope", {categories: "bad"},
];
console.log(JSON.stringify(cases.map(normCats)));
"""
    out = subprocess.run(["node", "-e", script], capture_output=True,
                         text=True, timeout=30)
    assert out.returncode == 0, out.stderr
    got = json.loads(out.stdout.strip())
    assert got[0] == [{"id": "a", "name": "电影"},
                      {"id": "b", "name": "剧集"}]
    assert got[1] == [{"id": "1", "name": "电影"},
                      {"id": "2", "name": "剧集"},
                      {"id": "3", "name": "3"}]
    assert got[2] == [{"id": "x", "name": "综艺"}]
    assert got[3] == [{"id": "y", "name": "动漫"}]
    assert got[4:] == [[], [], [], [], []]


# ------------------------------------------------- 4. adult 潜伏隐患

def test_guoapp_adult_fallback_not_manifest_adult(monkeypatch, tmp_path):
    idj = _isolate_idj(monkeypatch, tmp_path)
    # manifest 没写 adult、目录 adult=true：业务 adult 回退 true，
    # manifest_adult 必须 None（不带 🔞）。
    site = idj._site_for({"id": "x", "name": "x"}, "src", "k1",
                         engine="guoapp", fallback_adult=True)
    assert site["adult"] is True
    assert site["manifest_adult"] is None
    # manifest 显式 false：目录 adult=true 也不能覆盖
    site = idj._site_for({"id": "x", "name": "x", "adult": False},
                         "src", "k1", engine="guoapp",
                         fallback_adult=True)
    assert site["adult"] is False
    assert site["manifest_adult"] is False
    idj._HEALTH_CACHE = None


def test_guoapp_install_entry_passes_fallback_not_adapted_adult(
        monkeypatch):
    """安装路径实跑（mock 下载与 _install）：adapted 不写 adult 键，
    目录 type/adult 经 fallback_* 传入。"""
    import guoapp
    import idj
    manifest = {"id": "m1", "name": "黄豆", "version": "1.0",
                "hosts": ["example.com"]}  # 没写 adult/type
    monkeypatch.setattr(
        guoapp, "_download_bytes",
        lambda url, what: (json.dumps(manifest).encode()
                           if "manifest" in url else b"export default {}"))
    monkeypatch.setattr(guoapp, "_read_catalog",
                        lambda: {"subs": {"https://sub.test/s.json":
                                          {"name": "订阅"}}})
    captured = {}

    def fake_install(name, adapted, source, reg, **kw):
        captured.update(name=name, adapted=adapted, kw=kw)
        return {"key": "k1", "change": "add"}

    monkeypatch.setattr(idj, "_install", fake_install)
    monkeypatch.setattr(idj, "_read_registry", lambda: {})
    monkeypatch.setattr(idj, "_write_registry", lambda reg: None)
    monkeypatch.setattr(idj, "_prune_orphan_scripts", lambda reg: None)
    entry = {"id": "m1", "name": "黄豆", "version": "1.0",
             "sub_url": "https://sub.test/s.json",
             "manifest_url": "https://cdn.test/manifest.json",
             "entry_url": "https://cdn.test/main.js",
             "sha256": {}, "type": "shortdrama", "adult": True}
    guoapp._install_entry(entry)
    assert "adult" not in captured["adapted"]
    assert captured["kw"]["fallback_adult"] is True
    assert captured["kw"]["fallback_type"] == "shortdrama"
    assert captured["kw"]["engine"] == "guoapp"


# ------------------------------------------------- 5. adult 存量自愈

def test_manifest_adult_stock_heals_on_reimport():
    from config import config as cfg
    # 存量形态：config 行 manifest_adult=true 误标、用户已设
    # 独立库且停用（合并不得冲掉用户勾选）。conftest 快照恢复单例。
    cfg.save({"sources": [{
        "id": "idj-k1", "name": "普通影视", "api": "idj://k1",
        "kind": "idj", "engine": "idj", "_script_key": "k1",
        "enabled": False, "standalone": True, "adult": True,
        "manifest_adult": True}]})
    # 同 key 重装：manifest 没写 adult -> None，必须覆盖旧 true
    cfg.import_idj_sources([{
        "id": "idj-k1", "name": "普通影视", "api": "idj://k1",
        "kind": "idj", "engine": "guoapp", "_script_key": "k1",
        "adult": True, "manifest_adult": None}])
    row = next(s for s in cfg.all_sources() if s["id"] == "idj-k1")
    assert row["manifest_adult"] is None
    assert row["engine"] == "guoapp"
    assert row["standalone"] is True and row["enabled"] is False
    # manifest 显式 false 同样覆盖；显式 true 照常存（真成人）
    cfg.import_idj_sources([dict(row, manifest_adult=False)])
    row = next(s for s in cfg.all_sources() if s["id"] == "idj-k1")
    assert row["manifest_adult"] is False
    cfg.import_idj_sources([dict(row, manifest_adult=True)])
    row = next(s for s in cfg.all_sources() if s["id"] == "idj-k1")
    assert row["manifest_adult"] is True


def test_manifest_adult_state_registry_tristate(monkeypatch, tmp_path):
    """读侧自愈判定源：注册表三态与孤儿行区分（图标接线在
    standalone_libs，不在本组范围；此处锁判定语义）。"""
    idj = _isolate_idj(monkeypatch, tmp_path)
    idj._write_registry({
        "knone": {"name": "普通", "site": {"manifest_adult": None}},
        "kfalse": {"name": "普通2", "site": {"manifest_adult": False}},
        "ktrue": {"name": "成人", "site": {"manifest_adult": True}},
        "klegacy": {"name": "存量", "site": {}},
        "kguo": {"name": "存量guo",
                 "site": {"guoapp_manifest": {"adult": True}}},
    })
    assert idj.manifest_adult_state("knone") == (True, None)
    assert idj.manifest_adult_state("kfalse") == (True, False)
    assert idj.manifest_adult_state("ktrue") == (True, True)
    assert idj.manifest_adult_state("klegacy") == (True, None)
    assert idj.manifest_adult_state("kguo") == (True, True)
    # 孤儿 config 行：注册表无此插件，调用方回退 config 行
    assert idj.manifest_adult_state("korphan") == (False, None)
    assert idj.manifest_adult_state("") == (False, None)
    idj._HEALTH_CACHE = None
