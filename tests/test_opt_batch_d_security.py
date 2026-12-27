"""批D（优化 7-9 安全/防丢）回归测试。

7 SSRF safe-client 逐跳校验 + DNS 失败策略；8 更新器/Node 加固；
9 状态损坏隔离 + 日志封顶 + 脱敏补全。全部本地 mock，不打真实源。
"""
import asyncio
import hashlib
import io
import json
import logging
import os
import tarfile

import httpx
import pytest

import fnlog
import healthcheck
import hongguo_engine
import netutil
import statejson
import updater


def _run(coro):
    return asyncio.run(coro)


@pytest.fixture(autouse=True)
def _clean_dns():
    netutil.clear_dns_cache()
    yield
    netutil.clear_dns_cache()


# --------------------------------------------------------------- 7 SSRF

def _mock_client(handler):
    return httpx.AsyncClient(transport=httpx.MockTransport(handler),
                             trust_env=False)


def test_safe_send_blocks_private_initial():
    seen = []

    def handler(request):
        seen.append(str(request.url))
        return httpx.Response(200, content=b"ok")

    async def go():
        async with _mock_client(handler) as c:
            req = c.build_request("GET", "http://192.168.1.1/admin")
            with pytest.raises(netutil.BlockedUrlError):
                await netutil.safe_send(c, req, proxied=False)
    _run(go())
    assert seen == []  # 内网请求根本没发出


def test_safe_send_blocks_redirect_to_private():
    seen = []

    def handler(request):
        seen.append(str(request.url))
        if "example.com" in str(request.url):
            return httpx.Response(
                302, headers={"location": "http://127.0.0.1:5666/v/api/ext/status"})
        return httpx.Response(200, content=b"secret")

    async def go():
        async with _mock_client(handler) as c:
            req = c.build_request("GET", "https://example.com/play.m3u8")
            with pytest.raises(netutil.BlockedUrlError):
                await netutil.safe_send(
                    c, req, proxied=False)
    # example.com 解析走真实 DNS 可能失败：预填正缓存为公网 IP
    netutil._DNS_CACHE["example.com"] = (
        __import__("time").monotonic(), ("93.184.216.34",))
    _run(go())
    assert seen == ["https://example.com/play.m3u8"]


def test_safe_send_public_redirect_ok_and_limited_read():
    def handler(request):
        if str(request.url).endswith("/a"):
            return httpx.Response(302, headers={"location": "/b"})
        return httpx.Response(200, content=b"x" * 100000)

    async def go():
        async with _mock_client(handler) as c:
            req = c.build_request("GET", "https://93.184.216.34/a")
            resp = await netutil.safe_send(c, req, stream=True,
                                           proxied=False)
            body = await netutil.read_limited(resp, 1024)
            await resp.aclose()
            return resp.status_code, body
    status, body = _run(go())
    assert status == 200 and len(body) == 1024


def test_safe_send_self_host_exempt_but_not_other_private():
    seen = []

    def handler(request):
        seen.append(str(request.url))
        if "fnstream.self" in str(request.url) and "/jump" in str(request.url):
            return httpx.Response(
                302, headers={"location": "http://10.0.0.5/admin"})
        return httpx.Response(200, content=b"ok")

    async def go():
        async with _mock_client(handler) as c:
            req = c.build_request(
                "GET", "http://fnstream.self/v/api/ext/pan/play?fid=1")
            resp = await netutil.safe_send(
                c, req, allow_hosts=("fnstream.self",), proxied=False)
            assert resp.status_code == 200
            req2 = c.build_request("GET", "http://fnstream.self/jump")
            with pytest.raises(netutil.BlockedUrlError):
                await netutil.safe_send(
                    c, req2, allow_hosts=("fnstream.self",), proxied=False)
    _run(go())
    assert not any("10.0.0.5" in u for u in seen)


def test_dns_failure_rejects_with_neg_cache(monkeypatch):
    calls = []

    def boom(host, *a, **k):
        calls.append(host)
        raise OSError("nxdomain")

    monkeypatch.setattr(netutil.socket, "getaddrinfo", boom)
    with pytest.raises(netutil.DnsResolveError):
        netutil.validate_public_http_url("https://nope.example/x")
    with pytest.raises(netutil.DnsResolveError):
        netutil.validate_public_http_url("https://nope.example/y")
    assert len(calls) == 1  # 第二次命中负缓存，不反复打 DNS
    # 代理路径放行（代理端解析，合法场景不误杀）
    assert netutil.validate_public_http_url(
        "https://nope.example/x", dns_failure="allow")


def test_dns_resolves_private_blocked_and_whitelist_allows(monkeypatch):
    monkeypatch.setattr(netutil, "private_source_hosts", lambda: ())
    monkeypatch.setattr(netutil, "private_sources_allowed", lambda: False)
    with pytest.raises(netutil.BlockedUrlError):
        netutil.validate_public_http_url(
            "https://evil.example/x",
            resolver=lambda h: ["192.168.1.10"])
    # 既有合法局域网路径：白名单列内放行
    monkeypatch.setattr(netutil, "private_source_hosts",
                        lambda: ("nas.lan",))
    assert netutil.validate_public_http_url("http://nas.lan:8096/api")
    monkeypatch.setattr(netutil, "private_source_hosts",
                        lambda: ("192.168.1.0/24",))
    assert netutil.validate_public_http_url("http://192.168.1.10:8096/api")


def test_peer_rebinding_check():
    class _Stream:
        def get_extra_info(self, name):
            return ("192.168.1.1", 80)

    resp = httpx.Response(200, content=b"x")
    resp.extensions = {"network_stream": _Stream()}
    with pytest.raises(netutil.BlockedUrlError):
        netutil._check_peer(resp, "https://example.com/", "")


def test_healthcheck_poster_dns_inconclusive(monkeypatch):
    async def fake_safe_send(client, req, **kw):
        raise netutil.DnsResolveError("dns fail")
    monkeypatch.setattr(netutil, "safe_send", fake_safe_send)
    progress = {}
    ok, checked, reqs = _run(healthcheck._check_posters(
        ["https://a.example/p.jpg"], budget=10, progress=progress))
    assert (ok, checked, reqs) == (0, 0, 1)  # 不计分母，不拉低评分


# --------------------------------------------------------------- 8a 更新器

def test_update_dir_symlink_refused(tmp_path):
    real = tmp_path / "real"
    real.mkdir()
    link = tmp_path / "update"
    link.symlink_to(real)
    with pytest.raises(RuntimeError):
        updater._ensure_update_dir(link)


def test_update_dir_private_mode(tmp_path):
    work = updater._ensure_update_dir(tmp_path / "state" / "update")
    assert work.is_dir()
    assert (work.stat().st_mode & 0o777) == 0o700


def test_upgrade_script_hardened(tmp_path, monkeypatch):
    work = tmp_path / "state" / "update"
    monkeypatch.setattr(updater, "_UPDATE_DIR", work)
    monkeypatch.setattr(updater, "_live_root", lambda: tmp_path)
    script = updater._write_upgrade_script(
        work / "fnstream-9.9.9.fpk", "9.9.9")
    body = script.read_text()
    assert (script.stat().st_mode & 0o777) == 0o700
    assert "/tmp/fnstream-update" not in body
    assert "safe_extract" in body and "拒绝路径穿越成员" in body
    assert "/_ext/healthz" in body          # HTTP 层探活
    assert "rolling back code+state" in body  # 回滚含 state
    assert "--delete" not in body.split("RSYNC_EX")[1].split(")")[0]
    import subprocess
    r = subprocess.run(["bash", "-n", str(script)],
                       capture_output=True, text=True)
    assert r.returncode == 0, r.stderr


def _extract_safe_extract_fn(script_body: str) -> str:
    start = script_body.index("safe_extract(){")
    end = script_body.index("\n}\n", start) + 3
    return script_body[start:end]


@pytest.mark.parametrize("member,link", [
    ("../evil.txt", None),
    ("/abs/evil.txt", None),
    ("a/../../evil.txt", None),
    ("link", "/etc/passwd"),
    ("link", "../../etc/passwd"),
])
def test_tar_traversal_rejected(tmp_path, monkeypatch, member, link):
    work = tmp_path / "state" / "update"
    monkeypatch.setattr(updater, "_UPDATE_DIR", work)
    monkeypatch.setattr(updater, "_live_root", lambda: tmp_path)
    script = updater._write_upgrade_script(work / "x.fpk", "9.9.9")
    fn = _extract_safe_extract_fn(script.read_text())
    tar_path = tmp_path / "evil.tar.gz"
    with tarfile.open(tar_path, "w:gz") as tf:
        if link:
            info = tarfile.TarInfo(member)
            info.type = tarfile.SYMTYPE
            info.linkname = link
            tf.addfile(info)
        else:
            data = b"evil"
            info = tarfile.TarInfo(member)
            info.size = len(data)
            tf.addfile(info, io.BytesIO(data))
    dest = tmp_path / "dest"
    import subprocess
    import sys
    cmd = (f'PYBIN={sys.executable}\n{fn}\n'
           f'safe_extract {tar_path} {dest}\n')
    r = subprocess.run(["bash", "-c", cmd], capture_output=True, text=True)
    assert r.returncode != 0
    assert not (tmp_path / "evil.txt").exists()


def test_tar_normal_extract_ok(tmp_path, monkeypatch):
    work = tmp_path / "state" / "update"
    monkeypatch.setattr(updater, "_UPDATE_DIR", work)
    monkeypatch.setattr(updater, "_live_root", lambda: tmp_path)
    script = updater._write_upgrade_script(work / "x.fpk", "9.9.9")
    fn = _extract_safe_extract_fn(script.read_text())
    tar_path = tmp_path / "ok.tar.gz"
    with tarfile.open(tar_path, "w:gz") as tf:
        data = b"hello"
        info = tarfile.TarInfo("repo/VERSION")
        info.size = len(data)
        tf.addfile(info, io.BytesIO(data))
    import subprocess
    import sys
    dest = tmp_path / "dest"
    r = subprocess.run(
        ["bash", "-c",
         f'PYBIN={sys.executable}\n{fn}\nsafe_extract {tar_path} {dest}\n'],
        capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    assert (dest / "repo" / "VERSION").read_bytes() == b"hello"


# --------------------------------------------------------------- 8b Node

def _node_client(routes):
    def handler(request):
        url = str(request.url)
        for suffix, (status, content) in routes.items():
            if url.endswith(suffix):
                return httpx.Response(status, content=content)
        return httpx.Response(404, content=b"no")
    return httpx.AsyncClient(transport=httpx.MockTransport(handler),
                             trust_env=False)


def test_node_shasums_missing_aborts(tmp_path):
    blob = b"x" * 6_000_000

    async def go():
        async with _node_client({
                "/node.tar.xz": (200, blob),
                "/SHASUMS256.txt": (404, b"")}) as c:
            with pytest.raises(Exception):
                await hongguo_engine._download_node_tarball(
                    c, "https://mirror.example/v24", "node.tar.xz",
                    tmp_path / "node.tar.xz")
    _run(go())
    assert not (tmp_path / "node.tar.xz").exists()


def test_node_shasums_mismatch_aborts(tmp_path):
    blob = b"x" * 6_000_000
    sums = ("0" * 64 + "  node.tar.xz\n").encode()

    async def go():
        async with _node_client({
                "/node.tar.xz": (200, blob),
                "/SHASUMS256.txt": (200, sums)}) as c:
            with pytest.raises(ValueError):
                await hongguo_engine._download_node_tarball(
                    c, "https://mirror.example/v24", "node.tar.xz",
                    tmp_path / "node.tar.xz")
    _run(go())
    assert not (tmp_path / "node.tar.xz").exists()
    assert list(tmp_path.glob("*.part-*")) == []


def test_node_verified_download_atomic(tmp_path):
    blob = b"y" * 6_000_000
    digest = hashlib.sha256(blob).hexdigest()
    sums = f"{digest}  node.tar.xz\n".encode()

    async def go():
        async with _node_client({
                "/node.tar.xz": (200, blob),
                "/SHASUMS256.txt": (200, sums)}) as c:
            return await hongguo_engine._download_node_tarball(
                c, "https://mirror.example/v24", "node.tar.xz",
                tmp_path / "node.tar.xz")
    out = _run(go())
    assert out.read_bytes() == blob


# --------------------------------------------------------------- 9a 状态隔离

TRUNCATED = '{"items": {"a": 1}, "subs'


def _assert_quarantined(path):
    assert not path.exists()
    found = list(path.parent.glob(path.name + ".corrupt-*"))
    assert len(found) == 1
    assert found[0].read_text() == TRUNCATED
    alerts = statejson.corrupt_alerts([path.parent])
    assert any(a["file"] == path.name for a in alerts)


def test_statejson_quarantine_and_backup_recovery(tmp_path):
    p = tmp_path / "follow.json"
    statejson.atomic_write_json(p, {"items": {"a": 1}}, backup=True)
    statejson.atomic_write_json(p, {"items": {"b": 2}}, backup=True)
    p.write_text(TRUNCATED)
    data = statejson.read_json(p, {}, backup_fallback=True, want_dict=True)
    assert data == {"items": {"a": 1}}  # 回退 .bak1
    _assert_quarantined(p)


def test_save_never_overwrites_unquarantined_corrupt(tmp_path):
    p = tmp_path / "subscriptions.json"
    p.write_text(TRUNCATED)
    # 未经 _load 直接保存空集：守卫先隔离损坏文件再写
    statejson.atomic_write_json(p, {"subscriptions": {}}, backup=True)
    assert json.loads(p.read_text()) == {"subscriptions": {}}
    found = list(tmp_path.glob("subscriptions.json.corrupt-*"))
    assert len(found) == 1 and found[0].read_text() == TRUNCATED


@pytest.mark.parametrize("mod_name,attr,loader", [
    ("subscriptions", "_STATE", lambda m: m._load()),
    ("skip_marks", "_STATE", lambda m: m._load()),
    ("sourcehealth", "_STATE_PATH", lambda m: m._load()),
    ("pan", "_STATE_PATH", lambda m: m._load()),
    ("panali", "_STATE_PATH", lambda m: m._load()),
    ("panuc", "_STATE_PATH", lambda m: m._load()),
    ("catvod", "_PRIVATE_CONF", lambda m: m._load_private()),
    ("guoapp", None, lambda m: m._read_catalog()),
    ("healthcheck", "_STATE_PATH", lambda m: m._load_history()),
    ("linepredict", "_STATE", lambda m: m.load_persisted()),
    ("adfilter", "_RULES_FILE", lambda m: m._load_rules()),
    ("drpy", "_SUB_REG", lambda m: m._read_remote_registry()),
    ("idj", "_REG", lambda m: m._read_registry()),
])
def test_each_loader_quarantines_truncated(
        tmp_path, monkeypatch, mod_name, attr, loader):
    import importlib
    mod = importlib.import_module(mod_name)
    if mod_name == "guoapp":
        monkeypatch.setattr(mod, "_STATE_DIR", str(tmp_path))
        p = tmp_path / "catalog.json"
    elif mod_name == "skip_marks":
        p = tmp_path / "skip_marks.json"
        monkeypatch.setattr(mod, "_STATE", p)
        monkeypatch.setitem(mod._CACHE, "key", None)
    else:
        p = tmp_path / "state.json"
        monkeypatch.setattr(mod, attr, p if attr != "_STATE_PATH"
                            and mod_name not in ("pan", "panali", "panuc",
                                                 "sourcehealth", "catvod",
                                                 "drpy", "idj")
                            else str(p))
    if mod_name == "idj":
        monkeypatch.setattr(mod, "_migrate_legacy", lambda: None)
    if mod_name == "adfilter":
        monkeypatch.setattr(mod, "_LOCAL_RULES_CACHE", None)
    p.write_text(TRUNCATED)
    loader(mod)  # 不抛、回默认值
    _assert_quarantined(p)


def test_follow_and_chartbind_quarantine(tmp_path, monkeypatch):
    import chartbind
    import follow
    p = tmp_path / "follow.json"
    p.write_text(TRUNCATED)
    fl = follow.FollowList(state_path=p)
    assert fl.list() == []
    _assert_quarantined(p)

    cp = tmp_path / "chart_bindings.json"
    cp.write_text(TRUNCATED)
    monkeypatch.setattr(chartbind, "STATE", cp)
    store = chartbind.ChartBindStore.__new__(chartbind.ChartBindStore)
    import threading
    store._lock = threading.RLock()
    store._data = {}
    store._bytes = 0
    store._dirty = False
    store._flusher = None
    store.load()
    _assert_quarantined(cp)


def test_charts_hot_zhibo_quarantine(tmp_path, monkeypatch):
    import charts
    import hot
    import zhibo
    for mod, cls_name in ((charts, "ChartCache"), (hot, "HotCache")):
        p = tmp_path / f"{mod.__name__}.json"
        p.write_text(TRUNCATED)
        monkeypatch.setattr(mod, "STATE", p)
        obj = getattr(mod, cls_name).__new__(getattr(mod, cls_name))
        import threading
        obj._lock = threading.RLock()
        if mod is charts:
            obj._meta = {}
            obj._charts = {}
            obj._index = {}
        else:
            obj._meta = {}
            obj._items = []
            obj._index = {}
        obj.load()
        _assert_quarantined(p)
    # zhibo subs（用户数据）
    monkeypatch.setattr(zhibo, "_subs_path",
                        lambda: tmp_path / "zhibo_subscriptions.json")
    monkeypatch.setattr(zhibo, "_load_meta_locked", lambda: None)
    monkeypatch.setattr(zhibo, "_rebuild_epg_locked", lambda: None)
    monkeypatch.setattr(zhibo, "_bump_data_version_locked", lambda: None)
    monkeypatch.setattr(zhibo, "_cleanup_legacy_cache", lambda: None)
    (tmp_path / "zhibo_subscriptions.json").write_text(TRUNCATED)
    old_loaded = zhibo._cache["loaded"]
    zhibo._cache["loaded"] = False
    try:
        zhibo._load_disk_locked()
    finally:
        zhibo._cache["loaded"] = old_loaded
    _assert_quarantined(tmp_path / "zhibo_subscriptions.json")


# --------------------------------------------------------------- 9b 日志封顶

def test_rotate_log_file_size_and_keep(tmp_path):
    p = tmp_path / "uvicorn.log"
    p.write_bytes(b"x" * 2048)
    assert fnlog.rotate_log_file(p, max_bytes=1024, keep=2)
    assert not p.exists()
    assert (tmp_path / "uvicorn.log.1").exists()
    # 轮转多次总量封顶 keep 份
    for _ in range(4):
        p.write_bytes(b"y" * 2048)
        fnlog.rotate_log_file(p, max_bytes=1024, keep=2)
    assert (tmp_path / "uvicorn.log.2").exists()
    assert not (tmp_path / "uvicorn.log.3").exists()
    # 小文件不轮转
    p.write_bytes(b"small")
    assert not fnlog.rotate_log_file(p, max_bytes=1024, keep=2)


def test_size_time_handler_rollover_and_write_full_degrade(tmp_path):
    log_file = tmp_path / "fnstream.log"
    handler = fnlog.SizeTimeRotatingHandler(
        log_file, when="midnight", backupCount=2, encoding="utf-8",
        max_bytes=1024)
    handler.setFormatter(fnlog.ScrubFormatter("%(message)s"))
    logger = logging.getLogger("test.batchd.rotate")
    logger.handlers = [handler]
    logger.setLevel(logging.INFO)
    logger.propagate = False
    for i in range(50):
        logger.info("line %d %s", i, "x" * 100)
    handler.close()
    total = sum(f.stat().st_size for f in tmp_path.glob("fnstream.log*"))
    assert total <= 1024 * 4  # 当前+2 备份，单行溢出有界
    # 写满降级：handleError 不抛
    handler.handleError(logging.LogRecord(
        "x", logging.INFO, __file__, 1, "m", (), None))


# --------------------------------------------------------------- 9c 脱敏

def test_scrub_forms():
    text = (
        'GET https://user:p4ssw0rd@example.com/a?token=abc '
        '{"key": "sekret1", "token": "sekret2", "api_key":"sekret3"} '
        "Bearer abc.def-123456 Authorization: Basic dXNlcjpwYXNz "
        "token=sekret4 password=hunter2")
    out = fnlog._scrub_text(text)
    for secret in ("p4ssw0rd", "sekret1", "sekret2", "sekret3",
                   "abc.def-123456", "dXNlcjpwYXNz", "sekret4", "hunter2"):
        assert secret not in out, secret
    assert "example.com/a" in out


def test_formatter_scrubs_traceback_to_file(tmp_path):
    log_file = tmp_path / "app.log"
    handler = logging.FileHandler(log_file, encoding="utf-8")
    handler.setFormatter(fnlog.ScrubFormatter("%(levelname)s %(message)s"))
    logger = logging.getLogger("test.batchd.scrub")
    logger.handlers = [handler]
    logger.setLevel(logging.INFO)
    logger.propagate = False
    try:
        raise RuntimeError(
            'fetch https://u:p4ss@host.example/x {"key": "topsecret"} '
            "Bearer tok-abcdef123456 failed")
    except RuntimeError:
        logger.exception("boom")
    handler.close()
    content = log_file.read_text()
    assert "p4ss" not in content
    assert "topsecret" not in content
    assert "tok-abcdef123456" not in content
    assert "Traceback" in content  # 堆栈保留，只掩码凭据
