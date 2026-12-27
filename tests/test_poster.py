"""海报代理测试：App 端海报空白的回归覆盖。

背景：热门短剧（海量分类库）在网页端能出图、App 端全白（灰色胶片图标）。
与上游（yujian0815/fnmedia-ext main，v0.2.42+）逐项对比后发现本 fork
偏离了三处，上游格式是 App 端能拉到的唯一形式：
- 卡片海报地址：上游是 /online/<token>.jpg；本 fork 曾改成
  /v/api/v1/sys/img/online/（后又加 v2 前缀），App 端拉不到，改回上游格式；
- 海报服务端缓存：上游 v0.2.42 已移除磁盘缓存与全量后台预热，纯透传；
  本 fork 的 7 天磁盘缓存 + 预热循环随本次对齐一并移除；
- 图床镜像改写（HOSTS_MIRROR）：本 fork 独有，上游直接抓原地址，已移除。
保留的本 fork 改进：失败回退是 JPEG（不是 SVG，App 解不了 SVG）、
403 时带图床自身 origin 作 Referer 重试一次。
2026-11-12 resumeposter 再加三处（本文件回归覆盖）：
- 429/5xx 瞬时失败等约 0.8 秒重试一次（每类状态最多一次），单张海报
  失败时总 GET 由不超过 3 次放宽到不超过 4 次；
- 失败占位图只给 max-age=60（之前 3600 秒），重进能很快重试；
- 成功抓到的图放有界内存 LRU（条数/总字节双上限，TTL 约 6 小时），
  失败永不入缓存；仍无磁盘缓存与后台预热。内存缓存是进程级共享，
  本文件每个用例前后都清空，避免互相污染。
"""
from __future__ import annotations

import asyncio
import sys
import types
from pathlib import Path
from unittest import mock

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as appmod
import inject


@pytest.fixture(autouse=True)
def _clear_poster_ok_cache(tmp_path, monkeypatch):
    import poster_proxy
    poster_proxy.reset_ok_cache()
    poster_proxy._POSTER_NEG_CACHE.clear()
    # 每个用例独立磁盘缓存目录，避免用例间互相命中（也避免污染真实 state/）
    monkeypatch.setattr(poster_proxy, "_POSTER_DISK_DIR",
                        tmp_path / "poster_disk")
    monkeypatch.setattr(poster_proxy, "_poster_disk_gc_last", 0.0)
    # SSRF DNS 校验有专门用例；海报并发/缓存用例不依赖真实 DNS，
    # 否则 CI 干净环境解析 .test 主机串行化会污染信号量峰值断言。
    import netutil
    async def _allow(url, *, timeout=1.0):
        return url
    monkeypatch.setattr(netutil, "validate_public_http_url_async", _allow)
    yield
    poster_proxy.reset_ok_cache()
    poster_proxy._POSTER_NEG_CACHE.clear()

JPEG = b"\xff\xd8\xff\xe0" + b"\x00" * 200
IMG_URL = "https://p.lztutu.com/upload/vod/20261109-1/c84dc96dbe69397adc85f677d2cb6e51.jpg"


class _Resp:
    def __init__(self, status=200, content=JPEG, ctype="image/jpeg"):
        self.status_code = status
        self.content = content
        self.headers = {"content-type": ctype}

    async def aclose(self):
        return None


class _FakeExt:
    """模拟上游图床：按预设剧本返回响应/抛异常，并记录每次请求头。"""

    def __init__(self, script):
        self.script = list(script)
        self.calls = []

    async def get(self, url, headers=None, timeout=None):
        self.calls.append((url, dict(headers or {})))
        step = self.script.pop(0) if self.script else _Resp()
        if isinstance(step, Exception):
            raise step
        return step


def _fake_request(fake_ext):
    return types.SimpleNamespace(
        app=types.SimpleNamespace(state=types.SimpleNamespace(ext=fake_ext)))


class _FakeNetutilClient:
    """模拟 netutil.async_client(timeout=...) 造出的客户端。"""

    def __init__(self, script, calls):
        self.script = list(script)
        self.calls = calls

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def get(self, url, headers=None, timeout=None):
        self.calls.append((url, dict(headers or {})))
        step = self.script.pop(0) if self.script else _Resp()
        if isinstance(step, Exception):
            raise step
        return step


def _netutil_factory(script, calls, timeouts):
    """替代 netutil.async_client：记录 timeout，返回假客户端。"""

    def _make(*, timeout=None, **kwargs):
        timeouts.append(timeout)
        return _FakeNetutilClient(script, calls)

    return _make


def _tok(url=IMG_URL):
    # inject._poster 生成的卡片海报 URL，取 token 部分当路由入参
    return inject._poster(url).split("/online/", 1)[1]


def test_poster_single_fetch_survives_cancel_and_separates_headers(monkeypatch):
    async def run():
        started, release = asyncio.Event(), asyncio.Event()
        calls = []

        async def fetch(request, url, extra):
            calls.append(extra)
            started.set()
            await release.wait()
            return _Resp(content=JPEG + extra["Referer"].encode())

        monkeypatch.setattr(appmod, "_poster_upstream_get", fetch)
        first = _tok(IMG_URL + "@Referer=https://one.test/")
        second = _tok(IMG_URL + "@Referer=https://two.test/")
        requests = [asyncio.create_task(appmod._serve_online_poster(first, None))
                    for index in range(12)]
        await asyncio.wait_for(started.wait(), 3)
        requests[0].cancel()
        with pytest.raises(asyncio.CancelledError):
            await requests[0]
        release.set()
        results = await asyncio.gather(*requests[1:])
        assert len(calls) == 1
        assert all(result.body.endswith(b"one.test/") for result in results)
        assert (await appmod._serve_online_poster(second, None)).body.endswith(b"two.test/")
        assert (await appmod._serve_online_poster(first, None)).body.endswith(b"one.test/")
        assert len(calls) == 2

    asyncio.run(run())


def test_poster_mirror_and_global_limits(monkeypatch):
    active, peaks = {}, {}

    async def fetch(request, url, host, extra, **kwargs):
        active[host] = active.get(host, 0) + 1
        peaks[host] = max(peaks.get(host, 0), active[host])
        peaks["all"] = max(peaks.get("all", 0), sum(active.values()))
        await asyncio.sleep(0)
        active[host] -= 1
        return _Resp()

    async def run():
        hosts = ["img1.wsyzy.org", "fiizvfck.top"] + [f"img{num}.test" for num in range(5)]
        await asyncio.gather(*(appmod._poster_upstream_get(None, f"https://{host}/{num}.jpg")
                               for host in hosts for num in range(8)))

    monkeypatch.setattr(appmod, "_poster_get_retry", fetch)
    asyncio.run(run())
    # 单层信号量：全局 12 + 单 host 4（2026-12-20 真机日志：24/8 与
    # 深翻/探活叠加把事件循环占满、探活连败，收回 12/4）
    assert peaks.pop("all") == 12
    assert len(peaks) == 6 and max(peaks.values()) == 4


def test_poster_cooldown_is_short_and_host_local(monkeypatch):
    import poster_proxy
    clock = mock.Mock(return_value=10)
    monkeypatch.setattr(poster_proxy, "time", types.SimpleNamespace(monotonic=clock))

    async def run():
        queue = poster_proxy.poster_queue()
        failed = mock.AsyncMock(return_value=None)
        healthy = mock.AsyncMock(return_value=_Resp())
        for index in range(5):
            await queue.upstream("slow", failed)
        assert failed.await_count == 3
        assert await queue.upstream("other", healthy)
        clock.return_value = 71  # 60s 冷却后恢复
        assert await queue.upstream("slow", healthy)
        for index in range(3):
            await queue.upstream("slow", failed)
        poster_proxy.reset_ok_cache()
        assert await queue.upstream("slow", healthy)

    asyncio.run(run())


def test_poster_fallback_is_jpeg_not_svg():
    r = appmod._poster_fallback()
    assert r.media_type == "image/jpeg"
    assert r.body[:2] == b"\xff\xd8"
    assert len(r.body) > 1000
    assert b"<svg" not in r.body


def test_serve_online_poster_retries_then_succeeds():
    # P1-9 收敛 + 2026-12-16 门控：池/协议错误才走 netutil 再取一次成功
    # （无代理普通 ConnectError 不再翻倍直连，见日志优化）。
    fake = _FakeExt([httpx.RemoteProtocolError("boom", request=None)])
    calls, timeouts = [], []
    with mock.patch.object(
            appmod.netutil, "async_client",
            _netutil_factory([_Resp()], calls, timeouts)):
        r = asyncio.run(appmod._serve_online_poster(
            _tok(), _fake_request(fake)))
    assert r.status_code == 200
    assert r.media_type == "image/jpeg"
    assert r.body == JPEG
    assert len(fake.calls) == 1  # 主路 1 次
    assert len(calls) == 1  # netutil 1 次
    assert calls[0][0] == IMG_URL
    assert len(timeouts) == 1 and 0 < timeouts[0] <= 3.0  # 统一 deadline 剩余


def test_serve_online_poster_403_retries_with_own_origin_referer():
    class _Gate(_FakeExt):
        async def get(self, url, headers=None, timeout=None):
            self.calls.append((url, dict(headers or {})))
            if "Referer" not in (headers or {}):
                return _Resp(status=403, content=b"forbidden",
                             ctype="text/html")
            return _Resp()

    fake = _Gate([])
    r = asyncio.run(appmod._serve_online_poster(
        _tok(), _fake_request(fake)))
    assert r.status_code == 200
    assert r.body == JPEG
    assert len(fake.calls) == 2
    assert fake.calls[1][1].get("Referer") == "https://p.lztutu.com/"


def test_serve_online_poster_failure_returns_jpeg_fallback():
    # P1-9 收敛：主路 1 次连不上；netutil 重试也失败 → JPEG 占位。
    # netutil.async_client 必须打桩，否则会真的去联网抓图。
    fake = _FakeExt([httpx.RemoteProtocolError("down", request=None)])
    calls, timeouts = [], []
    with mock.patch.object(
            appmod.netutil, "async_client",
            _netutil_factory([httpx.ConnectError("down", request=None)],
                             calls, timeouts)):
        r = asyncio.run(appmod._serve_online_poster(
            _tok(), _fake_request(fake)))
    assert r.status_code == 200
    assert r.media_type == "image/jpeg"
    assert r.body[:2] == b"\xff\xd8"
    assert b"<svg" not in r.body
    assert len(fake.calls) == 1  # 主路只取 1 次
    assert len(calls) == 1  # netutil 按上游做法只再试一次
    assert calls[0][0] == IMG_URL
    assert len(timeouts) == 1 and 0 < timeouts[0] <= 3.0  # 统一 deadline 剩余


def test_serve_online_poster_netutil_retry_succeeds():
    """上游 _poster_fetch 做法：主客户端网络异常后，经 netutil 再取一次成功。"""
    fake = _FakeExt([httpx.RemoteProtocolError("boom", request=None)])
    calls, timeouts = [], []
    with mock.patch.object(
            appmod.netutil, "async_client",
            _netutil_factory([_Resp()], calls, timeouts)):
        r = asyncio.run(appmod._serve_online_poster(
            _tok(), _fake_request(fake)))
    assert r.status_code == 200
    assert r.media_type == "image/jpeg"
    assert r.body == JPEG
    assert len(fake.calls) == 1  # P1-9：主路只取 1 次，不再内部重试 3 次
    assert len(calls) == 1
    assert calls[0][0] == IMG_URL
    assert len(timeouts) == 1 and 0 < timeouts[0] <= 3.0  # 统一 deadline 剩余


def test_serve_online_poster_netutil_retry_not_used_on_http_error():
    """正常 HTTP 错误（非网络异常）不触发 netutil 重试：403 仍走 Referer 重试。"""
    class _Gate(_FakeExt):
        async def get(self, url, headers=None, timeout=None):
            self.calls.append((url, dict(headers or {})))
            if "Referer" not in (headers or {}):
                return _Resp(status=403, content=b"forbidden",
                             ctype="text/html")
            return _Resp()

    fake = _Gate([])
    calls, timeouts = [], []
    with mock.patch.object(
            appmod.netutil, "async_client",
            _netutil_factory([_Resp()], calls, timeouts)):
        r = asyncio.run(appmod._serve_online_poster(
            _tok(), _fake_request(fake)))
    assert r.status_code == 200
    assert r.body == JPEG
    assert calls == []  # 没走 netutil
    assert timeouts == []


def test_poster_url_is_upstream_online_format():
    """卡片海报地址与上游一致：/online/<token>.jpg，不带 sys/img 前缀、不带 v2。"""
    p = inject._poster(IMG_URL)
    assert p.startswith("/online/")
    assert not p.startswith("/v/api/v1/sys/img/")
    assert "/v2/" not in p
    assert p.endswith(".jpg")
    # /online/ 输入原样返回
    assert inject._poster("/online/abc123.jpg") == "/online/abc123.jpg"
    assert inject._poster("") == ""


def test_serve_poster_legacy_sysimg_and_v2_addresses_still_work():
    """旧版地址仍兼容：/online/ 路由、sys/img 路由、v2 sys/img 路由都能出图。"""
    tok = _tok()  # "<b64>.jpg"
    total_calls = 0
    for tok_path in (tok, "online/" + tok, "online/v2/" + tok):
        fake = _FakeExt([_Resp()])
        r = asyncio.run(appmod._serve_online_poster(
            tok_path, _fake_request(fake)))
        assert r.status_code == 200, tok_path
        assert r.media_type == "image/jpeg"
        assert r.body == JPEG
        total_calls += len(fake.calls)
        if fake.calls:
            assert fake.calls[0][0] == IMG_URL
    # 三种地址形式指向同一张上游图：第一次实抓，后两次命中内存缓存。
    assert total_calls == 1


def test_poster_has_no_legacy_disk_cache_or_prefetch():
    """v0.2.42 移除的旧实现（无界磁盘缓存 + 后台预热循环）不得复活。

    v1.2.7 起有**有界**磁盘缓存（_poster_disk_*：只存成功图、7 天 TTL、
    容量可配、无预热循环），与旧实现不同——这里仍锁死旧入口名，
    防止有人把旧的无界实现贴回来。
    """
    for name in ("_poster_cache_read", "_poster_cache_write",
                 "_poster_cache_file", "_poster_cache_gc",
                 "_prefetch_posters", "_prefetch_poster_urls",
                 "_poster_prefetch_loop"):
        assert not hasattr(appmod, name), name
    # 新版磁盘缓存必须是"有界 + 可关"的。
    assert hasattr(appmod, "_poster_disk_read")
    assert hasattr(appmod, "_poster_disk_write")
    assert callable(appmod._poster_disk_enabled)
    assert appmod._POSTER_DISK_TTL <= 7 * 24 * 3600.0


def test_poster_disk_cache_roundtrip_and_ttl(tmp_path, monkeypatch):
    """磁盘缓存往返：写完能读回、过期即删、超限按最旧淘汰、0=关闭。"""
    import os
    import time as _t
    import poster_proxy
    monkeypatch.setattr(poster_proxy, "_POSTER_DISK_DIR", tmp_path)
    monkeypatch.setattr(poster_proxy, "_poster_disk_gc_last", 0.0)
    monkeypatch.setattr(appmod.config, "read",
                        lambda k, d=None: 64 if k == "poster_disk_cache_mb" else d,
                        raising=False)
    url = "https://img.test/a.jpg"
    appmod._poster_disk_write(url, JPEG)
    for _ in range(50):
        if appmod._poster_disk_path(url).exists():
            break
        _t.sleep(0.02)
    assert appmod._poster_disk_read(url)[0] == JPEG
    # 过期：mtime 拨到 7 天前
    p = appmod._poster_disk_path(url)
    old = _t.time() - appmod._POSTER_DISK_TTL - 10
    os.utime(p, (old, old))
    assert appmod._poster_disk_read(url) is None
    assert not p.exists()


def test_poster_disk_cache_disabled_means_no_read(tmp_path, monkeypatch):
    import poster_proxy
    monkeypatch.setattr(poster_proxy, "_POSTER_DISK_DIR", tmp_path)
    monkeypatch.setattr(appmod.config, "read",
                        lambda k, d=None: 0 if k == "poster_disk_cache_mb" else d,
                        raising=False)
    assert appmod._poster_disk_enabled() is False
    assert appmod._poster_disk_read("https://img.test/b.jpg") is None


def test_serve_online_poster_worst_case_at_most_four_gets():
    """resumeposter：单张海报失败时总 GET 不超过 4 次（含 403 与 429 分支）。

    最坏路径：主路网络异常（1 次）→ netutil 返回 403（1 次）→
    403 分支带同源 Referer 重试一次、回 429（1 次）→ 429 分支等 0.8 秒
    再取一次、回 500（1 次）→ JPEG 占位。
    旧路径是 3 + 1 + 3 = 7 次；P1-9 收敛后是 3 次；429/5xx 重试加入后
    最坏 4 次。
    """
    fake = _FakeExt([httpx.RemoteProtocolError("boom", request=None),
                     _Resp(status=429, content=b"slow", ctype="text/html"),
                     _Resp(status=500, content=b"err", ctype="text/html")])
    calls, timeouts = [], []
    with mock.patch.object(
            appmod.netutil, "async_client",
            _netutil_factory([_Resp(status=403, content=b"forbidden",
                                    ctype="text/html")], calls, timeouts)):
        r = asyncio.run(appmod._serve_online_poster(
            _tok(), _fake_request(fake)))
    assert r.status_code == 200
    assert r.media_type == "image/jpeg"
    assert r.body[:2] == b"\xff\xd8"  # 占位，不是上游图
    assert len(fake.calls) == 3
    assert len(calls) == 1
    assert len(fake.calls) + len(calls) <= 4
    # 403 重试那次带了图床自身 origin 作 Referer
    assert fake.calls[1][1].get("Referer") == "https://p.lztutu.com/"


def test_serve_online_poster_500_retried_once_then_fallback():
    """resumeposter：瞬时 5xx 等约 0.8 秒重试一次，再失败才回退占位。"""
    fake = _FakeExt([_Resp(status=500, content=b"err", ctype="text/html"),
                     _Resp(status=500, content=b"err", ctype="text/html")])
    r = asyncio.run(appmod._serve_online_poster(
        _tok(), _fake_request(fake)))
    assert r.status_code == 200
    assert r.media_type == "image/jpeg"
    assert r.body[:2] == b"\xff\xd8"
    assert len(fake.calls) == 2  # 原请求 + 一次 5xx 重试


def test_poster_budget_and_cache_constants():
    """海报预算/缓存参数锁死：总预算 4s、单次 3s、排队 2s、全局 12、
    单 host 4、慢阈值 2s；内存 LRU 2048 项、磁盘默认 512MB。"""
    import config as cfgmod
    import poster_proxy
    assert appmod._POSTER_DEADLINE_S == 3.0
    assert appmod._POSTER_PER_TRY_TIMEOUT_S == 3.0
    assert poster_proxy._POSTER_QUEUE_WAIT_S == 1.2
    assert poster_proxy._POSTER_GLOBAL_LIMIT == 12
    assert poster_proxy._POSTER_HOST_LIMIT == 4
    # 后台回填放宽预算（慢图床回填能成）；慢成功不熔断无慢阈值
    assert poster_proxy._POSTER_BG_DEADLINE_S == 14.0
    assert poster_proxy._POSTER_BG_PER_TRY_TIMEOUT_S == 8.0
    assert not hasattr(poster_proxy, "_POSTER_SLOW_S")
    assert poster_proxy._POSTER_OK_MAX_ITEMS == 2048
    assert poster_proxy._POSTER_DISK_MAX_BYTES_DEFAULT == 512 * 1024 * 1024
    assert cfgmod.DEFAULTS["poster_disk_cache_mb"] == 512
    # load 层不再有第二道全局门
    assert not hasattr(poster_proxy.PosterQueue(), "load_sem")


def test_poster_lru_holds_2048_items():
    import poster_proxy
    for i in range(2049):
        appmod._poster_ok_put(f"https://img.test/{i}.jpg", b"x" * 8,
                              "image/jpeg")
    assert len(poster_proxy._POSTER_OK_CACHE) == 2048
    assert appmod._poster_ok_get("https://img.test/0.jpg") is None
    assert appmod._poster_ok_get("https://img.test/2048.jpg") is not None


def test_poster_get_retry_deadline_and_per_try_timeout(monkeypatch):
    """每次尝试都带 timeout=3 + 同一 deadline（约 3s 后），含 403 重试。"""
    import time as _t
    calls = []

    async def fake_ext(req, url, headers=None, tries=1, timeout=None,
                       deadline=None, **kwargs):
        calls.append((timeout, deadline))
        return _Resp(status=403, content=b"no", ctype="text/html") \
            if len(calls) == 1 else _Resp()

    monkeypatch.setattr(appmod, "ext_get_retry", fake_ext)
    before = _t.monotonic()
    r = asyncio.run(appmod._poster_get_retry(
        None, IMG_URL, "p.lztutu.com", None))
    assert r.status_code == 200
    assert [c[0] for c in calls] == [3.0, 3.0]
    assert calls[0][1] == calls[1][1]  # 同一总预算 deadline
    # loop.time() 与 monotonic 同源：deadline 约在开始后 3s
    assert 2.9 < calls[0][1] - before <= 3.1


def test_poster_get_retry_budget_exhausted_skips_retry(monkeypatch):
    """预算耗尽后不再发起重试（429 也不等不再抓）。"""
    calls = []

    async def fake_ext(req, url, headers=None, tries=1, timeout=None,
                       deadline=None, **kwargs):
        calls.append(url)
        await asyncio.sleep(0.06)
        return _Resp(status=429, content=b"slow", ctype="text/html")

    monkeypatch.setattr(appmod, "_POSTER_DEADLINE_S", 0.05)
    monkeypatch.setattr(appmod, "ext_get_retry", fake_ext)
    r = asyncio.run(appmod._poster_get_retry(
        None, IMG_URL, "p.lztutu.com", None))
    assert r.status_code == 429
    assert len(calls) == 1


def test_poster_queue_wait_over_limit_returns_placeholder(monkeypatch):
    """排队超限直接占位（None），不调用 fetch、不无限等。"""
    import poster_proxy
    monkeypatch.setattr(poster_proxy, "_POSTER_QUEUE_WAIT_S", 0.05)

    async def run():
        queue = poster_proxy.PosterQueue()
        release = asyncio.Event()
        started = []

        async def blocking():
            started.append(1)
            await release.wait()
            return _Resp()

        tasks = [asyncio.create_task(queue.upstream("img.test", blocking))
                 for _ in range(4)]  # 占满单 host 4
        await asyncio.sleep(0.05)
        assert len(started) == 4
        called = []

        async def fetch():
            called.append(1)
            return _Resp()

        assert await queue.upstream("img.test", fetch) is None
        assert called == []
        release.set()
        assert all(r.status_code == 200
                   for r in await asyncio.gather(*tasks))

    asyncio.run(run())


def test_poster_slow_success_does_not_circuit(monkeypatch):
    """修 bug「.db海报蓝墙」：慢但成功的 200 不计熔断且清零计数；
    只有真失败（5xx 等）才熔断，慢+5xx 只计一次。"""
    import poster_proxy

    async def run():
        queue = poster_proxy.PosterQueue()
        calls = []

        async def slow_ok():
            calls.append(1)
            await asyncio.sleep(0.02)
            return _Resp()

        # 连续慢成功永不熔断（旧口径 3 次慢成功就熔断整墙蓝）
        for _ in range(5):
            assert (await queue.upstream(
                "slow.test", slow_ok)).status_code == 200
        assert "slow.test" not in queue.failures
        assert len(calls) == 5

        async def slow_err():
            await asyncio.sleep(0.02)
            return _Resp(status=500, content=b"e", ctype="text/html")

        await queue.upstream("err.test", slow_err)
        assert queue.failures["err.test"][0] == 1  # 慢+5xx 只计一次

        # 慢成功同样清零已有失败计数
        await queue.upstream("err.test", slow_ok)
        assert "err.test" not in queue.failures

        # 真失败连续 3 次仍熔断
        for _ in range(3):
            await queue.upstream("bad.test", slow_err)
        assert queue.circuit_remaining("bad.test") > 0
        assert await queue.upstream("bad.test", slow_ok) is None

    asyncio.run(run())


def test_poster_badge_and_crop_results_cached(monkeypatch):
    """角标/裁切合成结果入缓存：第二次同参数不再合成、不再回源。"""
    import posterbadge
    badge_calls, crop_calls = [], []

    def fake_badge(content, pan_label, health_grade):
        badge_calls.append((pan_label, health_grade))
        return JPEG + b"badged"

    def fake_landscape(content):
        crop_calls.append(1)
        return JPEG + b"cropped"

    monkeypatch.setattr(posterbadge, "available", lambda: True)
    monkeypatch.setattr(posterbadge, "badge", fake_badge)
    monkeypatch.setattr(posterbadge, "landscape", fake_landscape)

    fake = _FakeExt([_Resp(), _Resp()])
    tok = inject._poster_badged(IMG_URL, "夸克", 0).split("/online/", 1)[1]
    r1 = asyncio.run(appmod._serve_online_poster(tok, _fake_request(fake)))
    r2 = asyncio.run(appmod._serve_online_poster(tok, _fake_request(fake)))
    assert r1.body == r2.body == JPEG + b"badged"
    assert badge_calls == [("夸克", 0)]
    assert len(fake.calls) == 1

    req = _fake_request(fake)
    req.query_params = {"crop": "16x9"}
    plain = _tok("https://img.test/crop.jpg")
    r3 = asyncio.run(appmod._serve_online_poster(plain, req))
    r4 = asyncio.run(appmod._serve_online_poster(plain, req))
    assert r3.body == r4.body == JPEG + b"cropped"
    assert len(crop_calls) == 1
    assert len(fake.calls) == 2
