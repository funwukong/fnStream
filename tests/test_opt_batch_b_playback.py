"""批B（优化 3-5 播放）回归：

3a _find_playable 全局 deadline + 批内 first-success-wins + grace
   优先序 + 取消不污染（tee/健康度）；
3b 竞速探活 raw 清单复用 + seg-ok 登记，复用失败回退重抓，
   改写/去广告/AES 路径与重抓逐字节等价；
4a 分片首字节截止 + 无进展 abort + 慢样本，慢源正常路径不变；
4b 慢判定 dt/EXTINF 比值 + 绝对下限边界；
5a 大清单纯变换 to_thread、单趟 rewrite 与旧两趟逐字节等价、
   相对 URL 快路径与 urljoin 等价、host 级 SSRF 缓存、
   _skip_seconds 不深拷贝；
5b fnusers 账号识别 loop 侧快路径（命中不跳线程、顺序语义、
   负缓存 TTL）。
"""
from __future__ import annotations

import asyncio
import re
import sys
import threading
import time
import urllib.parse
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import adfilter  # noqa: E402
import app as appmod  # noqa: E402
import app_middleware  # noqa: E402
import fnusers  # noqa: E402
import linepredict  # noqa: E402
import netutil  # noqa: E402
import play_proxy  # noqa: E402
import playlist_build  # noqa: E402
import probe as probemod  # noqa: E402
import quality  # noqa: E402
import seg_serve  # noqa: E402
import segprefetch  # noqa: E402
import sourcehealth  # noqa: E402
from seg_support import _SEG_DUR  # noqa: E402


def _cand(line, url="https://x.test/v.m3u8"):
    return {"line": line, "online_guid": "og-b", "index": 0,
            "title": "片", "url": url, "m3u8": True, "headers": {}}


def _req():
    return SimpleNamespace(state=SimpleNamespace(_play_mg="mg-b"),
                           query_params={})


# ---------------- 3a _find_playable ----------------

def _find_env(monkeypatch, cands, behaviors):
    """behaviors: line -> (delay, ok)。记录启动/取消。"""
    started, cancelled = [], []

    async def fake_probe(cand, request):
        started.append(cand["line"])
        delay, ok = behaviors[cand["line"]]
        try:
            await asyncio.sleep(delay)
        except asyncio.CancelledError:
            cancelled.append(cand["line"])
            raise
        return ok

    monkeypatch.setattr(probemod, "_ordered_candidates",
                        lambda picked: list(cands))
    monkeypatch.setattr(appmod, "_line_is_bad", lambda c: False)
    monkeypatch.setattr(probemod, "_probe_target", fake_probe)
    return started, cancelled


def test_find_playable_first_success_cancels_losers(monkeypatch):
    cands = [_cand("slow::A"), _cand("fast::A"), _cand("hang::A")]
    started, cancelled = _find_env(monkeypatch, cands, {
        "slow::A": (0.5, True), "fast::A": (0.01, True),
        "hang::A": (5.0, True)})
    monkeypatch.setattr(probemod, "_FIND_PLAYABLE_GRACE_S", 0.0)
    t0 = time.monotonic()
    winner = asyncio.run(probemod._find_playable(cands[0], _req()))
    elapsed = time.monotonic() - t0
    assert winner["line"] == "fast::A"
    assert elapsed < 0.3  # 不等同批最慢者（旧 gather 要 0.5s+）
    assert set(cancelled) == {"slow::A", "hang::A"}


def test_find_playable_grace_keeps_priority(monkeypatch):
    # 低序先成功、高序在 grace 内成功：仍选高序（优先级语义不变）
    cands = [_cand("high::A"), _cand("low::A")]
    _find_env(monkeypatch, cands, {
        "high::A": (0.08, True), "low::A": (0.01, True)})
    monkeypatch.setattr(probemod, "_FIND_PLAYABLE_GRACE_S", 0.3)
    winner = asyncio.run(probemod._find_playable(cands[0], _req()))
    assert winner["line"] == "high::A"


def test_find_playable_grace_expiry_takes_first(monkeypatch):
    # 高序慢成功超出 grace：不等，取先成功者（尾延迟优先）
    cands = [_cand("high::A"), _cand("low::A")]
    _, cancelled = _find_env(monkeypatch, cands, {
        "high::A": (0.5, True), "low::A": (0.01, True)})
    monkeypatch.setattr(probemod, "_FIND_PLAYABLE_GRACE_S", 0.05)
    t0 = time.monotonic()
    winner = asyncio.run(probemod._find_playable(cands[0], _req()))
    assert winner["line"] == "low::A"
    assert time.monotonic() - t0 < 0.3
    assert cancelled == ["high::A"]


def test_find_playable_global_deadline_truncates(monkeypatch):
    cands = [_cand(f"c{i}::A") for i in range(6)]
    started, cancelled = _find_env(
        monkeypatch, cands, {c["line"]: (5.0, True) for c in cands})
    monkeypatch.setattr(probemod, "_FIND_PLAYABLE_DEADLINE_S", 0.15)
    t0 = time.monotonic()
    winner = asyncio.run(probemod._find_playable(cands[0], _req()))
    elapsed = time.monotonic() - t0
    assert winner is None
    assert elapsed < 1.0
    assert len(started) == 3  # deadline 后不再启动第二批
    assert len(cancelled) == 3


def test_find_playable_per_probe_cap_and_no_health_record(monkeypatch):
    # 单探超时包裹：超时按瞬时失败，不记健康度
    async def hang(cand, request, build_hls=False):
        cand["_probe_outcome"] = "transient"
        await asyncio.sleep(5)
        return 0.1

    monkeypatch.setattr(probemod, "_probe_latency", hang)
    cand = _cand("captest::A")
    t0 = time.monotonic()
    ok = asyncio.run(probemod._probe_target_capped(cand, _req(), 0.05))
    assert ok is False
    assert time.monotonic() - t0 < 0.5
    assert cand["_probe_outcome"] == "transient"
    assert sourcehealth.stats("captest") == {}


def test_find_playable_cancel_discards_loser_tee(monkeypatch):
    # 落选者已建 tee 整片下载：取消时摘注册表+释放预取登记，
    # 不把落选分片写进缓存；批前已存在的 tee 不动。
    loser = _cand("loser::A")
    winner_c = _cand("winner::A")
    tee_url = "https://x.test/loser-seg.ts"
    pre_url = "https://x.test/pre-seg.ts"
    pre_tee = probemod._SegTee("mg-b", pre_url, 200, {}, 100, None,
                               loser, 4.0)
    probemod._SEG_TEE[("mg-b", pre_url)] = pre_tee
    segprefetch.try_begin("mg-b", tee_url)

    async def fake_probe(cand, request):
        if cand["line"] == "loser::A":
            tee = probemod._SegTee("mg-b", tee_url, 200, {}, 100,
                                   None, cand, 4.0)
            tee.task = asyncio.create_task(asyncio.sleep(5))
            probemod._SEG_TEE[("mg-b", tee_url)] = tee
            await asyncio.sleep(5)
            return True
        await asyncio.sleep(0.01)
        return True

    monkeypatch.setattr(probemod, "_ordered_candidates",
                        lambda picked: [loser, winner_c])
    monkeypatch.setattr(appmod, "_line_is_bad", lambda c: False)
    monkeypatch.setattr(probemod, "_probe_target", fake_probe)
    monkeypatch.setattr(probemod, "_FIND_PLAYABLE_GRACE_S", 0.0)
    try:
        winner = asyncio.run(probemod._find_playable(loser, _req()))
        assert winner["line"] == "winner::A"
        assert ("mg-b", tee_url) not in probemod._SEG_TEE
        assert not segprefetch.is_inflight("mg-b", tee_url)
        assert segprefetch.peek("mg-b", tee_url) is None
        assert ("mg-b", pre_url) in probemod._SEG_TEE  # 批前 tee 不动
    finally:
        probemod._SEG_TEE.pop(("mg-b", pre_url), None)
        probemod._SEG_TEE.pop(("mg-b", tee_url), None)
        segprefetch.end("mg-b", tee_url)


# ---------------- 3b 竞速结果复用 ----------------

MEDIA = ("#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:4\n"
         "#EXT-X-MEDIA-SEQUENCE:7\n"
         "#EXTINF:4.0,\nseg0.ts\n#EXTINF:4.0,\nseg1.ts\n"
         "#EXT-X-ENDLIST\n")


class _FakeResp:
    def __init__(self, status=200, body=b"\x47\x40\x11\x10" + b"x" * 100):
        self.status_code = status
        self.headers = {"content-type": "video/mp2t"}
        self._body = body

    async def aread(self):
        return self._body

    async def aiter_bytes(self, chunk_size=65536):
        yield self._body

    extensions = {}

    async def aclose(self):
        pass


class _FakeClient:
    def __init__(self, resp):
        self.resp = resp

    def build_request(self, method, url, headers=None):
        return SimpleNamespace(url=url)

    async def send(self, req, **kw):
        return self.resp


def test_probe_light_stash_raw_and_seg_ok(monkeypatch):
    async def noop(cand, request):
        return None

    async def fetch(request, url, headers, picked=None):
        return MEDIA, url

    async def _allow(url, **kw):
        return url
    monkeypatch.setattr(netutil, "validate_public_http_url_async", _allow)
    monkeypatch.setattr(appmod, "_resolve_if_needed", noop)
    monkeypatch.setattr(appmod, "_fetch_playlist", fetch)
    monkeypatch.setattr(appmod, "ext_client",
                        lambda r=None: _FakeClient(_FakeResp()))
    probemod._SEG_OK_CACHE.pop("https://x.test/seg0.ts", None)
    cand = _cand("reuse::A", "https://x.test/list.m3u8")
    lat = asyncio.run(probemod._probe_latency(cand, _req(),
                                              build_hls=False))
    assert lat is not None
    stash = cand["_probe_raw"]
    assert stash["text"] == MEDIA
    assert stash["cur"] == "https://x.test/list.m3u8"
    assert stash["seg_url"] == "https://x.test/seg0.ts"
    # 首片验活登记 seg-ok：main 回验同一首片直接命中
    assert "https://x.test/seg0.ts" in probemod._SEG_OK_CACHE


def _build_req():
    from starlette.requests import Request as StarRequest
    req = StarRequest({"type": "http", "method": "GET",
                       "path": "/v/media/online/mg-b/main.m3u8",
                       "query_string": b"", "headers": [],
                       "app": appmod.app})
    req.state._play_mg = "mg-b"
    return req


def _build(monkeypatch, picked, text=MEDIA, fetch_calls=None,
           adfilter_on=False):
    async def noop(cand, request):
        return None

    async def fetch(request, url, headers, picked=None):
        if fetch_calls is not None:
            fetch_calls.append(url)
        return text, url

    monkeypatch.setattr(appmod, "_resolve_if_needed", noop)
    monkeypatch.setattr(appmod, "_fetch_playlist", fetch)
    monkeypatch.setattr(adfilter, "enabled",
                        lambda: adfilter_on)
    return asyncio.run(appmod._build_playlist_body(
        "mg-b", picked, _build_req()))


def test_build_reuses_probe_raw_byte_equal_no_fetch(monkeypatch):
    calls = []
    picked = _cand("reuse::A", "https://x.test/list.m3u8")
    picked["_probe_raw"] = {"text": MEDIA, "cur": picked["url"],
                            "url": picked["url"], "ts": probemod._now(),
                            "seg_url": "https://x.test/seg0.ts"}
    body_reuse, _ = _build(monkeypatch, picked, fetch_calls=calls)
    assert calls == []  # 胜者构建不重抓清单
    assert "_probe_raw" not in picked  # 一次性消费
    body_fetch, _ = _build(
        monkeypatch, _cand("reuse::A", "https://x.test/list.m3u8"),
        fetch_calls=calls)
    assert len(calls) == 1
    assert body_reuse == body_fetch  # 改写逐字节等价


def test_build_reuse_fallback_expired_and_mismatch(monkeypatch):
    for stash in (
            {"text": MEDIA, "cur": "https://x.test/list.m3u8",
             "url": "https://x.test/list.m3u8",
             "ts": probemod._now() - 3600, "seg_url": ""},      # 过期
            {"text": MEDIA, "cur": "https://y.test/list.m3u8",
             "url": "https://y.test/list.m3u8",
             "ts": probemod._now(), "seg_url": ""},              # URL 变
            {"text": "<html>err</html>", "cur": "https://x.test/list.m3u8",
             "url": "https://x.test/list.m3u8",
             "ts": probemod._now(), "seg_url": ""}):             # 非清单
        calls = []
        picked = _cand("reuse::A", "https://x.test/list.m3u8")
        picked["_probe_raw"] = stash
        body, _ = _build(monkeypatch, picked, fetch_calls=calls)
        assert calls == ["https://x.test/list.m3u8"]  # 回退原抓取
        assert body and "/seg?" in body


def test_build_reuse_aes_and_adfilter_equivalent(monkeypatch):
    aes_text = MEDIA.replace(
        "#EXTINF:4.0,\nseg0.ts",
        '#EXT-X-KEY:METHOD=AES-128,URI="key.bin"\n'
        "#EXTINF:4.0,\nseg0.ts")
    monkeypatch.setattr(appmod, "ext_client", lambda r=None: object())
    monkeypatch.setattr(
        quality, "_parse_hls_key",
        AsyncMock(return_value=(bytes(range(16)), None)))
    calls = []
    picked = _cand("aes::A", "https://x.test/list.m3u8")
    picked["_probe_raw"] = {"text": aes_text, "cur": picked["url"],
                            "url": picked["url"], "ts": probemod._now(),
                            "seg_url": ""}
    body_reuse, _ = _build(monkeypatch, picked, text=aes_text,
                           fetch_calls=calls)
    body_fetch, _ = _build(
        monkeypatch, _cand("aes::A", "https://x.test/list.m3u8"),
        text=aes_text, fetch_calls=calls)
    assert body_reuse == body_fetch
    assert "dec=1" in body_reuse and "#EXT-X-KEY" not in body_reuse

    # 去广告路径：filter 删掉 seg1，复用与重抓结果一致
    monkeypatch.setattr(adfilter, "enabled", lambda: True)
    monkeypatch.setattr(
        adfilter, "filter_hls",
        lambda text, url="": (text.replace("#EXTINF:4.0,\nseg1.ts\n", ""),
                              1))
    picked = _cand("ad::A", "https://x.test/list.m3u8")
    picked["_probe_raw"] = {"text": MEDIA, "cur": picked["url"],
                            "url": picked["url"], "ts": probemod._now(),
                            "seg_url": ""}
    body_reuse, _ = _build(monkeypatch, picked, fetch_calls=[],
                           adfilter_on=True)
    body_fetch, _ = _build(
        monkeypatch, _cand("ad::A", "https://x.test/list.m3u8"),
        fetch_calls=[], adfilter_on=True)
    assert body_reuse == body_fetch
    assert body_reuse.count("/seg?") == 1


# ---------------- 4a 分片卡顿看门狗 ----------------

class _StreamResp:
    def __init__(self, gen_factory):
        self.status_code = 200
        self.headers = {"content-type": "video/mp2t"}
        self._gen_factory = gen_factory

    def aiter_raw(self, chunk_size=None):
        return self._gen_factory()

    async def aclose(self):
        pass


class _StreamClient:
    def __init__(self, resp):
        self.resp = resp

    def build_request(self, method, url, headers=None, timeout=None):
        return SimpleNamespace(url=url)

    async def send(self, req, stream=False):
        return self.resp


def _seg_req():
    return SimpleNamespace(
        url=SimpleNamespace(path="/v/media/online/mg-b/seg"),
        method="GET", headers={}, query_params={},
        state=SimpleNamespace())


def _seg_picked(line="stall::A"):
    return {"line": line, "online_guid": "og-stall", "index": 0,
            "headers": {}}


def test_seg_stall_abort_records_slow_sample(monkeypatch):
    linepredict.reset_seg_timing()
    _SEG_DUR[("mg-b", "https://x.test/s0.ts")] = 4.0

    async def gen():
        yield b"T" * 4096
        await asyncio.sleep(5)
        yield b"T" * 4096

    monkeypatch.setattr(appmod, "ext_client",
                        lambda r=None: _StreamClient(_StreamResp(gen)))
    monkeypatch.setattr(seg_serve, "_SEG_STALL_TIMEOUT", 0.05)

    async def run():
        resp = await seg_serve._try_stream_segment(
            _seg_req(), "https://x.test/s0.ts", {}, _seg_picked())
        assert resp is not None
        return b"".join([c async for c in resp.body_iterator])

    body = asyncio.run(asyncio.wait_for(run(), timeout=3))
    assert body == b"T" * 4096  # 无进展 abort 截断，不干等
    samples = linepredict._SEG.get("og-stall|0|stall::A")
    assert samples is not None and len(samples[1]) == 1
    dt, dur = samples[1][0]
    assert dt >= 0.05 and dur == 4.0  # 慢样本供静默换线学习


def test_seg_first_byte_deadline_fallback_and_sample(monkeypatch):
    linepredict.reset_seg_timing()

    async def gen():
        await asyncio.sleep(5)
        yield b"T" * 4096

    monkeypatch.setattr(appmod, "ext_client",
                        lambda r=None: _StreamClient(_StreamResp(gen)))
    monkeypatch.setattr(seg_serve, "_SEG_FIRST_BYTE_TIMEOUT", 0.05)
    resp = asyncio.run(asyncio.wait_for(
        seg_serve._try_stream_segment(
            _seg_req(), "https://x.test/s1.ts", {},
            _seg_picked("firstbyte::A")), timeout=3))
    assert resp is None  # 回退整段路径
    samples = linepredict._SEG.get("og-stall|0|firstbyte::A")
    assert samples is not None and len(samples[1]) == 1


def test_seg_slow_but_progressing_unchanged(monkeypatch):
    async def gen():
        for _ in range(5):
            await asyncio.sleep(0.02)
            yield b"T" * 1024

    monkeypatch.setattr(appmod, "ext_client",
                        lambda r=None: _StreamClient(_StreamResp(gen)))
    monkeypatch.setattr(seg_serve, "_SEG_STALL_TIMEOUT", 0.5)
    monkeypatch.setattr(seg_serve, "_SEG_FIRST_BYTE_TIMEOUT", 0.5)

    async def run():
        resp = await seg_serve._try_stream_segment(
            _seg_req(), "https://x.test/s2.ts", {}, _seg_picked())
        return b"".join([c async for c in resp.body_iterator])

    assert asyncio.run(run()) == b"T" * 5120


def test_seg_stall_budget_adaptive(monkeypatch):
    monkeypatch.setattr(seg_serve, "_line_speed", lambda p: 0.0)
    assert seg_serve._seg_stall_budget({}, 20.0) == 20.0
    monkeypatch.setattr(seg_serve, "_line_speed", lambda p: 100.0)
    assert seg_serve._seg_stall_budget({}, 20.0) == 20.0  # 不低于 base
    monkeypatch.setattr(seg_serve, "_line_speed", lambda p: 4.0)
    # 16KB/4KB/s=4s 块间隔 ×10=40s 放宽防误杀极慢线
    assert seg_serve._seg_stall_budget({}, 20.0) == 40.0
    monkeypatch.setattr(seg_serve, "_line_speed", lambda p: 1.0)
    assert seg_serve._seg_stall_budget({}, 20.0) == 60.0  # 上限


# ---------------- 4b 比值慢判定 ----------------

def test_slow_sample_ratio_boundaries():
    f = linepredict.is_slow_sample
    assert f(2.2, 4.0) is True       # 旧阈值等价点
    assert f(2.19, 4.0) is False
    assert f(3.0, 10.0) is False     # 长片不再误判
    assert f(5.5, 10.0) is True
    assert f(1.3, 2.0) is True       # 短片不再漏判
    assert f(1.0, 0.5) is False      # 绝对下限防短片误判
    assert f(1.2, 2.0) is True       # 下限边界
    assert f(3.0, 0.0) is True       # 无 EXTINF 退化旧口径
    assert f(2.0, 0.0) is False


def test_cur_line_slow_ratio_and_legacy():
    linepredict.reset_seg_timing()
    for _ in range(3):
        linepredict.record_seg("og-r", 0, "long::A", 3.0, dur=10.0)
    assert linepredict.cur_line_slow("og-r", 0, "long::A") is None
    for _ in range(3):
        linepredict.record_seg("og-r", 0, "short::A", 1.3, dur=2.0)
    assert linepredict.cur_line_slow("og-r", 0, "short::A") == \
        pytest.approx(1.3)
    for _ in range(3):  # 旧调用无 dur：行为与旧绝对阈值一致
        linepredict.record_seg("og-r", 0, "legacy::A", 3.0)
    assert linepredict.cur_line_slow("og-r", 0, "legacy::A") == \
        pytest.approx(3.0)


def test_pick_faster_line_ratio():
    linepredict.reset_seg_timing()
    for _ in range(3):
        linepredict.record_seg("og-r", 0, "cur::A", 6.0, dur=10.0)
    for _ in range(2):
        linepredict.record_seg("og-r", 0, "alt::A", 2.0, dur=10.0)
    assert linepredict.pick_faster_line("og-r", 0, "cur::A") == "alt::A"


# ---------------- 5a 清单冷构建 ----------------

def test_joiner_equivalent_to_urljoin():
    bases = ["https://cdn.test/a/b/list.m3u8?tok=1",
             "https://cdn.test/list.m3u8", "https://cdn.test",
             "http://cdn.test/a/b/", "https://cdn.test/a/b/c/d.m3u8"]
    refs = ["seg0.ts", "sub/seg0.ts", "seg0.ts?tok=2", "seg0.ts#frag",
            "/abs/seg0.ts", "//other.test/x/seg0.ts",
            "https://other.test/x/seg0.ts", "http://other.test/s.ts",
            "../seg0.ts", "./seg0.ts", "sub/../seg0.ts", "/a/../seg0.ts",
            "?q=1", "#frag", "", "a:b.ts", "seg 0.ts",
            "seg%200.ts", "..", ".", "sub/.", "sub/.."]
    for base in bases:
        joiner = playlist_build._PlaylistJoiner(base)
        for ref in refs:
            assert joiner.join(ref) == urllib.parse.urljoin(base, ref), \
                (base, ref)


def _old_rewrite(text, cur, mg, sel_qs, decrypt_key, explicit_iv,
                 media_seq):
    """旧两趟实现参照（批B 前逻辑），逐字节对照。"""
    from playlist_cache import _HLS_LONG_URL, _hls_reg_put
    seg_urls = []
    for raw0 in text.splitlines():
        ln0 = raw0.strip()
        if ln0.startswith("#"):
            if ln0.startswith("#EXT-X-MAP") or \
                    ln0.startswith("#EXT-X-KEY"):
                m0 = re.search(r'URI="([^"]+)"', ln0, re.I)
                if m0:
                    seg_urls.append(urllib.parse.urljoin(cur, m0.group(1)))
        elif ln0:
            seg_urls.append(urllib.parse.urljoin(cur, ln0))
    use_compact = any(len(u) > _HLS_LONG_URL for u in seg_urls)
    compact_rid = _hls_reg_put(seg_urls) if use_compact else ""
    out, compact_i, seg_index = [], 0, 0
    for raw in text.splitlines():
        line = raw.strip()
        if line.startswith("#EXT-X-KEY") and decrypt_key is not None:
            continue
        if line.startswith("#EXT-X-MAP") or \
                (line.startswith("#EXT-X-KEY") and 'URI="' in line):
            def repl(m):
                nonlocal compact_i
                if compact_rid:
                    ref = f"hls?r={compact_rid}&i={compact_i}"
                else:
                    ref = play_proxy._seg_url(
                        mg, urllib.parse.urljoin(cur, m.group(1)), sel_qs)
                compact_i += 1
                return f'URI="{ref}"'
            out.append(re.sub(r'URI="([^"]+)"', repl, line, flags=re.I))
        elif line.startswith("#") or not line:
            out.append(raw)
        else:
            if compact_rid:
                out.append(f"hls?r={compact_rid}&i={compact_i}")
                compact_i += 1
            else:
                if decrypt_key is not None:
                    iv = explicit_iv if explicit_iv is not None else (
                        (media_seq + seg_index).to_bytes(16, "big"))
                    dec_qs = (f"dec=1&k={appmod.b64e(decrypt_key.hex())}"
                              f"&iv={appmod.b64e(iv.hex())}")
                    extra = "&".join(p for p in (sel_qs, dec_qs) if p)
                else:
                    extra = sel_qs
                out.append(play_proxy._seg_url(
                    mg, urllib.parse.urljoin(cur, line), extra))
            seg_index += 1
    return out


@pytest.mark.parametrize("text,decrypt", [
    (MEDIA, None),
    (MEDIA.replace("seg0.ts", "https://other.test/x/seg0.ts")
          .replace("seg1.ts", "/abs/seg1.ts"), None),
    (MEDIA.replace("#EXTINF:4.0,\nseg0.ts",
                   '#EXT-X-MAP:URI="init.mp4"\n#EXTINF:4.0,\nseg0.ts'),
     None),
    (MEDIA.replace("#EXTINF:4.0,\nseg0.ts",
                   '#EXT-X-KEY:METHOD=AES-128,URI="key.bin"\n'
                   "#EXTINF:4.0,\nseg0.ts"), bytes(range(16))),
    (MEDIA.replace("#EXTINF:4.0,\nseg0.ts",
                   '#EXT-X-KEY:METHOD=AES-128,URI="key.bin"\n'
                   "#EXTINF:4.0,\nseg0.ts"), None),
    (MEDIA.replace("seg0.ts", "http://192.168.1.5/seg0.ts"), None),
    (MEDIA + "\n\n#EXT-X-CUSTOM:foo\n", None),
    (MEDIA.replace("seg0.ts", "sub/../seg0.ts")
          .replace("seg1.ts", "../seg1.ts"), None),
])
def test_rewrite_byte_equal_old_path(text, decrypt):
    cur = "https://x.test/a/list.m3u8"
    sel_qs = "line=L&index=0"
    new_lines, chain, durations = playlist_build._rewrite_playlist_text(
        text, cur, "mg-b", sel_qs, decrypt, None, 7,
        play_proxy._seg_url, appmod.b64e)
    old_lines = _old_rewrite(text, cur, "mg-b", sel_qs, decrypt, None, 7)
    assert new_lines == old_lines
    assert chain == playlist_build._seg_chain_entries(old_lines)
    assert durations == playlist_build._seg_durations_of(old_lines)


def test_rewrite_compact_byte_equal_modulo_rid():
    long_seg = "https://x.test/" + "a" * 400 + ".ts"
    text = MEDIA.replace("seg0.ts", long_seg)
    cur = "https://x.test/a/list.m3u8"
    new_lines, _, _ = playlist_build._rewrite_playlist_text(
        text, cur, "mg-b", "", None, None, 7,
        play_proxy._seg_url, appmod.b64e)
    old_lines = _old_rewrite(text, cur, "mg-b", "", None, None, 7)
    norm = lambda lines: [re.sub(r"r=[0-9a-f]+", "r=RID", ln)
                          for ln in lines]
    assert norm(new_lines) == norm(old_lines)
    assert any("hls?r=" in ln for ln in new_lines)


def test_large_playlist_transform_off_loop(monkeypatch):
    segs = "".join(f"#EXTINF:4.0,\nseg{i}.ts\n" for i in range(400))
    text = ("#EXTM3U\n#EXT-X-TARGETDURATION:4\n" + segs
            + "#EXT-X-ENDLIST\n")
    main_tid = threading.get_ident()
    seen = {}
    orig_filter = playlist_build._filter_trim_text
    orig_rewrite = playlist_build._rewrite_playlist_text

    def spy_filter(*a, **k):
        seen["filter"] = threading.get_ident()
        return orig_filter(*a, **k)

    def spy_rewrite(*a, **k):
        seen["rewrite"] = threading.get_ident()
        return orig_rewrite(*a, **k)

    monkeypatch.setattr(playlist_build, "_filter_trim_text", spy_filter)
    monkeypatch.setattr(playlist_build, "_rewrite_playlist_text",
                        spy_rewrite)
    body, _ = _build(monkeypatch,
                     _cand("big::A", "https://x.test/list.m3u8"),
                     text=text, fetch_calls=[])
    assert body.count("/seg?") == 400
    assert seen["filter"] != main_tid
    assert seen["rewrite"] != main_tid


def test_seg_url_host_blocked_cache(monkeypatch):
    calls = []
    orig = play_proxy._netutil.url_blocked_literal

    def counting(url):
        calls.append(url)
        return orig(url)

    monkeypatch.setattr(play_proxy._netutil, "url_blocked_literal",
                        counting)
    cache = {}
    play_proxy._seg_url("mg", "https://cdn.test/a.ts",
                        _blocked_cache=cache)
    play_proxy._seg_url("mg", "https://cdn.test/b.ts",
                        _blocked_cache=cache)
    assert len(calls) == 1  # 同 host 只判一次
    out = play_proxy._seg_url("mg", "http://192.168.1.5/a.ts",
                              _blocked_cache=cache)
    assert "placeholder" in out
    play_proxy._seg_url("mg", "http://192.168.1.5/b.ts",
                        _blocked_cache=cache)
    assert len(calls) == 2  # 私网 host 同样只判一次


def test_skip_seconds_no_deepcopy(monkeypatch):
    class Cfg:
        def get(self):
            raise AssertionError("config.get 深拷贝不应被调用")

        def read_many(self, *keys):
            vals = {"skip_intro_enabled": True, "skip_intro_seconds": 90,
                    "skip_outro_enabled": False,
                    "skip_outro_seconds": 120}
            return tuple(vals[k] for k in keys)

    monkeypatch.setattr(appmod, "config", Cfg())
    assert playlist_build._skip_seconds() == (90, 0)


# ---------------- 5b 账号识别快路径 ----------------

@pytest.fixture()
def _fnusers_clean():
    fnusers._cache.clear()
    yield
    fnusers._cache.clear()


def _fn_req(headers):
    return SimpleNamespace(headers=headers)


def _seed(token, user, age=0.0):
    fnusers._cache[fnusers._cache_key(token)] = (time.time() - age, user)


_ALICE = {"guid": "u-alice", "name": "alice", "is_admin": False}


def test_resolve_cached_hit_miss_and_order(_fnusers_clean):
    _seed("tok-alice", _ALICE)
    out = fnusers.resolve_cached(_fn_req({"trim-mc-token": "tok-alice"}))
    assert out == {"known": True, "guid": "u-alice", "name": "alice",
                   "is_admin": False}
    # miss 不能定论
    assert fnusers.resolve_cached(
        _fn_req({"trim-mc-token": "tok-unknown"})) is None
    # 无 token 直接定论未知（resolve 本就不查库）
    assert fnusers.resolve_cached(_fn_req({}))["known"] is False
    # 顺序语义：前候选 miss、后候选命中缓存也不能越过前候选定论
    assert fnusers.resolve_cached(_fn_req(
        {"trim-mc-token": "tok-unknown",
         "authorization": "tok-alice"})) is None
    # 前候选新鲜负缓存、后候选命中：可定论
    _seed("tok-dead", None)
    out = fnusers.resolve_cached(_fn_req(
        {"trim-mc-token": "tok-dead", "authorization": "tok-alice"}))
    assert out["guid"] == "u-alice"
    # 全部新鲜负缓存：定论未知
    out = fnusers.resolve_cached(_fn_req({"trim-mc-token": "tok-dead"}))
    assert out["known"] is False


def test_resolve_cached_ttl_expiry(_fnusers_clean):
    _seed("tok-alice", _ALICE, age=fnusers.TTL_VALID + 1)
    assert fnusers.resolve_cached(
        _fn_req({"trim-mc-token": "tok-alice"})) is None
    _seed("tok-dead", None, age=fnusers._NEG_TTL + 1)
    assert fnusers.resolve_cached(
        _fn_req({"trim-mc-token": "tok-dead"})) is None
    _seed("tok-dead", None, age=fnusers._NEG_TTL - 1)
    assert fnusers.resolve_cached(
        _fn_req({"trim-mc-token": "tok-dead"}))["known"] is False


def test_middleware_cache_hit_no_thread(_fnusers_clean, monkeypatch):
    from fastapi.responses import Response
    _seed("tok-alice", _ALICE)

    def boom(*a, **k):
        raise AssertionError("缓存命中不应跳线程")

    monkeypatch.setattr(app_middleware.asyncio, "to_thread", boom)
    monkeypatch.setattr(appmod, "_client_of",
                        lambda req: SimpleNamespace(label="t"))
    monkeypatch.setattr(app_middleware, "_live_record",
                        lambda *a, **k: None)
    req = SimpleNamespace(
        url=SimpleNamespace(path="/v/api/v1/item/list"),
        headers={"trim-mc-token": "tok-alice"}, method="GET",
        query_params=SimpleNamespace(multi_items=lambda: []),
        state=SimpleNamespace())

    async def call_next(request):
        return Response("ok", status_code=200)

    resp = asyncio.run(app_middleware._access_inner(
        req, call_next, time.monotonic()))
    assert resp.status_code == 200


def test_middleware_cache_miss_uses_thread(_fnusers_clean, monkeypatch):
    from fastapi.responses import Response
    calls = []
    real_to_thread = asyncio.to_thread

    async def spy_to_thread(fn, *a, **k):
        calls.append(fn)
        return await real_to_thread(fn, *a, **k)

    monkeypatch.setattr(app_middleware.asyncio, "to_thread",
                        spy_to_thread)
    monkeypatch.setattr(fnusers, "_lookup", lambda token: None)
    monkeypatch.setattr(appmod, "_client_of",
                        lambda req: SimpleNamespace(label="t"))
    monkeypatch.setattr(app_middleware, "_live_record",
                        lambda *a, **k: None)
    req = SimpleNamespace(
        url=SimpleNamespace(path="/v/api/v1/item/list"),
        headers={"trim-mc-token": "tok-miss"}, method="GET",
        query_params=SimpleNamespace(multi_items=lambda: []),
        state=SimpleNamespace())

    async def call_next(request):
        return Response("ok", status_code=200)

    resp = asyncio.run(app_middleware._access_inner(
        req, call_next, time.monotonic()))
    assert resp.status_code == 200
    assert calls  # miss 才跳线程查库
