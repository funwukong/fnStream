"""第一阶段竞速/健康度回归：

1. _race_candidates 先排序再截断，取流级健康权重进 rank；
2. sourcehealth 搜索级/取流级统计彻底分离（含旧数据迁移）；
3. 竞速/探活结果写回取流级健康度，只记成功与确定性失败；
8. 全失败只标确定性坏线，超时/瞬时失败不标。
"""
from __future__ import annotations

import asyncio
import json
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as appmod  # noqa: E402
import line_state  # noqa: E402
import netutil  # noqa: E402
import probe as probemod  # noqa: E402
import sourcehealth  # noqa: E402


@pytest.fixture(autouse=True)
def _clean_line_state():
    line_state._LINE_BAD.clear()
    line_state._LINE_FAST.clear()
    line_state._LINE_SPEED.clear()
    yield
    line_state._LINE_BAD.clear()
    line_state._LINE_FAST.clear()
    line_state._LINE_SPEED.clear()


def _cand(line, url="https://x.test/v.mp4"):
    return {"line": line, "online_guid": "og1", "index": 0,
            "title": "片", "url": url}


def _race_setup(monkeypatch, cands, scores=None, max_n=6):
    scores = scores or {}
    monkeypatch.setattr(appmod, "_episode_candidates",
                        lambda p: list(cands))
    monkeypatch.setattr(appmod, "_line_is_bad", lambda c: False)
    monkeypatch.setattr(appmod.store, "best_line", lambda og: "")
    monkeypatch.setattr(appmod, "remembered_fast_line", lambda p: None)
    monkeypatch.setattr(appmod.linepredict, "fastest", lambda k: None)
    monkeypatch.setattr(appmod, "_line_score",
                        lambda c: scores.get(c["line"], 150.0))
    cfg = {"linepredict_enabled": True, "line_fastest_max": max_n}
    monkeypatch.setattr(appmod.config, "read",
                        lambda k, d=None: cfg.get(k, d))
    return {"line": cands[0]["line"], "online_guid": "og1", "index": 0}


# ---------------- 1. 先排序再截断 + 取流权重进 rank ----------------

def test_race_candidates_sort_before_truncate(monkeypatch):
    # 更优线路排在源顺序后面：旧逻辑先截 3 条会把它们丢掉
    cands = [_cand(f"s{i}::A") for i in range(8)]
    scores = {f"s{i}::A": float(i * 10) for i in range(8)}
    picked = _race_setup(monkeypatch, cands, scores, max_n=3)
    out = [c["line"] for c in appmod._race_candidates(picked)]
    assert out == ["s7::A", "s6::A", "s5::A"]


def test_race_candidates_stream_health_before_throughput(monkeypatch):
    # A 吞吐极高但取流高失败率（grade 2），B 吞吐低但取流健康：
    # 取流权重在吞吐之前，B 先进竞速
    for ok in (False, True, False, False, True, False):
        sourcehealth.record("badstream", ok, 0.5, level="stream")
    sourcehealth.record("goodstream", True, 0.5, level="stream")
    assert sourcehealth.weight("badstream", level="stream")[0] == 2
    cands = [_cand("badstream::A"), _cand("goodstream::A")]
    picked = _race_setup(monkeypatch, cands,
                         {"badstream::A": 1000.0, "goodstream::A": 10.0})
    out = [c["line"] for c in appmod._race_candidates(picked)]
    assert out == ["goodstream::A", "badstream::A"]


def test_race_candidates_uses_stream_not_search_health(monkeypatch):
    # 搜索级熔断但取流健康 vs 全未知：竞速看取流级，前者不沉底
    for _ in range(sourcehealth.DEAD_FAILS):
        sourcehealth.record("searchdead", False, 0.5)
    sourcehealth.record("searchdead", True, 0.5, level="stream")
    assert sourcehealth.is_dead("searchdead")
    cands = [_cand("unknown::A"), _cand("searchdead::A")]
    picked = _race_setup(monkeypatch, cands,
                         {"unknown::A": 1000.0, "searchdead::A": 10.0})
    out = [c["line"] for c in appmod._race_candidates(picked)]
    assert out[0] == "searchdead::A"


def test_ordered_candidates_uses_search_health(monkeypatch):
    # 故障切换候选排序看搜索级：取流熔断不影响它
    for _ in range(sourcehealth.STREAM_DEAD_FAILS):
        sourcehealth.record("streamdead", False, 0.5, level="stream")
    sourcehealth.record("streamdead", True, 0.5)
    for _ in range(sourcehealth.DEAD_FAILS):
        sourcehealth.record("searchdead", False, 0.5)
    sourcehealth.record("searchdead", True, 0.5, level="stream")
    cands = [_cand("searchdead::A"), _cand("streamdead::A")]
    monkeypatch.setattr(appmod, "_episode_candidates",
                        lambda p: list(cands))
    monkeypatch.setattr(appmod, "_line_is_bad", lambda c: False)
    out = appmod._ordered_candidates(
        {"line": "other::A", "online_guid": "og1", "index": 0})
    assert [c["line"] for c in out] == ["streamdead::A", "searchdead::A"]


# ---------------- 2. level 维度分离 ----------------

def test_record_levels_fully_separated():
    sourcehealth.record("k", True, 0.5)                    # 搜索成功
    sourcehealth.record("k", False, 2.0, level="stream")   # 取流失败
    st = sourcehealth.stats("k")
    assert st["samples"] == 1 and st["success_rate"] == 1.0
    assert st["avg_latency"] == 0.5 and st["fails"] == 0
    assert st["stream_samples"] == 1 and st["stream_success_rate"] == 0.0
    assert st["stream_avg_latency"] == 2.0 and st["stream_fails"] == 1
    assert st["last_ok"] > 0 and st["stream_last_fail"] > 0
    # 权重各看本级：搜索健康 grade 0，取流只有 1 个失败样本仍 grade 0
    # 但成功率项反映取流失败
    assert sourcehealth.weight("k")[0] == 0
    assert sourcehealth.weight("k", level="stream")[2] == 1.0
    snap = sourcehealth.snapshot()["k"]
    assert snap["grade"] == 0 and "stream_grade" in snap
    assert snap["stream_samples"] == 1


def test_weight_and_display_grade_level_isolation():
    # 只有取流样本：搜索级权重中性、海报角标（默认搜索级）不显示
    for _ in range(sourcehealth.STREAM_DEAD_FAILS):
        sourcehealth.record("onlystream", False, 0.5, level="stream")
    assert sourcehealth.weight("onlystream") == (1, 5.0, 1.0)
    assert sourcehealth.weight("onlystream", level="stream")[0] == 3
    assert sourcehealth.display_grade("onlystream") is None
    assert sourcehealth.display_grade("onlystream", level="stream") == 3
    # ordered 默认搜索级、传 stream 看取流级
    sourcehealth.record("healthy", True, 0.5)
    sourcehealth.record("healthy", True, 0.5, level="stream")
    assert sourcehealth.ordered(["onlystream", "healthy"])[0] == "healthy"
    assert sourcehealth.ordered(
        ["onlystream", "healthy"], level="stream")[0] == "healthy"
    assert sourcehealth.ordered(
        ["onlystream", "healthy"], level="stream")[-1] == "onlystream"


def test_old_data_migration_stream_starts_from_zero(tmp_path, monkeypatch):
    old = {"legacy": {"n": 10, "ok": 9, "lat": 5.0, "fails": 0,
                      "last_ok": 1.0, "last_fail": 0.0, "dead_until": 0.0,
                      "stream_fails": 2, "stream_dead_until": 0.0,
                      "dead_count": 0, "stream_dead_count": 0}}
    path = tmp_path / "source_health.json"
    path.write_text(json.dumps(old), encoding="utf-8")
    monkeypatch.setattr(sourcehealth, "_STATE_PATH", str(path))
    loaded = sourcehealth._load()
    s = loaded["legacy"]
    assert s["n"] == 10 and s["ok"] == 9          # 搜索级沿用旧混合统计
    assert s["stream_n"] == 0 and s["stream_ok"] == 0  # 取流级从 0 起
    assert s["stream_lat"] == 0.0 and s["stream_fails"] == 2
    # 内存中的旧条目 record 时同样迁移，不把旧 n 复制到 stream_n
    with sourcehealth._LOCK:
        sourcehealth._STATS["legacy2"] = dict(old["legacy"])
    sourcehealth.record("legacy2", False, 1.0, level="stream")
    st = sourcehealth.stats("legacy2")
    assert st["samples"] == 10 and st["stream_samples"] == 1
    assert st["stream_fails"] == 3


def test_stream_dead_weight_sinks_even_without_stream_samples():
    # 旧数据：stream_dead_until 在未来但 stream_n 缺失（迁移为 0）
    with sourcehealth._LOCK:
        sourcehealth._STATS["olddead"] = {
            "n": 5, "ok": 5, "lat": 1.0,
            "stream_dead_until": time.time() + 600}
    assert sourcehealth.weight("olddead", level="stream")[0] == 3
    assert sourcehealth.weight("olddead")[0] == 0


# ---------------- 3. 探测三态分类 ----------------

class _FakeResp:
    def __init__(self, status=200, body=b"\x47\x40\x11\x10" + b"x" * 100,
                 ctype="video/mp2t"):
        self.status_code = status
        self.headers = {"content-type": ctype}
        self._body = body

    async def aread(self):
        return self._body

    async def aiter_bytes(self, chunk_size=65536):
        yield self._body

    extensions = {}

    async def aclose(self):
        return None


class _FakeClient:
    def __init__(self, resp=None, exc=None):
        self.resp, self.exc = resp, exc

    def build_request(self, method, url, headers=None):
        return SimpleNamespace(url=url)

    async def send(self, req, **kw):
        if self.exc is not None:
            raise self.exc
        return self.resp


def _probe_env(monkeypatch, client):
    async def _noop(cand, request):
        return None
    async def _allow(url, **kw):
        return url
    # x.test 无真实 DNS：批D 起 probe 走 safe_send 逐跳校验，测试放行校验层
    monkeypatch.setattr(netutil, "validate_public_http_url_async", _allow)
    monkeypatch.setattr(appmod, "_resolve_if_needed", _noop)
    monkeypatch.setattr(appmod, "ext_client", lambda r=None: client)
    return SimpleNamespace(state=SimpleNamespace(_play_mg=""))


def test_probe_outcome_non_hls(monkeypatch):
    req = _probe_env(monkeypatch, _FakeClient(_FakeResp(404)))
    cand = _cand("a::A")
    cand["_probe_outcome"] = "ok"  # 复用旧结论必须被清掉
    assert asyncio.run(probemod._probe_latency(cand, req)) is None
    assert cand["_probe_outcome"] == "deterministic"

    req = _probe_env(monkeypatch, _FakeClient(
        _FakeResp(200, b'{"code":404}', "application/json")))
    cand = _cand("a::A")
    assert asyncio.run(probemod._probe_latency(cand, req)) is None
    assert cand["_probe_outcome"] == "deterministic"

    req = _probe_env(monkeypatch,
                     _FakeClient(exc=ConnectionError("down")))
    cand = _cand("a::A")
    assert asyncio.run(probemod._probe_latency(cand, req)) is None
    assert cand["_probe_outcome"] == "transient"

    req = _probe_env(monkeypatch, _FakeClient(_FakeResp(200)))
    cand = _cand("a::A")
    assert asyncio.run(probemod._probe_latency(cand, req)) is not None
    assert cand["_probe_outcome"] == "ok"


def test_probe_outcome_hls(monkeypatch):
    media = ("#EXTM3U\n#EXT-X-TARGETDURATION:4\n#EXTINF:4.0,\n"
             "seg0.ts\n#EXT-X-ENDLIST\n")
    req = _probe_env(monkeypatch, _FakeClient(_FakeResp(200)))

    def _set_fetch(fn):
        monkeypatch.setattr(appmod, "_fetch_playlist", fn)

    async def fetch_http404(request, url, headers, picked=None):
        picked["_fetch_fail_reason"] = "HTTP 404"
        return None, url

    async def fetch_conn_err(request, url, headers, picked=None):
        picked["_fetch_fail_reason"] = "ConnectError"
        return None, url

    async def fetch_not_media(request, url, headers, picked=None):
        return "<html>error</html>", url

    async def fetch_media(request, url, headers, picked=None):
        return media, url

    cand = _cand("a::A", "https://x.test/v.m3u8")
    cand["m3u8"] = True
    _set_fetch(fetch_http404)
    assert asyncio.run(probemod._probe_latency(dict(cand), req)) is None
    c = dict(cand)
    asyncio.run(probemod._probe_latency(c, req))
    assert c["_probe_outcome"] == "deterministic"

    _set_fetch(fetch_conn_err)
    c = dict(cand)
    assert asyncio.run(probemod._probe_latency(c, req)) is None
    assert c["_probe_outcome"] == "transient"

    _set_fetch(fetch_not_media)
    c = dict(cand)
    assert asyncio.run(probemod._probe_latency(c, req)) is None
    assert c["_probe_outcome"] == "deterministic"

    # 清单活、首分片 404 / 错误页：确定性；首分片正常：ok
    _set_fetch(fetch_media)
    for resp, expect in ((_FakeResp(404), "deterministic"),
                         (_FakeResp(200, b"<html>err</html>"),
                          "deterministic"),
                         (_FakeResp(200, b""), "deterministic"),
                         (_FakeResp(200), "ok")):
        req2 = _probe_env(monkeypatch, _FakeClient(resp))
        c = dict(cand)
        lat = asyncio.run(probemod._probe_latency(c, req2))
        assert c["_probe_outcome"] == expect, resp.status_code
        assert (lat is not None) == (expect == "ok")


def test_probe_target_records_only_ok_and_deterministic(monkeypatch):
    req = SimpleNamespace(state=SimpleNamespace(_play_mg=""))

    def _fake(outcome, lat):
        async def probe(cand, request, build_hls=False):
            cand["_probe_outcome"] = outcome
            return lat
        return probe

    monkeypatch.setattr(probemod, "_probe_latency",
                        _fake("transient", None))
    assert asyncio.run(probemod._probe_target(_cand("t::A"), req)) is False
    assert sourcehealth.stats("t") == {}  # 瞬时失败不记账

    monkeypatch.setattr(probemod, "_probe_latency",
                        _fake("deterministic", None))
    assert asyncio.run(probemod._probe_target(_cand("d::A"), req)) is False
    st = sourcehealth.stats("d")
    assert st["stream_samples"] == 1 and st["stream_success_rate"] == 0.0
    assert st["samples"] == 0  # 不污染搜索级

    monkeypatch.setattr(probemod, "_probe_latency", _fake("ok", 0.3))
    assert asyncio.run(probemod._probe_target(_cand("o::A"), req)) is True
    st = sourcehealth.stats("o")
    assert st["stream_samples"] == 1 and st["stream_success_rate"] == 1.0
    assert st["samples"] == 0


# ---------------- 3+8. 竞速写回与标坏 ----------------

def _race_fastest_env(monkeypatch, cands, behaviors, speeds=None,
                      timeout=1.0):
    """behaviors: line -> (delay, lat, outcome)；lat None 为失败，
    delay 超过 timeout 模拟超时。"""
    speeds = speeds or {}
    monkeypatch.setattr(appmod, "_race_candidates",
                        lambda picked, seed="": list(cands))
    monkeypatch.setattr(appmod.store, "best_line", lambda og: "")
    monkeypatch.setattr(appmod, "_line_speed",
                        lambda c: speeds.get(c["line"], 0.0))
    monkeypatch.setattr(appmod, "_remember_fast",
                        lambda picked, line, lat=None: None)
    cfg = {"line_fastest_timeout": timeout, "line_fastest_prefer": 0.25}
    monkeypatch.setattr(appmod.config, "read",
                        lambda k, d=None: cfg.get(k, d))

    async def fake_probe(cand, request, build_hls=False):
        delay, lat, outcome = behaviors[cand["line"]]
        cand["_probe_outcome"] = outcome
        await asyncio.sleep(delay)
        return lat

    monkeypatch.setattr(appmod, "_probe_latency", fake_probe)
    req = SimpleNamespace(query_params={},
                          state=SimpleNamespace(_play_mg=""))
    picked = {"line": cands[0]["line"], "online_guid": "og1",
              "index": 0, "title": "片"}
    return picked, req


def test_race_records_winner_nonwinner_ok_and_deterministic(monkeypatch):
    cands = [_cand("win::A"), _cand("alsook::A"), _cand("det::A"),
             _cand("trans::A"), _cand("slow::A")]
    behaviors = {
        "win::A": (0.03, 0.10, "ok"),
        "alsook::A": (0.03, 0.20, "ok"),       # 同批完成但非胜者
        "det::A": (0.01, None, "deterministic"),
        "trans::A": (0.01, None, "transient"),
        "slow::A": (5.0, 0.01, "ok"),          # 被取消的落选任务
    }
    picked, req = _race_fastest_env(monkeypatch, cands, behaviors)
    winner = asyncio.run(appmod._race_fastest(picked, req))
    assert winner["line"] == "win::A"
    assert sourcehealth.stats("win")["stream_success_rate"] == 1.0
    assert sourcehealth.stats("alsook")["stream_samples"] == 1
    assert sourcehealth.stats("alsook")["stream_success_rate"] == 1.0
    assert sourcehealth.stats("det")["stream_samples"] == 1
    assert sourcehealth.stats("det")["stream_success_rate"] == 0.0
    assert sourcehealth.stats("trans") == {}   # 瞬时不记
    assert sourcehealth.stats("slow") == {}    # 取消不记
    assert sourcehealth.stats("win")["samples"] == 0  # 不污染搜索级
    # 有胜者时不标坏线（既有语义不变）
    assert not appmod._line_is_bad(cands[2])


def test_race_all_fail_marks_only_deterministic(monkeypatch):
    cands = [_cand("det::A"), _cand("trans::A"), _cand("tout::A")]
    behaviors = {
        "det::A": (0.01, None, "deterministic"),
        "trans::A": (0.01, None, "transient"),
        "tout::A": (5.0, None, "transient"),   # 超时（timeout=0.2）
    }
    picked, req = _race_fastest_env(monkeypatch, cands, behaviors,
                                    timeout=0.2)
    assert asyncio.run(appmod._race_fastest(picked, req)) is None
    assert appmod._line_is_bad(cands[0])       # 确定性：标坏
    assert not appmod._line_is_bad(cands[1])   # 瞬时：不标
    assert not appmod._line_is_bad(cands[2])   # 超时：不标
    assert sourcehealth.stats("det")["stream_samples"] == 1
    assert sourcehealth.stats("trans") == {}
    assert sourcehealth.stats("tout") == {}


def test_known_fast_single_transient_not_marked(monkeypatch):
    cands = [_cand("known::A"), _cand("win::A")]
    behaviors = {"known::A": (0.01, None, "transient"),
                 "win::A": (0.01, 0.10, "ok")}
    picked, req = _race_fastest_env(
        monkeypatch, cands, behaviors, speeds={"known::A": 500.0})
    winner = asyncio.run(appmod._race_fastest(picked, req))
    assert winner["line"] == "win::A"          # 移除后继续竞速
    assert not appmod._line_is_bad(cands[0])   # 瞬时不标坏
    assert sourcehealth.stats("known") == {}   # 瞬时不记账


def test_known_fast_single_deterministic_marked_and_recorded(monkeypatch):
    cands = [_cand("known::A"), _cand("win::A")]
    behaviors = {"known::A": (0.01, None, "deterministic"),
                 "win::A": (0.01, 0.10, "ok")}
    picked, req = _race_fastest_env(
        monkeypatch, cands, behaviors, speeds={"known::A": 500.0})
    winner = asyncio.run(appmod._race_fastest(picked, req))
    assert winner["line"] == "win::A"
    assert appmod._line_is_bad(cands[0])
    assert sourcehealth.stats("known")["stream_samples"] == 1
    assert sourcehealth.stats("known")["stream_success_rate"] == 0.0


def test_known_fast_single_success_recorded(monkeypatch):
    cands = [_cand("known::A"), _cand("other::A")]
    behaviors = {"known::A": (0.01, 0.10, "ok"),
                 "other::A": (0.01, 0.05, "ok")}
    picked, req = _race_fastest_env(
        monkeypatch, cands, behaviors, speeds={"known::A": 500.0})
    winner = asyncio.run(appmod._race_fastest(picked, req))
    assert winner["line"] == "known::A"
    assert sourcehealth.stats("known")["stream_success_rate"] == 1.0
    assert sourcehealth.stats("other") == {}
