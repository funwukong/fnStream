"""修 bug「播放几十秒后反复缓冲」回归。

源站吞吐 57-85KB/s 仅码率 0.29-0.39 倍（日志实证）时：
- 慢线预取准入拦截，不再抢带宽/超时白下；
- 预取失败熔断该线 10 分钟；
- Range 整片播放器可预取（准入把关），中段 seek 不预取。
"""
from types import SimpleNamespace

import hls_race
import segprefetch


def _picked():
    return {"online_guid": "og1", "index": 0, "line": "idj-x::在线播放"}


def _clean():
    hls_race._LINE_SPEED.clear()
    hls_race.clear_idj_slow_state()
    hls_race._SEG_PREFETCH_SUPPRESS.clear()
    hls_race._SEG_DUR.clear()
    segprefetch.clear()


def test_slow_line_prefetch_not_admitted():
    _clean()
    p = _picked()
    # 码率 183KB/s（1500k），实测 57KB/s：不准入
    hls_race._remember_ep_bitrate(p, 183.0)
    assert not hls_race._seg_prefetch_admitted(
        p, "mg", "https://cdn.test/1.ts", 57.0, 580920)
    # 吞吐 >=1.4 倍码率才准入
    assert hls_race._seg_prefetch_admitted(
        p, "mg", "https://cdn.test/1.ts", 270.0, 580920)
    # 刚好等于码率也不准入（预取会抢当前片）
    assert not hls_race._seg_prefetch_admitted(
        p, "mg", "https://cdn.test/1.ts", 183.0, 580920)


def test_prefetch_admission_unknown_and_speed_good():
    _clean()
    p = _picked()
    assert hls_race._seg_prefetch_admitted(
        p, "mg", "https://cdn.test/1.ts", 0.0, 0)
    assert not hls_race._seg_prefetch_admitted(
        p, "mg", "https://cdn.test/1.ts", 85.0, 954100)
    assert hls_race._seg_prefetch_admitted(
        p, "mg", "https://cdn.test/1.ts", 300.0, 954100)


def test_prefetch_suppress_after_failure():
    _clean()
    p = _picked()
    hls_race._seg_prefetch_suppress(p, "https://cdn.test/2.ts")
    assert not hls_race._seg_prefetch_admitted(
        p, "mg", "https://cdn.test/1.ts", 500.0, 1000000)
    # 别的 host 不受影响
    assert hls_race._seg_prefetch_admitted(
        p, "mg", "https://other.test/1.ts", 500.0, 1000000)


def test_range_whole_segment_prefetch_want():
    _clean()
    def req(rng=None):
        h = {"range": rng} if rng else {}
        return SimpleNamespace(method="GET", headers=h)
    assert hls_race._seg_prefetch_want(req(), _picked())
    assert hls_race._seg_prefetch_want(req("bytes=0-"), _picked())
    assert hls_race._seg_prefetch_want(req("bytes=0-1048575"), _picked())
    assert not hls_race._seg_prefetch_want(
        req("bytes=500000-"), _picked())
