"""变卡/红果计数首播/ai_adult 自愈回归（真机日志 2026-12-15）。"""
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "proxy"))

import catalog as catalogmod  # noqa: E402
import playback_target  # noqa: E402
from poster_proxy import PosterQueue  # noqa: E402


def test_gather_partial_keeps_completed_on_timeout():
    async def fast():
        return "ok"

    async def slow():
        await asyncio.sleep(5)
        return "late"

    out, timed_out = asyncio.run(
        catalogmod._gather_partial([fast(), slow(), fast()], timeout=0.2))
    assert timed_out is True
    assert out == ["ok", None, "ok"]


def test_gather_partial_no_timeout():
    async def one():
        return 1

    out, timed_out = asyncio.run(
        catalogmod._gather_partial([one(), one()], timeout=2))
    assert (out, timed_out) == ([1, 1], False)


def test_poster_circuit_open_skips_queue():
    q = PosterQueue()
    import time
    q.failures["bad.example"] = (3, time.monotonic() + 20)
    called = []

    async def fetch():
        called.append(1)
        return None

    out = asyncio.run(q.upstream("bad.example", fetch))
    assert out is None
    assert called == []


def test_hongguo_line_is_slow():
    assert playback_target.is_slow_line(
        {"url": "http://127.0.0.1:18821/s/hongguo_web/play/1/1.m3u8"})
    assert not playback_target.is_slow_line(
        {"url": "https://example.com/a.m3u8", "line": "线路1"})
