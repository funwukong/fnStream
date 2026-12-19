"""P4 直播库首屏优先回归。"""
from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import Mock

import pytest

import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))
import app as appmod


def test_live_browse_gate_skips_probe(monkeypatch):
    appmod._LIVE_BROWSE_ACTIVE = 1
    appmod._BROWSE_PROBE_STATS["skipped_workers"] = 0
    try:
        appmod._schedule_browse_probe([], Mock())
        assert appmod._BROWSE_PROBE_STATS["skipped_workers"] == 1
        assert not appmod._browse_probe_enabled() or appmod._live_browse_is_active()
    finally:
        appmod._LIVE_BROWSE_ACTIVE = 0


def test_live_browse_enter_cancels_detached_and_probe_tasks():
    async def hold():
        await asyncio.sleep(60)

    async def run():
        detached = asyncio.create_task(hold())
        probe = asyncio.create_task(hold())
        appmod._DETACHED_WINDOW_TASKS.add(detached)
        appmod._BROWSE_PROBE_TASKS.add(probe)
        appmod._live_browse_enter()
        await asyncio.sleep(0)
        assert detached.cancelled()
        assert probe.cancelled()
        appmod._DETACHED_WINDOW_TASKS.discard(detached)
        appmod._BROWSE_PROBE_TASKS.discard(probe)
        appmod._live_browse_leave()
        assert not appmod._live_browse_is_active()

    asyncio.run(run())
