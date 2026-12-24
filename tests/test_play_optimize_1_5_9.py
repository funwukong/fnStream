"""播放优化 1-5、9（池田拍板）回归。

1 preset副本resolve结果丢弃+main重复play
2 播放菜单为时长同步等2秒
3 浏览探活探idj结果无人用
4 首分片验活与预取各抓一遍
5 idj慢线有实测吞吐却永不换线
9 起播无阶段耗时无法验收
"""
from __future__ import annotations

import asyncio
import logging
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
import pytest

import app as appmod
import hls_race
import resolve_line
import idj as idjmod
import linepredict
import play_proxy
import segprefetch


@pytest.fixture(autouse=True)
def _clean():
    play_proxy.clear_idj_resolved_cache()
    hls_race.clear_idj_slow_state()
    hls_race._LINE_SPEED.clear()
    hls_race._LINE_BAD.clear()
    hls_race._SEG_OK_CACHE.clear()
    hls_race._SEG_TEE.clear()
    hls_race._FIRST_SEG_EXPECT.clear()
    segprefetch.clear()
    linepredict.reset()
    yield
    play_proxy.clear_idj_resolved_cache()
    hls_race.clear_idj_slow_state()
    segprefetch.clear()
    linepredict.reset()


def _idj_picked(url="e1"):
    return {"online_guid": "og1", "index": 0, "line": "线路1",
            "play_from": "idj-abc", "series_id": "s1",
            "url": url, "idj": True, "title": "测试剧"}


_SRC = {"id": "idj-abc", "name": "测试", "kind": "idj"}


# ---------------- 1. resolved 缓存+单飞+负缓存+403 ----------------

def test_resolved_cache_preset_then_main_play_once():
    calls = []

    def fake_play(source, vid, flag, series_id="", timeout=None):
        calls.append(vid)
        return {"streams": [{"url": "https://cdn.test/v.m3u8",
                             "headers": {"Referer": "https://src.test/"}}]}

    async def main():
        preset_copy = _idj_picked()          # preset 副本上 resolve
        assert await play_proxy._resolve_idj(preset_copy, timeout=8.0)
        main_picked = _idj_picked()          # main 重新 pick 同集
        assert await play_proxy._resolve_idj(main_picked)
        assert main_picked["url"] == "https://cdn.test/v.m3u8"
        assert main_picked["headers"]["Referer"] == "https://src.test/"
        assert main_picked["idj"] is False

    with patch.object(play_proxy, "_idj_source_for", return_value=_SRC), \
            patch.object(idjmod, "play", side_effect=fake_play):
        asyncio.run(main())
    assert calls == ["e1"]  # 同集 play 调用 = 1


def test_resolved_singleflight_concurrent():
    calls = []

    def fake_play(source, vid, flag, series_id="", timeout=None):
        calls.append(vid)
        time.sleep(0.05)
        return {"streams": [{"url": "https://cdn.test/v.m3u8"}]}

    async def main():
        a, b = _idj_picked(), _idj_picked()
        ok = await asyncio.gather(play_proxy._resolve_idj(a, timeout=8.0),
                                  play_proxy._resolve_idj(b))
        assert ok == [True, True]
        assert a["url"] == b["url"] == "https://cdn.test/v.m3u8"

    with patch.object(play_proxy, "_idj_source_for", return_value=_SRC), \
            patch.object(idjmod, "play", side_effect=fake_play):
        asyncio.run(main())
    assert calls == ["e1"]


def test_resolved_negative_cache_and_403_invalidate():
    calls = []
    state = {"mode": "empty"}

    def fake_play(source, vid, flag, series_id="", timeout=None):
        calls.append(vid)
        if state["mode"] == "empty":
            return {"streams": []}
        return {"streams": [{"url": f"https://cdn.test/{len(calls)}.m3u8"}]}

    async def main():
        assert not await play_proxy._resolve_idj(_idj_picked(), timeout=8.0)
        assert not await play_proxy._resolve_idj(_idj_picked())
        assert len(calls) == 1  # 负缓存挡住重复 play
        # 正缓存 403 失效重解
        play_proxy.clear_idj_resolved_cache()
        state["mode"] = "ok"
        picked = _idj_picked()
        assert await play_proxy._resolve_idj(picked)
        first_url = picked["url"]
        assert play_proxy.invalidate_idj_resolved(picked)
        assert play_proxy.restore_idj_unresolved(picked)
        assert picked["idj"] is True and picked["url"] == "e1"
        assert await play_proxy._resolve_idj(picked)
        assert picked["url"] != first_url

    with patch.object(play_proxy, "_idj_source_for", return_value=_SRC), \
            patch.object(idjmod, "play", side_effect=fake_play):
        asyncio.run(main())
    assert len(calls) == 3


def test_filter_probe_403_reresolves_once():
    targets = [{"line": "线1", "url": "e1", "idj": True,
                "play_from": "idj-a", "online_guid": "og1", "index": 0}]
    resolves = []

    async def fake_resolve(cand, timeout=None):
        resolves.append(cand.get("url"))
        if len(resolves) == 1:
            cand["url"] = "https://cdn.test/bad.m3u8"
            cand["_idj_orig"] = {"url": "e1", "play_from": "idj-a",
                                 "series_id": ""}
        else:
            cand["url"] = "https://cdn.test/good.m3u8"
        cand["idj"] = False
        cand["m3u8"] = True
        return True

    async def fake_probe(url, headers=None):
        hls_race._PROBE_LAST_STATUS[url] = 403 if "bad" in url else 200
        return "good" in url

    async def main():
        with patch.object(appmod, "_resolve_idj", new=fake_resolve), \
                patch.object(resolve_line, "_probe_playable_url",
                             new=fake_probe):
            kept = await hls_race._filter_idj_playable(targets)
        assert [t["line"] for t in kept] == ["线1"]

    asyncio.run(main())
    assert resolves == ["e1", "e1"]  # 403 后还原原始标识重解


# ---------------- 2. 菜单时长只读缓存、后台补 ----------------

def test_stream_list_duration_no_sync_wait_background_fill(monkeypatch):
    import config as configmod
    import store as storemod
    from store import episode_guid

    store = storemod.Store()
    monkeypatch.setattr(appmod, "store", store)
    monkeypatch.setattr(storemod, "store", store)
    monkeypatch.setattr(appmod.fnusersmod, "resolve",
                        lambda req: {"known": True, "guid": "admin",
                                     "is_admin": True})
    eps = [{"title": "第01集", "url": "https://lzi.test/v0.m3u8",
            "direct": True}]
    store.remember_merged([{
        "guid": "og-nodur", "title": "无时长剧", "year": "2026",
        "type_name": "电视剧", "poster": "", "overview": "",
        "score": "8", "actor": "", "director": "", "area": "",
        "remarks": "", "lines": {"lzi::lzm3u8": eps}}])
    appmod._PLAYLIST_CACHE.clear()
    fetches = []

    async def upstream(request):
        if request.url.path.endswith(".m3u8"):
            fetches.append(str(request.url))
            await asyncio.sleep(0.8)  # 慢清单：旧实现菜单要等满 2s/0.8s
            return httpx.Response(200, text=(
                "#EXTM3U\n#EXT-X-TARGETDURATION:11\n"
                "#EXTINF:10.0,\nseg0.ts\n#EXTINF:20.0,\nseg1.ts\n"
                "#EXT-X-ENDLIST\n"))
        return httpx.Response(200, json={"code": 0, "msg": "", "data": []})

    async def main():
        ext = httpx.AsyncClient(transport=httpx.MockTransport(upstream))
        appmod.app.state.ext = ext
        appmod.app.state.up = ext
        client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=appmod.app),
            base_url="http://fnmedia.test")
        eg = episode_guid("og-nodur", "", 0)
        t0 = time.monotonic()
        r = await client.get(f"/v/api/v1/stream/list/{eg}")
        elapsed = time.monotonic() - t0
        vs = r.json()["data"]["video_streams"]
        assert elapsed < 0.5, f"菜单仍同步等时长: {elapsed:.2f}s"
        assert vs[0].get("duration") == 0  # 未命中回 0
        await asyncio.sleep(1.2)  # 后台预热补时长
        r2 = await client.get(f"/v/api/v1/stream/list/{eg}")
        vs2 = r2.json()["data"]["video_streams"]
        assert vs2[0].get("duration") == 30
        await client.aclose()
        await ext.aclose()

    asyncio.run(main())
    assert len(fetches) == 1
    store.close()


# ---------------- 3. 浏览探活排除 idj/guoapp ----------------

def test_browse_probe_excludes_idj_guoapp(monkeypatch):
    monkeypatch.setattr(appmod.store, "get_title_by_guid",
                        lambda g: {"guid": g})
    cands = [
        {"line": "idj线", "url": "e1", "idj": True,
         "play_from": "idj-a", "online_guid": "og1", "index": 0},
        {"line": "guoapp线", "url": "e2", "idj": True,
         "play_from": "guoapp:mod1", "online_guid": "og1", "index": 0},
        {"line": "CMS线", "url": "https://cms.test/v.m3u8",
         "online_guid": "og1", "index": 0},
    ]
    monkeypatch.setattr(appmod, "_episode_candidates",
                        lambda picked: list(cands))
    monkeypatch.setattr(appmod, "_line_is_bad", lambda c: False)
    calls = []

    async def fake_probe(cand, request, build_hls=False):
        calls.append(cand["line"])
        return 0.2

    monkeypatch.setattr(appmod, "_probe_latency", fake_probe)
    asyncio.run(appmod._browse_probe_worker(["og1"], None))
    assert calls == ["CMS线"]  # sidecar 不被浏览探活占用
    assert linepredict.fastest("og1|0") == "CMS线"


# ---------------- 4. 验活整片入缓存 / Range 命中 / tee ----------------

def _seg_body(mg, url):
    return ("#EXTM3U\n#EXT-X-TARGETDURATION:4\n#EXTINF:4.0,\n"
            f"/v/media/online/{mg}/seg?u={appmod.b64e(url)}"
            "&line=%E7%BA%BF1&index=0\n#EXT-X-ENDLIST\n")


def test_verify_downloads_once_range_and_full_hit_cache(caplog):
    seg_url = "https://cdn.test/seg0.ts"
    body_bytes = b"G" + b"x" * 99999
    fetches = []

    def upstream(request):
        fetches.append(str(request.url))
        # stream= 保持未读流：content= 会预读，aiter_raw 抛 StreamConsumed
        return httpx.Response(200, stream=httpx.ByteStream(body_bytes),
                              headers={"content-type": "video/mp2t",
                                       "content-length": str(len(body_bytes))})

    picked = {"online_guid": "og1", "index": 0, "line": "线1",
              "media_guid": "mg1", "headers": {}}

    async def main():
        ext = httpx.AsyncClient(transport=httpx.MockTransport(upstream))
        appmod.app.state.ext = ext
        req = SimpleNamespace(state=SimpleNamespace(_play_mg="mg1"))
        with patch.object(appmod, "ext_client", lambda r=None: ext):
            assert await hls_race._verify_rewritten_first_seg(
                _seg_body("mg1", seg_url), req, picked)
            # 等后台续下完成入缓存
            for _ in range(100):
                if segprefetch.peek("mg1", seg_url):
                    break
                await asyncio.sleep(0.02)
            assert segprefetch.peek("mg1", seg_url) is not None
            assert len(fetches) == 1

            # Range 播放器命中切片，不回源、不消费
            def seg_req(range_hdr=None):
                headers = {"range": range_hdr} if range_hdr else {}
                scope = {"type": "http", "method": "GET",
                         "path": "/v/media/online/mg1/seg",
                         "query_string": (
                             f"u={appmod.b64e(seg_url)}"
                             "&line=%E7%BA%BF1&index=0").encode(),
                         "headers": [(k.encode(), v.encode())
                                     for k, v in headers.items()]}
                from starlette.requests import Request
                return Request(scope)

            with patch.object(appmod, "_await_pending_chart",
                              new=AsyncMock(return_value="")), \
                    patch.object(appmod, "_pick_episode",
                                 return_value=dict(picked)), \
                    patch.object(appmod, "_online_target_viewable",
                                 return_value=True), \
                    patch.object(appmod, "_viewer_ctx",
                                 return_value=SimpleNamespace()):
                with caplog.at_level(logging.INFO, logger="fnmedia.app"):
                    resp = await hls_race.hls_seg(
                        "mg1", seg_req("bytes=10-19"))
                assert resp.status_code == 206
                assert resp.body == body_bytes[10:20]
                assert resp.headers["content-range"] == \
                    f"bytes 10-19/{len(body_bytes)}"
                # 整片再拉仍命中（Range 没消费缓存）
                resp2 = await hls_race.hls_seg("mg1", seg_req())
                assert resp2.status_code == 200
                assert resp2.body == body_bytes
            assert len(fetches) == 1  # 净流量：整片只抓一遍
        await ext.aclose()

    asyncio.run(main())
    # 9. seg 分段日志不采样、带首字节与来源
    assert "play_stage kind=seg" in caplog.text
    assert "first_byte_ms=" in caplog.text
    assert "cache-range" in caplog.text


def test_seg_tee_join_streams_without_refetch():
    async def main():
        tee = hls_race._SegTee("mg1", "https://cdn.test/s.ts", 200,
                               {"content-type": "video/mp2t"}, 10,
                               None, {}, 4.0)
        tee.buf += b"01234"
        hls_race._SEG_TEE[("mg1", tee.url)] = tee

        async def pump():
            await asyncio.sleep(0.05)
            tee.buf += b"56789"
            tee.done = True
            tee.final_body = bytes(tee.buf)
            await tee._notify()

        task = asyncio.create_task(pump())
        req = SimpleNamespace(
            headers={"range": "bytes=0-"},
            query_params={}, method="GET",
            state=SimpleNamespace())
        resp = await hls_race._serve_seg_tee(
            tee, req, "mg1", tee.url, {}, {})
        chunks = [c async for c in resp.body_iterator]
        await task
        assert b"".join(chunks) == b"0123456789"
        assert resp.status_code == 206

    asyncio.run(main())


def test_parse_range_header():
    assert hls_race._parse_range_header("bytes=0-", 100) == (0, 99)
    assert hls_race._parse_range_header("bytes=10-19", 100) == (10, 19)
    assert hls_race._parse_range_header("bytes=-10", 100) == (90, 99)
    assert hls_race._parse_range_header("bytes=100-", 100) == \
        "unsatisfiable"
    assert hls_race._parse_range_header("bytes=0-999", 100) == (0, 99)
    assert hls_race._parse_range_header("garbage", 100) is None


# ---------------- 5. idj 慢线自动换线 ----------------

def _slow_setup():
    hls_race._LINE_SPEED["默认线"] = (50.0, hls_race._now())
    hls_race._remember_ep_bitrate(
        {"online_guid": "og1", "index": 0, "line": "默认线"}, 200.0)
    picked = {"online_guid": "og1", "index": 0, "line": "默认线",
              "idj": True, "title": "测试剧"}
    targets = [
        {"line": "默认线", "idj": True, "url": "e1"},
        {"line": "备选线", "idj": True, "url": "e2"},
        {"line": "网盘高清", "_pansou_manual": True, "url": ""},
    ]
    return picked, targets


def test_idj_slow_default_auto_switch_next_start():
    picked, targets = _slow_setup()
    chosen = hls_race.choose_idj_start_line(picked, targets)
    assert chosen["line"] == "备选线"
    # 下次起播复用自动选择（不重置、不横跳）
    assert hls_race.choose_idj_start_line(picked, targets)["line"] == \
        "备选线"
    reordered = hls_race.reorder_idj_start_targets(picked, list(targets))
    assert reordered[0]["line"] == "备选线"
    assert reordered[-1]["line"] == "网盘高清"


def test_idj_slow_hand_pick_and_explicit_respected():
    picked, targets = _slow_setup()
    # 显式选线不换
    assert hls_race.choose_idj_start_line(
        picked, targets, explicit_line="默认线") is None
    # 手切记录在有效期内不换走
    hls_race.note_idj_hand_pick("og1", 0, "默认线")
    assert hls_race.choose_idj_start_line(picked, targets) is None


def test_idj_not_slow_or_unknown_no_switch():
    picked, targets = _slow_setup()
    hls_race._LINE_SPEED["默认线"] = (150.0, hls_race._now())  # >= 码率一半
    assert hls_race.choose_idj_start_line(picked, targets) is None
    hls_race._LINE_SPEED.clear()  # 无实测不猜
    assert hls_race.choose_idj_start_line(picked, targets) is None


def test_idj_slow_candidate_known_slow_excluded_cooldown():
    picked, targets = _slow_setup()
    # 备选也已知慢 -> 无可换，保持默认
    hls_race._LINE_SPEED["备选线"] = (10.0, hls_race._now())
    hls_race._remember_ep_bitrate(
        {"online_guid": "og1", "index": 0, "line": "备选线"}, 200.0)
    assert hls_race.choose_idj_start_line(picked, targets) is None
    # 自动线变慢后冷却内不横跳（留在自动线）
    hls_race.clear_idj_slow_state()
    picked, targets = _slow_setup()
    assert hls_race.choose_idj_start_line(picked, targets)["line"] == \
        "备选线"
    hls_race._LINE_SPEED["备选线"] = (10.0, hls_race._now())
    hls_race._remember_ep_bitrate(
        {"online_guid": "og1", "index": 0, "line": "备选线"}, 200.0)
    targets.append({"line": "第三线", "idj": True, "url": "e3"})
    assert hls_race.choose_idj_start_line(picked, targets)["line"] == \
        "备选线"  # 冷却未过不跳第三线


def test_master_bandwidth_captured_as_bitrate():
    master = ("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1600000\n"
              "v.m3u8\n")
    assert hls_race._variant_bandwidth_bps(master) == 1600000

    async def main():
        responses = [
            SimpleNamespace(status_code=200, text=master),
            SimpleNamespace(status_code=200, text=(
                "#EXTM3U\n#EXTINF:4.0,\nseg.ts\n#EXT-X-ENDLIST\n")),
        ]

        async def fake_get(request, url, headers, tries=3, timeout=15.0,
                           deadline=None):
            return responses.pop(0)

        picked = {"online_guid": "og1", "index": 0, "line": "默认线"}
        with patch.object(appmod, "ext_get_retry", new=fake_get):
            text, _cur = await hls_race._fetch_playlist(
                None, "https://cdn.test/master.m3u8", {}, picked=picked)
        assert "#EXTINF" in text
        # 1.6Mbps = 195.3 KB/s
        assert abs(hls_race._ep_bitrate("og1", 0, "默认线")
                   - 1600000 / 8 / 1024) < 0.1

    asyncio.run(main())


# ---------------- 9. 阶段日志 ----------------

def test_play_stage_log_placeholder_and_segments(caplog):
    req = SimpleNamespace(state=SimpleNamespace(_play_stages={
        "resolve": 120.0, "resolve_n": 1, "playlist": 80.0,
        "playlist_n": 1, "verify": 30.0, "verify_n": 1}))
    with caplog.at_level(logging.INFO, logger="fnmedia.app"):
        hls_race._log_play_stage(
            "main", "mg1", {"line": "线1", "index": 2}, req,
            placeholder=True, total_ms=2400, first_byte_ms=2400,
            outcome="200")
    text = caplog.text
    assert "play_stage kind=main" in text
    assert "placeholder=1" in text
    assert "resolve_ms=120" in text
    assert "playlist_ms=80" in text
    assert "verify_ms=30" in text
    assert "first_byte_ms=2400" in text


def test_preset_placeholder_stage_and_access_log_not_sampled(caplog):
    async def main():
        client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=appmod.app),
            base_url="http://fnmedia.test")
        with caplog.at_level(logging.INFO, logger="fnmedia.app"):
            r = await client.get(
                "/v/media/online/no-such-mg/preset.m3u8?index=0&ph=1")
        assert r.status_code == 200
        assert r.headers.get("X-fnmedia-Placeholder") == "1"
        await client.aclose()

    asyncio.run(main())
    assert "play_stage kind=preset" in caplog.text
    assert "placeholder=1" in caplog.text
