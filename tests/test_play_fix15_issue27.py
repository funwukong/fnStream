"""issue#27 1-5 包回归：集数/可播口径、播放懒加载、guid 校验、
miss 日志、低风险止血。全部 mock，不发真实网络。"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import inject as inj
import providers
import store as storemod


def _brief(lines, guid="g1"):
    return {"guid": guid, "online_id": "cms-a:9", "title": "测试剧",
            "type_name": "国产剧", "year": "2026", "poster": "",
            "overview": "", "remarks": "更新至40集", "score": "",
            "actor": "", "director": "", "area": "", "duration": 0,
            "lines": lines,
            "locator": {"origins": [{"source_id": "cms-a", "vod_id": "9"}]}}


def _store(tmp_path, monkeypatch):
    st = storemod.Store()
    st._state = tmp_path / "titles.json"
    monkeypatch.setattr(storemod, "store", st)
    return st


# ---- 1 集数/可播口径 + direct 判定扩围 ----

def test_parse_play_vodplay_and_media_shapes():
    out = providers._parse_play(
        "线A$$$线B$$$线C", "",
        "第1集$https://a.test/vodplay/123-1-1.html#"
        "第2集$https://a.test/vodplay/123-1-2.html$$$"
        "第1集$https://cdn.test/1.mpd#第2集$https://cdn.test/2.webm#"
        "第3集$https://cdn.test/3.mov$$$"
        "第1集$https://cdn.test/hls/m3u8?token=x#"
        "第2集$https://a.test/share/abc123",
        "")
    assert [e.resolve for e in out["线A"]] == [True, True]
    assert [e.direct for e in out["线B"]] == [True, True, True]
    assert out["线C"][0].direct is True
    assert out["线C"][1].resolve is True


def test_ep_count_playable_only_and_legacy_shape():
    legacy = [{"title": f"第{i}集", "direct": False, "resolve": False,
               "url": f"https://a.test/vodplay/9-1-{i}.html"}
              for i in range(1, 41)]
    dead = [{"title": "图", "direct": False, "resolve": False,
             "url": "https://a.test/poster.jpg"}]
    b = _brief({"线A": legacy, "线B": dead})
    assert inj._ep_count(b) == 40
    assert providers.brief_max_eps(b["lines"]) == 40


def test_legacy_vodplay_indexed_and_resolvable(tmp_path, monkeypatch):
    st = _store(tmp_path, monkeypatch)
    legacy = [{"title": f"第{i}集", "direct": False, "resolve": False,
               "url": f"https://a.test/vodplay/9-1-{i}.html"}
              for i in range(1, 41)]
    st.remember_merged([_brief({"cms-a::线A": legacy})])
    assert st.episode_count("g1") == 40
    target = st.resolve_episode("g1", "cms-a::线A", 39)
    assert target and target["resolve"] is True and target["index"] == 39
    eg = storemod.episode_guid("g1", "", 39)
    assert st.get_episode(eg) is not None


# ---- 3 media_guid 组合 + 线路名 | ----

def test_media_guid_all_line_combos(tmp_path, monkeypatch):
    st = _store(tmp_path, monkeypatch)
    short = [{"title": "第1集", "direct": True,
              "url": "https://cdn.test/s1.m3u8"}]
    long_ = [{"title": f"第{i}集", "direct": True,
              "url": f"https://cdn.test/{i}.m3u8"} for i in range(1, 11)]
    st.remember_merged([_brief({"短线": short, "长线": long_})])
    eg = storemod.episode_guid("g1", "", 9)
    # 短线第10集组合此前不在索引：现在回落默认/长线可解析
    target = st.resolve_media_guid(storemod.ep_media_guid(eg, "短线"))
    assert target and target["index"] == 9


def test_line_guid_pipe_in_line_name():
    import app  # noqa: F401  先导入 app 防循环导入
    import item_routes as ir
    g = ir._line_item_guid("og123", "源::线|A|B", 7)
    assert ir._parse_line_item_guid(g) == ("og123", "源::线|A|B", 7)
    sg = ir._line_season_guid("og123", "线|X", 2)
    assert ir._parse_line_season_guid(sg) == ("og123", "线|X", 2)


def test_normalize_line_index(tmp_path, monkeypatch):
    st = _store(tmp_path, monkeypatch)
    short = [{"title": "第1集", "direct": True, "url": "https://c/s.m3u8"}]
    long_ = [{"title": f"第{i}集", "direct": True,
              "url": f"https://c/{i}.m3u8"} for i in range(1, 11)]
    st.remember_merged([_brief({"短线": short, "长线": long_})])
    import app
    monkeypatch.setattr(app, "store", st)
    import item_routes as ir
    assert ir._normalize_line_index("g1", "短线", 9) == ("长线", 9)
    assert ir._normalize_line_index("g1", "长线", 99) == ("长线", 9)
    assert ir._normalize_line_index("g1", "长线", 3) == ("长线", 3)


# ---- 2 播放懒加载兜底 + 4 miss 日志 ----

def test_ensure_playable_detail_lazy_loads(tmp_path, monkeypatch):
    st = _store(tmp_path, monkeypatch)
    one = [{"title": "第1集", "direct": True, "url": "https://c/1.m3u8"}]
    st.remember_merged([_brief({"cms-a::线A": one})])
    import app
    monkeypatch.setattr(app, "store", st)
    import item_routes as ir
    calls = []

    async def fake_ensure(guid):
        calls.append(guid)
        full = [{"title": f"第{i}集", "direct": True,
                 "url": f"https://c/{i}.m3u8"} for i in range(1, 41)]
        st.remember_merged([_brief({"cms-a::线A": full})])
        return st.get_title_by_guid(guid)

    monkeypatch.setattr(ir, "_ensure_title_detail", fake_ensure)
    monkeypatch.setattr(app, "_ensure_title_detail", fake_ensure,
                        raising=False)
    # 线路卡指向第40集：当前只有1集 -> 触发懒加载
    g = ir._line_item_guid("g1", "cms-a::线A", 39)
    brief = asyncio.run(ir._ensure_playable_detail(g))
    assert calls == ["g1"] and brief is not None
    assert st.get_episode(storemod.episode_guid("g1", "", 39))
    # 已可播：不再触发
    calls.clear()
    asyncio.run(ir._ensure_playable_detail(g))
    assert calls == []


def test_log_play_miss_fields(tmp_path, monkeypatch, caplog):
    st = _store(tmp_path, monkeypatch)
    one = [{"title": "第1集", "direct": True, "url": "https://c/1.m3u8"}]
    st.remember_merged([_brief({"线A": one})])
    import app
    monkeypatch.setattr(app, "store", st)
    import item_routes as ir
    g = ir._line_item_guid("g1", "线A", 39)
    with caplog.at_level("WARNING"):
        ir._log_play_miss("play/info", g, "line_item_unresolved")
    text = caplog.text
    assert "play miss" in text and "entry=play/info" in text
    assert "og=g1" in text and "index=39" in text
    assert "ep_index_hit=False" in text


# ---- 5 止血包 ----

def test_item_list_cache_byte_cap_and_waiters():
    import app  # noqa: F401
    import item_routes as ir
    ir._ITEM_LIST_CACHE.clear()
    ir._ITEM_LIST_WAITERS.clear()
    assert ir._ITEM_LIST_CACHE_MAX_BYTES == 32 * 1024 * 1024
    src = Path(ir.__file__).read_text(encoding="utf-8")
    assert "_ITEM_LIST_WAITERS.pop(key, None)" in src


def test_poster_refill_circuit_delay_aligned():
    import poster_serve
    src = Path(poster_serve.__file__).read_text(encoding="utf-8")
    # 合并口径：回填跨熔断冷却等待（circuit_remaining）而非固定 17s
    assert "circuit_remaining(host)" in src


def test_foreground_lag_rate_limited():
    import foreground as fg
    src = Path(fg.__file__).read_text(encoding="utf-8")
    assert "_LAG_WARN_MIN_INTERVAL_S = 10.0" in src
    assert "_lag_suppressed" in src


def test_bounded_maps():
    import catalog_routes
    catalog_routes._DEAD_SOURCE.clear()
    results = {f"s{i}": [0, 9] for i in range(2100)}
    catalog_routes._dead_source_note_round(results)
    assert len(catalog_routes._DEAD_SOURCE) <= 2048
    catalog_routes._DEAD_SOURCE.clear()
    src = Path("proxy/item_routes.py").read_text(encoding="utf-8") \
        if Path("proxy/item_routes.py").exists() else ""
    if src:
        assert "while len(_XLIB_EP_MAP) > 20000" in src
        assert "def _pending_chart_put" in src


def test_blocked_single_snapshot_get_page():
    import catalog_dense
    src = Path(catalog_dense.__file__).read_text(encoding="utf-8")
    body = src.split("async def get_page")[1].split("def cached_page")[0]
    assert body.count("blocked_source_ids()") == 1
