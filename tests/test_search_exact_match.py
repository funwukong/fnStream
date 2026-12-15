"""完整剧名搜索召回：碎片只走本地、整词才在线、精确优先、漏召回有界补搜。

真机现象：输入完整剧名搜不到该剧，列表里只有“第一个字的联想结果”。
根因链：
  1. 原生搜索框逐字请求，单个汉字也按“整词”扇出 8 路在线聚合，
     每次按键占满并发，用户敲完整名的那一次被挤到预算耗尽；
  2. 全局搜索走 fast_only，真正的正片常在 spider/drpy 等慢源里；
  3. search_all 早返回（25 条）会把慢源取消，快源先回的同首字条目胜出。

本文件锁定修复后的契约（全部进程内、假源，不碰网络与飞牛）：
  - ``_query_kind``：单字/拼音碎片 = fragment，整词 = full；
  - ``_match_rank`` / ``_rank_briefs``：完全同名 → 包含 → 其他，稳定排序；
  - ``online_search``：快源命中不补搜；漏召回时只补一轮慢源（有界预算）；
  - ``store.search_titles``：零网络兜底，完全同名排最前。
"""
from __future__ import annotations

import asyncio
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as appmod
import store as storemod


def _brief(guid: str, title: str, year: str = "") -> dict:
    """最小可用 brief：带一条线路与类型，libfilter 能算出可打开的库键。"""
    return {"guid": guid, "title": title, "year": year, "type_name": "电影",
            "online_id": f"p:{guid}", "lines": {f"p::{guid}": []}}


def _ctx():
    return SimpleNamespace(user={"known": True, "guid": "u-test"},
                           can_open_key=lambda key: True)


def _card(brief: dict) -> dict:
    return {"guid": brief["guid"], "title": brief["title"]}


# ---------------------------------------------------------------- 查询形态

def test_query_kind_fragment_vs_full():
    kind = appmod._query_kind
    assert kind("") == "empty"
    assert kind("   ") == "empty"
    # 单个汉字 / 单个字符 / 未上屏拼音：只可能是首字联想
    assert kind("庆") == "fragment"
    assert kind("q") == "fragment"
    assert kind("gan't") == "fragment"
    assert kind("ab") == "fragment"
    assert kind("abc") == "fragment"
    assert kind("a b") == "fragment"
    # 两个汉字起才可能是完整片名
    assert kind("庆余") == "full"
    assert kind("庆余年") == "full"
    assert kind("JOJO") == "full"
    assert kind("ab cd") == "full"
    assert kind("甄嬛传 第1季") == "full"


def test_should_online_only_for_full_queries():
    assert appmod._should_online("庆") is False
    assert appmod._should_online("") is False
    assert appmod._should_online("庆余年") is True


# ---------------------------------------------------------------- 匹配排序

def test_match_rank_exact_then_contains():
    rank = appmod._match_rank
    assert rank("庆余年", "庆余年") == 0
    assert rank("庆余年 第二季", "庆余年") == 1
    assert rank("爱情公寓", "庆余年") == 2
    # 空白/标点/年份尾缀归一后仍算完全同名
    assert rank(" 庆余年 ", "庆余年") == 0
    assert rank("庆余年(2019)", "庆余年") == 0
    assert rank("", "庆余年") == 2
    assert rank("庆余年", "") == 2


def test_rank_briefs_keeps_stable_order_within_rank():
    briefs = [{"guid": "a", "title": "爱情公寓"},
              {"guid": "b", "title": "庆余年 第二季"},
              {"guid": "c", "title": "庆余年"},
              {"guid": "d", "title": "庆余年2"}]
    out = [b["guid"] for b in appmod._rank_briefs(briefs, "庆余年")]
    assert out == ["c", "b", "d"]
    # 空词不动原顺序
    assert [b["guid"] for b in appmod._rank_briefs(briefs, "")] == \
        ["a", "b", "c", "d"]


def test_search_rank_filters_unrelated_han_character_overlap():
    import search_rank

    rows = [{"title": "庆余年", "year": "2019", "type_name": "电视剧"},
            {"title": "庆余年 第二季", "year": "2024", "type_name": "电视剧"},
            {"title": "爱情公寓", "year": "2010", "type_name": "电视剧"}]
    assert [row["title"] for row in search_rank.rank(rows, "庆余年")] == [
        "庆余年", "庆余年 第二季"]
    dated = [{"title": "孤城", "year": "2020", "type_name": "电视剧"},
             {"title": "孤城", "year": "2024", "type_name": "电影"}]
    assert search_rank.rank(dated, "孤城 2024")[0]["year"] == "2024"
    assert search_rank.rank(dated, "孤城 2024电影")[0]["type_name"] == "电影"
    assert search_rank.rank([{"title": "戰龍", "alias": "战龙", "type_name": "电影"}],
                            "战龙")
    assert search_rank.rank(rows, "  ") == rows


def test_has_title_match_threshold():
    briefs = [_brief("g1", "爱情公寓")]
    assert appmod._has_title_match(briefs, "庆余年") is False
    assert appmod._has_title_match(briefs, "爱情") is True
    assert appmod._has_title_match([], "庆余年") is False


def test_card_title_strips_tag_and_suffix():
    with patch.object(appmod.inj, "ONLINE_TAG", "【在线】"):
        assert appmod._card_title({"title": "【在线】庆余年 · 全46集"}) == "庆余年"
        assert appmod._card_title({"title": "庆余年"}) == "庆余年"
        assert appmod._cards_have_match(
            [{"title": "【在线】庆余年"}], "庆余年") is True
        assert appmod._cards_have_match(
            [{"title": "【在线】爱情公寓"}], "庆余年") is False


# ---------------------------------------------------------------- 合并去重

def test_merge_briefs_dedupes_by_title_year_and_merges_lines():
    saved = []
    fake_store = SimpleNamespace(
        remember_merged=lambda bs: saved.append(list(bs)) or bs)
    base = [{"guid": "g1", "title": "庆余年", "year": "2019",
             "lines": {"A::1": ["ep"]}}]
    extra = [{"guid": "g2", "title": "庆余年", "year": "2019",
              "lines": {"B::2": ["ep"]}},
             {"guid": "g3", "title": "庆余年 第二季", "year": "2024",
              "lines": {"C::3": ["ep"]}}]
    with patch.object(appmod, "store", fake_store):
        out = appmod._merge_briefs(base, extra)
    # 同(规范片名, 年份) 合并成一条并并线路；不同季单独保留
    assert [b["guid"] for b in out] == ["g1", "g3"]
    assert set(out[0]["lines"]) == {"A::1", "B::2"}
    # 原 brief（可能是聚合缓存里的浅拷贝）不被写回慢源线路
    assert set(base[0]["lines"]) == {"A::1"}
    assert saved and len(saved[0]) == 2


# ---------------------------------------------------------------- 在线搜索补搜

def _run_online_search(fast, slow, *, timeout=None, fast_only=True,
                       rescue=True, slow_exc=None):
    """跑一次 online_search：假聚合按 fast_only 返回不同源集合。"""
    calls = []

    async def fake_agg(keyword, maxn=None, fast_only=False, timeout=None, **kw):
        calls.append({"fast_only": fast_only,
                      "exclude_fast": bool(kw.get("exclude_fast")),
                      "timeout": timeout})
        await asyncio.sleep(0.01)
        if not fast_only and slow_exc is not None:
            raise slow_exc
        return [dict(b) for b in (fast if fast_only else slow)]

    with patch.object(appmod, "_aggregate_briefs", fake_agg), \
            patch.object(appmod, "_viewer_ctx", lambda request: _ctx()), \
            patch.object(appmod, "_search_card", _card):
        out = asyncio.run(appmod.online_search(
            "庆余年", None, timeout=timeout, fast_only=fast_only,
            rescue=rescue))
    return calls, [c["guid"] for c in out]


def test_online_search_exact_hit_skips_rescue():
    calls, guids = _run_online_search(
        [_brief("g1", "庆余年"), _brief("g2", "爱情公寓")], [])
    assert [c["fast_only"] for c in calls] == [True]
    assert guids == ["g1"]


def test_online_search_rescues_slow_sources_on_miss():
    calls, guids = _run_online_search(
        [_brief("g2", "爱情公寓")], [_brief("g3", "庆余年")])
    assert len(calls) == 2
    assert calls[0]["fast_only"] is True and not calls[0]["exclude_fast"]
    assert calls[1]["fast_only"] is False and calls[1]["exclude_fast"] is True
    assert calls[1]["timeout"] is not None
    assert calls[1]["timeout"] <= appmod._SEARCH_RESCUE_BUDGET
    # 补搜到的正片排在模糊结果前面
    assert guids == ["g3"]


def test_online_search_contains_hit_skips_rescue():
    calls, guids = _run_online_search([_brief("g2", "庆余年 第二季")], [])
    assert len(calls) == 1
    assert guids == ["g2"]


def test_online_search_skips_rescue_when_budget_short():
    calls, _ = _run_online_search([_brief("g2", "爱情公寓")],
                                  [_brief("g3", "庆余年")], timeout=0.05)
    assert len(calls) == 1


def test_online_search_rescue_can_be_disabled():
    calls, guids = _run_online_search([_brief("g2", "爱情公寓")],
                                      [_brief("g3", "庆余年")], rescue=False)
    assert len(calls) == 1
    assert guids == []


def test_online_search_media_library_never_rescues():
    calls, _ = _run_online_search([_brief("g2", "爱情公寓")],
                                  [_brief("g3", "庆余年")], fast_only=False)
    assert len(calls) == 1


def test_online_search_rescue_error_falls_back_to_fast_results():
    calls, guids = _run_online_search([_brief("g2", "爱情公寓")], [],
                                      slow_exc=RuntimeError("boom"))
    assert len(calls) == 2
    assert guids == []


# ---------------------------------------------------------------- 本地兜底

def test_store_search_titles_exact_first():
    with tempfile.TemporaryDirectory() as td, \
            patch.object(storemod, "_STATE", Path(td) / "titles.json"):
        st = storemod.Store()
        try:
            st.remember_merged([
                _brief("g1", "庆余年"),
                _brief("g2", "庆余年 第二季"),
                _brief("g3", "爱情公寓"),
            ])
            assert [b["guid"] for b in st.search_titles("庆余年")] == \
                ["g1", "g2"]
            assert [b["guid"] for b in st.search_titles("庆余年", limit=1)] == \
                ["g1"]
            assert st.search_titles("") == []
            assert st.search_titles("不存在") == []
        finally:
            st.close()


def test_augment_cached_titles_prepends_and_dedupes():
    cached = [_brief("g9", "庆余年"), _brief("g2", "爱情公寓")]
    fake_store = SimpleNamespace(
        search_titles=lambda q, limit=40: list(cached))
    cards = [{"guid": "g2", "title": "爱情公寓"}]
    with patch.object(appmod, "store", fake_store), \
            patch.object(appmod, "_viewer_ctx", lambda request: _ctx()), \
            patch.object(appmod, "_search_card", _card):
        out = appmod._augment_cached_titles("庆余年", cards, None)
    assert [c["guid"] for c in out] == ["g9", "g2"]


def test_augment_cached_titles_no_hit_returns_original():
    fake_store = SimpleNamespace(search_titles=lambda q, limit=40: [])
    cards = [{"guid": "g2", "title": "爱情公寓"}]
    with patch.object(appmod, "store", fake_store), \
            patch.object(appmod, "_viewer_ctx", lambda request: _ctx()), \
            patch.object(appmod, "_search_card", _card):
        out = appmod._augment_cached_titles("庆余年", cards, None)
    assert out is cards
