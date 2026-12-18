"""2026-12-17 清单批次回归：严格版 18 图标 / 4kav 双线选线 /
TMDB 保存与相似度 / 海报多候选 / 直播台标兜底别名。"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as appmod
import catalog as catalogmod
import idj as idjmod
import inject as inj
import poster_proxy
import store as storemod
import tmdb_client
import zhibo


def test_strict_icon_only_manifest_adult_true():
    base = {"id": "idj-x", "name": "4KVM影视", "kind": "idj",
            "adult": True}  # 订阅标注/手动开关不带图标
    with patch.object(idjmod, "content_adult_for_key", return_value=None):
        assert "🔞" not in appmod.standalone_lib_name(base)
    with patch.object(idjmod, "content_adult_for_key", return_value=True):
        assert appmod.standalone_lib_name(base).startswith("🔞")
    # config 行 manifest_adult=True 直接带；False/None 不带
    assert appmod.standalone_lib_name(
        dict(base, manifest_adult=True)).startswith("🔞")
    with patch.object(idjmod, "content_adult_for_key", return_value=False):
        assert "🔞" not in appmod.standalone_lib_name(
            dict(base, manifest_adult=False))
    # CMS 手动限制级保留
    cms = {"id": "cms", "name": "限制级", "kind": "", "adult": True}
    assert appmod.standalone_lib_name(cms).startswith("🔞")


def test_site_for_stores_tri_state_manifest_adult():
    for manifest, want in (({"adult": True}, True),
                           ({"adult": False}, False),
                           ({}, None)):
        site = idjmod._site_for(
            dict(manifest, id="p", entry="main.js"), "src", "k",
            fallback_adult=True)
        assert site["manifest_adult"] is want
        assert site["adult"] is (want if want is not None else True)


def _store_with_4kav():
    st = storemod.Store.__new__(storemod.Store)
    brief = {"guid": "g1", "title": "示例", "lines": {
        "4K": [{"title": "正片", "url": "e1", "idj": True,
                "play_from": "idj-4kav", "series_id": "s1"}],
        "1080P": [{"title": "正片", "url": "e1", "idj": True,
                   "play_from": "idj-4kav", "series_id": "s1"}]}}
    st._titles = {"g1": brief}
    st.best_line = lambda og: "4K"
    st._direct_eps = lambda b, ln: b["lines"][ln]
    return st


def test_target_lines_keep_both_idj_quality_lines():
    # 端到端不 mock target_lines：同 eid 双线都保留
    rows = _store_with_4kav().target_lines(
        {"online_guid": "g1", "index": 0})
    assert [r["line"] for r in rows] == ["4K", "1080P"]
    assert all(r["idj"] for r in rows)


def test_line_choices_menu_shows_quality_labels():
    st = _store_with_4kav()
    with patch.object(appmod, "store", st), \
            patch.object(appmod, "_pansou_available", return_value=False):
        import play_proxy
        with patch.object(play_proxy, "_pansou_available",
                          return_value=False, create=True):
            choices = appmod._line_choices(
                {"online_guid": "g1", "index": 0, "line": "4K"})
    assert [c["label"] for c in choices] == ["4K", "1080P"]


def test_tmdb_title_similarity_rejects_mismatch():
    assert tmdb_client._title_score(
        "花束般的恋爱", {"title": "花束般的恋爱"}) == 1.0
    assert tmdb_client._title_score(
        "超强BBC媚黑荡妇", {"title": "美国往事"}) < 0.55


def test_poster_token_carries_candidates():
    path = inj._poster("https://a.example/p.jpg",
                       ["https://a.example/p.jpg",
                        "https://b.example/p.jpg"])
    tok = path[len("/online/"):-len(".jpg")]
    url, _pan, _grade, cands = poster_proxy._decode_poster_tok(tok)
    assert url == "https://a.example/p.jpg"
    assert cands == ["https://b.example/p.jpg"]


def test_catalog_merge_keeps_poster_candidates():
    kept = {"guid": "a", "poster": "https://dead.example/p.jpg",
            "lines": {"线1": [{"url": "u1"}]}}
    dup = {"guid": "b", "poster": "https://good.example/p.jpg",
           "lines": {"线2": [{"url": "u2"}]}}
    catalogmod.Catalog._merge_brief_lines(kept, dup)
    assert kept["poster_candidates"] == [
        "https://dead.example/p.jpg", "https://good.example/p.jpg"]


def test_zhibo_logo_alias_keys():
    assert zhibo._meta_key("澳門蓮花") == zhibo._meta_key("澳门莲花")
    assert zhibo._meta_key("HOYTV78") == zhibo._meta_key("HOY78")
    assert zhibo._meta_key("澳門體育") == zhibo._meta_key("澳门体育")
    # 不跨台：北京卫视 != 北京台
    assert zhibo._meta_key("北京卫视") != zhibo._meta_key("北京台")
