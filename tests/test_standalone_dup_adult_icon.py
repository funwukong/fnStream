"""修 bug「已删除账户仍显示」配套批次回归：

- 「独立库双线路重复显示」：示例插件 4kav detail 给 4K/1080P 两条
  清晰度线（同集表），线路墙按线名分组出两张重复卡；应按来源
  分组一张卡，线路在详情/播放切换。独立库列表同名多线路条目
  合并为一张卡、线路并入。
- 「非成人guoapp独立库误加18+图标」：内容没标记 18+ 不带 🔞；
  manifest 显式 adult=false 不能被目录 adult=true 覆盖。
"""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app as appmod
import catalog as catalogmod
import client as clientmod
import idj as idjmod


def _brief(lines):
    return {"guid": "og-4kav", "title": "示例片", "year": "2024",
            "type_name": "电影", "poster": "", "overview": "",
            "remarks": "", "online_id": "idj-4kav:/movie/x/",
            "locator": {"kind": "idj", "source_id": "idj-4kav",
                        "loaded_at": 1},
            "lines": lines}


def test_line_wall_merges_quality_lines_of_same_source():
    lines = {"4K": [{"title": "正片", "url": "e1", "direct": True,
                     "idj": True, "play_from": "idj-4kav"}],
             "1080P": [{"title": "正片", "url": "e1", "direct": True,
                        "idj": True, "play_from": "idj-4kav"}]}
    b = _brief(lines)
    targets = [{"line": "4K", "url": "e1", "m3u8": False,
                "resolve": False, "play_from": "idj-4kav"},
               {"line": "1080P", "url": "e1", "m3u8": False,
                "resolve": False, "play_from": "idj-4kav"}]
    with patch.object(appmod.store, "get_title_by_guid", return_value=b), \
            patch.object(appmod.store, "target_lines", return_value=targets), \
            patch.object(appmod.history, "resume_episode",
                         return_value=(None, 0)):
        resp = asyncio.run(appmod._vod_line_folder(
            "og-4kav", {}, clientmod.Client(kind="web")))
    data = json.loads(resp.body)["data"]
    assert data["total"] == 1
    assert len(data["list"]) == 1
    # 卡名是来源名，不是清晰度线名
    assert not data["list"][0]["title"].startswith(("4K｜", "1080P｜"))
    # 两条线路仍在 brief 里，详情/播放可切换
    assert set(b["lines"]) == {"4K", "1080P"}


def test_standalone_duplicates_merge_lines_one_card():
    a = {"guid": "a", "title": "同一部", "year": "", "type_name": "电影",
         "catalog_cat": "movie", "catalog_source": "src",
         "lines": {"线1": [{"url": "u1"}]}}
    b = {"guid": "b", "title": "同一部", "year": "2024",
         "type_name": "电影", "catalog_cat": "uhd",
         "catalog_source": "src", "lines": {"线2": [{"url": "u2"}]}}
    remake = {"guid": "c", "title": "同一部", "year": "1999",
              "type_name": "电影", "catalog_cat": "movie",
              "lines": {"线1": [{"url": "u3"}]}}
    out = catalogmod.Catalog._merge_standalone_duplicates([a, b, remake])
    assert [x["guid"] for x in out] == ["a", "c"]
    assert set(out[0]["lines"]) == {"线1", "线2"}
    assert out[0]["year"] == "2024"


def test_manifest_explicit_non_adult_not_overridden_by_catalog():
    typ, adult = idjmod._resolve_type_adult(
        {"type": "video", "adult": False}, "video", True)
    assert adult is False
    # manifest 没写 adult 时目录回退仍生效
    _, adult2 = idjmod._resolve_type_adult({"type": "video"}, "video", True)
    assert adult2 is True
    _, adult3 = idjmod._resolve_type_adult(
        {"type": "video", "adult": True}, "video", False)
    assert adult3 is True


def test_adfilter_status_shows_builtin_rules():
    """修 bug「去广告规则入口消失」：没导入订阅规则时状态接口也须
    给出内置生效规则组，管理页不再显示「尚无规则」。"""
    import admin_api
    resp = asyncio.run(admin_api.ext_adfilter_status())
    d = resp["data"]
    assert d["builtin_groups"] > 0
    assert d["rule_groups"] >= d["builtin_groups"]
    assert len(d["groups"]) == d["rule_groups"]
    assert any(g["source"] == "内置" for g in d["groups"])


def test_standalone_icon_only_for_adult_content():
    non_adult = {"id": "idj-x", "name": "普通影视", "kind": "idj",
                 "engine": "guoapp", "adult": False}
    adult = dict(non_adult, id="idj-y", name="成人影视", adult=True,
                 manifest_adult=True)
    with patch.object(idjmod, "content_adult_for_key", return_value=None):
        assert "🔞" not in appmod.standalone_lib_name(non_adult)
        assert appmod.standalone_lib_name(adult).startswith("🔞")
        # 严格版：只有 adult 业务值、无 manifest 标记不带图标
        assert "🔞" not in appmod.standalone_lib_name(
            dict(adult, manifest_adult=None))
    # 存量 config 行误标 adult=true、manifest 显式 false：不带图标
    stale = dict(non_adult, adult=True)
    with patch.object(idjmod, "content_adult_for_key", return_value=False):
        assert "🔞" not in appmod.standalone_lib_name(stale)
