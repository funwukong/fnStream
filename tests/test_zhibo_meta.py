"""台标/EPG 兜底索引 + 测试频道分类回归。

修 bug「订阅测试频道无法在测试频道类别显示」与
「电视直播库无台标/无节目单」（myTVlogo + mickophoenix/epg
运行时拉取索引，资产不打进包）。
"""
import gzip
import time
from datetime import datetime, timedelta, timezone

import pytest

import zhibo
from config import config

_KEYS = ("zhibo_enabled", "zhibo_hide_dead", "zhibo_subscriptions",
         "zhibo_categories", "zhibo_categories_v2",
         "zhibo_hidden_categories", "zhibo_selected_categories",
         "zhibo_groups_v3_migrated")


@pytest.fixture(autouse=True)
def _fresh(tmp_path, monkeypatch):
    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path))
    monkeypatch.setattr(zhibo, "_schedule_meta_refresh", lambda: None)
    zhibo._reset_for_test()
    import copy
    snap = {k: copy.deepcopy(config.read(k)) for k in _KEYS}
    config.save({"zhibo_enabled": True, "zhibo_hide_dead": False,
                 "zhibo_subscriptions": [],
                 "zhibo_categories": list(zhibo.CATEGORIES),
                 "zhibo_categories_v2": True})
    yield
    config.save(snap)
    zhibo._reset_for_test()


M3U = """#EXTM3U
#EXTINF:-1 group-title="测试频道",XXL
http://a.example/xxl.m3u8
#EXTINF:-1 group-title="測試頻道_0799",Playboy TV
http://a.example/pb.m3u8
#EXTINF:-1 group-title="Sport系列",XXL
http://a.example/xxl2.m3u8
#EXTINF:-1 group-title="港澳台",凤凰中文
http://a.example/fh.m3u8
#EXTINF:-1 group-title="央视",CCTV-1
http://a.example/cctv1.m3u8
"""


def _refresh(fetcher):
    result = {"skipped": "busy"}
    for _ in range(60):
        result = zhibo.refresh_meta(fetcher=fetcher, force=True)
        if result.get("skipped") != "busy":
            break
        time.sleep(0.5)
    return result


def _add_m3u():
    zhibo.add_subscription(
        "https://sub.example/live.m3u",
        fetcher=lambda url: M3U)
    # 新分组默认未勾选：模拟用户勾选全部实际分组。
    names = []
    for r in zhibo._pool_snapshot()["rows"]:
        for g in r.get("_actual_groups") or [""]:
            if g not in names and not zhibo._is_adult_group(g):
                names.append(g)
    config.save({"zhibo_selected_categories": names,
                 "zhibo_groups_v3_migrated": True,
                 "zhibo_hidden_categories": []})


def test_test_channel_group_shows_in_test_category():
    """测试实际分组默认未勾；勾选全部实际分组后原样显示。"""
    _add_m3u()  # helper 只勾普通分组
    names = [r["name"] for r in zhibo.channels()]
    assert "XXL" not in names
    assert not any("Playboy" in n for n in names)
    cats = {c["name"]: c for c in zhibo.status()["categories"]}
    # 实际分组原样：测试频道/測試頻道_0799/Sport系列/港澳台/央视。
    assert cats["测试频道"]["channels"] == 1
    assert cats["測試頻道_0799"]["channels"] == 1
    assert cats["测试频道"]["enabled"] is False
    assert "18频道" not in cats
    assert zhibo.status()["categories"][0]["name"] == "央视"
    # XXL 多分组（测试频道+Sport系列）两组都勾才显示。
    config.save({"zhibo_selected_categories":
                 list(config.read("zhibo_selected_categories"))
                 + ["测试频道"]})
    names = [r["name"] for r in zhibo.channels()]
    assert "XXL" in names  # Sport系列已勾、测试频道刚勾
    assert not any("Playboy" in n for n in names)  # 其组未勾
    config.save({"zhibo_selected_categories":
                 list(config.read("zhibo_selected_categories"))
                 + ["測試頻道_0799"]})
    rows = {r["name"]: r for r in zhibo.channels()}
    assert rows["XXL"]["_dyn_category"] == "Sport系列"  # 主分组非测试组
    playboy = next(r for r in rows.values() if "Playboy" in r["name"])
    assert playboy["_dyn_category"] == "測試頻道_0799"


def test_test_channel_hidden_until_checked_and_label_config():
    _add_m3u()
    config.save({"zhibo_selected_categories": ["港澳台", "央视"]})
    names = [r["name"] for r in zhibo.channels()]
    assert "XXL" not in names and "凤凰中文" in names
    # 只勾测试相关实际分组：XXL/Playboy 显示，凤凰隐藏。
    config.save({"zhibo_selected_categories":
                 ["测试频道", "測試頻道_0799", "Sport系列"]})
    names = [r["name"] for r in zhibo.channels()]
    assert "XXL" in names and "凤凰中文" not in names
    assert any("Playboy" in n for n in names)


def test_category_of_test_group_markers():
    assert zhibo.category_of("某台", group="测试频道") == "18频道"
    assert zhibo.category_of("Sport台", group="測試頻道_0799") == "18频道"
    assert zhibo.category_of("凤凰中文", group="港澳台") == "港澳台"


def _xmltv(now_ms):
    tz = timezone(timedelta(hours=8))
    def fmt(ms):
        return datetime.fromtimestamp(ms / 1000, tz).strftime(
            "%Y%m%d%H%M%S %z")
    xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<tv>
<channel id="CCTV-1 综合"><display-name>CCTV-1 综合</display-name></channel>
<channel id="凤凰中文"><display-name>凤凰中文</display-name></channel>
<programme channel="CCTV-1 综合" start="{fmt(now_ms - 1800000)}" stop="{fmt(now_ms + 1800000)}"><title>新闻联播</title></programme>
<programme channel="CCTV-1 综合" start="{fmt(now_ms + 1800000)}" stop="{fmt(now_ms + 5400000)}"><title>焦点访谈</title></programme>
<programme channel="凤凰中文" start="{fmt(now_ms - 600000)}" stop="{fmt(now_ms + 3000000)}"><title>凤凰早班车</title></programme>
<programme channel="凤凰中文" start="{fmt(now_ms + 10 * 86400000)}" stop="{fmt(now_ms + 10 * 86400000 + 3600000)}"><title>远期节目</title></programme>
</tv>"""
    return gzip.compress(xml.encode("utf-8"))


def test_logo_and_epg_fallback_end_to_end():
    _add_m3u()
    before = {r["name"]: r for r in zhibo.channels()}
    assert before["CCTV-1"]["logo"] == ""
    assert "正在播" not in zhibo.overview_of(before["CCTV-1"])
    now_ms = int(time.time() * 1000)
    logo_text = "-CCTV1\nCCTV-1\n凤凰中文\n湖南卫视\n"
    def fetcher(url):
        if "logo_list" in url:
            return logo_text
        return _xmltv(now_ms)
    # 全量套件里后台 meta 刷新线程可能正持单飞锁，busy 时等它结束重试。
    result = _refresh(fetcher)
    assert result["changed"] is True and result["error"] == ""
    config.save({"zhibo_selected_categories":
                 list(config.read("zhibo_selected_categories"))
                 + ["测试频道", "測試頻道_0799"]})
    after = {r["name"]: r for r in zhibo.channels()}
    # 台名归一精确匹配：CCTV-1 命中 CCTV-1.png（非 -CCTV1）。
    assert after["CCTV-1"]["logo"].endswith("/img/CCTV-1.png")
    assert after["凤凰中文"]["logo"].endswith(
        "/img/%E5%87%A4%E5%87%B0%E4%B8%AD%E6%96%87.png")
    # 无匹配不编造。
    assert after["XXL"]["logo"] == ""
    assert "正在播：新闻联播" in zhibo.overview_of(after["CCTV-1"], now_ms)
    assert "下一个：焦点访谈" in zhibo.overview_of(after["CCTV-1"], now_ms)
    assert "正在播：凤凰早班车" in zhibo.overview_of(
        after["凤凰中文"], now_ms)
    status = zhibo.status()
    assert status["logo_fallback_channels"] == 2
    assert status["epg_fallback_channels"] == 2


def test_meta_refresh_no_subscription_skips():
    called = []
    result = zhibo.refresh_meta(
        fetcher=lambda url: called.append(url) or "", force=True)
    assert result["skipped"] == "no_subscription"
    assert result["changed"] is False
    assert called == []


def test_meta_failure_keeps_old_index():
    _add_m3u()
    _refresh(lambda url: "CCTV-1\n" if "logo" in url
             else _xmltv(int(time.time() * 1000)))
    def boom(url):
        raise OSError("network down")
    result = _refresh(boom)
    assert result["changed"] is False
    assert result["logo_channels"] == 1
    rows = {r["name"]: r for r in zhibo.channels()}
    assert rows["CCTV-1"]["logo"].endswith("/img/CCTV-1.png")
