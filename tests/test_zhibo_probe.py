"""直播测活：判定口径、只显示活线、熔断、TV 列表上下换台/左右切线。"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "proxy"))

import zhibo
import zhibo_probe as zp
from config import config as _config


def _tick_all_groups():
    names = []
    for r in zhibo._pool_snapshot()["rows"]:
        for g in r.get("_actual_groups") or [""]:
            if g not in names and not zhibo._is_adult_group(g):
                names.append(g)
    _config.save({"zhibo_selected_categories": names,
                  "zhibo_groups_v3_migrated": True,
                  "zhibo_hidden_categories": []})


def _seed(tmp_path, monkeypatch):
    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path))
    zhibo._reset_for_test()
    m3u = """#EXTM3U
#EXTINF:-1 group-title="央视",CCTV-1
https://a.test/cctv1.m3u8
#EXTINF:-1 group-title="央视",CCTV-1
https://dead.test/cctv1.m3u8
#EXTINF:-1 group-title="卫视",湖南卫视
https://b.test/hunan.m3u8
#EXTINF:-1 group-title="卫视",全死台
https://dead.test/only.m3u8
"""
    zhibo.add_subscription("https://sub.test/live.m3u",
                           fetcher=lambda url: m3u)
    _tick_all_groups()
    return m3u


def test_judge_matrix():
    assert zp.judge("https://x/a.m3u8", 200, "",
                    b"#EXTM3U\n#EXTINF:6,\nseg1.ts\n")[0]
    assert not zp.judge("https://x/a.m3u8", 200, "",
                        b"#EXTM3U\n")[0]
    assert not zp.judge("https://x/a.m3u8", 404, "", b"")[0]
    assert zp.judge("https://x/a.flv", 206, "", b"\x00\x01")[0]
    assert not zp.judge("https://x/a.flv", 200, "", b"")[0]


def test_only_alive_lines_displayed_and_tv_order(tmp_path, monkeypatch):
    _seed(tmp_path, monkeypatch)
    # 首轮完成前未测线照常显示
    assert zhibo.total() >= 3
    results = {}
    for ln in zhibo.raw_lines():
        url = ln["url"]
        results[zp.url_key(url)] = {
            "alive": 0 if "dead.test" in url else 1,
            "lat_ms": 50, "err": "", "checked_at": 1}
    zhibo.apply_probe_results(results)
    names = [r["name"] for r in zhibo.channels()]
    assert "全死台" not in names
    cctv = [r for r in zhibo.channels() if "CCTV" in r["name"]][0]
    assert [ln["url"] for ln in cctv["lines"]] == [
        "https://a.test/cctv1.m3u8"]
    tv = zhibo.tv_channels()
    assert tv["total"] == len(tv["channels"]) >= 2
    assert [c["index"] for c in tv["channels"]] == list(
        range(1, tv["total"] + 1))
    for c in tv["channels"]:
        assert c["lines"], c
        assert [ln["index"] for ln in c["lines"]] == list(
            range(len(c["lines"])))
        assert all("dead.test" not in ln["url"] for ln in c["lines"])
    assert tv["probe"]["alive"] == 2
    zhibo._reset_for_test()


def test_circuit_breaker_keeps_previous(tmp_path, monkeypatch):
    _seed(tmp_path, monkeypatch)
    lines = [{"url": f"https://dead.test/{i}.m3u8"} for i in range(25)]

    async def fake_probe(client, line, sem):
        return zp.url_key(line["url"]), {
            "alive": 0, "lat_ms": 1, "err": "超时", "checked_at": 1}
    monkeypatch.setattr(zp, "_probe_one", fake_probe)
    out = asyncio.run(zp.run_round(lines))
    assert out["circuit_breaker"] is True
    # 未切换显示集：首轮未完成，未测线仍显示
    assert zhibo.total() >= 3
    assert zhibo.probe_status()["circuit_breaker"] is True
    zhibo._reset_for_test()


def test_probe_round_applies(tmp_path, monkeypatch):
    _seed(tmp_path, monkeypatch)

    async def fake_probe(client, line, sem):
        alive = 0 if "dead.test" in line["url"] else 1
        return zp.url_key(line["url"]), {
            "alive": alive, "lat_ms": 10, "err": "", "checked_at": 1}
    monkeypatch.setattr(zp, "_probe_one", fake_probe)
    out = asyncio.run(zp.run_round())
    assert out == {"running": False, "total": 4, "alive": 2,
                   "circuit_breaker": False}
    assert "全死台" not in [r["name"] for r in zhibo.channels()]
    zhibo._reset_for_test()


def _req(body):
    class _Req:
        async def json(self):
            return body
    return _Req()


def test_dynamic_categories_from_probe_and_hide(tmp_path, monkeypatch):
    """测活实际分组：新分组默认未勾选，勾选后显示、取消隐藏。"""
    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path))
    zhibo._reset_for_test()
    from config import config
    config.save({"zhibo_hidden_categories": [],
                 "zhibo_selected_categories": [],
                 "zhibo_groups_v3_migrated": True})
    m3u = """#EXTM3U
#EXTINF:-1 group-title="新闻财经",财经台
https://a.test/fin.m3u8
#EXTINF:-1 group-title="探索",探索台
https://a.test/exp.m3u8
#EXTINF:-1 group-title="全死组",死台
https://dead.test/x.m3u8
#EXTINF:-1,CCTV-1
https://a.test/cctv1.m3u8
"""
    zhibo.add_subscription("https://sub.test/dyn.m3u",
                           fetcher=lambda url: m3u)
    results = {zp.url_key(ln["url"]): {
        "alive": 0 if "dead.test" in ln["url"] else 1,
        "lat_ms": 10, "err": "", "checked_at": 1}
        for ln in zhibo.raw_lines()}
    zhibo.apply_probe_results(results)
    st = zhibo.status()
    cats = {c["name"]: c for c in st["categories"]}
    # 实际分组出现、全死组消失、无分组是空分组；无固定类。
    assert set(cats) == {"新闻财经", "探索", ""}, cats
    assert cats[""]["label"] == "订阅未分组"
    # 新分组默认未勾选：不进直播库/TV。
    assert all(c["channels"] == 1 and not c["enabled"]
               for c in cats.values())
    assert zhibo.channels() == []
    assert zhibo.tv_channels()["channels"] == []
    # 勾选全部实际分组后显示，TV group/category 只用实际名。
    import asyncio
    from admin_api import ext_zhibo_config
    r = asyncio.run(ext_zhibo_config(_req({
        "selected_categories": ["新闻财经", "探索", ""],
        "present_categories": ["新闻财经", "探索", ""]})))
    assert r["code"] == 0
    assert {c["category"] for c in zhibo.tv_channels()["channels"]} == \
        {"新闻财经", "探索", "订阅未分组"}
    assert {c["group"] for c in zhibo.tv_channels()["channels"]} == \
        {"新闻财经", "探索", "订阅未分组"}
    # 取消勾选探索：不进库/TV，status 仍列出可勾回。
    r = asyncio.run(ext_zhibo_config(_req({
        "selected_categories": ["新闻财经", ""],
        "present_categories": ["新闻财经", "探索", ""]})))
    assert r["code"] == 0
    assert "探索台" not in [x["name"] for x in zhibo.channels()]
    assert "探索" not in {c["category"]
                          for c in zhibo.tv_channels()["channels"]}
    cats = {c["name"]: c for c in zhibo.status()["categories"]}
    assert cats["探索"]["enabled"] is False
    assert cats["探索"]["channels"] == 1
    assert "探索" in zhibo.hidden_categories()  # 回退双写
    assert "探索台" in [x["name"] for x in
                        zhibo.channels(include_category_hidden=True)]
    # 勾回恢复。
    r = asyncio.run(ext_zhibo_config(_req({
        "selected_categories": ["新闻财经", "探索", ""],
        "present_categories": ["新闻财经", "探索", ""]})))
    assert r["code"] == 0
    assert "探索台" in [x["name"] for x in zhibo.channels()]
    zhibo._reset_for_test()


def test_selected_categories_endpoint_persists(tmp_path, monkeypatch):
    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path))
    zhibo._reset_for_test()
    import asyncio
    from admin_api import ext_zhibo_config
    from config import config
    r = asyncio.run(ext_zhibo_config(_req({
        "selected_categories": ["探索", "探索", ""],
        "present_categories": ["探索", "新闻财经", ""]})))
    assert r["code"] == 0
    assert config.read("zhibo_selected_categories") == ["探索", ""]
    assert config.read("zhibo_hidden_categories") == ["新闻财经"]
    # 旧 hidden 提交形态仍翻译为勾选集。
    r = asyncio.run(ext_zhibo_config(_req({
        "hidden_categories": ["探索"],
        "present_categories": ["探索", "新闻财经", ""]})))
    assert r["code"] == 0
    assert config.read("zhibo_selected_categories") == ["新闻财经", ""]
    zhibo._reset_for_test()


def _seed_m3u(tmp_path, monkeypatch, m3u):
    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path))
    zhibo._reset_for_test()
    from config import config
    config.save({"zhibo_hidden_categories": [],
                 "zhibo_selected_categories": [],
                 "zhibo_groups_v3_migrated": True})
    zhibo.add_subscription("https://sub.test/x.m3u",
                           fetcher=lambda url: m3u)
    _tick_all_groups()  # 模拟用户勾选普通实际分组
    return config


def test_hidden_multi_group_emoji_variant_and_fixed_leak(
        tmp_path, monkeypatch):
    """多分组 AND：任一分组未勾整台隐藏；emoji 变体合并一框。"""
    m3u = """#EXTM3U
#EXTINF:-1 group-title="新闻财经",探索台
https://a.test/exp1.m3u8
#EXTINF:-1 group-title="📺 探索",探索台
https://a.test/exp2.m3u8
#EXTINF:-1 group-title="💰 新闻-财经!",财经台
https://a.test/fin.m3u8
#EXTINF:-1 group-title="综合",湖南卫视
https://a.test/hunan.m3u8
#EXTINF:-1 group-title="探索频道",纪录台
https://a.test/doc.m3u8
"""
    config = _seed_m3u(tmp_path, monkeypatch, m3u)
    names = [r["name"] for r in zhibo.channels()]
    assert "探索台" in names and "财经台" in names
    for c in zhibo.tv_channels()["channels"]:
        assert c["group"] == c["category"], c
    selected = list(config.read("zhibo_selected_categories"))
    # 取消勾选第二分组「探索」（与「📺 探索」归一同键）整台隐藏。
    config.save({"zhibo_selected_categories":
                 [x for x in selected if "探索" not in x
                  or x == "探索频道"]})
    assert "探索台" not in [r["name"] for r in zhibo.channels()]
    assert "探索台" not in [c["name"]
                            for c in zhibo.tv_channels()["channels"]]
    assert "纪录台" in [r["name"] for r in zhibo.channels()]
    # emoji/符号变体勾选归一：只勾「新闻财经」写法也命中变体组，
    # 但探索台仍因探索组未勾隐藏，财经台显示。
    config.save({"zhibo_selected_categories":
                 ["新闻财经", "综合", "探索频道"]})
    names = [r["name"] for r in zhibo.channels()]
    assert "财经台" in names and "探索台" not in names
    cats = {c["name"]: c for c in zhibo.status()["categories"]}
    assert cats["新闻财经"]["enabled"] is True  # 变体合并一个框
    assert cats["📺 探索"]["enabled"] is False
    # 存量老固定类隐藏（卫视频道）改勾选前仍门控，不泄漏；
    # 经管理台改勾选保存后旧门控清除，以实际分组为准。
    config.save({"zhibo_hidden_categories": ["卫视频道"]})
    assert "湖南卫视" not in [r["name"] for r in zhibo.channels()]
    import asyncio
    from admin_api import ext_zhibo_config
    present = [c["name"] for c in zhibo.status()["categories"]
               if not c["stale"]]
    r = asyncio.run(ext_zhibo_config(_req({
        "selected_categories": present,
        "present_categories": present})))
    assert r["code"] == 0
    assert "湖南卫视" in [r["name"] for r in zhibo.channels()]
    assert "卫视频道" not in zhibo.hidden_categories()
    zhibo._reset_for_test()


def test_ad_categories_and_names_filtered_everywhere(
        tmp_path, monkeypatch):
    """广告分类/频道名整串命中整条过滤，正常 4K/港澳台不误杀。"""
    for kw in zhibo._AD_KEYWORDS:
        assert zhibo._is_ad_text(kw), kw
        assert zhibo._is_ad_text(f"📺 {kw} !"), kw
    assert zhibo._is_ad_text("捐赠 5 元获取")
    assert zhibo._is_ad_text("６５元Ｕ盘版港澳台软件")
    for ok in ("CCTV-4K", "4K频道", "港澳台", "港澳台直播",
               "最新港澳台", "捐赠台", "电视家", "探索"):
        assert not zhibo._is_ad_text(ok), ok
    m3u = """#EXTM3U
#EXTINF:-1 group-title="央视",CCTV-1
https://a.test/cctv1.m3u8
#EXTINF:-1 group-title="4K频道",CCTV-4K
https://a.test/cctv4k.m3u8
#EXTINF:-1 group-title="港澳台",凤凰中文
https://a.test/phoenix.m3u8
#EXTINF:-1 group-title="软件作者",某台一
https://ad.test/1.m3u8
#EXTINF:-1 group-title="央视",捐赠 5 元获取
https://ad.test/2.m3u8
#EXTINF:-1 group-title="💰捐赠-10元可获取",某台二
https://ad.test/3.m3u8
#EXTINF:-1 group-title="影视",4K高清影视软件2个
https://ad.test/4.m3u8
#EXTINF:-1 group-title="最新港澳台直播",某台三
https://ad.test/5.m3u8
#EXTINF:-1 group-title="资源宝藏库",某台四
https://ad.test/6.m3u8
#EXTINF:-1 group-title="综合",感谢支持
https://ad.test/7.m3u8
"""
    _seed_m3u(tmp_path, monkeypatch, m3u)
    names = [r["name"] for r in zhibo.channels()]
    assert names == ["CCTV-1", "CCTV 4K", "凤凰中文"], names
    assert all("ad.test" not in ln["url"] for ln in zhibo.raw_lines())
    assert {c["name"] for c in zhibo.tv_channels()["channels"]} == set(names)
    st = zhibo.status()
    assert st["channels_total"] == 3
    assert not any(zhibo._is_ad_text(c["name"])
                   for c in st["categories"])
    assert st["subscriptions"][0]["channels"] == 3
    zhibo._reset_for_test()


def test_adult_group_tick_shows_and_untick_hides(tmp_path, monkeypatch):
    """测试/成人实际分组默认未勾，勾选显示、取消隐藏。"""
    m3u = """#EXTM3U
#EXTINF:-1 group-title="央视",CCTV-1
https://a.test/cctv1.m3u8
#EXTINF:-1 group-title="测试频道",深夜台
https://a.test/adult.m3u8
#EXTINF:-1 group-title="探索",赛事台
https://a.test/sport.m3u8
"""
    config = _seed_m3u(tmp_path, monkeypatch, m3u)
    names = [r["name"] for r in zhibo.channels()]
    assert "深夜台" not in names and "赛事台" in names
    st_cats = {c["name"]: c for c in zhibo.status()["categories"]}
    assert st_cats["测试频道"]["enabled"] is False
    assert st_cats["探索"]["enabled"] is True
    assert "18频道" not in st_cats
    import asyncio
    from admin_api import ext_zhibo_config
    present = [c["name"] for c in zhibo.status()["categories"]]
    r = asyncio.run(ext_zhibo_config(_req({
        "selected_categories": present,
        "present_categories": present})))
    assert r["code"] == 0
    assert "深夜台" in [x["name"] for x in zhibo.channels()]
    assert "18频道" in config.read("zhibo_categories")  # 回退双写
    r = asyncio.run(ext_zhibo_config(_req({
        "selected_categories": [x for x in present if x != "测试频道"],
        "present_categories": present})))
    assert r["code"] == 0
    assert "深夜台" not in [x["name"] for x in zhibo.channels()]
    zhibo._reset_for_test()


def test_all_actual_groups_listed_and_tick_to_show(tmp_path, monkeypatch):
    """多少分组显示多少：多分组全列、泛称原样、央卫视排最上。"""
    m3u = """#EXTM3U
#EXTINF:-1 group-title="新闻财经",探索台
https://a.test/exp1.m3u8
#EXTINF:-1 group-title="📺 探索",探索台
https://a.test/exp2.m3u8
#EXTINF:-1 group-title="央卫视",CCTV-1
https://a.test/cctv1.m3u8
#EXTINF:-1 group-title="央卫视",湖南卫视
https://a.test/hunan.m3u8
#EXTINF:-1 group-title="地方台",苏州台
https://a.test/suzhou.m3u8
#EXTINF:-1 group-title="直播",泛称台
https://a.test/generic.m3u8
"""
    config = _seed_m3u(tmp_path, monkeypatch, m3u)
    st = zhibo.status()
    cats = {c["name"]: c for c in st["categories"]}
    assert cats["📺 探索"]["channels"] == 1 and cats["📺 探索"]["enabled"]
    assert cats["新闻财经"]["channels"] == 1
    assert cats["央卫视"]["channels"] == 2
    assert cats["地方台"]["channels"] == 1
    assert cats["直播"]["channels"] == 1  # 泛称实际分组原样出组
    assert st["categories"][0]["name"] == "央卫视"  # 央视类最上
    assert [c["name"] for c in zhibo.tv_channels()["channels"]][:2] == \
        ["CCTV-1", "湖南卫视"]
    # 取消勾选探索：探索台不进库/TV，新闻财经框仍勾但显示 0/共1。
    selected = [x for x in config.read("zhibo_selected_categories")
                if "探索" not in x]
    config.save({"zhibo_selected_categories": selected})
    assert "探索台" not in [r["name"] for r in zhibo.channels()]
    cats = {c["name"]: c for c in zhibo.status()["categories"]}
    assert cats["📺 探索"]["enabled"] is False
    assert cats["新闻财经"]["enabled"] is True
    assert cats["新闻财经"]["visible"] == 0
    assert cats["新闻财经"]["channels"] == 1
    # 取消勾选央卫视整组隐藏，勾回恢复。
    config.save({"zhibo_selected_categories":
                 [x for x in selected if x != "央卫视"]})
    names = [r["name"] for r in zhibo.channels()]
    assert "CCTV-1" not in names and "湖南卫视" not in names
    config.save({"zhibo_selected_categories": selected + ["📺 探索"]})
    assert "CCTV-1" in [r["name"] for r in zhibo.channels()]
    assert "探索台" in [r["name"] for r in zhibo.channels()]
    zhibo._reset_for_test()


def test_stale_selected_not_lost_on_other_save(tmp_path, monkeypatch):
    """暂无活台的勾选/隐藏组保存其他设置不丢，复活按勾选显隐。"""
    m3u = """#EXTM3U
#EXTINF:-1 group-title="探索",探索台
https://a.test/exp.m3u8
#EXTINF:-1 group-title="新闻财经",财经台
https://a.test/fin.m3u8
"""
    config = _seed_m3u(tmp_path, monkeypatch, m3u)
    # 取消勾选探索（hidden 双写记探索），测活打死后 stale 仍列出。
    config.save({"zhibo_selected_categories": ["新闻财经"],
                 "zhibo_hidden_categories": ["探索"]})
    results = {zp.url_key(ln["url"]): {
        "alive": 0 if "exp" in ln["url"] else 1,
        "lat_ms": 10, "err": "", "checked_at": 1}
        for ln in zhibo.raw_lines()}
    zhibo.apply_probe_results(results)
    cats = {c["name"]: c for c in zhibo.status()["categories"]}
    assert cats["探索"]["stale"] is True
    assert cats["探索"]["enabled"] is False
    import asyncio
    from admin_api import ext_zhibo_config
    # 保存其他设置：呈现清单不含探索，隐藏记录不被抹掉。
    r = asyncio.run(ext_zhibo_config(_req({
        "selected_categories": ["新闻财经"],
        "present_categories": ["新闻财经"]})))
    assert r["code"] == 0
    assert zhibo.hidden_categories() == ["探索"]
    assert zhibo.selected_categories() == ["新闻财经"]
    # 复活仍未勾隐藏；呈现后勾回显示。
    results = {zp.url_key(ln["url"]): {
        "alive": 1, "lat_ms": 10, "err": "", "checked_at": 2}
        for ln in zhibo.raw_lines()}
    zhibo.apply_probe_results(results)
    assert "探索台" not in [x["name"] for x in zhibo.channels()]
    r = asyncio.run(ext_zhibo_config(_req({
        "selected_categories": ["新闻财经", "探索"],
        "present_categories": ["新闻财经", "探索"]})))
    assert r["code"] == 0
    assert "探索台" in [x["name"] for x in zhibo.channels()]
    # 已勾选组全死变 stale 仍列出勾选，保存其他设置不丢勾选。
    results = {zp.url_key(ln["url"]): {
        "alive": 0 if "exp" in ln["url"] else 1,
        "lat_ms": 10, "err": "", "checked_at": 3}
        for ln in zhibo.raw_lines()}
    zhibo.apply_probe_results(results)
    cats = {c["name"]: c for c in zhibo.status()["categories"]}
    assert cats["探索"]["stale"] is True
    assert cats["探索"]["enabled"] is True
    r = asyncio.run(ext_zhibo_config(_req({
        "selected_categories": ["新闻财经"],
        "present_categories": ["新闻财经"]})))
    assert r["code"] == 0
    assert "探索" in zhibo.selected_categories()
    zhibo._reset_for_test()


def test_migration_seeds_shown_groups_new_group_unchecked(
        tmp_path, monkeypatch):
    """存量迁移：已显示分组种子勾选，已隐藏/测试不种子；
    迁移后新出现的分组默认未勾选。"""
    m3u = """#EXTM3U
#EXTINF:-1 group-title="探索",探索台
https://a.test/exp.m3u8
#EXTINF:-1 group-title="卫视",湖南卫视
https://a.test/hunan.m3u8
#EXTINF:-1 group-title="央视",CCTV-1
https://a.test/cctv1.m3u8
#EXTINF:-1 group-title="测试频道",深夜台
https://a.test/adult.m3u8
#EXTINF:-1,无组台
https://a.test/nogroup.m3u8
"""
    config = _seed_m3u(tmp_path, monkeypatch, m3u)
    # 模拟升级前存量：探索已隐藏、测试未勾、其余已显示。
    config.save({"zhibo_selected_categories": [],
                 "zhibo_groups_v3_migrated": False,
                 "zhibo_hidden_categories": ["探索"],
                 "zhibo_categories": list(zhibo.DEFAULT_CATEGORIES),
                 "zhibo_categories_v2": True})
    st = zhibo.status()
    assert config.read("zhibo_groups_v3_migrated") is True
    selected = set(zhibo.selected_categories())
    assert {"央视", "卫视", ""} <= selected
    assert "探索" not in selected and "测试频道" not in selected
    names = [r["name"] for r in zhibo.channels()]
    assert names[:2] == ["CCTV-1", "湖南卫视"]  # 央视最上、卫视其次
    assert "无组台" in names
    assert "探索台" not in names and "深夜台" not in names
    assert [c["name"] for c in st["categories"]][:2] == ["央视", "卫视"]
    # 迁移后新增订阅的新分组默认未勾选，勾选后显示。
    m3u2 = """#EXTM3U
#EXTINF:-1 group-title="新分组",新台
https://a.test/new.m3u8
"""
    zhibo.add_subscription("https://sub.test/new.m3u",
                           fetcher=lambda url: m3u2)
    cats = {c["name"]: c for c in zhibo.status()["categories"]}
    assert cats["新分组"]["enabled"] is False
    assert "新台" not in [r["name"] for r in zhibo.channels()]
    import asyncio
    from admin_api import ext_zhibo_config
    present = [c["name"] for c in zhibo.status()["categories"]
               if not c["stale"]]
    r = asyncio.run(ext_zhibo_config(_req({
        "selected_categories": present,
        "present_categories": present})))
    assert r["code"] == 0
    assert "新台" in [r["name"] for r in zhibo.channels()]
    zhibo._reset_for_test()


def test_cctv_groups_top_and_json_section_actual(tmp_path, monkeypatch):
    """央视/中央/CCTV 类分组最上；json section 原名作实际分组。"""
    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path))
    zhibo._reset_for_test()
    from config import config
    config.save({"zhibo_selected_categories": [],
                 "zhibo_groups_v3_migrated": True,
                 "zhibo_hidden_categories": []})
    payload = {"channels": [
        {"id": "l1", "name": "苏州台", "section": "地方台",
         "lines": [{"url": "https://a.test/l.m3u8", "alive": 1}]},
        {"id": "w1", "name": "湖南卫视", "section": "卫视",
         "lines": [{"url": "https://a.test/w.m3u8", "alive": 1}]},
        {"id": "w2", "name": "CCTV-2", "section": "卫视",
         "lines": [{"url": "https://a.test/w2.m3u8", "alive": 1}]},
        {"id": "c1", "name": "中央气象台", "section": "中央频道",
         "lines": [{"url": "https://a.test/c.m3u8", "alive": 1}]},
        {"id": "c2", "name": "CCTV-1", "section": "央卫视",
         "lines": [{"url": "https://a.test/c2.m3u8", "alive": 1}]},
        {"id": "m1", "name": "电影台", "section": "影视",
         "lines": [{"url": "https://a.test/m.m3u8", "alive": 1}]},
        {"id": "g1", "name": "泛称台", "section": "直播",
         "lines": [{"url": "https://a.test/g.m3u8", "alive": 1}]},
        {"id": "n1", "name": "无组台",
         "lines": [{"url": "https://a.test/n.m3u8", "alive": 1}]},
    ]}
    zhibo.add_subscription("https://sub.test/x.json",
                           fetcher=lambda url: payload)
    st = zhibo.status()
    # 只列实际分组，无固定类；新分组默认未勾选。
    assert [c["name"] for c in st["categories"]] == [
        "中央频道", "央卫视", "卫视", "地方台", "影视", "直播", ""]
    assert all(not c["enabled"] for c in st["categories"])
    assert zhibo.channels() == []
    _tick_all_groups()
    names = [r["name"] for r in zhibo.channels()]
    # 央视类组最上（组内原序），卫视其次且组内 CCTV 台优先，
    # 其余订阅原序，空分组最后。
    assert names == ["中央气象台", "CCTV-1", "CCTV-2", "湖南卫视",
                     "苏州台", "电影台", "泛称台", "无组台"], names
    tv = zhibo.tv_channels()["channels"]
    assert [c["name"] for c in tv] == names
    assert [c["group"] for c in tv] == [
        "中央频道", "央卫视", "卫视", "卫视",
        "地方台", "影视", "直播", "订阅未分组"]
    zhibo._reset_for_test()
