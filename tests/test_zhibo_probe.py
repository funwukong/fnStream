"""直播测活：判定口径、只显示活线、熔断、TV 列表上下换台/左右切线。"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "proxy"))

import zhibo
import zhibo_probe as zp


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


def test_dynamic_categories_from_probe_and_hide(tmp_path, monkeypatch):
    """分类按测活实际动态出：实际分组、全死消失、隐藏不进库/TV。"""
    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path))
    zhibo._reset_for_test()
    from config import config
    config.save({"zhibo_hidden_categories": [],
                 "zhibo_categories": list(zhibo.CATEGORIES),
                 "zhibo_categories_v2": True})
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
    # 实际分组出现、全死组消失、无分组回落央视频道；无零台固定类。
    assert set(cats) == {"新闻财经", "探索", "央视频道"}, cats
    assert all(c["channels"] == 1 and c["enabled"] for c in cats.values())
    assert {c["category"] for c in zhibo.tv_channels()["channels"]} == \
        {"新闻财经", "探索", "央视频道"}
    # 隐藏探索：不进直播库与 TV，status 仍列出可恢复，持久化。
    config.save({"zhibo_hidden_categories": ["探索"]})
    assert "探索台" not in [r["name"] for r in zhibo.channels()]
    assert "探索" not in {c["category"]
                          for c in zhibo.tv_channels()["channels"]}
    cats = {c["name"]: c for c in zhibo.status()["categories"]}
    assert cats["探索"]["enabled"] is False
    assert cats["探索"]["channels"] == 1
    assert zhibo.hidden_categories() == ["探索"]
    # include_category_hidden 与收藏回放不受隐藏影响。
    assert "探索台" in [r["name"] for r in
                        zhibo.channels(include_category_hidden=True)]
    # 恢复显示。
    config.save({"zhibo_hidden_categories": []})
    assert "探索台" in [r["name"] for r in zhibo.channels()]
    zhibo._reset_for_test()


def test_hidden_categories_endpoint_persists(tmp_path, monkeypatch):
    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path))
    zhibo._reset_for_test()
    import asyncio
    from admin_api import ext_zhibo_config
    from config import config

    class _Req:
        async def json(self):
            return {"hidden_categories": ["探索", "探索", "测试频道", ""]}

    r = asyncio.run(ext_zhibo_config(_Req()))
    assert r["code"] == 0
    assert config.read("zhibo_hidden_categories") == ["探索", "18频道"]
    zhibo._reset_for_test()


def _seed_m3u(tmp_path, monkeypatch, m3u, categories=None):
    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path))
    zhibo._reset_for_test()
    from config import config
    config.save({"zhibo_hidden_categories": [],
                 "zhibo_categories": categories or list(zhibo.CATEGORIES),
                 "zhibo_categories_v2": True})
    zhibo.add_subscription("https://sub.test/x.m3u",
                           fetcher=lambda url: m3u)
    return config


def test_hidden_multi_group_emoji_variant_and_fixed_leak(
        tmp_path, monkeypatch):
    """修「勾隐藏 app 仍全部显示」：多分组/emoji 变体/固定类命中。"""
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
    # TV group 与 category 统一动态分类名。
    for c in zhibo.tv_channels()["channels"]:
        assert c["group"] == c["category"], c
    # 多分组泄漏：探索台动态分类是首组「新闻财经」，藏第二分组
    # 「探索」（与「📺 探索」归一同键）整台不进库/TV。
    config.save({"zhibo_hidden_categories": ["探索"]})
    assert "探索台" not in [r["name"] for r in zhibo.channels()]
    assert "探索台" not in [c["name"]
                            for c in zhibo.tv_channels()["channels"]]
    # 「探索频道」是另一分类，归一不等，不误藏。
    assert "纪录台" in [r["name"] for r in zhibo.channels()]
    # emoji/符号变体：藏「新闻财经」命中分组「💰 新闻-财经!」；
    # 反向藏带 emoji 的写法同样命中。
    config.save({"zhibo_hidden_categories": ["新闻财经"]})
    assert "财经台" not in [r["name"] for r in zhibo.channels()]
    config.save({"zhibo_hidden_categories": ["💰新闻 财经"]})
    assert "财经台" not in [r["name"] for r in zhibo.channels()]
    cats = {c["name"]: c for c in zhibo.status()["categories"]}
    assert cats["💰 新闻-财经!"]["enabled"] is False
    # 固定类命中：湖南卫视动态分类「综合」，藏固定类「卫视频道」
    # 整台隐藏；藏分组名「综合」同样隐藏。
    config.save({"zhibo_hidden_categories": ["卫视频道"]})
    assert "湖南卫视" not in [r["name"] for r in zhibo.channels()]
    config.save({"zhibo_hidden_categories": ["综合"]})
    assert "湖南卫视" not in [r["name"] for r in zhibo.channels()]
    # 恢复显示。
    config.save({"zhibo_hidden_categories": []})
    assert "探索台" in [r["name"] for r in zhibo.channels()]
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
    # 不进测活输入、TV、status 分类与计数。
    assert all("ad.test" not in ln["url"] for ln in zhibo.raw_lines())
    assert {c["name"] for c in zhibo.tv_channels()["channels"]} == set(names)
    st = zhibo.status()
    assert st["channels_total"] == 3
    assert not any(zhibo._is_ad_text(c["name"])
                   for c in st["categories"])
    assert st["subscriptions"][0]["channels"] == 3
    zhibo._reset_for_test()


def test_hidden_save_syncs_fixed_and_group_overrides_picked(
        tmp_path, monkeypatch):
    """双轨收口：勾回固定类真显示；已勾分组不被固定类老勾选挡。"""
    m3u = """#EXTM3U
#EXTINF:-1 group-title="央视",CCTV-1
https://a.test/cctv1.m3u8
#EXTINF:-1,成人频道
https://a.test/adult.m3u8
#EXTINF:-1 group-title="探索",赛事台
https://a.test/sport.m3u8
"""
    # 固定类默认不勾 18、且老勾选去掉体育。
    cats = [c for c in zhibo.DEFAULT_CATEGORIES if c != "体育"]
    config = _seed_m3u(tmp_path, monkeypatch, m3u, categories=cats)
    names = [r["name"] for r in zhibo.channels()]
    assert "成人" not in names  # 18 默认隐藏
    assert "赛事台" in names  # 分组「探索」已勾，不被体育未勾挡
    st_cats = {c["name"]: c for c in zhibo.status()["categories"]}
    assert st_cats["18频道"]["enabled"] is False
    assert st_cats["探索"]["enabled"] is True
    # 管理台勾回测试频道（保存隐藏集为空）-> 固定类同步补勾显示。
    import asyncio
    from admin_api import ext_zhibo_config

    class _Req:
        def __init__(self, body):
            self._body = body

        async def json(self):
            return self._body

    r = asyncio.run(ext_zhibo_config(_Req({"hidden_categories": []})))
    assert r["code"] == 0
    assert "18频道" in zhibo.enabled_categories()
    assert "成人" in [x["name"] for x in zhibo.channels()]
    # 再勾隐藏测试频道 -> 固定类同步移出、整台消失。
    r = asyncio.run(ext_zhibo_config(
        _Req({"hidden_categories": ["测试频道"]})))
    assert r["code"] == 0
    assert "18频道" not in zhibo.enabled_categories()
    assert "成人" not in [x["name"] for x in zhibo.channels()]
    zhibo._reset_for_test()
