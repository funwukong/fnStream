# -*- coding: utf-8 -*-
"""FongMi 插件路线出口：配置/合并/直播/EPG 纯函数。"""
import fongmi_export as fm

CH = [
    {"id": "cctv1", "name": "CCTV-1", "group": "央视",
     "logo": "https://cdn.example/1.png",
     "lines": [{"url": "https://a.example/1.m3u8", "ua": "UA/1",
                "referer": "https://r.example/"},
               {"url": "rtmp://bad.example/x"}]},
    {"id": "ws1", "name": "湖南卫视", "group": "卫视", "logo": "",
     "lines": [{"url": "https://b.example/2.m3u8"}]},
]


def test_build_config_site_and_live():
    doc = fm.build_config("http://nas:5666/", "tok en", "abc123")
    site = doc["sites"][0]
    assert site["key"] == fm.SITE_KEY and site["type"] == 3
    assert site["api"] == "csp_FnStream"
    assert site["ext"] == {"base": "http://nas:5666", "token": "tok en"}
    assert doc["spider"].endswith("/spider.jar;md5;abc123")
    live = doc["lives"][0]
    assert live["name"] == fm.LIVE_NAME
    assert "live.m3u?dt=tok%20en" in live["url"]
    assert "epg.xml?dt=tok%20en" in live["epg"]


def test_merge_keeps_user_sites_and_spider():
    existing = {"spider": "https://u.example/spider.jar;md5;u",
                "sites": [{"key": "user1", "name": "用户站"},
                          {"key": fm.SITE_KEY, "name": "旧飞牛"}],
                "lives": [{"name": "用户直播", "url": "https://u/live"},
                          {"name": fm.LIVE_NAME, "url": "old"}],
                "parses": [{"name": "解析"}]}
    ours = fm.build_config("http://nas:5666", "t", "m")
    merged = fm.merge_config(existing, ours)
    keys = [s["key"] for s in merged["sites"]]
    assert keys == [fm.SITE_KEY, "user1"]
    assert merged["spider"].startswith("https://u.example/")
    assert merged["sites"][0]["jar"].endswith(";md5;m")
    names = [l["name"] for l in merged["lives"]]
    assert names == [fm.LIVE_NAME, "用户直播"]
    assert merged["parses"] == [{"name": "解析"}]
    # 原配置不被改动
    assert existing["sites"][1]["name"] == "旧飞牛"


def test_merge_no_user_spider_uses_ours():
    merged = fm.merge_config({}, fm.build_config("http://n", "t", "m"))
    assert merged["spider"].endswith(";md5;m")
    assert "jar" not in merged["sites"][0]


def test_live_m3u_groups_ua_and_bad_scheme():
    text = fm.live_m3u(CH, "http://nas/epg.xml?dt=t")
    assert text.startswith('#EXTM3U x-tvg-url="http://nas/epg.xml?dt=t"')
    assert 'tvg-id="cctv1"' in text and 'group-title="央视"' in text
    assert "#EXTVLCOPT:http-user-agent=UA/1" in text
    assert "rtmp://" not in text
    assert text.index("CCTV-1") < text.index("湖南卫视")


def test_live_txt_genre():
    text = fm.live_txt(CH)
    assert "央视,#genre#" in text and "卫视,#genre#" in text
    assert "CCTV-1,https://a.example/1.m3u8" in text


def test_epg_xmltv_only_known_channels():
    epg = {"cctv1": [[1767225600000, 60, "新闻<联播>"]],
           "unknown": [[1767225600000, 60, "不该出现"]],
           "ws1": [["bad", 60, "坏行"], [1767225600000, 0, "零时长"]]}
    xml = fm.epg_xmltv(CH, epg)
    assert '<channel id="cctv1">' in xml
    assert "新闻&lt;联播&gt;" in xml
    assert "不该出现" not in xml and "坏行" not in xml
    assert 'channel="cctv1"' in xml
