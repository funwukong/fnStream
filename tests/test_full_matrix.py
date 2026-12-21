"""全面矩阵验收（2026-12-20 用户要求全面检查测试）。

覆盖：detail 集数解析变体（分隔符/集名/多线路/单集电影/综艺
期数/电影类多集，drpy 脚本源口径）、播放时长不截断（去广告
护栏 + playlist 分片全保留）。Python 站源沙箱矩阵已随该功能
下线删除。e2e 源矩阵在 test_e2e_source_matrix.py。
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import adfilter
import inject as inj
import drpy as drpymod
import providers
import store as storemod

SRC = {"id": "drpy-matrix", "name": "矩阵源", "kind": "drpy",
       "api": "drpy://matrix.js", "drpy": True,
       "enabled": True, "standalone": True}


# —— detail 集数解析变体矩阵 ——

def _detail(play_from, play_url, type_name="连续剧", remarks=""):
    return providers._drpy_map_detail(SRC, {
        "vod_id": "1", "vod_name": "拾遗", "type_name": type_name,
        "vod_remarks": remarks,
        "vod_play_from": play_from, "vod_play_url": play_url,
    }, fallback_id="1")


def _eps(t):
    return [(ln, [(e.title, e.url) for e in eps])
            for ln, eps in t.sources.items()]


@pytest.mark.parametrize("play_from,play_url,expect", [
    # 标准形多线路
    ("4K线$$$1080线",
     "第1集$c|t1#第2集$c|t2$$$第1集$d|t1#第2集$d|t2",
     [("4K线", 2), ("1080线", 2)]),
    # 单线路多集
    ("线", "第1集$a#第2集$b#第3集$c", [("线", 3)]),
    # 集以换行分隔
    ("线", "第1集$a\n第2集$b\n第3集$c", [("线", 3)]),
    # 无集名裸 token
    ("线", "tok1#tok2#tok3", [("线", 3)]),
    # 裸 http 地址含 $ 签名不拆
    ("线", "https://x.test/1.m3u8?sig=a$b#https://x.test/2.m3u8",
     [("线", 2)]),
    # 集名含特殊字符（空格/括号/期数）
    ("线", "20261220期 上$a#第2集(完结)$b", [("线", 2)]),
    # 线名缺失/少于组数
    ("", "第1集$a#第2集$b$$$第1集$c", [("矩阵源", 2), ("矩阵源 (2)", 1)]),
    # $$ 分隔变体（线名数对齐）
    ("线A$$线B", "第1集$a$$第1集$b", [("线A", 1), ("线B", 1)]),
    # dict 形
    ("", {"线A": "第1集$a#第2集$b", "线B": "第1集$c"},
     [("线A", 2), ("线B", 1)]),
    # list[{name,url}] 形
    ("", [{"name": "线A", "url": "第1集$a#第2集$b"}],
     [("线A", 2)]),
    # list[集dict] 形
    ("线", [{"name": "第1集", "url": "a"}, {"name": "第2集", "url": "b"}],
     [("线", 2)]),
    # 空集/空段容错
    ("线", "第1集$a##第2集$#第3集$c#", [("线", 2)]),
])
def test_detail_parse_matrix(play_from, play_url, expect):
    t = _detail(play_from, play_url)
    assert t is not None
    assert [(ln, len(eps)) for ln, eps in _eps(t)] == expect
    for _ln, eps in t.sources.items():
        assert all(e.direct and e.drpy for e in eps)
        assert all(e.play_from.startswith("drpy-matrix:")
                   for e in eps)


def test_detail_bare_http_url_not_split():
    t = _detail("线", "https://x.test/1.m3u8?sig=a$b")
    assert _eps(t)[0][1][0][1] == "https://x.test/1.m3u8?sig=a$b"


def test_single_movie_no_episode_wall(monkeypatch):
    t = _detail("线", "正片$tok", type_name="电影")
    brief = inj.brief_of(t)
    assert not inj.is_tv(brief)
    assert inj.fnos_type(brief) == "Movie"


def test_movie_type_multi_episode_gets_wall(monkeypatch):
    """分类兜底成「电影」的剧集 detail 多集：集数事实压过类型词，
    选集墙必须出现（真机《拾遗》能播无集数）。"""
    t = _detail("4K线", "第1集$a#第2集$b#第3集$c", type_name="电影")
    brief = inj.brief_of(t)
    assert inj.is_tv(brief)
    st = storemod.Store()
    monkeypatch.setattr(storemod, "store", st)
    st.remember_merged([brief])
    kept = st.get_title_by_guid(brief["guid"])
    assert st.episode_count(brief["guid"]) == 3
    assert len(inj.episode_list(kept)) == 3
    assert inj.season_list(kept)[0]["number_of_episodes"] == 3


def test_variety_episodes():
    t = _detail("线", "20261220期$a#20261213期$b", type_name="综艺")
    brief = inj.brief_of(t)
    assert inj.is_tv(brief)
    assert [e.title for e in list(t.sources.values())[0]] == \
        ["20261220期", "20261213期"]


def test_pool_busy_not_counted_as_failure():
    """sidecar 队列繁忙不计分类 fails、不进 stalled（多源深翻
    不饿死误判）。"""
    cat = {"id": "1", "page": 1, "done": False}
    for _ in range(5):
        delay = providers._deep_note_failure(
            cat, drpymod.SidecarBusy("sidecar 队列繁忙（等 8s 未轮到）"))
    assert delay == 2.0
    assert cat["fails"] == 0 and not cat["stalled"]


# —— 播放时长不截断 ——

def _playlist(n=270, dur=10.0, host="cdn.test"):
    lines = ["#EXTM3U", "#EXT-X-TARGETDURATION:10",
             "#EXT-X-MEDIA-SEQUENCE:0"]
    for i in range(n):
        lines.append(f"#EXTINF:{dur},")
        lines.append(f"https://{host}/v/{i}.ts")
    lines.append("#EXT-X-ENDLIST")
    return "\n".join(lines) + "\n"


def test_adfilter_keeps_full_duration_normal_playlist(monkeypatch):
    monkeypatch.setattr(adfilter, "enabled", lambda: True)
    text = _playlist()  # 270 片 × 10s = 45 分钟
    out, removed = adfilter.filter_hls(text, "https://cdn.test/v.m3u8")
    assert removed == 0
    assert out.count("#EXTINF") == 270


def test_adfilter_rollback_when_over_half_removed(monkeypatch):
    """规则误伤删掉过半时长时整表回退，不截断正片。"""
    monkeypatch.setattr(adfilter, "enabled", lambda: True)
    text = _playlist()
    # 用户规则误删绝大多数分片（url_contains 命中 /v/）
    head = "\n".join(text.splitlines()[:5]) + "\n#EXT-X-ENDLIST\n"
    monkeypatch.setattr(adfilter, "_apply_user_rules",
                        lambda t: (head, 269))
    out, removed = adfilter.filter_hls(text, "https://cdn.test/v.m3u8")
    assert removed == 0
    assert out.count("#EXTINF") == 270


def test_adfilter_short_and_no_extinf_guard(monkeypatch):
    """短片/EXTINF 缺失时删过半分片也回退（v37 时长护栏失效面）。"""
    monkeypatch.setattr(adfilter, "enabled", lambda: True)
    for text in (_playlist(n=18, dur=10.0),          # 180s 短剧单集
                 _playlist(n=54, dur=10.0)):          # 540s <600
        head = "\n".join(text.splitlines()[:5]) + "\n#EXT-X-ENDLIST\n"
        monkeypatch.setattr(adfilter, "_apply_user_rules",
                            lambda t, h=head: (h, 999))
        out, removed = adfilter.filter_hls(
            text, "https://cdn.test/v.m3u8")
        assert removed == 0
        assert out == text
    # EXTINF 全为 0
    text = _playlist(n=100, dur=0)
    head = "\n".join(text.splitlines()[:5]) + "\n#EXT-X-ENDLIST\n"
    monkeypatch.setattr(adfilter, "_apply_user_rules",
                        lambda t: (head, 999))
    out, removed = adfilter.filter_hls(text, "https://cdn.test/v.m3u8")
    assert removed == 0 and out == text
    # 直播窗口删过半不回退（SCTE 广告时段正常行为）
    live = _playlist(n=20, dur=10.0).replace("#EXT-X-ENDLIST\n", "")
    head = "\n".join(live.splitlines()[:5]) + "\n"
    monkeypatch.setattr(adfilter, "_apply_user_rules",
                        lambda t: (head, 999))
    out, removed = adfilter.filter_hls(live, "https://cdn.test/v.m3u8")
    assert out.count("#EXTINF") == 1


def test_is_tv_locator_none_and_cms_movie():
    assert not inj.is_tv({"type_name": "电影", "locator": None,
                          "lines": {"线": [{}]}})
    assert not inj.is_tv({"type_name": "电视剧", "locator": None,
                          "lines": {}})
    # CMS 电影上下集不误判 TV；脚本源电影类多集出墙
    assert not inj.is_tv({"type_name": "电影", "locator": {"kind": "cms"},
                          "lines": {"线": [{}, {}]}})
    assert inj.is_tv({"type_name": "电影",
                      "locator": {"kind": "drpy"},
                      "lines": {"线": [{}, {}]}})
    assert not inj.is_tv({"type_name": "综艺", "locator": None,
                          "lines": {"线": [{}]}})
