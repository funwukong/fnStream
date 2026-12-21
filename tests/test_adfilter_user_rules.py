"""用户自定义去广告规则：四种类型、直播不误删、过宽回退、非法忽略。"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "proxy"))

import adfilter  # noqa: E402
import config as cfgmod  # noqa: E402


def _playlist(live=False):
    lines = ["#EXTM3U", "#EXT-X-TARGETDURATION:10"]
    # 广告段（间断分隔的非主体段，短分片 + 广告域名）
    lines += ["#EXT-X-DISCONTINUITY", "#EXTINF:2.0,",
              "https://ads.example.com/ad/spot_ad_1.ts",
              "#EXTINF:2.0,", "https://cdn.example.com/movie_ad_2.ts"]
    lines += ["#EXT-X-DISCONTINUITY"]
    for i in range(10):
        lines += ["#EXTINF:10.0,", f"https://cdn.example.com/main_{i}.ts"]
    if not live:
        lines.append("#EXT-X-ENDLIST")
    return "\n".join(lines) + "\n"


def _with_rules(monkeypatch, rules):
    monkeypatch.setattr(cfgmod.config, "_cfg",
                        {**cfgmod.config._cfg, "ad_rules": rules,
                         "ad_filter_enabled": True,
                         "ad_filter_dynamic": False})


def test_domain_rule(monkeypatch):
    _with_rules(monkeypatch, ["domain:ads.example.com"])
    out, removed = adfilter.filter_hls(_playlist(), "https://x.example.com/a.m3u8")
    assert "spot_ad_1" not in out and removed >= 1
    assert out.count("main_") == 10


def test_url_contains_rule(monkeypatch):
    _with_rules(monkeypatch, ["url_contains:movie_ad_"])
    out, _ = adfilter.filter_hls(_playlist(), "https://x.example.com/a.m3u8")
    assert "movie_ad_2" not in out and out.count("main_") == 10


def test_regex_rule(monkeypatch):
    _with_rules(monkeypatch, [r"regex:.*_ad_\d+\.ts"])
    out, _ = adfilter.filter_hls(_playlist(), "https://x.example.com/a.m3u8")
    assert "_ad_" not in out and out.count("main_") == 10


def test_duration_lt_only_non_main_block(monkeypatch):
    _with_rules(monkeypatch, ["duration_lt:3"])
    out, _ = adfilter.filter_hls(_playlist(), "https://x.example.com/a.m3u8")
    assert "spot_ad_1" not in out and "movie_ad_2" not in out
    assert out.count("main_") == 10


def test_live_not_touched_by_user_rules(monkeypatch):
    _with_rules(monkeypatch, ["domain:cdn.example.com"])
    out, _ = adfilter._apply_user_rules(_playlist(live=True))
    assert out.count("main_") == 10 and "movie_ad_2" in out


def test_too_wide_rules_roll_back(monkeypatch):
    _with_rules(monkeypatch, ["url_contains:.ts"])
    out, removed = adfilter._apply_user_rules(_playlist())
    assert removed == 0 and out.count("main_") == 10


def test_invalid_rules_ignored_with_errors():
    rules, errors = adfilter.parse_user_rules(
        ["domain:ads.example.com", "bogus", "regex:(a+)+$",
         "regex:[unclosed", "duration_lt:abc", "duration_lt:999",
         "unknown:x"])
    assert [r["type"] for r in rules] == ["domain"]
    assert len(errors) == 6


def test_no_rules_no_change(monkeypatch):
    _with_rules(monkeypatch, [])
    text = _playlist()
    out, removed = adfilter._apply_user_rules(text)
    assert out == text and removed == 0


def _vendor_playlist(host, ad_segs):
    lines = ["#EXTM3U", "#EXT-X-DISCONTINUITY"]
    for dur, name in ad_segs:
        lines += [f"#EXTINF:{dur},", f"https://{host}/{name}"]
    lines += ["#EXT-X-DISCONTINUITY"]
    for i in range(10):
        lines += ["#EXTINF:10.0,", f"https://{host}/main_{i}.ts"]
    lines.append("#EXT-X-ENDLIST")
    return "\n".join(lines) + "\n"


def test_vendor_heimuer_equal_dur():
    text = _vendor_playlist("cdn.hmrv.example.com",
                            [(5.0, "a1.ts"), (5.0, "a2.ts"), (5.0, "a3.ts")])
    out, removed = adfilter._apply_vendor_rules(text)
    assert removed == 3 and out.count("main_") == 10


def test_vendor_cap_protects_long_block():
    # 非凡云上限 22s：30s 间断块不删
    text = _vendor_playlist("vip.ffzy.example.com",
                            [(10.0, "x1.ts"), (10.0, "x2.ts"), (10.0, "x3.ts")])
    out, removed = adfilter._apply_vendor_rules(text)
    assert removed == 0


def test_vendor_modujx_mark():
    text = _vendor_playlist("modujx.example.com",
                            [(6.0, "9104kb/a.ts"), (6.0, "9104kb/b.ts")])
    # 路径需含 /9104kb
    text = text.replace("modujx.example.com/9104kb",
                        "modujx.example.com/v/9104kb")
    out, removed = adfilter._apply_vendor_rules(text)
    assert removed == 2 and out.count("main_") == 10


def test_vendor_unknown_host_untouched():
    text = _vendor_playlist("cdn.unknown.example.com",
                            [(5.0, "a1.ts"), (5.0, "a2.ts"), (5.0, "a3.ts")])
    out, removed = adfilter._apply_vendor_rules(text)
    assert removed == 0
