"""P2 宽捕获收窄（2026-12-21 批次，41 处）的行为回归。

每处收窄测两面：真实失败（坏 JSON/坏 URL/坏数字）仍走原兜底；
哨兵 RuntimeError 不再被吞（编程错误应暴露，而不是静默降级）。
未逐处给测试的同类站点（play_proxy 请求体 JSON×7 与
favorite/play list 上游 JSON、状态 load×5）与已测站点同构：
bytes/str 的 json.loads 只抛 ValueError（UnicodeDecodeError 子类），
文件读只抛 OSError；结构论证见 test_p2_except_counts 基线注释。
"""
import json

import pytest

import adfilter
import fnusers
import netutil
import pansou
import sniff
import tvbox


def _boom(*a, **k):
    raise RuntimeError("sentinel-boom")


# ---------------------------------------------------------------- 真实失败仍兜底

def test_host_of_bad_url_fallback():
    assert netutil.host_of("http://Example.COM:8080/x") == "example.com"
    assert netutil.host_of("http://[::1") == ""
    assert netutil.host_of(None) == ""


def test_adfilter_host_parse_fallback():
    assert adfilter._host_matches(["example.com"],
                                  "http://example.com/a.ts") is True
    assert adfilter._host_matches(["example.com"], "http://[::1") is False
    assert adfilter.mirror_poster_url("http://[::1") == "http://[::1"


def test_tvbox_json_loads_dict_fallback():
    assert tvbox._json_loads_dict('{"a": 1}') == {"a": 1}
    assert tvbox._json_loads_dict("{broken") is None
    assert tvbox._json_loads_dict("[1]") is None


def test_sniff_extract_fallback():
    assert sniff._extract_player_aaaa(
        'var player_aaaa={"url":"http://x/y.m3u8"}') == {
        "url": "http://x/y.m3u8"}
    assert sniff._extract_player_aaaa("no player here") is None
    assert sniff._extract_player_aaaa(
        "var player_aaaa={broken json}") is None


def test_fnusers_clean_token_unquote():
    assert fnusers._clean_token("Bearer abc%20def") == "abc def"
    assert fnusers._clean_token("") == ""


def test_pansou_url_has_pwd():
    assert pansou._pansou_url_has_pwd("https://pan.example/s/1?pwd=ab") is True
    assert pansou._pansou_url_has_pwd("https://pan.example/s/1") is False
    assert pansou._pansou_url_has_pwd("http://[::1") is False


def test_item_routes_line_guid_roundtrip_and_garbage():
    import item_routes
    guid = item_routes._line_season_guid("og1", "lineA", 3)
    assert item_routes._parse_line_season_guid(guid) == ("og1", "lineA", 3)
    prefix = item_routes._LINE_SEASON_PREFIX
    assert item_routes._parse_line_season_guid(prefix + "!!!not-b64!!!") is None
    assert item_routes._parse_line_season_guid("unrelated") is None


def test_poster_disk_config_parse_fallback(monkeypatch):
    import poster_proxy
    monkeypatch.setattr(poster_proxy.cfgmod.config, "read",
                        lambda *a, **k: "not-a-number")
    assert poster_proxy._poster_disk_enabled() is False
    assert poster_proxy._poster_disk_max_bytes() == \
        poster_proxy._POSTER_DISK_MAX_BYTES_DEFAULT
    monkeypatch.setattr(poster_proxy.cfgmod.config, "read",
                        lambda *a, **k: float("inf"))
    assert poster_proxy._poster_disk_enabled() is False


def test_state_load_corrupt_file_fallback(tmp_path, monkeypatch):
    import subscriptions
    p = tmp_path / "subscriptions.json"
    p.write_text("{broken", encoding="utf-8")
    monkeypatch.setattr(subscriptions, "_STATE", p)
    assert subscriptions._load() == {}


# ---------------------------------------------------------------- 哨兵不再被吞

def test_sentinel_not_swallowed_tvbox(monkeypatch):
    monkeypatch.setattr(json, "loads", _boom)
    with pytest.raises(RuntimeError):
        tvbox._json_loads_dict('{"a": 1}')


def test_sentinel_not_swallowed_sniff(monkeypatch):
    monkeypatch.setattr(json, "loads", _boom)
    with pytest.raises(RuntimeError):
        sniff._extract_player_aaaa('var player_aaaa={"url":"x"}')


def test_sentinel_not_swallowed_subscriptions_load(tmp_path, monkeypatch):
    import subscriptions
    p = tmp_path / "subscriptions.json"
    p.write_text('{"subscriptions": {}}', encoding="utf-8")
    monkeypatch.setattr(subscriptions, "_STATE", p)
    monkeypatch.setattr(json, "loads", _boom)
    with pytest.raises(RuntimeError):
        subscriptions._load()
