"""直播数据源（仅用户自定义订阅，无内置频道）：解析/排序/容错/隔离。"""
import asyncio
import hashlib
import time

import pytest

import catalog as catalogmod
import libfilter
import playback_target
import providers
import zhibo
from config import config

NOW_MS = int(time.time() * 1000)

CHANNELS = {
    "generated": "2026-12-11T06:31:00Z",
    "channels": [
        {"id": "live_cctv1", "name": "CCTV-1", "section": "央卫视",
         "logo": "https://cdn.example/cctv1.png",
         "lines": [
             {"url": "http://a.example/cctv1.m3u8", "kind": "M3U8",
              "ua": "TestUA/1.0", "alive": 0, "kbs": 9000},
             {"url": "https://b.example/cctv1.m3u8", "kind": "M3U8",
              "ua": "", "alive": 1, "kbs": 2000},
             {"url": "https://c.example/cctv1.flv", "kind": "FLV",
              "ua": "", "alive": 1, "kbs": 3000},
         ]},
        {"id": "live_local", "name": "地方台一", "section": "地方台",
         "logo": "", "lines": [{"url": "https://d.example/x.m3u8",
                                 "kind": "M3U8", "alive": 1, "kbs": 100}]},
        {"id": "live_hk", "name": "港台一", "section": "港澳台",
         "logo": "", "lines": [{"url": "https://e.example/y.m3u8",
                                 "kind": "M3U8", "alive": 1, "kbs": 100}]},
        {"id": "", "name": "坏行", "section": "央卫视", "lines": []},
    ],
}
EPG = {"live_cctv1": [
           [NOW_MS - 30 * 60000, 60, "正在播节目"],
           [NOW_MS + 30 * 60000, 60, "下一个节目"],
       ]}
CHANNELS = dict(CHANNELS, epg=EPG)


_ZHIBO_CFG_KEYS = ("zhibo_enabled", "zhibo_hide_dead",
                   "zhibo_direct", "zhibo_subscriptions",
                   "zhibo_categories", "zhibo_categories_v2",
                   "zhibo_hidden_categories",
                   "zhibo_selected_categories",
                   "zhibo_groups_v3_migrated",
                   "zhibo_ua", "zhibo_ua_auto_proxy",
                   "zhibo_auto_refresh",
                   "acl_default_visible", "acl_default_online")


@pytest.fixture(autouse=True)
def _fresh(tmp_path, monkeypatch):
    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path))
    zhibo._reset_for_test()
    # 自隔离：快照 zhibo 配置键，用例后恢复（内存+落盘一并），
    # 不把开关/订阅泄漏给后续用例（conftest 只恢复内存 _cfg）。
    import copy
    snap = {k: copy.deepcopy(config.read(k)) for k in _ZHIBO_CFG_KEYS}
    # 新装 ACL 默认 fail-closed；本文件测直播不测 ACL，显式放行可见性，
    # 用例后由 snap 恢复原值。
    config.save({"acl_default_visible": True, "acl_default_online": True})
    yield
    zhibo._reset_for_test()
    config.save(snap)


SEED_URL = "https://seed.example/live.json"


def _fetcher(url):
    return CHANNELS


def _tick_all_groups():
    """模拟用户在管理台勾选全部实际分组（新分组默认未勾选）。"""
    names = []
    for r in zhibo._pool_snapshot()["rows"]:
        for g in r.get("_actual_groups") or [""]:
            if g not in names and not zhibo._is_adult_group(g):
                names.append(g)
    config.save({"zhibo_selected_categories": names,
                 "zhibo_groups_v3_migrated": True,
                 "zhibo_hidden_categories": []})
    return zhibo.status()


def _add(url, fetcher=None):
    zhibo.add_subscription(url, fetcher)
    return _tick_all_groups()


def _seed(payload=None):
    """以用户自定义 json 订阅形态注入频道（无内置源）并勾选分组。"""
    return _add(SEED_URL,
                lambda url: CHANNELS if payload is None else payload)


def test_no_builtin_channels_empty_without_subscription():
    # 无自定义订阅：无频道、无库卡片、刷新不拉任何内置源。
    assert zhibo.channels() == []
    assert zhibo.total() == 0
    st = zhibo.fetch_and_cache(lambda url: (_ for _ in ()).throw(
        AssertionError("不应拉取内置源")))
    assert st["channels_visible"] == 0
    assert st["subscriptions"] == []
    import app as appmod
    assert all(s.get("kind") != "zhibo"
               for s in appmod.standalone_sources_active())


def test_custom_json_seed_all_sections_visible():
    st = _seed()
    assert st["last_ok"] is True
    assert st["channels_total"] == 3          # 坏行被过滤
    assert st["channels_visible"] == 3        # 自定义订阅不过分区过滤
    names = [c["name"] for c in zhibo.channels()]
    assert names == ["CCTV-1", "地方台一", "港台一"]
    import app as appmod
    assert any(s.get("kind") == "zhibo"
               for s in appmod.standalone_sources_active())


def test_legacy_builtin_cache_cleaned(tmp_path):
    (tmp_path / "zhibo_channels.json").write_text(
        '{"generated":"x","channels":[{"id":"a","name":"旧台",'
        '"lines":[{"url":"https://old.example/x.m3u8","alive":1}]}]}',
        encoding="utf-8")
    (tmp_path / "zhibo_epg.json").write_text(
        '{"generated":"x","channels":{}}', encoding="utf-8")
    zhibo._reset_for_test()
    assert zhibo.channels() == []             # 旧内置缓存不展示
    assert not (tmp_path / "zhibo_channels.json").exists()
    assert not (tmp_path / "zhibo_epg.json").exists()


def test_line_sort_alive_first_then_kbs():
    _seed()
    lines = zhibo.channel("live_cctv1")["lines"]
    assert [ln["url"] for ln in lines] == [
        "https://c.example/cctv1.flv",        # alive 且 kbs 最高
        "https://b.example/cctv1.m3u8",
        "http://a.example/cctv1.m3u8",        # 未探活兜底排最后
    ]


def test_epg_now_next_overview():
    _seed()
    cur, nxt = zhibo.epg_now_next("live_cctv1", NOW_MS)
    assert cur["title"] == "正在播节目"
    assert nxt["title"] == "下一个节目"
    assert "正在播：正在播节目" in zhibo.overview_of(
        zhibo.channel("live_cctv1"), NOW_MS)


def test_fetch_failure_keeps_old_data():
    _seed()

    def boom(url):
        raise OSError("network down")

    st = zhibo.fetch_and_cache(boom)
    assert st["last_ok"] is False
    assert st["channels_total"] == 3


def test_disabled_returns_empty():
    _seed()
    config.save({"zhibo_enabled": False})
    assert zhibo.channels() == []
    assert providers.zhibo_titles() == []


def test_titles_mapping_and_guid():
    _seed()
    titles = providers.zhibo_titles()
    assert [t.title for t in titles] == ["CCTV-1", "地方台一", "港台一"]
    t = titles[0]
    assert t.provider == "zhibo"
    assert t.locator["kind"] == "zhibo"
    # 线路选集化：单条播放线路下每线一集（不再是平行变体线路墙）。
    assert list(t.sources) == ["直播线路"]
    eps = t.sources["直播线路"]
    assert [e.title for e in eps] == [
            "线路1 · 自定义 · 3000kbs", "线路2 · 自定义 · 2000kbs",
                "线路3 · 自定义 · 9000kbs"]
    assert [e.url for e in eps] == [
        "https://c.example/cctv1.flv", "https://b.example/cctv1.m3u8",
        "http://a.example/cctv1.m3u8"]
    assert all(e.zhibo and e.direct for e in eps)
    assert eps[2].headers == {"User-Agent": "TestUA/1.0"}
    assert t.remarks == "自定义订阅 · 央卫视 · 3条线路"  # json 实际分组名与管理台/TV 同口径
    from store import make_guid
    assert make_guid(t) == hashlib.md5(b"on_zhibo_live_cctv1").hexdigest()


def test_episode_wall_form_and_target_per_line():
    """详情选集墙：TV 形态、episode guid 确定性派生、点哪集只播哪条线。"""
    import inject as inj
    from store import episode_guid, make_guid, store
    _seed()
    t = providers.zhibo_titles()[0]
    brief = store.remember_titles([t])[0]
    og = make_guid(t)
    assert inj.is_tv(brief)
    detail = inj.detail_item(brief)
    assert detail["type"] == "TV"
    assert detail["number_of_seasons"] == 1
    assert detail["number_of_episodes"] == 3
    rows = inj.episode_list(brief)
    assert [r["title"] for r in rows] == [
            "线路1 · 自定义 · 3000kbs", "线路2 · 自定义 · 2000kbs",
                "线路3 · 自定义 · 9000kbs"]
    assert [r["guid"] for r in rows] == [
        episode_guid(og, "", i) for i in range(3)]
    assert all(r["type"] == "Episode" and r["can_play"] == 1 for r in rows)
    # 每集播放 target 只含该集那一条 url，不跨线自动赛马。
    for i, url in enumerate([
            "https://c.example/cctv1.flv", "https://b.example/cctv1.m3u8",
            "http://a.example/cctv1.m3u8"]):
        target = store.get_episode_target(episode_guid(og, "", i))
        assert target["url"] == url and target["zhibo"]
        cands = store.target_lines(target)
        assert [c["url"] for c in cands] == [url]
    # 单线路频道也是 TV（选集墙 1 集），不退回 Movie。
    single = providers.zhibo_titles()[2]
    from inject import brief_of
    assert inj.is_tv(brief_of(single))


def test_isolation_lib_keys_and_search():
    _seed()
    from inject import brief_of
    brief = brief_of(providers.zhibo_titles()[0])
    # 唯一归属独立库，不泄漏进 catalog:live
    assert libfilter.brief_lib_keys(brief) == {"standalone:zhibo"}
    assert "zhibo" in catalogmod._NON_CMS_KINDS
    assert providers._source_kind_of({"kind": "zhibo"}) == "zhibo"
    # 全局搜索不混入直播源
    srcs = [{"id": "zhibo", "kind": "zhibo", "enabled": True,
             "name": "直播频道", "api": "zhibo://custom"}]
    assert asyncio.run(providers.search_all("CCTV", sources=srcs)) == []
    assert asyncio.run(providers._dispatch_search(
        None, srcs[0], "CCTV")) == []


def test_playback_mode():
    assert playback_target.mode(
        {"zhibo": True, "m3u8": True, "url": "x.m3u8"}) == "hls"
    assert playback_target.mode(
        {"zhibo": True, "m3u8": False, "url": "x.flv"}) == "direct"


def test_builtin_source_registered_standalone():
    src = next(s for s in providers.DEFAULT_SOURCES if s["id"] == "zhibo")
    assert src["kind"] == "zhibo" and src["standalone"] and src["enabled"]


# ---------------- 隐藏失效频道 ----------------

DEAD_CHANNELS = {
    "generated": "2026-12-11T06:31:00Z",
    "channels": [
        {"id": "live_ok", "name": "好台", "section": "央卫视", "logo": "",
         "lines": [{"url": "https://ok.example/x.m3u8", "alive": 1,
                    "kbs": 100}]},
        {"id": "live_dead", "name": "死台", "section": "央卫视", "logo": "",
         "lines": [{"url": "https://dead.example/x.m3u8", "alive": 0,
                    "kbs": 9000},
                   {"url": "https://dead2.example/x.m3u8", "alive": 0,
                    "kbs": 100}]},
        {"id": "live_unprobed", "name": "未探测台", "section": "港澳台",
         "logo": "",
         "lines": [{"url": "https://u.example/x.m3u8", "kbs": 500}]},
    ],
}


def _dead_fetcher(url):
    return DEAD_CHANNELS if "channels" in url else EPG


def test_hide_dead_default_and_status_count():
    st = _seed(DEAD_CHANNELS)
    # 全线路明确 alive=0 默认隐藏；未探测线路不误杀。
    assert [c["name"] for c in zhibo.channels()] == ["好台", "未探测台"]
    assert st["channels_visible"] == 2
    assert st["channels_dead"] == 1
    assert st["channels_hidden_dead"] == 1
    assert st["hide_dead"] is True
    # 详情/收藏回放仍能取到被隐藏频道。
    assert zhibo.channel("live_dead")["name"] == "死台"


def test_hide_dead_can_be_switched_off():
    _seed(DEAD_CHANNELS)
    config.save({"zhibo_hide_dead": False})
    assert [c["name"] for c in zhibo.channels()] == [
        "好台", "死台", "未探测台"]
    st = zhibo.status()
    assert st["channels_hidden_dead"] == 0
    assert st["channels_dead"] == 1
    assert st["channels_visible"] == 3


# ---------------- 自定义订阅：三格式解析 ----------------

M3U_TEXT = """#EXTM3U
#EXTINF:-1 tvg-id="cctv1" tvg-logo="https://logo.example/cctv1.png" group-title="央视",CCTV-1
https://m3u.example/cctv1.m3u8
#EXTINF:-1 tvg-logo="" group-title="央视",CCTV-1
https://m3u2.example/cctv1.m3u8|User-Agent=SubUA/2.0
#EXTINF:-1 group-title="体育频道",体育台
https://m3u.example/sport.m3u8
#EXTINF:-1 group-title="香港",凤凰卫视
https://m3u.example/phoenix.m3u8
"""

TXT_TEXT = """央视,#genre#
CCTV-1,https://txt.example/cctv1.m3u8
CCTV-1,https://txt2.example/cctv1.m3u8$线路二
湖南卫视,https://txt.example/hunan.m3u8
地方台,#genre#
地方新闻,https://txt.example/local.m3u8
体育,#genre#
体育台,https://txt.example/sport.m3u8#https://txt2.example/sport.m3u8
"""

CUSTOM_JSON = {
    "generated": "2026-12-15T00:00:00Z",
    "channels": [
        {"id": "live_cctv1", "name": "CCTV-1", "section": "央卫视",
         "logo": "",
         "lines": [{"url": "https://json.example/cctv1.m3u8",
                    "alive": 1, "kbs": 5000}]},
        {"id": "json_only", "name": "Json台", "section": "影视", "logo": "",
         "lines": [{"url": "https://json.example/only.m3u8",
                    "alive": 1, "kbs": 800}]},
        {"id": "json_dead", "name": "Json死台", "section": "影视",
         "logo": "",
         "lines": [{"url": "https://json.example/dead.m3u8",
                    "alive": 0, "kbs": 800}]},
    ],
}


def test_parse_m3u_merge_group_logo():
    rows, fmt, _, _epg = zhibo.parse_custom_payload(M3U_TEXT)
    assert fmt == "m3u"
    by_name = {r["name"]: r for r in rows}
    assert set(by_name) == {"CCTV-1", "体育台", "凤凰卫视"}
    cctv = by_name["CCTV-1"]          # 同名多条合并多线路
    assert len(cctv["lines"]) == 2
    assert cctv["section"] == "央视"  # 分组原名，不映射分区
    assert cctv["logo"] == "https://logo.example/cctv1.png"
    assert cctv["lines"][1]["ua"] == "SubUA/2.0"
    assert by_name["体育台"]["section"] == "体育频道"  # 未映射保留分组名
    assert by_name["凤凰卫视"]["section"] == "香港"  # 原名保留


def test_parse_txt_merge_group():
    rows, fmt, _, _epg = zhibo.parse_custom_payload(TXT_TEXT)
    assert fmt == "txt"
    by_name = {r["name"]: r for r in rows}
    assert set(by_name) == {"CCTV-1", "湖南卫视", "地方新闻", "体育台"}
    assert len(by_name["CCTV-1"]["lines"]) == 2   # 同名多行合并
    assert by_name["CCTV-1"]["section"] == "央视"
    assert by_name["CCTV-1"]["lines"][1]["url"] == \
        "https://txt2.example/cctv1.m3u8"          # $备注已剥
    assert by_name["湖南卫视"]["section"] == "央视"
    assert by_name["地方新闻"]["section"] == "地方台"
    assert len(by_name["体育台"]["lines"]) == 2    # 一行多地址
    assert by_name["体育台"]["section"] == "体育"


def test_parse_custom_json():
    rows, fmt, gen, _epg = zhibo.parse_custom_payload(CUSTOM_JSON)
    assert fmt == "json" and gen == "2026-12-15T00:00:00Z"
    assert [r["name"] for r in rows] == ["CCTV-1", "Json台", "Json死台"]
    # 文本形态的 json 也能识别
    import json as _json
    rows2, fmt2, _, _ = zhibo.parse_custom_payload(_json.dumps(CUSTOM_JSON))
    assert fmt2 == "json" and len(rows2) == 3


# ---------------- 自定义订阅：合并/启停/失败保留 ----------------

def _sub_fetcher(mapping):
    def fetch(url):
        if url in mapping:
            value = mapping[url]
            if isinstance(value, Exception):
                raise value
            return value
        return _fetcher(url)
    return fetch


def test_custom_subscription_merge_dedupe_sort():
    _seed()
    url = "https://sub.example/live.m3u"
    st = _add(url, _sub_fetcher({url: M3U_TEXT}))
    assert st["subscriptions"][1]["format"] == "m3u"
    assert st["subscriptions"][1]["channels"] == 3
    names = [c["name"] for c in zhibo.channels()]
    # CCTV-1 与种子订阅同名去重；体育台/凤凰卫视新增。
    assert names == ["CCTV-1", "地方台一", "港台一", "体育台", "凤凰卫视"]
    cctv = zhibo.channel("live_cctv1")   # 频道 id/guid 身份保留
    urls = [ln["url"] for ln in cctv["lines"]]
    # alive 线在前（kbs 降序），未探测居中，明确失效最后。
    assert urls == [
        "https://c.example/cctv1.flv",
        "https://b.example/cctv1.m3u8",
        "https://m3u.example/cctv1.m3u8",
        "https://m3u2.example/cctv1.m3u8",
        "http://a.example/cctv1.m3u8",
    ]
    titles = providers.zhibo_titles()
    assert [t.title for t in titles] == names
    assert len(titles[0].sources["直播线路"]) == 5


def test_custom_txt_and_json_merge():
    _seed()
    txt_url = "https://sub.example/live.txt"
    json_url = "https://sub.example/channels.json"
    fetch = _sub_fetcher({txt_url: TXT_TEXT, json_url: CUSTOM_JSON})
    _add(txt_url, fetch)
    st = _add(json_url, fetch)
    assert [s["format"] for s in st["subscriptions"]] == ["json", "txt", "json"]
    names = [c["name"] for c in zhibo.channels()]
    assert "湖南卫视" in names and "Json台" in names
    assert "Json死台" not in names       # json 明确 alive=0 同口径隐藏
    assert st["channels_hidden_dead"] >= 1
    cctv = zhibo.channel("live_cctv1")
    urls = [ln["url"] for ln in cctv["lines"]]
    # json alive 5000kbs 排到 alive 组最前；txt 未探测在失效线之前。
    assert urls[0] == "https://json.example/cctv1.m3u8"
    assert urls.index("https://txt.example/cctv1.m3u8") < \
        urls.index("http://a.example/cctv1.m3u8")


def test_subscription_toggle_remove():
    _seed()
    url = "https://sub.example/live.txt"
    st = _add(url, _sub_fetcher({url: TXT_TEXT}))
    sid = st["subscriptions"][1]["id"]
    assert "湖南卫视" in [c["name"] for c in zhibo.channels()]
    st = zhibo.set_subscription_enabled(sid, False)
    assert st["subscriptions"][1]["enabled"] is False
    assert "湖南卫视" not in [c["name"] for c in zhibo.channels()]
    zhibo.set_subscription_enabled(sid, True)
    assert "湖南卫视" in [c["name"] for c in zhibo.channels()]
    st = zhibo.remove_subscription(sid)
    assert [x["url"] for x in st["subscriptions"]] == [SEED_URL]
    assert "湖南卫视" not in [c["name"] for c in zhibo.channels()]
    with pytest.raises(ValueError):
        zhibo.remove_subscription(sid)
    with pytest.raises(ValueError):
        zhibo.add_subscription("ftp://bad.example/x.m3u")


def test_subscription_failure_keeps_old_data():
    _seed()
    url = "https://sub.example/live.m3u"
    _add(url, _sub_fetcher({url: M3U_TEXT}))
    assert "体育台" in [c["name"] for c in zhibo.channels()]
    st_list = zhibo.refresh_subscriptions(
        _sub_fetcher({url: OSError("network down")}))
    rec = next(x for x in st_list if x["format"] == "m3u")
    assert rec["last_ok"] is False
    assert "network down" in rec["last_error"]
    assert rec["channels"] == 3      # 旧数据保留
    assert "体育台" in [c["name"] for c in zhibo.channels()]
    st = zhibo.status()
    assert st["subscriptions_failed"] == 1
    # 解析失败同样保留旧数据
    st_list = zhibo.refresh_subscriptions(_sub_fetcher({url: "不是订阅"}))
    assert next(x for x in st_list
                if x["format"] == "m3u")["last_ok"] is False
    assert "体育台" in [c["name"] for c in zhibo.channels()]


def test_subscription_data_persisted_and_reloaded(tmp_path):
    _seed()
    url = "https://sub.example/live.txt"
    _add(url, _sub_fetcher({url: TXT_TEXT}))
    assert (tmp_path / "zhibo_subscriptions.json").exists()
    # 配置里落了订阅（id/url/enabled），数据原子落盘 state/。
    saved = config.read("zhibo_subscriptions", [])
    assert len(saved) == 2 and saved[1]["url"] == url
    assert saved[1]["enabled"] is True
    zhibo._reset_for_test()                  # 模拟重启从落盘恢复
    assert "湖南卫视" in [c["name"] for c in zhibo.channels()]


def test_admin_subscription_endpoints_require_token(monkeypatch):
    """管理写端点走令牌：无令牌 401，带令牌可增/启停/删。"""
    from fastapi.testclient import TestClient
    import app as appmod
    from admin_requests import post_admin
    _seed()
    monkeypatch.setattr(zhibo, "_fetch_text",
                        lambda url, fetcher=None: TXT_TEXT)
    url = "https://sub.example/admin.txt"
    with TestClient(appmod.app, raise_server_exceptions=False) as cli:
        r = cli.post("/v/api/ext/zhibo/subscription/add", json={"url": url})
        assert r.status_code == 401
        r = post_admin(cli, "/v/api/ext/zhibo/subscription/add",
                       json={"url": "ftp://bad.example/x"})
        assert r.json()["code"] == 400
        r = post_admin(cli, "/v/api/ext/zhibo/subscription/add",
                       json={"url": url})
        assert r.json()["code"] == 0
        subs = r.json()["data"]["subscriptions"]
        assert len(subs) == 2 and subs[1]["format"] == "txt"
        sid = subs[1]["id"]
        r = post_admin(cli, "/v/api/ext/zhibo/config",
                       json={"hide_dead": False})
        assert r.json()["data"]["hide_dead"] is False
        r = post_admin(cli, "/v/api/ext/zhibo/subscription/toggle",
                       json={"id": sid, "enabled": False})
        assert r.json()["data"]["subscriptions"][1]["enabled"] is False
        r = post_admin(cli, "/v/api/ext/zhibo/subscription/remove",
                       json={"id": sid})
        assert len(r.json()["data"]["subscriptions"]) == 1
        r = cli.get("/v/api/ext/zhibo/status")
        assert r.json()["code"] == 0
        assert "channels_hidden_dead" in r.json()["data"]


def test_standalone_list_tv_cards_and_episode_routes():
    """直播库列表是 TV 频道卡（非 Directory 线路墙），详情/季/集路由通。"""
    from fastapi.testclient import TestClient
    import app as appmod
    _seed()
    lib = appmod.standalone_lib_guid("zhibo")
    with TestClient(appmod.app, raise_server_exceptions=False) as cli:
        r = cli.post("/v/api/v1/item/list", json={"ancestor_guid": lib})
        assert r.json()["code"] == 0
        rows = r.json()["data"]["list"]
        assert [row["type"] for row in rows] == ["TV", "TV", "TV"]
        assert rows[0]["title"].startswith("CCTV-1")
        assert "\u3010\u5728\u7ebf\u3011" not in rows[0]["title"]
        assert rows[0]["number_of_episodes"] == 3
        og = rows[0]["guid"]
        detail = cli.get(f"/v/api/v1/item/{og}").json()["data"]
        assert detail["type"] == "TV"
        assert detail["number_of_episodes"] == 3
        seasons = cli.get(f"/v/api/v1/season/list/{og}").json()["data"]
        assert len(seasons) == 1
        eps = cli.get(
            f"/v/api/v1/episode/list/{seasons[0]['guid']}").json()["data"]
        assert [e["title"] for e in eps] == [
            "线路1 · 自定义 · 3000kbs", "线路2 · 自定义 · 2000kbs",
                "线路3 · 自定义 · 9000kbs"]
        assert all(e["type"] == "Episode" for e in eps)


# ---------------- 播放方式：代理（默认）/ 直连 ----------------

def test_direct_default_on_and_url_gate():
    assert zhibo.direct() is True
    assert zhibo.status()["direct"] is True
    target = {"zhibo": True, "url": "https://b.example/cctv1.m3u8"}
    assert zhibo.direct_play_url(target) == target["url"]
    config.save({"zhibo_direct": False})
    assert zhibo.direct() is False
    assert zhibo.direct_play_url(target) == ""        # 代理模式不直出
    config.save({"zhibo_direct": True})
    assert zhibo.direct() is True
    assert zhibo.status()["direct"] is True
    assert zhibo.direct_play_url(target) == target["url"]
    # 非直播目标不受开关影响；非 http(s) 原始地址不直出（走代理兜底）。
    assert zhibo.direct_play_url(
        {"url": "https://b.example/x.m3u8"}) == ""
    assert zhibo.direct_play_url(
        {"zhibo": True, "url": "rtmp://b.example/live"}) == ""


def test_play_link_proxy_vs_direct_modes():
    """两种模式的播放地址生成：代理=fnmedia preset/direct，
    直连=原始线路 URL（play/play 与 media/range 一致）。"""
    from fastapi.testclient import TestClient
    import app as appmod
    from admin_requests import post_admin
    _seed()
    lib = appmod.standalone_lib_guid("zhibo")
    with TestClient(appmod.app, raise_server_exceptions=False) as cli:
        rows = cli.post("/v/api/v1/item/list",
                        json={"ancestor_guid": lib}).json()["data"]["list"]
        og = rows[0]["guid"]
        seasons = cli.get(f"/v/api/v1/season/list/{og}").json()["data"]
        eps = cli.get(
            f"/v/api/v1/episode/list/{seasons[0]['guid']}").json()["data"]

        def media_guid(ep):
            info = cli.post("/v/api/v1/play/info",
                            json={"item_guid": ep["guid"]}).json()["data"]
            return info["media_guid"]

        def play_link(mg):
            r = cli.post("/v/api/v1/play/play",
                         json={"media_guid": mg, "video_guid": ""})
            return r.json()["data"]

        mg_flv, mg_m3u8 = media_guid(eps[0]), media_guid(eps[1])
        config.save({"zhibo_direct": False})
        # 代理：地址是 fnmedia 同源 preset，不含原始线路。
        data = play_link(mg_m3u8)
        assert data["play_link"].startswith("/v/media/online/")
        assert "preset.m3u8" in data["play_link"]
        assert "b.example" not in data["play_link"]
        r = cli.get(f"/v/api/v1/media/range/{mg_m3u8}",
                    follow_redirects=False)
        assert r.status_code == 302
        assert r.headers["location"].startswith("/v/media/online/")
        # 管理台切直连并持久化。
        r = post_admin(cli, "/v/api/ext/zhibo/config",
                       json={"direct": True})
        assert r.json()["data"]["direct"] is True
        assert config.read("zhibo_direct") is True
        # 直连：原始线路 URL 原样给客户端，wrapper 按扩展名判。
        data = play_link(mg_m3u8)
        assert data["play_link"] == "https://b.example/cctv1.m3u8"
        assert data["wrapper"] == "HLS"
        data = play_link(mg_flv)
        assert data["play_link"] == "https://c.example/cctv1.flv"
        assert data["wrapper"] == "MP4"
        r = cli.get(f"/v/api/v1/media/range/{mg_m3u8}",
                    follow_redirects=False)
        assert r.status_code == 302
        assert r.headers["location"] == "https://b.example/cctv1.m3u8"
        # 切回代理恢复 fnmedia 地址。
        r = post_admin(cli, "/v/api/ext/zhibo/config",
                       json={"direct": False})
        assert r.json()["data"]["direct"] is False
        assert play_link(mg_m3u8)["play_link"].startswith(
            "/v/media/online/")


def test_subscription_url_masked_in_status():
    url = "https://sub.example/live.txt?token=secret123"
    st = _add(url, _sub_fetcher({url: TXT_TEXT}))
    assert st["subscriptions"][0]["url"] == \
        "https://sub.example/live.txt?***"
    assert zhibo.subscriptions_missing_data() is False


# ---------------- 频道类别勾选 ----------------

def test_category_of_each_category():
    cases = {
        "CCTV-1 综合": "央视频道",
        "CGTN": "央视频道",
        "央视新闻": "央视频道",
        "湖南卫视": "卫视频道",
        "东方卫视": "卫视频道",
        "广东新闻": "地方频道",
        "深圳都市": "地方频道",
        "新闻综合频道": "地方频道",
        "TVB翡翠台": "港澳台",
        "澳门澳视": "港澳台",
        "东森新闻": "港澳台",
        "CHC家庭影院": "影视剧场",
        "动作电影": "影视剧场",
        "第一剧场": "影视剧场",
        "五星体育": "体育",
        "足球频道": "体育",
        "金鹰卡通": "少儿",
        "嘉佳卡通": "少儿",
        "纪录片频道": "其他",
        "财经频道": "其他",
    }
    for name, cat in cases.items():
        assert zhibo.category_of(name) == cat, name


def test_category_priority_conflicts():
    # 港澳台优先于卫视：凤凰卫视不归卫视频道。
    assert zhibo.category_of("凤凰卫视") == "港澳台"
    assert zhibo.category_of("香港卫视") == "港澳台"
    # 央视优先于体育/少儿。
    assert zhibo.category_of("CCTV5体育") == "央视频道"
    assert zhibo.category_of("CCTV-14少儿") == "央视频道"
    # 卫视优先于地方：省市卫视不归地方频道。
    assert zhibo.category_of("北京卫视") == "卫视频道"
    assert zhibo.category_of("广东卫视") == "卫视频道"
    # 体育/少儿/影视优先于地方。
    assert zhibo.category_of("上海五星体育") == "体育"
    assert zhibo.category_of("湖南金鹰卡通") == "少儿"
    assert zhibo.category_of("上海电影频道") == "影视剧场"


def test_category_group_fallback():
    # 名称未命中时订阅分组/section 兜底。
    assert zhibo.category_of("某频道", group="体育") == "体育"
    assert zhibo.category_of("某频道", group="港澳台") == "港澳台"
    assert zhibo.category_of("某频道", section="地方台") == "地方频道"
    assert zhibo.category_of("某频道", section="影视") == "影视剧场"
    # 名称命中时不被分组带偏。
    assert zhibo.category_of("CCTV-1", group="地方台") == "央视频道"
    assert zhibo.category_of({"name": "凤凰卫视", "group": "卫视"}) == "港澳台"


def _seed_categories():
    payload = {"channels": [
        {"id": "c1", "name": "CCTV-1", "section": "央卫视",
         "lines": [{"url": "https://a.example/1.m3u8", "alive": 1}]},
        {"id": "c2", "name": "湖南卫视", "section": "央卫视",
         "lines": [{"url": "https://a.example/2.m3u8", "alive": 1}]},
        {"id": "c3", "name": "广东新闻", "section": "地方台",
         "lines": [{"url": "https://a.example/3.m3u8", "alive": 1}]},
        {"id": "c4", "name": "凤凰卫视", "section": "港澳台",
         "lines": [{"url": "https://a.example/4.m3u8", "alive": 1}]},
    ]}
    return _add(SEED_URL, lambda url: payload)


def test_category_filter_hide_and_status():
    """实际分组勾选后显示：只列订阅分组，取消勾选整组隐藏。"""
    _seed_categories()
    assert zhibo.total() == 4  # helper 已勾选全部实际分组
    config.save({"zhibo_selected_categories": ["央卫视"],
                 "zhibo_groups_v3_migrated": True,
                 "zhibo_hidden_categories": ["地方台", "港澳台"]})
    assert [r["name"] for r in zhibo.channels()] == ["CCTV-1", "湖南卫视"]
    assert zhibo.total() == 2
    st = zhibo.status()
    assert st["channels_visible"] == 2
    assert st["channels_hidden_category"] == 2
    cats = {c["name"]: c for c in st["categories"]}
    # 只出实际分组（央卫视/地方台/港澳台），无固定类表面。
    assert set(cats) == {"央卫视", "地方台", "港澳台"}, cats
    assert cats["央卫视"]["enabled"] is True
    assert cats["央卫视"]["channels"] == 2
    assert cats["央卫视"]["visible"] == 2
    assert cats["地方台"]["enabled"] is False
    assert cats["港澳台"]["channels"] == 1
    # 央视类分组排最上。
    assert st["categories"][0]["name"] == "央卫视"
    # 收藏回放不受未勾选影响。
    assert zhibo.channel("c3")["name"] == "广东新闻"
    assert len(zhibo.channels(include_category_hidden=True)) == 4
    # 全部不勾：无可见频道，直播卡不显示（total=0）。
    config.save({"zhibo_selected_categories": []})
    assert zhibo.channels() == []
    assert zhibo.total() == 0
    assert zhibo.channel("c1") is not None


def test_category_config_endpoint_sanitizes():
    """旧 categories 提交翻译为实际分组勾选集并双写回退字段。"""
    import asyncio
    from admin_api import ext_zhibo_config

    class _Req:
        async def json(self):
            return {"categories": ["体育", "央视", "体育", ""]}

    r = asyncio.run(ext_zhibo_config(_Req()))
    assert r["code"] == 0
    assert config.read("zhibo_selected_categories") == ["体育", "央视", ""]
    assert config.read("zhibo_groups_v3_migrated") is True
    assert "18频道" not in config.read("zhibo_categories")


def test_canonical_name_cctv_aliases():
    for alias in ("中央1台", "CCTV1", "CCTV-1", "央视一套",
                  "CCTV1综合", "中央高清1台", "CCTV-1高清", "中央一台"):
        assert zhibo.canonical_name(alias) == "CCTV-1", alias
    assert zhibo.canonical_name("中央5+台") == "CCTV-5+"
    assert zhibo.canonical_name("CCTV5体育") == "CCTV-5"
    assert zhibo.canonical_name("CCTV5体育赛事") == "CCTV-5+"
    assert zhibo.canonical_name("央视新闻") == "CCTV-13"
    assert zhibo.canonical_name("央视十四套") == "CCTV-14"
    assert zhibo.canonical_name("CGTN") == "CGTN"


def test_canonical_name_no_false_merge():
    assert zhibo.canonical_name("湖南高清卫视") == "湖南卫视"
    assert zhibo.canonical_name("湖南卫视HD") == "湖南卫视"
    # 北京卫视与北京台是两个台，不合并
    assert zhibo.canonical_name("北京卫视") != zhibo.canonical_name("北京台")
    # 新闻/综合后缀保留区分
    assert zhibo.canonical_name("北京新闻频道") == "北京新闻"
    assert zhibo.canonical_name("北京综合") == "北京综合"
    # 带地名前缀按全名归一，不跨地合并
    assert zhibo.canonical_name("广州新闻") != zhibo.canonical_name("深圳新闻")
    assert zhibo.canonical_name("凤凰卫视中文台") == "凤凰中文"
    assert zhibo.canonical_name("TVB翡翠") == "翡翠台"
    assert zhibo.canonical_name("翡翠台") == "翡翠台"


def test_merge_same_channel_aliases_lines_and_logo():
    rows = [
        {"id": "a1", "name": "中央1台", "logo": "https://x/1.png",
         "lines": [{"url": "https://a.example/1.m3u8", "alive": 1,
                    "kbs": 100}]},
        {"id": "a2", "name": "CCTV-1高清", "logo": "https://x/2.png",
         "lines": [{"url": "https://b.example/1.m3u8", "alive": 1,
                    "kbs": 300},
                   {"url": "https://c.example/1.m3u8", "alive": 1,
                    "kbs": 200}]},
        {"id": "a3", "name": "北京台",
         "lines": [{"url": "https://d.example/bj.m3u8", "alive": 1}]},
        {"id": "a4", "name": "北京卫视",
         "lines": [{"url": "https://e.example/bjw.m3u8", "alive": 1}]},
    ]
    merged = zhibo.merge_channels([(rows, True)])
    names = [r["name"] for r in merged]
    assert names.count("CCTV-1") == 1
    assert "北京台" in names and "北京卫视" in names
    cctv = next(r for r in merged if r["name"] == "CCTV-1")
    assert len(cctv["lines"]) == 3
    assert cctv["lines"][0]["kbs"] == 300  # 存活/速度排序
    assert cctv["logo"] == "https://x/2.png"  # logo 取线路最多者
    assert set(cctv["_ids"]) == {"a1", "a2"}
    assert zhibo.category_of(cctv) == "央视频道"


def test_status_merged_same_count():
    payload = {"channels": [
        {"id": "x1", "name": "中央1台",
         "lines": [{"url": "https://a.example/1.m3u8", "alive": 1}]},
        {"id": "x2", "name": "CCTV1",
         "lines": [{"url": "https://b.example/1.m3u8", "alive": 1}]},
        {"id": "x3", "name": "湖南卫视",
         "lines": [{"url": "https://c.example/hn.m3u8", "alive": 1}]},
    ]}
    _seed(payload)
    st = zhibo.status()
    assert st["channels_merged_same"] == 1
    assert [r["name"] for r in zhibo.channels()] == ["CCTV-1", "湖南卫视"]
    # 合并来源 id 仍可回放取到
    assert zhibo.channel("x2")["name"] == "CCTV-1"


# ---------------- 新类别：18 / 4K / 国外 ----------------

def test_category_new_18_4k_foreign():
    cases = {
        "成人频道": "18频道",
        "18+电影": "18频道",
        "🔞深夜台": "18频道",
        "XXX频道": "18频道",
        "AV台": "18频道",
        "情色剧场": "18频道",
        "CCTV-4K": "4K频道",
        "凤凰4K": "4K频道",
        "湖南卫视UHD": "4K频道",
        "超高清频道": "4K频道",
        "2160P频道": "4K频道",
        "CNN": "国外频道",
        "BBC新闻": "国外频道",
        "FOX体育": "国外频道",
        "DW中文": "国外频道",
        "NHK": "国外频道",
        "Al Jazeera": "国外频道",
        "Bloomberg": "国外频道",
        "Discovery": "国外频道",
        "National Geographic": "国外频道",
        "国家地理": "国外频道",
        "CGTN": "央视频道",          # CGTN 仍归央视
        "CGTN国际": "央视频道",
        "凤凰卫视": "港澳台",        # 凤凰仍归港澳台
        "Now新闻台": "港澳台",       # Now 系列归港澳台
        "NOWTV": "港澳台",
        "BRAVO": "其他",             # AV 整词匹配不误伤
        "湖南卫视高清": "卫视频道",  # 单独高清不算 4K
    }
    for name, cat in cases.items():
        assert zhibo.category_of(name) == cat, name
    # 分组兜底：国外/国际/境外、18、4K
    assert zhibo.category_of("某频道", group="国际频道") == "国外频道"
    assert zhibo.category_of("某频道", group="境外台") == "国外频道"
    assert zhibo.category_of("某频道", group="成人") == "18频道"
    assert zhibo.category_of("某频道", group="4K专区") == "4K频道"
    # 判定顺序：18 > 4K > 国外 > 央视
    assert zhibo.category_of("成人4K") == "18频道"
    assert zhibo.category_of("CNN 4K") == "4K频道"
    assert zhibo.category_of("CCTV-4K") == "4K频道"


def test_canonical_4k_kept_separate():
    assert zhibo.canonical_name("CCTV-4K") == "CCTV 4K"
    assert zhibo.canonical_name("凤凰卫视4K") == "凤凰卫视 4K"
    assert zhibo.canonical_name("湖南卫视UHD") ==         zhibo.canonical_name("湖南卫视超高清")
    rows = [
        {"id": "a", "name": "CCTV-1",
         "lines": [{"url": "https://a.example/1.m3u8", "alive": 1}]},
        {"id": "b", "name": "CCTV-1 4K",
         "lines": [{"url": "https://b.example/1.m3u8", "alive": 1}]},
    ]
    merged = zhibo.merge_channels([(rows, True)])
    assert [r["name"] for r in merged] == ["CCTV-1", "CCTV-1 4K"]
    assert zhibo.category_of(merged[1]) == "4K频道"


def test_default_categories_exclude_18_include_new():
    config.save({"zhibo_categories": None,
                 "zhibo_categories_v2": False})
    picked = zhibo.enabled_categories()
    assert "18频道" not in picked
    assert "4K频道" in picked and "国外频道" in picked
    assert picked == zhibo.DEFAULT_CATEGORIES


def test_categories_migration_adds_4k_foreign_not_18():
    # 老配置已存勾选：自动补勾 4K+国外，不补 18，且只补一次。
    config.save({"zhibo_categories": ["央视频道", "卫视频道"],
                 "zhibo_categories_v2": False})
    picked = zhibo.enabled_categories()
    assert picked == ["4K频道", "国外频道", "央视频道", "卫视频道"]
    assert config.read("zhibo_categories_v2") is True
    # 迁移后用户取消勾选 4K/国外，不再被补回。
    config.save({"zhibo_categories": ["央视频道"]})
    assert zhibo.enabled_categories() == ["央视频道"]


def test_18_hidden_by_default_manual_check_shows():
    """成人默认隐藏：无成人分组的成人台勾空分组也不放行；
    实际测试分组勾选后才显示，固定类不作分组表面。"""
    payload = {"channels": [
        {"id": "c1", "name": "CCTV-1", "section": "央视",
         "lines": [{"url": "https://a.example/1.m3u8", "alive": 1}]},
        {"id": "x1", "name": "成人频道",
         "lines": [{"url": "https://a.example/x.m3u8", "alive": 1}]},
        {"id": "x2", "name": "深夜台", "section": "测试频道",
         "lines": [{"url": "https://a.example/x2.m3u8", "alive": 1}]},
        {"id": "k1", "name": "CCTV-4K", "section": "4K专区",
         "lines": [{"url": "https://a.example/k.m3u8", "alive": 1}]},
        {"id": "f1", "name": "CNN", "section": "国际",
         "lines": [{"url": "https://a.example/f.m3u8", "alive": 1}]},
    ]}
    _seed(payload)  # helper 勾普通实际分组，不勾测试分组
    names = [r["name"] for r in zhibo.channels()]
    assert "成人" not in names and "深夜台" not in names
    assert "CCTV 4K" in names and "CNN" in names
    assert zhibo.channel("x1") is not None  # 收藏回放不受影响
    st = zhibo.status()
    cats = {c["name"]: c for c in st["categories"]}
    # 只出实际分组：央视/空分组/测试频道/4K专区/国际，无 18频道/央视频道等固定类。
    assert set(cats) == {"央视", "", "测试频道", "4K专区", "国际"}, cats
    assert cats[""]["label"] == "订阅未分组"
    assert cats["测试频道"]["enabled"] is False
    assert cats["测试频道"]["channels"] == 1
    assert st["categories"][0]["name"] == "央视"  # 央视排最上
    assert zhibo.category_label("") == "订阅未分组"
    assert zhibo.category_label("央视") == "央视"
    # 管理台勾选集提交（selected_categories），不发旧 hidden。
    from pathlib import Path
    _html = (Path(__file__).resolve().parent.parent
             / "proxy" / "assets" / "admin.html").read_text(encoding="utf-8")
    assert "body.selected_categories=" in _html
    assert "ZB_CAT_LABELS" not in _html
    # 勾选测试分组后深夜台显示；无成人分组的成人台仍隐藏。
    config.save({"zhibo_selected_categories":
                 list(config.read("zhibo_selected_categories"))
                 + ["测试频道"]})
    names = [r["name"] for r in zhibo.channels()]
    assert "深夜台" in names and "成人" not in names


# ---------------- 全局 UA / 自动代理 / Referer ----------------

def test_ua_presets_and_priority():
    st = zhibo.status()
    names = [p["name"] for p in st["ua_presets"]]
    assert names == ["Chrome", "okhttp", "ExoPlayer",
                     "AppleCoreMedia", "电视盒子Android TV", "VLC",
                     "默认Mozilla/5.0"]
    assert st["ua"] == "" and st["ua_auto_proxy"] is True
    # 优先级：线路 > 全局 > 默认
    config.save({"zhibo_ua": "GlobalUA/1.0"})
    assert zhibo.effective_ua("LineUA/2.0") == "LineUA/2.0"
    assert zhibo.effective_ua("") == "GlobalUA/1.0"
    config.save({"zhibo_ua": ""})
    assert zhibo.effective_ua("") == "Mozilla/5.0"
    # titles headers：线路 UA 保留，无线路 UA 的注入全局。
    config.save({"zhibo_ua": "GlobalUA/1.0"})
    _seed()
    eps = providers.zhibo_titles()[0].sources["直播线路"]
    assert eps[0].headers == {"User-Agent": "GlobalUA/1.0"}
    assert eps[2].headers == {"User-Agent": "TestUA/1.0"}


def test_direct_auto_proxy_for_ua_lines():
    config.save({"zhibo_direct": True, "zhibo_ua": "",
                 "zhibo_ua_auto_proxy": True})
    plain = {"zhibo": True, "url": "https://b.example/x.m3u8",
             "headers": {}}
    with_ua = {"zhibo": True, "url": "https://b.example/x.m3u8",
               "headers": {"User-Agent": "LineUA/2.0"}}
    with_ref = {"zhibo": True, "url": "https://b.example/x.m3u8",
                "headers": {"Referer": "https://ref.example/"}}
    assert zhibo.direct_play_url(plain) == plain["url"]   # 仍直连
    assert zhibo.direct_play_url(with_ua) == ""           # 自动代理
    assert zhibo.direct_play_url(with_ref) == ""
    # 设了全局 UA：无线路 UA 的频道也自动走代理。
    config.save({"zhibo_ua": "GlobalUA/1.0"})
    assert zhibo.direct_play_url(plain) == ""
    # 关掉开关：UA 仅代理模式生效，直连照旧直出。
    config.save({"zhibo_ua_auto_proxy": False})
    assert zhibo.direct_play_url(with_ua) == with_ua["url"]
    assert zhibo.direct_play_url(plain) == plain["url"]
    # 代理注入补全局 UA，线路 UA 不覆盖，不改原 target。
    config.save({"zhibo_ua": "GlobalUA/1.0"})
    injected = zhibo.inject_global_ua(dict(plain, headers={}))
    assert injected["headers"] == {"User-Agent": "GlobalUA/1.0"}
    assert zhibo.inject_global_ua(with_ua)["headers"] == \
        {"User-Agent": "LineUA/2.0"}


def test_extvlcopt_referrer_parsed_and_injected():
    text = ("#EXTM3U\n"
            "#EXTINF:-1 group-title=\"央视\",CCTV-1\n"
            "#EXTVLCOPT:http-user-agent=UA1\n"
            "#EXTVLCOPT:http-referrer=https://ref.example/\n"
            "https://a.example/1.m3u8\n"
            "#EXTINF:-1 group-title=\"央视\",CCTV-2\n"
            "https://a.example/2.m3u8|User-Agent=UA2"
            "&Referer=https://ref2.example/\n")
    rows, fmt, _, _ = zhibo.parse_custom_payload(text)
    assert fmt == "m3u"
    by_name = {r["name"]: r for r in rows}
    line = by_name["CCTV-1"]["lines"][0]
    assert line["ua"] == "UA1"
    assert line["referer"] == "https://ref.example/"
    assert zhibo.line_headers(line) == {
        "User-Agent": "UA1", "Referer": "https://ref.example/"}
    line2 = by_name["CCTV-2"]["lines"][0]
    assert line2["ua"] == "UA2"
    assert line2["referer"] == "https://ref2.example/"


def test_ua_config_endpoint():
    import asyncio
    from admin_api import ext_zhibo_config

    class _Req:
        async def json(self):
            return {"ua": "  okhttp/4.12.0\r\n",
                    "ua_auto_proxy": False, "auto_refresh": False}

    r = asyncio.run(ext_zhibo_config(_Req()))
    assert r["code"] == 0
    assert config.read("zhibo_ua") == "okhttp/4.12.0"
    assert r["data"]["ua"] == "okhttp/4.12.0"
    assert r["data"]["ua_auto_proxy"] is False
    assert r["data"]["auto_refresh"] is False
    assert r["data"]["refresh_hours"] == 10


def test_play_link_ua_line_auto_proxy_in_direct_mode():
    """直连模式下带 UA 的线路走代理 preset，无 UA 线路仍直出。"""
    from fastapi.testclient import TestClient
    import app as appmod
    config.save({"zhibo_direct": True, "zhibo_ua": "",
                 "zhibo_ua_auto_proxy": True})
    _seed()
    lib = appmod.standalone_lib_guid("zhibo")
    with TestClient(appmod.app, raise_server_exceptions=False) as cli:
        rows = cli.post("/v/api/v1/item/list",
                        json={"ancestor_guid": lib}).json()["data"]["list"]
        og = rows[0]["guid"]
        seasons = cli.get(f"/v/api/v1/season/list/{og}").json()["data"]
        eps = cli.get(
            f"/v/api/v1/episode/list/{seasons[0]['guid']}").json()["data"]

        def play_link(ep):
            info = cli.post("/v/api/v1/play/info",
                            json={"item_guid": ep["guid"]}).json()["data"]
            r = cli.post("/v/api/v1/play/play",
                         json={"media_guid": info["media_guid"],
                               "video_guid": ""})
            return r.json()["data"]["play_link"]

        assert play_link(eps[1]) == "https://b.example/cctv1.m3u8"
        # eps[2] 线路带 UA：自动走代理，不直出原始地址。
        link = play_link(eps[2])
        assert link.startswith("/v/media/online/")
        assert "a.example" not in link


# ---------------- 自动刷新 ----------------

def test_auto_refresh_status_and_reentrancy():
    config.save({"zhibo_auto_refresh": True})
    st = _seed()
    assert st["auto_refresh"] is True
    assert st["refresh_hours"] == 10
    assert st["last_refresh_at"] > 0
    assert st["last_fetch_at"] == st["last_refresh_at"]
    # 防重入：刷新进行中时再次刷新直接返回状态、不重复拉取。
    assert zhibo._REFRESH_LOCK.acquire(blocking=False)
    try:
        def boom(url):
            raise AssertionError("重入不应拉取")
        out = zhibo.refresh_subscriptions(boom)
        assert out[0]["channels"] == 3
    finally:
        zhibo._REFRESH_LOCK.release()
    # 刷新失败保留旧数据（自动刷新同口径）。
    st = zhibo.fetch_and_cache(lambda url: (_ for _ in ()).throw(
        OSError("network down")))
    assert st["last_ok"] is False
    assert st["channels_total"] == 3
    assert st["last_refresh_at"] > 0


# ---------------- guoapp zhibo 托管订阅（直播库+节目单） ----------------

def _managed_fetcher(channels_url="https://raw.example/channels.json",
                     epg_url="https://raw.example/epg.json"):
    def fetch(url):
        if url == channels_url:
            return {"generated": "2026-12-16T00:00:00Z",
                    "channels": CHANNELS["channels"]}
        if url == epg_url:
            return {"generated": "2026-12-16T00:00:00Z",
                    "channels": EPG}
        raise OSError("404 " + url)
    return fetch


def _upsert_managed(enabled=True):
    return zhibo.upsert_managed_subscription(
        sub_id="guoapp_zhibo", name="直播频道（guoapp zhibo）",
        url="https://raw.example/channels.json",
        mirror_urls=["https://cdn.example/channels.json"],
        epg_urls=["https://raw.example/epg.json",
                  "https://cdn.example/epg.json"],
        origin="guoapp", module_id="zhibo",
        enabled_flag=enabled, refresh_minutes=15)


def test_managed_subscription_channels_and_epg():
    assert _upsert_managed() is True
    assert _upsert_managed() is False  # 无变化不反复落盘
    zhibo.refresh_subscriptions(_managed_fetcher(),
                                only_id="guoapp_zhibo")
    # 新分组默认未勾选：勾选实际分组后才进直播库。
    assert zhibo.channels() == []
    _tick_all_groups()
    names = [c["name"] for c in zhibo.channels()]
    assert "CCTV-1" in names
    cur, nxt = zhibo.epg_now_next("live_cctv1", NOW_MS)
    assert cur["title"] == "正在播节目"
    assert nxt["title"] == "下一个节目"
    assert "正在播：正在播节目" in zhibo.overview_of(
        zhibo.channel("live_cctv1"), NOW_MS)
    st = zhibo.status()
    sub = st["subscriptions"][0]
    assert sub["managed"] is True and sub["module_id"] == "zhibo"
    assert sub["epg_channels"] == 1 and sub["refresh_minutes"] == 15
    assert st["epg_channels"] == 1
    # 托管订阅不能在直播卡里单独启停/删除（随模块走）。
    with pytest.raises(ValueError, match="guoapp"):
        zhibo.set_subscription_enabled("guoapp_zhibo", False)
    with pytest.raises(ValueError, match="guoapp"):
        zhibo.remove_subscription("guoapp_zhibo")
    # 停用同步：托管订阅停用后频道/EPG 不进直播库。
    _upsert_managed(enabled=False)
    assert zhibo.channels() == []
    assert zhibo.epg_now_next("live_cctv1", NOW_MS) == (None, None)
    # 删除同步：配置与落盘数据一并移除。
    assert zhibo.remove_managed_subscription("guoapp_zhibo") is True
    assert zhibo.subscriptions() == []
    assert zhibo.remove_managed_subscription("guoapp_zhibo") is False


def test_managed_subscription_mirror_and_expired_epg_skip():
    _upsert_managed()
    expired = {"generated": "2020-01-01T00:00:00Z",
               "channels": {"live_cctv1": [[NOW_MS - 86400000, 60, "旧节目"]]}}

    def fetch(url):
        if url == "https://raw.example/channels.json":
            raise OSError("raw down")
        if url == "https://cdn.example/channels.json":
            return {"channels": CHANNELS["channels"]}
        if url == "https://raw.example/epg.json":
            return expired  # 过期整份跳过，换镜像
        if url == "https://cdn.example/epg.json":
            return {"channels": EPG}
        raise OSError("404 " + url)

    zhibo.refresh_subscriptions(fetch, only_id="guoapp_zhibo")
    assert zhibo.channel("live_cctv1") is not None
    cur, _nxt = zhibo.epg_now_next("live_cctv1", NOW_MS)
    assert cur["title"] == "正在播节目"
    # 全部镜像节目单都过期：保留旧节目单，频道仍更新。
    zhibo.refresh_subscriptions(
        lambda url: ({"channels": CHANNELS["channels"]}
                     if url.endswith("channels.json") else expired),
        only_id="guoapp_zhibo")
    cur, _nxt = zhibo.epg_now_next("live_cctv1", NOW_MS)
    assert cur["title"] == "正在播节目"
    sub = zhibo.subscription_status()[0]
    assert sub["last_ok"] is True
    assert "节目单" in sub["last_error"]


def test_managed_subscription_due_15min_vs_normal_10h():
    _upsert_managed()
    zhibo.refresh_subscriptions(_managed_fetcher(),
                                only_id="guoapp_zhibo")
    fetched = zhibo.subscription_status()[0]["fetched_at"]
    assert zhibo.subscriptions_due(now=fetched + 14 * 60) is False
    assert zhibo.subscriptions_due(now=fetched + 15 * 60) is True
    # due_only 只刷到期订阅：未到期不拉取。
    calls = []
    zhibo.refresh_subscriptions(
        lambda url: calls.append(url), due_only=True)
    # fetched_at 是真实当前时间，14 分钟后未到期时上面已断言；
    # 这里直接验证 due_only 在刚刷完时不重复拉。
    assert calls == []


# ---------------- P0 缓存：版本同源失效/不重算/退避 ----------------

def _p0_config():
    config.save({"zhibo_enabled": True, "zhibo_hide_dead": True,
                 "zhibo_direct": True, "zhibo_ua": "",
                 "zhibo_ua_auto_proxy": True,
                 "zhibo_categories": list(zhibo.DEFAULT_CATEGORIES),
                 "zhibo_categories_v2": True})


def _p0_payload(epg_title="节目一", extra=False):
    channels = [
        {"id": "live_cctv1", "name": "CCTV-1", "section": "央卫视",
         "logo": "", "lines": [{"url": "https://a.example/cctv1.m3u8",
                                "alive": 1, "kbs": 100}]},
        {"id": "live_hunan", "name": "湖南卫视", "section": "央卫视",
         "logo": "", "lines": [{"url": "https://a.example/hunan.m3u8",
                                "alive": 0, "kbs": 100}]},
        {"id": "live_adult", "name": "成人台", "section": "测试频道",
         "logo": "", "lines": [{"url": "https://a.example/adult.m3u8",
                                "alive": 1, "kbs": 100}]},
    ]
    if extra:
        channels.append(
            {"id": "live_guangdong", "name": "广东卫视", "section": "央卫视",
             "logo": "", "lines": [{"url": "https://a.example/gd.m3u8",
                                    "alive": 1, "kbs": 100}]})
    return {"generated": "2026-12-17T00:00:00Z", "channels": channels,
            "epg": {"live_cctv1": [[NOW_MS - 30 * 60000, 60, epg_title],
                                   [NOW_MS + 30 * 60000, 60, "下一个"]]}}


def test_pool_channels_total_status_share_version_cache(monkeypatch):
    """修 bug「直播每次请求全量重算」：同版本只 merge 一次，
    channels/total/status/channel 同源命中；配置变化只重过滤不重 merge；
    返回 dict 隔离拷贝，污染不回写缓存。"""
    _p0_config()
    _seed(_p0_payload())
    zhibo._reset_for_test()          # 模拟重启：落盘载入后首建池
    calls = []
    orig_merge = zhibo.merge_channels
    monkeypatch.setattr(
        zhibo, "merge_channels",
        lambda groups: calls.append(1) or orig_merge(groups))
    rows = zhibo.channels()
    assert [r["name"] for r in rows] == ["CCTV-1"]   # 死台+测试频道隐藏
    assert len(calls) == 1
    rows[0]["name"] = "污染"
    rows[0]["lines"][0]["url"] = "污染"
    rows[0]["lines"].append({"url": "污染"})
    rows[0]["_ids"].append("污染")
    again = zhibo.channels()
    assert again[0]["name"] == "CCTV-1"
    assert again[0]["lines"][0]["url"] == "https://a.example/cctv1.m3u8"
    assert len(again[0]["lines"]) == 1 and "污染" not in again[0]["_ids"]
    assert zhibo.total() == 1
    st = zhibo.status()
    assert st["channels_total"] == 3 and st["channels_visible"] == 1
    assert st["channels_dead"] == 1
    assert zhibo.channel("live_cctv1")["name"] == "CCTV-1"
    assert len(calls) == 1           # 第二次起不重算 merge
    # 配置失效面：hide_dead/categories/enabled 只重过滤，池不重 merge。
    config.save({"zhibo_hide_dead": False})
    assert zhibo.total() == 2
    config.save({"zhibo_selected_categories":
                 list(config.read("zhibo_selected_categories"))
                 + ["测试频道"]})
    assert zhibo.total() == 3
    config.save({"zhibo_enabled": False})
    assert zhibo.channels() == [] and zhibo.total() == 0
    config.save({"zhibo_enabled": True})
    assert zhibo.total() == 3
    assert len(calls) == 1


def test_subscription_data_and_epg_change_invalidate_cache(monkeypatch):
    """订阅数据/EPG 变更 bump 版本：池与 titles overview 一并换新；
    订阅停用后频道与 EPG 同步消失，启用恢复。"""
    _p0_config()
    _seed(_p0_payload("节目一"))
    assert "节目一" in providers.zhibo_titles()[0].overview
    calls = []
    orig_merge = zhibo.merge_channels
    monkeypatch.setattr(
        zhibo, "merge_channels",
        lambda groups: calls.append(1) or orig_merge(groups))
    assert [r["name"] for r in zhibo.channels()] == ["CCTV-1"]
    assert calls == []
    zhibo.refresh_subscriptions(
        lambda url: _p0_payload("节目二", extra=True))
    calls.clear()                    # 解析期 merge 不计，只看建池
    names = [r["name"] for r in zhibo.channels()]
    assert names == ["CCTV-1", "广东卫视"]
    assert len(calls) == 1
    assert [r["name"] for r in zhibo.channels()] == names
    assert len(calls) == 1
    assert "节目二" in providers.zhibo_titles()[0].overview
    sid = zhibo.subscriptions()[0]["id"]
    zhibo.set_subscription_enabled(sid, False)
    assert zhibo.channels() == []
    assert zhibo.epg_now_next("live_cctv1", NOW_MS) == (None, None)
    zhibo.set_subscription_enabled(sid, True)
    assert "CCTV-1" in [r["name"] for r in zhibo.channels()]
    cur, _nxt = zhibo.epg_now_next("live_cctv1", NOW_MS)
    assert cur["title"] == "节目二"


def test_titles_briefs_cache_no_rebuild_and_config_invalidation(monkeypatch):
    """briefs 缓存：第二次不建 Episode、不 remember_titles 深比较；
    全局 UA/direct/ua_auto_proxy/categories/hide_dead/enabled
    任一变化都失效重建；返回 titles/briefs 隔离拷贝。"""
    _p0_config()
    _seed(_p0_payload())
    monkeypatch.setattr(zhibo.time, "time", lambda: NOW_MS / 1000)
    import app as appmod
    ep_calls = []
    orig_episode = providers.Episode

    class CountingEpisode(orig_episode):
        def __init__(self, *args, **kwargs):
            ep_calls.append(1)
            super().__init__(*args, **kwargs)

    monkeypatch.setattr(providers, "Episode", CountingEpisode)
    titles = providers.zhibo_titles()
    assert ep_calls
    ep_calls.clear()
    titles[0].title = "污染"
    titles[0].sources["直播线路"][0].url = "污染"
    titles[0].sources["直播线路"][0].headers["User-Agent"] = "污染"
    titles[0].locator["origins"].append("污染")
    titles2 = providers.zhibo_titles()
    assert ep_calls == []            # 第二次不重建 Episode
    assert titles2[0].title == "CCTV-1"
    assert titles2[0].sources["直播线路"][0].url == \
        "https://a.example/cctv1.m3u8"
    assert titles2[0].sources["直播线路"][0].headers == {}
    assert "污染" not in titles2[0].locator["origins"]

    remember_calls = []
    orig_remember = appmod.store.remember_titles

    def counting_remember(titles_arg):
        remember_calls.append(1)
        return orig_remember(titles_arg)

    monkeypatch.setattr(appmod.store, "remember_titles", counting_remember)
    briefs = appmod._zhibo_briefs()
    assert remember_calls == [1] and ep_calls == []
    briefs[0]["title"] = "污染"
    briefs[0]["lines"]["直播线路"][0]["url"] = "污染"
    briefs[0]["locator"]["origins"].append("污染")
    briefs2 = appmod._zhibo_briefs()
    assert remember_calls == [1]     # 第二次不 remember 深比较
    assert briefs2[0]["title"] == "CCTV-1"
    assert briefs2[0]["lines"]["直播线路"][0]["url"] == \
        "https://a.example/cctv1.m3u8"
    assert "污染" not in briefs2[0]["locator"]["origins"]

    config.save({"zhibo_ua": "GlobalUA/9"})
    titles3 = providers.zhibo_titles()
    assert ep_calls                  # 全局 UA 变化重建 titles
    assert titles3[0].sources["直播线路"][0].headers == \
        {"User-Agent": "GlobalUA/9"}
    ep_calls.clear()
    briefs3 = appmod._zhibo_briefs()
    assert len(remember_calls) == 2
    assert briefs3[0]["lines"]["直播线路"][0]["headers"] == \
        {"User-Agent": "GlobalUA/9"}
    config.save({"zhibo_direct": False})
    appmod._zhibo_briefs()
    assert len(remember_calls) == 3  # direct 变化失效
    config.save({"zhibo_ua_auto_proxy": False})
    appmod._zhibo_briefs()
    assert len(remember_calls) == 4  # ua_auto_proxy 变化失效
    config.save({"zhibo_selected_categories":
                 list(config.read("zhibo_selected_categories"))
                 + ["测试频道"]})
    assert len(appmod._zhibo_briefs()) == 2   # 勾测试分组放出成人台
    assert len(remember_calls) == 5
    config.save({"zhibo_hide_dead": False})
    assert len(appmod._zhibo_briefs()) == 3   # 死台放出
    assert len(remember_calls) == 6
    config.save({"zhibo_enabled": False})
    assert providers.zhibo_titles() == []
    assert appmod._zhibo_briefs() == []


def test_titles_cache_key_overview_minute_dimension(monkeypatch):
    """overview 分钟维度：同分钟命中，跨分钟重建换节目。"""
    _p0_config()
    now_ms = int(time.time() * 1000)
    payload = _p0_payload()
    payload["epg"] = {"live_cctv1": [
        [now_ms - 59 * 60000, 60, "当前节目"],
        [now_ms + 60000, 60, "下一个节目"]]}
    _seed(payload)
    assert zhibo.titles_cache_key(now=60000.0) == \
        zhibo.titles_cache_key(now=60059.0)
    assert zhibo.titles_cache_key(now=60000.0) != \
        zhibo.titles_cache_key(now=60060.0)
    monkeypatch.setattr(zhibo.time, "time", lambda: now_ms / 1000)
    assert "当前节目" in providers.zhibo_titles()[0].overview
    monkeypatch.setattr(zhibo.time, "time", lambda: now_ms / 1000 + 61)
    assert "下一个节目" in providers.zhibo_titles()[0].overview


def test_refresh_failure_with_old_data_backs_off():
    """退避洞：有旧数据刷新失败后按 attempted 退避一个间隔，
    不因 fetched_at 旧而每请求重试；失败不 bump 数据版本。"""
    _p0_config()
    _seed(_p0_payload())
    sid = zhibo.subscriptions()[0]["id"]
    rec = zhibo._cache["subs"][sid]
    rec["fetched_at"] = time.time() - 11 * 3600
    assert zhibo.subscriptions_due() is True
    version = zhibo.data_version()

    def boom(url):
        raise OSError("network down")

    zhibo.refresh_subscriptions(boom)
    assert [r["name"] for r in zhibo.channels()] == ["CCTV-1"]  # 旧数据保留
    assert zhibo.data_version() == version   # 失败不失效缓存
    attempted = zhibo._cache["subs"][sid]["last_attempt_at"]
    assert zhibo.subscriptions_due(now=attempted + 3600) is False
    assert zhibo.subscriptions_due(now=attempted + 10 * 3600 - 1) is False
    assert zhibo.subscriptions_due(now=attempted + 10 * 3600) is True
    calls = []
    zhibo.refresh_subscriptions(
        lambda url: calls.append(url), due_only=True)
    assert calls == []               # 退避期内 due_only 不打源站
    # 托管订阅 15 分钟口径同理；成功过的旧数据仍按 fetched_at 到期。
    sub = {"refresh_minutes": 15}
    failed = {"channels": [{}], "fetched_at": 0, "last_ok": False,
              "last_attempt_at": 1000.0}
    assert zhibo._sub_due(sub, failed, 1000 + 14 * 60) is False
    assert zhibo._sub_due(sub, failed, 1000 + 15 * 60) is True
    ok_old = {"channels": [{}], "fetched_at": 0, "last_ok": True,
              "last_attempt_at": 1000.0}
    assert zhibo._sub_due(sub, ok_old, 1000.0) is True


def test_canonical_name_bounded_memo():
    zhibo._canonical_name_cached.cache_clear()
    assert zhibo.canonical_name("中央1台") == "CCTV-1"
    hits = zhibo._canonical_name_cached.cache_info().hits
    assert zhibo.canonical_name("中央1台") == "CCTV-1"
    assert zhibo._canonical_name_cached.cache_info().hits == hits + 1
    for i in range(9000):
        zhibo.canonical_name(f"测试台{i}")
    info = zhibo._canonical_name_cached.cache_info()
    assert info.maxsize == 8192 and info.currsize <= 8192
