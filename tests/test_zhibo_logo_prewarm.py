"""台标优化 6-7（池田拍板 8 不做：不拼第三方图床兜底）。

6 修 bug「台标解析丢非标准写法」：单引号、logo/icon 别名、
  // 补 https、大写 scheme 归一。
7 修 bug「台标整墙取图占位」：订阅刷新后有界预热首屏台标入
  海报缓存，限量单飞；冷启动首屏命中、占位计数不升。
"""
import asyncio
import copy
import threading

import pytest

import poster_proxy
import zhibo
from config import config

JPEG = b"\xff\xd8\xff\xe0" + b"\x00" * 200
_PLACEHOLDER_KEYS = ("queue", "circuit", "fetch_fail", "neg_hit",
                     "neg_put", "neg_cached")
_ZHIBO_CFG_KEYS = ("zhibo_enabled", "zhibo_hide_dead",
                   "zhibo_direct", "zhibo_subscriptions",
                   "zhibo_categories", "zhibo_categories_v2",
                   "zhibo_hidden_categories",
                   "zhibo_selected_categories",
                   "zhibo_groups_v3_migrated",
                   "zhibo_ua", "zhibo_ua_auto_proxy",
                   "zhibo_auto_refresh")


@pytest.fixture(autouse=True)
def _fresh(tmp_path, monkeypatch):
    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path))
    zhibo._reset_for_test()
    snap = {k: copy.deepcopy(config.read(k)) for k in _ZHIBO_CFG_KEYS}
    poster_proxy.reset_ok_cache()
    poster_proxy.reset_poster_counters()
    monkeypatch.setattr(poster_proxy, "_POSTER_DISK_DIR",
                        tmp_path / "poster_disk")
    yield
    assert poster_proxy.wait_logo_prewarm(10)
    zhibo._reset_for_test()
    config.save(snap)
    poster_proxy.reset_ok_cache()
    poster_proxy.reset_poster_counters()


def _placeholder_counts():
    counters = poster_proxy.poster_counters()
    return {k: counters[k] for k in _PLACEHOLDER_KEYS}


# ---------------- 6：台标解析非标准写法 ----------------

def test_normalize_logo_url_forms():
    n = zhibo.normalize_logo_url
    assert n("//cdn.example/a.png") == "https://cdn.example/a.png"
    assert n("HTTPS://cdn.example/a.png") == "https://cdn.example/a.png"
    assert n("Http://cdn.example/a.png") == "http://cdn.example/a.png"
    assert n("  'https://cdn.example/a.png' ") == \
        "https://cdn.example/a.png"
    assert n('"//cdn.example/a.png"') == "https://cdn.example/a.png"
    assert n("") == "" and n(None) == ""
    # 非 http 形态原样保留，不臆造/不拼第三方图床
    assert n("logos/a.png") == "logos/a.png"


def test_parse_m3u_single_quote_and_aliases():
    text = """#EXTM3U
#EXTINF:-1 tvg-logo='//cdn.example/cctv1.png' group-title='央视',CCTV-1
https://a.example/1.m3u8
#EXTINF:-1 icon="HTTPS://cdn.example/hunan.png" group-title="卫视",湖南卫视
https://a.example/2.m3u8
#EXTINF:-1 logo='https://cdn.example/x,y.png',体育台
https://a.example/3.m3u8
#EXTINF:-1 tvg-logo="" icon='https://cdn.example/fallback.png',少儿台
https://a.example/4.m3u8
"""
    rows = {r["name"]: r for r in zhibo.parse_m3u(text)}
    assert rows["CCTV-1"]["logo"] == "https://cdn.example/cctv1.png"
    assert rows["CCTV-1"]["group"] == "央视"  # 单引号分组同样不丢
    assert rows["湖南卫视"]["logo"] == "https://cdn.example/hunan.png"
    # 单引号内逗号不误作频道名分隔
    assert rows["体育台"]["logo"] == "https://cdn.example/x,y.png"
    # tvg-logo 为空时 icon 别名兜底
    assert rows["少儿台"]["logo"] == "https://cdn.example/fallback.png"


def test_parse_json_logo_aliases_case_and_quotes():
    payload = {"channels": [
        {"id": "a", "name": "甲台", "icon": "//i.example/a.png",
         "lines": [{"url": "https://a.example/1.m3u8"}]},
        {"id": "b", "name": "乙台", "LOGO": "'HTTP://i.example/b.png'",
         "lines": [{"url": "https://a.example/2.m3u8"}]},
        {"id": "c", "name": "丙台", "logo": "",
         "tvg-logo": "https://i.example/c.png",
         "icon": "https://i.example/c-icon.png",
         "lines": [{"url": "https://a.example/3.m3u8"}]},
    ]}
    rows, fmt, _, _ = zhibo.parse_custom_payload(payload)
    assert fmt == "json"
    by_name = {r["name"]: r["logo"] for r in rows}
    assert by_name == {"甲台": "https://i.example/a.png",
                       "乙台": "http://i.example/b.png",
                       # tvg-logo 优先于 icon，空 logo 不挡别名
                       "丙台": "https://i.example/c.png"}


def test_merge_pool_renormalizes_stored_logo():
    # 存量落盘的非标准台标经合并池 _norm_channel 重归一同样受益
    rows = zhibo.merge_channels([([
        {"id": "a", "name": "甲台", "icon": "//i.example/a.png",
         "lines": [{"url": "https://a.example/1.m3u8"}]},
    ], True)])
    assert rows[0]["logo"] == "https://i.example/a.png"


# ---------------- 7：刷新后有界预热首屏台标 ----------------

def test_prewarm_fills_cache_without_placeholder_counts():
    calls = []

    def fetcher(url, headers):
        calls.append(url)
        return JPEG, "image/jpeg"

    urls = [f"https://logo.example/{i}.png" for i in range(5)]
    urls += [urls[0], "//logo.example/9.png", "relative.png", ""]
    before = _placeholder_counts()
    stats = poster_proxy.prewarm_posters(urls, fetcher=fetcher)
    assert stats == {"requested": 6, "fetched": 6, "cached": 0,
                     "failed": 0, "skipped": 0}
    assert len(calls) == 6  # 去重 + 非 http 跳过
    assert poster_proxy._poster_ok_peek("https://logo.example/9.png")
    # 落盘（重启后 serve 磁盘命中，不冷抓）
    assert poster_proxy._poster_disk_read(
        "https://logo.example/0.png") == (JPEG, "image/jpeg")
    assert _placeholder_counts() == before
    # 第二轮全命中，不再抓图
    stats = poster_proxy.prewarm_posters(urls, fetcher=fetcher)
    assert stats["cached"] == 6 and stats["fetched"] == 0
    assert len(calls) == 6
    assert _placeholder_counts() == before


def test_prewarm_limit_and_failure_no_neg_cache():
    calls = []

    def fetcher(url, headers):
        calls.append(url)
        return None

    urls = [f"https://bad{i}.example/x.png" for i in range(10)]
    before = _placeholder_counts()
    stats = poster_proxy.prewarm_posters(urls, limit=3, fetcher=fetcher)
    assert stats["requested"] == 3 and stats["failed"] == 3
    assert len(calls) == 3  # 限量
    # 失败不入负缓存、不动占位计数，serve 仍可重试
    assert poster_proxy._POSTER_NEG_CACHE == {}
    assert _placeholder_counts() == before


def test_prewarm_bad_host_bounded_and_neg_skipped():
    calls = []

    def fetcher(url, headers):
        calls.append(url)
        raise OSError("boom")

    urls = [f"https://dead.example/{i}.png" for i in range(8)]
    stats = poster_proxy.prewarm_posters(urls, fetcher=fetcher)
    # 单 host 连败达限后跳过其余（在飞的至多多抓一轮并发）
    assert stats["failed"] == len(calls) <= \
        poster_proxy._LOGO_PREWARM_HOST_FAIL_LIMIT + \
        poster_proxy._LOGO_PREWARM_HOST_LIMIT
    assert stats["skipped"] == 8 - stats["failed"] > 0
    # 已知坏图（负缓存中）预热跳过，不重复打图床
    poster_proxy._poster_neg_put("https://dead.example/0.png")
    calls.clear()
    stats = poster_proxy.prewarm_posters(
        ["https://dead.example/0.png"], fetcher=fetcher)
    assert stats["skipped"] == 1 and calls == []


def test_schedule_prewarm_single_flight_merges_pending():
    started = threading.Event()
    release = threading.Event()
    calls = []
    lock = threading.Lock()

    def fetcher(url, headers):
        with lock:
            calls.append(url)
        started.set()
        assert release.wait(10)
        return JPEG, "image/jpeg"

    first = [f"https://logo.example/{i}.png" for i in range(3)]
    assert poster_proxy.schedule_logo_prewarm(first, fetcher=fetcher)
    assert started.wait(10)
    # 运行中再调度：不新起线程，合并待预热（新首屏优先）
    assert not poster_proxy.schedule_logo_prewarm(
        ["https://logo.example/3.png", first[0]], fetcher=fetcher)
    release.set()
    assert poster_proxy.wait_logo_prewarm(10)
    assert sorted(calls) == sorted(first + ["https://logo.example/3.png"])


def test_refresh_schedules_prewarm_only_for_real_fetch(monkeypatch):
    scheduled = []
    monkeypatch.setattr(poster_proxy, "schedule_logo_prewarm",
                        lambda urls: scheduled.append(list(urls)))
    text = """#EXTM3U
#EXTINF:-1 tvg-logo='//cdn.example/cctv1.png' group-title='央视',CCTV-1
https://a.example/1.m3u8
#EXTINF:-1 icon="https://cdn.example/hunan.png",湖南卫视
https://a.example/2.m3u8
"""
    # 注入 fetcher（单测/假响应）不触发预热，避免真打图床
    zhibo.add_subscription("https://seed.example/live.m3u",
                           lambda url: text)
    assert scheduled == []
    # 新分组默认未勾选：勾选央视与空分组后刷新才预热首屏台标。
    config.save({"zhibo_selected_categories": ["央视", ""],
                 "zhibo_groups_v3_migrated": True})
    # 真实刷新路径（fetcher=None）刷新后调度首屏台标预热
    monkeypatch.setattr(zhibo, "_fetch_text",
                        lambda url, fetcher=None: text)
    zhibo.refresh_subscriptions()
    assert scheduled == [["https://cdn.example/cctv1.png",
                          "https://cdn.example/hunan.png"]]


def test_prewarm_fetch_adaptive_client_without_stream():
    # netutil 自适应同步客户端（auto 代理）只有 get、无 stream
    class _Resp:
        status_code = 200
        content = JPEG
        headers = {"content-type": "image/jpeg"}

    class _GetOnlyClient:
        def get(self, url, headers=None, timeout=None):
            return _Resp()

    assert poster_proxy._prewarm_fetch(
        _GetOnlyClient(), "https://logo.example/a.png", {}) == \
        (JPEG, "image/jpeg")


def test_prewarmed_logo_serves_without_placeholder():
    # 冷启动验收口径：预热后 serve 直接命中正缓存，占位计数不升
    import app as appmod
    import inject

    url = "https://logo.example/cctv1.png"
    stats = poster_proxy.prewarm_posters(
        [url], fetcher=lambda u, h: (JPEG, "image/jpeg"))
    assert stats["fetched"] == 1
    before = _placeholder_counts()
    tok = inject._poster(url)
    assert tok.startswith("/online/")
    resp = asyncio.run(appmod._serve_online_poster(tok, None))
    assert resp.status_code == 200
    assert resp.body == JPEG
    assert _placeholder_counts() == before
