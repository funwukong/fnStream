"""端到端全链路回归矩阵（2026-12-20 用户要求全面验收）。

源类型 × 链路：CMS/idj/drpy/guoapp × 导入/测活/独立库
卡片/列表/详情/选集/播放解析/搜索，mock 源站逐格验证；fixture
形状取真机脚本常见形：category 无 type_name、detail
code|token、多线路 flag、只写 home+search 无 category、home
list 缺 vod_id、海报协议相对地址。异常：category 超时/空页/
重复页、detail 失败、play 解析失败、源删除取消任务、冷启动、
多库并发。（Python 站源已下线，其行删除，通用浏览异常改由
drpy 行覆盖。）
"""
from __future__ import annotations

import asyncio
import base64
import sys
import time
import types
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import inject as inj
import providers
import store as storemod

DETAIL = {
    "vod_id": "123", "vod_name": "拾遗",
    "vod_pic": "//img.test/p.jpg", "type_name": "连续剧",
    "vod_play_from": "小艺$$$蓝光-1",
    "vod_play_url": "第1集$codeA|tok1#第2集$codeA|tok2"
                    "$$$第1集$codeB|tok1#第2集$codeB|tok2",
}
DRPY_SRC = {"id": "drpy-mx", "name": "JS源", "api": "drpy://mx.js",
            "drpy": True, "enabled": True, "standalone": True}
IDJ_SRC = {"id": "idj-mx", "name": "插件源", "kind": "idj",
           "enabled": True, "standalone": True}
GUO_SRC = dict(IDJ_SRC, id="idj-guo", engine="guoapp")
CMS_SRC = {"id": "cms-mx", "name": "CMS源",
           "api": "https://cms.test/api.php/provide/vod/",
           "enabled": True, "standalone": True}


def _store(monkeypatch):
    st = storemod.Store()
    monkeypatch.setattr(storemod, "store", st)
    return st


def _fake_drpy(monkeypatch, **kw):
    mod = types.ModuleType("drpy")
    for k, v in kw.items():
        setattr(mod, k, v)
    monkeypatch.setitem(sys.modules, "drpy", mod)
    return mod


# ---------- CMS ----------
def test_cms_map_detail_episodes_poster():
    v = dict(DETAIL, vod_play_url="第1集$https://cdn.test/1.m3u8"
             "#第2集$https://cdn.test/2.m3u8",
             vod_play_from="线路一")
    t = providers._map_vod(v, CMS_SRC)
    assert t is not None and len(list(t.sources.values())[0]) == 2
    brief = inj.brief_of(t)
    assert inj.is_tv(brief)
    # 协议相对海报补 https 再签 token
    tok = inj._poster("//img.test/p.jpg").split("/online/")[1][:-4]
    assert base64.urlsafe_b64decode(tok + "==").decode() == \
        "https://img.test/p.jpg"
    assert inj._poster("https://a.test/p.jpg",
                       ["//b.test/p.jpg"]).startswith("/online/")


# ---------- idj / guoapp ----------
def test_idj_guoapp_map_detail_episodes(monkeypatch):
    for src in (IDJ_SRC, GUO_SRC):
        item = providers._idj_map_item(
            src, {"id": "9", "title": "短剧一", "cover": "//i.test/c.jpg"})
        assert item is not None and item.locator["kind"] == "idj"
        detail = providers._idj_map_detail(src, {
            "id": "9", "title": "短剧一",
            "lines": [{"name": "线一", "episodes": [
                {"id": "e1", "name": "第1集"},
                {"id": "e2", "name": "第2集"}]}]}, fallback_id="9")
        assert detail is not None and detail.locator["loaded_at"] == 1
        brief = inj.brief_of(detail)
        st = _store(monkeypatch)
        st.remember_merged([brief])
        assert st.episode_count(brief["guid"]) == 2


# ---------- drpy detail + flag ----------
def test_drpy_detail_flag_and_episodes(monkeypatch):
    t = providers._drpy_map_detail(DRPY_SRC, dict(DETAIL),
                                  fallback_id="123")
    assert t is not None and t.locator["loaded_at"] == 1
    eps = [e for line in t.sources.values() for e in line]
    assert len(eps) == 4 and all(e.direct for e in eps)
    assert all(e.drpy for e in eps)
    # 真实 flag：play_from="<源id>:<线名>"
    flags = {e.play_from.split(":", 1)[1] for e in eps}
    assert flags == {"小艺", "蓝光-1"}
    brief = inj.brief_of(t)
    st = _store(monkeypatch)
    st.remember_merged([brief])
    assert st.episode_count(brief["guid"]) == 2
    assert len(st.target_lines(
        {"online_guid": brief["guid"], "index": 0})) == 2
    picked = st._ep_resolve(st.episode_guid_at(brief["guid"], 0))
    assert picked["play_from"].split(":", 1)[1] in flags


def test_drpy_placeholder_remember_keeps_detail(monkeypatch):
    t = providers._drpy_map_detail(DRPY_SRC, dict(DETAIL),
                                  fallback_id="123")
    brief = inj.brief_of(t)
    st = _store(monkeypatch)
    st.remember_merged([brief])
    ph = inj.brief_of(providers._drpy_map_item(
        DRPY_SRC, {"vod_id": "123", "vod_name": "拾遗"},
        type_name="连续剧"))
    ph["guid"] = brief["guid"]
    st.remember_merged([ph])
    assert st.episode_count(brief["guid"]) == 2
    assert st.get_title_by_guid(brief["guid"])["locator"]["loaded_at"] == 1


# ---------- drpy 独立库窗口/搜索/详情 ----------
def test_drpy_standalone_window_search_detail(monkeypatch):
    calls = []

    def home(site, timeout=None):
        return {"class": [{"type_id": "tv", "type_name": "连续剧"}],
                "list": [{"vod_id": "1", "vod_name": "剧一",
                          "vod_pic": "//i.test/1.jpg"}]}

    def category(site, tid, pg=1, extend=None):
        calls.append((tid, pg))
        rows = [{"vod_id": str(pg * 10 + i), "vod_name": f"剧{pg}-{i}"}
                for i in range(3)]
        return {"list": rows, "page": pg, "pagecount": 2}

    _fake_drpy(
        monkeypatch, home=home, home_vod=lambda site: {"list": []},
        category=category,
        detail=lambda site, vid, timeout=None: dict(DETAIL),
        search=lambda site, kw, quick=False, pg=1, timeout=None:
            [{"vod_id": "7", "vod_name": kw}])
    providers.forget_drpy_source(DRPY_SRC["id"])
    try:
        titles, total = asyncio.run(providers.drpy_standalone_window(
            DRPY_SRC, 0, 22, wait=5))
        assert len(titles) >= 4 and total >= len(titles)
        assert titles[0].locator["kind"] == "drpy"
        # category 无 type_name → 分类名兜底判 TV
        cat_title = next(t for t in titles if t.vod_id == "10")
        assert inj.is_tv(inj.brief_of(cat_title))
        assert providers.drpy_cached_count(DRPY_SRC) == len(titles)
        assert providers.drpy_cached_posters(DRPY_SRC)
        detail = asyncio.run(
            providers.drpy_detail_title(DRPY_SRC, "123"))
        assert detail is not None and len(detail.sources) == 2
        found = asyncio.run(providers.drpy_search_source(
            None, DRPY_SRC, "拾遗"))
        assert [t.title for t in found] == ["拾遗"]
        assert found[0].locator["kind"] == "drpy"
    finally:
        providers.forget_drpy_source(DRPY_SRC["id"])


def test_drpy_category_timeout_retry_not_done(monkeypatch):
    state = {"n": 0}

    def category(site, tid, pg=1, extend=None):
        state["n"] += 1
        if state["n"] == 1:
            raise TimeoutError("sidecar timeout")
        return {"list": [{"vod_id": "5", "vod_name": "重试剧"}],
                "pagecount": 1}

    _fake_drpy(monkeypatch,
               home=lambda site, timeout=None: {
                   "class": [{"type_id": "tv", "type_name": "连续剧"}]},
               home_vod=lambda site: {"list": []}, category=category)
    providers.forget_drpy_source(DRPY_SRC["id"])
    try:
        titles, _ = asyncio.run(providers.drpy_standalone_window(
            DRPY_SRC, 0, 22, wait=5))
        assert titles == []  # 异常不置 done、不 exhausted
        st = providers._drpy_browse[DRPY_SRC["id"]]
        assert not st["exhausted"] and not st["cats"][0]["done"]
        st["cats"][0]["next_try_at"] = 0  # 退避到期
        titles, _ = asyncio.run(providers.drpy_standalone_window(
            DRPY_SRC, 0, 22, wait=5))
        assert [t.vod_id for t in titles] == ["5"]
    finally:
        providers.forget_drpy_source(DRPY_SRC["id"])


# ---------- drpy 异常形状 ----------
def _seed_drpy(source, cats):
    st = {"titles": [], "seen": set(), "cats": cats,
          "built_at": time.monotonic(), "fut": None, "fill_fut": None,
          "exhausted": False, "exhausted_at": 0.0, "failed_at": 0.0,
          "home_fails": 0}
    providers._drpy_browse[source["id"]] = st
    return st


def test_drpy_no_category_and_missing_vod_id(monkeypatch):
    src = dict(DRPY_SRC, id="drpy-nocat")
    # 只写 home+search、无 category：home 首屏出条目，category 报错
    # 不永久卡死（退避重试），搜索照常
    def no_cat(site, tid, pg=1, extend=None):
        raise RuntimeError("脚本未实现 category")
    _fake_drpy(
        monkeypatch,
        home=lambda site, timeout=None: {
            "class": [{"type_id": "m", "type_name": "电影"}],
            "list": [{"vod_id": "1", "vod_name": "首屏片"},
                     {"vod_name": "缺id片", "url": "https://x.test/2"}]},
        home_vod=lambda site: {"list": []},
        category=no_cat,
        search=lambda site, kw, quick=False, pg=1, timeout=None:
            [{"vod_id": "1", "vod_name": kw}])
    providers.forget_drpy_source(src["id"])
    try:
        titles, _ = asyncio.run(providers.drpy_standalone_window(
            src, 0, 22, wait=5))
        assert [t.vod_id for t in titles] == ["1"]  # 缺 vod_id 被丢弃
        st = providers._drpy_browse[src["id"]]
        assert not st["exhausted"]
        found = asyncio.run(providers.drpy_search_source(
            None, src, "首屏片"))
        assert [t.title for t in found] == ["首屏片"]
    finally:
        providers.forget_drpy_source(src["id"])


def test_drpy_category_empty_and_dup_pages(monkeypatch):
    src = dict(DRPY_SRC, id="drpy-dup")
    pages = {1: [{"vod_id": "1", "vod_name": "片一"}],
             2: [{"vod_id": "1", "vod_name": "片一"}],
             3: []}
    _fake_drpy(
        monkeypatch,
        category=lambda site, tid, pg=1, extend=None:
            {"list": pages.get(pg, []), "pagecount": 99})
    _seed_drpy(src, [{"id": "m", "name": "电影", "page": 1,
                      "done": False}])
    try:
        titles, total = asyncio.run(providers.drpy_standalone_window(
            src, 0, 22, wait=5))
        assert [t.vod_id for t in titles] == ["1"] and total == 1
    finally:
        providers.forget_drpy_source(src["id"])


# ---------- 播放解析 flag / 失败 ----------
def test_play_resolve_flag_and_failure(monkeypatch):
    import play_proxy
    seen = {}

    class FakeCfg:
        def all_sources(self):
            return [DRPY_SRC]
    import app as appmod
    monkeypatch.setattr(appmod, "config", FakeCfg())
    _fake_drpy(monkeypatch, play=lambda site, flag, vid: (
        seen.update(drpy_flag=flag) or {"url": "https://cdn.test/b.m3u8"}))
    picked = {"url": "tok", "play_from": "drpy-mx:蓝光-1", "drpy": True}
    assert asyncio.run(play_proxy._resolve_drpy(picked)) is True
    assert seen["drpy_flag"] == "蓝光-1"
    assert picked["url"].endswith(".m3u8") and not picked["drpy"]
    # 解析失败：空结果写 error code，不假装成功
    _fake_drpy(monkeypatch, play=lambda site, flag, vid: {"url": ""})
    picked2 = {"url": "x", "play_from": "drpy-mx:小艺", "drpy": True}
    assert asyncio.run(play_proxy._resolve_drpy(picked2)) is False
    assert picked2["resolve_error_code"] == "drpy_empty_result"


# ---------- 删除取消 / 冷启动 / 多库并发 ----------
def test_forget_cancels_tasks_and_cold_restart(monkeypatch):
    src = dict(DRPY_SRC, id="drpy-cold")
    _fake_drpy(
        monkeypatch,
        home=lambda site, timeout=None: {
            "class": [{"type_id": "m", "type_name": "电影"}],
            "list": [{"vod_id": "1", "vod_name": "冷片"}]},
        home_vod=lambda site: {"list": []},
        category=lambda site, tid, pg=1, extend=None:
            {"list": [], "pagecount": 0})
    providers.forget_drpy_source(src["id"])
    titles, _ = asyncio.run(providers.drpy_standalone_window(
        src, 0, 22, wait=5))
    assert [t.vod_id for t in titles] == ["1"]
    # 删除/停用：状态清掉，冷启动重新拉 home
    assert providers.forget_drpy_source(src["id"]) == 1
    assert providers.drpy_cached_count(src) == 0
    titles, _ = asyncio.run(providers.drpy_standalone_window(
        src, 0, 22, wait=5))
    assert [t.vod_id for t in titles] == ["1"]
    providers.forget_drpy_source(src["id"])


def test_many_libs_concurrent_window(monkeypatch):
    def home(site, timeout=None):
        time.sleep(0.05)
        return {"class": [{"type_id": "m", "type_name": "电影"}],
                "list": [{"vod_id": "1", "vod_name": "并发片"}]}
    _fake_drpy(
        monkeypatch, home=home,
        home_vod=lambda site: {"list": []},
        category=lambda site, tid, pg=1, extend=None:
            {"list": [], "pagecount": 0})
    srcs = [dict(DRPY_SRC, id=f"drpy-conc-{i}") for i in range(10)]
    for src in srcs:
        providers.forget_drpy_source(src["id"])

    async def run_all():
        return await asyncio.gather(*[
            providers.drpy_standalone_window(src, 0, 22, wait=10)
            for src in srcs])
    try:
        started = time.monotonic()
        results = asyncio.run(run_all())
        assert all(len(r[0]) == 1 for r in results)
        assert time.monotonic() - started < 5  # 不串行饱和
    finally:
        for src in srcs:
            providers.forget_drpy_source(src["id"])


def test_detail_failure_returns_none(monkeypatch):
    def boom(site, vid, timeout=None):
        raise RuntimeError("detail boom")
    _fake_drpy(monkeypatch, detail=boom)
    try:
        asyncio.run(providers.drpy_detail_title(DRPY_SRC, "1"))
        raise AssertionError("detail failure must propagate to caller")
    except RuntimeError:
        pass
    # detail 返回空/缺标题 → None，不出空卡
    assert providers._drpy_map_detail(DRPY_SRC, {}, "1") is None


def test_drpy_standalone_card_and_list_routes(monkeypatch):
    """管理页勾独立库后：库卡出现、列表有数据（此前卡片恒空）。"""
    import httpx
    from unittest.mock import patch
    import app as appmod
    _fake_drpy(
        monkeypatch,
        home=lambda site, timeout=None: {
            "class": [{"type_id": "tv", "type_name": "连续剧"}],
            "list": [{"vod_id": "1", "vod_name": "剧一",
                      "vod_pic": "//i.test/1.jpg"}]},
        home_vod=lambda site: {"list": []},
        category=lambda site, tid, pg=1, extend=None:
            {"list": [], "pagecount": 0})
    providers.forget_drpy_source(DRPY_SRC["id"])

    async def go(path, body=None):
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=appmod.app),
                base_url="http://fnmedia.test") as client:
            if body is None:
                return await client.get(
                    path, headers={"User-Agent": "Mozilla/5.0"})
            return await client.post(
                path, json=body, headers={"User-Agent": "Mozilla/5.0"})
    try:
        with patch.object(appmod, "_viewer_can_open_lib",
                          lambda request, guid: True), \
                patch.object(appmod, "standalone_sources_active",
                             return_value=[DRPY_SRC]), \
                patch.object(appmod.config, "all_sources",
                             return_value=[DRPY_SRC]), \
                patch.object(appmod.config, "enabled_sources",
                             return_value=[DRPY_SRC]):
            resp = asyncio.run(go("/v/api/v1/item/list", {
                "ancestor_guid": appmod.standalone_lib_guid(DRPY_SRC["id"]),
                "page": 1, "page_size": 22}))
            data = resp.json()["data"]
            assert data["total"] >= 1 and len(data["list"]) == 1
            assert "剧一" in data["list"][0]["title"]
            class _Req:
                headers = {}
            built = asyncio.run(appmod._build_mediadb_virtual_cards(
                _Req(), {"known": True, "guid": "admin",
                         "is_admin": True}))
            cards = built["pinned"] + built["rest"]
            titles = [c.get("title", "") for c in cards]
            assert any("JS源" in x for x in titles), titles
            card = next(c for c in cards
                        if "JS源" in c.get("title", ""))
            assert card["posters"]  # 卡片海报走已缓存首屏
    finally:
        providers.forget_drpy_source(DRPY_SRC["id"])


def test_probe_any_drpy(monkeypatch):
    _fake_drpy(monkeypatch, search=lambda site, kw, quick=False, pg=1,
               timeout=None: [{"vod_id": "1", "vod_name": kw}])
    res = asyncio.run(providers.probe_any_source(DRPY_SRC))
    assert res["alive"] is True and res["count"] == 1


def test_legacy_py_source_ignored_not_crash():
    """存量配置里的 Python 站源行：被忽略不崩，drpy/idj 不误伤。"""
    import features
    for legacy in (
            {"id": "old-py", "kind": "pyspider", "enabled": True},
            {"id": "old-py2", "pyscript": "abc", "enabled": True},
            {"id": "old-py3", "api": "pyspider://abc", "enabled": True}):
        assert features.pyspider_source_blocked(legacy), legacy
    for alive in (DRPY_SRC, IDJ_SRC, GUO_SRC, CMS_SRC, None, {}):
        assert not features.pyspider_source_blocked(alive), alive
    assert "PYSPIDER" not in features.names()
