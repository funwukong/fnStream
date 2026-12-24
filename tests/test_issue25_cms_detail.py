"""issue#25 回归：CMS 详情/季/集懒加载、防覆盖、季 guid 解析、
best_line 集数口径、_parse_play 同名线、clear_all/forget_provider，
及九项新功能审计修复（idj DNS、dblib 健壮性、catalog blocked）。
全部 mock，不发真实网络。"""
from __future__ import annotations

import asyncio
import json
import sqlite3
import sys
import time
import zipfile
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import inject as inj
import providers
import store as storemod

SRC = {"id": "cms-a", "name": "A源", "enabled": True,
       "api": "https://a.test/api.php/provide/vod/"}
SRC_B = {"id": "cms-b", "name": "B源", "enabled": True,
         "api": "https://b.test/api.php/provide/vod/"}


def _eps(n, *, direct=True, host="cdn.test"):
    return [{"title": f"第{i + 1}集",
             "url": f"https://{host}/{i + 1}.m3u8",
             "direct": direct, "resolve": not direct}
            for i in range(n)]


def _brief(guid="g1", *, lines=None, remarks="更新至40集",
           type_name="国产剧", online_id="cms-a:9", locator=None):
    return {
        "guid": guid, "online_id": online_id, "title": "测试剧",
        "type_name": type_name, "year": "2026", "poster": "",
        "overview": "", "remarks": remarks, "score": "",
        "actor": "", "director": "", "area": "", "duration": 0,
        "lines": lines if lines is not None
        else {"cms-a::线路1": _eps(1)},
        "locator": locator if locator is not None else {
            "origins": [{"source_id": "cms-a", "vod_id": "9"}]},
    }


def _store(tmp_path, monkeypatch):
    st = storemod.Store()
    st._state = tmp_path / "titles.json"
    monkeypatch.setattr(storemod, "store", st)
    return st


def _detail_title(n=40, title="测试剧"):
    return providers.OnlineTitle(
        provider="cms-a", vod_id="9", title=title,
        type_name="国产剧", year="2026", area="", updated="",
        remarks="更新至40集", score="", poster="", overview="",
        actor="", director="",
        sources={"线路1": [providers.Episode(
            title=f"第{i + 1}集",
            url=f"https://cdn.test/{i + 1}.m3u8",
            direct=True) for i in range(n)]})


# ---------- P0-2 title_needs_detail max 口径 ----------

def test_needs_detail_multiline_each_one_ep():
    b = _brief(lines={"a::线1": _eps(1), "b::线2": _eps(1),
                      "c::线3": _eps(1)})
    assert providers.title_needs_detail(b) is True


def test_needs_detail_tv_type_word_single_ep():
    b = _brief(remarks="", type_name="韩剧")
    assert providers.title_needs_detail(b) is True
    b = _brief(remarks="", type_name="日漫")
    assert providers.title_needs_detail(b) is True


def test_needs_detail_movie_multiline_no():
    b = _brief(remarks="HD", type_name="动作电影",
               lines={"a::线1": _eps(1), "b::线2": _eps(1)})
    assert providers.title_needs_detail(b) is False


def test_needs_detail_partial_eps_remarks_more():
    b = _brief(lines={"线1": _eps(5)})
    assert providers.title_needs_detail(b) is True


def test_needs_detail_cn_number_remarks():
    for remarks in ("更新至二十集", "全四十话", "共8期", "第十二回"):
        b = _brief(remarks=remarks, type_name="")
        assert providers.title_needs_detail(b) is True, remarks


def test_needs_detail_loaded_fresh_no_reload():
    b = _brief(lines={"线1": _eps(40)},
               locator={"loaded_at": int(time.time())})
    assert providers.title_needs_detail(b) is False
    # 已加载但集数落后 remarks 且标记是旧的 1：允许再补
    b = _brief(lines={"线1": _eps(5)}, locator={"loaded_at": 1})
    assert providers.title_needs_detail(b) is True
    # 刚加载过（6h 内）不重复打源站
    b = _brief(lines={"线1": _eps(5)},
               locator={"loaded_at": int(time.time())})
    assert providers.title_needs_detail(b) is False


# ---------- P1 _parse_play 同名线 / 协议相对 ----------

def test_parse_play_same_name_lines_kept():
    out = providers._parse_play(
        "线路1$$$线路1", "",
        "第1集$https://a.test/1.m3u8$$$第1集$https://b.test/1.m3u8",
        "")
    assert set(out) == {"线路1", "线路12"}
    assert out["线路12"][0].url == "https://b.test/1.m3u8"


def test_parse_play_protocol_relative_url():
    out = providers._parse_play(
        "线路1", "", "第1集$//cdn.test/1.m3u8", "")
    assert out["线路1"][0].url == "https://cdn.test/1.m3u8"
    assert out["线路1"][0].direct is True


# ---------- P0-1 ensure_brief_detail ----------

def test_ensure_brief_detail_applies_and_marks_loaded(
        tmp_path, monkeypatch):
    st = _store(tmp_path, monkeypatch)
    brief = _brief()
    st.remember_merged([brief])
    calls = []

    async def fake_fetch(source, vod_id, timeout=15.0):
        calls.append((source["id"], vod_id))
        return _detail_title(40)

    monkeypatch.setattr(providers, "fetch_title_detail", fake_fetch)
    providers._DETAIL_LAZY_FAIL.clear()
    ok = asyncio.run(providers.ensure_brief_detail(
        st.get_title_by_guid("g1"), [SRC], timeout=3))
    assert ok is True
    assert calls == [("cms-a", "9")]
    saved = st.get_title_by_guid("g1")
    # 聚合前缀线被全集替换，不留旧 1 集重复线
    assert list(saved["lines"]) == ["cms-a::线路1"]
    assert len(saved["lines"]["cms-a::线路1"]) == 40
    assert saved["locator"]["loaded_at"] > 1
    assert saved["locator"]["origins"]


def test_ensure_brief_detail_tries_next_origin(tmp_path, monkeypatch):
    st = _store(tmp_path, monkeypatch)
    brief = _brief(locator={"origins": [
        {"source_id": "cms-a", "vod_id": "9"},
        {"source_id": "cms-b", "vod_id": "77"}]})
    st.remember_merged([brief])

    async def fake_fetch(source, vod_id, timeout=15.0):
        if source["id"] == "cms-a":
            raise OSError("源站挂了")
        t = _detail_title(40)
        t.provider, t.vod_id = "cms-b", "77"
        return t

    monkeypatch.setattr(providers, "fetch_title_detail", fake_fetch)
    providers._DETAIL_LAZY_FAIL.clear()
    ok = asyncio.run(providers.ensure_brief_detail(
        st.get_title_by_guid("g1"), [SRC, SRC_B], timeout=3))
    assert ok is True
    assert len(st.get_title_by_guid("g1")["lines"]
               ["cms-b::线路1"]) == 40


def test_ensure_brief_detail_rejects_title_mismatch(
        tmp_path, monkeypatch):
    st = _store(tmp_path, monkeypatch)
    st.remember_merged([_brief()])

    async def fake_fetch(source, vod_id, timeout=15.0):
        return _detail_title(40, title="完全另一部剧")

    monkeypatch.setattr(providers, "fetch_title_detail", fake_fetch)
    providers._DETAIL_LAZY_FAIL.clear()
    ok = asyncio.run(providers.ensure_brief_detail(
        st.get_title_by_guid("g1"), [SRC], timeout=3))
    assert ok is False
    assert len(st.get_title_by_guid("g1")["lines"]
               ["cms-a::线路1"]) == 1


def test_ensure_brief_detail_single_flight_and_backoff(
        tmp_path, monkeypatch):
    st = _store(tmp_path, monkeypatch)
    st.remember_merged([_brief()])
    calls = 0

    async def fake_fetch(source, vod_id, timeout=15.0):
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.05)
        raise OSError("down")

    monkeypatch.setattr(providers, "fetch_title_detail", fake_fetch)
    providers._DETAIL_LAZY_FAIL.clear()

    async def run():
        brief = st.get_title_by_guid("g1")
        return await asyncio.gather(
            providers.ensure_brief_detail(brief, [SRC], timeout=3),
            providers.ensure_brief_detail(brief, [SRC], timeout=3))

    assert asyncio.run(run()) == [False, False]
    assert calls == 1  # 单飞
    # 失败退避：紧接着再打开不重复打源站
    brief = st.get_title_by_guid("g1")
    assert asyncio.run(providers.ensure_brief_detail(
        brief, [SRC], timeout=3)) is False
    assert calls == 1


def test_ensure_brief_detail_bounded_wait(tmp_path, monkeypatch):
    st = _store(tmp_path, monkeypatch)
    st.remember_merged([_brief()])

    async def slow_fetch(source, vod_id, timeout=15.0):
        await asyncio.sleep(3)
        return _detail_title(40)

    monkeypatch.setattr(providers, "fetch_title_detail", slow_fetch)
    providers._DETAIL_LAZY_FAIL.clear()

    async def run():
        t0 = time.monotonic()
        ok = await providers.ensure_brief_detail(
            st.get_title_by_guid("g1"), [SRC], timeout=0.2)
        elapsed = time.monotonic() - t0
        # 后台任务继续，下次打开命中已补结果
        await asyncio.sleep(1.2)
        return ok, elapsed

    ok, elapsed = asyncio.run(run())
    assert ok is False and elapsed < 2.8
    assert len(st.get_title_by_guid("g1")["lines"]
               ["cms-a::线路1"]) == 40


# ---------- P0-3 remember_merged 防覆盖 ----------

def test_remember_merged_cms_brief_not_clobber_detail(
        tmp_path, monkeypatch):
    st = _store(tmp_path, monkeypatch)
    full = _brief(lines={"cms-a::线路1": _eps(40)},
                  locator={"loaded_at": int(time.time()),
                           "origins": [{"source_id": "cms-a",
                                        "vod_id": "9"}]})
    full["poster"] = "https://img.test/p.jpg"
    st.remember_merged([full])
    st.remember_merged([_brief()])  # 聚合搜索 1 集 brief 再入库
    saved = st.get_title_by_guid("g1")
    assert len(saved["lines"]["cms-a::线路1"]) == 40
    assert saved["locator"]["loaded_at"] > 1
    assert saved["poster"] == "https://img.test/p.jpg"


def test_remember_merged_new_line_merged_not_lost(
        tmp_path, monkeypatch):
    st = _store(tmp_path, monkeypatch)
    st.remember_merged([_brief(
        lines={"cms-a::线路1": _eps(40)},
        locator={"loaded_at": int(time.time())})])
    st.remember_merged([_brief(lines={
        "cms-a::线路1": _eps(1), "cms-b::线路2": _eps(1)})])
    saved = st.get_title_by_guid("g1")
    assert len(saved["lines"]["cms-a::线路1"]) == 40
    assert len(saved["lines"]["cms-b::线路2"]) == 1


# ---------- P1 best_line / 集索引 ----------

def test_best_line_full_resolve_beats_one_direct(
        tmp_path, monkeypatch):
    st = _store(tmp_path, monkeypatch)
    st.remember_merged([_brief(lines={
        "直链线": _eps(1, direct=True),
        "解析线": _eps(40, direct=False)})])
    assert st.best_line("g1") == "解析线"
    assert st.episode_count("g1") == 40
    assert len(st.list_episodes("g1")) == 40
    assert len(st.tv_episode_guids("g1")) == 40
    # 集索引覆盖到最长线路末集
    eg = st.episode_guid_at("g1", 39)
    assert st.get_episode(eg) is not None


def test_best_line_direct_close_count_wins(tmp_path, monkeypatch):
    st = _store(tmp_path, monkeypatch)
    st.remember_merged([_brief(lines={
        "直链线": _eps(38, direct=True),
        "解析线": _eps(40, direct=False)})])
    assert st.best_line("g1") == "直链线"
    # 电影 1 直链 vs 1 解析选直链
    st.remember_merged([_brief(guid="g2", lines={
        "解析线": _eps(1, direct=False),
        "直链线": _eps(1, direct=True)})])
    assert st.best_line("g2") == "直链线"


def test_episode_list_fixed_line(tmp_path, monkeypatch):
    st = _store(tmp_path, monkeypatch)
    brief = _brief(lines={"线A": _eps(3), "线B": _eps(40)})
    st.remember_merged([brief])
    rows = inj.episode_list(st.get_title_by_guid("g1"), line="线A")
    assert len(rows) == 3
    rows = inj.episode_list(st.get_title_by_guid("g1"), line="线B")
    assert len(rows) == 40


# ---------- P1 clear_all / forget_provider ----------

def test_clear_all_clears_season_and_detail_indexes(
        tmp_path, monkeypatch):
    st = _store(tmp_path, monkeypatch)
    st.remember_merged([_brief(lines={"线1": _eps(40)})])
    sg = storemod.season_guid("g1")
    assert st.get_season(sg)
    st._detail_cache["cms-a:9"] = object()
    st._play["x"] = {"ts": time.time()}
    st.clear_all()
    assert st.get_season(sg) is None
    assert st._season_index == {}
    assert st._t4_episode_guids == {} and st._t4_seasons == {}
    assert st._detail_cache == {} and st._play == {}
    assert st.get_title_by_guid("g1") is None
    # 清后新写入仍可落盘（writer 资格恢复）
    st.remember_merged([_brief(guid="g2", lines={"线1": _eps(2)})])
    st.flush()
    assert (tmp_path / "titles.db").exists()


def test_forget_provider_strips_aggregate_lines(
        tmp_path, monkeypatch):
    st = _store(tmp_path, monkeypatch)
    brief = _brief(lines={
        "cms-a::线路1": _eps(40),
        "db-x::本地线": _eps(40, host="local.test")},
        locator={"origins": [{"source_id": "cms-a", "vod_id": "9"},
                             {"source_id": "db-x", "vod_id": "5"}]})
    st.remember_merged([brief])
    removed = st.forget_provider("db-x")
    assert removed == 0  # rep 是 cms-a，整条不删
    saved = st.get_title_by_guid("g1")
    assert list(saved["lines"]) == ["cms-a::线路1"]
    assert saved["locator"]["origins"] == [
        {"source_id": "cms-a", "vod_id": "9"}]


# ---------- P0-4 季 guid 路由解析 + 详情懒加载 ----------

class _Req:
    method = "POST"
    headers = {}
    query_params = {}

    def __init__(self, body=None):
        self._body = json.dumps(body or {}).encode()

    async def body(self):
        return self._body


def _route_env(tmp_path, monkeypatch):
    import app as appmod
    import item_routes
    st = _store(tmp_path, monkeypatch)
    monkeypatch.setattr(appmod, "store", st)
    monkeypatch.setattr(item_routes, "_brief_viewable",
                        lambda *a, **k: True)
    monkeypatch.setattr(item_routes, "_viewer_can_open_lib",
                        lambda *a, **k: True)

    async def _no_forward(request):
        raise AssertionError("不应透传官方")

    monkeypatch.setattr(item_routes, "forward_upstream", _no_forward)
    monkeypatch.setattr(appmod.config, "all_sources",
                        lambda: [SRC, SRC_B])

    async def _no_t4(guid, request):
        return None

    monkeypatch.setattr(appmod, "_load_t4_detail", _no_t4)
    providers._DETAIL_LAZY_FAIL.clear()
    return st, item_routes


def test_item_detail_lazy_loads_cms_detail(tmp_path, monkeypatch):
    st, routes = _route_env(tmp_path, monkeypatch)
    st.remember_merged([_brief()])

    async def fake_fetch(source, vod_id, timeout=15.0):
        return _detail_title(40)

    monkeypatch.setattr(providers, "fetch_title_detail", fake_fetch)
    resp = asyncio.run(routes.item_detail_impl("g1", _Req()))
    data = json.loads(resp.body)["data"]
    assert data["type"] == "TV"
    assert data["number_of_episodes"] == 40


def test_line_season_guid_detail_and_list(tmp_path, monkeypatch):
    st, routes = _route_env(tmp_path, monkeypatch)
    st.remember_merged([_brief(lines={
        "cms-a::线路1": _eps(40), "cms-b::线路2": _eps(3)})])
    sg = routes._line_season_guid("g1", "cms-b::线路2", 1)
    resp = asyncio.run(routes.item_detail_impl(sg, _Req()))
    data = json.loads(resp.body)["data"]
    assert data["type"] == "Season"
    assert data["guid"] == sg
    assert data["number_of_episodes"] == 3
    # item/list parent=线路季 guid（ancestor 是库 guid 也不走库分支）
    resp = asyncio.run(routes._item_list_impl_inner(_Req({
        "ancestor_guid": "some-lib", "parent_guid": sg,
        "page": 1, "page_size": 2})))
    data = json.loads(resp.body)["data"]
    assert data["total"] == 3
    assert len(data["list"]) == 2
    assert data["list"][0]["parent_guid"] == sg


def test_plain_season_guid_item_list(tmp_path, monkeypatch):
    st, routes = _route_env(tmp_path, monkeypatch)
    st.remember_merged([_brief(lines={"线1": _eps(40)})])
    sg = storemod.season_guid("g1")
    resp = asyncio.run(routes._item_list_impl_inner(_Req({
        "ancestor_guid": "some-lib", "parent_guid": sg,
        "page": 2, "page_size": 10})))
    data = json.loads(resp.body)["data"]
    assert data["total"] == 40
    assert len(data["list"]) == 10
    assert data["list"][0]["episode_number"] == 11


def test_episode_list_lazy_loads_before_tv_check(
        tmp_path, monkeypatch):
    st, routes = _route_env(tmp_path, monkeypatch)
    # brief 1 集、类型词不含剧：补 detail 后才判 TV 出选集
    st.remember_merged([_brief(type_name="")])

    async def fake_fetch(source, vod_id, timeout=15.0):
        return _detail_title(40)

    monkeypatch.setattr(providers, "fetch_title_detail", fake_fetch)
    resp = asyncio.run(routes.episode_list_impl("g1", _Req()))
    rows = json.loads(resp.body)["data"]
    assert len(rows) == 40


def test_season_list_lazy_loads(tmp_path, monkeypatch):
    st, routes = _route_env(tmp_path, monkeypatch)
    st.remember_merged([_brief()])

    async def fake_fetch(source, vod_id, timeout=15.0):
        return _detail_title(40)

    monkeypatch.setattr(providers, "fetch_title_detail", fake_fetch)
    resp = asyncio.run(routes.season_list_impl("g1", _Req()))
    rows = json.loads(resp.body)["data"]
    assert len(rows) == 1
    assert rows[0]["number_of_episodes"] == 40


# ---------- 审计修复 ----------

def test_idj_dns_failure_not_cached(monkeypatch):
    import socket

    import idj
    idj._DNS_CACHE.clear()

    def boom(host, port, proto=0):
        raise socket.gaierror("nope")

    monkeypatch.setattr(socket, "getaddrinfo", boom)
    assert idj._resolve_host_cached("x.test", 443) is None
    assert "x.test" not in idj._DNS_CACHE


def _make_db(path, tables):
    con = sqlite3.connect(path)
    for name, cols, rows in tables:
        con.execute(f"CREATE TABLE {name} ({cols})")
        for row in rows:
            marks = ",".join("?" * len(row))
            con.execute(f"INSERT INTO {name} VALUES ({marks})", row)
    con.commit()
    con.close()


def test_dblib_inspect_prefers_complete_table(tmp_path):
    import dblib
    path = tmp_path / "x.db"
    _make_db(path, [
        # preferred 表名但缺播放列
        ("vod", "vod_id INTEGER, vod_name TEXT", [(1, "甲")]),
        ("videos", "id INTEGER, title TEXT, play_url TEXT",
         [(1, "乙", "https://cdn.test/1.m3u8")]),
    ])
    meta = dblib.inspect_db(path)
    assert meta["table"] == "videos"
    assert meta["count"] == 1


def test_dblib_extract_encrypted_zip_error(tmp_path):
    import dblib
    zpath = tmp_path / "x.zip"
    with zipfile.ZipFile(zpath, "w") as zf:
        zf.writestr("a.db", b"SQLite format 3\x00" + b"\x00" * 100)
    # 篡改成加密标记位，触发 RuntimeError: password required
    data = bytearray(zpath.read_bytes())
    idx = data.find(b"PK\x01\x02")
    data[idx + 8] |= 0x01
    idx = data.find(b"PK\x03\x04")
    data[idx + 6] |= 0x01
    zpath.write_bytes(bytes(data))
    with pytest.raises(dblib.DbLibError):
        dblib.extract_upload(zpath, "x.zip")


def test_dblib_connect_path_with_special_chars(tmp_path):
    import dblib
    path = tmp_path / "a?b#c.db"
    _make_db(path, [("videos", "id INTEGER, title TEXT, "
                     "play_url TEXT",
                     [(1, "乙", "https://cdn.test/1.m3u8")])])
    assert dblib.inspect_db(path)["count"] == 1


def test_dblib_install_id_conflict_non_dblib(tmp_path):
    import dblib
    path = tmp_path / "x.db"
    _make_db(path, [("videos", "id INTEGER, title TEXT, "
                     "play_url TEXT",
                     [(1, "乙", "https://cdn.test/1.m3u8")])])
    sid = dblib.source_id_for_name("冲突库")

    class Cfg:
        def all_sources(self):
            return [{"id": sid, "name": "CMS源", "kind": "cms",
                     "api": "https://a.test/"}]

        def set_sources(self, sources):
            raise AssertionError("不应覆盖")

    with pytest.raises(dblib.DbLibError):
        dblib.install(path, name="冲突库", adult=False, config=Cfg())


def test_catalog_blocked_search_and_counts():
    import catalog_dense
    briefs = [{"guid": f"g{i}", "title": f"测试剧{i}",
               "catalog_source": "blocked" if i % 2 else "ok"}
              for i in range(20)]
    blocked = {"blocked"}
    assert catalog_dense.count_visible_briefs(briefs, blocked) == 10
    assert catalog_dense.count_visible_briefs(
        briefs, blocked, cap=3) == 3
    taken = catalog_dense.take_visible_briefs(briefs, 4, blocked)
    assert [b["guid"] for b in taken] == ["g0", "g2", "g4", "g6"]
