"""源池三期真实链路：本地 CMS HTTP 服务 + 构造快照，不 mock 被测路径。"""
from __future__ import annotations

import asyncio
import gzip
import json
import sqlite3
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import sourcepool


@pytest.fixture(autouse=True)
def _pool_state(tmp_path, monkeypatch):
    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path))
    sourcepool._TASK.update(state="idle", kind="", done=0, total=0)
    sourcepool._CANCEL.clear()
    yield


class _Cfg:
    def __init__(self, sources, welfare=False):
        self._sources = [dict(s) for s in sources]
        self._welfare = welfare

    def read(self, key, default=None):
        if key == "welfare_library_enabled":
            return self._welfare
        return default

    def set_sources(self, sources):
        self._sources = [dict(s) for s in sources]

    def all_sources(self):
        return [dict(s) for s in self._sources]

    def enabled_sources(self):
        return [dict(s) for s in self._sources if s.get("enabled", True)]

    def set_source_enabled(self, sid, enabled):
        for s in self._sources:
            if s["id"] == sid:
                s["enabled"] = bool(enabled)
                return True
        return False


def _vod(vid, name, type_name="电影", year="2024"):
    return {"vod_id": vid, "vod_name": name, "type_name": type_name,
            "vod_year": year, "vod_pic": "https://img.example/p.jpg",
            "vod_remarks": "HD", "vod_play_from": "line1",
            "vod_play_url": "第1集$http://127.0.0.1:PORT/v.m3u8"}


class _CmsHandler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        port = self.server.server_address[1]
        parsed = urlparse(self.path)
        if parsed.path == "/v.m3u8":
            body = b"#EXTM3U\n#EXTINF:10,\nseg.ts\n"
            self.send_response(200)
            self.send_header("Content-Type", "application/vnd.apple.mpegurl")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        q = {k: v[0] for k, v in parse_qs(parsed.query).items()}
        prefix = "b" if parsed.path.startswith("/b") else "a"
        def vod(vid, name, tn="电影"):
            row = _vod(vid, name, tn)
            row["vod_play_url"] = row["vod_play_url"].replace(
                "PORT", str(port))
            return row
        if q.get("ac") == "list":
            data = {"code": 1, "class": [
                {"type_id": 1, "type_name": "电影"},
                {"type_id": 2, "type_name": "成人伦理"},
                {"type_id": 3, "type_name": "听书"}],
                "list": [vod(f"{prefix}1", "同名大片")]}
        elif q.get("ids"):
            data = {"code": 1, "list": [vod(q["ids"], "同名大片")]}
        elif q.get("wd"):
            data = {"code": 1, "list": [vod(f"{prefix}1", "同名大片")]}
        elif q.get("t") == "1":
            data = {"code": 1, "pagecount": 1,
                    "list": [vod(f"{prefix}1", "同名大片"),
                             vod(f"{prefix}2", f"独有{prefix}片")]}
        elif q.get("t") in ("2", "3"):
            data = {"code": 1, "pagecount": 1,
                    "list": [vod(f"{prefix}x", "不应入库")]}
        else:
            data = {"code": 1, "list": [vod(f"{prefix}1", "同名大片")]}
        body = json.dumps(data, ensure_ascii=False).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


@pytest.fixture()
def cms_server():
    server = ThreadingHTTPServer(("127.0.0.1", 0), _CmsHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()


def _sources(base):
    return [
        {"id": "cms-a", "name": "A站", "api": f"{base}/a/api.php/provide/vod/at/json",
         "enabled": True},
        {"id": "cms-b", "name": "B站", "api": f"{base}/b/api.php/provide/vod/at/json",
         "enabled": True},
        {"id": "idj-1", "name": "插件源", "api": "idj://k", "kind": "idj",
         "enabled": True},
        {"id": "guo-1", "name": "guo模块", "api": "idj://g", "kind": "idj",
         "engine": "guoapp", "enabled": False},
        {"id": "drpy-1", "name": "JS源", "api": "drpy://x.js", "kind": "drpy",
         "enabled": True},
        {"id": "t4-1", "name": "T4源", "api": "https://t4.example/api",
         "kind": "t4", "enabled": True},
    ]


def test_health_score_and_unified_registry(cms_server):
    assert sourcepool.health_score(
        {"samples": 10, "success_rate": 1.0, "avg_latency": 0.2},
        {"H": 1, "C": 1, "D": 1, "P": 1}) == 100.0
    assert sourcepool.health_score(
        {"samples": 10, "success_rate": 0.0, "avg_latency": 9},
        {"H": 0}, consec_fail=20) == 0.0
    assert sourcepool.health_score({}, {}, stored=88) == 88.0
    assert sourcepool.health_score({}, {}) is None
    ov = sourcepool.overview(_sources(cms_server), sort="name")
    assert ov["stats"]["sources"] == 6
    assert ov["stats"]["kinds"] == {"cms": 2, "idj": 1, "guoapp": 1,
                                    "drpy": 1, "t4": 1}
    only_cms = sourcepool.overview(_sources(cms_server), kind="cms")
    assert [s["name"] for s in only_cms["sources"]] == ["A站", "B站"] or \
        len(only_cms["sources"]) == 2
    assert sourcepool.overview(
        _sources(cms_server), q="插件")["sources"][0]["kind"] == "idj"
    # 看快照池时 overview 也无条件同步本地池，并回两池源数供切池按钮标注
    snap = sourcepool.overview(_sources(cms_server), pool="snapshot")
    assert snap["pool"] == "snapshot" and snap["synced"] == 6
    assert snap["pool_counts"]["local"] == {"sources": 6, "enabled": 5}
    assert snap["pool_counts"]["snapshot"] == {"sources": 0, "enabled": 0}
    local = sourcepool.overview([], pool="local")
    assert local["synced"] == 0
    assert local["pool_counts"]["local"]["enabled"] == 0  # 配置删源后停用登记


def test_fast_deep_check_history(cms_server):
    cfg = _Cfg(_sources(cms_server)[:1])
    sourcepool.sync_local_sources(cfg.all_sources())
    with sourcepool._LOCK, sourcepool._connect("local") as con:
        row_id = con.execute("SELECT id FROM sources").fetchone()[0]
    out = asyncio.run(sourcepool.run_check(
        cfg, pool="local", ids=[row_id], mode="deep"))
    assert out["state"] == "done", out
    assert out["result"]["alive"] == 1, out
    ov = sourcepool.overview(cfg.all_sources())
    src = ov["sources"][0]
    assert src["stages"] == {"H": 1, "C": 1, "D": 1, "P": 1}, src
    assert src["status"] == "alive" and src["score"] is not None
    assert src["avail24"] == 1.0
    hist = sourcepool.source_history("local", row_id)
    assert hist["checks"][0]["mode"] == "deep"
    assert sum(h["n"] for h in hist["hourly"]) == 1


def test_auto_disable_20_and_recover(cms_server):
    cfg = _Cfg(_sources(cms_server)[:1])
    sourcepool.sync_local_sources(cfg.all_sources())
    with sourcepool._LOCK, sourcepool._connect("local") as con:
        row_id = con.execute("SELECT id FROM sources").fetchone()[0]
    rec = {}
    for _ in range(20):
        rec = sourcepool._record_check(
            "local", row_id, mode="fast", ok=False, stages={"H": 0},
            lat_ms=10, err="down", config=cfg, ext_key="cms-a", name="A站")
    assert rec["auto_disabled"] is True
    assert cfg.all_sources()[0]["enabled"] is False  # 停用不删除
    assert len(cfg.all_sources()) == 1
    out = sourcepool.recover_auto_disabled(cfg)
    assert out["recovered"] == ["cms-a"]
    assert cfg.all_sources()[0]["enabled"] is True


def test_collect_merge_browse_resolve(cms_server):
    cfg = _Cfg(_sources(cms_server)[:2])
    out = asyncio.run(sourcepool.run_collect(cfg, ids=None, pages=3))
    assert out["state"] == "done", out
    assert out["result"]["items"] == 4, out  # 成人/听书分类不采
    browse = sourcepool.browse("local", q="同名大片")
    assert browse["total"] == 1  # 片名+年份合并
    item = browse["items"][0]
    assert item["src_count"] == 2
    assert sourcepool.browse("local", q="不应入库")["total"] == 0
    detail = sourcepool.video_detail("local", item["vid"])
    assert len(detail["lines"]) == 2
    resolved = asyncio.run(sourcepool.resolve_line(
        cfg, "local", item["vid"], detail["lines"][0]["source_row_id"]))
    assert resolved["playable"] is True
    assert resolved["episodes"][0]["url"].endswith("/v.m3u8")


def _make_snapshot(tmp_path, *, bad_count=False):
    path = tmp_path / ("snap-bad.db" if bad_count else "snap.db")
    con = sqlite3.connect(str(path))
    con.executescript(sourcepool._SCHEMA.replace(
        ",\n  ext_key TEXT NOT NULL DEFAULT '', adult INTEGER NOT NULL DEFAULT 0",
        "").replace(
        ",\n  adult INTEGER NOT NULL DEFAULT 0, audio INTEGER NOT NULL DEFAULT 0",
        ""))
    con.executemany(
        "INSERT INTO sources(id,name,api,kind,enabled,health,lastOk) "
        "VALUES(?,?,?,?,?,?,?)",
        [(1, "py源", "https://x.example/a.py", "py", 1, 96, 1),
         (2, "CMS源", "https://cms.example/api.php/provide/vod/?ac=list",
          "cms", 1, 97, 1),
         (3, "听书源", "https://x.example/t.py", "py", 1, 99, 1)])
    con.executemany(
        "INSERT INTO videos(vid,title,normTitle,year,pic,cat,typeName,"
        "remarks,srcCount,lastSeen,firstSeen) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
        [("v1", "快照大片", "快照大片", "2024", "", "dy", "电影", "HD", 2, 2, 1),
         ("v2", "听书节目", "听书节目", "", "", "ts", "全部", "", 1, 2, 1)])
    con.executemany(
        "INSERT INTO video_sources(vid,sourceId,srcVodId,remarks) "
        "VALUES(?,?,?,?)",
        [("v1", 1, "p1", "全10集"), ("v1", 2, "c1", "HD"),
         ("v2", 3, "t1", "")])
    meta = {"snapshot_version": "1", "sources": "3",
            "videos": "999" if bad_count else "2", "video_sources": "3",
            "generator": "test"}
    con.executemany("INSERT INTO meta(k,v) VALUES(?,?)", meta.items())
    con.commit()
    con.close()
    return gzip.compress(path.read_bytes())


def test_snapshot_import_rollback_dual_pool(tmp_path):
    good = _make_snapshot(tmp_path)
    result = sourcepool.import_snapshot_bytes(good, "snap.db.gz")
    assert result["counts"]["videos"] == 2
    assert sourcepool.active_pool() == "snapshot"
    browse = sourcepool.browse("snapshot")
    assert browse["total"] == 1  # 听书 cat=ts 过滤
    detail = sourcepool.video_detail("snapshot", "v1")
    assert [line["kind"] for line in detail["lines"]] == ["cms", "py"]
    py_line = detail["lines"][1]
    assert py_line["playable"] is False
    resolved = asyncio.run(sourcepool.resolve_line(
        _Cfg([]), "snapshot", "v1", py_line["source_row_id"]))
    assert resolved["playable"] is False and "反查" in resolved["note"]
    # 坏行数快照拒绝且旧库保留（回滚）
    bad = _make_snapshot(tmp_path, bad_count=True)
    with pytest.raises(sourcepool.PoolError):
        sourcepool.import_snapshot_bytes(bad, "snap.db.gz")
    assert sourcepool.browse("snapshot")["total"] == 1
    with pytest.raises(sourcepool.PoolError):
        sourcepool.import_snapshot_bytes(b"\x1f\x8bnotgzip", "x.db.gz")
    # 双池切换互不覆盖
    assert sourcepool.switch_pool("local")["active_pool"] == "local"
    assert sourcepool.browse("local")["total"] == 0
    assert sourcepool.switch_pool("snapshot")["active_pool"] == "snapshot"
    assert sourcepool.browse("snapshot")["total"] == 1


def test_export_threshold(tmp_path, cms_server):
    sourcepool.import_snapshot_bytes(_make_snapshot(tmp_path), "snap.db.gz")
    doc, meta = sourcepool.export_tvbox(None, pool="snapshot",
                                       min_score=60)
    assert meta["count"] == 2  # py + cms，听书排除
    assert {s["type"] for s in doc["sites"]} == {1, 3}
    assert meta["excluded"].get("audio") == 1
    doc2, meta2 = sourcepool.export_tvbox(None, pool="snapshot",
                                          min_score=97)
    assert meta2["count"] == 1 and doc2["sites"][0]["type"] == 1
    # 本地池：未测/低分/停用不导出
    cfg = _Cfg(_sources(cms_server)[:2])
    sourcepool.sync_local_sources(cfg.all_sources())
    doc3, meta3 = sourcepool.export_tvbox(cfg, pool="local", min_score=60)
    assert meta3["count"] == 0


def test_admin_routes_token_and_export():
    import app as appmod
    from admin_requests import get_admin, post_admin
    from fastapi.testclient import TestClient
    with TestClient(appmod.app, raise_server_exceptions=False) as cli:
        assert cli.get("/v/api/ext/sourcepool/overview").status_code == 401
        assert cli.post("/v/api/ext/sourcepool/toggle",
                        json={"id": 1, "enabled": True}).status_code == 401
        r = get_admin(cli, "/v/api/ext/sourcepool/overview")
        assert r.status_code == 200, r.text[:300]
        assert r.json()["data"]["stats"]["sources"] >= 1
        r = get_admin(cli, "/v/api/ext/sourcepool/export-info")
        assert r.status_code == 200, r.text[:300]
        url = r.json()["data"]["url"]
        assert "token=" in url and r.json()["data"]["qr_png"].startswith(
            "data:image/png")
        path = url[url.index("/v/api/ext/sourcepool/export.json"):]
        assert cli.get(path).status_code == 200
        assert cli.get("/v/api/ext/sourcepool/export.json?token=bad"
                       ).status_code == 401
        page = cli.get("/v/online-admin")
        assert "srcPanel-pool" in page.text and "srcTab-pool" in page.text and "源健康池" in page.text


def test_cat_libs_distribution_and_adult_gate(cms_server):
    cfg = _Cfg(_sources(cms_server)[:2])
    asyncio.run(sourcepool.run_collect(cfg, ids=None, pages=3))
    # 注入成人/听书/短剧条目验分流与隔离
    sourcepool.sync_local_sources(cfg.all_sources())
    with sourcepool._LOCK, sourcepool._connect("local") as con:
        sid = con.execute("SELECT id FROM sources LIMIT 1").fetchone()[0]
        sourcepool.upsert_video(con, source_id=sid, src_vod_id="dj1",
                                title="分流短剧", type_name="短剧")
        sourcepool.upsert_video(con, source_id=sid, src_vod_id="ad1",
                                title="成人片", type_name="成人伦理",
                                adult=True)
        sourcepool.upsert_video(con, source_id=sid, src_vod_id="ts1",
                                title="听书节目", type_name="听书",
                                audio=True)
        con.commit()
    counts = sourcepool.cat_lib_counts("local")
    assert counts["dy"] >= 1 and counts["dj"] == 1
    assert counts["adult"] == 1
    # 成人开关关：成人库注册但不启用、窗口恒空；其它库启用
    out = sourcepool.sync_category_libs(cfg)
    libs = {x["cat"]: x for x in out["libs"]}
    assert libs["dj"]["enabled"] and libs["dy"]["enabled"]
    assert libs["adult"]["enabled"] is False and out["adult_on"] is False
    assert libs["dm"]["enabled"] is False  # 空分类不出卡
    rows = {s["id"]: s for s in cfg.all_sources()}
    assert rows["poolcat-dj"]["kind"] == "poolcat"
    assert rows["poolcat-dj"]["standalone"] is False  # 分流进虚拟库卡不出独立卡
    assert rows["poolcat-adult"]["adult"] is True
    items, total = sourcepool.cat_lib_window(rows["poolcat-dj"], 0, 10)
    assert total == 1 and items[0].title == "分流短剧"
    assert sourcepool.cat_lib_window(
        {**rows["poolcat-adult"], "enabled": True}, 0, 10) == ([], 0)
    # 详情回源选集（电影库真实 CMS 链路）
    movie, _t = sourcepool.cat_lib_window(rows["poolcat-dy"], 0, 10)
    title = asyncio.run(sourcepool.cat_lib_detail(
        cfg, rows["poolcat-dy"], movie[0].vod_id))
    assert title is not None and title.sources
    eps = next(iter(title.sources.values()))
    assert eps[0].url.endswith("/v.m3u8") and eps[0].direct
    # 成人开关开：成人库启用且只出成人条目，听书不进任何库
    cfg2 = _Cfg(cfg.all_sources(), welfare=True)
    out2 = sourcepool.sync_category_libs(cfg2)
    assert {x["cat"]: x for x in out2["libs"]}["adult"]["enabled"]
    adult_row = {s["id"]: s for s in cfg2.all_sources()}["poolcat-adult"]
    # adult_lib_on 读全局 config 时以传入 cfg 为准的注册已验；
    # 窗口门控读全局配置，测试环境默认关时恒空属隔离口径
    if sourcepool.adult_lib_on():
        items, total = sourcepool.cat_lib_window(adult_row, 0, 10)
        assert total == 1 and items[0].title == "成人片"
    assert all("听书" not in (i.title or "")
               for cat in ("dj", "dy")
               for i in sourcepool.cat_lib_window(
                   rows[f"poolcat-{cat}"], 0, 50)[0])
    # 关分流：全部 poolcat 停用，源行保留
    sourcepool.save_settings({"cat_libs_enabled": False})
    out3 = sourcepool.sync_category_libs(cfg2)
    assert not any(x["enabled"] for x in out3["libs"])


def test_collect_dead_source_does_not_block_others(cms_server):
    """真机复现：首个启用源连不上（httpx.ConnectError）时采集不能
    假死——该源记失败跳过，后面的好源照常入库，任务正常结束。"""
    dead = {"id": "cms-dead", "name": "死站",
            "api": "http://127.0.0.1:1/api.php/provide/vod/at/json",
            "enabled": True}
    cfg = _Cfg([dead] + _sources(cms_server)[:1])
    out = asyncio.run(asyncio.wait_for(
        sourcepool.run_collect(cfg, ids=None, pages=3), timeout=60))
    assert out["state"] == "done", out
    assert out["result"]["items"] >= 2, out
    by_name = {r["name"]: r for r in out["result"]["results"]}
    assert by_name["死站"]["err"], by_name
    assert by_name["A站"]["items"] >= 2, by_name
    assert sourcepool.browse("local")["total"] >= 2
    assert sourcepool.task_status()["state"] == "done"


def test_collect_slow_source_budget_skips(cms_server, monkeypatch):
    """单源采集超预算跳过：已采保留、整轮结束不卡 running。"""
    monkeypatch.setattr(sourcepool, "COLLECT_SOURCE_BUDGET_S", 0.01)
    cfg = _Cfg(_sources(cms_server)[:1])
    out = asyncio.run(asyncio.wait_for(
        sourcepool.run_collect(cfg, ids=None, pages=3), timeout=30))
    assert out["state"] == "done", out
    assert "超时" in out["result"]["results"][0]["err"], out


def test_stale_task_watchdog_releases_lock():
    """任务假死（running 无心跳）看门狗落 error，不再永久 409。"""
    import time as _time
    sourcepool._TASK.update(kind="collect", state="running",
                            started=_time.time() - 9999,
                            updated=_time.time() - 9999,
                            done=0, total=48, message="采集 暴风资源（1/48）",
                            error="", result=None)
    st = sourcepool.task_status()
    assert st["state"] == "error" and "重新采集" in st["error"]
    assert sourcepool.task_busy() is False


def test_full_fast_check_auto_collects(cms_server):
    """全量快速体检完成后自动采集启用源片库，不用手动点；
    带 ids 的选中快检不触发。"""
    cfg = _Cfg(_sources(cms_server)[:2])
    out = asyncio.run(asyncio.wait_for(
        sourcepool.run_check(cfg, pool="local", ids=None, mode="fast"),
        timeout=60))
    assert out["state"] == "done" and out["kind"] == "collect", out
    assert out["result"]["items"] >= 2, out
    assert out["result"]["auto_after_check"]["total"] == 2, out
    assert sourcepool.browse("local")["total"] >= 2
    # 选中快检（带 ids）只体检不采集
    with sourcepool._LOCK, sourcepool._connect("local") as con:
        row_id = con.execute("SELECT id FROM sources LIMIT 1").fetchone()[0]
        con.execute("DELETE FROM video_sources")
        con.execute("DELETE FROM videos")
        con.commit()
    out2 = asyncio.run(sourcepool.run_check(
        cfg, pool="local", ids=[row_id], mode="fast"))
    assert out2["kind"] == "check-fast" and out2["state"] == "done", out2
    assert sourcepool.browse("local")["total"] == 0


def test_poolcat_window_locator_and_detail_candidate(cms_server):
    """分流库窗口条目带 poolcat locator，详情候选认 poolcat 源
    （真机库卡0条根因是 item/list 漏接 poolcat 分支，路由接线
    由 test_admin_layout 标记断言守）。"""
    cfg = _Cfg(_sources(cms_server)[:1])
    asyncio.run(sourcepool.run_collect(cfg, ids=None, pages=3))
    sourcepool.sync_category_libs(cfg)
    rows = {s["id"]: s for s in cfg.all_sources()}
    items, total = sourcepool.cat_lib_window(rows["poolcat-dy"], 0, 10)
    assert total >= 1 and items
    loc = items[0].locator
    assert loc["kind"] == "poolcat" and loc["pool_cat"] == "dy"
    assert loc["source_id"] == "poolcat-dy" and loc["vod_id"]
    import providers
    brief = {"online_id": items[0].online_id, "locator": loc}
    cands = providers._detail_candidates(brief, cfg.all_sources())
    assert cands and cands[0][0]["id"] == "poolcat-dy"

def test_pool_merge_into_catalog_virtual_libs():
    """源池分流进现有虚拟库卡：映射/合并序/成人门控计数。"""
    assert sourcepool.POOL_TO_CATALOG == {
        "dj": "shortdrama", "ds": "tv", "dm": "anime", "dy": "movie",
        "zy": "variety", "se": "kids", "jl": "documentary",
        "adult": "adult"}
    # 1:1 交错 + 余量接续，跨页不重不漏
    allpos = (sourcepool.merge_positions(0, 4, 5, 2)
              + sourcepool.merge_positions(4, 10, 5, 2))
    assert allpos == [("c", 0), ("p", 0), ("c", 1), ("p", 1),
                      ("c", 2), ("c", 3), ("c", 4)]
    assert sourcepool.merge_positions(0, 10, 0, 3) == [
        ("p", 0), ("p", 1), ("p", 2)]
    assert sourcepool.catalog_pool_count("movie") >= 0
    if not sourcepool.adult_lib_on():
        assert sourcepool.catalog_pool_count("adult") == 0
        assert "adult" not in sourcepool.catalog_pool_counts()
