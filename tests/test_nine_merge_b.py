"""九项合并 B 组回归（1.7.0 拆模块适配）。

1. 停用/失效插件影片移除（聚合 dense/窗口/页、独立库、搜索），
   慢源超时不移除，健康恢复后回来（缓存不删）。
2. 失效独立库过滤（仍启用但失效的 idj/guoapp 独立库消失）。
3. 一键重置只清订阅/插件/独立库/直播订阅，保留令牌/授权/
   TMDB/去广告，.db 独立库默认保留。
4. 重置漏清 CMS 订阅注册表（后台刷新不再自动导回）。
不 mock 被修链路：健康走 idj._record_health 落盘、配置走
config.save、注册表走 subscriptions.register/reset_all/due、
重置走 admin_config._reset_subscriptions_sync 真实执行。
"""
from __future__ import annotations

import asyncio
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _isolate_idj(monkeypatch, tmp_path):
    import idj
    monkeypatch.setattr(idj, "_SUB_DIR", str(tmp_path / "sub"))
    monkeypatch.setattr(idj, "_REG", str(tmp_path / "sub" / "plugins.json"))
    idj._HEALTH_CACHE = None
    idj._HEALTH_WRITTEN_AT.clear()
    return idj


def _src(key, engine="idj", **kw):
    row = {"id": f"idj-{key}", "name": key, "api": f"idj://{key}",
           "kind": "idj", "engine": engine, "_script_key": key,
           "enabled": True, "standalone": True}
    row.update(kw)
    return row


# --------------------------------- 1+2. 停用/失效移除、慢源保留、恢复

def test_blocked_aggregate_standalone_search_slow_kept_recovers(
        monkeypatch, tmp_path):
    idj = _isolate_idj(monkeypatch, tmp_path)
    import app as _app  # noqa: F401 先 app 后 standalone_libs（防环）
    import catalog as catalogmod
    import libfilter
    import standalone_libs
    from config import config as cfg

    # 真实健康记录：idj 空数据失效、guoapp 403 失效（同注册表）、
    # 慢源超时不算失效、健康源正常。
    idj._record_health("badidj", False, 100, "search 无数据（0 条）")
    idj._record_health("badguo", False, 100, "403 Forbidden 拦截")
    idj._record_health("slowkey", False, 9000, "timeout 超时")
    idj._record_health("goodkey", True, 100, "")

    sources = [_src("badidj"), _src("badguo", "guoapp"),
               _src("slowkey", "guoapp"), _src("goodkey"),
               {"id": "cms-off", "name": "停用CMS", "api": "https://x.test",
                "enabled": False, "standalone": True},
               {"id": "cms1", "name": "CMS", "api": "https://y.test",
                "enabled": True, "standalone": True}]
    cfg.save({"sources": sources})

    assert catalogmod.blocked_source_ids() == {
        "idj-badidj", "idj-badguo", "cms-off"}

    # 独立库列表：失效两引擎 + 停用消失；慢源/健康/CMS 保留
    active = [s["id"] for s in standalone_libs.standalone_sources_active()]
    assert active == ["idj-slowkey", "idj-goodkey", "cms1"]
    # 独立库作用域同口径
    assert catalogmod.catalog.standalone_scopes() == [
        "idj-slowkey", "idj-goodkey", "cms1"]

    # 聚合 dense：计数/缓存/窗口/页/搜索都滤掉停用+失效，慢源保留
    cat = catalogmod.Catalog()
    briefs = [{"guid": g, "title": f"测试剧{g}", "catalog_source": s,
               "poster": f"p-{g}"}
              for g, s in [("a", "cms1"), ("b", "cms-off"),
                           ("c", "idj-badidj"), ("d", "idj-slowkey"),
                           ("e", "idj-badguo"), ("f", "idj-goodkey")]]
    sk = cat._scope_key(catalogmod.AGG_SCOPE, "movie")
    cat._dense[sk] = list(briefs)
    assert cat.dense_count("movie") == 3
    assert [b["guid"] for b in cat.cached_dense("movie", 40)] == [
        "a", "d", "f"]
    window = asyncio.run(cat.get_window("movie", 0, 3))
    assert [b["guid"] for b in window] == ["a", "d", "f"]
    cat._page_cache[(catalogmod.AGG_SCOPE, "movie", 1)] = (
        catalogmod._monotonic(), list(briefs), 600)
    page = asyncio.run(cat.get_page("movie", 1))
    assert [b["guid"] for b in page] == ["a", "d", "f"]
    assert cat.cached_page_posters("movie", 8) == ["p-a", "p-d", "p-f"]
    hits = cat.search_dense("movie", "测试剧", limit=10)
    assert {b["guid"] for b in hits} == {"a", "d", "f"}

    # 独立库窗口：失效/停用直接空，慢源作用域不被误杀（无路由时
    # 同样空，但 blocked 判定不含慢源已由上面集合断言覆盖）
    assert asyncio.run(cat.standalone_window("idj-badidj", 0, 10)) == ([], 0)
    assert asyncio.run(cat.standalone_window("cms-off", 0, 10)) == ([], 0)
    assert asyncio.run(
        cat.standalone_window_cat("idj-badguo", "movie", 0, 10)) == ([], 0)

    # 搜索 brief（聚合搜索/缓存回放形态）：全来源被挡才移除
    search_briefs = [
        {"guid": "s1", "online_id": "idj-badidj:v1",
         "lines": {"idj-badidj::线1": []}},
        {"guid": "s2", "online_id": "idj-slowkey:v2",
         "lines": {"idj-slowkey::线1": []}},
        {"guid": "s3", "online_id": "cms-off:v3",
         "lines": {"cms-off::线1": [], "cms1::线2": []}},
    ]
    kept = [b["guid"] for b in
            libfilter.filter_blocked_search_briefs(search_briefs)]
    assert kept == ["s2", "s3"]

    # 健康恢复后独立库与聚合都回来（缓存未删）
    idj._record_health("badidj", True, 100, "")
    idj._record_health("badguo", True, 100, "")
    active = [s["id"] for s in standalone_libs.standalone_sources_active()]
    assert active == ["idj-badidj", "idj-badguo", "idj-slowkey",
                      "idj-goodkey", "cms1"]
    assert cat.dense_count("movie") == 5  # 只剩停用 cms-off 被滤
    idj._HEALTH_CACHE = None


# --------------------------------- 3+4. 一键重置保留项/.db/CMS 注册表

def test_reset_subscriptions_keeps_token_acl_tmdb_dblib(
        monkeypatch, tmp_path):
    import admin_config
    import subscriptions as subs
    from config import config as cfg

    idj = _isolate_idj(monkeypatch, tmp_path)
    idj._write_registry({"k1": {"name": "插件", "site": {}}})
    script = Path(idj._SUB_DIR) / "k1.js"
    script.parent.mkdir(parents=True, exist_ok=True)
    script.write_text("x", encoding="utf-8")
    idj._record_subscription("https://example.test/sub.json")
    import guoapp
    monkeypatch.setattr(guoapp, "_STATE_DIR", str(tmp_path / "guoapp"))
    guoapp._write_catalog({"subs": {"https://x.test": {"name": "s"}}})

    monkeypatch.setattr(subs, "_STATE", tmp_path / "subscriptions.json")
    subs.register("https://a.test/sub.json", name="A", refresh_days=1)
    subs.register("https://b.test/sub.json", name="B", refresh_days=1)
    assert len(subs.due(now=time.time() + 2 * 86400)) == 2

    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path / "state"))
    (tmp_path / "state").mkdir(exist_ok=True)
    for name in ("zhibo_subscriptions.json", "zhibo_channels.json",
                 "zhibo_epg.json", "zhibo_meta.json"):
        (tmp_path / "state" / name).write_text("{}", encoding="utf-8")
    # 去广告订阅是保留项：重置不得动 ad_rules.json
    ad_rules = tmp_path / "state" / "ad_rules.json"
    ad_rules.write_text('{"keep": true}', encoding="utf-8")

    cfg.save({
        "admin_token": "keep-me-token",
        "lib_acl": {"user1": ["__online__"]},
        "tmdb_api_key": "keep-tmdb",
        "zhibo_subscriptions": [{"id": "z1", "url": "https://x.test"}],
        "sources": [
            {"id": "custom1", "name": "自定义", "api": "https://x.test",
             "enabled": True, "standalone": True},
            _src("k1"),
            {"id": "dblib-abc", "name": "我的库", "api": "dblib://dblib-abc",
             "kind": "dblib", "enabled": True, "standalone": True},
        ]})
    detail = admin_config._reset_subscriptions_sync(cfg)

    after = cfg._copy_current()
    assert after["admin_token"] == "keep-me-token"
    assert after["lib_acl"] == {"user1": ["__online__"]}
    assert after["tmdb_api_key"] == "keep-tmdb"
    assert after.get("zhibo_subscriptions") in (None, [])
    ids = [s["id"] for s in after["sources"]]
    assert "custom1" not in ids and "idj-k1" not in ids
    # .db 独立库默认保留（源行原样恢复）
    assert "dblib-abc" in ids
    assert detail["dblib_kept"] == 1
    # 用户独立库标记清掉（.db 保留行除外）
    # 直播 builtin 独立库行恢复后保留（订阅已清、库卡无数据隐藏）
    assert [s["id"] for s in after["sources"]
            if s.get("standalone") and s.get("kind") not in ("dblib", "zhibo")
            ] == []
    # CMS 注册表已清：后台刷新不再把源自动导回来
    assert detail["cms_subscriptions"] == {"subscriptions_cleared": 2}
    assert subs.list_subscriptions() == []
    assert subs.due(now=time.time() + 2 * 86400) == []
    called = []

    async def _refresh(url):
        called.append(url)

    res = asyncio.run(subs.refresh_due(
        _refresh, now=time.time() + 2 * 86400))
    assert res["total"] == 0 and called == []
    # 遗留直播落盘已清、去广告保留
    assert not list((tmp_path / "state").glob("zhibo_*.json"))
    assert ad_rules.read_text(encoding="utf-8") == '{"keep": true}'
    assert detail["zhibo"]["files_cleared"]
    # 插件本体已清：注册表/脚本/订阅记录、guoapp 目录
    assert detail["idj"] == {"plugins_cleared": 1}
    assert idj._read_registry() == {}
    assert idj.subscriptions() == []
    assert not script.exists()
    assert detail["guoapp"] == {"catalog_cleared": True}
    assert guoapp._read_catalog() == {"subs": {}}


def test_reset_endpoint_requires_confirm_and_ui_says_dblib_kept():
    src = (ROOT / "proxy/admin_config.py").read_text(encoding="utf-8")
    assert "reset-subscriptions" in src
    assert 'body.get("confirm") is not True' in src
    assert "_subsmod.reset_all" in src
    assert "cms_subscriptions" in src
    html = (ROOT / "proxy/assets/admin.html").read_text(encoding="utf-8")
    assert "resetSubscriptions" in html
    assert "一键重置订阅数据" in html
    # 界面明说 .db 保留（卡片说明 + 二次确认文案）
    assert ".db 独立库保留" in html
    assert html.count("confirm(") >= 2


def test_reset_endpoint_http_confirm_and_dblib_kept(monkeypatch, tmp_path):
    import app as appmod
    import subscriptions as subs
    from admin_requests import post_admin
    from config import config as cfg
    from fastapi.testclient import TestClient

    _isolate_idj(monkeypatch, tmp_path)
    import guoapp
    monkeypatch.setattr(guoapp, "_STATE_DIR", str(tmp_path / "guoapp"))
    monkeypatch.setattr(subs, "_STATE", tmp_path / "subscriptions.json")
    subs.register("https://a.test/sub.json", name="A", refresh_days=1)
    monkeypatch.setenv("FNM_STATE_DIR", str(tmp_path / "state"))
    cfg.save({"admin_token": "keep-me-token",
              "sources": [
                  {"id": "custom1", "name": "自定义",
                   "api": "https://x.test", "enabled": True,
                   "standalone": True},
                  {"id": "dblib-abc", "name": "我的库",
                   "api": "dblib://dblib-abc", "kind": "dblib",
                   "enabled": True, "standalone": True}]})
    with TestClient(appmod.app, raise_server_exceptions=False) as cli:
        r = post_admin(cli, "/v/api/ext/config/reset-subscriptions",
                       json={})
        assert r.json()["code"] == 400  # 无二次确认不执行
        assert "custom1" in [s["id"] for s in cfg.all_sources()]
        r = post_admin(cli, "/v/api/ext/config/reset-subscriptions",
                       json={"confirm": True})
        body = r.json()
        assert body["code"] == 0, body
        assert body["data"]["detail"]["dblib_kept"] == 1
        assert body["data"]["detail"]["cms_subscriptions"] == {
            "subscriptions_cleared": 1}
    ids = [s["id"] for s in cfg.all_sources()]
    assert "custom1" not in ids and "dblib-abc" in ids
    assert cfg.read("admin_token") == "keep-me-token"
