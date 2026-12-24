"""AI 成人短剧独立库（ai_adult）回归：分类归属、标题、福利开关门控。"""
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import catalog
import catalog_routes
import catalog_defs
import catalog_routes
import libfilter


def _welfare(monkeypatch, on: bool):
    monkeypatch.setattr(catalog, "_welfare_on", lambda: on)
    monkeypatch.setattr(catalog_routes, "_welfare_on", lambda: on)
    monkeypatch.setattr(catalog_defs, "_welfare_on", lambda: on)


def test_guid_and_title_are_stable():
    guid = catalog.CATALOG_GUIDS["ai_adult"]
    # 必须与官方 1.2.19+ 一致，否则升级后旧库卡 guid 漂移变成孤儿卡。
    assert guid == "87fb57b7264f44867010a19fac71d9e4"
    assert catalog.catalog_title("ai_adult") == "🔞AI成人短剧"
    assert catalog.catalog_mdb("ai_adult") == "Mix"
    # 与其它虚拟库 guid 不冲突
    assert len(set(catalog.CATALOG_GUIDS.values())) == len(catalog.CATALOG_GUIDS)


def test_ai_adult_is_welfare_only(monkeypatch):
    _welfare(monkeypatch, False)
    cats = [c for c, _, _ in catalog.visible_categories()]
    assert "ai_adult" not in cats
    _welfare(monkeypatch, True)
    cats = [c for c, _, _ in catalog.visible_categories()]
    assert "ai_adult" in cats
    # 不属于跨源聚合的常规四库
    assert "ai_adult" not in catalog.CATS


def test_ai_adult_names_merged(monkeypatch):
    for name in ("AI成人短剧", "AI成人漫剧", "AI擦边短剧",
                 "成人短剧", "成人漫剧", "成人微短剧",
                 "ai成人短剧", "Ai成人", "AI 成人"):
        _welfare(monkeypatch, True)
        assert catalog.classify_source_class(name, True) == "ai_adult", name
        _welfare(monkeypatch, False)
        assert catalog.classify_source_class(name, True) is None, name


def test_plain_ai_comic_unchanged(monkeypatch):
    _welfare(monkeypatch, False)
    assert catalog.classify("AI漫剧") == "ai_comic"
    assert catalog.classify("AI动漫") == "ai_comic"
    assert catalog.classify_source_class("AI漫剧", True) == "ai_comic"
    _welfare(monkeypatch, True)
    assert catalog.classify_source_class("AI漫剧", True) == "ai_comic"


def test_welfare_adult_shortdrama_not_leaking_into_short_library(monkeypatch):
    _welfare(monkeypatch, False)
    assert catalog.classify("成人短剧") is None
    # 纯「短剧」「擦边短剧」行为不变
    assert catalog.classify("短剧") == "shortdrama"
    assert catalog.classify("擦边短剧") == "shortdrama"


def test_parent_category_inheritance(monkeypatch):
    """父类 AI成人短剧 / 伦理片 下的中性子类必须继承父类分类。"""
    _welfare(monkeypatch, True)
    parents = {"100": "ai_adult", "200": "adult", "300": "shortdrama"}
    # 中性子类名自身判不出分类 → 继承福利父类
    for child in ("都市", "逆袭", "精选", "完结"):
        assert catalog.resolve_leaf_cat(child, "100", parents, True) == "ai_adult"
        assert catalog.resolve_leaf_cat(child, "200", parents, True) == "adult"
        # 短剧父类继承沿用旧口径（源未勾选福利时才不会被 adult 兜底吸走）
        assert catalog.resolve_leaf_cat(child, "300", parents, False) == "shortdrama"
    # 已命中更具体分类的子类不被父类覆盖
    assert catalog.resolve_leaf_cat("日韩成人", "100", parents, True) == "jp_adult"
    assert catalog.resolve_leaf_cat("国产系列", "100", parents, True) == "domestic"
    # 福利关闭时父类不产生福利分类，中性子类仍为空
    _welfare(monkeypatch, False)
    assert catalog.resolve_leaf_cat("都市", "100", parents, True) is None


def test_zero_pagecount_route_still_counts_as_unknown_pages():
    """源返回 list 但缺 pagecount 时，不能把库判成 0 条（建库中卡死）。"""
    cat = catalog.Catalog()
    key = cat._scope_key(catalog.AGG_SCOPE, "ai_adult")
    cat._routes[key] = [{"source_id": "s1", "type_id": 1,
                         "type_name": "AI成人短剧", "pagecount": 0}]
    assert cat.available("ai_adult")
    assert cat.pagecount("ai_adult") == catalog.MAX_PAGES
    assert cat.total("ai_adult") == catalog.MAX_PAGES * catalog.PAGE_SIZE


def test_refresh_routes_builds_ai_adult_from_parent_category(monkeypatch, tmp_path):
    """父类 AI成人短剧 + 中性子类（都市/逆袭）必须建出 ai_adult 路由。"""
    monkeypatch.setattr(catalog, "_welfare_on", lambda: True)
    monkeypatch.setattr(catalog_routes, "_welfare_on", lambda: True)
    monkeypatch.setattr(catalog_defs, "_welfare_on", lambda: True)
    monkeypatch.setattr(catalog, "ROUTE_STATE", tmp_path / "catalog_routes.json")
    monkeypatch.setattr(catalog_routes, "ROUTE_STATE", tmp_path / "catalog_routes.json")

    async def fake_class_list(client, source):
        return [
            {"type_id": 100, "type_pid": 0, "type_name": "AI成人短剧"},
            {"type_id": 101, "type_pid": 100, "type_name": "都市"},
            {"type_id": 102, "type_pid": 100, "type_name": "逆袭"},
        ]

    async def fake_page(client, source, type_id, page, timeout=0):
        return ([{"vod_id": 1, "vod_name": "测试片", "vod_pic": "",
                  "vod_remarks": ""}], 0)

    monkeypatch.setattr(catalog, "_fetch_class_list", fake_class_list)
    monkeypatch.setattr(catalog_routes, "_fetch_class_list", fake_class_list)
    monkeypatch.setattr(catalog_defs, "_fetch_class_list", fake_class_list)
    monkeypatch.setattr(catalog, "_fetch_category_page", fake_page)
    monkeypatch.setattr(catalog_routes, "_fetch_category_page", fake_page)
    monkeypatch.setattr(catalog_defs, "_fetch_category_page", fake_page)

    sources = [{"id": "s1", "name": "测试源", "enabled": True,
                "api": "http://example.invalid/api.php/provide/vod/at/json"}]
    cat = catalog.Catalog()
    monkeypatch.setattr(cat, "_source_by_id", lambda sid: sources[0])
    asyncio.run(cat.refresh_routes(sources, force=True))

    assert cat.available("ai_adult")
    assert cat.total("ai_adult") == catalog.MAX_PAGES * catalog.PAGE_SIZE
    leaves = [cl for cl in cat._classes["s1"] if cl["cat"] == "ai_adult"]
    assert {cl["type_name"] for cl in leaves} == {"都市", "逆袭"}


def test_banned_categories_not_resurrected_by_parent(monkeypatch):
    """父类继承不得复活黑名单/红线类目（乱伦/SM/男同…）。"""
    _welfare(monkeypatch, True)
    parents = {"100": "ai_adult", "200": "adult"}
    for name in ("乱伦原创", "SM重口", "男同GAY", "母子乱伦", "成人动漫"):
        assert catalog.resolve_leaf_cat(name, "100", parents, True) is None, name
        assert catalog.resolve_leaf_cat(name, "200", parents, True) is None, name
        assert catalog.welfare_cat_hit(name) is None, name


def test_libfilter_ai_adult_case_insensitive_route(monkeypatch):
    """brief 的 type_name 是 AI/ai 混写时，route_cat=ai_adult 不能被改写成 tv。"""
    _welfare(monkeypatch, True)
    for typ in ("Ai成人", "AI成人短剧"):
        keys = libfilter.brief_lib_keys({"type_name": typ,
                                         "catalog_route": {"cat": "ai_adult"}})
        assert "catalog:ai_adult" in keys, (typ, keys)
        assert "catalog:tv" not in keys, (typ, keys)


def test_ai_shortdrama_plain_not_ai_adult(monkeypatch):
    """真机误分类：裸 AI短剧 是普通短剧，不得进 ai_adult。"""
    _welfare(monkeypatch, True)
    for name in ("AI短剧", "ai短剧", "AI 短剧", "AI伦理", "AI伦理短剧"):
        assert catalog.welfare_cat_hit(name) != "ai_adult", name
        assert catalog.classify_source_class(name, True) != "ai_adult", name
    assert catalog.classify("AI短剧") == "shortdrama"
    # 显式成人词仍命中
    assert catalog.welfare_cat_hit("AI成人短剧") == "ai_adult"
    assert catalog.welfare_cat_hit("成人短剧") == "ai_adult"


def test_parent_ai_shortdrama_children_not_inherited(monkeypatch):
    """父类 AI短剧 下的普通叶子（都市/逆袭）不得继承进 ai_adult。"""
    _welfare(monkeypatch, True)
    parent_cat = {"100": catalog.classify_source_class("AI短剧", True)}
    assert parent_cat["100"] == "shortdrama"
    for child in ("都市", "逆袭", "精选"):
        assert catalog.resolve_leaf_cat(child, "100", parent_cat, True,
                                        set()) != "ai_adult"


def test_explicit_ai_adult_parent_children_inherit(monkeypatch):
    """显式 AI成人短剧 父类下带常规词的子类必须继承（建库根因）。

    子类名常是「都市短剧/AI漫剧/精选短剧」，classify 先判会整棵
    子树抢进短剧/ai_comic，ai_adult 0 叶子。父类名本身命中显式
    成人词时以父类结构为准；「AI短剧」父类不显式命中、不继承，
    普通短剧误分类防线不变（见 test_parent_ai_shortdrama_*）。
    """
    _welfare(monkeypatch, True)
    parents = {"100": "ai_adult", "200": "adult"}
    for child in ("都市短剧", "AI漫剧", "精选短剧", "国产剧", "都市"):
        assert catalog.resolve_leaf_cat(child, "100", parents, True,
                                        {"100"}) == "ai_adult", child
    # 非显式（不在 explicit 集合）的 ai_adult 父类不覆盖常规判定
    assert catalog.resolve_leaf_cat("都市短剧", "100", parents, True,
                                    set()) == "shortdrama"
    # 其他福利父类仍不染指能判出常规分类的子类
    assert catalog.resolve_leaf_cat("国产剧", "200", parents, True,
                                    {"200"}) != "adult"
    # 子类显式命中其他福利库时仍以子类为准
    assert catalog.resolve_leaf_cat("日韩成人", "100", parents, True,
                                    {"100"}) == "jp_adult"


def test_ai_adult_explicit_variants(monkeypatch):
    """显式成人变体：标点分隔/繁体/倒序/18禁/AI成人动漫不被黑名单误杀。"""
    _welfare(monkeypatch, True)
    for name in ("AI·成人短剧", "AI-成人", "AI/成人短剧", "成人短劇",
                 "成人AI短剧", "AI18禁短剧", "AI成人动漫", "AI成人向"):
        assert catalog.classify_source_class(name, True) == "ai_adult", name
    # 裸词仍不进
    for name in ("AI短剧", "AI伦理短剧", "擦边短剧", "AI漫剧"):
        assert catalog.welfare_cat_hit(name) != "ai_adult", name


# ---------------------------------------------------------------------------
# 真机 2026-12-16：114 CMS 源全启用，ai_adult leaves=0/routes=0，
# near-miss 只有 AI漫剧/AI短剧/ai短剧/擦边短剧/伦理片/三级伦理/成人黄剧等。
# 修复：成人黄剧补进显式词表；无/少显式路由时候选叶子派生路由逐条过滤。
# ---------------------------------------------------------------------------

def test_adult_huangju_explicit_from_real_log(monkeypatch):
    """日志真实类名「成人黄剧」是显式成人短剧，整类进 ai_adult。"""
    _welfare(monkeypatch, True)
    assert catalog.classify_source_class("成人黄剧", True) == "ai_adult"
    assert catalog.classify_source_class("成人黃劇", True) == "ai_adult"
    # 日志里同为 near-miss 的成人综艺/笑话/头条不是短剧，不进 ai_adult
    for name in ("成人综艺", "成人笑话", "成人头条", "三级伦理", "伦理片"):
        assert catalog.welfare_cat_hit(name) != "ai_adult", name
    _welfare(monkeypatch, False)
    assert catalog.classify_source_class("成人黄剧", True) is None
    # schema bump 强制旧路由/dense 作废重建
    assert catalog.CATALOG_SCHEMA_VERSION >= 6


def test_derived_item_signal_filtering():
    """候选条目逐条过滤：普通条目不进，成人信号条目进。"""
    ordinary = ("总裁的娇妻逆袭", "重生之都市王者", "乡村爱情故事",
                "学霸的逆袭人生", "战神归来", "都市神医")
    for title in ordinary:
        assert not catalog._ai_adult_item_pass(title, "完结", "AI短剧"), title
        assert not catalog._ai_adult_item_pass(title, "完结", "擦边短剧"), title
    # 强信号单独过关（标题或备注）
    assert catalog._ai_adult_item_pass("成人情色短剧", "", "AI短剧")
    assert catalog._ai_adult_item_pass("深夜剧场", "18禁", "AI漫剧")
    # 弱信号：AI短剧须两个不同弱词，单个不进（普通短剧也常见）
    assert not catalog._ai_adult_item_pass("性感秘书", "", "AI短剧")
    assert catalog._ai_adult_item_pass("性感人妻的诱惑", "", "AI短剧")
    assert catalog._ai_adult_item_pass("黑丝女仆的秘密", "", "AI漫剧")
    # 擦边叶子有先验：一个弱信号即可，但无信号普通标题仍不进
    assert catalog._ai_adult_item_pass("性感秘书", "", "擦边短剧")
    assert not catalog._ai_adult_item_pass("总裁的娇妻", "", "擦边短剧")
    # 红线永不过关，哪怕带强信号
    assert not catalog._ai_adult_item_pass("成人换脸短剧", "", "擦边短剧")


def _vod(vid, name, remarks=""):
    return {"vod_id": vid, "vod_name": name, "vod_pic": "",
            "vod_remarks": remarks, "vod_play_from": "线路1",
            "vod_play_url": f"第1集$http://example.invalid/{vid}.m3u8"}


def test_briefs_from_vods_filters_derived_route_only(monkeypatch):
    """_briefs_from_vods：派生路由逐条过滤，显式路由整类不滤。"""
    _welfare(monkeypatch, True)
    cat = catalog.Catalog()
    source = {"id": "s1", "api": "http://example.invalid/api.php/provide/vod/at/json"}
    vods = [_vod(1, "总裁的娇妻逆袭"), _vod(2, "性感人妻的诱惑"),
            _vod(3, "成人情色短剧"), _vod(4, "重生之都市王者")]
    derived = {"source_id": "s1", "type_id": 11, "type_name": "AI短剧",
               "derived": True, "derived_from": "AI短剧"}
    briefs = cat._briefs_from_vods(vods, source, derived,
                                   catalog.AGG_SCOPE, "ai_adult")
    assert [b["title"] for b in briefs] == ["性感人妻的诱惑", "成人情色短剧"]
    explicit = {"source_id": "s1", "type_id": 12, "type_name": "成人黄剧"}
    briefs = cat._briefs_from_vods(vods, source, explicit,
                                   catalog.AGG_SCOPE, "ai_adult")
    assert len(briefs) == 4


def _refresh_cat(monkeypatch, tmp_path, classes, pages):
    """pages: type_id -> (vods, pagecount)；返回 (cat, sources)。"""
    monkeypatch.setattr(catalog, "_welfare_on", lambda: True)
    monkeypatch.setattr(catalog_routes, "_welfare_on", lambda: True)
    monkeypatch.setattr(catalog_defs, "_welfare_on", lambda: True)
    monkeypatch.setattr(catalog, "ROUTE_STATE", tmp_path / "catalog_routes.json")
    monkeypatch.setattr(catalog_routes, "ROUTE_STATE", tmp_path / "catalog_routes.json")

    async def fake_class_list(client, source):
        return classes

    async def fake_page(client, source, type_id, page, timeout=0):
        return pages.get(type_id, ([], 0))

    monkeypatch.setattr(catalog, "_fetch_class_list", fake_class_list)
    monkeypatch.setattr(catalog_routes, "_fetch_class_list", fake_class_list)
    monkeypatch.setattr(catalog_defs, "_fetch_class_list", fake_class_list)
    monkeypatch.setattr(catalog, "_fetch_category_page", fake_page)
    monkeypatch.setattr(catalog_routes, "_fetch_category_page", fake_page)
    monkeypatch.setattr(catalog_defs, "_fetch_category_page", fake_page)
    sources = [{"id": "s1", "name": "测试源", "enabled": True, "adult": True,
                "api": "http://example.invalid/api.php/provide/vod/at/json"}]
    cat = catalog.Catalog()
    cat._dense.clear()
    monkeypatch.setattr(cat, "_source_by_id", lambda sid: sources[0])
    monkeypatch.setattr(cat, "standalone_scopes", lambda: [])
    asyncio.run(cat.refresh_routes(sources, force=True))
    return cat, sources


_AI_PAGE = ([_vod(1, "成人情色短剧"), _vod(2, "性感人妻的诱惑"),
             _vod(3, "午夜禁忌之恋"), _vod(4, "黑丝女仆的秘密"),
             _vod(5, "总裁的娇妻"), _vod(6, "重生逆袭王者"),
             _vod(7, "都市神医"), _vod(8, "乡村爱情故事"),
             _vod(9, "学霸的逆袭"), _vod(10, "战神归来")], 50)
_CABIAN_PAGE = ([_vod(21, "性感秘书"), _vod(22, "人妻的秘密"),
                 _vod(23, "少妇的烦恼"), _vod(24, "总裁的娇妻"),
                 _vod(25, "重生逆袭王者"), _vod(26, "都市神医"),
                 _vod(27, "乡村爱情故事"), _vod(28, "学霸的逆袭"),
                 _vod(29, "战神归来"), _vod(30, "豪门千金")], 30)


def test_refresh_builds_derived_route_without_explicit_leaf(monkeypatch, tmp_path):
    """无显式叶子：候选第一页命中足够才建派生路由，total 不报虚数。"""
    classes = [{"type_id": 11, "type_pid": 0, "type_name": "AI短剧"},
               {"type_id": 12, "type_pid": 0, "type_name": "擦边短剧"}]
    cat, _sources = _refresh_cat(monkeypatch, tmp_path, classes,
                                 {11: _AI_PAGE, 12: _CABIAN_PAGE})
    # 候选叶子原归属不变，ai_adult 叶子仍为 0
    assert {cl["type_name"]: cl["cat"] for cl in cat._classes["s1"]} == {
        "AI短剧": "shortdrama", "擦边短剧": "adult"}
    assert cat.available("ai_adult")
    routes = cat._routes[cat._scope_key(catalog.AGG_SCOPE, "ai_adult")]
    assert len(routes) == 2 and all(r.get("derived") for r in routes)
    # 命中多的排前面；total 按命中率折算（50页×20×4/10=400），
    # 不是候选整类 50×20=1000 的虚数
    assert routes[0]["derived_from"] == "AI短剧"
    assert routes[0]["derived_hits"] == 4
    assert routes[0]["derived_sample"] == 10
    assert cat.total("ai_adult") == 400
    assert cat.status()["categories"]["ai_adult"]["pagecount"] == 20
    # 派生路由落盘（derived/est_total 随路由 JSON 持久化）
    import json
    raw = json.loads((tmp_path / "catalog_routes.json").read_text())
    saved = raw["routes"][cat._scope_key(catalog.AGG_SCOPE, "ai_adult")]
    assert saved[0]["derived"] is True and saved[0]["est_total"] == 400


def test_refresh_explicit_leaf_takes_priority_over_derived(monkeypatch, tmp_path):
    """显式叶子优先：成人黄剧路由排在派生路由前面，total 按显式算。"""
    classes = [{"type_id": 10, "type_pid": 0, "type_name": "成人黄剧"},
               {"type_id": 11, "type_pid": 0, "type_name": "AI短剧"}]
    explicit_page = ([_vod(1, "普通标题一"), _vod(2, "普通标题二")], 7)
    cat, _sources = _refresh_cat(monkeypatch, tmp_path, classes,
                                 {10: explicit_page, 11: _AI_PAGE})
    routes = cat._routes[cat._scope_key(catalog.AGG_SCOPE, "ai_adult")]
    assert routes[0]["type_name"] == "成人黄剧"
    assert not routes[0].get("derived")
    assert any(r.get("derived") for r in routes[1:])
    assert cat.total("ai_adult") == 7 * catalog.PAGE_SIZE


def test_refresh_candidate_insufficient_hits_no_derived_route(monkeypatch, tmp_path):
    """候选命中不足（普通条目为主）：不建派生路由，不整类误收。"""
    classes = [{"type_id": 11, "type_pid": 0, "type_name": "AI短剧"}]
    page = ([_vod(1, "成人情色短剧")] +
            [_vod(i, f"总裁的娇妻{i}") for i in range(2, 11)], 50)
    cat, _sources = _refresh_cat(monkeypatch, tmp_path, classes, {11: page})
    routes = cat._routes.get(cat._scope_key(catalog.AGG_SCOPE, "ai_adult")) or []
    assert routes == []
    assert not cat.available("ai_adult")
    assert cat.total("ai_adult") == 0


def test_derived_route_retained_on_probe_failure(monkeypatch, tmp_path):
    """派生路由保留：下轮候选探测失败时旧派生路由不被清空。"""
    classes = [{"type_id": 11, "type_pid": 0, "type_name": "AI短剧"}]
    cat, sources = _refresh_cat(monkeypatch, tmp_path, classes, {11: _AI_PAGE})
    key = cat._scope_key(catalog.AGG_SCOPE, "ai_adult")
    assert cat._routes[key][0].get("derived")

    async def empty_page(client, source, type_id, page, timeout=0):
        return [], 0

    monkeypatch.setattr(catalog, "_fetch_category_page", empty_page)
    monkeypatch.setattr(catalog_routes, "_fetch_category_page", empty_page)
    monkeypatch.setattr(catalog_defs, "_fetch_category_page", empty_page)
    asyncio.run(cat.refresh_routes(sources, force=True))
    assert cat._routes[key][0].get("derived")
    assert cat.available("ai_adult")
