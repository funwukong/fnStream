"""搜索 top-k 截断前置 + Store 启动懒加载回归。

top-k 语义钉死：与旧实现全量排序后切片逐条一致（含年份/类型/
别名/覆盖率档与同分下标序）。懒加载钉死：构造不读盘、首次访问
载入不丢数据、并发单飞、赋值取消待载入、clear 不复活、损坏降级。
"""
import json
import random
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import search_rank as sr
import store as storemod


# ---------- top-k 等价性 ----------

def _fuzz_briefs(n=3000):
    rng = random.Random(20261221)
    words = ["爱情", "剧名", "狂飙", "庆余年", "龙门", "飞甲", "季节",
             "漫长", "城市", "之城", "外传", "第二季", "妈妈", "故事",
             "传奇", "江湖", "夜话", ""]
    types = ["国产剧", "电影", "动漫", "综艺", "纪录片", "短剧", ""]
    briefs = []
    for i in range(n):
        title = "".join(rng.choice(words)
                        for _ in range(rng.randint(1, 4))) or "无题"
        if rng.random() < 0.05:
            title = ""
        briefs.append({
            "guid": f"g{i}", "title": title,
            "alias": "".join(rng.choice(words)
                             for _ in range(rng.randint(0, 2))),
            "year": rng.choice(["", "2019", "2024", 2024, 0]),
            "type_name": rng.choice(types),
            "lines": ({str(j): [] for j in range(rng.randint(0, 7))}
                      if rng.random() < 0.9 else "x"),
        })
    return briefs


def test_topk_matches_full_rank_slice():
    briefs = _fuzz_briefs()
    idx = sr.TitleIndex(briefs)
    kws = ["爱情", "剧名", "狂飙之城", "庆余年第二季", "龙门飞甲2024",
           "爱情故事传奇江湖", "妈妈妈妈", "剧", "不存在", "爱情 电视剧",
           "狂飙 电影", "季节2024 动漫", "", "  ", "爱情剧名故事传奇",
           "漫长的季节"]
    for kw in kws:
        full = [b["guid"] for b in sr.rank(briefs, kw)]
        assert [b["guid"] for b in idx.search(kw)] == full, kw
        for limit in (0, 1, 5, 40, 500, 10000):
            exp = full[:limit]
            assert [b["guid"] for b in idx.search_topk(kw, limit)] == exp, \
                (kw, limit)
            assert [b["guid"] for b in idx.search(kw, limit=limit)] == exp
            assert [b["guid"] for b in sr.rank_topk(briefs, kw, limit)] == exp
            assert [b["guid"] for b in sr.rank(briefs, kw, limit=limit)] == exp


def test_topk_coverage_candidate_missing_smallest_gram():
    # 覆盖率档候选缺最小 posting 的 gram 时走补扫段：gram 数 >=4
    # 缺一个覆盖率仍 >=0.7，不能漏。
    briefs = [{"guid": "a", "title": "abx", "lines": {}},
              {"guid": "b", "title": "bcdefghij", "lines": {}},
              {"guid": "c", "title": "abcdefghij", "lines": {}}]
    idx = sr.TitleIndex(briefs)
    exp = [b["guid"] for b in sr.rank(briefs, "abcdefghij")]
    assert exp == ["c", "b"]
    assert [b["guid"] for b in idx.search_topk("abcdefghij", 40)] == exp
    assert [b["guid"] for b in idx.search_topk("abcdefghij", 1)] == ["c"]


def test_topk_common_word_exact_at_end_not_pruned():
    # 常见词全命中 + 精确命中散布在尾部：早停不能把精确档剪掉。
    briefs = [{"guid": f"g{i}", "title": f"剧名甲{i}", "lines": {"a": []}}
              for i in range(5000)]
    briefs.append({"guid": "exact", "title": "剧名", "lines": {}})
    idx = sr.TitleIndex(briefs)
    got = idx.search_topk("剧名", 40)
    assert got[0]["guid"] == "exact"
    assert [b["guid"] for b in got] == \
        [b["guid"] for b in sr.rank(briefs, "剧名")[:40]]


def test_topk_limit_zero_and_empty_keyword():
    briefs = [{"guid": "1", "title": "狂飙", "lines": {}}]
    idx = sr.TitleIndex(briefs)
    assert idx.search_topk("狂飙", 0) == []
    assert sr.rank_topk(briefs, "狂飙", 0) == []
    assert idx.search_topk("", 5) == briefs
    assert sr.rank_topk(briefs, "", 0) == []


# ---------- Store 懒加载 ----------

def _brief(guid, title="T"):
    return {"guid": guid, "title": title, "year": "2024",
            "lines": {"A": [{"title": "第1集", "url": "http://x/1.m3u8",
                             "direct": True, "headers": {}}]}}


def _store_with_disk(tmp_path, monkeypatch, guids=("g1", "g2")):
    monkeypatch.setattr(storemod, "_STATE", tmp_path / "titles.json")
    (tmp_path / "titles.json").write_text(json.dumps(
        {"titles": {g: _brief(g, f"片{g}") for g in guids},
         "orig": {g: f"cms:{g}" for g in guids}}, ensure_ascii=False),
        encoding="utf-8")
    return storemod.Store()


def test_store_construct_does_not_load(tmp_path, monkeypatch):
    s = _store_with_disk(tmp_path, monkeypatch)
    assert not s.is_loaded
    assert s.titles_version == 0
    # 首次访问触发载入，数据完整（含索引可解析）
    assert set(s._titles) == {"g1", "g2"}
    assert s.is_loaded
    assert s.get_title_by_guid("g1")["title"] == "片g1"
    assert s.resolve_media_guid(storemod.media_guid("g1")) is not None
    assert s.titles_version >= 1


def test_store_write_before_first_access_keeps_disk_data(
        tmp_path, monkeypatch):
    s = _store_with_disk(tmp_path, monkeypatch)
    s.remember_merged([_brief("g3", "新片")])
    assert set(s._titles) == {"g1", "g2", "g3"}


def test_store_concurrent_first_access_single_load(tmp_path, monkeypatch):
    s = _store_with_disk(tmp_path, monkeypatch)
    calls = []
    orig_load = s._load

    def slow_load():
        calls.append(1)
        time.sleep(0.05)
        orig_load()

    s._load = slow_load
    results = []

    def reader():
        results.append(sorted(s._titles))

    threads = [threading.Thread(target=reader) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5)
    assert calls == [1]
    assert results == [["g1", "g2"]] * 8


def test_store_background_load(tmp_path, monkeypatch):
    s = _store_with_disk(tmp_path, monkeypatch)
    assert s.start_background_load() is True
    assert set(s._titles) == {"g1", "g2"}   # 访问等待后台载入
    assert s.start_background_load() is False


def test_store_assignment_cancels_pending_load(tmp_path, monkeypatch):
    s = _store_with_disk(tmp_path, monkeypatch)
    s._titles = {}
    s._ep_index = {}
    assert s.is_loaded
    assert s._titles == {}          # 磁盘数据不复活覆盖赋值
    assert s.get_title_by_guid("g1") is None


def test_store_clear_all_before_load_no_resurrect(tmp_path, monkeypatch):
    s = _store_with_disk(tmp_path, monkeypatch)
    s.clear_all()
    assert s._titles == {}
    assert not (tmp_path / "titles.db").exists()
    assert not (tmp_path / "titles.json").exists()


def test_store_corrupt_db_degrades_empty(tmp_path, monkeypatch):
    monkeypatch.setattr(storemod, "_STATE", tmp_path / "titles.json")
    (tmp_path / "titles.db").write_bytes(b"not a sqlite db" * 100)
    s = storemod.Store()
    assert not s.is_loaded
    assert s._titles == {}
    assert s.is_loaded
    # 降级后可正常写入
    s.remember_merged([_brief("g9")])
    assert "g9" in s._titles


def test_store_trim_and_flush_do_not_force_load(tmp_path, monkeypatch):
    s = _store_with_disk(tmp_path, monkeypatch)
    out = s.trim_memory(2)
    assert out["titles_pruned"] == 0
    assert not s.is_loaded
    assert s.flush() is True
    assert not s.is_loaded
    s.close()
    assert not s.is_loaded
    # 之后仍可载入（close 未清数据）
    assert set(s._titles) == {"g1", "g2"}


def test_search_titles_partial_cap_semantics(tmp_path, monkeypatch):
    monkeypatch.setattr(storemod, "_STATE", tmp_path / "titles.json")
    s = storemod.Store()
    briefs = [_brief(f"p{i}", f"大剧名{i}") for i in range(100)]
    briefs.append(_brief("exact", "剧名"))
    s.remember_merged(briefs)
    got = s.search_titles("剧名", limit=10)
    assert len(got) == 10
    assert got[0]["guid"] == "exact"
    assert [b["guid"] for b in got[1:]] == [f"p{i}" for i in range(9)]
