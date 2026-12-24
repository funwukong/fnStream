"""search_rank 专用回归：查询理解（年份/类型/后缀剥离、繁简转换）+
加权打分排序。纯函数模块，全部用例无网络、无状态。

背景：v1.3.1 新增 proxy/search_rank.py 时没有专用测试，排序又是用户
最能感知的质量面；这里把当前预期行为钉死，后续改规则先跑这份。

口径（2026-12-16 入库时对齐现行实现，与 test_search_exact_match.py
的 search_rank 用例一致）：精确 1000 / 前缀 800 / 包含 700 / 别名 600 /
双字组覆盖率 >=0.7 的部分匹配 300+覆盖率*100，其余 0 分；年份命中
+30、不符 -40；线路加分封顶 4。rank 只保留 >0 分结果（无关结果
直接滤掉，不再排在队尾）。
"""
import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import search_rank as sr


# ---------- norm ----------

def test_norm_traditional_to_simplified():
    assert sr.norm("龍門飛甲") == "龙门飞甲"
    assert sr.norm("劍來") == "剑來"  # 來不在映射表内，保持原样不报错


def test_norm_strips_punctuation_space_and_case():
    assert sr.norm(" 龙门·飞甲：第一部 ") == "龙门飞甲第一部"
    assert sr.norm("Avatar: The Way") == "avatartheway"


def test_norm_strips_trailing_year_and_suffix():
    assert sr.norm("龙门飞甲2024") == "龙门飞甲"
    assert sr.norm("龙门飞甲国语") == "龙门飞甲"
    assert sr.norm("龙门飞甲蓝光") == "龙门飞甲"


def test_norm_empty():
    assert sr.norm("") == ""
    assert sr.norm(None) == ""


# ---------- parse_query ----------

def test_parse_query_extracts_year_and_type():
    q = sr.parse_query("龙门飞甲 2024 电视剧")
    assert q == {"text": "龙门飞甲", "year": "2024", "type": "电视剧"}


def test_parse_query_type_only_when_not_whole_query():
    # 只搜「电影」本身时不能把 text 剥空
    q = sr.parse_query("电影")
    assert q["text"] == "电影" and q["type"] == ""


def test_parse_query_strips_suffix_words():
    assert sr.parse_query("龙门飞甲 国语 高清")["text"] == "龙门飞甲"
    assert sr.parse_query("龙门飞甲1080p")["text"] == "龙门飞甲"


def test_parse_query_all_suffix_falls_back_to_original():
    # 全是后缀词时回退到原始输入，避免空查询
    assert sr.parse_query("高清国语")["text"] == "高清国语"


def test_parse_query_year_in_middle():
    q = sr.parse_query("2024龙门飞甲")
    assert q["year"] == "2024" and q["text"] == "龙门飞甲"


# ---------- score ----------

def test_score_exact_prefix_contains_alias_ordering():
    assert sr.score({"title": "庆余年"}, "庆余年") == 1000
    assert sr.score({"title": "庆余年第二季"}, "庆余年") == 800
    assert sr.score({"title": "大庆余年"}, "庆余年") == 700
    assert sr.score({"title": "某某传", "alias": "庆余年"}, "庆余年") == 600


def test_score_char_overlap_partial():
    # 双字组覆盖率 >=0.7 才给部分匹配分：庆余年第二（4/5 组命中）
    assert sr.score({"title": "庆余年第二"}, "庆余年第二季") == 380
    # 覆盖率不足（庆余 只命中 1/2 组）判无关，0 分被 rank 滤掉
    assert sr.score({"title": "庆余"}, "庆余年") == 0


def test_score_no_match_and_empty():
    assert sr.score({"title": "西游记"}, "庆余年") == 0
    assert sr.score({"title": ""}, "庆余年") == 0
    assert sr.score({"title": "庆余年"}, "") == 0


def test_score_year_boost_and_lines_cap():
    brief = {"title": "庆余年", "year": "2024",
             "lines": {str(i): 1 for i in range(20)}}
    # 精确 1000 + 年份命中 30 + 线路加分封顶 4
    assert sr.score(brief, "庆余年", "2024") == 1034
    # 年份不符 -40，线路仍封顶 4
    assert sr.score(brief, "庆余年", "2019") == 964
    assert sr.score({"title": "庆余年", "lines": "不是dict"}, "庆余年") == 1000


def test_score_traditional_title_matches_simplified_query():
    assert sr.score({"title": "龍門飛甲"}, "龙门飞甲") == 1000


# ---------- rank / has_exact ----------

def test_rank_exact_first_then_prefix_then_contains():
    briefs = [{"title": "大庆余年"}, {"title": "庆余年第二季"},
              {"title": "庆余年"}, {"title": "西游记"}]
    got = [b["title"] for b in sr.rank(briefs, "庆余年")]
    # 0 分的无关结果（西游记）被滤掉，不排队尾
    assert got == ["庆余年", "庆余年第二季", "大庆余年"]


def test_rank_year_disambiguates_same_title():
    briefs = [{"title": "庆余年", "year": "2019"},
              {"title": "庆余年", "year": "2024"}]
    got = sr.rank(briefs, "庆余年2024")
    assert got[0]["year"] == "2024"


def test_rank_ties_keep_input_order():
    briefs = [{"title": "庆余年甲"}, {"title": "庆余年乙"}]
    got = [b["title"] for b in sr.rank(briefs, "庆余年")]
    assert got == ["庆余年甲", "庆余年乙"]


def test_has_exact_dict_and_object_titles():
    assert sr.has_exact([{"title": "庆余年"}], "庆余年 2024") is True
    assert sr.has_exact([SimpleNamespace(title="龍門飛甲")], "龙门飞甲") is True
    assert sr.has_exact([{"title": "庆余年第二季"}], "庆余年") is False
    assert sr.has_exact([], "庆余年") is False


def test_title_index_matches_rank():
    # 倒排索引候选生成必须与线性 rank 口径完全一致（含别名/覆盖率档）。
    import search_rank
    briefs = [
        {"guid": "1", "title": "狂飙", "year": "2023", "lines": {}},
        {"guid": "2", "title": "狂飙之城", "alias": "狂飙外传", "lines": {}},
        {"guid": "3", "title": "漫长的季节", "alias": "狂飙同款", "lines": {}},
        {"guid": "4", "title": "狂野飙车", "lines": {}},
        {"guid": "5", "title": "无关影片", "lines": {}},
        {"guid": "6", "title": "狂飙2023", "year": "2023", "lines": {}},
    ]
    idx = search_rank.TitleIndex(briefs)
    for kw in ["狂飙", "狂飙之城", "狂飙外传", "不存在", "狂", "狂飙2023"]:
        assert [b["guid"] for b in idx.search(kw)] == \
            [b["guid"] for b in search_rank.rank(briefs, kw)], kw
