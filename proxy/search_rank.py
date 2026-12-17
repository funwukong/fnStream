"""搜索精准化：查询理解 + 加权打分排序。纯函数，无网络。"""
from __future__ import annotations

import re

_T2S = str.maketrans({"龍": "龙", "門": "门", "國": "国", "愛": "爱", "夢": "梦", "戰": "战", "俠": "侠", "劍": "剑", "風": "风", "雲": "云", "傳": "传", "說": "说", "記": "记", "劇": "剧", "場": "场", "電": "电", "視": "视", "動": "动", "畫": "画", "樂": "乐", "歸": "归", "鄉": "乡", "離": "离", "別": "别", "見": "见", "聽": "听", "聲": "声", "這": "这", "個": "个", "們": "们", "為": "为", "與": "与", "對": "对", "時": "时", "間": "间", "開": "开", "關": "关", "雙": "双", "飛": "飞", "鳥": "鸟", "魚": "鱼", "馬": "马", "車": "车", "書": "书", "語": "语", "話": "话", "頭": "头", "長": "长", "麼": "么", "無": "无", "萬": "万", "億": "亿", "歲": "岁", "島": "岛", "灣": "湾", "臺": "台", "廣": "广"})
_SUFFIX = ("国语", "中字", "高清", "蓝光", "完整版", "未删减", "4k", "1080p", "720p")
_TYPES = ("电影", "电视剧", "动漫", "综艺", "纪录片", "短剧")


def to_simplified(t):
    return (t or "").translate(_T2S)


def norm(t):
    t = to_simplified((t or "").strip().lower())
    t = re.sub(r"[\s·・:：,，.。!！?？'’\"\-—_()（）\[\]【】]+", "", t)
    t = re.sub(r"(19|20)\d{2}$", "", t)
    for w in _SUFFIX:
        if t.endswith(w):
            t = t[:-len(w)]
    return t


def parse_query(keyword):
    kw = to_simplified((keyword or "").strip())
    year = ""
    m = re.search(r"(19|20)\d{2}", kw)
    if m:
        year = m.group(0)
        kw = kw.replace(year, " ")
    kw = kw.rstrip()
    typ = ""
    for w in _TYPES:
        if kw.endswith(w) and len(kw) > len(w):
            typ = w
            kw = kw[:-len(w)]
            break
    for w in _SUFFIX:
        kw = kw.replace(w, " ")
    text = re.sub(r"\s+", " ", kw).strip()
    return {"text": text or (keyword or "").strip(), "year": year, "type": typ}


def _score_parsed(brief, query, nk, year="", grams=None):
    """score 的预计算版：query 解析与 nk 规范化由调用方算一次复用。

    rank 对每条 brief 调 score 时，旧实现每条都重跑 parse_query +
    norm(keyword)（正则多趟），brief 多时是纯浪费；口径与 score 一致。
    """
    year = year or query["year"]
    nt = norm(str(brief.get("title") or ""))
    if not nt or not nk:
        return 0
    if nt == nk:
        s = 1000
    elif nt.startswith(nk):
        s = 800
    elif nk in nt:
        s = 700
    elif nk in norm(str(brief.get("alias") or "")):
        s = 600
    else:
        if grams is None:
            grams = {nk[index:index + 2] for index in range(len(nk) - 1)}
        hits = sum(gram in nt for gram in grams)
        coverage = hits / max(1, len(grams))
        if len(grams) < 2 or coverage < 0.7:
            return 0
        s = 300 + int(coverage * 100)
    if year and str(brief.get("year") or "") == year:
        s += 30
    elif year and brief.get("year"):
        s -= 40
    query_type = query.get("type")
    result_type = str(brief.get("type_name") or "")
    type_matches = {"电影": "电影", "电视剧": "电视剧", "动漫": "动漫",
                    "综艺": "综艺", "纪录片": "纪录片", "短剧": "短剧"}
    if query_type:
        if type_matches[query_type] in result_type:
            s += 20
        else:
            s -= 60
    lines = brief.get("lines") or {}
    s += min(4, len(lines) if isinstance(lines, dict) else 0)
    return s


def score(brief, keyword, year=""):
    query = parse_query(keyword)
    return _score_parsed(brief, query, norm(query["text"]), year)


def rank(briefs, keyword):
    if not str(keyword or "").strip():
        return list(briefs)
    query = parse_query(keyword)
    nk = norm(query["text"])
    grams = {nk[index:index + 2] for index in range(len(nk) - 1)}
    ranked = [(_score_parsed(brief, query, nk, grams=grams), index, brief)
              for index, brief in enumerate(briefs)]
    return [brief for relevance, _, brief in sorted(
        ranked, key=lambda item: (-item[0], item[1])) if relevance > 0]


def exact_key(keyword):
    """同名判定键：查询解析 + 规范化只算一次，供增量判定复用。"""
    return norm(parse_query(keyword)["text"])


def has_exact(titles, keyword):
    nk = exact_key(keyword)
    for t in titles:
        title = t.get("title") if isinstance(t, dict) else getattr(t, "title", "")
        if norm(str(title or "")) == nk:
            return True
    return False
