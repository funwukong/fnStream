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


def score(brief, keyword, year=""):
    nt = norm(str(brief.get("title") or ""))
    nk = norm(keyword)
    if not nt or not nk:
        return 0
    if nt == nk:
        s = 100
    elif nt.startswith(nk):
        s = 80
    elif nk in nt:
        s = 60
    elif nk in norm(str(brief.get("alias") or "")):
        s = 50
    else:
        hit = sum(1 for ch in set(nk) if ch in nt)
        s = int(30 * hit / max(1, len(set(nk)))) if hit else 0
    if year and str(brief.get("year") or "") == year:
        s += 15
    lines = brief.get("lines") or {}
    s += min(10, len(lines) if isinstance(lines, dict) else 0)
    return s


def rank(briefs, keyword):
    q = parse_query(keyword)
    return sorted(briefs, key=lambda b: -score(b, q["text"], q["year"]))


def has_exact(titles, keyword):
    nk = norm(parse_query(keyword)["text"])
    for t in titles:
        title = t.get("title") if isinstance(t, dict) else getattr(t, "title", "")
        if norm(str(title or "")) == nk:
            return True
    return False


def match_rank(title, keyword):
    nt, nk = norm(title), norm(keyword)
    if not nt or not nk:
        return 2
    if nt == nk:
        return 0
    return 1 if nk in nt else 2
