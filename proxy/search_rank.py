"""搜索精准化：查询理解 + 加权打分排序。纯函数，无网络。"""
from __future__ import annotations

import heapq
import re
from functools import lru_cache

_T2S = str.maketrans({"龍": "龙", "門": "门", "國": "国", "愛": "爱", "夢": "梦", "戰": "战", "俠": "侠", "劍": "剑", "風": "风", "雲": "云", "傳": "传", "說": "说", "記": "记", "劇": "剧", "場": "场", "電": "电", "視": "视", "動": "动", "畫": "画", "樂": "乐", "歸": "归", "鄉": "乡", "離": "离", "別": "别", "見": "见", "聽": "听", "聲": "声", "這": "这", "個": "个", "們": "们", "為": "为", "與": "与", "對": "对", "時": "时", "間": "间", "開": "开", "關": "关", "雙": "双", "飛": "飞", "鳥": "鸟", "魚": "鱼", "馬": "马", "車": "车", "書": "书", "語": "语", "話": "话", "頭": "头", "長": "长", "麼": "么", "無": "无", "萬": "万", "億": "亿", "歲": "岁", "島": "岛", "灣": "湾", "臺": "台", "廣": "广"})
_SUFFIX = ("国语", "中字", "高清", "蓝光", "完整版", "未删减", "4k", "1080p", "720p")
_TYPES = ("电影", "电视剧", "动漫", "综艺", "纪录片", "短剧")


def to_simplified(t):
    return (t or "").translate(_T2S)


_PUNCT_RE = re.compile(r"[\s·・:：,，.。!！?？'’\"\-—_()（）\[\]【】]+")
_YEAR_TAIL_RE = re.compile(r"(19|20)\d{2}$")


@lru_cache(maxsize=65536)
def _norm_cached(t: str) -> str:
    t = to_simplified(t.strip().lower())
    t = _PUNCT_RE.sub("", t)
    t = _YEAR_TAIL_RE.sub("", t)
    if t.endswith(_SUFFIX):
        for w in _SUFFIX:
            if t.endswith(w):
                t = t[:-len(w)]
                break
    return t


def norm(t):
    # 标题规范化是 rank 的主要成本（基线测量占 73%）：同一标题在
    # 多次搜索间反复规范化。按标题字符串缓存（dense 常驻标题集
    # 有界，65536 条足够），正则预编译，口径与旧实现完全一致。
    return _norm_cached(t or "")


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


def rank(briefs, keyword, limit=None):
    if limit is not None:
        return rank_topk(briefs, keyword, limit)
    if not str(keyword or "").strip():
        return list(briefs)
    query = parse_query(keyword)
    nk = norm(query["text"])
    if not nk:
        return []
    grams = {nk[index:index + 2] for index in range(len(nk) - 1)}
    year = query["year"]
    query_type = query.get("type")
    type_matches = {"电影": "电影", "电视剧": "电视剧", "动漫": "动漫",
                    "综艺": "综艺", "纪录片": "纪录片", "短剧": "短剧"}
    want_type = type_matches.get(query_type) if query_type else None
    # 内联打分（口径与 _score_parsed 一致）：50k 条时逐条函数调用 +
    # genexpr 覆盖率是主要成本（基线后复测），拒绝路径只做缓存查
    # 规范化标题 + 子串判断，不进完整打分。
    ranked = []
    append = ranked.append
    for index, brief in enumerate(briefs):
        # brief 上预计算规范化标题（_nt，标题变更时按 _nt_for 失效）：
        # 常驻 dense 反复搜索时连缓存查找都省掉。
        title = str(brief.get("title") or "")
        nt = brief.get("_nt")
        if nt is None or brief.get("_nt_for") != title:
            nt = _norm_cached(title)
            brief["_nt"] = nt
            brief["_nt_for"] = title
        if not nt:
            continue
        if nt == nk:
            score_v = 1000
        elif nt.startswith(nk):
            score_v = 800
        elif nk in nt:
            score_v = 700
        elif brief.get("alias") and nk in _norm_cached(str(brief["alias"])):
            score_v = 600
        else:
            if len(grams) < 2:
                continue
            hits = 0
            for gram in grams:
                if gram in nt:
                    hits += 1
            coverage = hits / len(grams)
            if coverage < 0.7:
                continue
            score_v = 300 + int(coverage * 100)
        if year:
            if str(brief.get("year") or "") == year:
                score_v += 30
            elif brief.get("year"):
                score_v -= 40
        if want_type is not None:
            if want_type in str(brief.get("type_name") or ""):
                score_v += 20
            else:
                score_v -= 60
        lines = brief.get("lines") or {}
        if isinstance(lines, dict):
            score_v += min(4, len(lines))
        append((-score_v, index, brief))
    ranked.sort()
    return [brief for _neg, _index, brief in ranked]


def _adj_max(query) -> int:
    """单条 brief 在本查询下调整分（年份/类型/线路）的上界。

    top-k 剪枝用：某档位基础分 + _adj_max 仍进不了堆时，该候选
    不必再做更贵的档位判定（别名/覆盖率子串扫描）。
    """
    return ((30 if query["year"] else 0)
            + (20 if query.get("type") else 0) + 4)


def _heap_offer(heap, limit, score_v, index):
    """top-k 最小堆：堆顶是最差一条（分最低、同分下标最大）。

    排序口径与 rank 的 (-score, index) 一致：同分下标小者优先。
    """
    if len(heap) < limit:
        heapq.heappush(heap, (score_v, -index, index))
    elif score_v > heap[0][0] or (score_v == heap[0][0]
                                  and index < -heap[0][1]):
        heapq.heapreplace(heap, (score_v, -index, index))


def rank_topk(briefs, keyword, limit):
    """rank 的 top-k 版：只保留前 limit 条，语义与 rank(...)[:limit] 一致。

    一次性列表无索引，仍须线性扫；省的是全量排序与进不了堆的候选
    的别名/覆盖率判定（档位上界剪枝）。常驻集反复查走 TitleIndex。
    """
    limit = int(limit)
    if limit <= 0:
        return []
    if not str(keyword or "").strip():
        return list(briefs)[:limit]
    query = parse_query(keyword)
    nk = norm(query["text"])
    if not nk:
        return []
    grams = {nk[i:i + 2] for i in range(len(nk) - 1)}
    year = query["year"]
    want_type = query.get("type") or None
    adj_max = _adj_max(query)
    heap: list = []
    for index, brief in enumerate(briefs):
        title = str(brief.get("title") or "")
        nt = brief.get("_nt")
        if nt is None or brief.get("_nt_for") != title:
            nt = _norm_cached(title)
            brief["_nt"] = nt
            brief["_nt_for"] = title
        if not nt:
            continue
        if nt == nk:
            score_v = 1000
        elif nt.startswith(nk):
            score_v = 800
        else:
            # 剩余最高档（包含 700）都进不了堆时跳过子串判定。
            if len(heap) >= limit:
                thr, worst = heap[0][0], -heap[0][1]
                if 700 + adj_max < thr or (700 + adj_max == thr
                                           and index > worst):
                    continue
            if nk in nt:
                score_v = 700
            else:
                # 别名档（600）/覆盖率档（<=400）同理逐档剪枝，
                # 进不了堆就不做该档的子串判定。
                score_v = 0
                if brief.get("alias"):
                    pruned = False
                    if len(heap) >= limit:
                        thr, worst = heap[0][0], -heap[0][1]
                        pruned = (600 + adj_max < thr
                                  or (600 + adj_max == thr
                                      and index > worst))
                    if not pruned and nk in _norm_cached(
                            str(brief["alias"])):
                        score_v = 600
                if not score_v:
                    if len(grams) < 2:
                        continue
                    if len(heap) >= limit:
                        thr, worst = heap[0][0], -heap[0][1]
                        if 400 + adj_max < thr or (400 + adj_max == thr
                                                   and index > worst):
                            continue
                    hits = sum(1 for gram in grams if gram in nt)
                    coverage = hits / len(grams)
                    if coverage < 0.7:
                        continue
                    score_v = 300 + int(coverage * 100)
        if year:
            if str(brief.get("year") or "") == year:
                score_v += 30
            elif brief.get("year"):
                score_v -= 40
        if want_type is not None:
            if want_type in str(brief.get("type_name") or ""):
                score_v += 20
            else:
                score_v -= 60
        lines = brief.get("lines") or {}
        if isinstance(lines, dict):
            score_v += min(4, len(lines))
        _heap_offer(heap, limit, score_v, index)
    heap.sort(key=lambda e: (-e[0], e[2]))
    return [briefs[e[2]] for e in heap]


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


class TitleIndex:
    """标题 bigram 倒排索引：常驻 brief 集（dense）反复搜索用。

    rank() 对一次性列表线性扫描是对的（建索引成本≈扫描）；索引的
    价值在同一批 brief 被反复查——候选集从全量降到命中 bigram 的
    少量条目，再精确打分，口径与 rank 完全一致。
    候选生成覆盖全部得分路径：同名/开头/包含/别名都含 nk 的
    bigram，覆盖率档（>=0.7）至少命中一个 gram。

    快照语义：建索引时预计算规范化标题/别名/年份/类型/线路分，
    brief 原地变更后须重建索引才反映（catalog 按 dense 长度变化
    重建；postings 本来就是建时快照，top-k 与之一致）。
    """

    __slots__ = ("briefs", "_postings", "_nts", "_nas", "_years",
                 "_types", "_line_bonus", "_exact")

    def __init__(self, briefs):
        self.briefs = list(briefs)
        postings: dict[str, list[int]] = {}
        nts: list[str] = []
        nas: list[str] = []
        years: list[str] = []
        types: list[str] = []
        line_bonus: list[int] = []
        exact: dict[str, list[int]] = {}
        for index, brief in enumerate(self.briefs):
            title = str(brief.get("title") or "")
            nt = brief.get("_nt")
            if nt is None or brief.get("_nt_for") != title:
                nt = _norm_cached(title)
                brief["_nt"] = nt
                brief["_nt_for"] = title
            nts.append(nt)
            if nt:
                exact.setdefault(nt, []).append(index)
            grams = {nt[i:i + 2] for i in range(len(nt) - 1)}
            alias = brief.get("alias")
            na = _norm_cached(str(alias)) if alias else ""
            nas.append(na)
            if na:
                grams |= {na[i:i + 2] for i in range(len(na) - 1)}
            for gram in grams:
                postings.setdefault(gram, []).append(index)
            _y = brief.get("year")
            years.append(str(_y) if _y else "")
            types.append(str(brief.get("type_name") or ""))
            lines = brief.get("lines") or {}
            line_bonus.append(min(4, len(lines))
                              if isinstance(lines, dict) else 0)
        self._postings = postings
        self._nts = nts
        self._nas = nas
        self._years = years
        self._types = types
        self._line_bonus = line_bonus
        self._exact = exact

    def search(self, keyword, limit=None):
        if limit is not None:
            return self.search_topk(keyword, limit)
        if not str(keyword or "").strip():
            return list(self.briefs)
        query = parse_query(keyword)
        nk = norm(query["text"])
        if not nk:
            return []
        if len(nk) < 2:
            # 单字查询无 bigram，退回线性 rank（口径一致）。
            return rank(self.briefs, keyword)
        grams = {nk[i:i + 2] for i in range(len(nk) - 1)}
        candidates: set[int] = set()
        for gram in grams:
            candidates.update(self._postings.get(gram, ()))
        ranked = []
        for index in candidates:
            brief = self.briefs[index]
            score_v = _score_parsed(brief, query, nk, grams=grams)
            if score_v > 0:
                ranked.append((-score_v, index, brief))
        ranked.sort()
        return [brief for _neg, _index, brief in ranked]

    def search_topk(self, keyword, limit):
        """只取前 limit 条：截断前置，语义与 search(...)[:limit] 一致。

        旧路径先对全部候选打分排序再切片，常见词命中几万条时
        尾巴 60-85ms。这里三段剪枝，候选不必全打分：
        1) 精确桶先行（nt==nk 直接定位）；
        2) 其余 >=600 档（开头/包含/别名）必含 nk 的每个 gram，
           只扫最小 posting（下标升序），档位上界进不了堆的候选
           跳过子串判定；堆满且阈值达到剩余上界、后续下标又都
           大于堆内最差下标时整段早停（同分下标小者优先，后来者
           不可能替换）；
        3) 覆盖率档候选可能缺最小 gram，仅当 gram 数 >=4（缺一
           个覆盖率仍可 >=0.7）且堆未被更高档填满到覆盖率上界
           之上时才扫其余 posting 并集。
        """
        limit = int(limit)
        if limit <= 0:
            return []
        if not str(keyword or "").strip():
            return list(self.briefs)[:limit]
        query = parse_query(keyword)
        nk = norm(query["text"])
        if not nk:
            return []
        if len(nk) < 2:
            # 单字无 bigram：线性 top-k（堆+剪枝，口径一致）。
            return rank_topk(self.briefs, keyword, limit)
        grams = {nk[i:i + 2] for i in range(len(nk) - 1)}
        year = query["year"]
        want_type = query.get("type") or None
        adj_max = _adj_max(query)
        nts, nas = self._nts, self._nas
        years, types, line_bonus = self._years, self._types, self._line_bonus
        heap: list = []
        # 堆阈值缓存：堆满后 thr=堆顶分、worst=堆顶下标，只在
        # offer 真正入堆时刷新，热循环内联剪枝不走闭包调用。
        thr = None
        worst = -1

        def offer(base, index):
            nonlocal thr, worst
            score_v = base + line_bonus[index]
            if year:
                if years[index] == year:
                    score_v += 30
                elif years[index]:
                    score_v -= 40
            if want_type is not None:
                if want_type in types[index]:
                    score_v += 20
                else:
                    score_v -= 60
            if thr is not None and (score_v < thr or (
                    score_v == thr and index > worst)):
                return
            _heap_offer(heap, limit, score_v, index)
            if len(heap) >= limit:
                thr, worst = heap[0][0], -heap[0][1]

        def pruned(ub, index):
            """上界 ub 的候选是否已不可能进堆（堆满时）。"""
            return thr is not None and (
                ub < thr or (ub == thr and index > worst))

        # 1) 精确桶（下标升序；阈值饱和后早停）。
        exact_idx = self._exact.get(nk, ())
        exact_set = set(exact_idx)
        ub_exact = 1000 + adj_max
        for index in exact_idx:
            if thr is not None and (ub_exact < thr or (
                    ub_exact == thr and index > worst)):
                break
            offer(1000, index)

        # 2) 最小 posting：覆盖全部 >=600 档与部分覆盖率档。
        postings = [self._postings.get(g, ()) for g in grams]
        base_posting = min(postings, key=len)
        ub_prefix = 800 + adj_max
        ub_contains = 700 + adj_max
        ub_alias = 600 + adj_max
        ub_coverage = 400 + adj_max
        n_grams = len(grams)
        for index in base_posting:
            if exact_set and index in exact_set:
                continue
            # 剩余最高档是开头 800：阈值饱和且后续下标更大时早停。
            if thr is not None and (ub_prefix < thr or (
                    ub_prefix == thr and index > worst)):
                break
            nt = nts[index]
            if not nt:
                continue
            if nt.startswith(nk):
                offer(800, index)
                continue
            if thr is not None and (ub_contains < thr or (
                    ub_contains == thr and index > worst)):
                continue
            if nk in nt:
                offer(700, index)
                continue
            if (thr is None or ub_alias > thr or (
                    ub_alias == thr and index < worst)) \
                    and nas[index] and nk in nas[index]:
                offer(600, index)
                continue
            if n_grams < 2 or (thr is not None and (
                    ub_coverage < thr or (
                        ub_coverage == thr and index > worst))):
                continue
            hits = sum(1 for gram in grams if gram in nt)
            coverage = hits / n_grams
            if coverage >= 0.7:
                offer(300 + int(coverage * 100), index)

        # 3) 覆盖率档补扫：缺最小 gram 的候选最高只有覆盖率档。
        # gram 数 <4 时缺一个覆盖率 <0.7，不可能得分；堆阈值已
        # 高于覆盖率上界时也不必扫（同分小下标替换只在阈值恰
        # 等于上界时可能，故用严格大于跳过）。
        if len(grams) >= 4 and not (
                len(heap) >= limit and heap[0][0] > 400 + adj_max):
            seen = set(base_posting) | exact_set
            rest: set[int] = set()
            for posting in postings:
                rest.update(posting)
            rest -= seen
            for index in sorted(rest):
                if pruned(400 + adj_max, index):
                    # 下标升序：上界等于阈值且下标已大于堆内最差
                    # 时，后续同样不可能替换，可早停；上界小于阈
                    # 值时更不必扫。
                    break
                nt = nts[index]
                if not nt:
                    continue
                # 缺最小 gram => nk 不可能在标题/别名中完整出现，
                # 只剩覆盖率档（与 _score_parsed 口径一致）。
                hits = sum(1 for gram in grams if gram in nt)
                coverage = hits / len(grams)
                if coverage >= 0.7:
                    offer(300 + int(coverage * 100), index)

        heap.sort(key=lambda e: (-e[0], e[2]))
        return [self.briefs[e[2]] for e in heap]
