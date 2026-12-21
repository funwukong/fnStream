"""搜索结果合并/匹配（阶段 3 从 app.py 拆出）。

纯函数为主：标题规范化、匹配档位、排序入口、快慢源结果合并。
merge_briefs 的入库副作用由调用方注入 remember 回调，本模块
不依赖 store/app，避免循环导入。
"""
from __future__ import annotations

import re

try:
    from fnlog import get_logger
except ImportError:
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")


_log = get_logger("search_merge")


def norm_title(t: str) -> str:
    """跨源同名归并的片名规范化：去空白/标点/常见后缀，便于把不同站的同一部片聚到一起。"""
    t = (t or "").strip().lower()
    # 去掉空格与常见分隔标点
    t = re.sub(r"[\s·・:：,，.。!！?？'’\"\-—_()（）\[\]【】]+", "", t)
    # 去掉年份尾缀（年份单独作为合并键）
    t = re.sub(r"(19|20)\d{2}$", "", t)
    return t


def match_rank(title: str, keyword: str) -> int:
    """片名与搜索词的匹配档位：0=完全同名，1=包含，2=不相关。

    只用于把“用户真正要找的那部”排到前面，不改收录与去重。
    """
    nt = norm_title(title)
    nk = norm_title(keyword)
    if not nt or not nk:
        return 2
    if nt == nk:
        return 0
    if nk in nt:
        return 1
    return 2


def rank_briefs(briefs: list[dict], keyword: str) -> list[dict]:
    """加权打分排序（search_rank）：同名/开头/包含/别名+年份+线路数。"""
    if not briefs or not keyword:
        return briefs
    import search_rank
    return search_rank.rank(briefs, keyword)


def has_title_match(briefs: list[dict], keyword: str, max_rank: int = 1) -> bool:
    return any(match_rank(b.get("title", ""), keyword) <= max_rank
               for b in briefs)


def merge_briefs(base: list[dict], extra: list[dict], remember=None) -> list[dict]:
    """把慢源补搜结果并进快源结果：同 guid 或同(规范片名,年份)合并线路。

    补搜只在快源“没有同名/包含命中”时触发，正常搜索不走这里；合并后
    重新入库，保证并进来的线路能被播放链按 guid 解析到。
    """
    # 线路字典单独拷贝：聚合缓存里的 brief 是浅拷贝共享 lines 的，
    # 直接并线路会把慢源线路写进快源那条缓存记录。
    out = [dict(b, lines=dict(b.get("lines") or {})) for b in base]
    by_guid: dict[str, dict] = {b.get("guid"): b for b in out if b.get("guid")}
    by_title: dict[tuple, dict] = {}
    for b in out:
        key = (norm_title(b.get("title", "")), str(b.get("year") or ""))
        by_title.setdefault(key, b)
    for b in extra:
        g = b.get("guid")
        tgt = by_guid.get(g) if g else None
        if tgt is None:
            key = (norm_title(b.get("title", "")), str(b.get("year") or ""))
            tgt = by_title.get(key)
            if tgt is None:
                nb = dict(b)
                out.append(nb)
                if g:
                    by_guid[g] = nb
                by_title.setdefault(key, nb)
                continue
        lines = tgt.get("lines")
        if not isinstance(lines, dict):
            lines = {}
            tgt["lines"] = lines
        for lk, eps in (b.get("lines") or {}).items():
            lines.setdefault(lk, eps)
    if remember is not None:
        try:
            remember(out)
        except Exception:
            _log.debug("merge_briefs failed", exc_info=True)
    return out
