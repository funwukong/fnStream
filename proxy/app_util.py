"""app.py 纯函数抽取（结构债小步拆分）。"""


def _dedupe_media_cards(cards):
    seen = set()
    out = []
    for card in cards or ():
        if not isinstance(card, dict):
            continue
        guid = card.get("guid")
        if guid and guid in seen:
            continue
        if guid:
            seen.add(guid)
        out.append(card)
    return out


def _bounded_put(d: dict, key, value, cap: int) -> None:
    """有界写：dict 按插入序淘汰最旧条目至 cap（分摊 O(1)，见 hls_race 同名函数）。"""
    d[key] = value
    while len(d) > cap:
        d.pop(next(iter(d)), None)
