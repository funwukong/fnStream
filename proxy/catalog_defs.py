"""分类定义与归类（阶段 3 从 catalog.py 拆出）。

大类定义/二级分类、成人/AI 成人短剧归类、红线词、叶子分类解析。
"""
from __future__ import annotations

import asyncio
import re
import time

import httpx

import features
import providers
from fnlog import get_logger

_log = get_logger("catalog")

PAGE_SIZE = 20
HTTP_TIMEOUT = 12.0


# 大类 -> 展示名 / MediaDB category
CATALOG_GUIDS = {
    "movie": "e91dd7347a49dbd874fb8a0e78ad7ad7",
    "tv": "196381f891d66a4de32f9032e8f244f3",
    "anime": "97fc49015edcb20cc423658401711b6c",
    "variety": "cfff30730cffca2d1357e0c2b52fc2f5",
    "documentary": "155f2305c2cbc76c85f981ef31cc192f",
    "uhd": "262ce51312d7e72020514db5fd5f63e9",
    "shortdrama": "037ed7c6df4a9deb8d815c823fd15f79",
    "overseas": "c2fe61ae4d3adc87756a253cb108066e",
    "ai_comic": "6784f423ff4be5af4fe60cde6c8da303",
    "ted": "34883d4af44ca4a5539cb38827158294",
    "adult": "411515e17c85709cf1966697b7b2c58e",
    # 与官方 1.2.19+ 保持一致：guid 漂移会让升级后旧库卡变成孤儿卡。
    "ai_adult": "87fb57b7264f44867010a19fac71d9e4",
    "jp_adult": "1da6f6024e13cd963384ca32151a9a68",
    "domestic": "89fc9a5d4d3253ccab527b5808c8d8c4",
    "europe_adult": "92f724d4d361966cf617f201fec0e76d",
    "sports": "9b93ebd34f12099811bcb2e700825169",
    "kids": "cd91e59c8f342225b8741f18d70a26be",
    "opera": "495704bcc69d765082a218219fbf3c1e",
    "music": "00a744b183e5c4ef1d375ab8514f515b",
}

# 已切除的「直播视频」分类库旧 guid：存量客户端直达时显式按不存在
# 处理，不透传官方、不重建分类。
REMOVED_CATALOG_GUIDS = frozenset({"465e85f3a6cb1a4ce5d4e397de29384b"})

CATALOG_DEFS = {
    "movie": ("电影", "Movie"),
    "tv": ("剧集", "TV"),
    "anime": ("动漫", "Mix"),
    "variety": ("综艺", "Mix"),
    "documentary": ("纪录片", "Movie"),
    "uhd": ("4K影视", "Movie"),
    "shortdrama": ("热门短剧", "TV"),
    "overseas": ("海外剧集", "TV"),
    "ai_comic": ("AI漫剧", "Mix"),
    "ted": ("教育", "Mix"),
    "sports": ("体育节目", "TV"),
    "kids": ("少儿", "Mix"),
    "opera": ("戏曲", "Mix"),
    "music": ("音乐MV", "Mix"),
}
CATALOG_CATEGORIES = [(cat, title, mdb)
                      for cat, (title, mdb) in CATALOG_DEFS.items()]

# 跨源聚合的“海量四库”使用的保留作用域 id；单源独立库作用域为其 source id。
AGG_SCOPE = "__agg__"
CATS = [c for c, _, _ in CATALOG_CATEGORIES]

# ---------------------------------------------------------------- 二级分类
# 二级库卡：一级库卡（海量电影/海量剧集…）下再按资源站的叶子分类名分出
# “动作片 / 爱情片 / 国产剧 / 美剧 …”。子类不落盘、不额外联网：它只是
# 把已加载的分类表（_classes）里同一大类的叶子按名字归并，再复用既有的
# 分页/去重/缓存链（_load_page/get_page/get_window）。
#
# 虚拟分类键 = "大类" + SUBCAT_SEP + "子类名"。它只作为 _scope_key 的
# 一部分参与内存缓存（页缓存/dense/去重集合），不会写进 catalog_routes.json，
# 也不影响既有大类的任何键。
SUBCAT_SEP = "\x1f"
# 子类名的常用排序（命中即优先，未命中的按覆盖源数排）。只影响展示顺序，
# 不参与判定——真正的收录仍由 classify() 决定。
# 父类/泛称，不能当二级分类卡（源站分类表里常有这些“大而全”的入口）。
_GENERIC_GENRES = frozenset({
    "电影", "电视剧", "剧集", "连续剧", "动漫", "动画", "综艺", "纪录片",
    "影片", "其他", "其它", "全部", "最新", "推荐", "热播", "高清",
})
_GENRE_ORDER = (
    "动作", "爱情", "搞笑", "喜剧", "剧情", "科幻", "恐怖", "悬疑", "犯罪",
    "战争", "奇幻", "冒险", "灾难", "惊悚", "武侠", "古装", "历史", "家庭",
    "西部", "传记", "歌舞", "运动", "动画", "动漫", "纪录", "真人秀",
    "脱口秀", "访谈", "选秀", "国产", "大陆", "港台", "香港", "台湾",
    "美剧", "韩剧", "日剧", "泰剧", "海外", "欧美", "日本", "韩国", "短剧",
)
# 同一子类在源站目录里碎成多张卡（动作 / 动作片、美剧 / 美国剧、港剧 / 香港剧 …）。
# 只合并明确同义者，其余保留原名；展示名仍取源站原名，命中同义表时用规范名。
_FINE_SYNONYMS = {
    "微短剧": "短剧", "网剧": "短剧",
    "国产电视剧": "国产剧", "内地剧": "国产剧", "大陆剧": "国产剧",
    "美剧": "欧美剧", "美国剧": "欧美剧", "欧美电视剧": "欧美剧",
    "韩剧": "韩国剧", "韩国电视剧": "韩国剧",
    "日剧": "日本剧", "日本电视剧": "日本剧",
    "港剧": "香港剧", "台剧": "台湾剧",
    "记录片": "纪录片", "记录": "纪录片", "纪实": "纪录片",
}
# 去掉“片”后缀会造出残缺词的名字，保持原样（纪录片≠纪录）。
_KEEP_PIAN = frozenset({"纪录片", "记录片", "纪实片", "故事片", "戏曲片",
                        "专题片", "宣传片", "科教片"})
_GENRE_WORDS = frozenset(_GENRE_ORDER)


def _split_subcat(cat: str) -> tuple[str, str]:
    """虚拟分类键 → (大类, 子类名)；普通分类返回 (cat, "")。"""
    if isinstance(cat, str) and SUBCAT_SEP in cat:
        base, genre = cat.split(SUBCAT_SEP, 1)
        return base, genre
    return cat, ""


def _genre_key(name: str) -> str:
    """子类名归一化：去空白/括号/标点与画质后缀，用于跨源合并同名子类。

    只用于内存里的归并键，不改变展示名（展示名取各源首次出现的原名）。
    """
    n = (name or "").strip().lower()
    if not n:
        return ""
    n = re.sub(r"[\s()（）\[\]【】{}·・:：,，.。!！?？'’\"\-—_/]+", "", n)
    # 去掉表情/装饰符号（“电影”这类库名归一后仍要能和“电影”区分）
    n = re.sub(r"[^0-9a-z\u4e00-\u9fff]+", "", n)
    for suf in ("高清", "超清", "蓝光", "hd", "bd", "ts", "tc"):
        if n.endswith(suf) and len(n) > len(suf) + 1:
            n = n[:-len(suf)]
            break
    n = _FINE_SYNONYMS.get(n, n)
    # 「动作片/爱情片/剧情片」并入「动作/爱情/剧情」：只在去掉“片”后仍是已知
    # 类型词时归并，既不产生“动作”“动作片”两张卡，也不会把纪录片变成纪录。
    if n not in _KEEP_PIAN and n.endswith("片") and len(n) > 1 \
            and (n[:-1] in _GENRE_WORDS or n[:-1] in _GENERIC_GENRES):
        n = n[:-1]
    return n


def visible_categories(*, welfare: bool | None = None) -> list[tuple[str, str, str]]:
    """Return the canonical categories visible to the current feature set."""
    enabled = _welfare_on() if welfare is None else bool(welfare)
    out = list(CATALOG_CATEGORIES)
    if enabled:
        out.extend((cat, catalog_title(cat), catalog_mdb(cat))
                   for cat in WELFARE_CATS)
    return list(dict.fromkeys(out))

# 名称关键字（匹配 type_name 子串）。顺序：动漫/综艺优先于“电影/剧”判定。
_ANIME_KW = ("动漫", "动画", "番剧", "卡通", "哔哩", "次元动漫", "沙雕动画", "有声动漫")
_VARIETY_KW = ("综艺", "真人秀", "脱口秀", "娱乐", "音乐综艺")
_DOC_KW = ("纪录片", "纪录", "记录片", "纪录剧集", "记录", "纪实")
_UHD_KW = ("4k", "杜比视界", "dolby", "uhd", "超高清", "蓝光", "bluray", "邵氏4k", "4k新电影", "老电影4k")
# 片名级 4K 判定（标题/备注里的画质信号）：比分类名多认 2160 与 HDR。
# 注意不含“超清”——太多源把所有片都标超清，放进来 4K 库就等于全库。
_UHD_TITLE_KW = _UHD_KW + ("2160", "hdr")


def is_uhd_title(title: str, remarks: str) -> bool:
    """片名/备注是否带 4K 画质信号（4K/2160/UHD/杜比/HDR/蓝光/超高清）。"""
    s = f"{title or ''} {remarks or ''}".lower()
    return any(k in s for k in _UHD_TITLE_KW)
_SHORT_KW = ("短剧", "微短剧", "剧场", "短剧大全", "其他短剧", "爽文短剧")
# P2 新增：AI漫剧（先于 _EXCLUDE_KW 判定，见 classify），海外剧（先于普通剧集判定）。
_AI_COMIC_KW = ("AI漫剧", "AI动漫", "AI漫画", "动态漫画", "漫剧")
# AI/成人短剧合并库：AI 成人短剧、AI 成人漫剧、成人短剧等统一进 AI成人短剧。
# 判定必须在 _AI_COMIC_KW 之前（否则「AI成人漫剧」会被「漫剧」抢进 AI 漫剧库），
# 也必须在 _EXCLUDE_KW 之前（排除表里有裸词「AI」）。
# 全小写 + n.lower() 匹配：源站分类名 AI/ai/Ai 混写、带空格都能命中。
# 宁缺毋滥（真机 2026-12-15：ai_adult 40 条全是普通短剧）：裸「ai短剧」
# 是普通 AI 短剧分类、「ai伦理」多为伦理剧情，均已移除，只认显式成人词。
# 真机 2026-12-16（114 CMS 源全启用）：显式叶子仍为 0，near-miss 里只有
# 「成人黄剧」这类显式成人短剧名未被词表覆盖，其余是 AI短剧/AI漫剧/
# 擦边短剧等候选叶子——前者补进词表整类收，后者只走派生路由逐条过滤
# （见 _AI_ADULT_CANDIDATES），绝不整类放宽。
_AI_ADULT_KW = ("ai成人", "ai 成人",
                "ai情色", "ai色情", "ai福利", "ai擦边", "ai擦邊",
                "ai成人短剧", "ai成人漫剧", "ai成人动漫", "ai成人动画",
                "成人短剧", "成人漫剧", "成人微短剧",
                "成人黄剧", "成人黃劇",
                # 显式成人变体（繁体/倒序/18禁标记/英文）：仍只认成人词，
                # 不含裸「ai短剧/ai伦理」，普通短剧不会因此误入。
                "成人短劇", "成人漫劇", "成人微短劇", "成人ai", "ai成人向",
                "ai18禁", "18禁ai", "air18", "r18ai", "ai黄漫",
                "aiadult", "aiporn", "aihentai")
# ai_adult 派生候选叶子（归一化名 → 探测优先级，越小越先探）：
# 显式 ai_adult 路由不足时才探这些叶子的第一页，按标题/备注成人信号
# 逐条过滤，命中足够才建派生路由（route["derived"]=True），浏览时
# _briefs_from_vods 对派生路由再逐条过滤——候选整类永不进 ai_adult，
# 叶子本身仍归原库（擦边短剧→adult、AI短剧→shortdrama、AI漫剧→ai_comic）。
# 只认精确类名（真机 near-miss 实测名），不做子串放宽。
_AI_ADULT_CANDIDATES = {"擦边短剧": 0, "擦邊短劇": 0,
                        "ai短剧": 1, "ai短劇": 1,
                        "ai漫剧": 2, "ai漫劇": 2}
# 派生条目成人信号（只看标题/备注，不看 type_name——否则擦边叶子
# 整类靠类名过关，等于整类放宽）。强信号单独过关；弱信号是普通短剧
# 也常见的成人向题材词，须两个不同弱信号（或擦边叶子先验+一个弱信号）
# 才过关。总裁/娇妻/美女/秘书/姐姐这类普通短剧高频词一律不入表。
_AI_ADULT_STRONG_KW = ("成人", "情色", "色情", "擦边", "擦邊", "福利",
                        "里番", "三级", "三級", "18禁", "r18", "无码", "無碼",
                        "黄剧", "黃劇", "黄漫", "黄片", "女优", "女優",
                        "情欲", "肉欲", "性欲", "性爱", "做爱", "床戏",
                        "伦理", "淫", "porn", "hentai")
_AI_ADULT_WEAK_KW = ("性感", "诱惑", "丝袜", "黑丝", "白丝", "人妻",
                      "少妇", "熟女", "女仆", "制服", "内衣", "暧昧",
                      "出轨", "偷情", "情人", "小三", "尤物", "禁忌",
                      "禁欲", "欲望", "激情", "午夜", "包养", "泳装",
                      "比基尼", "睡衣", "按摩", "肌肤", "身体")
# 派生建路由门槛：第一页至少这么多条命中且命中率不低于下限，
# 否则该叶子成人条目太稀疏，建了也翻不出内容，不建。
_AI_ADULT_DERIVED_MIN_HITS = 3
_AI_ADULT_DERIVED_MIN_RATIO = 0.15
# 显式路由达到这个数就不再探候选（显式优先且足够，省请求保纯度）；
# 不足时派生补充——真机只有一个「成人黄剧」显式叶子时，单源探测
# 失败/内容太少仍会整库为空，不能因有一个显式叶子就关掉派生。
_AI_ADULT_EXPLICIT_ENOUGH = 4
# ai_adult 合成路由（成人 idj 插件 + 已装成人 guoapp 模块，2026-12-16
# owner 要求重新喂入）：CMS 显式/派生路由只有百余条，插件才是成人
# 短剧主力。深翻有界：home=第 1 页，category 至多翻到第 12 页；
# 单插件失败跳过不拖垮整批；健康失败冷却 10 分钟后自动恢复入选
# （此前健康失败永久剔除、游标中毒打开无数据，这次带齐修复）。
AI_ADULT_IDJ_MAX_PAGES = 12
AI_ADULT_IDJ_HEALTH_COOLDOWN = 600.0
# 合成页取页预算：首屏有界等待（app 层 6s）内部分返回，攒够提前
# 收手；预算外插件留到后续页轮转覆盖，不让 sidecar 串行队列堵死首屏。
AI_ADULT_PAGE_BUDGET = 5.5
AI_ADULT_IDJ_CALL_TIMEOUT = 4.0
_AI_ADULT_IDJ_TYPE_ID = "__idj__"


def _is_adult_shortdrama_source(source: dict) -> bool:
    """成人短剧插件判定：kind=idj（含 engine=guoapp）+ adult 显式标记
    + 短剧类型。普通短剧插件（adult=False）与成人非短剧（type 为
    video/novel/music/live 等）都不进 ai_adult，误分类防线不放宽。"""
    if not isinstance(source, dict):
        return False
    if str(source.get("kind") or "") != "idj":
        return False
    if not source.get("adult"):
        return False
    typ = _norm_cat(str(source.get("type") or ""))
    if any(k in typ for k in ("shortdrama", "duanju", "短剧", "微短剧")):
        return True
    # 类型字段缺失时看名称里的短剧信号（老插件 manifest 可能不写 type）。
    if not typ and "短剧" in str(source.get("name") or ""):
        return True
    return False


def _ai_adult_health_snapshot() -> dict:
    try:
        import idj as _idjmod
        return _idjmod.health_snapshot()
    except (ImportError, OSError, RuntimeError):
        _log.debug("ai_adult health snapshot failed", exc_info=True)
        return {}


def ai_adult_synthetic_routes(sources=None, health=None,
                              now: float | None = None) -> list[dict]:
    """启用的成人 idj/guoapp 短剧源 → ai_adult 合成路由（健康排序）。

    - 福利开关关时不建（返回 []）；
    - 停用/删除（不在启用列表或 enabled=False）自动剔除；
    - 健康最近失败且在冷却期内剔除，冷却到期自动恢复入选；
    - 健康且快的排前面，未探测居中，冷却后恢复的排后面。
    sources=None 时读 config 全部源（enabled 位在此判定，停用即剔除，
    不等路由重建）。
    """
    if not _welfare_on():
        return []
    if sources is None:
        try:
            from config import config as _cfg
            sources = _cfg.all_sources()
        except (ImportError, OSError, RuntimeError):
            _log.debug("ai_adult synthetic sources failed", exc_info=True)
            return []
    if health is None:
        health = _ai_adult_health_snapshot()
    now = time.time() if now is None else float(now)
    ranked: list[tuple[tuple, dict]] = []
    for src in sources or []:
        if not isinstance(src, dict) or not src.get("enabled", True):
            continue
        if not _is_adult_shortdrama_source(src):
            continue
        sid = str(src.get("id") or "")
        if not sid:
            continue
        key = str(src.get("_script_key") or "")
        row = health.get(key) or {} if isinstance(health, dict) else {}
        if row.get("ok") is False:
            at = float(row.get("at") or 0)
            if at and now - at < AI_ADULT_IDJ_HEALTH_COOLDOWN:
                continue  # 冷却期内剔除，到期自动恢复
            rank = (2, int(row.get("ms") or 0))
        elif row.get("ok"):
            rank = (0, int(row.get("ms") or 99999))
        else:
            rank = (1, 0)
        ranked.append((rank, {
            "source_id": sid,
            "type_id": _AI_ADULT_IDJ_TYPE_ID,
            "type_name": str(src.get("name") or sid),
            "pagecount": AI_ADULT_IDJ_MAX_PAGES,
            "kind": "idj",
            "engine": str(src.get("engine") or "idj"),
            "synthetic": True,
            "est_total": AI_ADULT_IDJ_MAX_PAGES * PAGE_SIZE,
        }))
    ranked.sort(key=lambda x: (x[0], x[1]["source_id"]))
    return [r for _rank, r in ranked]


def _merge_ai_adult_routes(cms_routes: list[dict],
                           synthetic: list[dict]) -> list[dict]:
    """显式 CMS → 合成 idj/guoapp → 派生 CMS，(源,叶子) 去重。"""
    explicit = [r for r in cms_routes
                if not r.get("derived") and r.get("kind") != "idj"]
    derived = [r for r in cms_routes if r.get("derived")]
    out: list[dict] = []
    seen: set[tuple[str, str]] = set()
    for r in explicit + list(synthetic) + derived:
        k = (str(r.get("source_id") or ""), str(r.get("type_id")))
        if k in seen:
            continue
        seen.add(k)
        out.append(r)
    return out


# P2 追加：TED（现显示为“教育”）（大小写不敏感，用小写匹配，见 classify）。
_TED_KW = ("ted", "ted演讲", "tedx", "ted-ed", "ted演讲")
# cat-core 新增：体育 / 少儿 / 戏曲 / 音乐（直播已切除）（判定顺序见 classify）。
# 体育与音乐必须在 _EXCLUDE_KW 判定之前（“体育/赛事”“音乐/MV”在排除表里）；
# 音乐用小写匹配（nl），参考 ted 的写法；裸“晚会”不在音乐表里（与综艺重叠）。
_SPORTS_KW = ("体育", "足球", "篮球", "赛事", "乒乓", "网球", "排球",
              "羽毛球", "田径", "拳击", "格斗", "斯诺克", "高尔夫", "赛车", "运动")
_LIVE_KW = ("直播", "现场直播", "电视直播")
_KIDS_KW = ("少儿", "儿童", "儿歌", "幼儿", "亲子", "童话")
_EDUCATION_KW = ("采集教程", "科普学习", "教育学习",
                 # 库名同名词：资源站叶子分类就叫“教育”时，原来命中不到
                 # 任何 _EDUCATION_KW，被 _ADULT_KW 的兜底轨吸进伦理片库，
                 # 教育库建不出路由（真机：网页端教育库为空）。
                 # “两性课堂”不在此表：它含成人词“两性”，归属成人，不归教育。
                 "教育", "教学", "培训", "公开课", "网课")
_OPERA_KW = ("戏曲", "京剧", "越剧", "黄梅戏", "豫剧", "评剧", "昆曲",
             "秦腔", "川剧", "粤剧", "二人转", "沪剧", "淮剧")
_MUSIC_KW = ("mv", "音乐", "演唱会", "音乐会", "音乐节", "音乐现场", "音综", "打歌")
_OVERSEAS_KW = ("海外剧", "美剧", "英剧", "韩剧", "日剧", "泰剧",
                "港台剧", "欧美剧", "海外电视剧", "Netflix", "马泰剧", "东南亚剧", "美国剧", "日本剧", "韩国剧")
# 成人向分类名：显式导向 ADULT 福利分类，绝不落入常规电影/剧集类。
# 硬红线（_REDLINE_KW）在 is_redline 中先于本表拦截，任何开关都不放行。
# 扩围（第 5 批，真源分类表 2026-11-12，11/11 内置 CMS 源拉通）：
# - “理论”（baofeng 理论片）、“三级”（wujin 港台三级）——DIFF §5.2 重点候选，
#   真源命中后并入；“限制级”真源零命中，不加；R18/18禁/激情/性感/美女/
#   诱惑/床戏/大尺度/黄片/毛片真源亦零命中，一律不加。
# - “两性”（wujin 两性课堂）、“擦边”（guangsu/jisu/wujin/xinlang 擦边短剧）——
#   真源分类名里真实出现的成人类目，一并并入（见 tests/test_welfare_expansion.py）。
# 注意“理论”仍在 _EXCLUDE_KW 里（与“福利/写真/午夜”同款双轨），classify()
# 遇它返回 None，靠 classify_source_class() 的成人段捞回。
_ADULT_KW = ("福利", "伦理", "情色", "午夜", "写真", "里番", "成人",
             "理论", "三级", "两性", "擦边")
_JP_ADULT_KW = ("日本无码", "日本有码", "中字无码", "中字有码",
                "JAV视频", "JAV视频中字", "JAV自拍", "有码字幕", "视频一区",
                "视频二区", "视频三区", "视频四区", "留学生", "素人搭讪", "女优明星",
                "日本AV", "中文字幕", "水果派解说",
                # 库名同名词：资源站叶子分类就叫“日韩成人”时，
                # 原来只命中 _ADULT_KW 的“成人”，会被吸进伦理片库，
                # 日韩成人库永远建不出路由（真机：网页端该库为空）。
                "日韩成人", "日韩无码", "日韩有码", "日韩三级")
_EUROPE_ADULT_KW = ("欧美无码", "欧美性爱", "欧美情色", "欧美三级", "欧美AV",
                    "欧美色情", "欧美成人",
                    # 同上：叶子分类名就叫“欧美专区”时须单独成库。
                    "欧美专区", "欧美视频", "欧美三级专区")
_DOMESTIC_KW = ("国产专区", "写真热舞", "抖阴视频", "国产视频", "美女写真", "国产伦理",
                "国产户外", "国产探花", "国产自拍", "网友自拍", "酒店探花",
                "国产传媒", "麻豆传媒", "精东影业", "葫芦影业", "91制片厂", "SA传媒",
                "乌托邦传媒", "传媒厂商", "国产厂商", "大象传媒", "扣扣传媒", "星空传媒",
                "星空无限传媒", "果冻传媒", "渡边传媒", "爱神传媒", "爱豆传媒", "皇家华人",
                "蜜桃传媒", "蜜桃影像传媒", "起点传媒", "香蕉传媒", "国产主播", "台湾swag",
                "网红主播", "主播秀色", "主播视讯", "福利姬", "福利片", "国产精品",
                "国产专题", "国产丝袜", "国产人妻", "国产系列",
                # 库名同名词：“国产系列/国产成人”叶子分类须留在国产系列库，
                # 不能被 _ADULT_KW 的“成人”抢走。
                "国产成人", "国产专区系列")
# 黑名单（成人/乱伦/SM 类）：归一化后子串匹配，堵「乱伦系列2」
# 「SM 重口」（带空格）、「男同gay」（小写）这类变体绕过。
_BAN_ADULT = frozenset({"乱伦原创", "乱伦系列", "兄妹姐弟", "公媳乱伦", "叔嫂乱伦",
    "国产乱伦", "家庭乱伦", "岳父岳母", "母子乱伦", "父女乱伦", "真实乱伦", "黑人专区",
    "特殊嗜好", "男同GAY", "SM重口", "同性恋", "国产SM", "鸡教练", "黑椒盖饭",
    "SM调教", "伪娘系列", "男同系列", "成人动漫"})
# 黑名单（噪音类目）：归一化后精确匹配，避免「专题片」这类正常分类
# 被子串误伤。
_BAN_NOISE = frozenset({"资讯", "公告", "头条", "新闻资讯",
    "娱乐新闻", "电影资讯", "网红头条", "娱乐动态", "影片资讯", "影视快讯", "影视资讯",
    "明星资讯", "站内新闻", "系统通知", "网站公告", "预告资讯", "影视解说", "电影解说",
    "预告解说", "专题", "日韩专题", "八卦爆料", "明星八卦", "剧情介绍", "演员",
    "子类113", "子类12", "未分类", "另类小说", "长篇连载", "其他", "其他地区", "其它",
    "微短剧", "VR视角", "短视频"})
_BAN_CATEGORIES = _BAN_ADULT | _BAN_NOISE
# 电影：电影/影片/各类型“XX片”且非剧非动漫；剧：电视/连续剧/美剧/国产剧…
_MOVIE_KW = ("电影", "影片", "动作片", "喜剧片", "恐怖片", "科幻片", "战争片", "爱情片", "犯罪片", "悬疑片", "奇幻片", "灾难片", "惊悚片", "历史片", "古装片", "西部片", "家庭片", "冒险片", "武侠")
_TV_KW = ("电视", "连续剧", "剧集", "美剧", "英剧", "韩剧", "日剧", "泰剧",
          "国产剧", "港台剧", "海外剧", "番剧")
# 明确排除的脏类（伦理/福利/资讯/解说/预告/体育/短剧等）
_EXCLUDE_KW = ("理论", "福利", "写真", "午夜", "解说", "预告",
               "花絮", "资讯", "新闻", "体育", "赛事", "漫剧", "AI",
               "演员", "音乐", "MV")

# 硬红线：任何开关都不能放开。涉未成年人性化、非自愿（换脸/迷奸/强奸/偷拍等）。
# 同时作用于“分类名”和条目标题/备注，命中即丢弃，聚合库、独立库、搜索一律不收录。
_REDLINE_KW = (
    # 未成年人
    "萝莉", "童贞",
    # 非自愿 / 性暴力
    "换脸", "迷奸", "强奸", "偷拍"
)
# 即便开启福利分类，也仍按“非影视/中性噪音”排除的分类
_NEUTRAL_KW = ("解说", "预告", "花絮", "资讯", "新闻", "体育", "赛事",
               "演员", "音乐", "MV", "直播", "电台")


def _norm_cat(name: str) -> str:
    """分类名归一化：全角转半角、去掉全部空白、转小写。

    供全部词表匹配使用，堵住「AI  成人」（双空格）、「AI　成人」
    （全角空格）、「男同gay」（大小写）、「SM 重口」（带空格）这类变体绕过。
    """
    import re as _re
    import unicodedata as _ud
    s = _ud.normalize("NFKC", name or "")
    # 去空白与标点/符号：「AI·成人」「AI-成人短剧」「AI/成人」与
    # 「AI成人」同判；词表条目同样归一化，不改变既有子串语义。
    s = _re.sub(r"[^0-9a-zA-Z\u4e00-\u9fff]+", "", s)
    return s.lower()


def _norm_in(name: str, keywords) -> bool:
    """归一化后子串匹配：任一词表条目（同样归一化）出现在归一化后的 name 里。"""
    nn = _norm_cat(name)
    if not nn:
        return False
    return any(_norm_cat(k) in nn for k in keywords if _norm_cat(k))


def _is_banned(name: str) -> bool:
    """黑名单匹配：成人/乱伦/SM 类归一化后子串命中，噪音类归一化后精确命中。

    精确匹配防「专题片」被「专题」子串误伤；子串匹配堵「乱伦系列2」
    「SM 重口」这类成人变体。
    """
    nn = _norm_cat(name)
    if not nn:
        return False
    if nn in {_norm_cat(b) for b in _BAN_NOISE}:
        return True
    return any(_norm_cat(b) in nn for b in _BAN_ADULT if _norm_cat(b))


def _banned_block(name: str) -> bool:
    """黑名单拦截，但显式 AI 成人分类豁免。

    _BAN_ADULT 含「成人动漫」，会把词表里明列的「AI成人动漫」在
    welfare_cat_hit 之前就杀掉（死词条）；显式命中 _AI_ADULT_KW 的
    分类名按 ai_adult 收录。红线 is_redline 不受豁免，仍最优先。
    """
    return _is_banned(name) and not _norm_in(name, _AI_ADULT_KW)


def _ai_adult_candidate_priority(name: str) -> int | None:
    """叶子名是否为 ai_adult 派生候选；是则返回探测优先级，否则 None。"""
    return _AI_ADULT_CANDIDATES.get(_norm_cat(name))


def _ai_adult_item_pass(title: str, remarks: str = "",
                        candidate_name: str = "") -> bool:
    """派生路由条目是否带足够成人信号（标题/备注逐条判定）。

    强信号（成人/情色/擦边/18禁…）单独过关；弱信号（性感/人妻/出轨…
    普通短剧也常见）须两个不同词。擦边短剧叶子本身是成人向类目，
    给 1 分先验——其下条目一个弱信号即可过关，但无任何信号的普通
    标题仍被挡；AI短剧/AI漫剧叶子无先验。红线条目永不过关。
    """
    if is_redline(title, remarks):
        return False
    text = _norm_cat(f"{title or ''} {remarks or ''}")
    if not text:
        return False
    if any(_norm_cat(k) in text for k in _AI_ADULT_STRONG_KW):
        return True
    weak = sum(1 for k in _AI_ADULT_WEAK_KW if _norm_cat(k) in text)
    prior = 1 if _ai_adult_candidate_priority(candidate_name) == 0 else 0
    return weak + prior >= 2


def _ai_adult_probe_hits(vods: list, candidate_name: str) -> tuple[int, int]:
    """候选叶子第一页的 (成人信号命中数, 可播样本数)。

    样本只算带标题且带播放地址的条目——与 _briefs_from_vods 的可播
    门槛一致，探到的命中浏览时真能出片，不拿无播放地址的条目凑数。
    """
    hits = sample = 0
    for v in vods or []:
        if not isinstance(v, dict):
            continue
        title = str(v.get("vod_name") or "").strip()
        if not title or not str(v.get("vod_play_url") or "").strip():
            continue
        sample += 1
        if _ai_adult_item_pass(title, str(v.get("vod_remarks") or ""),
                               candidate_name):
            hits += 1
    return hits, sample


# 福利分类使用的内部 cat id（不进入 CATS，故永不进入跨源聚合的四个海量库）
ADULT_CAT = "adult"
AI_ADULT_CAT = "ai_adult"
JP_ADULT_CAT = "jp_adult"
DOMESTIC_CAT = "domestic"
EUROPE_ADULT_CAT = "europe_adult"
WELFARE_CATS = (ADULT_CAT, AI_ADULT_CAT, JP_ADULT_CAT, DOMESTIC_CAT,
                EUROPE_ADULT_CAT)

# 二级分类卡（二级库目录）整体下线（v1.2.30）：TV/App 挂卡实测仍会进入
# “加载失败”，全部分类一律不注入二级卡，也不接受二级目录请求。
# 保留常量与 `_catalog_subcat_*` 路由：旧 guid 打开时返回同构空墙，
# 不抛错、不回落官方；要恢复该功能只需把这里改回白名单。
SUBCAT_CATS = frozenset()

try:
    import features
except Exception:  # 兜底：独立运行/剥离异常时按公开（关闭）处理
    features = None


def _welfare_on() -> bool:
    """扩展（成人）资源库独立开关（管理页可调，默认关）。

    与构建期 features.ADULT（是否编译进本包的能力）是两个维度：
    - features.ADULT=False：完整能力未编译，任何开关都不放行；
    - welfare_library_enabled=False：独立开关关闭，不建路由、不抓取、不显示。
    开启后还需该源显式勾选「福利分类」(source.adult=true) 才会实际建库。
    """
    if not getattr(features, "ADULT", False):
        return False
    try:
        from config import config as _cfg
        # 标量 read，避免逐叶子调用时整份配置 JSON 深拷贝堵事件循环。
        return bool(_cfg.read("welfare_library_enabled", False))
    except Exception:
        _log.debug("_welfare_on failed", exc_info=True)
        return False


def is_redline(*texts: str) -> bool:
    for t in texts:
        if not t:
            continue
        if _norm_in(t, _REDLINE_KW):
            return True
    return False


def catalog_title(cat: str) -> str:
    if cat == ADULT_CAT:
        return "🔞伦理片"
    if cat == AI_ADULT_CAT:
        # 与其他成人库卡一致带 🔞 前缀方便识别（owner 2026-12-15 要求）；
        # guid 不变，客户端仍是同一张卡、只是改名。
        return "🔞AI成人短剧"
    if cat == JP_ADULT_CAT:
        return "🔞日韩成人"
    if cat == DOMESTIC_CAT:
        return "🔞国产系列"
    if cat == EUROPE_ADULT_CAT:
        return "🔞欧美专区"
    for c, title, _ in CATALOG_CATEGORIES:
        if c == cat:
            return title
    return "片库"


def catalog_mdb(cat: str) -> str:
    if cat in WELFARE_CATS:
        return "Mix"
    for c, _, mdb in CATALOG_CATEGORIES:
        if c == cat:
            return mdb
    return "Mix"


def classify(name: str) -> str | None:
    n = (name or "").strip()
    if not n:
        return None
    # 成人向 AI/短剧：既不能进 AI 漫剧库，也不能进普通短剧库；
    # 是否收录由 classify_source_class 的福利段（独立开关）决定。
    # 全词表归一化匹配（全角/空白/大小写变体都认）。
    if _norm_in(n, _AI_ADULT_KW):
        return None
    # P2：AI漫剧先于脏类排除判定——“漫剧 / AI”曾在 _EXCLUDE_KW 里，
    # 现在是正式分类，不再当噪音丢掉。
    if _norm_in(n, _AI_COMIC_KW):
        return "ai_comic"
    if _norm_in(n, ("ai短剧",)):
        return "shortdrama"
    # P2 追加：TED（现显示为“教育”）（小写匹配，TED / Ted / TEDx 都认）。
    if _norm_in(n, _TED_KW):
        return "ted"
    # 中文教育关键词（与 TED 同级，不依赖福利开关）：叶子名就叫“教育”时
    # 也能进教育库；“两性课堂”不在此表（含成人词“两性”，归属成人）。
    if _norm_in(n, _EDUCATION_KW):
        return "ted"
    # cat-core：新分类判定，统一在 ai_comic/ted 之后、_EXCLUDE_KW 之前——
    # “体育/赛事”“音乐/MV”在排除表里，须先截获；“少儿动画”含“动画”、
    # “音乐纪录片”含“纪录”，须先于 tv/anime/
    # documentary 判定；五类之间互不重叠，顺序不限。
    if _norm_in(n, _SPORTS_KW):
        return "sports"
    if _norm_in(n, _LIVE_KW):
        return None  # 电视直播模块已切除：直播分类不建路由
    if _norm_in(n, _KIDS_KW):
        return "kids"
    if _norm_in(n, _OPERA_KW):
        return "opera"
    if _norm_in(n, _MUSIC_KW):
        return "music"
    if _norm_in(n, _EXCLUDE_KW):
        return None
    # 分类专属标记优先于宽泛类型词；短剧/画质等依明确类目名归类。
    if _norm_in(n, _SHORT_KW):
        return "shortdrama"
    if _norm_in(n, _UHD_KW):
        return "uhd"
    # 动漫词先于海外词：源站常见「Netflix动漫 / 海外动漫」复合类目，
    # 先判海外会把整类动漫错挂进海外剧集库（真机 2026-11-24 串分类）。
    # 真人海外剧（海外剧/美剧…）不受影响；「海外剧场」仍走 shortdrama。
    if _norm_in(n, _ANIME_KW):
        return "anime"
    if _norm_in(n, _OVERSEAS_KW):
        return "overseas"
    if _norm_in(n, _VARIETY_KW):
        return "variety"
    if _norm_in(n, _DOC_KW):
        return "documentary"
    if _norm_in(n, _TV_KW):
        return "tv"
    if _norm_in(n, _MOVIE_KW):
        return "movie"
    # “动作片/喜剧片/剧情片/科幻片…”这类以“片”结尾的归入电影
    if n.endswith("片") and len(n) <= 4:
        return "movie"
    return None


def filter_category_list(categories: list[dict]) -> list[dict]:
    """统一过滤分类列表：命中黑名单（归一化匹配）的类目不进入任何后续抓取/缓存。"""
    return [c for c in (categories or [])
            if isinstance(c, dict)
            and not _banned_block(str(c.get("type_name") or c.get("name") or "").strip())]


def classify_source_class(name: str, adult_allowed: bool) -> str | None:
    """按源的扩展授权决定分类归属。

    - 命中硬红线（涉未成年/非自愿）一律返回 None，任何开关都不放行；
    - 福利开关开时，命中 _ADULT_KW 的分类名先于常规分类进福利库
      （否则“伦理片”会被 classify() 的“片尾规则”判进电影库，
      “擦边短剧”会被判进短剧库）；开关关时本段不生效；
    - 常规分类走 classify（其内部脏类/中性噪音仍排除）；
    - 仅当该源显式开启福利分类(adult_allowed)、且为完整构建时，未归入常规
      分类、又不属于中性噪音/红线的分类，纳入内部福利分类（只进该源独立库）。
    """
    n = (name or "").strip()
    if not n or is_redline(n) or _banned_block(n):
        return None
    # 成人向优先（第 5 批）：classify() 的“以‘片’结尾 ≤4 字 → movie”规则会
    # 把“伦理片”判进电影库、“短剧”规则会把“擦边短剧”判进短剧库，导致
    # _ADULT_KW 的第二段永远看不到它们。福利开关开时先认成人词，再走
    # 常规分类；开关关时本段不生效，常规路由与改前完全一致。
    hit = welfare_cat_hit(n)
    if hit:
        return hit
    # 中文教育关键词已在 classify() 里与 TED 同级判定（不依赖福利开关），
    # 这里不再另设福利门。
    cat = classify(n)
    if cat:
        return cat
    if not _welfare_on():
        return None
    if _norm_in(n, _NEUTRAL_KW):
        return None
    # 其余未归类福利分类：仍需该源显式勾选福利分类才纳入
    if adult_allowed:
        return ADULT_CAT
    return None


def welfare_cat_hit(name: str) -> str | None:
    """分类名**显式**命中的福利库（关键词命中，不含“未归类兜底进 adult”）。

    供父类继承判定区分「子类自己明确属于某福利库」与「只是兜底被塞进
    adult」——后者应继承父类（AI成人短剧 的「都市」子类不能落进伦理片库）。
    """
    n = (name or "").strip()
    # 黑名单/红线优先于一切福利关键词：父类继承会绕过
    # classify_source_class() 顶部的前置判定，这里必须重复拦截。
    if not n or not _welfare_on() or is_redline(n) or _banned_block(n):
        return None
    if _norm_in(n, _AI_ADULT_KW):
        return AI_ADULT_CAT
    if _norm_in(n, _JP_ADULT_KW):
        return JP_ADULT_CAT
    if _norm_in(n, _EUROPE_ADULT_KW):
        return EUROPE_ADULT_CAT
    if _norm_in(n, _DOMESTIC_KW) and "写真热舞" not in n:
        return DOMESTIC_CAT
    if _norm_in(n, _ADULT_KW):
        return ADULT_CAT
    return None


def resolve_leaf_cat(name: str, pid: str, parent_cat: dict,
                     adult_allowed: bool,
                     parent_explicit_welfare: set | None = None) -> str | None:
    """叶子分类最终归属：自身命中优先，其次继承父类（福利/短剧）。

    资源站常把关系统做成一级父类（AI成人短剧 / 伦理片 / 国产系列 / 短剧），
    子类名是「都市/逆袭/精选」这类中性词。只按子类名判定会让整个库 0 路由。
    父类已判进福利库时，未归类的子类继承父类；已命中更具体分类的子类保持。

    父类继承只对**显式关键词命中**的父类生效：兜底（未归类 → adult）产生
    的福利父类不参与继承，否则「精选/都市/逆袭」这类中性父类先被兜底判
    adult，其下全部子类再被染成福利库。调用方用 parent_explicit_welfare
    传入显式命中的父类 pid 集合；传 None 时退回旧行为（全继承）。
    """
    n = (name or "").strip()
    # 红线/黑名单类目不得因父类继承复活（乱伦/SM/男同等）。
    if not n or is_redline(n) or _banned_block(n):
        return None
    parent = parent_cat.get(pid)
    hit = welfare_cat_hit(name)
    if hit:
        return hit
    # 显式 ai_adult 父类（父类名本身命中成人词，如「AI成人短剧」）是
    # 权威结构：其下子类名常带「短剧/漫剧/都市剧」等常规词，若让
    # classify 先判，整棵子树被抢进短剧/ai_comic 库，ai_adult 0 叶子
    # 建不出库（真机 2026-12-15）。父类「AI短剧」不命中显式成人词、
    # 不在 parent_explicit_welfare 里，其下普通叶子不会继承——误分类
    # 防线靠显式父类门控，不靠子类常规判定抢先。
    if (parent == AI_ADULT_CAT and _welfare_on()
            and (parent_explicit_welfare is None
                 or pid in parent_explicit_welfare)):
        return AI_ADULT_CAT
    # 其余福利父类：子类自身能判出常规分类时不被染指。
    regular = classify(name)
    if regular:
        return regular
    if parent in WELFARE_CATS and _welfare_on():
        if parent_explicit_welfare is None or pid in parent_explicit_welfare:
            return parent
    cat = classify_source_class(name, adult_allowed)
    if (cat is None or cat == "tv") and parent_cat.get(pid) == "shortdrama":
        cat = "shortdrama"
    return cat


async def _fetch_class_list(client: httpx.AsyncClient, source: dict) -> list[dict]:
    base = source["api"].split("/at/json")[0].split("?")[0]
    r = await client.get(base, params={"ac": "list"},
                         headers={"User-Agent": "Mozilla/5.0"}, timeout=HTTP_TIMEOUT)
    r.raise_for_status()
    j = r.json()
    cls = j.get("class") if isinstance(j, dict) else None
    return cls if isinstance(cls, list) else []


# 非苹果 CMS 协议的源：分类表深翻只认 http(s) 的 CMS 接口，spider://、
# drpy://、catvod:// 等其它协议源一律不参与。
_NON_CMS_KINDS = {"t4", "spider", "drpy", "catvod", "xsrc", "idj", "zhibo",
                  "dblib", "poolcat"}  # dblib=本地 .db 独立库，不进分类路由深翻


def _is_non_cms_source(source: dict) -> bool:
    """该源是否不是苹果 CMS 源（无 kind 时按 spider/drpy/catvod/xsrc 标记判）。"""
    if features.hongguo_source_blocked(source):
        return True  # 红果已移除：不探分类表、不建路由、不进签名
    if features.pyspider_source_blocked(source):
        return True  # Python Spider 已移除：存量源同上，不探不建
    if str(source.get("kind") or "") in _NON_CMS_KINDS:
        return True
    return bool(source.get("spider_src")
                or source.get("drpy") or source.get("catvod")
                or source.get("xsrc"))


async def _fetch_category_page(client: httpx.AsyncClient, source: dict,
                               type_id, page: int,
                               timeout: float = HTTP_TIMEOUT) -> tuple[list, int]:
    """返回 (本页 vod 列表, 该分类总页数)。"""
    base = source["api"].split("/at/json")[0].split("?")[0]
    # 注意：分类深翻不能带 h 参数（部分源加 h 后返回空/pagecount=0）。
    r = await client.get(base, params={"ac": "detail", "t": type_id, "pg": page},
                         headers={"User-Agent": "Mozilla/5.0"}, timeout=timeout)
    r.raise_for_status()
    j = r.json()
    if not isinstance(j, dict) or j.get("code") not in (1, "1"):
        return [], 0
    return (j.get("list") or []), int(j.get("pagecount") or 0)



def revalidate_route_classes(classes: dict, source_by_id) -> tuple[int, int]:
    """就地修正盘上路由分类，返回 ``(改写数, 丢弃数)``。

    盘上的叶子是按**当时**的关键词表/福利开关归类的；升级或改开关后旧值会
    一直把错误分类端回来（真机串分类根因）。这里逐叶子重跑
    ``classify_source_class``（纯内存，几千条目毫秒级），与旧实现
    「任一不一致就整份作废→全量重探」相比：

    - 只改写不一致的叶子，其余路由原样保留，大库升级后不必重探一轮；
    - ``shortdrama`` 叶子不复算——父类信息没有落盘（只存叶子），复算会
      把「都市」这类子分类判成 tv/movie，旧实现因此每次启动都整份作废；
    - 复算结果为 ``None``：命中红线/黑名单的丢弃，其余保留原判，
      不因规则收紧而误删源站分类。
    """
    fixed = dropped = 0
    for sid, leaves in list(classes.items()):
        if not isinstance(leaves, list):
            continue
        try:
            allowed = bool((source_by_id(sid) or {}).get("adult"))
        except Exception:  # noqa: BLE001
            _log.debug("revalidate: adult flag lookup failed", exc_info=True)
            allowed = False
        kept: list[dict] = []
        for cl in leaves:
            if not isinstance(cl, dict):
                dropped += 1
                continue
            name = str(cl.get("type_name") or "")
            saved = cl.get("cat")
            # 黑名单/红线优先：父类继承落盘后，不能因“原判是福利库”就保留。
            if not name or is_redline(name) or _banned_block(name):
                dropped += 1
                continue
            if saved == "shortdrama":
                # 短剧叶子不复算——但显式福利命中除外（改名后应换库）。
                _w = welfare_cat_hit(name)
                if _w is not None and _w != saved:
                    cl["cat"] = _w
                    fixed += 1
                kept.append(cl)
                continue
            try:
                # 父类信息不落盘：叶子名本身没有福利关键词时（如 AI成人短剧
                # 下的「都市」），显式命中为空，此时保留盘上原判，否则重启后
                # 会被兜底逻辑改写/丢弃，福利库再次变空。
                want = welfare_cat_hit(name)
                if want is None and saved in WELFARE_CATS:
                    kept.append(cl)
                    continue
                if want is None:
                    want = classify_source_class(name, allowed)
            except Exception:  # noqa: BLE001
                _log.debug("revalidate: classify failed: %r", name, exc_info=True)
                kept.append(cl)
                continue
            if want is None:
                kept.append(cl)
                continue
            if want != saved:
                cl["cat"] = want
                fixed += 1
            kept.append(cl)
        if len(kept) != len(leaves):
            classes[sid] = kept
    return fixed, dropped
