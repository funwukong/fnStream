#!/usr/bin/env python3
"""zhibo 直播频道数据源（与影视库隔离，只进独立「直播频道」库）。

不内置任何频道源：频道全部来自用户在管理台添加的自定义订阅，
避免分发第三方直播清单。无可用订阅时直播库不显示。本模块只做
数据层：定时拉取、原子落盘 state/、失败保留旧数据；频道到条目的
映射在 providers.zhibo_titles，库注入在 app 的 standalone 分支。
旧版本拉取的内置清单缓存（zhibo_channels.json / zhibo_epg.json）
在加载时清理，不再展示。

自定义订阅：管理台可加多个订阅地址，自动识别三种格式——
① zhibo 同格式 channels.json；② 标准 m3u/m3u8（#EXTINF 的
tvg-logo/group-title，同名多条合并多线路）；③ 国内常见 txt
（「分组名,#genre#」分行 + 「频道名,播放地址」每行一条，同名多行
合并）。多订阅同名去重、线路合并（alive/kbs 排序），
配置落 config.zhibo_subscriptions，订阅数据原子落盘
state/zhibo_subscriptions.json，单个订阅可启停/删除，拉取失败保留
旧数据并在状态行提示。

隔离原则：kind="zhibo" 的源不进分类库/榜单/全局搜索（catalog 的
_NON_CMS_KINDS + providers.search_all 排除），只出现在 standalone
独立库。功能默认开，但无自定义订阅（或无可用频道）时不显示
直播库卡片，用户在管理台添加自己的订阅后出现。

失效隐藏：默认隐藏全部线路明确 alive=0 的频道
（config.zhibo_hide_dead，管理台可关）。订阅线路没有探活数据
（alive 未知）时不因此被隐藏。

频道类别：按频道名关键词自动归入 8 类（央视频道/卫视频道/
地方频道/港澳台/影视剧场/体育/少儿/其他，订阅分组兜底），
管理台勾选显示、没勾隐藏（config.zhibo_categories，默认全勾）；
隐藏类别不进直播库，收藏回放仍可取。

同台归一：中央1台/CCTV1/央视一套等别名归一到标准名合并显示，
线路汇入选集；北京卫视≠北京台、新闻≠综合不误合并，管理台
状态行显示合并同台数。

播放方式：默认代理（config.zhibo_direct=False，播放地址走 fnmedia
HLS 重写/直链转发，线路 UA 由服务端带）；管理台可切直连，播放
地址直接给客户端原始线路 URL、不经转发——http 明文或需 UA 的
线路直连可能播不了。
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

_log = logging.getLogger(__name__)

SOURCE_ID = "zhibo"
SECTIONS = ("央卫视", "地方台", "港澳台", "影视")
DEFAULT_SECTIONS = ["央卫视", "港澳台"]
# 频道类别（管理台勾选显示顺序）。判定顺序见 category_of：
# 央视 > 港澳台 > 卫视 > 少儿 > 体育 > 影视剧场 > 地方 > 其他，
# 保证凤凰卫视归港澳台、北京/湖南卫视归卫视、CCTV5 归央视。
CATEGORIES = ("央视频道", "卫视频道", "地方频道", "港澳台",
              "影视剧场", "体育", "少儿", "其他")
# 合并后单频道保留的线路上限（选集墙不至于被几十条重复线淹没）。
MAX_LINES = 20
# 自定义订阅响应大小上限，防误填大文件把内存/落盘撑爆。
_MAX_SUB_BYTES = 10 * 1024 * 1024


_LOCK = threading.Lock()
_cache: dict = {"epg": {}, "epg_generated": "", "loaded": False,
                "last_fetch_at": 0.0, "last_ok": None, "last_error": "",
                # sub_id -> {url, format, generated, channels, fetched_at,
                #             last_ok, last_error}
                "subs": {}}


def _state_dir() -> Path:
    env = os.environ.get("FNM_STATE_DIR")
    if env:
        return Path(env)
    return Path(__file__).resolve().parent.parent / "state"


def _channels_path() -> Path:
    return _state_dir() / "zhibo_channels.json"


def _epg_path() -> Path:
    return _state_dir() / "zhibo_epg.json"


def _subs_path() -> Path:
    return _state_dir() / "zhibo_subscriptions.json"


def _atomic_write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp.{os.getpid()}")
    tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


def _cfg_read(key, default):
    try:
        from config import config
        return config.read(key, default)
    except (ImportError, AttributeError, TypeError, ValueError):
        _log.debug("zhibo config read failed: %s", key, exc_info=True)
        return default


def enabled() -> bool:
    return bool(_cfg_read("zhibo_enabled", True))


def hide_dead() -> bool:
    """隐藏全失效频道（默认开，管理台可关）。"""
    return bool(_cfg_read("zhibo_hide_dead", True))


def direct() -> bool:
    """播放方式直连（默认关=代理，管理台可开）。"""
    return bool(_cfg_read("zhibo_direct", False))


def direct_play_url(target) -> str:
    """直连模式下给客户端的原始线路 URL；代理模式/非直播返回 ""。

    只放行 http/https 原始地址（rtmp/udp 等客户端也播不了，
    继续走代理兜底）。调用方拿到非空值即把播放地址换成它，
    不再经 fnmedia 转发/重写。
    """
    if not direct() or not isinstance(target, dict) \
            or not target.get("zhibo"):
        return ""
    url = str(target.get("url") or "").strip()
    return url if urlsplit(url).scheme in ("http", "https") else ""


# ---------------- 频道类别判定 ----------------
# 关键词表按判定顺序排列；名称先判，订阅分组/section 兜底。
_CAT_KEYWORDS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("央视频道", ("CCTV", "CGTN", "央视", "中央", "中国教育电视")),
    ("港澳台", ("TVB", "凤凰", "翡翠", "明珠", "澳门", "台湾", "香港",
                "港澳台", "港台", "东森", "中天", "民视", "三立",
                "年代", "非凡", "寰宇", "澳视", "澳广视", "TDM",
                "VIUTV", "无线电视")),
    ("卫视频道", ("卫视",)),
    ("少儿", ("少儿", "卡通", "动漫", "动画", "炫动", "嘉佳",
              "卡酷", "哈哈", "优漫", "儿童")),
    ("体育", ("体育", "足球", "篮球", "赛事", "高尔夫", "网球",
              "赛车", "搏击", "武术", "运动")),
    ("影视剧场", ("电影", "电视剧", "影院", "剧场", "CHC", "动作",
                  "喜剧", "影视", "剧集")),
    ("地方频道", (
        "地方", "都市", "新闻综合", "新闻频道", "综合频道", "公共频道",
        "民生", "生活频道", "科教", "文艺", "娱乐频道", "资讯",
        "气象", "交通", "法治", "农业", "农村", "市台", "省台",
        # 省/直辖市/自治区
        "北京", "上海", "天津", "重庆", "河北", "山西", "辽宁", "吉林",
        "黑龙江", "江苏", "浙江", "安徽", "福建", "江西", "山东",
        "河南", "湖北", "湖南", "广东", "广西", "海南", "四川", "贵州",
        "云南", "西藏", "陕西", "甘肃", "青海", "宁夏", "新疆",
        "内蒙古",
        # 常见市台
        "广州", "深圳", "成都", "武汉", "西安", "南京", "杭州", "苏州",
        "青岛", "大连", "沈阳", "哈尔滨", "长春", "石家庄", "太原",
        "合肥", "福州", "厦门", "济南", "郑州", "长沙", "南昌",
        "昆明", "贵阳", "兰州", "银川", "西宁", "乌鲁木齐",
        "呼和浩特", "南宁", "海口", "珠海", "佛山", "东莞", "宁波",
        "无锡", "常州", "徐州", "扬州", "温州", "绍兴", "嘉兴",
        "泉州", "烟台", "潍坊", "洛阳", "襄阳", "宜昌", "株洲",
        "湘潭", "衡阳", "岳阳", "绵阳", "德阳", "遵义", "曲靖",
    )),
)


def _classify_text(text: str) -> str | None:
    norm = re.sub(r"[\s\-_·.]+", "", str(text or "")).upper()
    if not norm:
        return None
    for cat, words in _CAT_KEYWORDS:
        if any(w in norm for w in words):
            return cat
    return None


def category_of(row, group: str = "", section: str = "") -> str:
    """频道归类：名称关键词优先，订阅分组/section 兜底，未命中归其他。

    一频道只归一类。判定顺序：央视 > 港澳台 > 卫视 > 少儿 >
    体育 > 影视剧场 > 地方 > 其他（凤凰卫视含「卫视」但先命中
    港澳台；CCTV5 体育先命中央视；湖南/北京卫视命中卫视而非
    地方；上海五星体育命中体育而非地方）。
    """
    if isinstance(row, dict):
        name = str(row.get("name") or "")
        group = group or str(row.get("group") or "")
        section = section or str(row.get("section") or "")
    else:
        name = str(row or "")
    return (_classify_text(name) or _classify_text(group)
            or _classify_text(section) or "其他")


def enabled_categories() -> list[str]:
    """管理台勾选显示的类别（默认全勾；空列表=全部隐藏）。"""
    raw = _cfg_read("zhibo_categories", None)
    if not isinstance(raw, list):
        return list(CATEGORIES)
    picked = {str(x) for x in raw}
    return [c for c in CATEGORIES if c in picked]


def sections() -> list[str]:
    """兼容旧状态字段：不再按分区过滤自定义订阅，恒返回空。"""
    return []


# ---------------- 归一化：频道/线路/分区 ----------------

def _norm_name(name: str) -> str:
    """同名去重键：去空白与分隔符、统一大写（CCTV-1 == CCTV 1）。"""
    return re.sub(r"[\s\-_·.]+", "", str(name or "")).upper()


# ---------------- 同台归一：别名 -> 标准台名 ----------------
# 不同订阅对同一频道叫法不一（中央1台/CCTV1/央视一套/中央高清1台），
# 归一到标准名后合并为一个频道、多条线路进选集。原则：只去修饰与
# 别名，不跨台合并——北京卫视≠北京台、新闻≠综合、带地名前缀按
# 全名归一（各地「新闻频道」不互并）。
_CN_NUM = {"一": 1, "二": 2, "三": 3, "四": 4, "五": 5, "六": 6,
           "七": 7, "八": 8, "九": 9, "十": 10, "十一": 11, "十二": 12,
           "十三": 13, "十四": 14, "十五": 15, "十六": 16, "十七": 17}
# 央视无台号别名（央视新闻 -> CCTV-13 等）。
_CCTV_ALIAS = {"综合": 1, "财经": 2, "综艺": 3, "中文国际": 4,
               "体育": 5, "电影": 6, "国防军事": 7, "军事": 7,
               "电视剧": 8, "纪录": 9, "科教": 10, "戏曲": 11,
               "社会与法": 12, "新闻": 13, "少儿": 14, "音乐": 15,
               "奥林匹克": 16, "农业农村": 17, "农业": 17}
# 港澳台常见别名 -> 标准名。
_ALIAS = {
    "凤凰卫视中文台": "凤凰中文", "凤凰中文台": "凤凰中文",
    "凤凰卫视资讯台": "凤凰资讯", "凤凰资讯台": "凤凰资讯",
    "凤凰卫视香港台": "凤凰香港", "凤凰香港台": "凤凰香港",
    "TVB翡翠台": "翡翠台", "TVB翡翠": "翡翠台",
    "TVB明珠台": "明珠台", "TVB明珠": "明珠台",
    "TVB新闻台": "无线新闻台", "TVB新闻": "无线新闻台",
    "东森新闻台": "东森新闻", "中天新闻台": "中天新闻",
    "民视新闻台": "民视新闻", "三立新闻台": "三立新闻",
    "年代新闻台": "年代新闻", "非凡新闻台": "非凡新闻",
    "澳门卫视": "澳门卫视",
}
_MODIFIERS = ("超高清", "高清", "超清", "标清", "蓝光", "原画",
              "FHD", "UHD", "HDR", "HD", "4K", "8K",
              "1080P", "720P", "576P", "480P", "1080", "720")


def _clean_name(name: str, upper: bool = True) -> str:
    """基础清洗：全角转半角、去括号注释/修饰词/空白分隔符。"""
    import unicodedata
    s = unicodedata.normalize("NFKC", str(name or "")).strip()
    if upper:
        s = s.upper()
    s = re.sub(r"[(\[【][^)\]】]*[)\]】]", "", s)
    for w in _MODIFIERS:
        s = re.sub(re.escape(w), "", s, flags=re.I)
    return re.sub(r"[\s\-_·./|]+", "", s)


def canonical_name(name: str) -> str:
    """频道名归一到标准台名（同台合并键与显示名）。

    中央1台/CCTV1/央视一套/CCTV1综合/中央高清1台 -> CCTV-1；
    湖南高清卫视 -> 湖南卫视；凤凰卫视中文台 -> 凤凰中文。
    北京卫视与北京台、北京新闻与北京综合不合并。
    """
    s = _clean_name(name)
    if not s:
        return str(name or "").strip()
    if s in _ALIAS:
        return _ALIAS[s]
    # CGTN 保留（CGTN纪录等子频道不并入主频道）。
    if s.startswith("CGTN"):
        return s
    # 央视：CCTV/中央电视台/中央/央视 + 台号（阿拉伯/中文数字）+ 可选后缀。
    m = re.match(
        r"^(?:CCTV|中央电视台|中央台|中央|央视)"
        r"(\d{1,2}|十[一二三四五六七]|[一二三四五六七八九十])"
        r"(?:套|台|频道)?(\+|PLUS|加)?"
        r"(综合|财经|综艺|中文国际|体育赛事|体育|电影|国防军事|军事|"
        r"电视剧|纪录|科教|戏曲|社会与法|新闻|少儿|音乐|奥林匹克|"
        r"农业农村|农业)?(?:频道|台)?$", s)
    if m:
        num = int(m.group(1)) if m.group(1).isdigit() \
            else _CN_NUM.get(m.group(1), 0)
        if 1 <= num <= 17:
            plus = bool(m.group(2)) or m.group(3) == "体育赛事"
            return f"CCTV-{num}+" if plus and num == 5 else f"CCTV-{num}"
    # 央视无台号别名：央视新闻/CCTV新闻 -> CCTV-13 等。
    m = re.match(r"^(?:CCTV|中央电视台|中央|央视)"
                 r"(综合|财经|综艺|中文国际|体育|电影|国防军事|军事|"
                 r"电视剧|纪录|科教|戏曲|社会与法|新闻|少儿|音乐|"
                 r"奥林匹克|农业农村|农业)(?:频道|台)?$", s)
    if m:
        return f"CCTV-{_CCTV_ALIAS[m.group(1)]}"
    # 中国教育电视台 1/2/4 -> CETV-1 等（与央视区分，不并入）。
    m = re.match(r"^中国教育电视台?(\d)?(?:频道|台)?$", s)
    if m:
        return f"CETV-{m.group(1)}" if m.group(1) else "中国教育电视台"
    # 通用：去「频道」后缀（新闻/综合等区分后缀保留）；
    # 显示名保留原始大小写（Json台 不变 JSON台）。
    disp = _clean_name(name, upper=False)
    if disp.endswith("频道") and len(disp) > 2:
        disp = disp[:-2]
    return _ALIAS.get(s, disp)


def _derived_id(name: str) -> str:
    return "custom_" + hashlib.md5(
        _norm_name(canonical_name(name)).encode("utf-8")).hexdigest()[:12]


def map_section(group: str, default: str = "自定义") -> str:
    """订阅分组名 -> section。命中常见分区关键词的归入对应分区，
    其余保留原分组名作 section（体育/少儿/新闻等不硬塞地方台）。"""
    g = str(group or "").strip()
    if not g:
        return default
    if g in SECTIONS:
        return g
    if any(w in g for w in ("港澳台", "港台", "香港", "澳门", "台湾")):
        return "港澳台"
    if any(w in g for w in ("央视", "央卫", "中央", "卫视")):
        return "央卫视"
    if any(w in g for w in ("影视", "电影", "电视剧", "影院")):
        return "影视"
    if any(w in g for w in ("地方", "省台", "市台", "县台")):
        return "地方台"
    return g


def _alive_of(value):
    """alive 归一：1/0 明确探活结果；缺失为 None（未探测）。"""
    if value is None or value == "":
        return None
    if value is True or value == 1 or value == "1":
        return 1
    if value is False or value == 0 or value == "0":
        return 0
    return None


def _kbs_of(value) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def _kind_of(url: str) -> str:
    path = urlsplit(url).path.lower()
    for ext, kind in ((".m3u8", "M3U8"), (".flv", "FLV"),
                      (".mp4", "MP4"), (".ts", "TS")):
        if path.endswith(ext):
            return kind
    return ""


def _norm_line(ln) -> dict | None:
    if not isinstance(ln, dict):
        return None
    url = str(ln.get("url") or "").strip()
    if not url:
        return None
    return {"url": url,
            "kind": str(ln.get("kind") or _kind_of(url)),
            "ua": str(ln.get("ua") or "").strip(),
            "alive": _alive_of(ln.get("alive")),
            "kbs": _kbs_of(ln.get("kbs"))}


def _norm_channel(row, *, default_section: str = "自定义") -> dict | None:
    """任意来源的频道行 -> 统一形态 {id,name,section,group,logo,lines}。"""
    if not isinstance(row, dict):
        return None
    name = str(row.get("name") or "").strip()
    if not name:
        return None
    lines = [ln for ln in (_norm_line(x) for x in row.get("lines") or [])
             if ln]
    if not lines:
        return None
    cid = str(row.get("id") or "").strip() or _derived_id(name)
    section = map_section(str(row.get("section") or row.get("group") or ""),
                          default_section)
    out = {"id": cid, "name": name, "section": section,
           "group": str(row.get("group") or ""),
           "logo": str(row.get("logo") or "").strip(),
           "lines": lines}
    if isinstance(row.get("_ids"), list) and row["_ids"]:
        out["_ids"] = [str(x) for x in row["_ids"]]
    return out


def _line_tier(ln: dict) -> int:
    """排序层级：探活通过 < 未探测 < 明确失效。"""
    if ln.get("alive") == 1:
        return 0
    if ln.get("alive") is None and ln.get("_custom"):
        return 1
    return 2


def _sorted_lines(row: dict) -> list[dict]:
    """线路排序：探活通过优先，其次吞吐 kbs 降序（兜底线排后）。"""
    lines = [ln for ln in row.get("lines") or []
             if isinstance(ln, dict) and str(ln.get("url") or "").strip()]
    return sorted(lines, key=lambda ln: (_line_tier(ln),
                                         -_kbs_of(ln.get("kbs"))))


def _channel_visible(row: dict) -> bool:
    """至少一条可用线：alive=1，或自定义订阅的未探测线。"""
    return any(_line_tier(ln) < 2 for ln in row.get("lines") or [])


def merge_channels(groups: list[tuple[list[dict], bool]]) -> list[dict]:
    """多组频道合并：同 id 或同台归一同名去重，线路按 url 合并。

    groups 为 [(频道列表, 是否自定义订阅)]，靠前组优先决定频道
    id/分区；显示名用归一标准名（中央1台/CCTV1 -> CCTV-1），
    logo 取线路最多那条的，缺失字段由后组补齐。线路同 url 取
    更好的 alive/kbs/ua。合并来源 id 记入 _ids（EPG/收藏回放用）。
    """
    out: list[dict] = []
    by_id: dict[str, dict] = {}
    by_name: dict[str, dict] = {}
    for rows, is_custom in groups:
        for raw in rows or []:
            row = _norm_channel(raw)
            if row is None:
                continue
            canon = canonical_name(row["name"])
            cur = by_id.get(row["id"]) or by_name.get(_norm_name(canon))
            if cur is None:
                cur = dict(row, name=canon, lines=[], _custom=is_custom,
                           _ids=list(row.get("_ids") or [row["id"]]),
                           _logo_n=len(row["lines"]) if row.get("logo") else 0)
                out.append(cur)
                by_id[cur["id"]] = cur
                by_name[_norm_name(canon)] = cur
            else:
                cur["_custom"] = bool(cur.get("_custom") or is_custom)
                for _i in row.get("_ids") or [row["id"]]:
                    if _i not in cur["_ids"]:
                        cur["_ids"].append(_i)
                if row.get("logo") and len(row["lines"]) > cur.get("_logo_n", 0):
                    cur["logo"] = row["logo"]
                    cur["_logo_n"] = len(row["lines"])
                # 同台不同 id（自定义 json 自带 id）也登记，避免后续重复建台。
                by_id.setdefault(row["id"], cur)
            seen = {ln["url"]: ln for ln in cur["lines"]}
            for ln in row["lines"]:
                ln = dict(ln, _custom=is_custom)
                old = seen.get(ln["url"])
                if old is None:
                    cur["lines"].append(ln)
                    seen[ln["url"]] = ln
                    continue
                if _line_tier(ln) < _line_tier(old):
                    old["alive"] = ln["alive"]
                old["_custom"] = bool(old.get("_custom") or is_custom)
                old["kbs"] = max(_kbs_of(old.get("kbs")), _kbs_of(ln.get("kbs")))
                if not old.get("ua") and ln.get("ua"):
                    old["ua"] = ln["ua"]
                if not old.get("kind") and ln.get("kind"):
                    old["kind"] = ln["kind"]
    for row in out:
        row["lines"] = _sorted_lines(row)[:MAX_LINES]
    return [r for r in out if r["lines"]]


# ---------------- 解析：channels.json / m3u / txt ----------------

def _valid_channel(row) -> bool:
    return (isinstance(row, dict) and bool(str(row.get("id") or "").strip())
            and bool(str(row.get("name") or "").strip())
            and isinstance(row.get("lines"), list) and bool(row["lines"]))


def parse_channels(payload) -> tuple[list[dict], str]:
    """校验 channels.json 形态，返回 (频道列表, generated)。形态不对抛 ValueError。"""
    if not isinstance(payload, dict) or not isinstance(payload.get("channels"), list):
        raise ValueError("channels payload malformed")
    rows = [r for r in payload["channels"] if _valid_channel(r)]
    if not rows:
        raise ValueError("channels payload empty")
    return rows, str(payload.get("generated") or "")


def parse_epg(payload) -> tuple[dict, str]:
    if not isinstance(payload, dict) or not isinstance(payload.get("channels"), dict):
        raise ValueError("epg payload malformed")
    return payload["channels"], str(payload.get("generated") or "")


def _merge_same_name(rows: list[dict]) -> list[dict]:
    """单个订阅内同名多条合并多线路（m3u/txt 解析后统一走这里）。"""
    return merge_channels([(rows, True)])


_ATTR_RE = re.compile(r'([\w-]+)="([^"]*)"')


def _extinf_name(rest: str) -> tuple[dict, str]:
    """#EXTINF 行后半段 -> (属性 dict, 频道名)。逗号在引号外才算分隔。"""
    in_quote = False
    for i, ch in enumerate(rest):
        if ch == '"':
            in_quote = not in_quote
        elif ch == "," and not in_quote:
            attrs = {k.lower(): v for k, v in _ATTR_RE.findall(rest[:i])}
            return attrs, rest[i + 1:].strip()
    return {k.lower(): v for k, v in _ATTR_RE.findall(rest)}, ""


def _split_url_ua(url: str) -> tuple[str, str]:
    """m3u/txt 常见 url|User-Agent=xxx 后缀 -> (url, ua)。"""
    if "|" not in url:
        return url, ""
    base, _, suffix = url.partition("|")
    m = re.search(r"(?:user-agent|ua)=([^&|]+)", suffix, re.I)
    return base.strip(), (m.group(1).strip() if m else "")


def parse_m3u(text: str) -> list[dict]:
    """标准 m3u/m3u8：#EXTINF tvg-logo/group-title + 下一行地址。"""
    rows: list[dict] = []
    pending: dict | None = None
    group = ""
    for raw in str(text or "").splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.startswith("#EXTINF"):
            attrs, name = _extinf_name(line.split(":", 1)[1] if ":" in line else "")
            pending = {
                "name": name or attrs.get("tvg-name", "").strip(),
                "logo": attrs.get("tvg-logo", "").strip(),
                "group": attrs.get("group-title", "").strip() or group,
                "ua": attrs.get("user-agent", "").strip(),
            }
            continue
        if line.startswith("#EXTGRP:"):
            group = line.split(":", 1)[1].strip()
            continue
        if line.startswith("#EXTVLCOPT:"):
            m = re.search(r"http-user-agent=(.+)$", line, re.I)
            if m and pending is not None:
                pending["ua"] = m.group(1).strip()
            continue
        if line.startswith("#"):
            continue
        if pending is None:
            continue
        url, ua = _split_url_ua(line)
        if pending["name"] and url:
            rows.append({
                "name": pending["name"], "logo": pending["logo"],
                "section": map_section(pending["group"]),
                "group": pending["group"],
                "lines": [{"url": url, "ua": pending["ua"] or ua}],
            })
        pending = None
    if not rows:
        raise ValueError("m3u 解析无频道")
    return _merge_same_name(rows)


def parse_txt(text: str) -> list[dict]:
    """国内 txt 格式：「分组名,#genre#」分行 + 「频道名,播放地址」。"""
    rows: list[dict] = []
    group = ""
    for raw in str(text or "").splitlines():
        line = raw.strip().lstrip("\ufeff")
        if not line or line.startswith("//"):
            continue
        m = re.match(r"^(.*?)\s*[,，]\s*#genre#\s*$", line, re.I)
        if m:
            group = m.group(1).strip()
            continue
        if line.startswith("#"):
            continue
        parts = re.split(r"[,，]", line, maxsplit=1)
        if len(parts) != 2:
            continue
        name, rest = parts[0].strip(), parts[1].strip()
        if not name or not rest:
            continue
        # 一行多地址：url1#url2（仅 #http 处切分，不误伤 url fragment）。
        urls = re.split(r"#(?=https?://)", rest)
        lines = []
        for item in urls:
            url, ua = _split_url_ua(item.strip())
            # 常见 url$线路备注 后缀：备注不含 /?&= 时剥掉。
            if "$" in url:
                base, _, note = url.partition("$")
                if note and not re.search(r"[/?&=]", note):
                    url = base.strip()
            if url.lower().startswith(("http://", "https://", "rtmp://",
                                        "rtsp://", "udp://", "rtp://")):
                lines.append({"url": url, "ua": ua})
        if lines:
            rows.append({"name": name, "logo": "",
                         "section": map_section(group), "group": group,
                         "lines": lines})
    if not rows:
        raise ValueError("txt 解析无频道")
    return _merge_same_name(rows)


def parse_custom_payload(data) -> tuple[list[dict], str, str, dict]:
    """自定义订阅响应自动识别 -> (频道列表, 格式, generated, epg)。

    dict 直接按 channels.json 形态；其中可选 "epg" 字段为
    {频道id: [[开始毫秒, 分钟数, 标题], ...]} 节目单，随订阅保留。
    文本依次试 JSON / m3u / txt（m3u/txt 无 EPG，返回空 dict）。
    """
    if isinstance(data, (bytes, bytearray)):
        data = bytes(data).decode("utf-8-sig", errors="replace")
    if isinstance(data, dict):
        rows, gen = parse_channels(data)
        merged = _merge_same_name(
            [r for r in (_norm_channel(x) for x in rows) if r])
        epg = data.get("epg")
        return merged, "json", gen, epg if isinstance(epg, dict) else {}
    text = str(data or "").lstrip("\ufeff").strip()
    if not text:
        raise ValueError("订阅内容为空")
    if text.startswith("{"):
        try:
            return parse_custom_payload(json.loads(text))
        except ValueError:
            _log.debug("zhibo custom json parse failed, try text formats",
                       exc_info=True)
    if "#EXTM3U" in text[:512].upper() or "#EXTINF" in text.upper():
        return parse_m3u(text), "m3u", "", {}
    return parse_txt(text), "txt", "", {}


# ---------------- 落盘缓存与拉取 ----------------

def _cleanup_legacy_cache() -> None:
    """清理旧版本内置清单/节目单缓存，不再展示。"""
    for path in (_channels_path(), _epg_path()):
        try:
            path.unlink(missing_ok=True)
        except OSError:
            _log.debug("zhibo legacy cache cleanup failed: %s",
                       path, exc_info=True)


def _rebuild_epg_locked() -> None:
    """EPG 只来自启用自定义订阅自带的 epg 字段。"""
    epg: dict = {}
    for sub in subscriptions():
        if not sub["enabled"]:
            continue
        rec = _cache["subs"].get(sub["id"]) or {}
        data = rec.get("epg")
        if isinstance(data, dict):
            epg.update(data)
    _cache["epg"] = epg


def _load_disk_locked() -> None:
    if _cache["loaded"]:
        return
    _cache["loaded"] = True
    _cleanup_legacy_cache()
    try:
        raw = json.loads(_subs_path().read_text(encoding="utf-8"))
        subs = raw.get("subs") if isinstance(raw, dict) else None
        if isinstance(subs, dict):
            _cache["subs"] = {str(k): v for k, v in subs.items()
                              if isinstance(v, dict)}
    except (OSError, ValueError):
        _log.debug("zhibo subs disk load failed", exc_info=True)
    _rebuild_epg_locked()


def _persist_subs_locked() -> None:
    _atomic_write_json(_subs_path(), {"subs": _cache["subs"]})


def _httpx_errors() -> tuple:
    try:
        import httpx
        return (httpx.HTTPError,)
    except ImportError:
        _log.debug("httpx import failed", exc_info=True)
        return ()


def _fetch_text(url: str, fetcher=None):
    """拉取自定义订阅原文（fetcher 假响应可返回 str/bytes/dict）。"""
    if fetcher is not None:
        return fetcher(url)
    import netutil
    with netutil.sync_client(timeout=20.0) as client:
        r = client.get(url, headers={"User-Agent": "Mozilla/5.0"})
        r.raise_for_status()
        if len(r.content) > _MAX_SUB_BYTES:
            raise ValueError("订阅内容过大")
        return r.text


def fetch_and_cache(fetcher=None, *, force_epg: bool = True) -> dict:
    """刷新全部启用的自定义订阅并落盘；单个失败保留其旧数据。

    无内置频道源：没有订阅时什么都不拉。force_epg 仅为旧调用
    兼容保留（EPG 随订阅 json 一并更新）。返回 status()。
    """
    del force_epg
    refresh_subscriptions(fetcher)
    subs = subscription_status()
    failed = [x for x in subs if x["enabled"] and x["last_ok"] is False]
    with _LOCK:
        _cache["last_fetch_at"] = time.time()
        _cache["last_ok"] = not failed
        _cache["last_error"] = failed[0]["last_error"] if failed else ""
    return status()


# ---------------- 自定义订阅管理 ----------------

def _sub_id(url: str) -> str:
    return "sub_" + hashlib.md5(url.strip().encode("utf-8")).hexdigest()[:12]


def subscriptions() -> list[dict]:
    """配置里的自定义订阅 [{id,url,enabled}]（归一化、去重）。"""
    raw = _cfg_read("zhibo_subscriptions", [])
    out, seen = [], set()
    for item in raw or []:
        if isinstance(item, str):
            item = {"url": item}
        if not isinstance(item, dict):
            continue
        url = str(item.get("url") or "").strip()
        if not url or url in seen:
            continue
        seen.add(url)
        out.append({"id": str(item.get("id") or _sub_id(url)),
                    "url": url,
                    "enabled": item.get("enabled") is not False})
    return out


def _save_subscriptions(subs: list[dict]) -> None:
    from config import config
    config.save({"zhibo_subscriptions": subs})


def _mask_url(url: str) -> str:
    """状态接口是只读 GET：订阅地址查询串可能带 token，只露主机+路径。"""
    parts = urlsplit(str(url or ""))
    if not parts.query:
        return str(url or "")
    return f"{parts.scheme}://{parts.netloc}{parts.path}?***"


def _safe_error(exc: Exception) -> str:
    return re.sub(r"([?&][^=\s&]+)=[^&\s]+", r"\1=***",
                  str(exc))[:120]


def subscription_status() -> list[dict]:
    with _LOCK:
        _load_disk_locked()
        data = dict(_cache["subs"])
    out = []
    for sub in subscriptions():
        rec = data.get(sub["id"]) or {}
        out.append({
            "id": sub["id"], "url": _mask_url(sub["url"]),
            "enabled": sub["enabled"],
            "format": rec.get("format", ""),
            "channels": len(rec.get("channels") or []),
            "fetched_at": rec.get("fetched_at", 0),
            "last_ok": rec.get("last_ok"),
            "last_error": rec.get("last_error", ""),
        })
    return out


def subscriptions_missing_data() -> bool:
    """有启用订阅从未成功拉到数据（且未失败过）——值得后台拉一次。

    失败过的（last_ok=False）不在列表请求里反复重试，等定时/手动刷新。
    """
    with _LOCK:
        _load_disk_locked()
        data = dict(_cache["subs"])
    for sub in subscriptions():
        if not sub["enabled"]:
            continue
        rec = data.get(sub["id"]) or {}
        if not (rec.get("channels") or []) and rec.get("last_ok") is not False:
            return True
    return False


def refresh_subscriptions(fetcher=None, only_id: str = "") -> list[dict]:
    """拉取（启用的）自定义订阅；失败保留旧数据并记录错误。"""
    subs = [s for s in subscriptions()
            if s["enabled"] and (not only_id or s["id"] == only_id)]
    for sub in subs:
        try:
            rows, fmt, gen, epg = parse_custom_payload(
                _fetch_text(sub["url"], fetcher))
            if not rows:
                raise ValueError("订阅无频道")
            rec = {"url": sub["url"], "format": fmt, "generated": gen,
                   "channels": rows, "epg": epg,
                   "fetched_at": time.time(),
                   "last_ok": True, "last_error": ""}
        except (OSError, ValueError) as exc:
            _log.debug("zhibo subscription refresh failed: %s",
                       sub["url"], exc_info=True)
            with _LOCK:
                _load_disk_locked()
                old = dict(_cache["subs"].get(sub["id"]) or {})
            rec = dict(old, url=sub["url"], last_ok=False,
                       last_error=_safe_error(exc),
                       fetched_at=old.get("fetched_at", 0),
                       channels=old.get("channels") or [],
                       epg=old.get("epg") or {},
                       format=old.get("format", ""))
        except _httpx_errors() as exc:
            _log.debug("zhibo subscription refresh failed: %s",
                       sub["url"], exc_info=True)
            with _LOCK:
                _load_disk_locked()
                old = dict(_cache["subs"].get(sub["id"]) or {})
            rec = dict(old, url=sub["url"], last_ok=False,
                       last_error=_safe_error(exc),
                       fetched_at=old.get("fetched_at", 0),
                       channels=old.get("channels") or [],
                       epg=old.get("epg") or {},
                       format=old.get("format", ""))
        with _LOCK:
            _load_disk_locked()
            _cache["subs"][sub["id"]] = rec
            _cache["last_fetch_at"] = time.time()
            _cache["last_ok"] = bool(rec.get("last_ok"))
            _cache["last_error"] = rec.get("last_error", "")
            _rebuild_epg_locked()
            try:
                _persist_subs_locked()
            except OSError:
                _log.debug("zhibo subs persist failed", exc_info=True)
    return subscription_status()


def add_subscription(url: str, fetcher=None) -> dict:
    """添加自定义订阅并立即拉取一次。地址非法抛 ValueError；
    拉取失败不抛错，订阅保留、状态行提示（可稍后刷新）。"""
    url = str(url or "").strip()
    if urlsplit(url).scheme not in ("http", "https") or not urlsplit(url).netloc:
        raise ValueError("订阅地址需为 http/https URL")
    subs = subscriptions()
    sid = _sub_id(url)
    existing = next((s for s in subs if s["url"] == url), None)
    if existing is None:
        subs.append({"id": sid, "url": url, "enabled": True})
        _save_subscriptions(subs)
    elif not existing["enabled"]:
        existing["enabled"] = True
        _save_subscriptions(subs)
        sid = existing["id"]
    else:
        sid = existing["id"]
    refresh_subscriptions(fetcher, only_id=sid)
    return status()


def set_subscription_enabled(sub_id: str, enabled_flag: bool) -> dict:
    subs = subscriptions()
    hit = False
    for sub in subs:
        if sub["id"] == sub_id:
            sub["enabled"] = bool(enabled_flag)
            hit = True
    if not hit:
        raise ValueError("订阅不存在")
    _save_subscriptions(subs)
    return status()


def remove_subscription(sub_id: str) -> dict:
    subs = [s for s in subscriptions() if s["id"] != sub_id]
    if len(subs) == len(subscriptions()):
        raise ValueError("订阅不存在")
    _save_subscriptions(subs)
    with _LOCK:
        _load_disk_locked()
        _cache["subs"].pop(sub_id, None)
        _rebuild_epg_locked()
        try:
            _persist_subs_locked()
        except OSError:
            _log.debug("zhibo subs persist failed", exc_info=True)
    return status()


# ---------------- EPG / 频道列表 / 状态 ----------------

def epg_now_next(channel_id: str, now_ms: int | None = None) -> tuple[dict | None, dict | None]:
    """返回 (正在播, 下一个) 节目 {title,start_ms,end_ms}，无数据为 (None, None)。"""
    with _LOCK:
        _load_disk_locked()
        rows = _cache["epg"].get(channel_id) or []
    now = int(now_ms if now_ms is not None else time.time() * 1000)
    cur = nxt = None
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) < 3:
            continue
        try:
            start, minutes = int(row[0]), int(row[1])
        except (TypeError, ValueError):
            continue
        item = {"title": str(row[2]), "start_ms": start,
                "end_ms": start + minutes * 60000}
        if start <= now < item["end_ms"]:
            cur = item
        elif start > now and nxt is None:
            nxt = item
            break
    return cur, nxt


def _hhmm(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000).strftime("%H:%M")


def overview_of(row: dict, now_ms: int | None = None) -> str:
    cur = nxt = None
    for cid in [str(row.get("id") or "")] + list(row.get("_ids") or []):
        cur, nxt = epg_now_next(cid, now_ms)
        if cur or nxt:
            break
    parts = []
    if cur:
        parts.append(f"正在播：{cur['title']} "
                     f"{_hhmm(cur['start_ms'])}–{_hhmm(cur['end_ms'])}")
    if nxt:
        parts.append(f"下一个：{nxt['title']} {_hhmm(nxt['start_ms'])}")
    return " · ".join(parts) or str(row.get("section") or "直播")


def _merged_pool(section_filter: list[str] | None = None) -> list[dict]:
    """启用自定义订阅合并去重后的频道池（无内置频道）。

    section_filter 显式给出时按分区过滤（详情回放传全部分区
    等价不过滤）；默认不过滤，用户订阅的分组原样保留。
    """
    with _LOCK:
        _load_disk_locked()
        sub_data = dict(_cache["subs"])
    groups: list[tuple[list[dict], bool]] = []
    for sub in subscriptions():
        if not sub["enabled"]:
            continue
        rows = (sub_data.get(sub["id"]) or {}).get("channels") or []
        if rows:
            groups.append((rows, True))
    pool = merge_channels(groups)
    if section_filter is not None:
        pool = [r for r in pool if r.get("section") in section_filter
                or r.get("section") not in SECTIONS]
    return pool


def channels(section_filter: list[str] | None = None,
             *, include_dead: bool = False,
             include_category_hidden: bool = False) -> list[dict]:
    """直播库频道（自定义订阅合并，线路已排序）。

    开关关时返回空；默认隐藏全失效频道（hide_dead 开且未显式
    include_dead 时），且只显示管理台勾选的频道类别（显式
    include_category_hidden 时不过滤类别）。
    """
    if not enabled():
        return []
    pool = _merged_pool(section_filter)
    if not include_dead and hide_dead():
        pool = [r for r in pool if _channel_visible(r)]
    if not include_category_hidden:
        picked = set(enabled_categories())
        pool = [r for r in pool if category_of(r) in picked]
    return pool


def channel(channel_id: str) -> dict | None:
    # 详情/收藏回放不受失效隐藏与类别隐藏影响。
    if not enabled():
        return None
    for row in _merged_pool():
        if str(channel_id) in [str(row.get("id"))] + \
                [str(x) for x in row.get("_ids") or []]:
            return row
    return None


def total() -> int:
    return len(channels())


def has_cached_data() -> bool:
    """任一订阅已有数据（避免全失效隐藏时反复触发刷新）。"""
    with _LOCK:
        _load_disk_locked()
        return any((rec.get("channels") or [])
                   for rec in _cache["subs"].values())


def _age_days(generated: str) -> float | None:
    try:
        dt = datetime.fromisoformat(generated.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return (datetime.now(timezone.utc) - dt).total_seconds() / 86400
    except (ValueError, TypeError):
        return None


def status() -> dict:
    with _LOCK:
        _load_disk_locked()
        snap = dict(_cache)
    subs_all = subscription_status()
    generated = max((str((snap["subs"].get(x["id"]) or {}).get(
        "generated") or "") for x in subs_all), default="")
    age = _age_days(generated) if generated else None
    pool = _merged_pool() if enabled() else []
    # 同台合并数：每台合并来源数-1 之和（解析期已合并的也算）。
    merged_same = sum(max(0, len(r.get("_ids") or [1]) - 1) for r in pool)
    dead = sum(1 for r in pool if not _channel_visible(r))
    alive_pool = ([r for r in pool if _channel_visible(r)]
                  if hide_dead() else list(pool))
    picked = enabled_categories()
    cat_counts = {c: 0 for c in CATEGORIES}
    for r in alive_pool:
        cat_counts[category_of(r)] += 1
    hidden_category = sum(n for c, n in cat_counts.items()
                          if c not in picked)
    visible = len(alive_pool) - hidden_category
    subs = subs_all
    return {
        "enabled": enabled(),
        "sections": sections(),
        "all_sections": list(SECTIONS),
        "hide_dead": hide_dead(),
        "direct": direct(),
        "channels_total": len(pool),
        "channels_merged": len(pool),
        "channels_merged_same": merged_same,
        "channels_visible": visible if enabled() else 0,
        "channels_dead": dead,
        "channels_hidden_dead": dead if hide_dead() else 0,
        "categories": [{"name": c, "enabled": c in picked,
                        "channels": cat_counts[c]} for c in CATEGORIES],
        "channels_hidden_category": hidden_category,
        "custom_channels": sum(1 for r in pool if r.get("_custom")),
        "subscriptions": subs,
        "subscriptions_failed": sum(
            1 for s in subs if s["enabled"] and s["last_ok"] is False),
        "generated": generated,
        "generated_age_days": round(age, 1) if age is not None else None,
        "stale": bool(age is not None and age > 7),
        "epg_generated": generated,
        "epg_channels": len(snap["epg"]),
        "last_fetch_at": snap["last_fetch_at"],
        "last_ok": snap["last_ok"],
        "last_error": snap["last_error"],
    }


def _reset_for_test() -> None:
    with _LOCK:
        _cache.update({"epg": {}, "epg_generated": "", "loaded": False,
                       "last_fetch_at": 0.0, "last_ok": None,
                       "last_error": "", "subs": {}})
