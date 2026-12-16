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

频道类别：按频道名关键词自动归入 11 类（测试频道（内部键 18频道）/4K频道/
国外频道/央视频道/港澳台/卫视频道/少儿/体育/影视剧场/
地方频道/其他，订阅分组兜底），管理台勾选显示、没勾隐藏
（config.zhibo_categories，默认勾选除测试频道外全部；
老配置自动补勾 4K/国外、不补测试频道）；隐藏类别不进直播库，
收藏回放仍可取。

同台归一：中央1台/CCTV1/央视一套等别名归一到标准名合并显示，
线路汇入选集；北京卫视≠北京台、新闻≠综合不误合并，管理台
状态行显示合并同台数。

播放方式：默认直连（config.zhibo_direct=True，播放地址直接给客户端
原始线路 URL、不经转发）；代理模式经服务端 HLS 重写/直链转发。
UA 优先级：订阅线路自带 UA > 全局自定义/预设（config.zhibo_ua，
清空=不用全局 UA）> 默认 Mozilla/5.0。「需 UA 线路自动走代理」
（config.zhibo_ua_auto_proxy，默认开）开启时，直连模式下带 UA/
Referer 的线路或设了全局 UA 的频道自动走代理注入，其余仍直连；
关掉则 UA 仅代理模式生效。#EXTVLCOPT:http-referrer= 解析为线路
Referer，代理时注入。

自动刷新：启用订阅默认每 10 小时后台刷新一次（config.zhibo_auto_refresh，
默认开，管理台可关并显示上次刷新时间）；失败保留旧数据，
与手动/启动刷新防重入。guoapp「直播频道 zhibo」模块勾选安装后，
由 guoapp 同步登记一条托管订阅（origin="guoapp"、module_id="zhibo"）：
channels.json 与独立 epg.json 配对拉取（多镜像、EPG 过期跳过），
每 15 分钟刷新；模块停用/删除时托管订阅同步停用/移除。未安装
zhibo 时不存在该订阅，不破坏「无内置频道」规矩。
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
# 频道类别（管理台勾选显示顺序 = 判定顺序，见 category_of）：
# 18 > 4K > 国外 > 央视 > 港澳台 > 卫视 > 少儿 > 体育 >
# 影视剧场 > 地方 > 其他。保证 CCTV-4K/凤凰4K 归 4K、
# CGTN 归央视、凤凰/Now 归港澳台、北京/湖南卫视归卫视、
# CCTV5 归央视。测试频道（内部键 18频道）默认不勾（隐藏），手动勾才显示。
CATEGORIES = ("18频道", "4K频道", "国外频道", "央视频道", "港澳台",
              "卫视频道", "少儿", "体育", "影视剧场", "地方频道", "其他")
# 新装默认勾选：除测试频道外全部（含 4K/国外）。
DEFAULT_CATEGORIES = [c for c in CATEGORIES if c != "18频道"]
# 显示名映射：内部键/老配置仍用「18频道」，对外统一显示「测试频道」。
CATEGORY_LABELS = {"18频道": "测试频道"}


def category_label(category: str) -> str:
    """类别显示名（内部键不变，老配置兼容）。"""
    return CATEGORY_LABELS.get(str(category or ""), str(category or ""))
# 老配置迁移时自动补勾的新类（不补测试频道）。
_MIGRATE_ADD_CATEGORIES = ("4K频道", "国外频道")
# 订阅自动刷新间隔（小时）：普通订阅固定 10 小时，管理台只开关
# 不调间隔；托管订阅可带 refresh_minutes 覆盖（如 guoapp zhibo
# 节目单 15 分钟换新）。
AUTO_REFRESH_HOURS = 10
DEFAULT_REFRESH_MINUTES = AUTO_REFRESH_HOURS * 60
# 全局 UA 预设（管理台下拉，选后填入输入框可改；清空=不用全局 UA）。
UA_PRESETS = (
    ("Chrome", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
               "AppleWebKit/537.36 (KHTML, like Gecko) "
               "Chrome/126.0.0.0 Safari/537.36"),
    ("okhttp", "okhttp/4.12.0"),
    ("ExoPlayer", "ExoPlayerLib/2.19.1 (Linux;Android 13) "
                  "ExoPlayer/2.19.1"),
    ("AppleCoreMedia", "AppleCoreMedia/1.0.0.20F66 (iPhone; U; "
                       "CPU OS 16_5 like Mac OS X; zh_cn)"),
    ("电视盒子Android TV", "Mozilla/5.0 (Linux; Android TV 11; "
                           "Chromecast) AppleWebKit/537.36 (KHTML, "
                           "like Gecko) Chrome/120.0.0.0 Safari/537.36"),
    ("VLC", "VLC/3.0.20 LibVLC/3.0.20"),
    ("默认Mozilla/5.0", "Mozilla/5.0"),
)
DEFAULT_UA = "Mozilla/5.0"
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
    """播放方式直连（默认开，管理台可切代理；已设置过的保留选择）。"""
    return bool(_cfg_read("zhibo_direct", True))


def global_ua() -> str:
    """全局自定义/预设 UA（管理台直播卡设置；空=不用全局 UA）。"""
    return str(_cfg_read("zhibo_ua", "") or "").strip()


def ua_auto_proxy() -> bool:
    """需 UA 线路自动走代理（默认开；关掉则 UA 仅代理模式生效）。"""
    return bool(_cfg_read("zhibo_ua_auto_proxy", True))


def auto_refresh() -> bool:
    """订阅每 10 小时自动刷新（默认开，管理台可关）。"""
    return bool(_cfg_read("zhibo_auto_refresh", True))


def effective_ua(line_ua: str = "") -> str:
    """UA 优先级：线路自带 > 全局自定义/预设 > 默认 Mozilla/5.0。"""
    return str(line_ua or "").strip() or global_ua() or DEFAULT_UA


def line_headers(line: dict) -> dict:
    """线路 -> 代理注入 headers（UA 按优先级，Referer 线路自带）。

    无线路 UA 且未设全局 UA 时不带 User-Agent（代理层自有
    默认 Mozilla/5.0 兜底），这样直连判定能区分「需 UA」
    与「不用 UA」；Referer 同理只在线路自带时带。
    """
    headers = {}
    ua = str((line or {}).get("ua") or "").strip() or global_ua()
    if ua:
        headers["User-Agent"] = ua
    referer = str((line or {}).get("referer") or "").strip()
    if referer:
        headers["Referer"] = referer
    return headers


def inject_global_ua(target):
    """代理播放前补全局 UA：target 无 UA 时注入当前全局设置。

    线路自带 UA 已在 headers 里（providers 注入）不覆盖；
    返回新 dict，不改 store 里的共享 headers。
    """
    if not isinstance(target, dict) or not target.get("zhibo"):
        return target
    headers = dict(target.get("headers") or {})
    if headers.get("User-Agent") or not global_ua():
        return target
    headers["User-Agent"] = global_ua()
    return dict(target, headers=headers)


def direct_play_url(target) -> str:
    """直连模式下给客户端的原始线路 URL；代理模式/非直播返回 ""。

    只放行 http/https 原始地址（rtmp/udp 等客户端也播不了，
    继续走代理兜底）。调用方拿到非空值即把播放地址换成它，
    不再经 fnmedia 转发/重写。
    """
    if not direct() or not isinstance(target, dict) \
            or not target.get("zhibo"):
        return ""
    # 需 UA 线路自动走代理（默认开）：线路带 UA/Referer（headers
    # 已注入）或设了全局 UA 的频道不直出，走代理注入 UA/Referer；
    # 其余仍直连。开关关掉则 UA 仅代理模式生效、直连照旧直出。
    if ua_auto_proxy():
        headers = target.get("headers") or {}
        if headers.get("User-Agent") or headers.get("Referer") \
                or global_ua():
            return ""
    url = str(target.get("url") or "").strip()
    return url if urlsplit(url).scheme in ("http", "https") else ""


# ---------------- 频道类别判定 ----------------
# 判定顺序：18 > 4K > 国外 > 央视 > 港澳台 > 卫视 > 少儿 >
# 体育 > 影视剧场 > 地方 > 其他；名称先判，订阅分组/section 兜底。
# 18 类整词匹配防误伤（AV/XXX 前后不能是英文字母，BRAVO 不命中）；
# 国外台名同理（DW/FOX 等短名），CGTN/央视/凤凰豁免国外判定
# （CGTN 归央视、凤凰归港澳台，哪怕名称带「国际」）。
_ADULT_KW = ("18+", "18禁", "R18", "成人", "情色", "色情", "🔞")
_ADULT_RE = re.compile(r"(?<![A-Z])(?:AV|XXX)(?![A-Z])")
_UHD_KW = ("4K", "UHD", "2160", "超高清")
_FOREIGN_KW = ("ARIRANG", "ALJAZEERA", "BLOOMBERG",
               "NATIONALGEOGRAPHIC", "DISCOVERY",
               "国家地理", "半岛电视", "国外", "国际", "境外")
_FOREIGN_RE = re.compile(
    r"(?<![A-Z])(?:CNA|CNN|BBC|FOX|DW|NHK|KBS|CNBC|HBO)(?![A-Z])")
_FOREIGN_EXEMPT = ("CGTN", "CCTV", "央视", "中央", "凤凰")
_NOW_RE = re.compile(r"(?<![A-Z])NOW(?:TV)?(?![A-Z])")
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
    raw = str(text or "").upper()
    norm = re.sub(r"[\s\-_·.]+", "", raw)
    if not norm:
        return None
    if any(w in norm for w in _ADULT_KW) or _ADULT_RE.search(raw):
        return "18频道"
    if any(w in norm for w in _UHD_KW):
        return "4K频道"
    if not any(w in norm for w in _FOREIGN_EXEMPT) and (
            any(w in norm for w in _FOREIGN_KW)
            or _FOREIGN_RE.search(raw)):
        return "国外频道"
    for cat, words in _CAT_KEYWORDS:
        if any(w in norm for w in words):
            return cat
        if cat == "港澳台" and _NOW_RE.search(raw):
            return cat
    return None


def category_of(row, group: str = "", section: str = "") -> str:
    """频道归类：名称关键词优先，订阅分组/section 兜底，未命中归其他。

    一频道只归一类。判定顺序：18 > 4K > 国外 > 央视 > 港澳台 >
    卫视 > 少儿 > 体育 > 影视剧场 > 地方 > 其他（CCTV-4K/凤凰4K
    归 4K；CGTN 归央视、凤凰/Now 归港澳台；凤凰卫视含「卫视」
    但先命中港澳台；CCTV5 体育先命中央视；湖南/北京卫视命中
    卫视而非地方；上海五星体育命中体育而非地方）。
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
    """管理台勾选显示的类别（默认除 18 外全勾；空列表=全部隐藏）。

    老配置迁移（zhibo_categories_v2 标记，只跑一次）：已存勾选
    列表自动补勾 4K频道+国外频道，不补 18频道；之后用户在管理台
    取消勾选 4K/国外不再被补回（保存时置标记）。
    """
    raw = _cfg_read("zhibo_categories", None)
    if not isinstance(raw, list):
        return list(DEFAULT_CATEGORIES)
    picked = {str(x) for x in raw}
    if not _cfg_read("zhibo_categories_v2", False):
        picked |= set(_MIGRATE_ADD_CATEGORIES)
        try:
            from config import config
            config.save({
                "zhibo_categories": [c for c in CATEGORIES
                                     if c in picked],
                "zhibo_categories_v2": True})
        except (ImportError, OSError, TypeError, ValueError):
            _log.debug("zhibo categories migration save failed",
                       exc_info=True)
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
    # 4K/UHD/2160/超高清是类别标记（归 4K频道）：归一时保留为
    # 「 4K」后缀，CCTV-4K/凤凰4K 与普通台分开成台、不被合并吞掉。
    _is_uhd = any(w in str(name or "").upper() for w in _UHD_KW)

    def _done(out: str) -> str:
        if _is_uhd and "4K" not in out.upper():
            return f"{out} 4K"
        return out

    s = _clean_name(name)
    if not s:
        return _done(str(name or "").strip())
    if s in _ALIAS:
        return _done(_ALIAS[s])
    # CGTN 保留（CGTN纪录等子频道不并入主频道）。
    if s.startswith("CGTN"):
        return _done(s)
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
            return _done(f"CCTV-{num}+" if plus and num == 5
                         else f"CCTV-{num}")
    # 央视无台号别名：央视新闻/CCTV新闻 -> CCTV-13 等。
    m = re.match(r"^(?:CCTV|中央电视台|中央|央视)"
                 r"(综合|财经|综艺|中文国际|体育|电影|国防军事|军事|"
                 r"电视剧|纪录|科教|戏曲|社会与法|新闻|少儿|音乐|"
                 r"奥林匹克|农业农村|农业)(?:频道|台)?$", s)
    if m:
        return _done(f"CCTV-{_CCTV_ALIAS[m.group(1)]}")
    # 中国教育电视台 1/2/4 -> CETV-1 等（与央视区分，不并入）。
    m = re.match(r"^中国教育电视台?(\d)?(?:频道|台)?$", s)
    if m:
        return _done(f"CETV-{m.group(1)}" if m.group(1)
                     else "中国教育电视台")
    # 通用：去「频道」后缀（新闻/综合等区分后缀保留）；
    # 显示名保留原始大小写（Json台 不变 JSON台）。
    disp = _clean_name(name, upper=False)
    if disp.endswith("频道") and len(disp) > 2:
        disp = disp[:-2]
    return _done(_ALIAS.get(s, disp))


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
            "referer": str(ln.get("referer") or ln.get("Referer")
                           or "").strip(),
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


def merge_channels(groups: list[tuple]) -> list[dict]:
    """多组频道合并：同 id 或同台归一同名去重，线路按 url 合并。

    groups 为 [(频道列表, 是否自定义订阅[, 来源标记])]，来源标记
    "guoapp"=guoapp 安装的直播（zhibo 托管）、"custom"=用户自定义
    订阅，缺省按 is_custom 推导。靠前组优先决定频道 id/分区；
    显示名用归一标准名（中央1台/CCTV1 -> CCTV-1），logo 取线路
    最多那条的，缺失字段由后组补齐。线路同 url 取更好的
    alive/kbs/ua。合并来源 id 记入 _ids（EPG/收藏回放用），
    来源标记记入频道 _origins 与每条线路 _origin，同台两边都有
    时两标记并存，管理台/直播库据此区分，不混为一谈。
    """
    out: list[dict] = []
    by_id: dict[str, dict] = {}
    by_name: dict[str, dict] = {}
    for group in groups:
        rows, is_custom = group[0], group[1]
        origin = str(group[2]) if len(group) > 2 and group[2] else (
            "custom" if is_custom else "guoapp")
        for raw in rows or []:
            row = _norm_channel(raw)
            if row is None:
                continue
            canon = canonical_name(row["name"])
            cur = by_id.get(row["id"]) or by_name.get(_norm_name(canon))
            if cur is None:
                cur = dict(row, name=canon, lines=[], _custom=is_custom,
                           _origins=[origin],
                           _ids=list(row.get("_ids") or [row["id"]]),
                           _logo_n=len(row["lines"]) if row.get("logo") else 0)
                out.append(cur)
                by_id[cur["id"]] = cur
                by_name[_norm_name(canon)] = cur
            else:
                cur["_custom"] = bool(cur.get("_custom") or is_custom)
                if origin not in cur.setdefault("_origins", []):
                    cur["_origins"].append(origin)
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
                ln = dict(ln, _custom=is_custom, _origin=origin)
                old = seen.get(ln["url"])
                if old is None:
                    cur["lines"].append(ln)
                    seen[ln["url"]] = ln
                    continue
                if _line_tier(ln) < _line_tier(old):
                    old["alive"] = ln["alive"]
                old["_custom"] = bool(old.get("_custom") or is_custom)
                if old.get("_origin") and old["_origin"] != origin:
                    old["_origin"] = "both"
                old["kbs"] = max(_kbs_of(old.get("kbs")), _kbs_of(ln.get("kbs")))
                if not old.get("ua") and ln.get("ua"):
                    old["ua"] = ln["ua"]
                if not old.get("referer") and ln.get("referer"):
                    old["referer"] = ln["referer"]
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


def _split_url_headers(url: str) -> tuple[str, str, str]:
    """m3u/txt 常见 url|User-Agent=xxx&Referer=yyy 后缀。

    返回 (url, ua, referer)；无后缀时 ua/referer 为空。
    """
    if "|" not in url:
        return url, "", ""
    base, _, suffix = url.partition("|")
    m = re.search(r"(?:user-agent|ua)=([^&|]+)", suffix, re.I)
    r = re.search(r"(?:referer|referrer)=([^&|]+)", suffix, re.I)
    return (base.strip(), m.group(1).strip() if m else "",
            r.group(1).strip() if r else "")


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
                "referer": (attrs.get("http-referrer", "")
                            or attrs.get("referer", "")).strip(),
            }
            continue
        if line.startswith("#EXTGRP:"):
            group = line.split(":", 1)[1].strip()
            continue
        if line.startswith("#EXTVLCOPT:"):
            if pending is not None:
                m = re.search(r"http-user-agent=(.+)$", line, re.I)
                if m:
                    pending["ua"] = m.group(1).strip()
                r = re.search(r"http-referrer=(.+)$", line, re.I)
                if r:
                    pending["referer"] = r.group(1).strip()
            continue
        if line.startswith("#"):
            continue
        if pending is None:
            continue
        url, ua, referer = _split_url_headers(line)
        if pending["name"] and url:
            rows.append({
                "name": pending["name"], "logo": pending["logo"],
                "section": map_section(pending["group"]),
                "group": pending["group"],
                "lines": [{"url": url, "ua": pending["ua"] or ua,
                           "referer": pending["referer"] or referer}],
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
            url, ua, referer = _split_url_headers(item.strip())
            # 常见 url$线路备注 后缀：备注不含 /?&= 时剥掉。
            if "$" in url:
                base, _, note = url.partition("$")
                if note and not re.search(r"[/?&=]", note):
                    url = base.strip()
            if url.lower().startswith(("http://", "https://", "rtmp://",
                                        "rtsp://", "udp://", "rtp://")):
                lines.append({"url": url, "ua": ua,
                              "referer": referer})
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


def fetch_and_cache(fetcher=None, *, force_epg: bool = True,
                    due_only: bool = False) -> dict:
    """刷新启用的直播订阅并落盘；单个失败保留其旧数据。

    无内置频道源：没有订阅时什么都不拉。force_epg 仅为旧调用
    兼容保留（EPG 随订阅一并更新）。due_only=True 时只刷到期的
    订阅（普通 10 小时/托管 15 分钟），手动刷新不传即全刷。
    返回 status()。
    """
    del force_epg
    refresh_subscriptions(fetcher, due_only=due_only)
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


def _url_list(value) -> list[str]:
    if isinstance(value, str):
        value = [value]
    out = []
    for item in value or []:
        url = str(item or "").strip()
        if url and url not in out:
            out.append(url)
    return out


def subscriptions() -> list[dict]:
    """配置里的直播订阅（归一化、去重）。

    普通自定义订阅 [{id,url,enabled}]；托管订阅（guoapp zhibo）另带
    name/origin/module_id/mirror_urls/epg_urls/refresh_minutes，
    channels 与独立 epg.json 配对拉取。托管与手动同 URL 不互相
    吞掉：删模块只删托管那条，用户手动加的仍在。
    """
    raw = _cfg_read("zhibo_subscriptions", [])
    out, seen = [], set()
    for item in raw or []:
        if isinstance(item, str):
            item = {"url": item}
        if not isinstance(item, dict):
            continue
        url = str(item.get("url") or "").strip()
        if not url:
            continue
        origin = str(item.get("origin") or "").strip()
        module_id = str(item.get("module_id") or "").strip()
        sid = str(item.get("id") or _sub_id(url))
        key = (sid, url, origin, module_id)
        if key in seen or any(s["id"] == sid for s in out):
            continue
        if not origin and any(s["url"] == url and not s["origin"]
                              for s in out):
            continue
        seen.add(key)
        try:
            refresh_minutes = int(item.get("refresh_minutes") or 0)
        except (TypeError, ValueError):
            refresh_minutes = 0
        out.append({
            "id": sid,
            "url": url,
            "enabled": item.get("enabled") is not False,
            "name": str(item.get("name") or "").strip(),
            "origin": origin,
            "module_id": module_id,
            "mirror_urls": _url_list(item.get("mirror_urls")),
            "epg_urls": _url_list(item.get("epg_urls")
                                  or item.get("epg_url")),
            "refresh_minutes": (max(5, min(refresh_minutes, 7 * 24 * 60))
                                if refresh_minutes else 0),
        })
    return out


def refresh_interval_s(sub: dict) -> int:
    """单订阅自动刷新间隔：托管订阅 refresh_minutes 优先，默认 10 小时。"""
    minutes = int((sub or {}).get("refresh_minutes") or 0)
    return (minutes if minutes else DEFAULT_REFRESH_MINUTES) * 60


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
            "name": sub.get("name", ""),
            "origin": sub.get("origin", ""),
            "module_id": sub.get("module_id", ""),
            "managed": bool(sub.get("origin")),
            "source_label": ("guoapp安装" if sub.get("origin")
                             else "自定义订阅"),
            "refresh_minutes": int(sub.get("refresh_minutes") or 0),
            "enabled": sub["enabled"],
            "format": rec.get("format", ""),
            "channels": len(rec.get("channels") or []),
            "epg_channels": len(rec.get("epg") or {})
            if isinstance(rec.get("epg"), dict) else 0,
            "epg_generated": rec.get("epg_generated", ""),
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


def subscriptions_due(now: float | None = None) -> bool:
    """任一启用订阅到自动刷新时间（普通 10 小时/托管 15 分钟等）。

    从未拉到数据也算到期；失败过的按各自间隔重试，不在列表请求
    里反复打源站。
    """
    now = float(now if now is not None else time.time())
    with _LOCK:
        _load_disk_locked()
        data = dict(_cache["subs"])
    for sub in subscriptions():
        if not sub["enabled"]:
            continue
        rec = data.get(sub["id"]) or {}
        fetched = float(rec.get("fetched_at") or 0)
        if not (rec.get("channels") or []):
            # 失败记录的 fetched_at 保留旧值；无旧数据时用 last_attempt
            # 防每轮列表请求都重试。
            attempted = float(rec.get("last_attempt_at") or 0)
            if not attempted or now - attempted >= refresh_interval_s(sub):
                return True
            continue
        if now - fetched >= refresh_interval_s(sub):
            return True
    return False


_REFRESH_LOCK = threading.Lock()


def _epg_covers_now(epg, now_ms: int | None = None) -> bool:
    """节目单是否有节目覆盖当前时间（过期文件整份跳过）。"""
    if not isinstance(epg, dict) or not epg:
        return False
    now = int(now_ms if now_ms is not None else time.time() * 1000)
    for rows in epg.values():
        if not isinstance(rows, list):
            continue
        for row in rows:
            if not isinstance(row, (list, tuple)) or len(row) < 2:
                continue
            try:
                start, minutes = int(row[0]), int(row[1])
            except (TypeError, ValueError):
                continue
            if start > 0 and minutes > 0 and start <= now < start + minutes * 60000:
                return True
    return False


def _parse_epg_payload(data) -> tuple[dict, str]:
    if isinstance(data, (bytes, bytearray)):
        data = bytes(data).decode("utf-8-sig", errors="replace")
    if isinstance(data, str):
        data = json.loads(data.lstrip("\ufeff"))
    if isinstance(data, dict) and isinstance(data.get("epg"), dict):
        return data["epg"], str(data.get("generated") or "")
    return parse_epg(data)


def _fetch_channels(sub: dict, fetcher=None):
    """频道清单多镜像逐个试（托管订阅 raw/jsdelivr 兜底）。"""
    urls = [sub["url"]] + [u for u in sub.get("mirror_urls") or []
                           if u != sub["url"]]
    last_exc = None
    for url in urls:
        try:
            rows, fmt, gen, epg = parse_custom_payload(
                _fetch_text(url, fetcher))
            if not rows:
                raise ValueError("订阅无频道")
            return rows, fmt, gen, epg
        except (OSError, ValueError, TypeError, KeyError,
                *_httpx_errors()) as exc:  # 镜像逐个试，最后一个才算失败
            _log.debug("zhibo channels fetch failed: %s", url, exc_info=True)
            last_exc = exc
    raise last_exc or ValueError("订阅无频道")


def _fetch_epg(sub: dict, fetcher=None, old_epg=None,
               old_generated: str = "") -> tuple[dict, str, str]:
    """独立 epg.json 多镜像拉取；过期/失败跳过并保留旧节目单。

    返回 (epg, generated, error)。CDN 缓存 5~10 分钟，真实拉取按
    10 分钟分桶加参数回源（与 zhibo 模块自身策略一致）；测试
    fetcher 不加桶，保持地址可预期。
    """
    urls = list(sub.get("epg_urls") or [])
    if not urls:
        return old_epg or {}, old_generated, ""
    last_exc = None
    for url in urls:
        fetch_url = url
        if fetcher is None:
            bucket = int(time.time() // 600)
            fetch_url = url + ("&" if "?" in url else "?") + f"t={bucket}"
        try:
            epg, gen = _parse_epg_payload(_fetch_text(fetch_url, fetcher))
            if not epg:
                raise ValueError("节目单为空")
            if not _epg_covers_now(epg):
                raise ValueError("节目单已过期")
            return epg, gen, ""
        except (OSError, ValueError, TypeError, KeyError,
                *_httpx_errors()) as exc:  # 镜像逐个试
            _log.debug("zhibo epg fetch failed: %s", url, exc_info=True)
            last_exc = exc
    return (old_epg or {}, old_generated,
            _safe_error(last_exc) if last_exc else "节目单拉取失败")


def refresh_subscriptions(fetcher=None, only_id: str = "",
                          *, due_only: bool = False) -> list[dict]:
    """拉取（启用的）直播订阅；失败保留旧数据并记录错误。

    防重入：定时/手动/启动刷新并发时只跑一轮，其余直接返回
    当前状态（不重复拉取、不清空旧数据）。due_only 只刷到期
    订阅（普通 10 小时/托管 15 分钟）；only_id 手动单刷不受限。
    """
    if not _REFRESH_LOCK.acquire(blocking=False):
        return subscription_status()
    try:
        return _refresh_subscriptions_locked(fetcher, only_id,
                                             due_only=due_only)
    finally:
        _REFRESH_LOCK.release()


def _sub_due(sub: dict, rec: dict, now: float) -> bool:
    if not (rec.get("channels") or []):
        attempted = float(rec.get("last_attempt_at") or 0)
        return not attempted or now - attempted >= refresh_interval_s(sub)
    return now - float(rec.get("fetched_at") or 0) >= refresh_interval_s(sub)


def _refresh_subscriptions_locked(fetcher=None,
                                  only_id: str = "",
                                  *, due_only: bool = False) -> list[dict]:
    now = time.time()
    with _LOCK:
        _load_disk_locked()
        cached = dict(_cache["subs"])
    subs = [s for s in subscriptions()
            if s["enabled"] and (not only_id or s["id"] == only_id)
            and (not due_only or only_id
                 or _sub_due(s, cached.get(s["id"]) or {}, now))]
    for sub in subs:
        with _LOCK:
            _load_disk_locked()
            old = dict(_cache["subs"].get(sub["id"]) or {})
        try:
            rows, fmt, gen, embedded_epg = _fetch_channels(sub, fetcher)
            if sub.get("epg_urls"):
                epg, epg_gen, epg_error = _fetch_epg(
                    sub, fetcher, old.get("epg") or {},
                    str(old.get("epg_generated") or ""))
            else:
                epg, epg_gen, epg_error = embedded_epg, gen, ""
            rec = {"url": sub["url"], "format": fmt, "generated": gen,
                   "channels": rows, "epg": epg,
                   "epg_generated": epg_gen, "epg_error": epg_error,
                   "fetched_at": time.time(),
                   "last_attempt_at": time.time(),
                   "last_ok": True,
                   "last_error": (f"节目单刷新失败，沿用旧节目单：{epg_error}"
                                  if epg_error else "")}
        except (OSError, ValueError, TypeError, KeyError,
                *_httpx_errors()) as exc:  # 拉取失败保留旧数据并明示
            _log.debug("zhibo subscription refresh failed: %s",
                       sub["url"], exc_info=True)
            rec = dict(old, url=sub["url"], last_ok=False,
                       last_error=_safe_error(exc),
                       fetched_at=old.get("fetched_at", 0),
                       last_attempt_at=time.time(),
                       channels=old.get("channels") or [],
                       epg=old.get("epg") or {},
                       epg_generated=old.get("epg_generated", ""),
                       epg_error=old.get("epg_error", ""),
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
            if sub.get("origin"):
                raise ValueError(
                    "托管订阅随模块启停，请在 guoapp 模块里停用/启用")
            sub["enabled"] = bool(enabled_flag)
            hit = True
    if not hit:
        raise ValueError("订阅不存在")
    _save_subscriptions(subs)
    return status()


def _drop_subscription_data(sub_id: str) -> None:
    with _LOCK:
        _load_disk_locked()
        _cache["subs"].pop(sub_id, None)
        _rebuild_epg_locked()
        try:
            _persist_subs_locked()
        except OSError:
            _log.debug("zhibo subs persist failed", exc_info=True)


def remove_subscription(sub_id: str) -> dict:
    subs = subscriptions()
    target = next((s for s in subs if s["id"] == sub_id), None)
    if target is None:
        raise ValueError("订阅不存在")
    if target.get("origin"):
        raise ValueError("托管订阅随模块删除，请在 guoapp 模块里删除")
    _save_subscriptions([s for s in subs if s["id"] != sub_id])
    _drop_subscription_data(sub_id)
    return status()


def upsert_managed_subscription(*, sub_id: str, name: str, url: str,
                                mirror_urls=None, epg_urls=None,
                                origin: str, module_id: str,
                                enabled_flag: bool = True,
                                refresh_minutes: int = 15) -> bool:
    """登记/同步托管直播订阅（guoapp zhibo 勾选安装时调用）。

    只写配置不拉取（拉取走 refresh_subscriptions）；无变化返回
    False，避免状态接口反复同步时反复落盘。
    """
    want = {
        "id": str(sub_id), "url": str(url).strip(),
        "enabled": bool(enabled_flag), "name": str(name or ""),
        "origin": str(origin or ""), "module_id": str(module_id or ""),
        "mirror_urls": _url_list(mirror_urls),
        "epg_urls": _url_list(epg_urls),
        "refresh_minutes": int(refresh_minutes or 0),
    }
    subs = subscriptions()
    for i, sub in enumerate(subs):
        if sub["id"] == want["id"]:
            if all(sub.get(k) == want[k] for k in want):
                return False
            subs[i] = want
            _save_subscriptions(subs)
            with _LOCK:
                _load_disk_locked()
                _rebuild_epg_locked()
            return True
    subs.append(want)
    _save_subscriptions(subs)
    return True


def remove_managed_subscription(sub_id: str) -> bool:
    """移除托管订阅及其落盘频道/EPG（模块删除/未安装同步时）。"""
    subs = subscriptions()
    if not any(s["id"] == sub_id and s.get("origin") for s in subs):
        return False
    _save_subscriptions([s for s in subs if s["id"] != sub_id])
    _drop_subscription_data(sub_id)
    return True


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
    groups: list[tuple[list[dict], bool, str]] = []
    for sub in subscriptions():
        if not sub["enabled"]:
            continue
        rows = (sub_data.get(sub["id"]) or {}).get("channels") or []
        if rows:
            # guoapp 托管（origin=guoapp）与用户自定义订阅分开标记；
            # 两边同台合并时 _origins 并存，启停/删除仍各管各的订阅行。
            managed = bool(sub.get("origin"))
            groups.append((rows, not managed,
                           "guoapp" if managed else "custom"))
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
    epg_generated = max((str((snap["subs"].get(x["id"]) or {}).get(
        "epg_generated") or "") for x in subs_all), default="")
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
    # 上次刷新时间：内存记录优先，重启后用各订阅落盘 fetched_at 最大值。
    last_fetch = snap["last_fetch_at"] or max(
        (float((snap["subs"].get(x["id"]) or {}).get("fetched_at") or 0)
         for x in subs_all), default=0.0)
    return {
        "enabled": enabled(),
        "sections": sections(),
        "all_sections": list(SECTIONS),
        "hide_dead": hide_dead(),
        "direct": direct(),
        "ua": global_ua(),
        "ua_presets": [{"name": n, "value": v} for n, v in UA_PRESETS],
        "ua_auto_proxy": ua_auto_proxy(),
        "auto_refresh": auto_refresh(),
        "refresh_hours": AUTO_REFRESH_HOURS,
        "channels_total": len(pool),
        "channels_merged": len(pool),
        "channels_merged_same": merged_same,
        "channels_visible": visible if enabled() else 0,
        "channels_dead": dead,
        "channels_hidden_dead": dead if hide_dead() else 0,
        "categories": [{"name": c, "label": category_label(c),
                        "enabled": c in picked,
                        "channels": cat_counts[c]} for c in CATEGORIES],
        "channels_hidden_category": hidden_category,
        "custom_channels": sum(1 for r in pool if r.get("_custom")),
        # 分来源计数：同台两边都有时两边各计一次（合并后仍是一张卡）。
        "channels_guoapp": sum(
            1 for r in pool if "guoapp" in (r.get("_origins") or [])),
        "channels_custom": sum(
            1 for r in pool if "custom" in (r.get("_origins") or [])),
        "subscriptions": subs,
        "subscriptions_failed": sum(
            1 for s in subs if s["enabled"] and s["last_ok"] is False),
        "generated": generated,
        "generated_age_days": round(age, 1) if age is not None else None,
        "stale": bool(age is not None and age > 7),
        "epg_generated": epg_generated or generated,
        "epg_channels": len(snap["epg"]),
        "last_fetch_at": last_fetch,
        "last_refresh_at": last_fetch,
        "last_ok": snap["last_ok"],
        "last_error": snap["last_error"],
    }


def _reset_for_test() -> None:
    if _REFRESH_LOCK.locked():
        _REFRESH_LOCK.release()
    with _LOCK:
        _cache.update({"epg": {}, "epg_generated": "", "loaded": False,
                       "last_fetch_at": 0.0, "last_ok": None,
                       "last_error": "", "subs": {}})
