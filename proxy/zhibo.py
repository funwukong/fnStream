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

频道分组：订阅测活实际有多少分组就显示多少分组——管理台分组
列表、飞牛直播库分类、TV 接口 group/category 只用订阅实际分组名
（group-title/#genre#/json 的 group/section 原名），原来的固定
11 类、泛称回落固定类、json 映射分区固定类全部去掉，不再发明
分组名。订阅没给分组的频道归实际空分组（name=""，界面明示
「订阅未分组」）。勾选后显示：显式勾选集持久化
config.zhibo_selected_categories，新分组默认未勾选，未勾选分组
不进直播库/TV；同台多分组须全部勾选才显示（AND，防隐藏泄漏）。
存量迁移只跑一次（zhibo_groups_v3_migrated）：迁移时已显示的
实际分组种子为已勾选，已隐藏/测试成人未勾的不种子，之后出现
的新分组一律默认未勾选。测试/成人默认隐藏不变：成人/测试标记
频道须其实际成人/测试分组被勾选才显示，无成人分组的成人标记
频道保持隐藏。央视/中央/CCTV 类分组排最上、卫视类其次、其余
按订阅出现序，测试/成人组与空分组靠后。广告分类/频道名
（软件作者/捐赠获取等整串命中）整条过滤，不进测活/分组/TV/直播库。
全死分组测活后自动消失（已勾选/已隐藏的暂无活台分组仍列出
可改勾选）；收藏回放不受勾选影响。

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

台标：m3u 属性单/双引号都认，logo/icon 等别名键都收，协议相对
地址（//图床/…）补 https、大写 scheme 归一小写（normalize_logo_url，
存量落盘数据经合并池重归一同样受益）；真实订阅刷新后有界预热
首屏台标进海报缓存（poster_proxy.schedule_logo_prewarm，限量
单飞、失败不入负缓存），整墙取图不再首屏现抓占位。源里没台标
时按池田 2026-12-17 指定仓库 mytv-android/myTVlogo 运行时拉取
logo_list.txt 索引、按台名归一精确匹配兜底（资产不打进包，
只引用原仓库 raw 地址；匹配不准宁缺勿错）。
EPG：订阅自带节目单优先；缺失时按池田指定仓库
mickophoenix/epg 的 pl.xml.gz（XMLTV）运行时拉取，只保留
当前时间窗节目、按台名归一精确匹配补 overview，不打进包。
"""
from __future__ import annotations

import functools
import gzip
import hashlib
import io
import json
import logging
import os
import re
import threading
import unicodedata
import statejson
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, urlsplit

_log = logging.getLogger(__name__)

SOURCE_ID = "zhibo"
# 旧固定 11 类只保留作内部判定（成人/测试门控、央视排序、存量
# 迁移与回退双写），不再是任何显示表面：管理台/直播库/TV 只出
# 订阅实际分组名。判定顺序 18 > 4K > 国外 > 央视 > 港澳台 >
# 卫视 > 少儿 > 体育 > 影视剧场 > 地方 > 其他（见 category_of）。
CATEGORIES = ("18频道", "4K频道", "国外频道", "央视频道", "港澳台",
              "卫视频道", "少儿", "体育", "影视剧场", "地方频道", "其他")
# 老口径默认勾选（仅存量迁移/回退双写用，新分组默认未勾选）。
DEFAULT_CATEGORIES = [c for c in CATEGORIES if c != "18频道"]
# 显示名映射：老配置内部键「18频道」显示「测试频道」；实际空
# 分组 name="" 明示「订阅未分组」，不发明固定类名冒充订阅分组。
CATEGORY_LABELS = {"18频道": "测试频道", "": "订阅未分组"}


def category_label(category: str) -> str:
    """分组显示名：实际分组原名，空分组明示订阅未分组。"""
    name = str(category or "")
    return CATEGORY_LABELS.get(name, name)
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
# 台标/EPG 兜底源（池田 2026-12-17 指定仓库；运行时拉取缓存，
# 资产不打进包）：logo_list.txt 为 img/<台名>.png 文件名索引
# （约 6.7k 条/83KB，AGPL-3.0 仓库，只引用 raw 地址不分发资产）；
# pl.xml.gz 为 XMLTV 节目单（约 510 台/2MB gz，e.xml 原文 55MB
# 不拉）。台标索引 7 天刷一次，EPG 12 小时刷一次，只保留
# [now-2h, now+36h] 窗口节目防内存/落盘膨胀。
_LOGO_INDEX_URL = ("https://raw.githubusercontent.com/"
                   "mytv-android/myTVlogo/main/logo_list.txt")
_LOGO_IMG_BASE = ("https://raw.githubusercontent.com/"
                  "mytv-android/myTVlogo/main/img/")
_EPG_XML_URL = ("https://raw.githubusercontent.com/"
                "mickophoenix/epg/main/pl.xml.gz")
_LOGO_META_INTERVAL_S = 7 * 24 * 3600
_EPG_META_INTERVAL_S = 12 * 3600
_MAX_LOGO_INDEX_BYTES = 1024 * 1024
_MAX_EPG_GZ_BYTES = 8 * 1024 * 1024


_LOCK = threading.Lock()
# 合并池构建单飞锁：并发请求只让一个线程做全量 merge，其余等
# 同一版本结果，避免每次列表/计数请求都重算饿死事件循环。
_POOL_LOCK = threading.Lock()
_cache: dict = {"epg": {}, "epg_generated": "", "loaded": False,
                "last_fetch_at": 0.0, "last_ok": None, "last_error": "",
                # sub_id -> {url, format, generated, channels, fetched_at,
                #             last_ok, last_error}
                "subs": {},
                # 直播数据版本号：订阅频道/EPG 真实变化、落盘载入、
                # 订阅增删启停导致 EPG 重建时递增（进程内单调，reset
                # 也不回退，防 providers/app 缓存键跨代碰撞）。合并池、
                # channels/total、titles/briefs 共用同一版本失效。
                "version": 0,
                # EPG 当前对应的启用订阅指纹；指纹变了先重建 EPG。
                "epg_key": None,
                # 合并池快照 {key, rows, stats} 与 channels 变体缓存
                # {variant_key: rows 元组}，均只存内部引用，对外拷贝。
                "pool": None,
                "channels_cache": {},
                # 台标/EPG 兜底索引（运行时拉取落盘 zhibo_meta.json）：
                # meta_logo {台名归一键: 文件名}、meta_epg {键: 节目行}。
                "meta_logo": {}, "meta_epg": {},
                "meta_logo_at": 0.0, "meta_epg_at": 0.0,
                "meta_error": ""}
_META_LOCK = threading.Lock()


def _bump_data_version_locked() -> None:
    """数据版本递增并清派生缓存（调用时须持 _LOCK）。"""
    _cache["version"] = int(_cache.get("version") or 0) + 1
    _cache["pool"] = None
    _cache["channels_cache"] = {}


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


def _meta_path() -> Path:
    return _state_dir() / "zhibo_meta.json"


def reset_subscriptions() -> dict:
    """一键重置：清直播订阅与频道/EPG/元数据落盘，回到无订阅
    无频道状态。config.zhibo_subscriptions 由调用方同步清空。"""
    cleared = []
    for path in (_subs_path(), _channels_path(), _epg_path(),
                 _meta_path()):
        try:
            if path.exists():
                path.unlink()
                cleared.append(path.name)
        except OSError:
            _log.debug("zhibo reset unlink failed: %s", path,
                       exc_info=True)
    with _LOCK:
        _cache["pool"] = None
        _cache["channels_cache"] = {}
        _cache["subs"] = {}
        _cache["epg"] = {}
        _cache["meta_logo"] = {}
        _cache["meta_epg"] = {}
        _cache["meta_logo_at"] = 0.0
        _cache["meta_epg_at"] = 0.0
        _cache["epg_key"] = None
        _cache["loaded"] = False
        _cache["version"] = int(_cache.get("version") or 0) + 1
    return {"files_cleared": cleared}


def _atomic_write_json(path: Path, data: dict, *,
                       backup: bool = False) -> None:
    statejson.atomic_write_json(path, data, backup=backup)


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


# 测试频道分组标记（简繁/混排）：18+ 改名测试频道后，订阅分组
# group-title="测试频道"/「測試頻道_0799」是唯一归类信号，台名
# 本身（XXL/Playboy TV 等）多半不含成人关键词。修 bug「订阅
# 测试频道无法在测试频道类别显示」：此前 _classify_text 不认
# 该标记，分组兜底落空，频道散进其他/国外等类，勾选测试频道
# 也看不到。
_TEST_GROUP_MARKERS = ("测试频道", "測試頻道", "测试頻道", "測試频道")


def _is_test_group(text: str) -> bool:
    return any(w in str(text or "") for w in _TEST_GROUP_MARKERS)


def _classify_text(text: str) -> str | None:
    raw = str(text or "").upper()
    norm = re.sub(r"[\s\-_·.]+", "", raw)
    if not norm:
        return None
    if _is_test_group(text):
        return "18频道"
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
    """内部固定类判定（成人门控/排序/存量迁移用，不是显示分组）。

    名称关键词优先，订阅分组/section 兜底，未命中归其他；判定
    顺序 18 > 4K > 国外 > 央视 > 港澳台 > 卫视 > 少儿 > 体育 >
    影视剧场 > 地方 > 其他。显示表面只用实际分组，见
    _row_dynamic_categories。
    """
    groups: list[str] = []
    if isinstance(row, dict):
        name = str(row.get("name") or "")
        group = group or str(row.get("group") or "")
        section = section or str(row.get("section") or "")
        groups = [str(g or "") for g in row.get("_groups") or []]
    else:
        name = str(row or "")
    if _is_test_group(group) or _is_test_group(section) \
            or any(_is_test_group(g) for g in groups):
        return "18频道"
    return (_classify_text(name) or _classify_text(group)
            or _classify_text(section) or "其他")


def enabled_categories() -> list[str]:
    """老固定类勾选（仅存量迁移/回退双写读，不是显示口径）。

    老配置迁移（zhibo_categories_v2，只跑一次）：已存勾选自动
    补勾 4K频道+国外频道，不补 18频道。
    """
    raw = _cfg_read("zhibo_categories", None)
    if not isinstance(raw, list):
        return list(DEFAULT_CATEGORIES)
    _label_to_key = {"测试频道": "18频道"}
    picked = {_label_to_key.get(str(x), str(x)) for x in raw}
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


def _clean_group(text) -> str:
    return str(text or "").replace("\r", " ").replace(
        "\n", " ")[:64].strip()


def _row_dynamic_categories(row) -> list[str]:
    """频道所属全部订阅实际分组（勾选与显示的唯一真源）。

    有多少分组列多少：同台多分组全部保留，emoji/简繁变体按
    归一键合并为一个勾选框（显示首个实际写法）；泛称分组
    （直播/其他/默认等）是订阅写明的实际分组，原样出组，不再
    回落固定类；json 只有 section 时 section 原名即实际分组
    （央卫视/地方台/港澳台/影视不再映射成固定类）；订阅没给
    分组返回 [""] 实际空分组（界面明示订阅未分组），不塞
    固定类。存量行 section="自定义" 是旧代码发明的默认值，
    按空分组处理（m3u/txt 显式 group="自定义" 仍是实际分组）。
    """
    raw: list = []
    if isinstance(row, dict):
        raw = [row.get("group"), *(row.get("_groups") or [])]
        if not any(str(g or "").strip() for g in raw):
            section = _clean_group(row.get("section"))
            raw = [section] if section and section != "自定义" else []
    out: list[str] = []
    seen: set[str] = set()
    for g in raw:
        name = _clean_group(g)
        if not name:
            continue
        norm = _category_norm(name)
        if not norm or norm in seen:
            continue
        seen.add(norm)
        out.append(name)
    return out or [""]


# 实际分组别名（新口径命名；dynamic 旧名保留兼容调用方）。
actual_groups = _row_dynamic_categories


def _row_actual_group_names(row) -> list[str]:
    """非空实际分组名清单（合并池记 _groups 用，空分组不记名）。"""
    return [g for g in _row_dynamic_categories(row) if g]


def _is_adult_group(name) -> bool:
    """实际分组名本身是测试/成人分组（勾选它才放行成人标记台）。"""
    text = _clean_group(name)
    return bool(text) and (_is_test_group(text)
                           or _classify_text(text) == "18频道")


def _is_adult_row(row) -> bool:
    """成人/测试标记频道（内部判定，不发明显示分组）。"""
    if isinstance(row, dict) and "_adult" in row:
        return bool(row["_adult"])
    return category_of(row) == "18频道"


def _group_rank(name) -> int:
    """分组排序档：央视/中央/CCTV 最上，卫视其次，其余订阅原序，
    测试/成人组靠后，空分组最后。"""
    text = _clean_group(name)
    if not text:
        return 4
    if _is_adult_group(text):
        return 3
    norm = _category_norm(text)
    if "cctv" in norm or "cgtn" in norm or "央视" in text \
            or "中央" in text or text.startswith("央卫"):
        return 0
    if "卫视" in text:
        return 1
    return 2


def _primary_group(groups: list[str]) -> str:
    """主分组（直播库/TV 显示名）：央视类优先，其余按原序首个；
    测试/成人组不抢主位（同台普通分组作显示名，勾选仍 AND）。"""
    return min(enumerate(groups),
               key=lambda x: (_group_rank(x[1]), x[0]))[1]


def dynamic_category(row) -> str:
    """主实际分组名（空分组返回 ""，显示名见 category_label）。"""
    if isinstance(row, dict) and row.get("_actual_groups"):
        return _primary_group(list(row["_actual_groups"]))
    return _primary_group(_row_dynamic_categories(row))


def _clean_group_list(raw, *, limit: int = 4096) -> list[str]:
    """勾选/呈现/隐藏清单清洗：保空分组 ""，按归一键去重。"""
    out: list[str] = []
    seen: set[str] = set()
    for x in list(raw or [])[:limit]:
        name = _clean_group(x)
        norm = _category_norm(name)
        if norm in seen:
            continue
        seen.add(norm)
        out.append(name)
    return out


def hidden_categories() -> list[str]:
    """老隐藏集（存量迁移种子与回退双写；新口径以勾选集为准）。

    显示名「测试频道」映射回内部键「18频道」保老匹配；空分组
    "" 原样保留。
    """
    raw = _cfg_read("zhibo_hidden_categories", [])
    if not isinstance(raw, list):
        return []
    out = []
    for name in _clean_group_list(raw):
        if name == "测试频道":
            name = "18频道"
        if name not in out:
            out.append(name)
    return out


def selected_categories() -> list[str]:
    """显式勾选的实际分组（勾选后显示的真源；""=空分组）。

    未迁移时先按存量已显示分组种子迁移（见
    _ensure_groups_migrated），之后新分组不在集内即未勾选。
    """
    if not _cfg_read("zhibo_groups_v3_migrated", False):
        _ensure_groups_migrated()
    raw = _cfg_read("zhibo_selected_categories", [])
    return _clean_group_list(raw) if isinstance(raw, list) else []


def _selected_norms(selected=None) -> frozenset:
    if selected is None:
        selected = selected_categories()
    return frozenset(_category_norm(x) for x in selected)


def _ensure_groups_migrated(rows=None) -> list[str]:
    """存量迁移（只跑一次）：已显示实际分组种子为已勾选。

    种子口径：实际分组不在老隐藏集内、且老口径下曾显示——
    普通实际分组老默认显示故种子；实际分组名恰为固定类时按
    老固定勾选；测试/成人分组按老 18 勾选（默认不种子）；
    空分组曾有非成人台显示过才种子（整组同进同出）。订阅已
    配置但数据尚未到达（池为空）时不落迁移标记，等数据到达
    再种子，避免存量分组被误判新分组全未勾；无订阅时直接
    落标记，之后添加的订阅分组全是新分组默认未勾选。添加/
    刷新订阅前调用本函数，先种子旧分组再进新分组。
    返回种子勾选集（已迁移时返回现勾选集）。
    """
    if _cfg_read("zhibo_groups_v3_migrated", False):
        raw = _cfg_read("zhibo_selected_categories", [])
        return _clean_group_list(raw) if isinstance(raw, list) else []
    if rows is None:
        rows = _pool_snapshot()["rows"]
    if not rows and subscriptions():
        return []  # 数据未到，不落标记（显示暂空，种子待数据）
    picked_fixed = set(enabled_categories())
    hidden_norms = _hidden_norms()
    adult_ticked = "18频道" in picked_fixed \
        and _category_norm("18频道") not in hidden_norms
    seeded: list[str] = []
    seen: set[str] = set()
    empty_shown = False
    for r in rows:
        if _is_ad_row(r):
            continue
        for name in _row_dynamic_categories(r):
            norm = _category_norm(name)
            if norm in seen:
                continue
            if not name:
                if not _is_adult_row(r) \
                        and category_of(r) in picked_fixed \
                        and _category_norm(category_of(r)) \
                        not in hidden_norms:
                    empty_shown = True
                continue
            seen.add(norm)
            if norm in hidden_norms:
                continue
            if _is_adult_group(name):
                if adult_ticked:
                    seeded.append(name)
            elif name in CATEGORIES:
                if name in picked_fixed:
                    seeded.append(name)
            else:
                seeded.append(name)
    if empty_shown and "" not in hidden_norms:
        seeded.append("")
    try:
        from config import config
        config.save({"zhibo_selected_categories": seeded,
                     "zhibo_groups_v3_migrated": True})
    except (ImportError, OSError, TypeError, ValueError):
        _log.debug("zhibo groups v3 migration save failed",
                   exc_info=True)
    return seeded


# 分类名归一化：去 emoji/符号/空白、全半角与大小写统一、常见繁体
# 类别字转简体。修 bug「管理台勾隐藏 app 仍全部显示」：订阅分组
# 带 emoji/空格/符号变体（如「📺 探索」vs「探索」）时旧精确匹配
# 对不上，隐藏集形同虚设。
_CATEGORY_TRAD = str.maketrans({
    "衛": "卫", "視": "视", "頻": "频", "國": "国", "際": "际",
    "兒": "儿", "體": "体", "劇": "剧", "場": "场", "區": "区",
    "聞": "闻", "財": "财", "經": "经", "綜": "综", "藝": "艺",
    "戲": "戏", "紀": "纪", "錄": "录", "樂": "乐", "動": "动",
    "畫": "画", "這": "这", "裡": "里", "麼": "么",
})
_TEST_CATEGORY_NORMS = {"测试频道", "測試頻道", "测试頻道", "測試频道"}


def _category_norm(text) -> str:
    """分类名匹配键：只留字母数字（CJK 亦然），其余全丢。"""
    s = unicodedata.normalize(
        "NFKC", str(text or "")).translate(_CATEGORY_TRAD).casefold()
    s = "".join(ch for ch in s if ch.isalnum())
    # 显示名与内部键同键：隐藏「测试频道」== 隐藏「18频道」。
    return "18频道" if s in _TEST_CATEGORY_NORMS else s


# 广告分类/频道名整串词表：分类名或频道名归一化后包含整串即
# 整条过滤（不进测活/分类/status/TV/直播库）。只认整串包含，
# 正常台名含 4K/港澳台等片段不误杀（如 CCTV-4K、港澳台直播）。
_AD_KEYWORDS = (
    "软件作者", "资源宝藏库", "制作维护", "捐赠5元获取", "频道密码",
    "捐赠10元可获取", "4K高清影视软件2个", "最新本版电视家",
    "捐赠30元可获取", "最新港澳台直播", "65元U盘版港澳台软件",
    "包稳定流畅长期能用", "含10个电视应用", "捐赠后留言领取",
    "感谢支持",
)
_AD_NORMS = tuple(_category_norm(w) for w in _AD_KEYWORDS)


def _is_ad_text(text) -> bool:
    norm = _category_norm(text)
    return bool(norm) and any(w in norm for w in _AD_NORMS)


def _is_ad_row(row) -> bool:
    """频道行任一表面（名/分组/section/合并分组）命中广告即过滤。"""
    if not isinstance(row, dict):
        return _is_ad_text(row)
    vals = [row.get("name"), row.get("group"), row.get("section")]
    vals += list(row.get("_groups") or [])
    return any(_is_ad_text(v) for v in vals)


def _hidden_norms(hidden=None) -> frozenset:
    """老隐藏集归一键（含空分组 ""，供迁移/回退/旧隐藏门控）。"""
    if hidden is None:
        hidden = hidden_categories()
    return frozenset(_category_norm(x) for x in hidden)


def _row_category_norms(row) -> frozenset:
    """频道全部实际分组归一键（含空分组 ""）。同台多分组任一
    未勾选即整台不显示（AND，修多分组隐藏泄漏）。"""
    groups = row.get("_actual_groups") if isinstance(row, dict) else None
    if not groups:
        groups = _row_dynamic_categories(row)
    return frozenset(_category_norm(g) for g in groups)


def _row_selected(row, selected_norms, legacy_fixed_hidden=None) -> bool:
    """勾选后显示：全部实际分组都勾选，且成人门控放行。

    成人/测试标记频道还须有实际成人/测试分组（该分组已在
    AND 内被勾选才放行）；无成人分组的成人标记台保持隐藏，
    不发明 18频道勾选框。老隐藏集里的固定类名（如卫视频道）
    在用户下一次改勾选前仍作行级门控，存量隐藏不泄漏；改
    勾选保存时该旧门控被清除（见 merge_selected_save）。
    """
    norms = row.get("_cat_norms") if isinstance(row, dict) else None
    if not norms:
        norms = _row_category_norms(row)
    if not norms <= selected_norms:
        return False
    if _is_adult_row(row):
        groups = row.get("_actual_groups") \
            if isinstance(row, dict) else None
        if not groups:
            groups = _row_dynamic_categories(row)
        if not any(_is_adult_group(g) for g in groups):
            return False
    if legacy_fixed_hidden is None:
        legacy_fixed_hidden = _hidden_norms() & {
            _category_norm(c) for c in CATEGORIES}
    fixed_norm = _category_norm(
        row.get("_category") if isinstance(row, dict) else None
        or category_of(row))
    if legacy_fixed_hidden and fixed_norm in legacy_fixed_hidden:
        # 实际分组名恰为该固定类且已被勾选时不挡（勾选保存会
        # 同步清掉隐藏记录，此处防双写未清的中间态误挡）。
        if fixed_norm not in norms:
            return False
    return True


def merge_selected_save(submitted, present=None) -> tuple[list, list]:
    """保存勾选集，返回 (selected, hidden 双写)。

    present 为本次管理台呈现的全部勾选框（前端提交；缺省按
    当前活台分组）：呈现过且未勾的移出勾选集，未呈现的存量
    勾选原样保留（暂无活台分组不因保存其他设置被抹掉，修
    「隐藏记录被抹掉」同类病灶）。hidden 双写供回退旧包：
    呈现未勾 + 未呈现存量隐藏；勾选真变化时清掉老固定类
    隐藏门控（新口径下以实际分组勾选为准）。
    """
    _ensure_groups_migrated()
    if present is None:
        present, _counts = _live_category_counts(
            _pool_snapshot()["rows"], hide_dead=hide_dead())
    present = _clean_group_list(present)
    present_norms = {_category_norm(x) for x in present}
    submitted = _clean_group_list(submitted)
    stored = selected_categories()
    selected: list[str] = []
    seen: set[str] = set()
    for name in submitted + stored:
        norm = _category_norm(name)
        if norm in seen:
            continue
        if name not in submitted and norm in present_norms:
            continue  # 本次呈现过且未勾 = 用户取消勾选
        seen.add(norm)
        selected.append(name)
    selected_norms = {_category_norm(x) for x in selected}
    changed = selected_norms != {_category_norm(x) for x in stored}
    hidden: list[str] = []
    hseen: set[str] = set()
    for name in present:
        norm = _category_norm(name)
        if norm not in selected_norms and norm not in hseen:
            hseen.add(norm)
            hidden.append("18频道" if name == "测试频道" else name)
    for name in hidden_categories():
        norm = _category_norm(name)
        if norm in hseen or norm in present_norms \
                or norm in selected_norms:
            continue
        if changed and name in CATEGORIES:
            continue  # 新口径改勾选后老固定类隐藏门控清除
        hseen.add(norm)
        hidden.append(name)
    return selected, hidden


def legacy_fixed_categories(selected) -> list[str]:
    """回退双写老固定勾选：非成人固定类全勾（旧包靠隐藏集挡
    未勾实际分组），测试/成人实际分组已勾才补 18频道。"""
    out = list(DEFAULT_CATEGORIES)
    if any(_is_adult_group(x) for x in selected):
        out.insert(0, "18频道")
    return out


def merge_hidden_save(submitted, present=None) -> list[str]:
    """兼容旧保存形态：hidden 提交翻译为勾选后返回 hidden 双写。

    新管理台走 selected_categories；旧客户端只发 hidden 时，
    呈现分组中未隐藏的视为勾选。
    """
    if present is None:
        present, _counts = _live_category_counts(
            _pool_snapshot()["rows"], hide_dead=hide_dead())
    present = _clean_group_list(present)
    hidden_norms = _hidden_norms(submitted)
    submitted_selected = [x for x in present
                          if _category_norm(x) not in hidden_norms]
    _selected, hidden = merge_selected_save(submitted_selected, present)
    return hidden


def _live_category_counts(rows, *, hide_dead: bool = True
                          ) -> tuple[list[str], dict]:
    """测活实际分组及成员台数，央视类最上、卫视其次、其余原序。

    同台多分组每组都计数（各组之和可大于频道总数），emoji/
    简繁变体合并一个分组，空分组以 "" 计数。全死分组不出现
    （测活实际有多少出多少）；hide_dead 关时失效台照样进库，
    其分组同样列出可勾选。
    """
    counts: dict[str, int] = {}
    display: dict[str, str] = {}
    seen: list[str] = []
    for r in rows:
        if r.get("_probe_dead") or _is_ad_row(r) \
                or (hide_dead and not r.get("_visible")):
            continue
        for cat in _row_dynamic_categories(r):
            norm = _category_norm(cat)
            if norm not in display:
                display[norm] = cat
                counts[cat] = 0
                seen.append(cat)
            counts[display[norm]] += 1
    order = sorted(enumerate(seen),
                   key=lambda x: (_group_rank(x[1]), x[0]))
    return [name for _i, name in order], counts


def sections() -> list[str]:
    """兼容旧状态字段：不再按分区过滤，恒返回空。"""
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


@functools.lru_cache(maxsize=8192)
def _canonical_name_cached(name: str) -> str:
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


def canonical_name(name: str) -> str:
    """频道名归一（有界 memo：同名跨订阅/刷新反复出现，不重复正则清洗）。"""
    return _canonical_name_cached(str(name or ""))


def _derived_id(name: str) -> str:
    return "custom_" + hashlib.md5(
        _norm_name(canonical_name(name)).encode("utf-8")).hexdigest()[:12]


def map_section(group: str, default: str = "") -> str:
    """订阅分组原名（兼容旧名）：不再映射分区，写什么显示什么。"""
    return str(group or "").strip() or default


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


# 台标别名键（优先级序）：不同订阅写法不一，tvg-logo 是 m3u 标准，
# logo/icon 是 channels.json 与部分 m3u 的常见别名。键名大小写不敏感。
_LOGO_KEYS = ("tvg-logo", "logo", "icon", "tvg_logo", "logo-url",
              "logo_url", "icon-url", "icon_url", "tvg-icon")


def normalize_logo_url(value) -> str:
    """台标地址归一（修「台标解析丢非标准写法」）。

    剥首尾空白与成对引号（单/双）；协议相对 //图床/… 补 https:；
    HTTP://、Https:// 等大写 scheme 归一小写（下游 inject/海报
    代理只认小写 http 开头，不归一整墙占位）。其余形态（相对
    路径、data: 等）原样保留，不臆造地址、不拼第三方图床兜底。
    """
    s = str(value or "").strip()
    if len(s) >= 2 and s[0] == s[-1] and s[0] in ("'", '"'):
        s = s[1:-1].strip()
    if s.startswith("//"):
        s = "https:" + s
    m = re.match(r"(https?)://", s, re.I)
    if m:
        s = m.group(1).lower() + "://" + s[m.end():]
    return s


def _logo_of(row: dict) -> str:
    """频道行 -> 台标地址（别名键 + 大小写不敏感，归一后返回）。"""
    for key in _LOGO_KEYS:
        val = row.get(key)
        if isinstance(val, str) and val.strip():
            return normalize_logo_url(val)
    lowered = {str(k).lower(): v for k, v in row.items()}
    for key in _LOGO_KEYS:
        val = lowered.get(key)
        if isinstance(val, str) and val.strip():
            return normalize_logo_url(val)
    return ""


def _norm_channel(row, *, default_section: str = "") -> dict | None:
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
    # section/group 原名保留，不映射分区；无分组 section 为空
    # （实际空分组），不发明「自定义」。
    section = str(row.get("section") or row.get("group")
                  or default_section or "").strip()
    out = {"id": cid, "name": name, "section": section,
           "group": str(row.get("group") or ""),
           "logo": _logo_of(row),
           "lines": lines}
    if isinstance(row.get("_ids"), list) and row["_ids"]:
        out["_ids"] = [str(x) for x in row["_ids"]]
    # 同台多分组必须穿过归一保留：解析期同名合并已把各分组记入
    # _groups，旧逻辑在此丢弃，池里只剩首组，隐藏第二分组泄漏。
    if isinstance(row.get("_groups"), list) and row["_groups"]:
        out["_groups"] = [str(x) for x in row["_groups"][:32]
                          if str(x or "").strip()]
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
            # 广告分类/频道整条过滤：原始行与归一后都查。
            # 在合并池入口过滤，测活/status/TV/直播库全表面一致。
            if _is_ad_row(raw) or _is_ad_row(row):
                continue
            canon = canonical_name(row["name"])
            cur = by_id.get(row["id"]) or by_name.get(_norm_name(canon))
            if cur is None:
                cur = dict(row, name=canon, lines=[], _custom=is_custom,
                           _origins=[origin],
                           # 只记实际分组：有 group/_groups 时
                           # section 不另造幻影分组（存量行 section
                           # 可能是旧映射名）；无 group 时 section
                           # 原名即实际分组（json 分区原名）。
                           _groups=_row_actual_group_names(row),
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
                # 同台多订阅分组全保留：先到普通分组、后到测试频道
                # 分组时，分类判定仍能看到测试标记（不被首组吞掉）。
                for _g in _row_actual_group_names(row):
                    if _g and _g not in cur.setdefault("_groups", []):
                        cur["_groups"].append(_g)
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


# 属性值单/双引号都认（修「台标解析丢非标准写法」：不少订阅
# tvg-logo='…' 单引号，旧正则只认双引号，台标与分组整行丢弃）。
_ATTR_RE = re.compile(r"""([\w-]+)=(?:\"([^\"]*)\"|'([^']*)')""")


def _parse_attrs(text: str) -> dict:
    return {k.lower(): (dq if dq else sq)
            for k, dq, sq in _ATTR_RE.findall(text)}


def _extinf_name(rest: str) -> tuple[dict, str]:
    """#EXTINF 行后半段 -> (属性 dict, 频道名)。逗号在引号外才算分隔。

    引号只在属性值位置（紧跟 =）开启，避免未加引号值里的撇号
    （如 tvg-name=Bob's）误开引号把分隔逗号吞掉。
    """
    quote = ""
    for i, ch in enumerate(rest):
        if quote:
            if ch == quote:
                quote = ""
        elif ch in ("\"", "'") and i > 0 and rest[i - 1] == "=":
            quote = ch
        elif ch == ",":
            return _parse_attrs(rest[:i]), rest[i + 1:].strip()
    return _parse_attrs(rest), ""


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
                # 台标别名（tvg-logo 标准、logo/icon 常见变体），
                # 归一（//补 https/大写 scheme）在 _norm_channel。
                "logo": next((attrs[k].strip() for k in _LOGO_KEYS
                              if attrs.get(k, "").strip()), ""),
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
                "section": pending["group"],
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
                         "section": group, "group": group,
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


# ---------------- 台标/EPG 兜底索引（运行时拉取） ----------------

def _meta_key(name: str) -> str:
    """台标/EPG 匹配键：同台归一后清洗（CCTV-1/CCTV1/中央1台同键）。

    只做精确归一匹配，不做模糊/子串——匹配不准宁缺勿错，
    防张冠李戴（北京卫视≠北京台靠 canonical_name 本身区分）。
    """
    key = _clean_name(canonical_name(str(name or "")))
    # 澳門/HOY 别名小表（繁简与写法差异，精确映射防张冠李戴）：
    # 索引与查询同走此键，两边写法 converge 到同一键。
    for trad, simp in (("澳門", "澳门"), ("蓮", "莲"), ("視", "视"),
                       ("體", "体"), ("資訊", "资讯"), ("綜", "综"),
                       ("廣", "广"), ("東", "东"), ("臺", "台"),
                       ("灣", "湾"), ("鳳", "凤"), ("衛", "卫")):
        key = key.replace(trad, simp)
    if key.startswith("HOYTV"):
        key = "HOY" + key[5:]
    return key


def _parse_logo_index(text: str) -> dict:
    """logo_list.txt（每行一个 img 文件名主干）-> {匹配键: 文件名}。

    同键多文件（如 CCTV1 与 CCTV-1）优先无前导 -、更短者；
    前导 - 的条目文件真实存在（-CCTV1.png），不丢弃只降优先。
    """
    out: dict[str, str] = {}
    for line in str(text or "").splitlines():
        stem = line.strip()
        if not stem or "/" in stem or "\\" in stem:
            continue
        if stem.lower().endswith(".png"):
            stem = stem[:-4]
        key = _meta_key(stem.lstrip("-"))
        if not key:
            continue
        cur = out.get(key)
        if cur is None or (cur.startswith("-") and not stem.startswith("-")) \
                or (cur.startswith("-") == stem.startswith("-")
                    and len(stem) < len(cur)):
            out[key] = stem
    return out


def _xmltv_time_ms(value: str) -> int:
    """XMLTV 时间 YYYYMMDDHHMMSS +ZZZZ -> epoch ms（手切防 strptime 慢）。"""
    s = str(value or "").strip()
    dt = datetime(int(s[0:4]), int(s[4:6]), int(s[6:8]),
                  int(s[8:10]), int(s[10:12]), int(s[12:14]),
                  tzinfo=timezone.utc)
    offset = 0
    tail = s[14:].strip()
    if len(tail) >= 5 and tail[0] in "+-":
        sign = 1 if tail[0] == "+" else -1
        offset = sign * (int(tail[1:3]) * 60 + int(tail[3:5])) * 60000
    return int(dt.timestamp() * 1000) - offset


def _parse_xmltv_epg(data: bytes, now_ms: int | None = None) -> dict:
    """XMLTV（可 gzip）-> {匹配键: [[start_ms, 分钟, 标题], ...]}。

    只保留 [now-2h, now+36h] 窗口节目（overview 只需正在播/下一个，
    全量 14 万条不进内存/落盘）；同键多频道（CCTV-4 与 CCTV-4
    欧洲归一同键时）保留节目更多者，不合并防串台。
    """
    raw = bytes(data or b"")
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    now = int(now_ms if now_ms is not None else time.time() * 1000)
    lo, hi = now - 2 * 3600 * 1000, now + 36 * 3600 * 1000
    by_channel: dict[str, list] = {}
    for _event, elem in ET.iterparse(io.BytesIO(raw), events=("end",)):
        if elem.tag != "programme":
            continue
        try:
            channel = str(elem.get("channel") or "").strip()
            start_s, stop_s = elem.get("start") or "", elem.get("stop") or ""
            title_el = elem.find("title")
            title = (title_el.text or "").strip() if title_el is not None else ""
            if not channel or not title:
                continue
            start = _xmltv_time_ms(start_s)
            stop = _xmltv_time_ms(stop_s)
        except (ValueError, TypeError, OverflowError):
            continue
        finally:
            elem.clear()
        if stop <= lo or start > hi or stop <= start:
            continue
        minutes = max(1, (stop - start) // 60000)
        by_channel.setdefault(channel, []).append([start, minutes, title])
    out: dict[str, list] = {}
    for channel, rows in by_channel.items():
        key = _meta_key(channel)
        if not key:
            continue
        rows.sort(key=lambda r: r[0])
        if key not in out or len(rows) > len(out[key]):
            out[key] = rows
    return out


def _fetch_bytes(url: str, fetcher=None, max_bytes: int = 0) -> bytes:
    if fetcher is not None:
        data = fetcher(url)
        if isinstance(data, str):
            data = data.encode("utf-8")
        data = bytes(data or b"")
    else:
        import netutil
        with netutil.sync_client(timeout=30.0) as client:
            r = client.get(url, headers={"User-Agent": "Mozilla/5.0"})
            r.raise_for_status()
            data = r.content
    if max_bytes and len(data) > max_bytes:
        raise ValueError("兜底索引内容过大")
    return data


def _persist_meta_locked() -> None:
    _atomic_write_json(_meta_path(), {
        "logo": _cache["meta_logo"], "epg": _cache["meta_epg"],
        "logo_at": _cache["meta_logo_at"],
        "epg_at": _cache["meta_epg_at"]})


def _load_meta_locked() -> None:
    raw = statejson.read_json(_meta_path(), None, want_dict=True)
    if not isinstance(raw, dict):
        return
    if isinstance(raw.get("logo"), dict):
        _cache["meta_logo"] = {str(k): str(v)
                               for k, v in raw["logo"].items()}
    if isinstance(raw.get("epg"), dict):
        _cache["meta_epg"] = {str(k): v for k, v in raw["epg"].items()
                              if isinstance(v, list)}
    _cache["meta_logo_at"] = float(raw.get("logo_at") or 0)
    _cache["meta_epg_at"] = float(raw.get("epg_at") or 0)


def refresh_meta(fetcher=None, *, force: bool = False) -> dict:
    """拉取台标/EPG 兜底索引（到期才拉，失败保留旧索引）。

    单飞；无启用订阅时不拉（无内置频道时不产生外部请求）。
    成功更新后 bump 数据版本，合并池重建时补台标、overview
    补节目单。返回覆盖统计。
    """
    if not any(s["enabled"] for s in subscriptions()):
        return {"skipped": "no_subscription", "changed": False,
                "error": "", "logo_channels": 0, "epg_channels": 0}
    if not _META_LOCK.acquire(blocking=False):
        return {"skipped": "busy", "changed": False, "error": "",
                "logo_channels": len(_cache.get("meta_logo", {})),
                "epg_channels": len(_cache.get("meta_epg", {}))}
    try:
        now = time.time()
        with _LOCK:
            _load_disk_locked()
            logo_due = force or now - float(
                _cache.get("meta_logo_at") or 0) >= _LOGO_META_INTERVAL_S
            epg_due = force or now - float(
                _cache.get("meta_epg_at") or 0) >= _EPG_META_INTERVAL_S
        changed = False
        errors = []
        if logo_due:
            try:
                text = _fetch_bytes(
                    _LOGO_INDEX_URL, fetcher,
                    _MAX_LOGO_INDEX_BYTES).decode("utf-8", "replace")
                index = _parse_logo_index(text)
                if not index:
                    raise ValueError("台标索引为空")
                with _LOCK:
                    _cache["meta_logo"] = index
                    _cache["meta_logo_at"] = now
                changed = True
            except (OSError, ValueError, TypeError, *_httpx_errors()) as exc:
                _log.debug("zhibo logo meta fetch failed", exc_info=True)
                errors.append(f"台标索引：{_safe_error(exc)}")
        if epg_due:
            try:
                data = _fetch_bytes(_EPG_XML_URL, fetcher,
                                    _MAX_EPG_GZ_BYTES)
                epg = _parse_xmltv_epg(data)
                if not epg:
                    raise ValueError("EPG 索引为空")
                with _LOCK:
                    _cache["meta_epg"] = epg
                    _cache["meta_epg_at"] = now
                changed = True
            except (OSError, ValueError, TypeError, ET.ParseError,
                    *_httpx_errors()) as exc:
                _log.debug("zhibo epg meta fetch failed", exc_info=True)
                errors.append(f"EPG 索引：{_safe_error(exc)}")
        with _LOCK:
            _cache["meta_error"] = "；".join(errors)
            if changed:
                _bump_data_version_locked()
                try:
                    _persist_meta_locked()
                except OSError:
                    _log.debug("zhibo meta persist failed", exc_info=True)
            return {"logo_channels": len(_cache["meta_logo"]),
                    "epg_channels": len(_cache["meta_epg"]),
                    "changed": changed, "error": _cache["meta_error"]}
    finally:
        _META_LOCK.release()


def _schedule_meta_refresh() -> None:
    """后台线程刷兜底索引（不阻塞订阅刷新/请求路径）。"""
    def _run():
        try:
            refresh_meta()
        except (OSError, ValueError, RuntimeError):
            _log.debug("zhibo meta refresh failed", exc_info=True)
    threading.Thread(target=_run, name="zhibo-meta",
                     daemon=True).start()


def _logo_fallback_url(name: str) -> str:
    """无台标频道按台名精确匹配兜底台标地址，无匹配返回 ""。"""
    with _LOCK:
        stem = _cache.get("meta_logo", {}).get(_meta_key(name), "")
    if not stem:
        return ""
    return _LOGO_IMG_BASE + quote(stem, safe="") + ".png"


def _rebuild_epg_locked(subs: list[dict] | None = None) -> None:
    """EPG 只来自启用自定义订阅自带的 epg 字段（调用时须持 _LOCK）。"""
    subs = subscriptions() if subs is None else subs
    epg: dict = {}
    for sub in subs:
        if not sub["enabled"]:
            continue
        rec = _cache["subs"].get(sub["id"]) or {}
        data = rec.get("epg")
        if isinstance(data, dict):
            epg.update(data)
    _cache["epg"] = epg
    _cache["epg_key"] = _enabled_subs_fingerprint(subs)


def _load_disk_locked() -> None:
    if _cache["loaded"]:
        return
    _cache["loaded"] = True
    _cleanup_legacy_cache()
    raw = statejson.read_json(_subs_path(), {}, backup_fallback=True,
                              want_dict=True)
    subs = raw.get("subs") if isinstance(raw, dict) else None
    if isinstance(subs, dict):
        _cache["subs"] = {str(k): v for k, v in subs.items()
                          if isinstance(v, dict)}
    _load_meta_locked()
    _rebuild_epg_locked()
    _bump_data_version_locked()


def _persist_subs_locked() -> None:
    _atomic_write_json(_subs_path(), {"subs": _cache["subs"]}, backup=True)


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


def _enabled_subs_fingerprint(subs: list[dict]) -> tuple:
    """启用订阅指纹：增删/启停/地址/镜像/EPG 地址/来源变化都失效。

    只含启用订阅——停用订阅改地址不影响当前池/EPG，不必重算；
    重新启用时指纹自然变化。订阅数很少，每次请求算一遍可忽略。
    """
    return tuple(
        (sub["id"], sub["url"], sub.get("origin", ""),
         sub.get("module_id", ""), tuple(sub.get("mirror_urls") or ()),
         tuple(sub.get("epg_urls") or ()),
         int(sub.get("refresh_minutes") or 0))
        for sub in subs if sub.get("enabled"))


def _sync_epg_locked(subs: list[dict]) -> None:
    """启用订阅集合变了（启停/增删/外部改配置）时重建 EPG 并 bump 版本。

    调用时须持 _LOCK 且已 _load_disk_locked。EPG 内容随订阅数据
    刷新变化的路径在刷新处显式重建+bump，这里只管订阅集合变化。
    """
    if _cache.get("epg_key") != _enabled_subs_fingerprint(subs):
        _rebuild_epg_locked(subs)
        _bump_data_version_locked()


def data_version() -> int:
    """当前直播数据版本号（订阅/EPG 变化递增，派生缓存同源失效）。"""
    subs = subscriptions()
    with _LOCK:
        _load_disk_locked()
        _sync_epg_locked(subs)
        return int(_cache.get("version") or 0)


def titles_cache_key(now: float | None = None) -> tuple:
    """titles/briefs 缓存键：数据版本 + 全部失效面。

    含订阅指纹与 EPG（数据版本）、enabled/hide_dead/勾选分组、
    全局 UA/direct/ua_auto_proxy（播放形态相关设置一变就重建，
    不让旧 headers/直连口径滞留），以及 overview 的分钟维度
    （节目单「正在播/下一个」按分钟换新，不每请求重算）。
    """
    subs = subscriptions()
    with _LOCK:
        _load_disk_locked()
        _sync_epg_locked(subs)
        version = int(_cache.get("version") or 0)
    minute = int((time.time() if now is None else float(now)) // 60)
    return (version, _enabled_subs_fingerprint(subs), enabled(),
            hide_dead(), tuple(selected_categories()),
            bool(_cfg_read("zhibo_groups_v3_migrated", False)),
            tuple(hidden_categories()), global_ua(),
            direct(), ua_auto_proxy(), probe_enabled(), minute)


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
            "channels": sum(1 for r in rec.get("channels") or []
                            if not _is_ad_row(r)),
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

    从未拉到数据也算到期；刷新失败过的按 last_attempt_at 退避一个
    间隔——有旧数据时 fetched_at 停在旧值，若仍按 fetched_at 判
    到期，失败后每个列表请求都会立刻再打源站（退避洞）。
    """
    now = float(now if now is not None else time.time())
    with _LOCK:
        _load_disk_locked()
        data = dict(_cache["subs"])
    return any(_sub_due(sub, data.get(sub["id"]) or {}, now)
               for sub in subscriptions() if sub["enabled"])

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
    _ensure_groups_migrated()  # 先种子存量分组，刷新进的新分组默认未勾
    if not _REFRESH_LOCK.acquire(blocking=False):
        return subscription_status()
    try:
        result = _refresh_subscriptions_locked(fetcher, only_id,
                                               due_only=due_only)
    finally:
        _REFRESH_LOCK.release()
    # 修「台标整墙取图占位」：真实刷新后有界预热首屏台标入海报
    # 缓存（限量单飞在 poster_proxy，失败不入负缓存、不动占位
    # 计数）。注入 fetcher 的调用（单测/假响应）不触发，避免
    # 测试里真打图床；刷新锁忙时上面已早返回，由在跑那轮收尾。
    if fetcher is None:
        _schedule_meta_refresh()
        _schedule_logo_prewarm()
    return result


_LOGO_PREWARM_LAST = 0.0


def _schedule_logo_prewarm() -> None:
    """取首屏（可见频道序前 N 个带台标者）台标，交 poster_proxy 预热。

    顺序与直播库首屏一致（_channels_rows 已按类别勾选/失效隐藏
    过滤）；只收集地址不抓图，抓取限量/单飞/防图床压力在
    poster_proxy.schedule_logo_prewarm。异常只记日志，不影响刷新。
    """
    global _LOGO_PREWARM_LAST
    now = time.time()
    if now - _LOGO_PREWARM_LAST < 60:
        return
    _LOGO_PREWARM_LAST = now
    try:
        import poster_proxy
        limit = poster_proxy.LOGO_PREWARM_LIMIT
        urls = []
        for row in _channels_rows():
            logo = str(row.get("logo") or "").strip()
            if logo:
                urls.append(logo)
                if len(urls) >= limit:
                    break
        if urls:
            poster_proxy.schedule_logo_prewarm(urls)
    except (ImportError, AttributeError, RuntimeError, ValueError):
        _log.debug("zhibo logo prewarm schedule failed", exc_info=True)


def _sub_due(sub: dict, rec: dict, now: float) -> bool:
    """单订阅是否到期。失败退避优先：上次尝试失败后隔一个间隔再试，
    不论有没有旧数据（旧数据 fetched_at 不更新，不能据此反复重试）。"""
    interval = refresh_interval_s(sub)
    attempted = float(rec.get("last_attempt_at") or 0)
    if rec.get("last_ok") is False and attempted:
        return now - attempted >= interval
    if not (rec.get("channels") or []):
        return not attempted or now - attempted >= interval
    return now - float(rec.get("fetched_at") or 0) >= interval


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
            # 频道/EPG 对象被替换（拉取成功）才 bump 版本失效派生
            # 缓存；失败保留旧对象，合并池/briefs 继续命中不重算。
            if rec.get("channels") is not old.get("channels") or \
                    rec.get("epg") is not old.get("epg"):
                _bump_data_version_locked()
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
    _ensure_groups_migrated()  # 先种子存量，新订阅分组默认未勾选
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
    _ensure_groups_migrated()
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
    with _LOCK:
        _load_disk_locked()
        _rebuild_epg_locked(subs)
        _bump_data_version_locked()
    return status()


def _drop_subscription_data(sub_id: str) -> None:
    with _LOCK:
        _load_disk_locked()
        _cache["subs"].pop(sub_id, None)
        _rebuild_epg_locked()
        _bump_data_version_locked()
        try:
            _persist_subs_locked()
        except OSError:
            _log.debug("zhibo subs persist failed", exc_info=True)


def remove_subscription(sub_id: str) -> dict:
    _ensure_groups_migrated()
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
    _ensure_groups_migrated()
    subs = subscriptions()
    for i, sub in enumerate(subs):
        if sub["id"] == want["id"]:
            if all(sub.get(k) == want[k] for k in want):
                return False
            subs[i] = want
            _save_subscriptions(subs)
            with _LOCK:
                _load_disk_locked()
                _rebuild_epg_locked(subs)
                _bump_data_version_locked()
            return True
    subs.append(want)
    _save_subscriptions(subs)
    with _LOCK:
        _load_disk_locked()
        _rebuild_epg_locked(subs)
        _bump_data_version_locked()
    return True


def remove_managed_subscription(sub_id: str) -> bool:
    """移除托管订阅及其落盘频道/EPG（模块删除/未安装同步时）。"""
    _ensure_groups_migrated()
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


def epg_snapshot() -> dict:
    """EPG 全量快照（FongMi xmltv 出口用）：{channel_id: rows} 拷贝。"""
    with _LOCK:
        _load_disk_locked()
        return {str(k): list(v or [])
                for k, v in (_cache.get("epg") or {}).items()}


def _hhmm(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000).strftime("%H:%M")


def _meta_epg_now_next(name: str, now_ms: int | None = None):
    """兜底 EPG 按台名归一键查正在播/下一个（订阅自带优先）。"""
    with _LOCK:
        rows = _cache.get("meta_epg", {}).get(_meta_key(name)) or []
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


def overview_of(row: dict, now_ms: int | None = None) -> str:
    cur = nxt = None
    for cid in [str(row.get("id") or "")] + list(row.get("_ids") or []):
        cur, nxt = epg_now_next(cid, now_ms)
        if cur or nxt:
            break
    if not cur and not nxt:
        # 订阅无节目单时用兜底 EPG 按台名补（精确归一匹配）。
        cur, nxt = _meta_epg_now_next(str(row.get("name") or ""), now_ms)
    parts = []
    if cur:
        parts.append(f"正在播：{cur['title']} "
                     f"{_hhmm(cur['start_ms'])}–{_hhmm(cur['end_ms'])}")
    if nxt:
        parts.append(f"下一个：{nxt['title']} {_hhmm(nxt['start_ms'])}")
    return " · ".join(parts) or category_label(dynamic_category(row))


def _copy_channel(row: dict) -> dict:
    """频道 dict 隔离拷贝：调用方改返回值的顶层/lines/_ids/_origins
    不污染缓存池（线路 dict 一并浅拷贝）。"""
    out = dict(row)
    out["lines"] = [dict(ln) for ln in row.get("lines") or []]
    if isinstance(row.get("_ids"), list):
        out["_ids"] = list(row["_ids"])
    if isinstance(row.get("_origins"), list):
        out["_origins"] = list(row["_origins"])
    if isinstance(row.get("_groups"), list):
        out["_groups"] = list(row["_groups"])
    if isinstance(row.get("_actual_groups"), list):
        out["_actual_groups"] = list(row["_actual_groups"])
    return out


def _pool_stats(rows) -> dict:
    """合并池统计随池一并缓存，status() 不再逐台重算可见性。"""
    dead = visible_count = 0
    for r in rows:
        if r["_visible"]:
            visible_count += 1
        else:
            dead += 1
    return {
        "merged_same": sum(max(0, len(r.get("_ids") or [1]) - 1)
                           for r in rows),
        "dead": dead,
        "visible_count": visible_count,
        "custom": sum(1 for r in rows if r.get("_custom")),
        "guoapp": sum(1 for r in rows
                      if "guoapp" in (r.get("_origins") or [])),
        "custom_origin": sum(1 for r in rows
                             if "custom" in (r.get("_origins") or [])),
        "logo_total": sum(1 for r in rows if r.get("logo")),
        "logo_fallback": sum(1 for r in rows if r.get("_logo_fallback")),
    }


_EMPTY_POOL_STATS = _pool_stats(())


def _pool_snapshot() -> dict:
    """合并池同源版本缓存：同版本+同启用订阅指纹只 merge 一次。

    channels/total/status/channel 共用同一快照；实际分组与可见性
    在建池时逐台算好存 _actual_groups/_visible，后续不再重算。
    返回内部快照（rows 为内部引用，调用方只读、对外须拷贝）。
    """
    subs = subscriptions()
    with _LOCK:
        _load_disk_locked()
        _sync_epg_locked(subs)
        key = (int(_cache.get("version") or 0),
               _enabled_subs_fingerprint(subs))
        snap = _cache.get("pool")
        if snap is not None and snap["key"] == key:
            return snap
    with _POOL_LOCK:
        # 等锁期间版本/配置可能已变，进锁后按最新状态复查。
        subs = subscriptions()
        with _LOCK:
            _load_disk_locked()
            _sync_epg_locked(subs)
            key = (int(_cache.get("version") or 0),
                   _enabled_subs_fingerprint(subs))
            snap = _cache.get("pool")
            if snap is not None and snap["key"] == key:
                return snap
            sub_data = dict(_cache["subs"])
        groups: list[tuple[list[dict], bool, str]] = []
        for sub in subs:
            if not sub["enabled"]:
                continue
            rows = (sub_data.get(sub["id"]) or {}).get("channels") or []
            if rows:
                # guoapp 托管（origin=guoapp）与用户自定义订阅分开
                # 标记；两边同台合并时 _origins 并存，启停/删除仍
                # 各管各的订阅行。
                managed = bool(sub.get("origin"))
                groups.append((rows, not managed,
                               "guoapp" if managed else "custom"))
        pool = merge_channels(groups)
        _apply_probe_overlay(pool)
        for row in pool:
            row["_category"] = category_of(row)  # 内部判定，非显示分组
            row["_actual_groups"] = _row_dynamic_categories(row)
            row["_dyn_category"] = _primary_group(row["_actual_groups"])
            row["_adult"] = row["_category"] == "18频道"
            row["_visible"] = _channel_visible(row)
            row["_cat_norms"] = _row_category_norms(row)
            # 修 bug「电视直播库无台标」：订阅没给 tvg-logo 的频道
            # 按台名精确匹配兜底索引补台标（源里有的不覆盖）。
            fallback = _logo_fallback_url(str(row.get("name") or ""))
            if not str(row.get("logo") or "").strip():
                if fallback:
                    row["logo"] = fallback
                    row["_logo_fallback"] = True
            elif fallback and fallback != row.get("logo"):
                # 订阅台标死链时海报代理依次试 myTVlogo 兜底。
                row["logo_candidates"] = [row["logo"], fallback]
        snap = {"key": key, "rows": tuple(pool),
                "stats": _pool_stats(pool)}
        with _LOCK:
            # 构建期间若已 bump 版本，这里存的是旧 key 快照，下次
            # 请求 key 不匹配会重建，不会把旧数据当新数据用。
            _cache["pool"] = snap
        return snap


def _merged_pool(section_filter: list[str] | None = None) -> list[dict]:
    """启用订阅合并池（无内置频道，版本缓存，隔离拷贝）。

    section_filter 兼容旧参数：按实际分组名过滤（归一匹配）。
    """
    rows = _pool_snapshot()["rows"]
    if section_filter is not None:
        wanted = {_category_norm(x) for x in section_filter}
        rows = tuple(r for r in rows
                     if _row_category_norms(r) & wanted)
    return [_copy_channel(r) for r in rows]


def _cctv_channel_rank(row) -> int:
    """组内央视台优先：CCTV/CGTN/央视/中央电视台台名排前。"""
    name = str(row.get("name") or "").upper()
    return 0 if ("CCTV" in name or "CGTN" in name or "央视" in name
                 or "中央电视台" in name) else 1


def _sort_channel_rows(rows, pool, *, hide_dead: bool = True) -> tuple:
    """直播库/TV 频道序：央视类分组最上、卫视其次、其余订阅
    原序（分组序同管理台），组内央视台优先、其余合并原序。"""
    dyn_order, _counts = _live_category_counts(pool, hide_dead=hide_dead)
    group_order = {_category_norm(c): i for i, c in enumerate(dyn_order)}
    appearance: dict[str, int] = {}
    for r in pool:
        for g in _row_dynamic_categories(r):
            appearance.setdefault(_category_norm(g), len(appearance))
    pool_index = {id(r): i for i, r in enumerate(pool)}

    def _key(r):
        primary_norm = _category_norm(r.get("_dyn_category") or "")
        return (group_order.get(
                    primary_norm,
                    len(group_order) + appearance.get(primary_norm, 9999)),
                _cctv_channel_rank(r), pool_index.get(id(r), 9999))

    return tuple(sorted(rows, key=_key))


def _channels_rows(section_filter: list[str] | None = None,
                   *, include_dead: bool = False,
                   include_category_hidden: bool = False) -> tuple:
    """channels 过滤结果（内部引用元组，变体缓存；对外拷贝）。

    勾选后显示：全部实际分组勾选（AND）+成人门控才进库；
    include_category_hidden 显式绕过勾选（收藏/内部用）。
    失效面：池 key + hide_dead + 勾选集/迁移标记/老隐藏集。
    """
    if not enabled():
        return ()
    hide = hide_dead()
    snap = _pool_snapshot()
    _ensure_groups_migrated(snap["rows"])
    selected = (() if include_category_hidden
                else tuple(selected_categories()))
    hidden_dyn = tuple(hidden_categories())
    migrated = bool(_cfg_read("zhibo_groups_v3_migrated", False))
    key = (snap["key"], hide, selected, migrated, hidden_dyn,
           include_dead, include_category_hidden,
           tuple(section_filter) if section_filter is not None else None)
    with _LOCK:
        hit = _cache["channels_cache"].get(key)
        if hit is not None:
            return hit
    selected_norms = _selected_norms(selected)
    legacy_fixed_hidden = _hidden_norms(hidden_dyn) & {
        _category_norm(c) for c in CATEGORIES}
    wanted = None if section_filter is None else {
        _category_norm(x) for x in section_filter}
    rows = tuple(
        r for r in snap["rows"]
        if (wanted is None or _row_category_norms(r) & wanted)
        and (include_dead or not hide or r["_visible"])
        and (include_dead or not r.get("_probe_dead"))
        and (include_category_hidden
             or _row_selected(r, selected_norms, legacy_fixed_hidden)))
    rows = _sort_channel_rows(rows, snap["rows"], hide_dead=hide)
    with _LOCK:
        if len(_cache["channels_cache"]) >= 16:
            _cache["channels_cache"].clear()
        _cache["channels_cache"][key] = rows
    return rows


def channels(section_filter: list[str] | None = None,
             *, include_dead: bool = False,
             include_category_hidden: bool = False) -> list[dict]:
    """直播库频道（央视分组最上，勾选分组才显示，隔离拷贝）。

    开关关返回空；默认隐藏全失效频道；显式
    include_category_hidden 时不过滤勾选。
    """
    return [_copy_channel(r) for r in _channels_rows(
        section_filter, include_dead=include_dead,
        include_category_hidden=include_category_hidden)]


def channel(channel_id: str) -> dict | None:
    # 详情/收藏回放不受失效隐藏与类别隐藏影响。
    if not enabled():
        return None
    for row in _pool_snapshot()["rows"]:
        if str(channel_id) in [str(row.get("id"))] + \
                [str(x) for x in row.get("_ids") or []]:
            return _copy_channel(row)
    return None


def total() -> int:
    """可见频道数：与 channels 同源缓存，只数长度不拷贝全池。"""
    return len(_channels_rows())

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
    subs_all = subscription_status()
    is_enabled = enabled()
    # 池快照先行：订阅集合变化时 EPG 已同步重建，snap 取到最新。
    snap_pool = _pool_snapshot() if is_enabled else None
    with _LOCK:
        _load_disk_locked()
        if snap_pool is None:
            _sync_epg_locked(subscriptions())
        snap = dict(_cache)
    generated = max((str((snap["subs"].get(x["id"]) or {}).get(
        "generated") or "") for x in subs_all), default="")
    epg_generated = max((str((snap["subs"].get(x["id"]) or {}).get(
        "epg_generated") or "") for x in subs_all), default="")
    age = _age_days(generated) if generated else None
    pool = snap_pool["rows"] if snap_pool else ()
    stats = snap_pool["stats"] if snap_pool else _EMPTY_POOL_STATS
    hide = hide_dead()
    if is_enabled:
        _ensure_groups_migrated(pool)
    if is_enabled:
        selected = selected_categories()
    elif _cfg_read("zhibo_groups_v3_migrated", False):
        _raw_sel = _cfg_read("zhibo_selected_categories", [])
        selected = _clean_group_list(_raw_sel) \
            if isinstance(_raw_sel, list) else []
    else:
        selected = []
    selected_norms = _selected_norms(selected)
    hidden_dyn = set(hidden_categories())
    # 实际分组：测活后有多少列多少（含同台第二分组、空分组），
    # 央视类最上；暂无活台的已勾选/已隐藏分组仍列出（stale）
    # 可改勾选，不 silently 丢。老固定类隐藏名不作分组列出。
    dyn_order, dyn_counts = _live_category_counts(pool, hide_dead=hide)
    base_rows = [r for r in pool
                 if (not hide or r["_visible"])
                 and not r.get("_probe_dead")]
    visible_rows = _channels_rows() if is_enabled else ()
    visible = len(visible_rows)
    hidden_category = max(0, len(base_rows) - visible)
    _vis_order, _vis_raw = _live_category_counts(
        visible_rows, hide_dead=hide)
    vis_counts = {_category_norm(k): v for k, v in _vis_raw.items()}
    _present_norms = {_category_norm(c) for c in dyn_order}
    categories = [{"name": c, "label": category_label(c),
                   "enabled": _category_norm(c) in selected_norms,
                   "channels": dyn_counts[c],
                   "visible": vis_counts.get(_category_norm(c), 0),
                   "stale": False} for c in dyn_order]
    stale_names: list[str] = []
    for name in list(selected) + sorted(hidden_dyn):
        if _category_norm(name) in _present_norms:
            continue
        if name in CATEGORIES and _category_norm(name) \
                not in selected_norms:
            continue  # 老固定类隐藏门控名不冒充实际分组
        if _category_norm(name) not in {
                _category_norm(x) for x in stale_names}:
            stale_names.append(name)
    for name in stale_names:
        categories.append({
            "name": name, "label": category_label(name),
            "enabled": _category_norm(name) in selected_norms,
            "channels": 0, "visible": 0, "stale": True})
    _dyn_index = {name: i for i, name in enumerate(dyn_order)}
    categories.sort(key=lambda c: (_group_rank(c["name"]),
                                   c["stale"],
                                   _dyn_index.get(c["name"], 9999),
                                   c["name"]))
    subs = subs_all
    # 上次刷新时间：内存记录优先，重启后用各订阅落盘 fetched_at 最大值。
    last_fetch = snap["last_fetch_at"] or max(
        (float((snap["subs"].get(x["id"]) or {}).get("fetched_at") or 0)
         for x in subs_all), default=0.0)
    return {
        "enabled": is_enabled,
        "sections": sections(),
        "hide_dead": hide,
        "direct": direct(),
        "ua": global_ua(),
        "ua_presets": [{"name": n, "value": v} for n, v in UA_PRESETS],
        "ua_auto_proxy": ua_auto_proxy(),
        "auto_refresh": auto_refresh(),
        "refresh_hours": AUTO_REFRESH_HOURS,
        "channels_total": len(pool),
        "channels_merged": len(pool),
        "channels_merged_same": stats["merged_same"],
        "channels_visible": visible if is_enabled else 0,
        "channels_dead": stats["dead"],
        "channels_hidden_dead": stats["dead"] if hide else 0,
        "categories": categories,
        "selected_categories": selected,
        "hidden_categories": sorted(hidden_dyn),
        "channels_hidden_category": hidden_category,
        "custom_channels": stats["custom"],
        "channels_guoapp": stats["guoapp"],
        "channels_custom": stats["custom_origin"],
        "subscriptions": subs,
        "subscriptions_failed": sum(
            1 for s in subs if s["enabled"] and s["last_ok"] is False),
        "generated": generated,
        "generated_age_days": round(age, 1) if age is not None else None,
        "stale": bool(age is not None and age > 7),
        "epg_generated": epg_generated or generated,
        "epg_channels": len(snap["epg"]),
        # 台标/EPG 兜底覆盖（运行时索引，资产不打进包）。
        "logo_channels": stats.get("logo_total", 0),
        "logo_fallback_channels": stats.get("logo_fallback", 0),
        "logo_index_channels": len(snap.get("meta_logo") or {}),
        "epg_fallback_channels": len(snap.get("meta_epg") or {}),
        "meta_error": snap.get("meta_error", ""),
        "last_fetch_at": last_fetch,
        "last_refresh_at": last_fetch,
        "last_ok": snap["last_ok"],
        "last_error": snap["last_error"],
        "probe": probe_status(),
    }

def _reset_for_test() -> None:
    global _LOGO_PREWARM_LAST
    _LOGO_PREWARM_LAST = 0.0
    if _REFRESH_LOCK.locked():
        _REFRESH_LOCK.release()
    with _LOCK:
        # 版本号单调递增不回退：providers/app 的缓存键跨 reset
        # 不会与上一代碰撞误命中旧 titles/briefs。
        version = int(_cache.get("version") or 0) + 1
        _cache.update({"epg": {}, "epg_generated": "", "loaded": False,
                       "last_fetch_at": 0.0, "last_ok": None,
                       "last_error": "", "subs": {},
                       "version": version, "epg_key": None,
                       "pool": None, "channels_cache": {},
                       "meta_logo": {}, "meta_epg": {},
                       "meta_logo_at": 0.0, "meta_epg_at": 0.0,
                       "meta_error": ""})
    _PROBE_CACHE.update(loaded=False, data={})


# ---------------- 线路测活（只显示活线路） ----------------
# 结果落 state/zhibo_probe.json：{completed_at,total,alive,results:
# {url_sha256[:32]: {alive,lat_ms,err,checked_at}}}。整轮完成才
# 原子切换；测活期间显示上一轮。首轮完成前未测线照常显示，
# 完成后只保留本轮活线（新订阅会立即触发新一轮）。
_PROBE_CACHE: dict = {"loaded": False, "data": {}}


def probe_enabled() -> bool:
    """勾「订阅后测活」才为真；存量默认开（无 optin 标记）按未勾。"""
    return bool(_cfg_read("zhibo_probe_optin", False)) and bool(
        _cfg_read("zhibo_probe_enabled", False))


def probe_interval_s() -> int:
    try:
        hours = float(_cfg_read("zhibo_probe_interval_hours", 6) or 6)
    except (TypeError, ValueError):
        hours = 6.0
    return int(max(1.0, min(72.0, hours)) * 3600)


def _probe_path() -> Path:
    return _state_dir() / "zhibo_probe.json"


def _probe_data() -> dict:
    if not _PROBE_CACHE["loaded"]:
        data = {}
        try:
            raw = json.loads(_probe_path().read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                data = raw
        except (OSError, ValueError):
            _log.debug("zhibo probe store load failed", exc_info=True)
        _PROBE_CACHE.update(loaded=True, data=data)
    return _PROBE_CACHE["data"]


def _url_key(url: str) -> str:
    return hashlib.sha256(str(url or "").strip().encode()).hexdigest()[:32]


def apply_probe_results(results: dict) -> dict:
    """整轮结果原子落盘并切换显示集（bump 版本清池缓存）。"""
    alive = sum(1 for r in results.values()
                if isinstance(r, dict) and r.get("alive") == 1)
    data = {"completed_at": time.time(), "total": len(results),
            "alive": alive, "circuit_breaker": False,
            "results": results}
    _atomic_write_json(_probe_path(), data)
    _PROBE_CACHE.update(loaded=True, data=data)
    with _LOCK:
        _bump_data_version_locked()
    return probe_status()


def note_probe_round(*, total: int, alive: int,
                     circuit_breaker: bool) -> None:
    """熔断轮只记状态、不切换显示集（保留上一轮活线）。"""
    data = dict(_probe_data())
    data.update(last_attempt_at=time.time(), last_total=total,
                last_alive=alive, circuit_breaker=circuit_breaker)
    _atomic_write_json(_probe_path(), data)
    _PROBE_CACHE.update(loaded=True, data=data)


def probe_status() -> dict:
    data = _probe_data()
    try:
        import zhibo_probe as _zp
        run = _zp.probe_state()
    except ImportError:
        run = {"running": False, "done": 0, "total": 0, "last_error": ""}
    last_at = float(data.get("completed_at") or 0)
    return {
        "enabled": probe_enabled(),
        "running": bool(run.get("running")),
        "done": int(run.get("done") or 0),
        "running_total": int(run.get("total") or 0),
        "last_at": last_at,
        "total": int(data.get("total") or 0),
        "alive": int(data.get("alive") or 0),
        "dead": int(data.get("total") or 0) - int(data.get("alive") or 0),
        "circuit_breaker": bool(data.get("circuit_breaker")),
        "last_attempt_at": float(data.get("last_attempt_at") or 0),
        "interval_hours": probe_interval_s() // 3600,
        "next_at": (last_at + probe_interval_s()) if last_at else 0,
        "last_error": str(run.get("last_error") or ""),
        "channels_total": total() if enabled() else 0,
    }


def _apply_probe_overlay(pool: list[dict]) -> None:
    """建池时套测活结果：完成过一轮后只保留活线。

    未完成首轮（无落盘结果）不滤线。每台记
    _lines_total/_lines_alive，_visible 按保留线重算。
    勾「订阅后测活」：只显示活线路（未测线也隐藏，订阅后会
    自动测一轮补上）。未勾（手动测活后）：隐藏已知死线，
    未测新线照常显示，订阅后不测活也能立即看到。
    """
    data = _probe_data()
    results = data.get("results") or {}
    if not data.get("completed_at") or not results:
        return
    strict = probe_enabled()
    for row in pool:
        lines = row.get("lines") or []
        kept = []
        for ln in lines:
            r = results.get(_url_key(str(ln.get("url") or "")))
            if isinstance(r, dict) and r.get("alive") == 1:
                ln = dict(ln, alive=1, lat_ms=r.get("lat_ms"))
                kept.append(ln)
            elif not strict and not isinstance(r, dict):
                kept.append(ln)
        row["_lines_total"] = len(lines)
        row["_lines_alive"] = len(kept)
        row["lines"] = kept
        row["_visible"] = bool(kept)
        row["_probe_dead"] = not kept


def raw_lines() -> list[dict]:
    """全部启用订阅的原始线路（测活输入，不受勾选过滤影响）。"""
    _ensure_groups_migrated()
    subs = subscriptions()
    with _LOCK:
        _load_disk_locked()
        sub_data = dict(_cache["subs"])
    groups = []
    for sub in subs:
        if not sub["enabled"]:
            continue
        rows = (sub_data.get(sub["id"]) or {}).get("channels") or []
        if rows:
            managed = bool(sub.get("origin"))
            groups.append((rows, not managed,
                           "guoapp" if managed else "custom"))
    out = []
    for row in merge_channels(groups):
        for ln in row.get("lines") or []:
            if str(ln.get("url") or "").strip():
                out.append(dict(ln))
    return out


def tv_channels() -> dict:
    """fnStream TV 直播列表：稳定顺序、每频道多条活线有序。

    顺序同直播库：央视/中央/CCTV 类实际分组最上、卫视其次、
    其余订阅原序，组内央视台优先；未勾选分组不进本接口，
    group/category 只用订阅实际分组名（空分组明示订阅未分组）；
    index 为 1 起连续频道号，TV 上下换台按 index ±1（首尾循环
    由 TV 端做），左右切 lines[index]。只含活线（测活开启且
    首轮完成后）；测活关/首轮未完成时 lines 为现有线路并在
    probe 字段明示状态，TV 不得把未测当已验活。
    """
    rows = channels() if enabled() else []  # 已按分组序排好
    out = []
    for i, row in enumerate(rows, 1):
        lines = []
        for j, ln in enumerate(row.get("lines") or []):
            lines.append({
                "index": j, "url": str(ln.get("url") or ""),
                "kind": str(ln.get("kind") or ""),
                "ua": effective_ua(str(ln.get("ua") or "")),
                "referer": str(ln.get("referer") or ""),
                "lat_ms": ln.get("lat_ms"),
            })
        if not lines:
            continue
        now, nxt = epg_now_next(str(row.get("id") or ""))
        out.append({
            "index": len(out) + 1, "id": str(row.get("id") or ""),
            "name": str(row.get("name") or ""),
            # group 与 category 统一主实际分组名，与管理台勾选
            # 分组对得上；空分组明示「订阅未分组」。
            "category": category_label(
                str(row.get("_dyn_category") or "")),
            "group": category_label(
                str(row.get("_dyn_category") or "")),
            "logo": str(row.get("logo") or ""),
            "epg_now": (now or {}).get("title", ""),
            "epg_next": (nxt or {}).get("title", ""),
            "lines": lines,
        })
    return {"version": data_version(), "probe": probe_status(),
            "total": len(out), "channels": out}
