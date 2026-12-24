#!/usr/bin/env python3
"""HLS(m3u8) 广告分片过滤 —— 移植 TVBox / OK影视 Pro 的 `rules` 去广告机制。

两层数据来源：
1. 订阅自带规则：TVBox 配置顶层 ``rules: [{name, hosts:[], regex:[]}]``。导入订阅时
   由本模块合并持久化（去重），播放时按当前 m3u8 URL 的 host 命中对应规则。
2. 内置通用规则/启发式：不依赖订阅，按标准广告标记（SCTE-35 CUE/DATERANGE）、
   广告片段 URL 关键字（/ad/、/ads/、advert、sponsor、redtraffic、guanggao 等）
   以及可疑的极短分片做安全清理。

每条 ``regex`` 既可能是：
- 纯时长（如 ``5.480000``）：删除匹配该 EXTINF 时长的分片（TVBox 行为）；
- 含 ``#EXT...`` 的完整正则：直接在整段 m3u8 上做 DOTALL 替换。

安全原则：任何规则异常/结果明显损坏（剩余媒体分片为 0）时，回退原始列表，
绝不因为去广告导致无法播放。
"""
from __future__ import annotations

import asyncio
import json
import re
import threading
import time
from pathlib import Path
from urllib.parse import urljoin, urlsplit

import config as _cfg
import statejson

try:
    from fnlog import get_logger
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("adfilter")

# ---- 持久化 --------------------------------------------------------------
_STATE_DIR = Path(__file__).resolve().parent.parent / "state"
_RULES_FILE = _STATE_DIR / "ad_rules.json"   # 订阅合并来的去广告规则
_ENABLE_KEY = "ad_filter_enabled"            # 总开关存 config.json

# 片源方标注的固定广告时长（秒）。DISCONTINUITY 分组后，若主体媒体块 >= MIN_MAIN_DUR
# 且某非主体块总时长命中任一固定广告时长（容差 0.05s），则整块剔除（不拆分片）。
KNOWN_AD_DURS = {5.48, 5.32, 4.00, 0.56, 3.36, 5.0, 4.5}
_AD_TOL = 0.05
MIN_MAIN_DUR = 60.0

# 源站图床 -> CDN 镜像（绕防盗链）。图片 URL 的 host 命中即替换成 CDN。
# 匹配语义（见 mirror_poster_url）：完整域名相等 / 子域 / 品牌词。
# 品牌词（不含点，如 "wsyzy"）命中该品牌的**所有**图床子域与换域名形态
# （img1.wsyzy.org、img2.wsyzy.net…），源站换图床域名时不必再改代码。
HOSTS_MIRROR = [
    ("wsyzy", "fan.cloudflare.182682.xyz"),
    ("fiizvfck", "fan.cloudflare.182682.xyz"),
    ("67c6c7a", "fan.cloudflare.182682.xyz"),
]


def _mirror_pairs() -> list[tuple[str, str]]:
    """内置镜像表 + 配置追加（poster_mirror_hosts: [["src","cdn"], ...]）。

    配置项让用户不必改代码就能补新的防盗链图床；格式非法项忽略。
    """
    pairs = list(HOSTS_MIRROR)
    try:
        import config as _c
        extra = _c.config.read("poster_mirror_hosts", []) or []
        for item in extra:
            if isinstance(item, (list, tuple)) and len(item) == 2:
                src, cdn = str(item[0] or "").strip().lower(), str(item[1] or "").strip()
                if src and cdn and "://" not in src:
                    pairs.append((src, cdn))
    except Exception:  # noqa: BLE001
        _log.debug("_mirror_pairs failed", exc_info=True)
    return pairs


def _host_hits_mirror(host: str, pattern: str) -> bool:
    """host 是否命中镜像表条目。

    - 完整域名：相等或以 "."+域名 结尾；
    - 品牌词（不含 "."）：出现在 host 的某一级里（".wsyzy." 形式），
      这样 img1.wsyzy.org / img2.wsyzy.net 都会命中，而 mywsyzy.com 不会。
    """
    h, p = (host or "").lower(), (pattern or "").lower()
    if not h or not p:
        return False
    if h == p or h.endswith("." + p):
        return True
    if "." not in p:
        # 品牌词（不含点）：必须作为注册域出现——host 以 ".品牌词.TLD" 结尾
        # 或 host 恰为 "品牌词.TLD"。覆盖 img1.wsyzy.org / wsyzy.org /
        # img2.wsyzy.net；不命中 mywsyzy.com（片段相连）与
        # wsyzy.org.evil.com（品牌词不在 TLD 紧邻位）。TLD 集合宽松取
        # 2~3 段常见形态，图床域名足够。
        tlds = ("com", "net", "org", "top", "xyz", "cc", "tv", "me")
        for tld in tlds:
            if h == f"{p}.{tld}" or h.endswith(f".{p}.{tld}"):
                return True
        return False
    return False


MIRROR_HITS = 0  # 命中镜像表的次数（进程内累计，只读展示用）


def mirror_poster_url(url: str) -> str:
    """命中镜像表的图片地址换成 CDN 镜像地址；未命中原样返回。

    只换 host，path/query 保持不变（镜像域与源站同路径）。
    """
    global MIRROR_HITS
    try:
        host = urlsplit(url).netloc.lower()
        if not host:
            return url
        host_no_port = host.split(":", 1)[0]
        for dom, cdn in _mirror_pairs():
            if _host_hits_mirror(host_no_port, dom):
                MIRROR_HITS += 1
                return url.replace(host_no_port, cdn, 1)
    except (ValueError, TypeError, AttributeError):
        _log.debug("mirror_poster_url failed", exc_info=True)
    return url

_lock = threading.RLock()

# ---- 内置透明规则与启发式 -----------------------------------------------
BUILTIN_AD_RULES = {
    "url_hints": (
        "/ad/", "/ads/", "/advert/", "/advertisement/", "/adservice/",
        "/preroll/", "/pre-roll/", "/sponsor/", "/promotion/", "/promo/",
        "adsegment", "adservice", "advertising", "sponsorsegment",
    ),
    "host_suffixes": (
        "doubleclick.net", "googlesyndication.com", "googleadservices.com",
        "adnxs.com", "adsrvr.org", "pubmatic.com", "criteo.com",
        "moatads.com", "amazon-adsystem.com", "gdt.qq.com", "tanx.com",
    ),
}
# 广告分片 URL 关键字（小写子串）。命中 EXTINF 后的 URL 即删该分片。
_AD_URL_HINTS = tuple(dict.fromkeys(
    BUILTIN_AD_RULES["url_hints"] + (
        "/adjump", "/advideo", "redtraffic", "guanggao", "/gg/",
        "/adevent", "/vast", "openx", "/insertad",
    )))
# 预编译关键字联合正则：一次 search 代替 23 次子串扫描（8000 分片实测省一半）。
_AD_URL_HINTS_RE = re.compile("|".join(re.escape(k) for k in _AD_URL_HINTS))
# 广告投放域名后缀（仅 host 后缀匹配，不扫整个 URL）。这些是纯广告投放
# 域（Google Ad Manager/AdSense、AppNexus、The Trade Desk、PubMatic、
# Criteo、Moat、Amazon Ads、腾讯广点通、阿里 Tanx），正片分片不可能
# 托管其上；形似域名（如 mydoubleclick.net、doubleclick.net.evil.com）
# 因要求整段相等或 "." 分隔后缀而不命中。
# 透明内置规则：只包含广告投放域名和明确广告路径，不依赖外部加密规则文件。
# 订阅规则仍可通过 merge_subscription_rules() 追加。
BUILTIN_AD_RULES = {
    "url_hints": (
        "/ad/", "/ads/", "/advert/", "/advertisement/", "/adservice/",
        "/preroll/", "/pre-roll/", "/sponsor/", "/promotion/", "/promo/",
        "adsegment", "adservice", "advertising", "sponsorsegment",
    ),
    "host_suffixes": (
        "doubleclick.net", "googlesyndication.com", "googleadservices.com",
        "adnxs.com", "adsrvr.org", "pubmatic.com", "criteo.com",
        "moatads.com", "amazon-adsystem.com", "gdt.qq.com", "tanx.com",
    ),
}

_AD_HOST_SUFFIXES = tuple(dict.fromkeys(BUILTIN_AD_RULES["host_suffixes"]))


# 内置片源规则（原 fnmedia-ad-rules.json 已并入源码）：按 m3u8 host 匹配，
# 命中后整块删除广告；durations 已折算为纯时长 regex 条目。
BUILTIN_SOURCE_RULES: tuple[dict, ...] = (
    {
        "name": '磁力广告',
        "hosts": ('magnet',),
        "regex": (
            '更多',
            '社 區',
            'x u u',
            '社 区',
            '有趣',
            '有 趣',
            '英皇体育',
            '全中文AV在线',
            '澳门皇冠赌场',
            '哥哥快来',
            '美女荷官',
            '裸聊',
            '新片首发',
            'UUE29',
        ),
    },
    {
        "name": 'ff/非凡',
        "hosts": ('vip.ffzy', 'hd.ffzy', 'ffzy', 'super.ffzy', 'cachem3u8.2s0'),
        "regex": (
            '#EXT-X-DISCONTINUITY\\r*\\n*#EXTINF:6\\.400000,[\\s\\S]*?#EXT-X-DISCONTINUITY',
            '#EXT-X-DISCONTINUITY\\r*\\n*#EXTINF:6\\.666667,[\\s\\S]*?#EXT-X-DISCONTINUITY',
            '#EXTINF.*?\\s+.*?1171(057).*?\\.ts',
            '#EXTINF.*?\\s+.*?6d7b(077).*?\\.ts',
            '#EXTINF.*?\\s+.*?6718a(403).*?\\.ts',
            '14.45',
            '17.99',
            '20.52',
            '25.0666',
            '25.08',
            '25.1',
            '25.1999',
        ),
    },
    {
        "name": '看影网',
        "hosts": ('fentvoss',),
        "regex": (
            '24.88',
            '29.08',
            '29.28',
            '30.08',
            '36.8',
            '38.12',
            '38.68',
            '38.8',
            '40.68',
            '44.0',
        ),
    },
    {
        "name": 'lz/量子',
        "hosts": ('vip.lz', 'hd.lz', 'v.cdnlz', 'yzzy1.play', 'v.cdnlz1', '.cdnlz'),
        "regex": (
            '#EXT-X-DISCONTINUITY\\r*\\n*#EXTINF:7\\.166667,[\\s\\S]*?#EXT-X-DISCONTINUITY',
            '#EXTINF.*?\\s+.*?08646.*?\\.ts',
            '#EXT-X-DISCONTINUITY\\r*\\n*#EXTINF.*?6\\.667,[\\s\\S]*?#EXT-X-DISCONTINUITY',
            '#EXTINF.*?\\s+.*?48234.*?\\.ts',
            '#EXT-X-DISCONTINUITY\\r*\\n*#EXTINF.*?7\\.067,[\\s\\S]*?#EXT-X-DISCONTINUITY',
            '17.19',
            '18.5333',
            '18.6666',
            '19.52',
            '19.63',
        ),
    },
    {
        "name": 'sn/索尼',
        "hosts": ('suonizy',),
        "regex": (
            '#EXTINF.*?\\s+.*?original.*?\\.ts\\s+',
            '#EXT-X-DISCONTINUITY\\r*\\n*#EXTINF:1\\.000000,[\\s\\S]*?#EXT-X-DISCONTINUITY',
            '#EXTINF.*?\\s+.*?p1ayer.*?\\.ts',
            '#EXTINF.*?\\s+.*?\\/video\\/original.*?\\.ts',
            '15.1666',
            '15.2666',
            '15.266667',
            '16.3333',
        ),
    },
    {
        "name": 'kk/快看',
        "hosts": ('kuaikan',),
        "regex": (
            '#EXT-X-DISCONTINUITY\\r*\\n*((?!#EXT-X-DISCONTINUITY)[\\s\\S])*?#EXT-X-KEY:METHOD((?!#EXT-X-DISCONTINUITY)[\\s\\S])*?#EXT-X-DISCONTINUITY',
            '#EXT-X-KEY:METHOD=NONE\\r*\\n*#EXTINF:5,[\\s\\S]*?#EXT-X-DISCONTINUITY',
            '#EXT-X-KEY:METHOD=NONE\\r*\\n*#EXTINF:2\\.4,[\\s\\S]*?#EXT-X-DISCONTINUITY',
            '#EXT-X-KEY:METHOD=NONE\\r*\\n*#EXTINF:1\\.467,[\\s\\S]*?#EXT-X-DISCONTINUITY',
            '5.0',
            '20.123',
            '20.167',
        ),
    },
    {
        "name": '1080zyk',
        "hosts": ('-playback', 'yzzy.play', 'cdn.yzzy', 'yzzy-dy'),
        "regex": (
            '#EXT-X-DISCONTINUITY\\r*\\n*#EXTINF:6\\.666667,[\\s\\S]*?#EXT-X-DISCONTINUITY',
            '#EXT-X-DISCONTINUITY\\r*\\n*#EXTINF:6\\.633333,[\\s\\S]*?#EXT-X-DISCONTINUITY',
            '16.45',
            '16.46',
            '16.63',
            '17.66',
        ),
    },
    {
        "name": 'dytt',
        "hosts": ('dytt-hot',),
        "regex": (
            '#EXT-X-DISCONTINUITY\\r*\\n*#EXTINF:1\\.800000,[\\s\\S]*?#EXT-X-DISCONTINUITY',
            '#EXT-X-DISCONTINUITY\\r*\\n*#EXTINF:3\\.600000,[\\s\\S]*?#EXT-X-DISCONTINUITY',
            '#EXT-X-DISCONTINUITY\\r*\\n*#EXTINF:6\\.566667,[\\s\\S]*?#EXT-X-DISCONTINUITY',
            '#EXT-X-DISCONTINUITY\\r*\\n*#EXTINF:5\\.700,[\\s\\S]*?#EXT-X-DISCONTINUITY',
            '#EXT-X-DISCONTINUITY\\r*\\n*#EXTINF:3\\.900,[\\s\\S]*?#EXT-X-DISCONTINUITY',
        ),
    },
    {
        "name": 'hwk/海外看',
        "hosts": ('haiwaikan',),
        "regex": (
            '8.1748',
            '10.0099',
            '10.3333',
            '10.85',
            '16.0599',
        ),
    },
    {
        "name": 'ryplay',
        "hosts": ('cdn.ryplay',),
        "regex": (
            '#EXT-X-DISCONTINUITY\\r*\\n*#EXTINF:6\\.633333,[\\s\\S]*?#EXT-X-DISCONTINUITY',
            '#EXT-X-DISCONTINUITY\\r*\\n*#EXTINF:8\\.333333,[\\s\\S].*?\\.ts',
            '#EXTINF:2\\.933333,[\\s\\S].*?\\.ts',
        ),
    },
    {
        "name": 'yqk',
        "hosts": ('yqk',),
        "regex": (
            '#EXT-X-DISCONTINUITY\\r*\\n*((?!#EXT-X-DISCONTINUITY)[\\s\\S])*?#EXT-X-CUE-OUT((?!#EXT-X-DISCONTINUITY)[\\s\\S])*?#EXT-X-CUE-IN',
            '15.1666',
            '18.4',
        ),
    },
    {
        "name": 'ikun',
        "hosts": ('bfikuncdn',),
        "regex": (
            '#EXTINF.*?\\s+.*?XR8pDxQk.*?\\.ts',
            '#EXTINF.*?\\s+.*?p5XQill8.*?\\.ts',
        ),
    },
    {
        "name": 'bf/暴风',
        "hosts": ('bfzy', 'bfbfvip', 'bfengbf'),
        "regex": (
            '#EXT-X-DISCONTINUITY\\r*\\n*#EXTINF:3,[\\s\\S]*?#EXT-X-DISCONTINUITY',
            '#EXTINF.*?\\s+.*?adjump.*?\\.ts',
        ),
    },
    {
        "name": 'yqk',
        "hosts": ('yqk88',),
        "regex": (
            '15.1666',
            '18.4',
        ),
    },
    {
        "name": 'xx',
        "hosts": ('aws.ulivetv.net',),
        "regex": (
            '#EXT-X-DISCONTINUITY\\r*\\n*#EXTINF:8,[\\s\\S]*?#EXT-X-DISCONTINUITY',
        ),
    },
    {
        "name": '555DM',
        "hosts": ('cqxfjz',),
        "regex": (
            '10.56',
        ),
    },
    {
        "name": '黑木耳hmr',
        "hosts": ('hmrvideo',),
        "regex": (
            '#EXT-X-DISCONTINUITY\\r*\\n*#EXTINF:3\\.366667,[\\s\\S]*?#EXT-X-DISCONTINUITY',
        ),
    },
    {
        "name": 'leshiyun',
        "hosts": ('leshiyuncdn',),
        "regex": (
            '15.92',
        ),
    },
)



# 预编译：host 后缀比较交给 str.endswith(tuple)（C 层循环），比
# Python 层 any(h == s or h.endswith("." + s) ...) 快一个量级。
_AD_HOST_SUFFIX_SET = frozenset(s.lower() for s in _AD_HOST_SUFFIXES)
_AD_HOST_DOT_SUFFIXES = tuple("." + s for s in _AD_HOST_SUFFIX_SET)


def _is_ad_host(host: str) -> bool:
    """host 是否属于广告投放域：整段相等，或以 "." 分隔的后缀命中。"""
    h = (host or "").strip().lower()
    if not h:
        return False
    return h in _AD_HOST_SUFFIX_SET or h.endswith(_AD_HOST_DOT_SUFFIXES)


# SCTE-35 / 标准广告插播标记。注意 #EXT-X-DATERANGE 不在此列：只有带
# SCTE35-OUT/SCTE35-CMD/插播 CLASS 的 DATERANGE 才算广告区间（见
# _DATERANGE_AD_MARKERS），普通 DATERANGE 是章节/定时元数据，见
# RFC 8216 §4.3.2.7——一律当广告会把其后正片整个吞掉。
_CUE_OUT = ("#EXT-X-CUE-OUT", "#EXT-X-CUE-OUT-CONT",
            "#EXT-X-SCTE35", "#EXT-OATCLS-SCTE35", "#EXT-X-CUE-SPAN")
_CUE_IN = ("#EXT-X-CUE-IN",)
# DATERANGE 是广告区间的充分条件：含 SCTE35-OUT/SCTE35-CMD/CUE-OUT，或
# Apple 插播广告 CLASS；含 SCTE35-IN 的 DATERANGE 结束区间。
_DATERANGE_AD_MARKERS = ("SCTE35-OUT", "SCTE35-CMD", "CUE-OUT",
                         'CLASS="COM.APPLE.HLS.INTERSTITIAL"')
_DATERANGE_END_MARKERS = ("SCTE35-IN",)
_DATERANGE_END_RE = re.compile("|".join(map(re.escape, _DATERANGE_END_MARKERS)))
_DATERANGE_AD_RE = re.compile("|".join(map(re.escape, _DATERANGE_AD_MARKERS)))
_CUE_SKIP_TAGS = ("#EXT-X-ASSET", "#EXT-X-CUE", "#EXT-X-SCTE35",
                  "#EXT-OATCLS-SCTE35")
# 纯时长：匹配 5.480000 这类数字（允许整数/小数）
_PURE_DURATION = re.compile(r"^\d+(?:\.\d+)?$")
# EXTINF 时长
_EXTINF_DUR = re.compile(r"#EXTINF:([\d.]+)")


def enabled() -> bool:
    """总开关，默认开启；可在管理页关闭。"""
    try:
        return bool(_cfg.config.read(_ENABLE_KEY, True))
    except Exception:
        _log.debug("enabled failed", exc_info=True)
        return True


def set_enabled(on: bool) -> None:
    _cfg.config.save({_ENABLE_KEY: bool(on)})


# 本地规则的 (path, (mtime_ns, size), rules) 缓存。
# 播放清单过滤是热路径：每次取 m3u8 都会经 _rules_for -> effective_rules ->
# _load_rules。导入过订阅规则的用户此前每个清单请求都要 read_text + json.loads
# 一次；现在只做一次 stat，文件没变就直接用内存副本。
# 写入走 _save_rules 会清缓存，因此管理页改规则后立即生效。
_LOCAL_RULES_CACHE: tuple | None = None


def _load_rules_uncached() -> list[dict]:
    """从磁盘读本地规则（不做缓存）；异常语义与旧实现一致。"""
    try:
        if _RULES_FILE.exists():
            r = json.loads(_RULES_FILE.read_text(encoding="utf-8"))
            return r if isinstance(r, list) else []
    except (OSError, ValueError):
        _log.debug("_load_rules failed", exc_info=True)
        pass
    return []


def _load_rules() -> list[dict]:
    """读本地（订阅导入/管理页写入）规则，按文件 mtime+size 缓存。

    返回**新的列表**（元素为原 dict），调用方可安全 append 而不会污染缓存。
    没有 stat() 的注入型假 Path（测试用）直接走未缓存路径，语义不变。
    """
    global _LOCAL_RULES_CACHE
    try:
        st = _RULES_FILE.stat()
    except FileNotFoundError:
        _LOCAL_RULES_CACHE = None
        return []
    except (OSError, ValueError):
        _log.debug("_load_rules failed", exc_info=True)
        return []
    except AttributeError:
        # 假 Path（只有 exists/read_text）：不缓存，保持旧行为
        return _load_rules_uncached()
    key = (st.st_mtime_ns, st.st_size)
    cache = _LOCAL_RULES_CACHE
    if cache is not None and cache[0] is _RULES_FILE and cache[1] == key:
        return list(cache[2])
    rules = _load_rules_uncached()
    _LOCAL_RULES_CACHE = (_RULES_FILE, key, list(rules))
    return list(rules)


def _save_rules(rules: list[dict]) -> None:
    global _LOCAL_RULES_CACHE
    statejson.atomic_write_json(_RULES_FILE, rules, indent=1)
    _LOCAL_RULES_CACHE = None   # 写后失效，下次读重新 stat


def builtin_rules() -> list[dict]:
    """源码内置的片源规则（原 fnmedia-ad-rules.json 数据）。

    返回标准结构 ``[{name, hosts:[], regex:[]}]``；调用方不需关心它是
    元组常量还是磁盘 JSON。
    """
    out: list[dict] = []
    for g in BUILTIN_SOURCE_RULES:
        hosts = [str(h).strip().lower() for h in (g.get("hosts") or []) if str(h).strip()]
        regex = [str(x) for x in (g.get("regex") or []) if str(x).strip()]
        if not regex:
            continue
        out.append({"name": str(g.get("name") or ""), "hosts": hosts, "regex": regex})
    return out


def effective_rules() -> list[dict]:
    """内置规则 + 本地（订阅导入/管理页写入）规则，按 (hosts, regex) 去重。

    内置规则先入列，因此同名 host 的本地规则不会覆盖内置广告清理；两者
    是并集关系（多一条规则只会多删广告块，安全护栏仍会兜底）。
    """
    merged: list[dict] = []
    seen: set[tuple] = set()

    def _sig(g: dict) -> tuple:
        return (tuple(sorted(g.get("hosts") or [])), tuple(g.get("regex") or []))

    for g in builtin_rules() + _load_rules():
        if not isinstance(g, dict):
            continue
        hosts = [str(h).strip().lower() for h in (g.get("hosts") or []) if str(h).strip()]
        regex = [str(x) for x in (g.get("regex") or []) if str(x).strip()]
        if not regex:
            continue
        item = {"name": str(g.get("name") or ""), "hosts": hosts, "regex": regex}
        sig = _sig(item)
        if sig in seen:
            continue
        seen.add(sig)
        merged.append(item)
    return merged


def stats() -> dict:
    with _lock:
        local = _load_rules()
        rules = effective_rules()
    hosts = set()
    n_regex = 0
    for r in rules:
        hosts.update(r.get("hosts") or [])
        n_regex += len(r.get("regex") or [])
    return {"enabled": enabled(), "rule_groups": len(rules),
            "builtin_groups": len(builtin_rules()),
            "local_groups": len(local),
            "hosts": sorted(hosts), "regex_count": n_regex}


def _norm_group(g: dict) -> dict | None:
    if not isinstance(g, dict):
        return None
    hosts = [str(h).strip().lower() for h in (g.get("hosts") or []) if str(h).strip()]
    regex = [str(x) for x in (g.get("regex") or []) if str(x).strip()]
    name = str(g.get("name") or (hosts[0] if hosts else "")).strip()
    if not regex:
        return None
    return {"name": name, "hosts": hosts, "regex": regex}


def merge_subscription_rules(rules) -> int:
    """导入订阅时合并顶层 rules；按 (hosts集合, regex集合) 去重。返回新增组数。"""
    if not isinstance(rules, list):
        return 0
    with _lock:
        cur = _load_rules()

        def sig(g):
            return (tuple(sorted(g.get("hosts") or [])),
                    tuple(g.get("regex") or []))

        existing = {sig(g) for g in cur}
        added = 0
        for raw in rules:
            g = _norm_group(raw)
            if not g:
                continue
            s = sig(g)
            if s in existing:
                continue
            existing.add(s)
            cur.append(g)
            added += 1
        if added:
            _save_rules(cur)
        return added


def replace_rules(rules) -> int:
    """管理页整体替换（清洗非法项）。返回保留组数。"""
    out = []
    for raw in (rules if isinstance(rules, list) else []):
        g = _norm_group(raw)
        if g:
            out.append(g)
    with _lock:
        _save_rules(out)
    return len(out)


def _host_matches(hosts: list[str], media_url: str) -> bool:
    try:
        host = urlsplit(media_url).netloc.lower()
    except (ValueError, TypeError, AttributeError):
        _log.debug("_host_matches failed", exc_info=True)
        host = ""
    if not host:
        return False
    # 去掉端口
    host_no_port = host.split(":", 1)[0]
    for h in hosts:
        h = h.lower()
        if host == h or host_no_port == h or host.endswith("." + h) or h in host:
            return True
    return False


def _rules_for(media_url: str) -> list[str]:
    """命中当前 m3u8 host 的全部规则正则（内置 + 本地，去重合并）。

    ``_load_rules`` 只读本地文件；内置规则现在直接编译进源码，因此这里
    必须走 ``effective_rules``，否则删除外部规则文件后内置广告清理会失效。
    """
    pat: list[str] = []
    seen: set[str] = set()
    with _lock:
        for g in effective_rules():
            if _host_matches(g.get("hosts") or [], media_url):
                for x in (g.get("regex") or []):
                    if x not in seen:
                        seen.add(x)
                        pat.append(x)
    return pat


def _apply_host_regex(text: str, patterns: list[str]) -> str:
    """对命中 host 的 TVBox 规则逐条 DOTALL 替换。"""
    for pat in patterns:
        pat = pat.strip()
        if not pat:
            continue
        try:
            if _PURE_DURATION.match(pat):
                # 删除“EXTINF 时长恰为该值”的分片（EXTINF 行 + 紧随的 URL 行）。
                text = _drop_segments_by_duration(text, {float(pat)})
            else:
                text = re.sub(pat, "", text, flags=re.S)
        except re.error:
            # 个别源的正则在 Python 引擎不兼容（如占有量词）：忽略该条，不影响其它
            continue
        except Exception:
            _log.debug("_apply_host_regex failed", exc_info=True)
            continue
    return text


def _drop_segments_by_duration(text: str, durations: set[float],
                               tol: float = 0.02) -> str:
    lines = text.splitlines()
    out: list[str] = []
    i = 0
    n = len(lines)
    while i < n:
        ln = lines[i]
        m = _EXTINF_DUR.search(ln)
        if m:
            try:
                d = float(m.group(1))
            except ValueError:
                d = -1.0
            hit = any(abs(d - x) <= tol for x in durations)
            if hit and i + 1 < n and not lines[i + 1].startswith("#"):
                i += 2  # 跳过 EXTINF + 分片URL
                continue
        out.append(ln)
        i += 1
    return "\n".join(out)


def _apply_heuristic(text: str, lines=None) -> tuple[str, int]:
    """不依赖订阅规则的通用清理。返回 (新文本, 删除分片数)。

    lines 可传入调用方已拆好的行数组（省一次全文 splitlines）；不传则自行拆分。
    """
    if lines is None:
        lines = text.splitlines()
    out: list[str] = []
    i = 0
    n = len(lines)
    removed = 0
    in_cue = False

    def next_url_index(start: int) -> int:
        j = start
        while j < n and (lines[j].startswith("#") or not lines[j].strip()):
            j += 1
        return j

    while i < n:
        ln = lines[i]
        s = ln.strip()

        # 快路径：分片 URL 行（非标签）。清单里一半以上是这种行，直接跳过
        # 后面 4~5 次标签 startswith 判定；广告区间内仍按原语义吞掉。
        if s and not s.startswith("#"):
            if in_cue:
                i += 1
            else:
                out.append(ln)
                i += 1
            continue

        # DATERANGE 单独处理：只有带广告标记的才开/关区间，普通 DATERANGE
        #（章节、定时元数据）原样保留，不进广告区间。
        if s.startswith("#EXT-X-DATERANGE"):
            up = s.upper()
            if _DATERANGE_END_RE.search(up):
                in_cue = False
                i += 1
                continue
            if _DATERANGE_AD_RE.search(up):
                in_cue = True
                i += 1
                continue
            out.append(ln)
            i += 1
            continue

        # SCTE-35 广告区间
        if s.startswith(_CUE_OUT):
            in_cue = True
            i += 1
            continue
        if s.startswith(_CUE_IN):
            in_cue = False
            i += 1
            continue
        if s.startswith(_CUE_SKIP_TAGS):
            i += 1
            continue
        if in_cue:
            # 广告区间内：吞掉 EXTINF+URL（以及裸标签）
            if s.startswith("#EXTINF"):
                removed += 1
                i += 2
                continue
            i += 1
            continue

        # 广告 URL 关键字 / 广告投放域名：删 EXTINF+URL
        if s.startswith("#EXTINF"):
            j = next_url_index(i + 1)
            if j < n:
                url = lines[j].strip().lower()
                if _AD_URL_HINTS_RE.search(url) or \
                        _is_ad_host(_host_of(url)):
                    removed += 1
                    # 连带紧邻的 DISCONTINUITY 由后续孤立标签清理
                    i = j + 1
                    continue
        out.append(ln)
        i += 1

    # 清理因此产生的孤立/重复 DISCONTINUITY（成对的间断标记保留一个即可）
    cleaned: list[str] = []
    for ln in out:
        if ln.strip() == "#EXT-X-DISCONTINUITY":
            if cleaned and cleaned[-1].strip() == "#EXT-X-DISCONTINUITY":
                continue
        cleaned.append(ln)
    return "\n".join(cleaned), removed


def _segment_url_count_lines(lines) -> int:
    """行数组版分片计数（供已拆好行的地方复用，避免重复 splitlines）。"""
    c = 0
    for ln in lines:
        s = ln.strip()
        if s and not s.startswith("#"):
            c += 1
    return c


def _segment_url_count(text: str) -> int:
    return _segment_url_count_lines(text.splitlines())


# ---- 播放时动态检测（OK影视 Pro 式：当下分析分片序列识别广告段） ----------
def _dynamic_enabled() -> bool:
    try:
        return bool(_cfg.read("ad_filter_dynamic",True))
    except Exception:
        _log.debug("_dynamic_enabled failed", exc_info=True)
        return True


# _host_of 的进程内 LRU：一份清单里几千个分片通常只属于 1~3 个 host，
# 逐个 urlsplit 是启发式过滤的主要开销（实测 8000 分片 113ms）。
# 只做字符串切分就够——分片 URL 都是 http(s)://host/path?query 形态。
_HOST_CACHE_MAX = 2048
_host_cache: dict[str, str] = {}
_host_cache_lock = threading.Lock()
# 同一份清单的分片几乎全同源：记住"上次的 scheme://host 前缀"，
# 后续分片一次 startswith 命中，不进锁、不查字典。
_host_last_prefix = ""
_host_last_host = ""


def _host_of(url: str) -> str:
    """取 URL 的 host（小写、去端口）。带进程内缓存，热路径零 urlsplit。"""
    global _host_last_prefix, _host_last_host
    s = (url or "").strip()
    if not s:
        return ""
    if _host_last_prefix and s.startswith(_host_last_prefix):
        return _host_last_host
    hit = _host_cache.get(s)
    if hit is not None:
        return hit
    host = ""
    try:
        # 与 urlsplit(...).netloc 同语义：只有带 "//" 的绝对/协议相对地址
        # 才有 host；相对路径（main1_0.ts 这类）返回 "" —— 否则它们的
        # "文件名" 会被当成 host，动态检测的「CDN 域名切换」信号全线误判。
        i = s.find("//")
        if i < 0:
            return ""
        head = s[:i]
        if head and not (head.endswith(":")
                          and head[:-1].replace("+", "").replace("-", "")
                          .replace(".", "").isalnum()):
            return ""
        rest = s[i + 2:]
        # 去掉 userinfo（user:pass@host）
        at = rest.find("@")
        slash = rest.find("/")
        if at >= 0 and (slash < 0 or at < slash):
            rest = rest[at + 1:]
        for sep in ("/", "?", "#"):
            j = rest.find(sep)
            if j >= 0:
                rest = rest[:j]
        host = rest.split(":", 1)[0].lower()
    except Exception:
        _log.debug("_host_of failed", exc_info=True)
        return ""
    with _host_cache_lock:
        if len(_host_cache) >= _HOST_CACHE_MAX:
            # 满了清一半（不是全清，避免抖动期全部重算）
            for _k in list(_host_cache)[:len(_host_cache) // 2]:
                _host_cache.pop(_k, None)
        _host_cache[s] = host
    if host:
        # scheme://host 前缀：同源分片走上面的快路径
        _host_last_prefix = s[:s.find(host) + len(host)]
        _host_last_host = host
    return host


def _ad_like_duration(total: float) -> bool:
    return 10.0 <= total <= 180.0


def _median(values: list[int]) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    return float(ordered[len(ordered) // 2])


def _lead_group_looks_routine(lead_size: int,
                               other_sizes: list[int]) -> bool:
    """片头组防误判（移植上游 beta.4，思路对齐 LibreTV 的中位数保护）。

    采集站常把正片按固定块切分并在每个衔接处打 DISCONTINUITY，这种“片头组”
    与后续组的分片规模接近，是常规封装边界而非广告。若片头组分片数与后续各
    组中位数之差不超过 max(3, 中位数的一半)，判定为常规封装，不应删除。
    """
    if lead_size <= 0 or not other_sizes:
        return False
    median = _median(other_sizes)
    if median <= 0:
        return False
    return abs(lead_size - median) <= max(3.0, median * 0.5)


def _split_segments(lines: list[str]):
    """把 m3u8 行解析为 (segs[(dur,url)], blocks[[seg_idx...]])。
    块以 #EXT-X-DISCONTINUITY 为界。"""
    n = len(lines)
    segs: list[tuple[float, str]] = []
    blocks: list[list[int]] = [[]]
    i = 0
    while i < n:
        st = lines[i].strip()
        if st == "#EXT-X-DISCONTINUITY":
            if blocks[-1]:
                blocks.append([])
            i += 1
            continue
        if st.startswith("#EXTINF"):
            m = _EXTINF_DUR.search(st)
            dur = float(m.group(1)) if m else 0.0
            j = i + 1
            while j < n and (lines[j].strip().startswith("#") or not lines[j].strip()):
                j += 1
            url = lines[j].strip() if j < n else ""
            blocks[-1].append(len(segs))
            segs.append((dur, url))
            i = j + 1
            continue
        i += 1
    blocks = [b for b in blocks if b]
    return segs, blocks


def _detect_ad_blocks(text: str) -> tuple[str, int]:
    """播放当下按 DISCONTINUITY 分段、多信号评分识别广告段并删除。

    信号：片头/片中位置、分片时长模式异于正片主体、CDN 域名切换、广告典型
    时长、URL 广告关键字。需多信号叠加（或关键字强信号）才删，避免误伤。
    """
    lines = text.splitlines()
    segs, blocks = _split_segments(lines)
    if len(segs) < 8 or len(blocks) < 2:
        return text, 0

    main_blk = max(range(len(blocks)), key=lambda k: len(blocks[k]))
    main_durs = sorted(segs[idx][0] for idx in blocks[main_blk] if segs[idx][0] > 0)
    main_dur_med = main_durs[len(main_durs) // 2] if main_durs else 0.0
    main_hosts: dict[str, int] = {}
    for idx in blocks[main_blk]:
        h = _host_of(segs[idx][1])
        if h:
            main_hosts[h] = main_hosts.get(h, 0) + 1
    main_host = max(main_hosts, key=main_hosts.get) if main_hosts else ""

    pre_duration = 0.0
    drop: set[int] = set()
    # 各分组分片数，用于片头组的常规封装防误判
    block_sizes = [len(b) for b in blocks]
    for k, blk in enumerate(blocks):
        if k == main_blk:
            pre_duration += sum(segs[idx][0] for idx in blk)
            continue
        total = sum(segs[idx][0] for idx in blk)
        durs = sorted(segs[idx][0] for idx in blk if segs[idx][0] > 0)
        med = durs[len(durs) // 2] if durs else 0.0
        hosts = {_host_of(segs[idx][1]) for idx in blk if _host_of(segs[idx][1])}
        url_blob = " ".join(segs[idx][1] for idx in blk).lower()
        is_lead = pre_duration < 60.0 and k < main_blk
        has_kw = bool(_AD_URL_HINTS_RE.search(url_blob))
        # 广告投放域名：整块分片 host 切到广告域，与关键字同等强信号
        has_ad_host = any(_is_ad_host(h) for h in hosts)
        # 保守阈值：广告段≤120s、单组至多 15 个分片，超限不判广告；
        # 广告投放域名/明确广告路径是强信号，不受时长上限限制。
        if not (has_kw or has_ad_host) and (
                total > AD_BLOCK_MAX_S or len(blk) > AD_BLOCK_MAX_SEGS):
            pre_duration += total
            continue

        # 片头组若与后续各分组的分片规模中位数接近，属于常规 DISCONTINUITY
        # 封装边界（采集站固定切块），不是广告，跳过启发式删除；URL 强信号除外。
        if is_lead and not has_kw and not has_ad_host:
            other_sizes = [sz for j, sz in enumerate(block_sizes)
                           if j != k and sz > 0]
            if _lead_group_looks_routine(len(blk), other_sizes):
                pre_duration += total
                continue

        score = 0
        if is_lead:
            score += 2            # 片头
        elif k != main_blk:
            score += 1            # 片中/片尾边界
        if main_dur_med and med and med < main_dur_med * 0.75:
            score += 2            # 切片明显更小
        if durs and len({round(x, 3) for x in durs}) <= max(2, len(durs) // 3):
            score += 1            # 广告切片高度同构
        if main_host and hosts and main_host not in hosts:
            score += 2            # CDN 域名切换
        if _ad_like_duration(total):
            score += 1
        if has_kw:
            score += 3
        if has_ad_host:
            score += 3

        # aimimang 同款：片源方标注的固定广告时长。若主体块够长且某非主体块
        # 总时长命中 KNOWN_AD_DURS（容差 0.05s），整块剔除。
        if main_dur_med >= MIN_MAIN_DUR and any(abs(total - v) < _AD_TOL
                                                for v in KNOWN_AD_DURS):
            score += 5

        if ((has_kw or has_ad_host) and _ad_like_duration(total)) \
                or score >= 4:
            drop.update(blk)
        pre_duration += total

    if not drop:
        return text, 0

    # 重建：删除广告分片（EXTINF+其URL），保留其它标签
    out: list[str] = []
    n = len(lines)
    i = 0
    cur = 0
    while i < n:
        st = lines[i].strip()
        if st.startswith("#EXTINF"):
            j = i + 1
            while j < n and (lines[j].strip().startswith("#") or not lines[j].strip()):
                j += 1
            if cur in drop:
                i = j + 1
                cur += 1
                continue
            out.extend(lines[i:j + 1])
            cur += 1
            i = j + 1
            continue
        out.append(lines[i])
        i += 1
    # 清理孤立/重复/打头的 DISCONTINUITY
    cleaned: list[str] = []
    for ln in out:
        if ln.strip() == "#EXT-X-DISCONTINUITY":
            if not cleaned or cleaned[-1].strip() == "#EXT-X-DISCONTINUITY":
                continue
        cleaned.append(ln)
    while cleaned and cleaned[0].strip() == "#EXT-X-DISCONTINUITY":
        cleaned.pop(0)
    return "\n".join(cleaned) + ("\n" if text.endswith("\n") else ""), len(drop)


def _segment_urls(text: str) -> list[str]:
    """清单里的媒体分片 URL（按出现序，不含 # 标签行）。"""
    return [ln.strip() for ln in text.splitlines()
            if ln.strip() and not ln.strip().startswith("#")]


_MEDIA_SEQ_RE = re.compile(r"#EXT-X-MEDIA-SEQUENCE:\s*(\d+)")
_DISC_SEQ_RE = re.compile(r"#EXT-X-DISCONTINUITY-SEQUENCE:\s*(\d+)")


def _disc_before_first_seg(lines: list[str]) -> int:
    """首个分片前的 #EXT-X-DISCONTINUITY 个数。"""
    c = 0
    for ln in lines:
        s = ln.strip()
        if s and not s.startswith("#"):
            break
        if s == "#EXT-X-DISCONTINUITY":
            c += 1
    return c


def _fix_sequence_tags(original: str, filtered: str) -> str:
    """剥离分片后修正序号标签（RFC 8216 §4.3.3.2/§4.3.3.5）。

    - #EXT-X-MEDIA-SEQUENCE：按前导删除的分片数递增；原表无此标签且删
      了前导分片时补一个（值 = 前导删除数，即首个保留分片的真实序号）。
    - #EXT-X-DISCONTINUITY-SEQUENCE：按首片前间断标记数的变化量调整；
      原表无此标签时不补。
    - 对齐失败（订阅正则改写过分片 URL、新表不是原表的子序列）时原样
      返回，绝不因修正损坏清单。零网络、纯字符串操作，不拖慢起播。
    """
    try:
        orig_segs = _segment_urls(original)
        new_segs = _segment_urls(filtered)
        if not orig_segs or not new_segs:
            return filtered
        # 子序列对齐：新表分片须按序出现在原表里
        p = 0
        first_idx = None
        for u in new_segs:
            while p < len(orig_segs) and orig_segs[p] != u:
                p += 1
            if p >= len(orig_segs):
                return filtered
            if first_idx is None:
                first_idx = p
            p += 1
        leading_removed = first_idx or 0
        d_orig = _disc_before_first_seg(original.splitlines())
        d_new = _disc_before_first_seg(filtered.splitlines())
        if leading_removed == 0 and d_new == d_orig:
            return filtered

        lines = filtered.splitlines()
        trailing_nl = filtered.endswith("\n")
        out: list[str] = []
        media_fixed = False
        disc_fixed = False
        for ln in lines:
            s = ln.strip()
            if not media_fixed:
                m = _MEDIA_SEQ_RE.search(s)
                if m:
                    out.append(_MEDIA_SEQ_RE.sub(
                        "#EXT-X-MEDIA-SEQUENCE:"
                        f"{int(m.group(1)) + leading_removed}", s, count=1))
                    media_fixed = True
                    continue
            if not disc_fixed:
                m = _DISC_SEQ_RE.search(s)
                if m:
                    out.append(_DISC_SEQ_RE.sub(
                        "#EXT-X-DISCONTINUITY-SEQUENCE:"
                        f"{max(0, int(m.group(1)) + (d_new - d_orig))}",
                        s, count=1))
                    disc_fixed = True
                    continue
            out.append(ln)
        if leading_removed > 0 and not media_fixed:
            ins = f"#EXT-X-MEDIA-SEQUENCE:{leading_removed}"
            if out and out[0].strip() == "#EXTM3U":
                out.insert(1, ins)
            else:
                out.insert(0, ins)
        body = "\n".join(out)
        return body + ("\n" if trailing_nl else "")
    except Exception:
        _log.debug("_fix_sequence_tags failed", exc_info=True)
        return filtered


# ---- 内置厂商规则库（借鉴开源去广告思路/参数，自行实现） ------------------
# 阈值取保守值：广告段 3-120s、单个 discontinuity group 至多 15 个分片；
# 超过上限的块永不判广告。厂商策略按采集云域名模式匹配，时长上限更严。
AD_BLOCK_MIN_S = 3.0
AD_BLOCK_MAX_S = 120.0
AD_BLOCK_MAX_SEGS = 15

VENDOR_AD_RULES = (
    {"name": "木耳云", "hosts": (r"hmrv", r"heimuer"), "cap": 18.0,
     "strategy": "equal_dur_3_4",
     "desc": "间断块内 3-4 个等时长分片、总长≤18s"},
    {"name": "量子云", "hosts": (r"^lz-?cdn", r"cdnlz"), "cap": 18.0,
     "strategy": "name_len_mod37",
     "desc": "分片文件名长度模 37 模式异于正片、总长≤18s"},
    {"name": "非凡云", "hosts": (r"ffzy",), "cap": 22.0,
     "strategy": "disc_block",
     "desc": "间断标记间的非主体块、总长≤22s"},
    {"name": "艾昆云", "hosts": (r"bfikuncdn",), "cap": 18.0,
     "strategy": "equal_dur",
     "desc": "间断块内分片等时长、总长≤18s"},
    {"name": "魔都云", "hosts": (r"modujx",), "cap": 18.0,
     "strategy": "url_mark", "mark": "/9104kb",
     "desc": "分片路径含 /9104kb、总长≤18s"},
    {"name": "神马云", "hosts": (r"^high\d*-p", r"hdzyk"), "cap": 20.0,
     "strategy": "tail_block",
     "desc": "片尾间断块、总长≤20s"},
)


def _vendor_for(hosts: set[str]):
    for rule in VENDOR_AD_RULES:
        for pat in rule["hosts"]:
            rx = re.compile(pat)
            if any(rx.search(h) for h in hosts if h):
                return rule
    return None


def _apply_vendor_rules(text: str, media_url: str = "") -> tuple[str, int]:
    """厂商策略层：命中厂商域名时，按其策略删非主体间断块（点播限定）。"""
    if "#EXT-X-ENDLIST" not in text:
        return text, 0
    lines = text.splitlines()
    segs, blocks = _split_segments(lines)
    if len(blocks) < 2 or not segs:
        return text, 0
    hosts = {_host_of(media_url)} | {_host_of(u) for _d, u in segs}
    rule = _vendor_for(hosts)
    if not rule:
        return text, 0
    main_blk = max(range(len(blocks)),
                   key=lambda k: sum(segs[i][0] for i in blocks[k]))
    main_names = [segs[i][1].rsplit("/", 1)[-1] for i in blocks[main_blk]]
    main_mod = None
    if main_names:
        mods = [len(n) % 37 for n in main_names]
        main_mod = max(set(mods), key=mods.count)
    drop: set[int] = set()
    for k, blk in enumerate(blocks):
        if k == main_blk or len(blk) > AD_BLOCK_MAX_SEGS:
            continue
        total = sum(segs[i][0] for i in blk)
        if not (AD_BLOCK_MIN_S <= total <= min(rule["cap"], AD_BLOCK_MAX_S)):
            continue
        durs = [segs[i][0] for i in blk]
        strat = rule["strategy"]
        ok = False
        if strat == "equal_dur_3_4":
            ok = 3 <= len(blk) <= 4 and max(durs) - min(durs) <= 0.05
        elif strat == "equal_dur":
            ok = len(blk) >= 2 and max(durs) - min(durs) <= 0.05
        elif strat == "disc_block":
            ok = True
        elif strat == "tail_block":
            ok = k == len(blocks) - 1
        elif strat == "url_mark":
            ok = all(rule["mark"] in segs[i][1] for i in blk)
        elif strat == "name_len_mod37":
            mods = {len(segs[i][1].rsplit("/", 1)[-1]) % 37 for i in blk}
            ok = len(mods) == 1 and main_mod is not None \
                and mods != {main_mod}
        if ok:
            drop.update(blk)
    if not drop or len(drop) >= len(segs):
        return text, 0
    out: list[str] = []
    i, cur, n = 0, 0, len(lines)
    while i < n:
        st = lines[i].strip()
        if st.startswith("#EXTINF"):
            j = i + 1
            while j < n and (lines[j].strip().startswith("#")
                             or not lines[j].strip()):
                j += 1
            if cur not in drop:
                out.extend(lines[i:j + 1])
            i = j + 1
            cur += 1
            continue
        out.append(lines[i])
        i += 1
    cleaned: list[str] = []
    for ln in out:
        if ln.strip() == "#EXT-X-DISCONTINUITY" and (
                not cleaned
                or cleaned[-1].strip() == "#EXT-X-DISCONTINUITY"):
            continue
        cleaned.append(ln)
    body = "\n".join(cleaned)
    return body + ("\n" if text.endswith("\n") else ""), len(drop)


# ---- 用户自定义去广告规则 -------------------------------------------------
# 配置 ad_rules：一行一条 "类型:值"（也接受 {"type":..,"value":..} dict）。
#   domain:ads.example.com        分片域名包含该串
#   url_contains:/ad/             分片 URL 包含该串（不分大小写）
#   regex:.*_ad_\\d+\\.ts          正则匹配分片 URL
#   duration_lt:3                 时长 <3 秒且处于非主体 DISCONTINUITY 段
# 保守原则：直播（无 ENDLIST）不应用用户规则；一轮删除超过 60% 分片视为
# 规则写太宽，整层回退；非法规则忽略并在管理页回显错误。
_USER_RULE_TYPES = ("domain", "url_contains", "regex", "duration_lt")
_USER_RULE_MAX = 200          # 规则条数上限
_USER_RULE_LEN_MAX = 200      # 单条长度上限（regex 同此，防 ReDoS 面）
# 嵌套量词（(a+)+、(.*)* 等）是灾难性回溯的典型形态，直接拒绝。
_NESTED_QUANT_RE = re.compile(r"\([^()]*[+*][^()]*\)\s*(?:[+*]|\{\d)")
_BACKREF_RE = re.compile(r"\\[1-9]|\(\?P=")


def parse_user_rules(raw) -> tuple[list[dict], list[str]]:
    """校验用户规则，返回 (可用规则[{type,value,raw}], 错误信息列表)。"""
    rules: list[dict] = []
    errors: list[str] = []
    items = raw if isinstance(raw, list) else []
    if len(items) > _USER_RULE_MAX:
        errors.append(f"规则超过 {_USER_RULE_MAX} 条，多余部分忽略")
        items = items[:_USER_RULE_MAX]
    for item in items:
        if isinstance(item, dict):
            typ = str(item.get("type") or "").strip().lower()
            val = str(item.get("value") or "").strip()
            line = f"{typ}:{val}"
            if item.get("enabled") is False:
                continue
        else:
            line = str(item or "").strip()
            if not line or line.startswith("#"):
                continue
            typ, sep, val = line.partition(":")
            typ, val = typ.strip().lower(), val.strip()
            if not sep:
                errors.append(f"无法识别（缺类型前缀）: {line[:60]}")
                continue
        if typ not in _USER_RULE_TYPES:
            errors.append(f"未知类型 {typ or '(空)'}: {line[:60]}")
            continue
        if not val or len(val) > _USER_RULE_LEN_MAX:
            errors.append(f"值为空或过长: {line[:60]}")
            continue
        if typ == "duration_lt":
            try:
                num = float(val)
            except ValueError:
                errors.append(f"duration_lt 需为数字秒: {line[:60]}")
                continue
            if not (0 < num <= 60):
                errors.append(f"duration_lt 须在 0-60 秒: {line[:60]}")
                continue
            val = str(num)
        elif typ == "regex":
            if _NESTED_QUANT_RE.search(val) or _BACKREF_RE.search(val):
                errors.append(f"regex 含嵌套量词/反向引用，已拒绝: {line[:60]}")
                continue
            try:
                re.compile(val)
            except re.error as exc:
                errors.append(f"regex 无法编译（{exc.msg}）: {line[:60]}")
                continue
        elif typ == "domain":
            val = val.lower().split("://")[-1].split("/")[0]
            if not val or " " in val:
                errors.append(f"domain 格式不对: {line[:60]}")
                continue
        rules.append({"type": typ, "value": val, "raw": f"{typ}:{val}"})
    return rules, errors


def user_rules() -> tuple[list[dict], list[str]]:
    """从配置读用户规则（校验后）。"""
    try:
        raw = _cfg.config.read("ad_rules", []) or []
    except (AttributeError, TypeError, ValueError):
        _log.debug("user_rules read failed", exc_info=True)
        return [], []
    return parse_user_rules(raw)


def save_user_rules(raw) -> tuple[list[str], list[str]]:
    """校验并保存用户规则到配置。返回 (已保存行, 错误列表)。"""
    rules, errors = parse_user_rules(raw)
    lines = [r["raw"] for r in rules]
    _cfg.config.save({"ad_rules": lines})
    return lines, errors


def _apply_user_rules(text: str) -> tuple[str, int]:
    """应用用户规则删分片。直播/无规则/删太狠时原样返回。"""
    rules, _errors = user_rules()
    if not rules or "#EXT-X-ENDLIST" not in text:
        return text, 0
    lines = text.splitlines()
    segs, blocks = _split_segments(lines)
    if not segs:
        return text, 0
    # 主体段 = 总时长最大的 DISCONTINUITY 块；duration_lt 只删非主体段的短片
    main_blk = max(range(len(blocks)),
                   key=lambda k: sum(segs[i][0] for i in blocks[k])) \
        if blocks else -1
    seg_block = {}
    for k, blk in enumerate(blocks):
        for idx in blk:
            seg_block[idx] = k
    compiled = []
    for r in rules:
        if r["type"] == "regex":
            try:
                compiled.append((r, re.compile(r["value"], re.I)))
            except re.error:
                _log.debug("user regex compile failed", exc_info=True)
        else:
            compiled.append((r, None))

    def hit(idx: int) -> bool:
        dur, url = segs[idx]
        low = url.lower()
        host = _host_of(low)
        for r, rx in compiled:
            t, v = r["type"], r["value"]
            if t == "domain" and v in host:
                return True
            if t == "url_contains" and v.lower() in low:
                return True
            if t == "regex" and rx is not None and rx.search(url[:2048]):
                return True
            if t == "duration_lt" and len(blocks) > 1 \
                    and seg_block.get(idx) != main_blk \
                    and 0 < dur < float(v):
                return True
        return False

    drop = {i for i in range(len(segs)) if hit(i)}
    if not drop:
        return text, 0
    # 护栏：删掉超过 60% 分片说明规则写太宽，整层回退保正片
    if len(drop) > max(1, int(len(segs) * 0.6)):
        _log.info("用户去广告规则命中 %d/%d 分片过宽，已回退",
                  len(drop), len(segs))
        return text, 0
    out: list[str] = []
    i, cur, n = 0, 0, len(lines)
    while i < n:
        st = lines[i].strip()
        if st.startswith("#EXTINF"):
            j = i + 1
            while j < n and (lines[j].strip().startswith("#")
                             or not lines[j].strip()):
                j += 1
            if cur in drop:
                i = j + 1
            else:
                out.extend(lines[i:j + 1])
                i = j + 1
            cur += 1
            continue
        out.append(lines[i])
        i += 1
    cleaned: list[str] = []
    for ln in out:
        if ln.strip() == "#EXT-X-DISCONTINUITY" and (
                not cleaned
                or cleaned[-1].strip() == "#EXT-X-DISCONTINUITY"):
            continue
        cleaned.append(ln)
    body = "\n".join(cleaned)
    return body + ("\n" if text.endswith("\n") else ""), len(drop)


def filter_hls(text: str | None, media_url: str = "",
               use_heuristic: bool = True) -> tuple[str, int]:
    """对一份 m3u8 文本去广告（同步、不探测分片）。

    返回 (过滤后文本, 删除的媒体分片数估计)。任何异常都回退原文。
    子清单（master，含 #EXT-X-STREAM-INF）不做分片处理。

    注意：识别"重新编码拼接、无任何结构特征"的广告需要读分片头 SPS，属于
    网络异步操作，由 ``filter_hls_async`` 完成；本函数只跑零网络的规则层。
    """
    if not text or not enabled():
        return text or "", 0
    try:
        original = text
        if "#EXT-X-STREAM-INF" in text:
            return text, 0  # 主清单不分片

        # 行数组只拆一次：计数与启发式共用（host 正则改写过 text 时失效重建）。
        lines = text.splitlines()
        before = _segment_url_count_lines(lines)

        # 1) 订阅 host 规则（TVBox rules）
        if media_url:
            patterns = _rules_for(media_url)
            if patterns:
                text = _apply_host_regex(text, patterns)
                lines = text.splitlines()  # 文本已变，行数组作废

        # 2) 通用启发式（SCTE35/关键字/广告域名）
        if use_heuristic:
            text, _removed_h = _apply_heuristic(text, lines=lines)
            lines = None  # 返回新文本，旧行数组不再代表当前内容
        # 2.4) 内置厂商规则库（采集云策略 + 保守阈值）
        text, _removed_vendor = _apply_vendor_rules(text, media_url)
        if _removed_vendor:
            lines = None
        # 2.5) 用户自定义规则（可补充/覆盖厂商层未覆盖的广告）（直播不应用，删太宽整层回退）
        text, _removed_user = _apply_user_rules(text)
        if _removed_user:
            lines = None
        # 3) 播放时动态检测（无 rules 时按分段+时长+CDN 识别广告段）
        if _dynamic_enabled():
            # 计数只在上面的层确实改过文本时才重扫
            cur_cnt = before if lines is not None else _segment_url_count(text)
            if cur_cnt >= 8:
                text, _removed_dyn = _detect_ad_blocks(text)

        after = _segment_url_count(text)
        # before-after 即实际删除数（各层各自的计数不再另加，否则同一批
        # 分片会被重复计入）。
        removed = max(0, before - after)

        # 安全护栏：媒体分片被清空说明规则误伤，回退（复用 after，不再重扫）
        if before > 0 and after == 0:
            return original, 0
        # 时长护栏：长片被删掉过半时长必是规则误伤正片（真机
        # 《拾遗》只剩 7 分钟疑似此类），整表回退宁可带广告。
        def _dur(t: str) -> float:
            total = 0.0
            for m in re.finditer(r"#EXTINF:\s*([\d.]+)", t or ""):
                try:
                    total += float(m.group(1))
                except ValueError:
                    _log.debug("extinf parse failed", exc_info=True)
            return total

        _before_dur, _after_dur = _dur(original), _dur(text)
        # 点播（有 ENDLIST）分片数护栏：EXTINF 缺失/为 0 时时长
        # 护栏失效，短片（<600s，如短剧单集）此前也无保护——
        # 规则误删过半分片一律整表回退。直播窗口不套（广告时段
        # 本就可能占窗口过半，SCTE  cue 删除是正常行为）。
        _is_vod = "#EXT-X-ENDLIST" in original
        if _is_vod and before >= 8 and after * 2 < before:
            _log.warning(
                "adfilter removed over half segments "
                "(%d -> %d), rollback", before, after)
            return original, 0
        # 时长护栏保持 600s 门槛：短片广告占比本就可能过半
        # （片头广告 200s + 正文 100s 的合成样本即如此），短片
        # 防误伤靠上面的分片数护栏，不靠时长。
        if _before_dur >= 600 and _after_dur < _before_dur * 0.5:
            _log.warning(
                "adfilter removed over half duration "
                "(%.0fs -> %.0fs), rollback", _before_dur, _after_dur)
            return original, 0
        # 剥离后修正序号标签（前导删除才动 MEDIA-SEQUENCE）
        return _fix_sequence_tags(original, text), removed
    except Exception:
        _log.debug("filter_hls failed", exc_info=True)
        return original, 0




# ---- 分片编码参数(SPS)指纹层：识别"重新编码拼接"的无特征广告 ---------------
# 移植 MoonTV ad-filter/segment-media-probe（MIT）。只能由 filter_hls_async 调用。
_SPS_HEAD_BYTES = 4 * 1024          # 首轮只读 4KB（实测 SPS 在分片前 1.4KB 内）
_SPS_FALLBACK_BYTES = 32 * 1024     # 首轮没解析到再补读 32KB
_SPS_MAX_AD_BLOCK_SECONDS = 300.0   # 超过此时长的块更可能是正文，不参与
_SPS_MAX_BLOCKS = 120               # 块太多放弃探测，退化为结构判定
_SPS_MIN_CANDIDATES = 3             # 候选块太少不做统计
_SPS_CONCURRENCY = 12              # 探测并发
_SPS_BUDGET_SECONDS = 6.0          # 整轮探测总时间预算
_SPS_MIN_DOMINANT_RATIO = 0.75     # 正文指纹按【时长加权】至少占 75%
_SPS_MAX_REMOVED_RATIO = 0.5       # 最多剔除总时长的 50%
_SPS_WARMUP = 3                    # 前几块全失败（反盗链）就整体放弃
_SPS_SEGMENTS_PER_BLOCK = 2        # 每块最多探前几个分片
_SPS_CACHE_LIMIT = 2048
_SPS_CACHE_TTL = 3600.0            # 成功指纹缓存 1h

# 进程内分片指纹缓存：url -> (profile, ts)
_sps_cache: dict[str, tuple[dict, float]] = {}
_sps_inflight: dict[str, "asyncio.Future"] = {}
_sps_cache_lock = threading.RLock()


def sps_enabled() -> bool:
    """SPS 编码指纹去广告开关，默认开启；可在管理页单独关闭。"""
    try:
        return bool(_cfg.read("ad_filter_sps",True))
    except Exception:
        _log.debug("sps_enabled failed", exc_info=True)
        return True


def reset_sps_cache() -> None:
    with _sps_cache_lock:
        _sps_cache.clear()
        _sps_inflight.clear()


def _sps_cache_get(url: str):
    with _sps_cache_lock:
        ent = _sps_cache.get(url)
        if not ent:
            return None
        prof, ts = ent
        if time.monotonic() - ts > _SPS_CACHE_TTL:
            _sps_cache.pop(url, None)
            return None
        return prof


def _sps_cache_put(url: str, prof: dict) -> None:
    if not prof:
        return
    with _sps_cache_lock:
        if len(_sps_cache) >= _SPS_CACHE_LIMIT:
            # 满了删最旧一半而非全清：避免全清后所有分片指纹同时重探抖动
            for _old in list(_sps_cache)[:len(_sps_cache) // 2]:
                _sps_cache.pop(_old, None)
        _sps_cache[url] = (prof, time.monotonic())


def _analyze_blocks(text: str):
    """把点播 m3u8 切成 (tokens, blocks)。块以 #EXT-X-DISCONTINUITY 为界。

    tokens: [("plain", 原始行), ("seg", 原始行列表, block_id)]，用于无损重建。
    blocks: [{id, dur, uris:[绝对待解析的原始uri], n}]，仅含分片。
    直播/主清单返回 None。
    """
    if "#EXT-X-STREAM-INF" in text or "#EXT-X-ENDLIST" not in text:
        return None
    lines = text.splitlines()
    tokens: list = []
    blocks: dict[int, dict] = {}
    block_id = 0
    pending: list[str] = []

    def ensure(bid):
        b = blocks.get(bid)
        if b is None:
            b = {"id": bid, "dur": 0.0, "uris": [], "n": 0}
            blocks[bid] = b
        return b

    def flush():
        nonlocal pending
        if pending:
            tokens.append(("plain", list(pending)))
            pending = []

    pending_dur = 0.0
    for raw in lines:
        s = raw.strip()
        if not s:
            pending.append(raw)
            continue
        if s == "#EXT-X-DISCONTINUITY":
            flush()
            block_id += 1
            tokens.append(("plain", [raw]))
            continue
        if s.startswith("#"):
            if s.startswith("#EXTINF"):
                m = _EXTINF_DUR.search(s)
                pending_dur = float(m.group(1)) if m else 0.0
            pending.append(raw)
            continue
        # 分片 URL
        b = ensure(block_id)
        b["dur"] += pending_dur
        b["uris"].append(s)
        b["n"] += 1
        tokens.append(("seg", pending + [raw], block_id))
        pending = []
        pending_dur = 0.0
    flush()
    ordered = [blocks[k] for k in sorted(blocks) if blocks[k]["n"] > 0]
    return tokens, ordered


def _dominant_profile(weighted, min_ratio=_SPS_MIN_DOMINANT_RATIO):
    """对成功样本按【块时长】加权投票，返回加权占比≥min_ratio 的指纹，否则 None。

    weighted: [(profile, weight_seconds), ...]。按块时长而非块数加权——真实
    点播里正文是数十分钟的长块、广告是几十秒短块，即便广告块数多也压不过
    正文时长；遇到正文/广告等时长的畸形样本则因占比不足而放弃判定（不删）。
    """
    tally: dict[str, tuple[dict, float]] = {}
    total = 0.0
    for p, w in weighted:
        if not p or not (w and w > 0):
            continue
        try:
            import sps as _sps
            k = _sps.profile_key(p)
        except Exception:
            _log.debug("_dominant_profile failed", exc_info=True)
            continue
        total += w
        if k in tally:
            prof, cur = tally[k]
            tally[k] = (prof, cur + w)
        else:
            tally[k] = (p, w)
    if not tally or total <= 0:
        return None
    _key, (prof, w) = max(tally.items(), key=lambda kv: kv[1][1])
    if w / total < min_ratio:
        return None
    return prof


def _rebuild_without_blocks(tokens, drop_ids: set, trailing_newline: bool) -> str:
    out: list[str] = []
    for tok in tokens:
        if tok[0] == "seg" and tok[2] in drop_ids:
            continue
        if tok[0] == "seg":
            out.extend(tok[1])
        else:
            out.extend(tok[1])
    # 清理孤立/重复/打头的 DISCONTINUITY
    cleaned: list[str] = []
    for ln in out:
        if ln.strip() == "#EXT-X-DISCONTINUITY":
            if not cleaned or cleaned[-1].strip() == "#EXT-X-DISCONTINUITY":
                continue
        cleaned.append(ln)
    while cleaned and cleaned[0].strip() == "#EXT-X-DISCONTINUITY":
        cleaned.pop(0)
    body = "\n".join(cleaned)
    return body + ("\n" if trailing_newline else "")


async def _probe_one(url, fetch_head, sem, deadline):
    """读一个分片的头并解析 SPS；任何失败/超时返回 None（不做判定）。

    成功结果按 url 缓存 TTL。单次探测独立执行（不做跨调用 in-flight 合并，
    避免共享 Future 在时间预算耗尽后被误复用）；同一份播放列表内一个 URL
    只会被取一次，缓存已足够去重。
    """
    cached = _sps_cache_get(url)
    if cached is not None:
        return cached
    try:
        async with sem:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            import sps as _sps
            prof = None
            first_head = await fetch_head(
                url, _SPS_HEAD_BYTES,
                timeout=min(4.0, max(0.5, remaining)))
            if first_head:
                prof = _sps.parse_media_profile_head(first_head)
            # 4KB 没解析到 SPS：补读 32KB 兜底（SPS 偶尔靠后）
            if prof is None and deadline - time.monotonic() > 0:
                more_head = await fetch_head(
                    url, _SPS_FALLBACK_BYTES,
                    timeout=min(4.0, max(0.5, deadline - time.monotonic())))
                if more_head:
                    prof = _sps.parse_media_profile_head(more_head)
            if prof:
                _sps_cache_put(url, prof)
            return prof
    except Exception:
        _log.debug("_probe_one failed", exc_info=True)
        return None


async def filter_hls_async(text, media_url, fetch_head, use_heuristic=True):
    """先跑零网络规则层，再用分片 SPS 指纹层补识别"无特征重编码广告"。

    fetch_head: async (absolute_segment_url, limit_bytes, timeout) -> bytes|None，
                由 app 提供（复用取源/防盗链头与直连策略，只 Range 读头）。
    返回 (text, removed)。探测失败/样本不足/占比不达标时只保留规则层结论。
    """
    # 规则层（同步）
    text, removed = filter_hls(text, media_url, use_heuristic=use_heuristic)
    if not text or not sps_enabled():
        return text, removed
    try:
        import sps as _sps
        analyzed = _analyze_blocks(text)
        if not analyzed:
            return text, removed
        tokens, blocks = analyzed
        # 所有有分片的块都参与：正文是分钟级长块、广告是几十秒短块，
        # 靠【时长加权】投票 + 占比守卫区分，不按块时长排除（否则会把正文排除、
        # 反而让广告块成为投票多数）。
        candidates = [b for b in blocks if b["dur"] > 0]
        if not (_SPS_MIN_CANDIDATES <= len(candidates) <= _SPS_MAX_BLOCKS):
            return text, removed

        sem = asyncio.Semaphore(_SPS_CONCURRENCY)
        deadline = time.monotonic() + _SPS_BUDGET_SECONDS

        async def probe_block(b):
            for uri in b["uris"][:_SPS_SEGMENTS_PER_BLOCK]:
                if time.monotonic() >= deadline:
                    return None
                try:
                    absu = urljoin(media_url, uri)
                except Exception:
                    _log.debug("probe_block failed", exc_info=True)
                    continue
                p = await _probe_one(absu, fetch_head, sem, deadline)
                if p:
                    return (b, p)
            return None

        # warmup：前几块全失败（典型反盗链 403）就不铺开，避免刷请求
        warmup = await asyncio.gather(
            *[probe_block(b) for b in candidates[:_SPS_WARMUP]])
        if all(x is None for x in warmup):
            return text, removed
        rest = []
        if len(candidates) > _SPS_WARMUP:
            rest = await asyncio.gather(
                *[probe_block(b) for b in candidates[_SPS_WARMUP:]])
        entries = [e for e in (*warmup, *rest) if e]

        # 覆盖率守卫：至少一半块（且≥3）读到指纹，否则不判
        need = max(3, (len(candidates) + 1) // 2)
        if len(entries) < need:
            return text, removed

        dominant = _dominant_profile([(p, b["dur"]) for b, p in entries])
        if not dominant:
            return text, removed

        drop: set[int] = set()
        for b, p in entries:
            if not _sps.same_profile(p, dominant):
                drop.add(b["id"])
        if not drop:
            return text, removed

        total_dur = sum(b["dur"] for b in blocks)
        drop_dur = sum(b["dur"] for b in blocks if b["id"] in drop)
        total_n = sum(b["n"] for b in blocks)
        drop_n = sum(b["n"] for b in blocks if b["id"] in drop)
        # 守卫：删光 / 超过一半时长 / 超过一半分片 → 判定不可信，放弃
        if drop_n >= total_n or (total_dur and drop_dur / total_dur > _SPS_MAX_REMOVED_RATIO):
            return text, removed

        new_text = _rebuild_without_blocks(tokens, drop, text.endswith("\n"))
        if _segment_url_count(new_text) == 0:
            return text, removed
        # SPS 层又剥了块：相对规则层输出再修正一次序号标签
        return _fix_sequence_tags(text, new_text), removed + drop_n
    except Exception:
        _log.debug("filter_hls_async failed", exc_info=True)
        return text, removed


# ---- 选集列表层：去掉“关注公众号/加微信/加群”等假选集广告 ----------------
# 命中即视为广告选集（非正片）。仅作用于选集【名称】，不碰正片名。
_EP_AD_PATTERNS = (
    r"关注(?:公众号|微信|官方|公众|抖音|快手)",
    r"(?:官方)?公众号",
    r"加(?:微信|群|VX|vx|V信|企微|客服)",
    r"(?:添加|联系)(?:微信|客服|QQ|qq)",
    r"扫码(?:关注|领取|添加)",
    r"微信[:：]?\s*[A-Za-z0-9_\-]{4,}",
    r"(?:QQ|qq)群?\s*[:：]?\s*\d{5,}",
    r"(?:VX|vx|v信|薇信)\s*[:：]?\s*[A-Za-z0-9_\-]{4,}",
    r"领(?:取|红包)(?:福利|资源|大片|影视)",
    r"(?:永久|免费)(?:网址|地址|入口|官网|看片)",
    r"(?:更多|精彩)(?:资源|影片|大片)?(?:请|前往|访问|关注)",
    r"(?:复制|打开)(?:浏览器|链接).{0,12}(?:搜索|访问|打开|下载)",
    r"www\.[A-Za-z0-9.\-]+\.(?:com|net|cn|cc|xyz|top|vip|tv|me|app)",
    r"[A-Za-z0-9.\-]+\.(?:com|net|cn|cc|xyz|top|vip|tv)\s*$",
    r"下载\s*(?:APP|app|应用|客户端)",
    r"(?:广告|推广|宣发|引流)(?:位|片|视频|选集)?$",
    r"本(?:集|片|视频)由.{0,20}(?:赞助|提供|广告)",
)
_EP_AD_RE = [re.compile(p, re.I) for p in _EP_AD_PATTERNS]

# 白名单：选集名里出现这些正片信号时，即使含“加/关注”等也不轻易删（降低误伤）。
# 仅当名字里没有任何集数/正片结构，且明确命中强引流模式时才删。
_EP_REAL = re.compile(
    r"(?:第?\s*\d{1,4}\s*[集期话]|^\s*\d{1,4}\s*$|正片|预告|花絮|花絮|彩蛋|"
    r"HD|BD|TC|TS|清晰|国语|粤语|中英|字幕|线路|CD\d|完结|大结局|"
    r"上$|下$|中$|前$|后$)")


def is_ad_episode(name: str) -> bool:
    """选集名是否为引流广告（公众号/微信/加群/网址/下载APP 等）。"""
    if not enabled():
        return False
    n = (name or "").strip()
    if not n or len(n) > 60:
        return False
    if _EP_REAL.search(n):
        return False
    return any(rx.search(n) for rx in _EP_AD_RE)
