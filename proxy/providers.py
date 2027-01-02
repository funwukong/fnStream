#!/usr/bin/env python3
"""在线资源 provider：苹果 CMS V10 标准 JSON 接口（ac=detail）。

资源站返回的播放地址有两种：
  - 直链：http(s)://....m3u8 / .mp4
  - 中转页（/share/<id> 等）：需要解析，PoC 阶段标记为需解析、先跳过
provider 只负责"搜索→条目→播放 URL 列表"，不做转码。
"""
from __future__ import annotations

import asyncio
import re
import threading
import time
import urllib.parse
from collections import deque
from dataclasses import dataclass, field

import httpx

import features
import netutil

try:
    from fnlog import get_logger
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("providers")

# P1-14 高频日志采样（与 app.py 的同名小工具各自独立，避免 providers
# 依赖 app 造成循环引用）：死源跳过每搜 1 条 INFO，搜索扇出时会刷爆日志。
# 默认只记 debug，每 100 次采样 1 条 info 保留心跳。
_LOG_SAMPLE: dict[str, int] = {}
_SEARCH_METRICS_LOCK = threading.Lock()
_SEARCH_METRICS = deque(maxlen=1000)
_SEARCH_METRICS_TOTAL: dict[str, dict] = {}


def record_search_metric(source_id: str, *, status: str, duration_ms: float,
                         result_count: int = 0) -> None:
    """Store only source-level aggregate counters; never retain query/result/URL."""
    sid = str(source_id or "unknown")[:96]
    with _SEARCH_METRICS_LOCK:
        row = _SEARCH_METRICS_TOTAL.setdefault(sid, {
            "calls": 0, "success": 0, "failed": 0, "cancelled": 0,
            "results": 0, "duration_ms_total": 0.0, "last_duration_ms": 0.0,
        })
        row["calls"] += 1
        row["duration_ms_total"] += max(0.0, float(duration_ms))
        row["last_duration_ms"] = round(max(0.0, float(duration_ms)), 1)
        row["results"] += max(0, int(result_count or 0))
        if status in ("success", "failed", "cancelled"):
            row[status] += 1
        _SEARCH_METRICS.append({"source_id": sid, "status": status,
                                "duration_ms": round(max(0.0, float(duration_ms)), 1),
                                "result_count": max(0, int(result_count or 0)),
                                "at": time.time()})


def search_metrics_snapshot(*, reset: bool = False) -> dict:
    with _SEARCH_METRICS_LOCK:
        data = {sid: {**row,
                      "avg_duration_ms": round(row["duration_ms_total"] / row["calls"], 1)
                      if row["calls"] else 0.0}
                for sid, row in _SEARCH_METRICS_TOTAL.items()}
        recent = list(_SEARCH_METRICS)[-100:]
        if reset:
            _SEARCH_METRICS_TOTAL.clear()
            _SEARCH_METRICS.clear()
    return {"sources": data, "recent": recent}


def _sampled_log(key: str, every: int = 100) -> bool:
    """该 key 的第 every 次调用返回 True（其余时间调用方记 debug）。"""
    n = _LOG_SAMPLE.get(key, 0) + 1
    _LOG_SAMPLE[key] = n
    return n % every == 0

try:
    import sourcehealth as _health
except Exception:
    _log.debug("sourcehealth import failed", exc_info=True)
    _health = None  # type: ignore


def _source_health_enabled() -> bool:
    """源健康自动降级开关（config.source_health_enabled，默认 True）。

    惰性读 config，避免与 config.py（import providers）循环导入。
    关时：搜索不再跳过冷却窗内的死源，也不再记录新的健康画像
    （降级不记录/不冷却）；开关开时行为与改前一致。
    """
    try:
        from config import config as _cfg
        # 热路径单键读：config.get() 整份深拷贝（~370µs）在此每源
        # 搜索都要付一次，read() 只取一键（语义含打桩兼容，见 config.read）。
        return bool(_cfg.read("source_health_enabled", True))
    except Exception:
        _log.debug("_source_health_enabled failed", exc_info=True)
        return True

# 2026-10-17 国内直连实测（搜索+m3u8 直链可达性）。403/404 多为走 Clash 代理所致。
DEFAULT_SOURCES: list[dict] = [
    {"id": "baofeng", "name": "暴风资源", "api": "https://bfzyapi.com/api.php/provide/vod/at/json", "enabled": True},
    {"id": "ffzy", "name": "非凡资源", "api": "https://cj.ffzyapi.com/api.php/provide/vod/at/json", "enabled": True},
    {"id": "lzi", "name": "量子资源", "api": "https://cj.lziapi.com/api.php/provide/vod/at/json", "enabled": True},
    {"id": "wujin", "name": "无尽资源", "api": "https://api.wujinapi.me/api.php/provide/vod/at/json", "enabled": False},
    {"id": "youku", "name": "优酷资源", "api": "https://api.ukuapi88.com/api.php/provide/vod/at/json", "enabled": True},
    {"id": "guangsu", "name": "光速资源", "api": "https://api.guangsuapi.com/api.php/provide/vod/at/json", "enabled": True},
    {"id": "ruyi", "name": "如意资源", "api": "https://cj.rycjapi.com/api.php/provide/vod/at/json", "enabled": False},
    {"id": "jisu", "name": "极速资源", "api": "https://jszyapi.com/api.php/provide/vod/at/json", "enabled": True},
    {"id": "xinlang", "name": "新狼资源", "api": "https://api.xinlangapi.com/xinlangapi.php/provide/vod/at/json", "enabled": True},
    {"id": "dytt", "name": "电影天堂", "api": "https://caiji.dyttzyapi.com/api.php/provide/vod/at/json", "enabled": True},
    {"id": "s360", "name": "360资源", "api": "https://360zy.com/api.php/provide/vod/at/json", "enabled": False},
    # 直播频道（仅用户自定义订阅，无内置频道）：与影视库隔离，
    # 只进独立库，不进分类/榜单/搜索；无可用订阅时库卡片不显示。
    {"id": "zhibo", "name": "直播频道", "api": "zhibo://custom",
     "kind": "zhibo", "enabled": True, "standalone": True, "builtin": True},
]
# >>> PRIVATE:DDUO
# 非标准源：多多影视，自研 JSON+WASM 解码，不是苹果CMS。默认关闭，在管理页勾选
# 启用；播放地址由内嵌官方 WASM 实时解码。公开构建剥离此块，源不会出现。
if features.DDUO:
    DEFAULT_SOURCES.append(
        {"id": "dduo", "name": "多多影视", "api": "https://dduotv01.top",
         "enabled": False, "xsrc": True, "builtin": True})
# <<< PRIVATE:DDUO

# >>> PRIVATE:DRPY
# drpyS JS 爬虫（Node sidecar 跑 TVBox type=3 的 drpy2 .js 站点）。
# api 形如 drpy://<本地规则脚本名>，非苹果CMS；公开构建整块剥离。
import os as _os
_DRPY_DIR = _os.path.join(_os.path.dirname(_os.path.abspath(__file__)),
                          "assets", "drpy")
if features.DRPY:
    for _did, _dname, _dscript, _den in (
        ("drpy-txbei", "童学儿童", "txbei.js", True),
        ("drpy-huya", "虎牙直播", "huya.js", False),
        ("drpy-douyu", "斗鱼直播", "douyu.js", False),
    ):
        if _os.path.exists(_os.path.join(_DRPY_DIR, _dscript)):
            DEFAULT_SOURCES.append(
                {"id": _did, "name": _dname, "api": "drpy://" + _dscript,
                 "enabled": _den, "xsrc": True, "drpy": True, "builtin": True})
    # 订阅导入的远程 drpyS 源（规则脚本已落盘 assets/drpy/sub/）
    try:
        import drpy as _drpym
        for _d in _drpym.remote_sources():
            if not any(s["id"] == _d["id"] for s in DEFAULT_SOURCES):
                DEFAULT_SOURCES.append(_d)
    except Exception:
        pass
    # idj1 插件源（kind="idj"）：由 config.sources 合并进入此列表。
    # 不在这里直接读取 registry，避免与资源站列表产生双轨状态。
# <<< PRIVATE:DRPY
# 源质量默认权重（越高越优先；未列出取 0）。基于国内直连可达性、直链率与片源质量
# 的经验初值，用户可在管理页「片源质量」整体覆盖（存 config.source_priority）。
# 标准 CMS 站按口碑分档；新增自定义源默认 0。
# 注意：这两个函数是通用逻辑（聚合搜索与状态接口都直接调 providers.source_priority），
# 不能放进下面的私有标记块——公开构建剥离该块后它们必须还在。私有源的档位由块内
# 的 _private_source_priority 钩子补上；公开构建里钩子为 None，只走通用表。
DEFAULT_PRIORITY: dict[str, int] = {
    "baofeng": 40, "ffzy": 45, "guangsu": 40, "jisu": 38, "xinlang": 36,
    "lzi": 30, "youku": 28, "dytt": 30, "wujin": 20, "ruyi": 20, "s360": 20,
    "xiaoya": 55,
}

_private_source_priority = None


def default_source_priority(source: dict) -> int:
    if _private_source_priority is not None:
        v = _private_source_priority(source)
        if v is not None:
            return v
    return DEFAULT_PRIORITY.get(source.get("id", ""), 0)


def source_priority(source: dict, overrides: dict | None = None) -> int:
    """源的有效质量权重：用户覆盖优先，否则内省默认。"""
    sid = source.get("id", "")
    if overrides and sid in overrides:
        try:
            return int(overrides[sid])
        except (TypeError, ValueError):
            pass
    return default_source_priority(source)



# >>> PRIVATE:PAN
# PanSou 网盘搜索源：搜索结果作为真实的一集注入线路（上游同款行为 ——
# 上游 pansou.py 把每条分享链接映射为该标题下的一集，播放时转存出直链）。
def _bootstrap_pansou_source() -> None:
    try:
        import pansou_search as _pss
        d = _pss.source_def()
        if not any(s.get("id") == d["id"] for s in DEFAULT_SOURCES):
            DEFAULT_SOURCES.append(d)
    except Exception:
        _log.debug("_bootstrap_pansou_source failed", exc_info=True)


_bootstrap_pansou_source()
# <<< PRIVATE:PAN

HTTP_TIMEOUT = 12.0
_DIRECT_RE = re.compile(r"^https?://", re.I)
_MEDIA_RE = re.compile(
    r"(?:\.(?:m3u8|mp4|flv|mkv|ts|mpd|mov|webm|m4v)(?:[?#]|$)"
    r"|/m3u8(?:[/?#]|$)|[?&](?:format|type)=m3u8(?:[&#]|$))", re.I)
# 播放页形态：苹果 CMS /vodplay/<id>-<线>-<集>.html、/share|play|player/<id>
# 等非直链页，播放时走 resolve_share/sniff 解析真实媒体（issue#27）。
_PLAY_PAGE_RE = re.compile(
    r"/(?:vodplay|share|play|player|videoplay)/[^?#\s]+", re.I)
_NON_MEDIA_EXT_RE = re.compile(
    r"\.(?:jpe?g|png|gif|webp|svg|ico|css|js|json|xml|txt|woff2?|ttf)"
    r"(?:[?#]|$)", re.I)


def ep_url_shape(url: str) -> tuple[bool, bool]:
    """URL 形态 -> (direct, resolvable)。存量 brief 的 direct/resolve
    标记是旧判定写的（vodplay 页/.mpd 等全 False），读侧用本函数
    按现行口径复判，避免集数显示与可播口径不一致（issue#27）。"""
    u = str(url or "").strip()
    if not _DIRECT_RE.match(u):
        return False, False
    if _MEDIA_RE.search(u):
        return True, False
    if _NON_MEDIA_EXT_RE.search(u):
        return False, False
    if _PLAY_PAGE_RE.search(u) or re.search(r"\.(?:html?|php)(?:[?#]|$)", u, re.I):
        return False, True
    # 无扩展名的深路径多为播放页/跳转页，标 resolve 候选由 sniff
    # 判定；根路径（站点首页）不是集，不标。
    path = u.split("://", 1)[-1].split("/", 1)
    if len(path) > 1 and path[1].strip("/"):
        return False, True
    return False, False


def ep_is_playable(ep) -> bool:
    """单集可播统一口径（dict/Episode 通用）：标记或 URL 形态任一
    命中；存量 pyspider 标记集不可播。集数/选集/集索引共用。"""
    if isinstance(ep, dict):
        if ep.get("pyspider"):
            return False
        if (ep.get("direct") or ep.get("resolve") or ep.get("t4")
                or ep.get("drpy") or ep.get("catvod") or ep.get("dblib")
                or ep.get("idj") or ep.get("zhibo")):
            return True
        # 无 url 的占位集（详情未加载）计入集数判 TV，集索引
        # 仍不收（store._playable_eps 按形态/标记），懒加载补齐。
        if str(ep.get("url") or "").startswith("poolpy://"):
            return True  # 源池 py 集：播放时沙盒解析
        if not str(ep.get("url") or "").strip():
            return True
        return any(ep_url_shape(ep.get("url") or ""))
    if getattr(ep, "pyspider", False):
        return False
    if (getattr(ep, "direct", False) or getattr(ep, "resolve", False)
            or getattr(ep, "t4", False) or getattr(ep, "drpy", False)
            or getattr(ep, "catvod", False)
            or getattr(ep, "idj", False)):
        return True
    if str(getattr(ep, "url", "") or "").startswith("poolpy://"):
        return True
    if not str(getattr(ep, "url", "") or "").strip():
        return True
    return any(ep_url_shape(getattr(ep, "url", "") or ""))
# 可由自有账号转存原画播放的网盘分享链接（夸克 / UC）。
_PAN_SHARE_RE = re.compile(
    r"https?://(?:pan\.quark\.cn/s/|(?:pan|drive)\.uc\.cn/s/)[A-Za-z0-9]+", re.I)


@dataclass
class Episode:
    title: str
    url: str
    direct: bool          # True=可直接播放的媒体地址
    resolve: bool = False  # True=播放页，需 resolve_share 解析
    headers: dict = field(default_factory=dict)
    # True=该地址是一次 302 跳转，Location 才是真实媒体（如苹果CMS ac=videodiag）
    redirect: bool = False
    # 非标准源标记：url 为加密 token，播放前需在专属适配层解码；
    # play_from 是该集所属线路标识，解码必须一并上送（公开构建下恒为 False）
    xsrc: bool = False
    play_from: str = ""
    t4: bool = False
    episode_key: str = ""
    # >>> PRIVATE:CATVOD
    # 小雅网盘：url 为网盘文件路径，播放前由 catvod 解析成签名直链（公开构建恒 False）
    catvod: bool = False
    # <<< PRIVATE:CATVOD
    # >>> PRIVATE:DRPY
    # drpyS JS 爬虫：播放前由 Node sidecar 的 playerContent 解析（公开构建恒 False）
    drpy: bool = False
    # <<< PRIVATE:DRPY
    # idj1 插件：播放前由 Node sidecar 的 idj 宿主解析真实流
    idj: bool = False
    # idj1 剧集 id：上游 play() 契约里 id=剧集 id、episodeId=分集 id
    #（iDuanJu iOS PluginProviders.swift:690、Android PluginVideo.kt:308
    # 均传 id=seriesId）。旧实现把分集 id 同时当 id 传，部分插件
    #（如只读 id 的帝果）会拿错剧集而解不出流；此处由 _idj_map_* 填入。
    series_id: str = ""
    # zhibo 直播：url 为直出流（m3u8/flv/mp4），走现有 HLS/直链代理；
    # 标记用于不记续播进度与播放模式判定。
    zhibo: bool = False
    # dblib 本地 .db 独立库：url 为库内 m3u8/mp4 直链，默认走现有
    # preset/HLS 代理与去广告链路；库勾「直连播放」时集上烘焙 /
    # 播放层动态打 client_direct 直给客户端。标记供播放模式判定。
    dblib: bool = False
    # 客户端直连：播放地址直接下发原地址（302/play_link），不经代理
    # 转发/重写（.db 库勾「直连播放」时置位，去广告/慢线随之失效）。
    client_direct: bool = False


@dataclass
class OnlineTitle:
    provider: str
    vod_id: str
    title: str
    type_name: str
    year: str
    area: str
    updated: str
    remarks: str
    score: str
    poster: str
    overview: str
    actor: str
    director: str
    sources: dict          # {播放线路名: [Episode,...]}
    # 标题级时长（秒）：电影=全片时长，剧集=单集时长。苹果 CMS V10 标准
    # 字段 vod_duration（模板标签 {$obj.vod_duration}=时长），很多源站
    # 留空或只在详情里给；缺失为 0，播放时再由 HLS playlist 探测补。
    duration: int = 0
    locator: dict = field(default_factory=dict)
    # 苹果 CMS 分类 id（vod 的 type_id；_map_vod 保留，聚合搜索用它反查
    # 该源的分类路由，见 catalog.cat_for_source_type）。非 CMS 源为空。
    type_id: str = ""
    # 海报候选链（主图在 poster，候选含主图+同名他源图/台标兜底）：
    # 主图抓取失败时海报代理依次试下一候选，不整墙占位。
    poster_candidates: list = field(default_factory=list)

    @property
    def online_id(self) -> str:
        return f"{self.provider}:{self.vod_id}"


def parse_duration(value) -> int:
    """CMS 时长字段 → 秒（int），解析不出 / 不合法返回 0。

    接受的形态（均来自真实 CMS 记录的写法，不猜新字段名）：
      - 2700 / 2700.0 / "2700"：秒；
      - "45分钟" / "45分"：分钟；
      - "01:30:00" / "45:30"：时:分:秒 / 分:秒。
    上限 12 小时：超过的视为脏数据（如把毫秒/时间戳误填进来），回 0。
    """
    if value is None:
        return 0
    if isinstance(value, bool):
        return 0
    if isinstance(value, (int, float)):
        secs = int(value)
        return secs if 0 < secs <= 43200 else 0
    s = str(value).strip()
    if not s:
        return 0
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*(?:分钟|分|min)", s, re.I)
    if m:
        secs = int(float(m.group(1)) * 60)
        return secs if 0 < secs <= 43200 else 0
    if ":" in s:
        parts = s.split(":")
        try:
            nums = [float(p) for p in parts]
        except ValueError:
            return 0
        if len(nums) == 2:
            secs = int(nums[0] * 60 + nums[1])
        elif len(nums) == 3:
            secs = int(nums[0] * 3600 + nums[1] * 60 + nums[2])
        else:
            return 0
        return secs if 0 < secs <= 43200 else 0
    try:
        secs = int(float(s))
    except ValueError:
        return 0
    return secs if 0 < secs <= 43200 else 0


def _parse_play(vod_play_from: str, vod_play_note: str, vod_play_url: str,
                referer: str) -> dict:
    """把苹果 CMS 的 from/note/url 解析成 {线路: [Episode]}。"""
    froms = (vod_play_from or "").split("$$$")
    notes = (vod_play_note or "").split("$$$")
    groups = (vod_play_url or "").split("$$$")
    out: dict[str, list[Episode]] = {}
    for i, raw_group in enumerate(groups):
        line = (froms[i].strip() if i < len(froms) and froms[i].strip()
                else f"线路{i+1}")
        eps = []
        for item in raw_group.split("#"):
            item = item.strip()
            if not item or "$" not in item:
                continue
            name, url = item.split("$", 1)
            url = url.strip()
            if url.startswith("//"):
                url = "https:" + url  # 协议相对地址补 https，否则整集被丢
            if not _DIRECT_RE.match(url):
                continue
            ep_name = name.strip() or f"第{len(eps)+1}集"
            # 选集层去广告：跳过“关注公众号/加微信/加群/下载APP”等引流假选集
            try:
                import adfilter as _adf
                if _adf.is_ad_episode(ep_name):
                    continue
            except Exception:
                _log.debug("_parse_play failed", exc_info=True)
                pass
            direct, resolvable = ep_url_shape(url)
            # ac=videodiag 等：请求该地址会 302 到真实 m3u8/mp4
            redirect_ep = bool(re.search(r"[?&]ac=videodiag\b", url, re.I))
            eps.append(Episode(
                title=ep_name,
                url=url,
                direct=direct or redirect_ep,  # 视为可播，播放时跟随 302
                resolve=resolvable,
                redirect=redirect_ep,
                headers={"Referer": referer, "User-Agent": "Mozilla/5.0"},
            ))
        if eps:
            # 同名线路（多组 vod_play_from 同名）改名保留，不得互相覆盖
            # 丢掉前一组全集（issue#25 P1）。
            key, n = line, 2
            while key in out:
                key = f"{line}{n}"
                n += 1
            out[key] = eps
    return out


def _xml_text(elem) -> str:
    """取 XML 元素文本（自动解 CDATA），无则空串。"""
    if elem is None:
        return ""
    return (elem.text or "").strip()


def parse_cms_xml(text: str) -> dict | None:
    """把苹果 CMS 的 at/xml 响应（RSS）转成与 at/json 等价的 dict：
    {code:1, list:[ {vod_id, vod_name, vod_play_from, vod_play_url, ...} ]}。

    XML 用 <video> 元素、子标签名（id/name/pic/year/...、<dl><dd flag>），
    JSON 用 vod_ 前缀字段；这里统一映射，后续 _map_vod 无需区分格式。
    来源：上游 providers.py parse_cms_xml（166-229 行），fork 原样补齐。
    """
    if not text or not text.lstrip().startswith("<"):
        return None
    try:
        import xml.etree.ElementTree as ET
        root = ET.fromstring(text)
    except Exception:
        _log.debug("parse_cms_xml failed", exc_info=True)
        return None
    # 根可能是 <rss>，列表在其下 <list>；也兼容直接 <list>
    list_node = root.find(".//list")
    if list_node is None:
        list_node = root if root.tag.lower() == "list" else None
    if list_node is None:
        return {"code": 1, "list": []}

    def child(video, name):
        el = video.find(name)
        return _xml_text(el) if el is not None else ""

    out = []
    for video in list_node.findall("video"):
        # 播放源：<dl><dd flag="m3u8"><![CDATA[ 第1集$url#第2集$url ]]></dd>
        froms, groups = [], []
        for dd in video.findall(".//dl/dd"):
            flag = (dd.get("flag") or "").strip() or f"line{len(froms)+1}"
            play = _xml_text(dd)
            if not play:
                continue
            froms.append(flag)
            groups.append(play)
        vod = {
            "vod_id": child(video, "id"),
            "vod_name": child(video, "name"),
            "type_name": child(video, "type"),
            "vod_year": child(video, "year"),
            "vod_area": child(video, "lang") or child(video, "area"),
            "vod_time": child(video, "last"),
            "vod_remarks": child(video, "note"),
            "vod_score": child(video, "score"),
            "vod_duration": child(video, "duration"),
            "vod_pic": child(video, "pic"),
            "vod_content": child(video, "des") or child(video, "content")
                           or child(video, "blurb"),
            "vod_actor": child(video, "actor"),
            "vod_director": child(video, "director"),
            "vod_play_from": "$$$".join(froms),
            "vod_play_note": "",
            "vod_play_url": "$$$".join(groups),
        }
        out.append(vod)
    return {"code": 1, "list": out}


def _is_xml_api(api: str) -> bool:
    return "/at/xml" in (api or "").lower()


def _map_vod(v: dict, source: dict) -> OnlineTitle | None:
    sources = _parse_play(v.get("vod_play_from", ""), v.get("vod_play_note", ""),
                          v.get("vod_play_url", ""), _site_root(source["api"]))
    return OnlineTitle(
        provider=source["id"],
        vod_id=str(v.get("vod_id")),
        title=v.get("vod_name", "").strip(),
        type_name=v.get("type_name", ""),
        type_id=str(v.get("type_id") or ""),
        year=str(v.get("vod_year", "") or ""),
        area=v.get("vod_area", "") or "",
        updated=str(v.get("vod_time", "") or v.get("vod_time_add", "") or ""),
        remarks=v.get("vod_remarks", "") or "",
        score=str(v.get("vod_score", "") or ""),
        poster=v.get("vod_pic", "") or "",
        overview=(v.get("vod_content") or v.get("vod_blurb") or "").strip(),
        actor=v.get("vod_actor", "") or "",
        director=v.get("vod_director", "") or "",
        duration=parse_duration(
            v.get("vod_duration") or v.get("vod_length")
            or v.get("duration") or ""),
        sources=sources,
    )


def _site_root(api: str) -> str:
    p = urllib.parse.urlparse(api)
    return f"{p.scheme}://{p.netloc}/"


# 单源搜索最多解析的标题数（与聚合层 max_per_keyword 默认 12 对齐）：
# 超出的 vod 不再逐条解析播放地址，见 search_source。
_SEARCH_SOURCE_TITLE_LIMIT = 12


async def search_source(client: httpx.AsyncClient, source: dict,
                        keyword: str) -> list[OnlineTitle]:
    if features.hongguo_source_blocked(source):
        return []  # 红果已移除：直调也不打 18821 resolver
    if features.pyspider_source_blocked(source):
        return []  # Python Spider 已移除：存量源直调也直接跳过
    # P2 源健康自动降级：连续失败 5 次的源在 3 分钟冷却窗内直接跳过，
    # 不再每次都等超时拖慢整体搜索；冷却过后自动放行一次试探。
    # 开关 source_health_enabled 关闭时不跳过、也不记录（降级不记录/不冷却）。
    _health_on = _source_health_enabled()
    if _health_on and _health is not None and not _health.usable(source.get("id", "")):
        _emit = _log.info if _sampled_log("source_skip") else _log.debug
        _emit("source skipped (dead cooldown): id=%s", source.get("id"))
        return []
    _t0 = time.monotonic()
    if source.get("kind") == "t4":
        import t4 as _t4mod
        try:
            out = await _t4mod.search(client, source, keyword)
        except _t4mod.T4Error as exc:
            _log.warning("T4 search failed: id=%s error=%s elapsed=%.2fs",
                         source.get("id"), exc, time.monotonic() - _t0)
            if _health_on and _health is not None:
                _health.record(source.get("id", ""), False, time.monotonic() - _t0)
            return []
        if _health_on and _health is not None:
            _health.record(source.get("id", ""), True, time.monotonic() - _t0)
        return out
    if source.get("kind") == "idj":
        return await idj_search_source(client, source, keyword,
                                       timeout=timeout)
    params = {"ac": "detail", "wd": keyword}
    try:
        r = await client.get(source["api"], params=params,
                             headers={"User-Agent": "Mozilla/5.0"},
                             timeout=HTTP_TIMEOUT)
        if r.status_code != 200:
            _log.warning("source search failed: id=%s status=%s elapsed=%.2fs",
                         source.get("id"), r.status_code, time.monotonic() - _t0)
            if _health_on and _health is not None:
                _health.record(source.get("id", ""), False, time.monotonic() - _t0)
            return []
        # 苹果 CMS at/xml：RSS XML 响应，先转成与 at/json 等价的 dict
        j = parse_cms_xml(r.text) if _is_xml_api(source["api"]) else r.json()
    except Exception as e:
        _log.warning("source search failed: id=%s error=%s elapsed=%.2fs",
                     source.get("id"), type(e).__name__, time.monotonic() - _t0)
        if _health_on and _health is not None:
            _health.record(source.get("id", ""), False, time.monotonic() - _t0)
        return []
    if not isinstance(j, dict) or j.get("code") not in (1, "1"):
        # HTTP 200 但 WAF/错误 JSON 不算健康成功（旧实现先记 True
        # 清零连续失败，死源永不熔断）。
        if _health_on and _health is not None:
            _health.record(source.get("id", ""), False,
                           time.monotonic() - _t0)
        return []
    if _health_on and _health is not None:
        _health.record(source.get("id", ""), True, time.monotonic() - _t0)
    out = []
    dropped = 0
    first_err = ""
    for v in j.get("list", []) or []:
        # 只解析需要的条数：聚合层最多保留 max_per_keyword（默认 12）
        # 个 brief，单源超过 12 条的 vod 再逐条 _parse_play（每集正则+
        # 广告判定）纯属浪费；空标题条目不解析播放地址直接跳过
        # （旧实现先全解析再丢弃）。集数本身不截断，选集口径不变。
        if len(out) >= _SEARCH_SOURCE_TITLE_LIMIT:
            break
        if not isinstance(v, dict) or not str(v.get("vod_name") or "").strip():
            continue
        try:
            t = _map_vod(v, source)
        except Exception as exc:
            # 单条 vod 映射失败只丢该条（上游 JSON 字段不可信），按调用汇总记一条日志。
            _log.debug("search_source failed: source=%s", source, exc_info=True)
            dropped += 1
            if not first_err:
                first_err = type(exc).__name__
            continue
        if t and t.title:
            out.append(t)
    if dropped:
        _log.warning("source search dropped unmappable vods: id=%s dropped=%d error=%s",
                     source.get("id"), dropped, first_err)
    return out


# 非直链页面里内嵌媒体地址的解析规则
_EMBED_URL_RES = [
    re.compile(r"""(?:const|let|var)\s+url\s*=\s*["']([^"']+)["']""", re.I),
    re.compile(r"""["']url["']\s*:\s*["']([^"']+)["']""", re.I),
    re.compile(r"""(https?://[^"'\s<>]+?\.m3u8[^"'\s<>]*)""", re.I),
]
_resolve_cache: dict[str, tuple[float, str]] = {}
_RESOLVE_TTL = 30 * 60


async def resolve_redirect(client: httpx.AsyncClient, jump_url: str,
                           referer: str = "") -> str | None:
    """跟随一次 302 跳转（ac=videodiag 等），返回 Location 指向的真实媒体地址。

    部分私有源该接口极慢且间歇抖动（同一地址有时 1s、有时 16~19s 超时），
    只试一次会在播放中途偶发解析失败导致整个 m3u8 502。这里放宽超时并做
    退避重试，成功后缓存较长时间，保证一次会话内地址稳定。
    """
    import asyncio as _aio
    import time as _t
    jump_url = jump_url.strip()
    hit = _resolve_cache.get(jump_url)
    if hit and _t.time() - hit[0] < _RESOLVE_TTL:
        return hit[1]
    headers = {"User-Agent": "Mozilla/5.0"}
    if referer:
        headers["Referer"] = referer
    found = None
    for attempt, tmo in enumerate((20.0, 16.0, 12.0)):
        try:
            r = await client.get(jump_url, headers=headers, timeout=tmo,
                                 follow_redirects=False)
            loc = r.headers.get("location") or ""
            if loc and _MEDIA_RE.search(loc):
                found = urllib.parse.urljoin(jump_url, loc)
                break
        except httpx.HTTPError as exc:
            _log.debug("resolve_redirect attempt failed: attempt=%d error=%s",
                       attempt, type(exc).__name__)
            found = None
        if attempt < 2:
            await _aio.sleep(0.3 * (2 ** attempt))
    if found:
        _resolve_cache[jump_url] = (_t.time(), found)
        if len(_resolve_cache) > 2000:
            for k in list(_resolve_cache)[:1000]:
                _resolve_cache.pop(k, None)
    return found


async def resolve_share(client: httpx.AsyncClient, page_url: str,
                        referer: str = "") -> str | None:
    """把 /share/<id> 等播放页解析成真实媒体地址（按需、带缓存）。"""
    import time as _t
    page_url = page_url.strip()
    hit = _resolve_cache.get(page_url)
    if hit and _t.time() - hit[0] < _RESOLVE_TTL:
        return hit[1]
    headers = {"User-Agent": "Mozilla/5.0"}
    if referer:
        headers["Referer"] = referer
    # 优先用强化嗅探引擎（player_aaaa / iframe 递归 / 转义解码 / base64），
    # 它是纯 HTTP 解析，可替代部分原本要靠爬虫或 WebView 的网页源。
    try:
        import sniff as _sniff
        found = await _sniff.sniff(client, page_url, referer)
        if found:
            return found
    except Exception as exc:
        _log.debug("resolve_share sniff failed: error=%s", type(exc).__name__)
    try:
        r = await client.get(page_url, headers=headers, timeout=10,
                             follow_redirects=True)
        if r.status_code != 200:
            return None
        html = r.text
    except httpx.HTTPError as exc:
        _log.debug("resolve_share fetch failed: error=%s", type(exc).__name__)
        return None
    found = None
    for rx in _EMBED_URL_RES:
        m = rx.search(html)
        if m:
            cand = m.group(1)
            # 必须像媒体地址（.m3u8/.mp4 或相对媒体路径）
            if _MEDIA_RE.search(cand) or re.search(r"/\d{6,}/[^\"']+\.(m3u8|mp4)", cand):
                found = urllib.parse.urljoin(str(r.url), cand)
                break
    if found:
        _resolve_cache[page_url] = (_t.time(), found)
        if len(_resolve_cache) > 2000:
            for k in list(_resolve_cache)[:1000]:
                _resolve_cache.pop(k, None)
    return found


def _is_site_side_error(exc: BaseException) -> bool:
    """站点自身问题（不是本机网络抖动）→ 可作失效证据。

    典型：SSL 证书链不全（站点漏装中间证书）、证书过期/域名不匹配、
    TLS 握手协议错误、HTTP 解析错。这些错误换任何网络/设备都一样，
    不会因为手机换 WiFi 而恢复，因此可以下「失效」结论。

    注意：httpx 会把 TLS 失败包装成 ConnectError，异常类型不够用，
    必须同时看错误文本（实测 agedm 证书链缺失就落在 ConnectError 里）。
    """
    import ssl as _ssl
    if isinstance(exc, (_ssl.SSLError, _ssl.CertificateError)):
        return True
    txt = str(exc).lower()
    if any(m in txt for m in (
        "certificate verify failed", "unable to get local issuer",
        "certificate is not valid", "hostname mismatch",
        "wrong version number", "ssl:", "certificate has expired",
    )):
        return True
    return type(exc).__name__ in {"RemoteProtocolError", "UnsupportedProtocol"}


async def probe_source(api: str, keyword: str = "庆余年",
                       timeout: float = 8.0, source: dict | None = None) -> dict:
    """探测一个苹果CMS资源站是否可用。
    返回 {ok,status,elapsed_ms,count,sample,error}。"""
    api = (api or "").strip()
    if source and source.get("kind") == "idj":
        t0 = time.monotonic()
        try:
            rows = await asyncio.wait_for(
                asyncio.shield(idj_search_source(None, source, "a")),
                timeout=timeout)
            return {"ok": True, "status": 200,
                    "elapsed_ms": int((time.monotonic() - t0) * 1000),
                    "count": len(rows),
                    "sample": rows[0].title[:20] if rows else "",
                    "error": ""}
        except Exception as exc:
            return {"ok": False, "status": 0,
                    "elapsed_ms": int((time.monotonic() - t0) * 1000),
                    "count": 0, "sample": "", "error": str(exc)[:120]}
    if source and source.get("kind") == "t4":
        import t4 as _t4mod
        async with httpx.AsyncClient(trust_env=False) as client:
            return await _t4mod.probe(client, source, timeout)
    t0 = time.monotonic()
    if not api.startswith(("http://", "https://")):
        return {"ok": False, "status": 0, "elapsed_ms": 0, "count": 0,
                "sample": "", "error": "地址需以 http(s):// 开头"}
    try:
        async with netutil.async_client(timeout=timeout) as client:
            r = await client.get(
                api, params={"ac": "detail", "wd": keyword},
                headers={"User-Agent": "Mozilla/5.0"}, timeout=timeout)
            ms = int((time.monotonic() - t0) * 1000)
            if r.status_code != 200:
                # 站点已明确应答（403/404/410/5xx）= 接口本身坏了，是强失效证据。
                # 标记 site_error 供上层与「网络层抖动」区分，否则 403 会被
                # 当成网络不可达而永远不下结论（实测 heimuer 403 一直停在 alive=None）。
                return {"ok": False, "status": r.status_code,
                        "elapsed_ms": ms, "count": 0, "sample": "",
                        "site_error": True,
                        "error": f"HTTP {r.status_code}"}
            # 同时支持 at/json 与 at/xml（XML 先转等价 dict）
            j = parse_cms_xml(r.text) if _is_xml_api(api) else r.json()
    except Exception as exc:
        _log.debug("probe_source failed: source=%s", source, exc_info=True)
        return {"ok": False, "status": 0,
                "elapsed_ms": int((time.monotonic() - t0) * 1000),
                "count": 0, "sample": "", "error": type(exc).__name__,
                # ssl 证书链不全（站点缺中间证书，真实飞牛同样会失败）属于站点侧问题，
                # 不是本机网络抖动 → 记强失效证据，否则永远停在「不下结论」。
                "site_error": _is_site_side_error(exc)}
    if not isinstance(j, dict) or j.get("code") not in (1, "1"):
        return {"ok": False, "status": 200, "elapsed_ms": ms, "count": 0,
                "sample": "", "error": "非苹果CMS JSON（code≠1）"}
    lst = j.get("list", []) or []
    sample = ""
    direct = 0
    for v in lst:
        name = v.get("vod_name", "")
        play = v.get("vod_play_url", "") or ""
        if not sample and name:
            sample = name
        if _MEDIA_RE.search(play):
            direct += 1
    if not lst:
        # 接口合法但该词无结果，再试分类列表确认源活着
        try:
            async with netutil.async_client(timeout=timeout) as client:
                r2 = await client.get(
                    api, params={"ac": "list", "pg": 1},
                    headers={"User-Agent": "Mozilla/5.0"}, timeout=timeout)
                j2 = parse_cms_xml(r2.text) if _is_xml_api(api) else r2.json()
            if isinstance(j2, dict) and j2.get("code") in (1, "1"):
                return {"ok": True, "status": 200, "elapsed_ms": ms,
                        "count": 0, "sample": "",
                        "error": "接口正常（该词无结果）"}
        except Exception as exc:
            _log.debug("probe list fallback failed: error=%s", type(exc).__name__)
        return {"ok": False, "status": 200, "elapsed_ms": ms, "count": 0,
                "sample": "", "error": "无返回结果"}
    return {"ok": True, "status": 200, "elapsed_ms": ms,
            "count": len(lst), "direct": direct, "sample": sample, "error": ""}


# 资源站有效性检测专用的【常见热门】关键词。只选各大主流 CMS 基本都收录的长红
# 影视剧，避免用冷门片导致“源其实正常、只是没这部”的误判。任一关键词搜到即视为有效。
# 移植上游 v0.2.71（批量体检）。
PROBE_HOT_KEYWORDS = ("庆余年", "狂飙", "流浪地球", "斗罗大陆", "琅琊榜")

# >>> PRIVATE:RISK 风险源判定（2026-11-13）
# 爬虫源导入时会带 risk 字段；CMS/TVBox 源没有，这里按关键词兜底判定。
# 命中即视为「风险/重资源源」：探活通过也自动禁用，避免拖慢聚合或
# 在缺登录态时反复报错。
_RISKY_NAME_KW = (
    "伦理", "色", "福利", "午夜", "性感", "两性", "偷拍", "自拍",
    "蜜桃", "麻豆", "天美", "果冻", "swag", "91", "黑料", "吃瓜",
    "破解", "福利姬", "里番",
)
_RISKY_URL_KW = ("/adult", "adult/", "sexy", "porn", "18av")


def source_is_risky(source: dict) -> bool:
    """判断一个源是否「风险源」（纯函数，不触网）。"""
    if not isinstance(source, dict):
        return False
    if str(source.get("kind") or "") == "dblib":
        return False  # 本地 .db 是用户自己的文件，成人标记由用户勾选，不按风险源自动禁用
    if source.get("risk"):
        return True
    name = str(source.get("name") or "").lower()
    if any(k.lower() in name for k in _RISKY_NAME_KW):
        return True
    url = str(source.get("api") or source.get("url") or "").lower()
    return any(k in url for k in _RISKY_URL_KW)
# <<< PRIVATE:RISK


async def probe_source_alive(source: dict, timeout: float = 8.0,
                             keywords=PROBE_HOT_KEYWORDS) -> dict:
    """用多个常见热门关键词检测资源站是否有效。

    依次尝试关键词，任一返回非空结果即判定有效（ok=True）并立即返回；全部关键词
    都搜不到才判定失效。这样不会因单个片名缺失而误伤正常源。返回与 probe_source
    兼容的结构，并额外带 tried（尝试过的词）与 hits（命中的词）。
    移植上游 v0.2.71（批量体检）。"""
    api = (source.get("api") or "").strip()
    t0 = time.monotonic()
    tried, hit = [], ""
    last = {"ok": False, "status": 0, "elapsed_ms": 0, "count": 0,
            "sample": "", "error": ""}
    net_err = 0          # 网络层失败（超时/连不上）次数
    hard_err = 0         # 明确站点侧失败（4xx/5xx、非 CMS 结构）
    for kw in keywords:
        tried.append(kw)
        r = await probe_source(api, keyword=kw, timeout=timeout, source=source)
        last = r
        if r.get("ok") and (r.get("count") or 0) > 0:
            hit = kw
            return {**r, "alive": True, "hit": hit, "tried": tried,
                    "elapsed_ms": int((time.monotonic() - t0) * 1000)}
        err = str(r.get("error") or "")
        if r.get("site_error"):
            # 站点明确应答异常（403/404/5xx、SSL 证书链坏、非 CMS 结构）→
            # 换任何网络都一样，是强失效证据，直接判死不再空耗其余关键词。
            hard_err += 1
            return {**r, "alive": False, "reachable": True, "hit": "",
                    "tried": tried, "reason": f"站点侧错误：{err or '接口异常'}",
                    "elapsed_ms": int((time.monotonic() - t0) * 1000)}
        if _is_net_error_text(err):
            net_err += 1
        else:
            hard_err += 1
    # 全部关键词都无结果：若接口仍能返回合法 CMS 结构，只说明没有这些热门片，
    # 不能据此把正常小众源熔断。用 alive=None 表示“可访问但无基准命中”。
    # 移植上游 beta.3（B11）。
    if last.get("ok"):
        return {**last, "alive": None, "reachable": True, "hit": "", "tried": tried,
                "reason": "接口正常但基准热门词无结果",
                "elapsed_ms": int((time.monotonic() - t0) * 1000)}
    if net_err and not hard_err:
        # 纯网络层失败（沙箱/内网 DNS 抖动、移动网络握手超时）不足以判死源：
        # 只有站点明确应答了错误（4xx/5xx、非 CMS 结构）才确定失效。
        # 否则整个探活会被一次 ConnectTimeout 团灭（实测真 CMS 源被误判失效）。
        return {**last, "alive": None, "reachable": False, "hit": "", "tried": tried,
                "reason": f"网络不可达（{net_err} 次），不下结论",
                "elapsed_ms": int((time.monotonic() - t0) * 1000)}
    return {**last, "alive": False, "hit": "", "tried": tried,
            "elapsed_ms": int((time.monotonic() - t0) * 1000)}


_NET_ERROR_MARKS = ("timeout", "timed out", "connect", "connecterror",
                    "connection", "unreachable", "dns", "getaddrinfo",
                    "name or service", "ssl", "handshake", "reset",
                    "read error", "remotedisconnected", "network")


def _is_net_error_text(err: str) -> bool:
    """错误文本是否是网络层失败（不代表站点失效）。"""
    t = (err or "").lower()
    return any(m in t for m in _NET_ERROR_MARKS)

def _is_net_layer_error(exc: BaseException) -> bool:
    """异常是否属于网络层失败。

    区分标准：**请求有没有到达站点**。超时/连接/握手/DNS 抖动属于「没拿到
    应答」，一秒前还正常的源可能只是临时断网，不能据此判死；反之站点返回了
    HTML 当 JSON、结构不符、4xx/5xx，说明接口本身坏了，是强失效证据。
    """
    try:
        import httpx as _hx
        if isinstance(exc, (_hx.TimeoutException, _hx.TransportError,
                            _hx.ConnectError, _hx.ReadError,
                            _hx.RemoteProtocolError, _hx.ProxyError)):
            return True
    except Exception:
        pass
    if isinstance(exc, (TimeoutError, ConnectionError, OSError)):
        # OSError 覆盖 getaddrinfo 失败、连接被拒、socket reset 等。
        return True
    return _is_net_error_text(type(exc).__name__) or _is_net_error_text(str(exc))


async def probe_any_source(source: dict, timeout: float = 8.0,
                           keywords=PROBE_HOT_KEYWORDS) -> dict:
    """按源类型探活任意源，返回与 probe_source_alive 兼容的结构。

    2026-11-13：原批量体检只覆盖纯 CMS 源，spider/drpy/t4/catvod/xsrc
    全被跳过，用户看到的“探活不全”即此。这里按类型分发：
      · CMS / T4       → probe_source_alive（多热门词）
      · spider / drpy  → 交给各自搜索实现（需 sidecar 运行时可跑）
      · catvod / xsrc  → 同上
    运行时不具备时返回 alive=None（reachable=False），
    由调用方决定不据此禁用，避免误伤。
    """
    src = dict(source or {})
    if features.hongguo_source_blocked(src):
        return {"ok": True, "alive": False, "reachable": False,
                "status": 0, "count": 0, "sample": "", "hit": "",
                "tried": [], "error": "", "reason": "红果模块已移除",
                "elapsed_ms": 0}
    if features.pyspider_source_blocked(src):
        return {"ok": True, "alive": False, "reachable": False,
                "status": 0, "count": 0, "sample": "", "hit": "",
                "tried": [], "error": "", "reason": "Python Spider 模块已移除",
                "elapsed_ms": 0}
    kind = _source_kind_of(src)

    if kind == "dblib":
        # 本地 .db 不走热门词探活（成人库/小众库搜不到热门词会被
        # 误判失效删除）：文件在且可播条目 >0 即活，文件丢了才失效。
        import dblib as _dblib
        t0 = time.monotonic()
        n = await asyncio.to_thread(_dblib.count, src)
        return {"ok": True, "alive": n > 0, "reachable": n > 0,
                "status": 200 if n > 0 else 0, "count": n, "sample": "",
                "hit": "", "tried": [], "error": "",
                "reason": f"本地 .db 可播 {n} 条" if n > 0
                else "本地 .db 文件缺失或无可播条目",
                "elapsed_ms": int((time.monotonic() - t0) * 1000)}
    if kind == "poolcat":
        import sourcepool as _pool
        n = await asyncio.to_thread(_pool.cat_lib_count, src)
        return {"ok": True, "alive": n > 0, "reachable": n > 0,
                "status": 200 if n > 0 else 0, "count": n, "sample": "",
                "hit": "", "tried": [], "error": "",
                "reason": f"源池分流库 {n} 条" if n > 0 else "源池分流库为空",
                "elapsed_ms": 0}
    if kind in ("", "cms", "t4"):
        return await probe_source_alive(src, timeout=timeout, keywords=keywords)

    # 非 CMS 源：走各自搜索探活，需要运行时（sidecar）在。
    # 判据分三层：命中=活着；运行时缺失=不下结论；超时/连不上=判定失效。
    t0 = time.monotonic()
    hard_fail = 0
    site_bad = 0
    last_err = ""
    for kw in keywords:
        try:
            async with netutil.async_client() as client:
                titles = await _dispatch_search(client, src, kw)
        except Exception as exc:  # noqa: BLE001
            _log.debug("probe_any_source %s failed: id=%s", kind,
                       src.get("id"), exc_info=True)
            last_err = type(exc).__name__
            # 运行时缺失（Node/容器没起来）绝不能据此判死源。
            if _is_runtime_missing(exc):
                return {"ok": False, "alive": None, "reachable": False,
                        "status": 0, "count": 0, "sample": "", "hit": "",
                        "tried": [kw], "error": last_err,
                        "reason": f"{kind} 运行时不可用，未参与判定",
                        "elapsed_ms": int((time.monotonic() - t0) * 1000)}
            # 站点侧超时/连接失败：网络层抖动，不能据此判死源，只计数。
            if _is_net_layer_error(exc):
                hard_fail += 1
                continue
            # 站点明确应答了但内容不可用（返回 HTML/乱码/结构不符）→ 强证据判死。
            site_bad += 1
            continue
        n = len(titles or [])
        if n > 0:
            return {"ok": True, "alive": True, "reachable": True, "status": 200,
                    "count": n, "sample": "", "hit": kw, "tried": [kw],
                    "error": "",
                    "elapsed_ms": int((time.monotonic() - t0) * 1000)}
    if hard_fail and hard_fail >= len(list(keywords)):
        # 每个热门词都超时/连不上。但纯网络层失败不足以判死源（沙箱/内网 DNS
        # 抖动、移动网络握手超时都会命中），只报“不下结论”，交给人工。
        return {"ok": True, "alive": None, "reachable": False, "status": 0,
                "count": 0, "sample": "", "hit": "",
                "tried": list(keywords), "error": last_err,
                "reason": f"{kind} 全部基准词无响应（网络层），不下结论",
                "elapsed_ms": int((time.monotonic() - t0) * 1000)}
    if site_bad:
        # 站点有应答但内容不可用（老接口下线、返回 HTML、结构不符）→ 判失效。
        return {"ok": True, "alive": False, "reachable": True, "status": 0,
                "count": 0, "sample": "", "hit": "",
                "tried": list(keywords), "error": last_err,
                "reason": f"{kind} 接口无有效数据（{last_err}），判失效",
                "elapsed_ms": int((time.monotonic() - t0) * 1000)}
    return {"ok": True, "alive": None, "reachable": True, "status": 200,
            "count": 0, "sample": "", "hit": "", "tried": list(keywords),
            "error": "", "reason": "接口正常但基准热门词无结果",
            "elapsed_ms": int((time.monotonic() - t0) * 1000)}


def _source_kind_of(src: dict) -> str:
    """归一化源类型。

    历史坑：T4 源用 kind="t4" 标记而非 t4 布尔字段，旧代码 `src.get("t4")`
    恒为空 → T4 源全部掉进 CMS 分支用空 api 探测，判死误删。
    """
    k = str(src.get("kind") or "").strip().lower()
    if k in ("t4", "catvod", "drpy", "spider", "dduo", "idj", "zhibo",
             "dblib", "poolcat"):
        return k
    if src.get("spider_src"):
        return "spider"
    if src.get("drpy"):
        return "drpy"
    if src.get("catvod"):
        return "catvod"
    if src.get("xsrc"):
        return "dduo"
    if src.get("kind") == "t4":
        return "t4"
    return "cms"


def _is_runtime_missing(exc: BaseException) -> bool:
    """异常是否属于「本地运行时缺失」而非「站点挂了」。

    侧车（Node/容器）没起来时抛的是 FileNotFoundError / ConnectionRefused
    到本机回环 / 显式的 RuntimeNotReady，此时不拿它判源失效。
    """
    name = type(exc).__name__.lower()
    msg = str(exc).lower()
    if "runtime" in name and "not" in name:
        return True
    if isinstance(exc, (FileNotFoundError,)):
        return True
    for key in ("connection refused", "connect call failed",
                "sidecar", "runner not", "no such file"):
        if key in msg:
            return True
    return False


# >>> PRIVATE:DDUO
# ---------------- 多多影视（非标准源，仅完整构建） ----------------

def _dduo_root(source: dict) -> str:
    import dduo
    return dduo.base_of(source)


def _dduo_map_vod(v: dict, source: dict, detail: dict | None = None) -> OnlineTitle | None:
    """把多多 vod 映射成 OnlineTitle。

    搜索结果本身不含播放线路，需额外拉一次详情；为控制搜索时延，
    detail=None 时构造一个 sources 为空的标题（详情按需补拉）。
    """
    import dduo
    detail = detail if detail is not None else v
    sources_map: dict[str, list[Episode]] = {}
    root = _dduo_root(source)
    if detail.get("vod_play_url"):
        for line in dduo.parse_lines(detail):
            eps = []
            for i, tok in enumerate(line.tokens):
                eps.append(Episode(
                    title=f"第{i + 1}集",
                    url=tok,                       # 加密 token，播放时解码
                    direct=True,                  # 视作可播（解码后是媒体地址）
                    headers={"Referer": root + "/", "User-Agent": "Mozilla/5.0"},
                    xsrc=True,
                    play_from=line.play_from,
                ))
            if eps:
                # 用「线路标识」做内部 key（稳定），展示名在 app 层映射
                sources_map[line.play_from] = eps
    # 已知仅限其自家 App、网页端解码必回 PLATFORM_NOT_ALLOWED 的线路排到最后
    sources_map = dict(sorted(
        sources_map.items(),
        key=lambda kv: kv[0].lower().startswith(("zijian", "app"))))
    area = detail.get("vod_area", "")
    if isinstance(area, list):
        area = "/".join(str(x) for x in area)
    return OnlineTitle(
        provider=source["id"],
        vod_id=str(detail.get("vod_id")),
        title=(detail.get("vod_name") or "").strip(),
        type_name=detail.get("type_name", "") or "",
        year=str(detail.get("vod_year", "") or ""),
        area=area or "",
        updated=str(detail.get("vod_time", "") or ""),
        remarks=detail.get("vod_remarks", "") or "",
        score=str(detail.get("vod_douban_score", "")
                  or detail.get("vod_score", "") or ""),
        poster=detail.get("vod_pic", "") or "",
        overview=(detail.get("vod_content") or detail.get("vod_blurb") or "").strip(),
        actor=detail.get("vod_actor", "") or "",
        director=detail.get("vod_director", "") or "",
        duration=parse_duration(detail.get("vod_duration") or ""),
        sources=sources_map,
    )


async def dduo_search_source(client: httpx.AsyncClient, source: dict,
                             keyword: str) -> list[OnlineTitle]:
    """多多搜索：先搜出列表，再逐个补详情（取到可播线路）。

    详情并发拉取，限制前 N 条控制时延；失败的条目降级为空线路（不可播则丢弃）。
    """
    import asyncio
    import dduo
    vods = await dduo.search(client, source, keyword)
    if not vods:
        return []

    async def one(v: dict) -> OnlineTitle | None:
        try:
            detail = await dduo.get_detail(
                client, source, str(v.get("vod_id"))) or v
            t = _dduo_map_vod(v, source, detail)
            if t and t.title and t.sources:
                return t
        except Exception:
            _log.debug("one failed", exc_info=True)
            return None
        return None

    results = await asyncio.gather(
        *[one(v) for v in vods[:12]], return_exceptions=True)
    return [t for t in results if isinstance(t, OnlineTitle)]


async def dduo_probe_source(source: dict, keyword: str = "庆余年",
                            timeout: float = 10.0) -> dict:
    """探测多多源：搜索接口可用即视为在线。"""
    import dduo
    t0 = time.monotonic()
    try:
        # 上游 v1.0.0 probe_source 做法：探测经 netutil.async_client
        #（按代理模式直连/走代理/自动切代理）；DDUO 是 fork 私有模块，
        # 上游无同名函数，这里搬的是上游通用探测的客户端构造方式。
        async with netutil.async_client(timeout=timeout) as client:
            vods = await dduo.search(client, source, keyword)
            ms = int((time.monotonic() - t0) * 1000)
            if vods:
                return {"ok": True, "status": 200, "elapsed_ms": ms,
                        "count": len(vods),
                        "sample": vods[0].get("vod_name", ""), "error": ""}
            return {"ok": True, "status": 200, "elapsed_ms": ms, "count": 0,
                    "sample": "", "error": "接口正常（该词无结果）"}
    except Exception as exc:
        _log.debug("dduo_probe_source failed: source=%s", source, exc_info=True)
        return {"ok": False, "status": 0,
                "elapsed_ms": int((time.monotonic() - t0) * 1000),
                "count": 0, "sample": "", "error": type(exc).__name__}


# <<< PRIVATE:DDUO



def _apply_play_groups(title: OnlineTitle, source: dict, v: dict,
                       marker: str) -> None:
    """vod_play_from/url 标准形 → 真实选集（drpy 详情用）。

    线名 $$$ 分隔、多线 $$$ 对齐集串、集 # 分隔、集名$地址。
    每集 play_from="<源id>:<真实线名>"，播放解析按冒号拆出 flag
    传 playerContent(flag, id)——此前恒传空 flag，多线路可能解析
    错线（山楂4K 小艺线失败疑似相关）。无 play_url 时占位集
    direct=True（token 视作可播，播放时解析），flag 为空。"""
    play_from = str(v.get("vod_play_from") or "")
    raw_url = v.get("vod_play_url")
    # 归一成 [(线名, [(集名, 地址)])]：兼容标准串形与脚本变体
    # （dict{线:集串}、list[{name,url}]、list[集dict]、集以换行分隔、
    # 集名|地址、地址裸 http 含 $ 签名）。
    def _eps_of(group) -> list:
        out = []
        if isinstance(group, (list, tuple)):
            parts = list(group)
        else:
            parts = re.split(r"[#\n]", str(group or ""))
        for part in parts:
            if isinstance(part, dict):
                ep_name = str(part.get("name") or part.get("title")
                              or part.get("ep_name") or "")
                ep_url = str(part.get("url") or part.get("id")
                             or part.get("token") or "")
            else:
                part = str(part or "").strip()
                if not part:
                    continue
                if part.startswith(("http://", "https://")):
                    ep_name, ep_url = "", part
                elif "$" in part:
                    ep_name, ep_url = part.split("$", 1)
                elif "|" in part and "://" in part:
                    ep_name, ep_url = part.split("|", 1)
                else:
                    ep_name, ep_url = "", part
            ep_url = ep_url.strip()
            if ep_url:
                out.append((ep_name.strip(), ep_url))
        return out

    groups: list = []
    if isinstance(raw_url, dict):
        groups = [(str(k), _eps_of(val)) for k, val in raw_url.items()]
    elif isinstance(raw_url, (list, tuple)):
        if raw_url and all(isinstance(x, dict) and
                           ("url" in x or "id" in x) and
                           "#" not in str(x.get("url") or "") and
                           not any(k in x for k in ("from", "line"))
                           for x in raw_url):
            groups = [(play_from.split("$$$")[0].strip(),
                       _eps_of(list(raw_url)))]
        else:
            for item in raw_url:
                if isinstance(item, dict):
                    groups.append((str(item.get("name")
                                       or item.get("from")
                                       or item.get("line") or ""),
                                   _eps_of(item.get("url")
                                           or item.get("list") or "")))
                else:
                    groups.append(("", _eps_of(item)))
    elif raw_url:
        play_url = str(raw_url)
        names = [n.strip() for n in play_from.split("$$$")]
        parts = play_url.split("$$$")
        if len(parts) == 1 and "$$" in play_url and \
                "$$" in play_from and "$$$" not in play_from:
            names = [n.strip() for n in play_from.split("$$")]
            parts = play_url.split("$$")
        groups = [(names[gi] if gi < len(names) else "",
                   _eps_of(group)) for gi, group in enumerate(parts)]
    if groups:
        lines: dict[str, list] = {}
        for name, ep_pairs in groups:
            name = name.strip() or (source.get("name") or "线路")
            eps = [Episode(
                title=ep_name or f"第{i + 1}集",
                url=ep_url, direct=True,
                headers={"User-Agent": "Mozilla/5.0"},
                play_from=f"{source.get('id', marker)}:{name}",
                series_id=title.vod_id, **{marker: True})
                for i, (ep_name, ep_url) in enumerate(ep_pairs)]
            if eps:
                label, n = name, 2
                while label in lines:
                    label = f"{name} ({n})"; n += 1
                lines[label] = eps
        if lines:
            title.sources = lines
            return
    for eps in title.sources.values():
        for ep in eps:
            ep.direct = True


# >>> PRIVATE:DRPY
# ---------------- drpyS JS 爬虫（Node sidecar，仅完整构建） ----------------

def _drpy_site(source: dict) -> dict:
    """把内部 source 映射成 sidecar 需要的 {"ext": <规则脚本绝对路径>}。"""
    api = source.get("api", "")
    script = api[len("drpy://"):] if api.startswith("drpy://") else ""
    return {"ext": _os.path.join(_DRPY_DIR, script) if script else ""}


def _drpy_provider(source: dict) -> str:
    return source.get("id", "drpy")


def _drpy_map_item(source: dict, v: dict,
                   type_name: str = "") -> OnlineTitle:
    vod_id = str(v.get("vod_id") or v.get("id") or "").strip()
    episodes = []
    if vod_id:
        episodes.append(Episode(
            title="播放", url=vod_id, direct=True,
            headers={"User-Agent": "Mozilla/5.0"},
            play_from=_drpy_provider(source), drpy=True,
            series_id=vod_id,
        ))
    return OnlineTitle(
        provider=_drpy_provider(source),
        vod_id=vod_id,
        title=str(v.get("vod_name") or v.get("name")
                  or v.get("title") or "").strip(),
        type_name=str(v.get("type_name") or type_name or ""),
        year=str(v.get("vod_year") or v.get("year") or ""),
        area=str(v.get("vod_area") or v.get("area") or ""),
        updated=str(v.get("vod_time") or ""),
        remarks=str(v.get("vod_remarks") or v.get("remarks") or ""),
        score=str(v.get("vod_douban_score") or v.get("vod_score") or ""),
        poster=str(v.get("vod_pic") or v.get("cover")
                   or v.get("pic") or ""),
        overview=str(v.get("vod_content") or v.get("vod_blurb")
                     or v.get("desc") or "").strip(),
        actor=str(v.get("vod_actor") or ""),
        director=str(v.get("vod_director") or ""),
        sources={source.get("name", "JS源"): episodes} if episodes else {},
        locator={"kind": "drpy", "source_id": source.get("id", ""),
                 "source_name": source.get("name", ""),
                 "vod_id": vod_id, "loaded_at": 0},
        type_id=str(v.get("type_id") or ""),
    )


def _drpy_map_detail(source: dict, v: dict,
                     fallback_id: str = "") -> OnlineTitle | None:
    if not isinstance(v, dict):
        return None
    if isinstance(v.get("list"), list) and v["list"]:
        v = v["list"][0] if isinstance(v["list"][0], dict) else v
    if not str(v.get("vod_id") or v.get("id") or "").strip() and fallback_id:
        v = dict(v, vod_id=fallback_id)
    title = _drpy_map_item(source, v)
    if not title.title or not title.vod_id:
        return None
    _apply_play_groups(title, source, v, "drpy")
    title.locator["loaded_at"] = int(time.time())
    return title


async def drpy_detail_title(source: dict, vod_id: str,
                            timeout: float = 15.0):
    import drpy
    site = _drpy_site(source)
    fut = netutil.spawn_blocking_source(
        lambda: drpy.detail(site, vod_id, timeout=timeout),
        name="drpy-detail")
    res = await asyncio.wait_for(asyncio.shield(fut), timeout=timeout + 1)
    return _drpy_map_detail(source, res, fallback_id=vod_id)


async def drpy_search_source(client, source: dict,
                             keyword: str,
                             timeout: float = 8.0) -> list[OnlineTitle]:
    import asyncio
    import drpy
    try:
        site = _drpy_site(source)
        # 超时下传到 sidecar 读循环（8s 与外层 wait_for 同口径）：
        # 挂起站点只拖池内一个进程，预算到点自退/被杀，不堵其余源。
        fut = netutil.spawn_blocking_source(
            lambda: drpy.search(site, keyword, False, 1, timeout=timeout),
            name="drpy-search")
        # 与爬虫搜索同一上限：8s 内无结果即放弃（shield：超时只断开等待，
        # 不取消底层的 to_thread 任务本身）。
        lst = await asyncio.wait_for(asyncio.shield(fut),
                                     timeout=timeout + 0.5)
    except Exception as exc:
        _log.debug("drpy_search_source failed: source=%s", source, exc_info=True)
        try:
            from fnlog import warn_sampled
            warn_sampled(_log, "drpy_search_failed",
                         "drpy 源搜索失败（降级跳过）: %s: %s",
                         type(exc).__name__, exc)
        except Exception:
            _log.debug("warn_sampled failed", exc_info=True)
        return []
    out = []
    for v in lst:
        t = _drpy_map_item(source, v)
        if t.title and t.sources:
            out.append(t)
    return out


# <<< PRIVATE:DRPY


# —— 独立库后台任务登记表（idj/guoapp/drpy 共用）——
# 此前独立库 home/深翻/预取全是裸 ensure_future：关停不统一取消，
# 源被删除后旧任务仍持有 state 打 sidecar 并回写。现全部经
# _spawn_standalone 登记（按 source id 分组、done 回调清理、总量与
# prefetch 分别设上限）；forget_* 取消该源在飞任务并 bump generation，
# 任务写回 state 前校验 generation，旧任务结果不复活已删源缓存。
_STANDALONE_TASK_MAX = 64
_STANDALONE_PREFETCH_MAX = 8
_standalone_tasks: dict[str, set] = {}
_standalone_task_meta: dict = {}
_standalone_gen: dict[str, int] = {}


def _standalone_generation(source_id) -> int:
    return _standalone_gen.get(str(source_id or ""), 0)


def _standalone_gen_ok(source_id, gen: int) -> bool:
    return _standalone_generation(source_id) == gen


def _standalone_task_count(kind: str | None = None) -> int:
    if kind is None:
        return len(_standalone_task_meta)
    return sum(1 for _k, kd in _standalone_task_meta.values()
               if kd == kind)


def _spawn_standalone(coro, *, source_id, kind: str, name: str = ""):
    """登记并启动独立库后台任务；超上限关闭协程返回 None（降级不挂死）。"""
    key = str(source_id or "")
    if _standalone_task_count() >= _STANDALONE_TASK_MAX or (
            kind == "prefetch"
            and _standalone_task_count("prefetch")
            >= _STANDALONE_PREFETCH_MAX):
        coro.close()
        _log.debug("standalone task capped: source=%s kind=%s total=%s",
                   key, kind, _standalone_task_count())
        return None
    task = asyncio.ensure_future(coro)
    if name:
        task.set_name(name)
    _standalone_tasks.setdefault(key, set()).add(task)
    _standalone_task_meta[task] = (key, kind)

    def _done(t):
        _standalone_task_meta.pop(t, None)
        bucket = _standalone_tasks.get(key)
        if bucket is not None:
            bucket.discard(t)
            if not bucket:
                _standalone_tasks.pop(key, None)
        prefetch = globals().get("_idj_deep_prefetch_tasks")
        if prefetch is not None:
            prefetch.discard(t)

    task.add_done_callback(_done)
    return task


def _cancel_standalone_tasks(source_id) -> int:
    """bump generation 并取消该源全部在飞独立库任务，返回取消数。"""
    key = str(source_id or "")
    _standalone_gen[key] = _standalone_generation(key) + 1
    tasks = [t for t in _standalone_tasks.pop(key, ())
             if not t.done()]
    for t in tasks:
        t.cancel()
    return len(tasks)


def cancel_all_standalone_tasks() -> int:
    """关停入口（同步版）：取消全部独立库后台任务，返回取消数。

    供 lifespan 在关停时调用；不等待任务收尾。需要等收尾用
    shutdown_standalone_tasks()。
    """
    total = 0
    for key in list(_standalone_tasks):
        total += _cancel_standalone_tasks(key)
    queued = globals().get("_idj_deep_warm_queued")
    if queued is not None:
        queued.clear()
    return total


async def shutdown_standalone_tasks() -> int:
    """关停入口（异步版）：取消全部独立库后台任务并等其收尾。

    供 app lifespan 关停时 await（接线在 app_lifespan，providers
    只提供函数）。返回取消的任务数。
    """
    current = asyncio.current_task()
    tasks = [t for bucket in list(_standalone_tasks.values())
             for t in bucket if not t.done() and t is not current]
    cancel_all_standalone_tasks()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    return len(tasks)


# —— 独立库深翻失败退避（idj/drpy 共用口径）——
# 瞬时异常（超时/SidecarBusy/连接/插件异常）不再把分类置 done：
# fails+=1、page 不前进、next_try_at 退避 1/3/9s（封顶 30s）；
# 连续 3 次进入 stalled，此后失败冷却 60s，冷却后可再试，始终不 done。
# 成功（哪怕空页）清 fails；成功空页/hasMore False 才 done。
_DEEP_FAIL_BACKOFF = (1.0, 3.0, 9.0)
_DEEP_FAIL_BACKOFF_CAP = 30.0
_DEEP_STALLED_AFTER = 3
_DEEP_STALLED_COOLDOWN = 60.0


def _deep_cat_init(cat: dict) -> dict:
    cat.setdefault("fails", 0)
    cat.setdefault("next_try_at", 0.0)
    cat.setdefault("last_error", "")
    cat.setdefault("stalled", False)
    return cat


def _deep_note_failure(cat: dict, exc: BaseException,
                       now: float | None = None) -> float:
    _deep_cat_init(cat)
    if type(exc).__name__ in ("PoolBusyError", "SidecarBusy") or \
            "池繁忙" in str(exc) or "队列繁忙" in str(exc):
        # 本地池拥堵非源站失败：不计 fails、不进 stalled，
        # 短退避等池空再翻（多源深翻时健康分类不被饿死误判）。
        cat["last_error"] = f"{type(exc).__name__}: {exc}"[:200]
        delay = 2.0
        cat["next_try_at"] = (time.monotonic() if now is None
                              else now) + delay
        return delay
    cat["fails"] = int(cat.get("fails") or 0) + 1
    cat["last_error"] = f"{type(exc).__name__}: {exc}"[:200]
    if cat["fails"] >= _DEEP_STALLED_AFTER:
        cat["stalled"] = True
    if cat["fails"] > _DEEP_STALLED_AFTER:
        delay = _DEEP_STALLED_COOLDOWN
    else:
        delay = min(_DEEP_FAIL_BACKOFF_CAP,
                    _DEEP_FAIL_BACKOFF[min(cat["fails"] - 1,
                                           len(_DEEP_FAIL_BACKOFF) - 1)])
    cat["next_try_at"] = (time.monotonic() if now is None else now) + delay
    return delay


def _deep_note_success(cat: dict) -> None:
    cat["fails"] = 0
    cat["next_try_at"] = 0.0
    cat["last_error"] = ""
    cat["stalled"] = False


def _deep_cat_ready(cat: dict, now: float | None = None) -> bool:
    """分类本轮可打 sidecar：未 done、退避到期、上一发已结束。

    超时后 fut2 线程可能仍占 sidecar/子进程（内部超时有界）：
    它未结束前同分类不叠加第二个请求，退避到期也要等它收尾。
    """
    if cat.get("done"):
        return False
    inflight = cat.get("inflight")
    if inflight is not None and not inflight.done():
        return False
    return float(cat.get("next_try_at") or 0.0) <= (
        time.monotonic() if now is None else now)


def _deep_pending_retry(cats: list) -> bool:
    """仍有分类失败待重试（未 done 且 fails>0）：不得判 exhausted。"""
    return any(not c.get("done") and int(c.get("fails") or 0) > 0
               for c in cats)


# >>> PRIVATE:DRPY
# —— drpy 独立库浏览：home 分类 + category 深翻（镜像 idj 独立库口径）——
_DRPY_HOME_TTL = 300.0
_DRPY_DEEP_MAX_TITLES = 2000
_DRPY_DEEP_MAX_PAGES = 50
# 空库（titles 为空且 exhausted）冷却后允许重试 category：首次瞬时
# 失败/空返回不能让独立库在进程生命周期内永久为空；冷却防每次请求
# 都打源站。
_DRPY_EMPTY_RETRY_COOLDOWN = 60.0
# 整轮只有重复条目（home 首屏与 category 第 1 页重合等）时允许继续
# 翻页找新条目，但连续重复轮次设上限，防源站无限重复页时无界打站。
_DRPY_DUP_ROUND_MAX = 3
DRPY_PREWARM_TARGET = 96
_drpy_browse: dict[str, dict] = {}


def is_drpy_source(source: dict) -> bool:
    return str(source.get("kind") or "") == "drpy" or bool(source.get("drpy"))


def _drpy_key(source: dict) -> str:
    return str(source.get("id") or source.get("api") or "")


_DRPY_ROW_KEYS = ("list", "items", "data", "result", "vod_list",
                "videos", "rows", "records")


def _drpy_rows(res) -> list[dict]:
    """category/home 返回取条目：兼容 TVBox 标准 {"list":[...]} 及
    常见别名/嵌套（data.list、result.items 等）。真机两源全分类
    rows=0，标准键外形状会被整批吞掉，先兼容再靠形状日志定位。"""
    rows = []
    if isinstance(res, list):
        rows = res
    elif isinstance(res, dict):
        for key in _DRPY_ROW_KEYS:
            val = res.get(key)
            if isinstance(val, list) and val:
                rows = val
                break
            if isinstance(val, dict):
                for sub in _DRPY_ROW_KEYS:
                    inner = val.get(sub)
                    if isinstance(inner, list) and inner:
                        rows = inner
                        break
                if rows:
                    break
    return [r for r in rows if isinstance(r, dict)]


def _drpy_shape(res) -> str:
    """返回形状摘要（只类型/键名/列表长度，不打内容）供 rows=0 诊断。"""
    if isinstance(res, dict):
        parts = []
        for k, v in list(res.items())[:12]:
            if isinstance(v, list):
                parts.append(f"{k}:list[{len(v)}]")
            elif isinstance(v, dict):
                parts.append(f"{k}:dict{sorted(v)[:8]}")
            else:
                parts.append(f"{k}:{type(v).__name__}")
        return "dict{" + ",".join(parts) + "}"
    if isinstance(res, list):
        return f"list[{len(res)}]"
    return type(res).__name__


def _drpy_pagecount(res):
    if not isinstance(res, dict):
        return None
    for key in ("pagecount", "pageCount", "totalPage", "total_page",
                "pages", "page_count"):
        val = res.get(key)
        if val is None and isinstance(res.get("data"), dict):
            val = res["data"].get(key)
        try:
            if val is not None:
                return int(val)
        except (TypeError, ValueError):
            continue
    return None


def _drpy_cats(res) -> list[dict]:
    cats = []
    if isinstance(res, dict):
        raw = (res.get("class") or res.get("categories")
               or res.get("types") or res.get("data") or [])
        for c in raw if isinstance(raw, list) else []:
            if isinstance(c, dict):
                cid = c.get("type_id", c.get("id", c.get("tid")))
                if cid is None or str(cid) == "":
                    continue
                cats.append({"id": str(cid), "name": str(
                    c.get("type_name") or c.get("name") or cid)})
            elif isinstance(c, (str, int)) and str(c) != "":
                cats.append({"id": str(c), "name": str(c)})
    return cats


async def _drpy_call(fn, name: str, timeout: float, cat: dict | None = None):
    fut = netutil.spawn_blocking_source(fn, name=name)
    if cat is not None:
        cat["inflight"] = fut
    # timeout 是 worker 执行上限，另加池排队预算（后台方法排队
    # 上限 14s）：总等待须覆盖排队+执行，否则排上队的结果被
    # wait_for 丢弃、分类白记一次失败。
    return await asyncio.wait_for(asyncio.shield(fut),
                                  timeout=timeout + 15)


async def _drpy_home_fetch(source: dict):
    # drpy 浏览引擎：home/home_vod/category 形状同构
    # （TVBox class/list），条目经 _drpy_map_item 映射。
    import drpy as _mod
    site = _drpy_site(source)
    home_fn = lambda: _mod.home(site, timeout=20.0)
    home_vod_fn = lambda: _mod.home_vod(site)
    map_item = _drpy_map_item
    res = await _drpy_call(home_fn, "drpy-home", 20)
    cats = _drpy_cats(res)
    rows = _drpy_rows(res)
    if not rows:
        try:
            res2 = await _drpy_call(home_vod_fn, "drpy-home-vod", 15)
            rows = _drpy_rows(res2)
            if not cats:
                cats = _drpy_cats(res2)
        except (OSError, ValueError, RuntimeError, TimeoutError) as exc:
            _log.warning("drpy home_vod failed: source=%s cats=%s "
                         "error=%s: %s", source.get("id"), len(cats),
                         type(exc).__name__, str(exc)[:200])
    titles = []
    seen = set()
    for r in rows:
        t = map_item(source, r)
        if t.title and t.vod_id and t.vod_id not in seen:
            seen.add(t.vod_id); titles.append(t)
    if not cats:
        cats = [{"id": "", "name": "全部"}]
    return titles, cats


def _drpy_state(source: dict) -> dict:
    return _drpy_browse.setdefault(_drpy_key(source), {
        "titles": [], "seen": set(), "cats": [], "built_at": 0.0,
        "fut": None, "fill_fut": None, "exhausted": False,
        "exhausted_at": 0.0, "failed_at": 0.0, "home_fails": 0})


def _drpy_reset_browse(st: dict) -> None:
    """重置深翻游标（保留 titles/seen）：home 刷新与空库冷却重试共用。"""
    st["exhausted"] = False
    st["exhausted_at"] = 0.0
    for cat in st["cats"]:
        cat["page"] = 1
        cat["done"] = False
        _deep_note_success(cat)


def _drpy_mark_exhausted(st: dict) -> None:
    st["exhausted"] = True
    st["exhausted_at"] = time.monotonic()


def _drpy_maybe_retry_empty(source: dict, st: dict) -> None:
    """空库且已 exhausted 超过冷却期 → 重置游标再试一轮 category。"""
    if st["titles"] or not st["exhausted"] or not st["cats"]:
        return
    if time.monotonic() - st.get("exhausted_at", 0.0) \
            < _DRPY_EMPTY_RETRY_COOLDOWN:
        return
    _log.info("drpy standalone empty retry after cooldown: "
              "source=%s cats=%s",
              source.get("id"), len(st["cats"]))
    _drpy_reset_browse(st)


def forget_drpy_source(source_id: str) -> int:
    # 先取消该源在飞 home/深翻任务并 bump generation，旧任务
    # 写回前校验 generation，不复活已删源的独立库状态。
    _cancel_standalone_tasks(str(source_id or ""))
    # 快照同步清该源：删源后重启不复活旧独立库流。
    try:
        _snapshot.purge_source(f"drpy:{source_id}")
    except (OSError, ValueError, RuntimeError):
        _log.debug("drpy snapshot purge failed", exc_info=True)
    return 1 if _drpy_browse.pop(str(source_id or ""), None) else 0


async def _drpy_ensure_home(source: dict, wait: float = 6.0) -> dict:
    st = _drpy_state(source)
    now = time.monotonic()
    if st["cats"] and now - st["built_at"] < _DRPY_HOME_TTL:
        _drpy_maybe_retry_empty(source, st)
        return st
    fut = st.get("fut")
    if fut is None or fut.done():
        # home 失败指数退避 30→60→120→240→300s：脚本 import 坏掉时
        # 旧逻辑 10s 一重试刷屏打 worker；修好重传走 forget 重置状态。
        fails = int(st.get("home_fails") or 0)
        if fails and now - st.get("failed_at", 0) < min(
                300.0, 30.0 * (2 ** (fails - 1))):
            return st
        if now < float(st.get("busy_until") or 0.0):
            return st  # 池繁忙短冷却（见 _run 失败分支）
        gen = _standalone_generation(_drpy_key(source))

        async def _run():
            try:
                titles, cats = await _drpy_home_fetch(source)
            except (OSError, ValueError, RuntimeError,
                    TimeoutError) as exc:
                _log.warning("drpy home failed: source=%s "
                             "error=%s: %s", source.get("id"),
                             type(exc).__name__, str(exc)[:200])
                if _standalone_gen_ok(_drpy_key(source), gen) \
                        and _drpy_browse.get(_drpy_key(source)) is st:
                    if type(exc).__name__ in ("PoolBusyError",
                                              "SidecarBusy") or \
                            "池繁忙" in str(exc):
                        # 本地池拥堵非源失败：不计 home_fails、不进
                        # 30~300s 指数退避，短冷却后下次请求即重试，
                        # 否则深翻高峰新源独立库空几分钟。
                        st["busy_until"] = time.monotonic() + 5.0
                    else:
                        st["failed_at"] = time.monotonic()
                        st["home_fails"] = int(
                            st.get("home_fails") or 0) + 1
                return st
            if not _standalone_gen_ok(_drpy_key(source), gen) \
                    or _drpy_browse.get(_drpy_key(source)) is not st:
                return st  # 源已删除/新一轮接管：在飞结果不回写
            old_ids = [c["id"] for c in st["cats"]]
            if [c["id"] for c in cats] != old_ids:
                st["titles"] = []; st["seen"] = set()
            for t in titles:
                if t.vod_id not in st["seen"]:
                    st["seen"].add(t.vod_id); st["titles"].append(t)
            st["cats"] = [_deep_cat_init(dict(c, page=1, done=False))
                          for c in cats]
            # home 刷新成功（TTL 到期重取）一律重置 exhausted 与各
            # 分类游标：分类不变时保留 titles/seen，但上次 category
            # 瞬时失败/空返回标的 done/exhausted 不能永久卡死独立库。
            # home 已带首屏条目时 category 从第 1 页深翻靠 seen 去重；
            # 整页重复由 fill 的连续重复轮次上限兜底，不会死循环。
            st["exhausted"] = False
            st["exhausted_at"] = 0.0
            st["built_at"] = time.monotonic()
            st["failed_at"] = 0.0
            st["home_fails"] = 0
            _log.info("drpy home ok: source=%s cats=%s "
                      "home_rows=%s titles=%s", source.get("id"),
                      len(cats), len(titles), len(st["titles"]))
            return st
        fut = _spawn_standalone(_run(), source_id=_drpy_key(source),
                                kind="home", name="drpy-home")
        if fut is None:
            return st  # 任务上限降级：本轮不点火，下次请求再试
        st["fut"] = fut
        fut.add_done_callback(
            lambda d: st.update(fut=None) if st.get("fut") is d else None)
    try:
        await asyncio.wait_for(asyncio.shield(fut), timeout=max(0.1, wait))
    except asyncio.CancelledError:
        if asyncio.current_task() is not None \
                and asyncio.current_task().cancelling():
            raise
        _log.debug("drpy home wait cancelled: %s", source.get("id"))
    except (OSError, ValueError, RuntimeError, TimeoutError):
        _log.debug("drpy home wait: %s", source.get("id"), exc_info=True)
    return st


async def _drpy_fill(source: dict, need: int,
                     background: bool = False) -> dict:
    st = _drpy_state(source)
    _drpy_maybe_retry_empty(source, st)
    if len(st["titles"]) >= need or st["exhausted"] or not st["cats"]:
        return st
    fut = st.get("fill_fut")
    if fut is not None and not fut.done():
        # 单飞串行：上一发深翻未结束不叠加同分类请求，等它收尾
        # 再决定是否补一轮（重试前 fut 已结束由此保证）。
        try:
            await asyncio.wait_for(asyncio.shield(fut), timeout=30)
        except asyncio.CancelledError:
            if asyncio.current_task() is not None \
                    and asyncio.current_task().cancelling():
                raise
            _log.debug("drpy fill join cancelled: %s",
                       source.get("id"))
            return st
        except (OSError, ValueError, RuntimeError, TimeoutError):
            _log.debug("drpy fill join failed: %s",
                       source.get("id"), exc_info=True)
        return await _drpy_fill(source, need, background=background) \
            if len(st["titles"]) < need and not st["exhausted"] else st
    gen = _standalone_generation(_drpy_key(source))

    async def _run():
        import drpy as _mod
        site = _drpy_site(source)
        cat_fn = lambda c, pg: _mod.category(site, c, pg)
        map_item = _drpy_map_item
        dup_rounds = 0
        while (len(st["titles"]) < need and not st["exhausted"]
               and len(st["titles"]) < _DRPY_DEEP_MAX_TITLES):
            if not _standalone_gen_ok(_drpy_key(source), gen) \
                    or _drpy_browse.get(_drpy_key(source)) is not st:
                return st  # 源已删除：不再打源站、不回写
            added_round = 0
            fetched_round = 0
            errors_round = 0
            fetched_ok_round = 0
            for cat in st["cats"]:
                if cat["done"] or len(st["titles"]) >= need:
                    continue
                if not _deep_cat_ready(cat):
                    continue  # 退避未到期：本轮跳过，不打源站
                if background:
                    # 前台闸门每 cat 检查（旧实现每轮只查一次，
                    # 一轮多 cat 串行打 sidecar 时前台中途进来
                    # 也要等整轮跑完）；有界等待防饿死，超时
                    # 照跑一页、下一 cat 再查。与 idj 深翻同口径。
                    try:
                        import foreground as _fg
                        await _fg.wait_idle(timeout=3.0)
                    except (ImportError, RuntimeError):
                        _log.debug("foreground gate unavailable",
                                   exc_info=True)
                    if not _standalone_gen_ok(_drpy_key(source), gen) \
                            or _drpy_browse.get(_drpy_key(source)) is not st:
                        return st  # 等待期间源已删除
                await asyncio.sleep(0)
                if cat["page"] > _DRPY_DEEP_MAX_PAGES:
                    cat["done"] = True; continue
                page = cat["page"]
                try:
                    res = await _drpy_call(
                        lambda c=cat["id"], pg=page: cat_fn(c, pg),
                        "drpy-category", 15, cat=cat)
                except (OSError, ValueError, RuntimeError,
                        TimeoutError) as exc:
                    # 瞬时异常不置 done：page 不前进，退避后同页
                    # 重试；连续 3 次进 stalled 冷却仍可再试。旧
                    # 行为一次失败永久 done，靠 home 刷新/空库
                    # 60s 冷却才恢复，非空库会永久停在几十条。
                    if not _standalone_gen_ok(_drpy_key(source), gen):
                        return st
                    errors_round += 1
                    delay = _deep_note_failure(cat, exc)
                    _log.warning("drpy category failed: source=%s "
                                 "cat=%s pg=%s fails=%s retry_in=%.0fs "
                                 "error=%s: %s",
                                 source.get("id"), cat["id"], page,
                                 cat["fails"], delay,
                                 type(exc).__name__, str(exc)[:200])
                    continue
                if not _standalone_gen_ok(_drpy_key(source), gen) \
                        or _drpy_browse.get(_drpy_key(source)) is not st:
                    return st
                _deep_note_success(cat)
                cat["inflight"] = None
                fetched_ok_round += 1
                cat["page"] = page + 1
                rows = _drpy_rows(res)
                fetched_round += len(rows)
                if not rows and page == 1:
                    _log.warning("drpy category empty first page: "
                                 "source=%s cat=%s titles=%s shape=%s",
                                 source.get("id"), cat["id"],
                                 len(st["titles"]), _drpy_shape(res))
                for r in rows:
                    # 脚本 category 条目常不带 type_name（山楂4K 只给
                    # vod_id/name/pic/remarks）：用分类名兜底，否则
                    # 占位 brief 1 集无类型被判 Movie，详情无选集墙。
                    t = map_item(
                        source, r,
                        type_name="" if cat.get("name") == "全部"
                        else str(cat.get("name") or ""))
                    if not t.title or not t.vod_id \
                            or t.vod_id in st["seen"]:
                        continue
                    t.locator["cat_id"] = str(cat.get("id") or "")
                    st["seen"].add(t.vod_id); st["titles"].append(t)
                    added_round += 1
                pc = _drpy_pagecount(res)
                if not rows or (pc is not None and page >= pc):
                    cat["done"] = True
                _log.info("drpy standalone deep: source=%s cat=%s "
                          "page=%s rows=%s total=%s",
                          source.get("id"), cat["id"], page,
                          len(rows), len(st["titles"]))
            if all(c["done"] for c in st["cats"]):
                # 全部分类成功结束（空页/pagecount/页数上限）才
                # exhausted；异常分类不 done，不会走到这里。
                _drpy_mark_exhausted(st)
            elif added_round > 0:
                dup_rounds = 0
            elif errors_round or _deep_pending_retry(st["cats"]) \
                    or fetched_ok_round == 0:
                # 本轮有异常/仍有分类退避待重试/全部分类都在
                # 冷却被跳过：不置 exhausted，本次先回已累积，
                # 退避到期后下次翻页同页重试继续增长。
                break
            elif fetched_round > 0:
                # 整轮成功但只有重复条目（如 home 首屏 ==
                # category 第 1 页）：继续翻下一页找新条目，
                # 连续重复达上限才停。
                dup_rounds += 1
                if dup_rounds >= _DRPY_DUP_ROUND_MAX:
                    _log.info("drpy standalone dup rounds capped: "
                              "source=%s titles=%s", source.get("id"),
                              len(st["titles"]))
                    _drpy_mark_exhausted(st)
            else:
                _drpy_mark_exhausted(st)
        return st
    fut = _spawn_standalone(_run(), source_id=_drpy_key(source),
                            kind="fill", name="drpy-fill")
    if fut is None:
        return st
    st["fill_fut"] = fut
    try:
        return await fut
    finally:
        if st.get("fill_fut") is fut:
            st["fill_fut"] = None
        _schedule_snapshot_save()


async def drpy_standalone_window(source: dict, offset: int,
                                     limit: int, wait: float = 6.0):
    """独立库窗口：home 首屏 + category 深翻，返回 (titles, total)。

    快照恢复的流首屏直读（不阻塞等 home 刷新），后台补刷 home；
    窗口条目后台补 detail（不阻塞出墙）。
    """
    offset = max(0, int(offset)); limit = max(1, int(limit))
    _ensure_snapshot_loaded()
    _detail_prefetch.note_foreground()
    st0 = _drpy_browse.get(_drpy_key(source))
    if st0 is not None and st0.get("restored") and st0.get("titles") \
            and len(st0["titles"]) >= offset + limit:
        # 重启首开：快照够一窗先回，home 刷新后台跑（单飞在
        # _drpy_ensure_home 内），下次打开即新数据。
        _spawn_standalone(_drpy_ensure_home(source, wait=20.0),
                          source_id=_drpy_key(source), kind="warm",
                          name="drpy-snapshot-refresh")
        st0["restored"] = False
        rows = list(st0["titles"][offset:offset + limit])
        have = len(st0["titles"])
        total = have if st0["exhausted"] else max(
            have, offset + 2 * limit)
        if offset == 0 and not st0["exhausted"]:
            total = min(total, max(220, have))
        schedule_detail_prefetch(source, rows)
        return rows, total
    st = await _drpy_ensure_home(source, wait=wait)
    need = offset + limit
    if len(st["titles"]) < need and not st["exhausted"] and st["cats"]:
        task = _spawn_standalone(
            _drpy_fill(source, min(need + limit, _DRPY_DEEP_MAX_TITLES)),
            source_id=_drpy_key(source), kind="window",
            name="drpy-window")
        if task is not None:
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=wait)
            except asyncio.CancelledError:
                if asyncio.current_task() is not None \
                        and asyncio.current_task().cancelling():
                    raise
                _log.debug("drpy window wait cancelled: %s",
                           source.get("id"))
            except (OSError, ValueError, RuntimeError, TimeoutError):
                _log.debug("drpy window wait: %s",
                           source.get("id"), exc_info=True)
    have = len(st["titles"])
    total = have if st["exhausted"] else max(have, need + limit)
    if offset == 0 and not st["exhausted"]:
        total = min(total, max(220, have))
    rows = list(st["titles"][offset:need])
    schedule_detail_prefetch(source, rows)
    _schedule_snapshot_save()
    return rows, total


async def drpy_home_warm(source: dict, deep_target: int = 0) -> None:
    st = await _drpy_ensure_home(source, wait=20.0)
    if deep_target > 0 and st["cats"]:
        # 深翻预热前台让路：载入在途时等空闲（封顶防饿死）。
        try:
            import foreground as _fg
            await _fg.wait_idle(timeout=15.0)
        except (ImportError, RuntimeError):
            _log.debug("foreground gate unavailable", exc_info=True)
        await _drpy_fill(source, min(deep_target, _DRPY_DEEP_MAX_TITLES),
                         background=True)


def drpy_cached_count(source: dict) -> int:
    st = _drpy_browse.get(_drpy_key(source))
    return len(st["titles"]) if st else 0


def drpy_cached_posters(source: dict, limit: int = 8) -> list[str]:
    st = _drpy_browse.get(_drpy_key(source))
    if not st:
        return []
    return [t.poster for t in st["titles"] if t.poster][:limit]


# <<< PRIVATE:DRPY


# ---------------- idj1 插件源（Node sidecar 宿主） ----------------
def _idj_map_item(source: dict, row: dict) -> "OnlineTitle | None":
    if not isinstance(row, dict):
        return None
    vid = str(row.get("id") or row.get("vod_id") or "").strip()
    title = str(row.get("title") or row.get("vod_name") or "").strip()
    if not vid or not title:
        return None
    locator = {"kind": "idj", "source_id": source.get("id", ""),
               "source_name": source.get("name", ""), "vod_id": vid,
               "content_key": vid, "loaded_at": 0}
    placeholder = Episode(
        title=title, url=vid, direct=False, idj=True,
        play_from=source.get("id", "idj"), series_id=vid,
        episode_key=_idj_ep_key(source, "", vid, 0))
    return OnlineTitle(
        provider=source.get("id", "idj"), vod_id=vid, title=title,
        type_name=str(row.get("type_name") or source.get("type") or "短剧"),
        year=str(row.get("year") or row.get("vod_year") or ""),
        area=str(row.get("area") or "").strip(), updated="",
        remarks=str(row.get("remarks") or "").strip(),
        score=str(row.get("score") or ""),
        poster=str(row.get("cover") or row.get("vod_pic") or ""),
        overview=str(row.get("overview") or row.get("desc") or "").strip(),
        actor="", director="", sources={"播放": [placeholder]}, locator=locator)


def _idj_map_detail(source: dict, row: dict,
                    fallback_id: str = "") -> "OnlineTitle | None":
    if not isinstance(row, dict):
        return None
    vid = str(row.get("id") or row.get("vod_id") or "").strip()
    if not vid and fallback_id:
        row = dict(row, id=fallback_id)
    title = _idj_map_item(source, row)
    if title is None:
        return None
    lines = {}
    for i, line in enumerate(row.get("lines") or []):
        if not isinstance(line, dict):
            continue
        name = str(line.get("name") or f"线路{i + 1}").strip() or f"线路{i + 1}"
        eps = []
        for j, ep in enumerate(line.get("episodes") or []):
            if not isinstance(ep, dict):
                continue
            eid = str(ep.get("id") or "").strip()
            if not eid:
                continue
            eps.append(Episode(
                title=str(ep.get("name") or f"第{len(eps) + 1}集").strip(),
                url=eid, direct=True, idj=True,
                play_from=source.get("id", "idj"), series_id=vid,
                episode_key=_idj_ep_key(source, name, eid, j)))
        if eps:
            label = name
            n = 2
            while label in lines:
                label = f"{name} ({n})"
                n += 1
            lines[label] = eps
    if lines:
        title.sources = lines
    title.locator["loaded_at"] = int(time.time())
    return title


def _idj_ep_key(source: dict, line: str, eid: str, idx: int) -> str:
    import hashlib as _hl
    return _hl.md5((str(source.get("id", "")) + "|" + line + "|" + eid).encode()).hexdigest()[:16] + f"|{idx}"


@dataclass
class _IdjHomeCacheEntry:
    titles: list["OnlineTitle"]
    built_at: float
    fut: object = None
    categories: list = field(default_factory=list)
    has_more: bool = True


_IDJ_HOME_CACHE_TTL = 300.0
_idj_home_cache: dict[str, _IdjHomeCacheEntry] = {}
# 独立库深翻累积：home 只有首分类第一页（真机 4~34 条），列表/计数
# 若只用 home 就永远几十条。按分类 category 逐页累积去重，懒触发、
# 单飞、预算化；sum 只读已累积数不触发深翻，避免首页被多库打爆。
_IDJ_DEEP_MAX_TITLES = 2000
_IDJ_DEEP_MAX_PAGES = 50
_idj_deep: dict[str, dict] = {}
_IDJ_DEEP_WARM_SEM = None
# 后台预热上限与正式浏览深翻分开：预热只备首屏+计数（96 覆盖
# page_size<=72 首屏再留一页），不再预翻 300 条长期占 sidecar 串行
# 队列拖慢打开目录；用户真下滑时前台窗口按需继续深翻到 2000。
IDJ_PREWARM_DEEP_TARGET = 96
# 修bug「idj/guoapp独立库深翻过载」：220 是首页口径上限（不是
# 目标值）。首页物化/total 都不超过 220，翻到下一页才按需深翻；
# 每请求新增累积同样封顶 220，防客户端按 total 连翻/跳页把
# sidecar 串行队列一次打到累积上限 2000。后台预热仍只备 96
# （所有独立库都预热，口径必须比用户真打开的那一个库更小）。
IDJ_STANDALONE_FIRST_PAGE_MAX = 220
_idj_deep_prefetch_tasks: set = set()
# 打开目录（前台）后暂停后台预热深翻的窗口：前台请求优先 sidecar。
_IDJ_FOREGROUND_PAUSE_SECONDS = 5.0
_idj_foreground_until = 0.0
_idj_deep_warm_queued: set[str] = set()


def _idj_note_foreground() -> None:
    global _idj_foreground_until
    _idj_foreground_until = time.monotonic() + _IDJ_FOREGROUND_PAUSE_SECONDS


def _idj_home_cache_key(source: dict) -> str:
    return str(source.get("id") or source.get("api") or "")


async def _idj_home_fetch(source: dict) -> list[OnlineTitle]:
    import idj as _idjmod
    # sidecar 内超时与外层等待同为 20s：此前外层 12s 先放弃、线程
    # 仍占串行锁（home 默认 45s），后续独立库打开全排在僵尸后面
    # 超时回空墙。guoapp home=categories+catalogPage，慢模块需 >12s。
    fut = netutil.spawn_blocking_source(
        lambda: _idjmod.home(source, timeout=20.0), name="idj-home")
    res = await asyncio.wait_for(asyncio.shield(fut), timeout=20)
    rows = (res.get("items") or []) if isinstance(res, dict) else (res or [])
    titles = [t for row in rows for t in [_idj_map_item(source, row)] if t and t.title]
    cats = []
    if isinstance(res, dict):
        for c in res.get("categories") or res.get("class") or []:
            if isinstance(c, dict) and str(c.get("id") or "") != "":
                cats.append({"id": str(c["id"]),
                             "name": str(c.get("name") or c["id"])})
            elif isinstance(c, (str, int)) and str(c) != "":
                cats.append({"id": str(c), "name": str(c)})
    has_more = True
    if isinstance(res, dict) and "hasMore" in res:
        has_more = bool(res.get("hasMore"))
    return titles, cats, has_more


def forget_idj_source(source_id: str) -> int:
    """删除 idj/guoapp 源后同步清独立库缓存（home/深翻累积/预热队列）。

    修 bug「idj健康检查失败插件残留难管理」：只删 registry/config
    时 home 与深翻计数缓存残留，重装同 key 会先看到旧首屏/旧计数。
    在飞 home 回写靠 _idj_home_start 的占位身份校验防复活。
    """
    key = str(source_id or "")
    if not key:
        return 0
    # 先取消该源在飞 home/深翻/预热/预取任务并 bump generation：
    # 旧任务不再打 sidecar，写回前 generation 校验防缓存复活。
    # 返回值口径不变（清掉的缓存项数，不含取消的任务数）。
    _cancel_standalone_tasks(key)
    n = 0
    if _idj_home_cache.pop(key, None) is not None:
        n += 1
    if _idj_deep.pop(key, None) is not None:
        n += 1
    if key in _idj_deep_warm_queued:
        _idj_deep_warm_queued.discard(key)
        n += 1
    try:
        _snapshot.purge_source(f"idj:{key}")
    except (OSError, ValueError, RuntimeError):
        _log.debug("idj snapshot purge failed", exc_info=True)
    return n


def _idj_home_start(source: dict) -> "asyncio.Future":
    """Start one fetch task, register it as in-flight and cache the result."""
    key = _idj_home_cache_key(source)

    prev = _idj_home_cache.get(key)
    stale = list(prev.titles) if prev and prev.titles else []
    stale_at = prev.built_at if prev else time.monotonic()
    holder: dict = {}
    gen = _standalone_generation(key)

    async def _run():
        cats, has_more = [], True
        try:
            got = await _idj_home_fetch(source)
            # 测试替身可能只回 titles 列表，兼容旧形状
            if isinstance(got, tuple):
                titles, cats, has_more = got
            else:
                titles = got
        except Exception:
            _log.debug("idj_home fetch failed: source=%s", key, exc_info=True)
            titles = []
        if _idj_home_cache.get(key) is not holder.get("entry") \
                or not _standalone_gen_ok(key, gen):
            # 源已被删除（forget_idj_source）或新一轮已接管：
            # 在飞结果不回写，避免已删独立库缓存复活。
            return titles or stale
        if titles:
            _idj_home_cache[key] = _IdjHomeCacheEntry(
                titles, time.monotonic(), fut=None,
                categories=cats, has_more=has_more)
            # home 刷新保留深翻累积（分类未变时）：此前每次刷新清掉
            # 累积、预热再从头深翻数百条，sidecar 长期被预热占满，
            # 打开目录排在 category 队列后。分类变了才重建；新首屏
            # 条目并到累积头部去重，翻页进度保留。
            _st = _idj_deep.get(key)
            _old_cat_ids = [c.get("id") for c in (_st or {}).get("cats") or []]
            _new_cat_ids = [c.get("id") for c in cats]
            if _st is not None and _old_cat_ids == _new_cat_ids:
                _seen = _st.setdefault("seen", set())
                _fresh = [t for t in titles
                          if _idj_title_key(t) not in _seen]
                for _t in _fresh:
                    _seen.add(_idj_title_key(_t))
                _st["titles"] = _fresh + list(_st.get("titles") or [])
            elif _st is not None:
                _idj_deep.pop(key, None)
            return titles
        # 刷新失败/空结果保留旧首屏（stale-while-revalidate）：此前
        # 一开刷就把缓存清成空、失败也落空，独立库打开必空墙。
        # built_at 保留旧值，下次打开仍会重试刷新。
        _idj_home_cache[key] = _IdjHomeCacheEntry(
            stale, stale_at if stale else time.monotonic(), fut=None)
        return stale

    fut = _spawn_standalone(_run(), source_id=key, kind="home",
                            name="idj-home")
    if fut is None:
        # 任务上限降级：回已完成 future 带 stale，调用方口径不变，
        # 不占位缓存（下次打开可再点火）。
        done_fut = asyncio.get_running_loop().create_future()
        done_fut.set_result(stale)
        return done_fut
    holder["entry"] = _IdjHomeCacheEntry(stale, stale_at, fut=fut)
    _idj_home_cache[key] = holder["entry"]
    return fut


def _idj_home_pending(source: dict) -> "asyncio.Future":
    """Return the in-flight fetch for this source, starting one if needed."""
    entry = _idj_home_cache.get(_idj_home_cache_key(source))
    if entry is not None and entry.fut is not None and not entry.fut.done():
        return entry.fut
    return _idj_home_start(source)


async def idj_home_warm(source: dict, deep_target: int = 0) -> None:
    """Warm the standalone idj library cache in the background (item A).

    deep_target>0 时后台深翻累积到该条数（独立库计数不再停在 home
    几十条）；深翻单飞且逐页串行，不与列表请求重复打 sidecar。
    """
    key = _idj_home_cache_key(source)
    entry = _idj_home_cache.get(key)
    if (entry is not None and not entry.titles and entry.fut is None
            and time.monotonic() - entry.built_at < 10.0):
        # 刚失败过：10s 内不再重复点火，避免库列表刷新把 sidecar 打爆。
        return
    if (entry is not None and entry.titles and entry.fut is None
            and time.monotonic() - entry.built_at < _IDJ_HOME_CACHE_TTL):
        # home 仍新鲜：不重拉。此前 warm 不查 TTL，mediadb/list 与
        # sum 每次调用都重拉 home 并连带清深翻再预翻，预热永不停、
        # 打开目录必排队。深翻未达标时仍走下面补翻。
        fut = None
    else:
        fut = _idj_home_pending(source)
    if deep_target > 0:
        st0 = _idj_deep.get(key)
        if st0 is not None and (st0.get("exhausted")
                                or len(st0.get("titles") or []) >= deep_target):
            return
        if fut is None and st0 is not None and st0.get("cats") \
                and not any(_deep_cat_ready(c) for c in st0["cats"]):
            return  # 全部分类退避冷却中：预热不空转点火
        if key in _idj_deep_warm_queued:
            return  # 同源预热已排队/在跑，不叠任务
        _idj_deep_warm_queued.add(key)
        gen = _standalone_generation(key)

        async def _deep():
            global _IDJ_DEEP_WARM_SEM
            try:
                if fut is not None:
                    await asyncio.wait_for(asyncio.shield(fut), timeout=25)
            except asyncio.CancelledError:
                _idj_deep_warm_queued.discard(key)
                raise
            except Exception:
                _log.debug("idj deep warm home wait failed", exc_info=True)
                _idj_deep_warm_queued.discard(key)
                return
            if not _standalone_gen_ok(key, gen):
                _idj_deep_warm_queued.discard(key)
                return  # 源已删除：预热不再深翻
            # 全局只跑一个后台深翻预热：多独立库同时深翻会占满
            # sidecar 池、拖慢播放取链；列表打开触发的深翻不走此闸。
            try:
                if _IDJ_DEEP_WARM_SEM is None:
                    _IDJ_DEEP_WARM_SEM = asyncio.Semaphore(1)
                async with _IDJ_DEEP_WARM_SEM:
                    if _standalone_gen_ok(key, gen):
                        try:
                            import foreground as _fg
                            await _fg.wait_idle(timeout=15.0)
                        except (ImportError, RuntimeError):
                            _log.debug("foreground gate unavailable",
                                       exc_info=True)
                        await _idj_deep_fill(source, deep_target,
                                             background=True)
            finally:
                _idj_deep_warm_queued.discard(key)
        if _spawn_standalone(_deep(), source_id=key, kind="warm",
                             name="idj-deep-warm") is None:
            _idj_deep_warm_queued.discard(key)


def _idj_title_key(t) -> str:
    return str(getattr(t, "online_id", "") or "") or \
        (str(getattr(t, "title", "") or "") + "|" +
         str(getattr(t, "year", "") or ""))


def _idj_deep_state(source: dict) -> dict | None:
    """从 home 缓存初始化深翻状态；home 未就绪返回 None。"""
    key = _idj_home_cache_key(source)
    st = _idj_deep.get(key)
    if st is not None:
        return st
    entry = _idj_home_cache.get(key)
    if entry is None or not entry.titles:
        return None
    titles = list(entry.titles)
    cats = [_deep_cat_init({"id": c["id"], "name": c.get("name", ""),
                            "page": 1, "done": False})
            for c in (entry.categories or []) if c.get("id") is not None]
    if not cats:
        # 无分类表：用空分类试 category（guoapp host 兜底首分类，
        # idj 插件多以空 id 表默认分类）；整页无新增即 exhausted。
        cats = [_deep_cat_init({"id": "", "page": 2, "done": False})]
    st = {"titles": titles,
          "seen": {_idj_title_key(t) for t in titles},
          "cats": cats, "exhausted": not entry.has_more and not entry.categories,
          "fut": None, "built_at": entry.built_at}
    _idj_deep[key] = st
    return st


def _idj_drain_pending(st: dict, upto: int) -> None:
    """把已取未物化的 pending 条目排入累积（不打 sidecar）。

    category 一页常 24 条，深翻目标 220/96 若整页入累积会冲过
    上限；超目标的新条目暂存 pending（已入 seen 去重），下次
    需要时先排空再取新页——物化严格 <= 目标且不漏不重。
    """
    pending = st.get("pending") or []
    while pending and len(st["titles"]) < upto:
        st["titles"].append(pending.pop(0))
    st["pending"] = pending


async def _idj_deep_fill(source: dict, need: int,
                         background: bool = False) -> dict | None:
    """逐页 category 累积到 need 条或 exhausted；单飞，失败保留已累积。

    物化条数严格 <= need：整页超目标的部分进 pending 暂存，
    后续 fill 先排空 pending 再取新页，不漏不重。
    """
    key = _idj_home_cache_key(source)
    st = _idj_deep_state(source)
    if st is None:
        return None
    _idj_drain_pending(st, need)
    if len(st["titles"]) >= need or st["exhausted"]:
        return st
    fut = st.get("fut")
    if fut is not None and not fut.done():
        # 已有深翻在飞：等它（它可能只填到较小 need，醒来再补一轮）。
        # 单飞串行保证重试前上一发 fut 已结束，不叠加同分类请求；
        # fut2 超时线程仍可能占 sidecar 串行队列，但同插件调用在
        # sidecar 内串行排队，不会并发打同一分类。
        try:
            await asyncio.wait_for(asyncio.shield(fut), timeout=30)
        except asyncio.CancelledError:
            if asyncio.current_task() is not None \
                    and asyncio.current_task().cancelling():
                raise
            _log.debug("idj deep join cancelled: %s", key)
            return st
        except Exception:
            _log.debug("idj deep join failed: %s", key, exc_info=True)
        _idj_drain_pending(st, need)
        return await _idj_deep_fill(source, need, background=background) \
            if len(st["titles"]) < need and not st["exhausted"] else st
    gen = _standalone_generation(key)

    async def _run():
        import idj as _idjmod
        while len(st["titles"]) < need and not st["exhausted"] \
                and len(st["titles"]) < _IDJ_DEEP_MAX_TITLES:
            if not _standalone_gen_ok(key, gen) \
                    or _idj_deep.get(key) is not st:
                return st  # 源已删除：不再打 sidecar、不回写
            added_round = 0
            fetched_beyond_first = False
            errors_round = 0
            fetched_ok_round = 0
            for cat in st["cats"]:
                if cat["done"] or len(st["titles"]) >= need:
                    continue
                if not _deep_cat_ready(cat):
                    continue  # 退避未到期：本轮跳过，不打 sidecar
                # 逐页让出事件循环：深翻多源并发时每页映射/去重
                # 是同步 CPU 活，不让步会饿死探活 healthz。
                await asyncio.sleep(0)
                if background:
                    # 前台打开目录期间暂停后台预热：逐页前让路，
                    # sidecar 先服务前台 home/detail/播放取链。
                    while time.monotonic() < _idj_foreground_until:
                        await asyncio.sleep(min(
                            0.5, _idj_foreground_until - time.monotonic()))
                    # 前台闸门：API/海报载入在途逐页让路（有界等待，
                    # 前台连打时每页最多等 3s 后继续一页，防饿死）。
                    try:
                        import foreground as _fg
                        await _fg.wait_idle(timeout=3.0)
                    except (ImportError, RuntimeError):
                        _log.debug("foreground gate unavailable",
                                   exc_info=True)
                    # 循环已拥堵（sleep 0.2 实际漂移 >1s）时后台
                    # 深翻主动歇 2s，把 CPU 让给前台/探活。
                    _t0 = time.monotonic()
                    await asyncio.sleep(0.2)
                    if time.monotonic() - _t0 > 1.0:
                        await asyncio.sleep(2.0)
                if not _standalone_gen_ok(key, gen):
                    return st
                if cat["page"] > _IDJ_DEEP_MAX_PAGES:
                    cat["done"] = True
                    continue
                page = cat["page"]
                try:
                    fut2 = netutil.spawn_blocking_source(
                        lambda c=cat["id"], pg=page: _idjmod.category(
                            source, c, pg, None, timeout=12.0),
                        name="idj-category")
                    cat["inflight"] = fut2
                    res = await asyncio.wait_for(
                        asyncio.shield(fut2), timeout=13)
                except Exception as exc:
                    # 瞬时异常（超时/SidecarBusy/连接/插件异常）不置
                    # done：page 不前进，退避 1/3/9s 后同页重试，
                    # 连续 3 次 stalled 冷却 60s 仍可再试。此前一次
                    # 异常永久 done，独立库停在 home 几十条。
                    if not _standalone_gen_ok(key, gen):
                        return st
                    errors_round += 1
                    delay = _deep_note_failure(cat, exc)
                    _log.debug("idj category failed: %s cat=%s page=%s "
                               "fails=%s retry_in=%.0fs",
                               key, cat["id"], page, cat["fails"], delay,
                               exc_info=True)
                    continue
                if not _standalone_gen_ok(key, gen) \
                        or _idj_deep.get(key) is not st:
                    return st
                # 成功（哪怕空页）清失败计数；成功空页/hasMore
                # False 才在下方置 done，与异常空页严格区分。
                _deep_note_success(cat)
                cat["inflight"] = None
                fetched_ok_round += 1
                if page > 1:
                    fetched_beyond_first = True
                cat["page"] = page + 1
                rows = (res.get("items") or []) if isinstance(res, dict) \
                    else (res or [])
                added = 0
                for row in rows if isinstance(rows, list) else []:
                    t = _idj_map_item(source, row)
                    if not t or not t.title:
                        continue
                    # 分类标记供 standalone_window_cat 种子并入
                    t.locator["cat_id"] = str(cat.get("id") or "")
                    k = _idj_title_key(t)
                    if k in st["seen"]:
                        continue
                    st["seen"].add(k)
                    if len(st["titles"]) < need:
                        st["titles"].append(t)
                    else:
                        st.setdefault("pending", []).append(t)
                    added += 1
                added_round += added
                has_more = res.get("hasMore") if isinstance(res, dict) else None
                if not rows or has_more is False:
                    cat["done"] = True
                _log.info("idj standalone deep: source=%s cat=%s page=%s "
                          "rows=%s added=%s total=%s exhausted=%s",
                          key, cat["id"], page,
                          len(rows) if isinstance(rows, list) else 0,
                          added, len(st["titles"]),
                          all(c["done"] for c in st["cats"]))
            if all(c["done"] for c in st["cats"]):
                # 全部分类成功结束（空页/hasMore False/页数上限）
                # 才 exhausted；异常分类不 done，不会走到这里。
                st["exhausted"] = True
            elif added_round > 0:
                continue  # 本轮有新增：继续翻（失败分类退避跳过）
            elif errors_round or _deep_pending_retry(st["cats"]) \
                    or fetched_ok_round == 0:
                # 本轮有异常/仍有分类退避待重试/全部分类都在
                # 冷却被跳过：不置 exhausted，本次先回已累积，
                # 退避到期后下次翻页同页重试继续增长。
                break
            elif fetched_beyond_first:
                # 整轮成功但无新增（首分类第1页与 home 重复不
                # 算）：插件忽略 page/分类与 home 同源，停翻
                # 退化为现状，不无限打 sidecar。
                st["exhausted"] = True
            # 否则只成功翻了第 1 页且全重复：下一轮翻第 2 页确认
        return st

    fut = _spawn_standalone(_run(), source_id=key, kind="fill",
                            name="idj-deep-fill")
    if fut is None:
        return st
    st["fut"] = fut
    try:
        return await fut
    finally:
        if st.get("fut") is fut:
            st["fut"] = None
        _schedule_snapshot_save()


def _idj_standalone_total(st: dict, offset: int, limit: int) -> int:
    """total 计数口径：翻完精确，未翻完只给下一页地平线估算上界。

    此前未翻完恒报已累积+200，客户端按 total 预取会连翻数页、
    每页再把深翻目标往后推，等于打开首页就一路深翻到 2000。
    改为 max(已累积, 本页末+一页)：客户端最多预取到下一页，
    真翻到那页才再深翻并把地平线往后推一页。total 恒 >= 已累积
    （与 mediadb/sum 的已物化计数同口径、不倒挂），恒 > 本页末
    （未翻完时滚动不停）；首页再封顶 220（已累积本身超过 220
    时不回退到 220 以下，翻完精确值也不封顶）。
    """
    # 已知条数 = 已物化 + pending（已取未物化，排空不打 sidecar）
    have = len(st.get("titles") or []) + len(st.get("pending") or [])
    if st.get("exhausted"):
        return have
    total = max(have, offset + 2 * limit)
    if offset == 0:
        # 首页封顶 220：pending 已知条数不把 total 顶过 220；
        # 已物化本身 >220（此前真翻过）才不回退到物化数以下。
        total = min(total, max(IDJ_STANDALONE_FIRST_PAGE_MAX,
                               len(st.get("titles") or [])))
    return total


def _idj_standalone_fill_target(offset: int, limit: int, have: int) -> int:
    """本请求深翻目标（累积条数）：首页封顶、翻页一页预取、增量封顶。

    首页只填到 max(本页需求, 预热目标 96) 且 <=220：220 是上限
    不是目标，page_size=100 时不再像此前填到 need+limit=200
    白翻一倍 category 页。翻页（offset>0，用户真在下滑）填到
    本页末+一页预取，下一页直读；但单请求新增累积 <=220，
    跳页/连翻预取也只能一截一截往后推，不一次打满 sidecar。
    """
    need = offset + limit
    if offset == 0:
        return min(IDJ_STANDALONE_FIRST_PAGE_MAX,
                   max(need, IDJ_PREWARM_DEEP_TARGET))
    return min(need + limit, have + IDJ_STANDALONE_FIRST_PAGE_MAX)


def _idj_schedule_next_page_prefetch(source: dict, st: dict,
                                     offset: int, limit: int) -> None:
    """翻页时后台预取下一页一页：当前页已够、下一页未够才点火。

    首页不预取（打开目录够页直读、不回退，预热 96 负责首屏后
    几页）；已有深翻在飞（含被前台让路暂停的后台预热）不叠任务，
    下一页真请求时前台 fill 会 join 并解除暂停。单飞由
    _idj_deep_fill 保证，目标经增量封顶，不会连锁深翻。
    """
    if offset == 0:
        return
    if st.get("exhausted") and not st.get("pending"):
        return
    have = len(st.get("titles") or []) + len(st.get("pending") or [])
    if have < offset + limit or have >= offset + 2 * limit:
        return
    fut = st.get("fut")
    if fut is not None and not fut.done():
        return
    target = _idj_standalone_fill_target(offset, limit, have)
    # 受管登记 + prefetch 数量上限（registrar 内封顶，超限不点火）
    task = _spawn_standalone(_idj_deep_fill(source, target),
                             source_id=_idj_home_cache_key(source),
                             kind="prefetch", name="idj-prefetch")
    if task is None:
        return
    _idj_deep_prefetch_tasks.add(task)

    def _done(t):
        _idj_deep_prefetch_tasks.discard(t)
        if not t.cancelled() and t.exception() is not None:
            _log.debug("idj standalone prefetch failed: %s",
                       _idj_home_cache_key(source), exc_info=t.exception())

    task.add_done_callback(_done)


async def idj_standalone_window(source: dict, offset: int, limit: int,
                                wait: float = 6.0):
    """独立库窗口：home 首屏 + category 深翻累积，返回 (titles, total)。

    修bug「idj/guoapp独立库深翻过载」：首页只限定 220 条
    （返回条数、深翻物化、total 三口径都封顶），点到下一页才
    刷下一页数据（翻页按需深翻+预取一页，单请求增量 <=220）。
    total 未 exhausted 时给下一页地平线估算上界，exhausted 后
    精确。等待预算内先回已累积部分，深翻在后台继续（单飞），
    下次翻页命中更多；已累积够当前页时直读不触发取数。
    """
    # 修 bug「失效插件独立库仍出片」纵深：直达调用也挡，含缓存不
    # 回放；超时慢源不在 invalid_keys 内不误杀。
    try:
        import idj as _idjmod
        _key = str(source.get("_script_key") or "")
        if not _key:
            _sid = str(source.get("id") or "")
            _key = _sid[4:] if _sid.startswith("idj-") else ""
        if _key and _key in set(_idjmod.invalid_keys()):
            return [], 0
    except (ImportError, OSError, RuntimeError, AttributeError,
            TypeError, ValueError):
        _log.debug("idj standalone invalid check failed", exc_info=True)
    offset = max(0, int(offset))
    limit = max(1, int(limit))
    if offset == 0:
        limit = min(limit, IDJ_STANDALONE_FIRST_PAGE_MAX)
    _idj_note_foreground()  # 打开目录：后台预热让路
    _ensure_snapshot_loaded()  # 重启首开：快照流直读，下方快路径命中
    _detail_prefetch.note_foreground()
    need0 = offset + limit
    st_fast = _idj_deep.get(_idj_home_cache_key(source))
    if st_fast is not None:
        # pending 已取未物化：排空到下一页地平线（首页封顶 220），
        # 不打 sidecar，够页直读不回退 home 刷新。
        _drain_upto = offset + 2 * limit
        if offset == 0:
            _drain_upto = min(_drain_upto, IDJ_STANDALONE_FIRST_PAGE_MAX)
        _idj_drain_pending(st_fast, _drain_upto)
    if st_fast is not None and len(st_fast.get("titles") or []) >= need0:
        # 已累积够当前页：只切当前页立即回，不等 home 刷新、不阻塞
        # 深翻、不全量扫（海报只是 URL，客户端懒加载）；翻页时后台
        # 预取下一页一页，首页不预取。
        _idj_schedule_next_page_prefetch(source, st_fast, offset, limit)
        rows = list(st_fast["titles"][offset:need0])
        if st_fast.get("restored"):
            # 快照首屏已直读：后台刷新 home 补新条目（不阻塞本窗）。
            st_fast["restored"] = False
            _spawn_standalone(idj_home_warm(source, deep_target=0),
                              source_id=_idj_home_cache_key(source),
                              kind="warm", name="idj-snapshot-refresh")
        schedule_detail_prefetch(source, rows)
        _schedule_snapshot_save()
        return rows, _idj_standalone_total(st_fast, offset, limit)
    titles = await idj_home_quick(source, limit=200, wait=wait)
    st = _idj_deep_state(source)
    if st is None:
        rows = titles[offset:offset + limit]
        schedule_detail_prefetch(source, rows)
        return rows, len(titles)
    need = offset + limit
    _drain_upto = offset + 2 * limit
    if offset == 0:
        _drain_upto = min(_drain_upto, IDJ_STANDALONE_FIRST_PAGE_MAX)
    _idj_drain_pending(st, _drain_upto)
    if len(st["titles"]) < need and not st["exhausted"]:
        # 前台真需要更多条：解除预热暂停让在飞深翻继续（单飞 join）
        global _idj_foreground_until
        _idj_foreground_until = 0.0
        target = _idj_standalone_fill_target(
            offset, limit,
            len(st["titles"]) + len(st.get("pending") or []))
        # 后台深翻 + 有界等待：超时先回已累积，不卡骨架屏
        task = _spawn_standalone(_idj_deep_fill(source, target),
                                 source_id=_idj_home_cache_key(source),
                                 kind="window", name="idj-window")
        if task is not None:
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=wait)
            except asyncio.CancelledError:
                if asyncio.current_task() is not None \
                        and asyncio.current_task().cancelling():
                    raise
                _log.debug("idj standalone window wait cancelled: %s",
                           _idj_home_cache_key(source))
            except Exception:
                _log.debug("idj standalone window wait: %s",
                           _idj_home_cache_key(source), exc_info=True)
    else:
        _idj_schedule_next_page_prefetch(source, st, offset, limit)
    rows = list(st["titles"][offset:offset + limit])
    schedule_detail_prefetch(source, rows)
    _schedule_snapshot_save()
    return rows, _idj_standalone_total(st, offset, limit)


async def idj_home_titles(source: dict, limit: int = 200) -> list[OnlineTitle]:
    """60s cache + single-flight, never hitting the sidecar queue twice (item G)."""
    key = _idj_home_cache_key(source)
    entry = _idj_home_cache.get(key)
    if (entry is not None and entry.titles
            and time.monotonic() - entry.built_at < _IDJ_HOME_CACHE_TTL):
        return entry.titles[:limit]
    fut = _idj_home_pending(source)
    try:
        titles = await asyncio.wait_for(asyncio.shield(fut), timeout=12)
    except asyncio.CancelledError:
        if asyncio.current_task() is not None \
                and asyncio.current_task().cancelling():
            raise
        return []  # 源被 forget 取消在飞 home：降级为空
    except Exception:
        _log.debug("idj_home_titles failed: source=%s", key, exc_info=True)
        return []
    return list(titles)[:limit]


async def idj_home_quick(source: dict, limit: int = 200,
                         wait: float = 6.0) -> list[OnlineTitle]:
    """Bounded wait for list/detail views: on timeout return cache and let the
    fetch keep running in the background, so the client never waits 12s and
    reports a network error."""
    key = _idj_home_cache_key(source)
    entry = _idj_home_cache.get(key)
    if (entry is not None and entry.titles
            and time.monotonic() - entry.built_at < _IDJ_HOME_CACHE_TTL):
        return entry.titles[:limit]
    fut = _idj_home_pending(source)
    try:
        titles = await asyncio.wait_for(asyncio.shield(fut), timeout=wait)
    except asyncio.CancelledError:
        if asyncio.current_task() is not None \
                and asyncio.current_task().cancelling():
            raise
        _log.debug("idj_home_quick cancelled: source=%s", key)
        cached = _idj_home_cache.get(key)
        return list(cached.titles)[:limit] if cached and cached.titles else []
    except Exception:
        _log.debug("idj_home_quick timed out: source=%s wait=%.1f", key, wait)
        cached = _idj_home_cache.get(key)
        return list(cached.titles)[:limit] if cached and cached.titles else []
    return list(titles)[:limit]


def idj_home_cached_count(source: dict) -> int:
    """已物化条数（mediadb/sum 计数用，不触发取数）。

    深翻累积后报累积数（数百），未深翻报 home 首屏数；sum 不触发
    深翻，深翻由库列表打开/warm(deep_target) 懒触发。含 pending
    已知条数，与列表 total 同口径（total 恒 >= sum 计数）。
    """
    st = _idj_deep.get(_idj_home_cache_key(source))
    if st is not None and st.get("titles"):
        return len(st["titles"]) + len(st.get("pending") or [])
    entry = _idj_home_cache.get(_idj_home_cache_key(source))
    return len(entry.titles) if entry and entry.titles else 0


async def idj_search_source(client, source: dict, keyword: str,
                            timeout: float = 8.0) -> list[OnlineTitle]:
    import idj as _idjmod
    try:
        # sidecar 内超时 8 秒（不是默认 45 秒）：asyncio 取消只取消等待方，
        # 线程仍占串行锁；给 sidecar 本身设限，卡死的插件搜索最多堵 8 秒。
        fut = netutil.spawn_blocking_source(_idjmod.search, source, keyword,
                                            1, timeout, name="idj-search")
        res = await asyncio.wait_for(asyncio.shield(fut),
                                     timeout=timeout + 0.5)
    except Exception as exc:
        _log.debug("idj_search_source failed: source=%s", source.get("id"),
                   exc_info=True)
        try:
            from fnlog import warn_sampled
            warn_sampled(_log, "idj_search_failed",
                         "idj 插件搜索失败（降级跳过）: %s: %s",
                         type(exc).__name__, exc)
        except Exception:
            _log.debug("warn_sampled failed", exc_info=True)
        return []
    rows = (res.get("items") or []) if isinstance(res, dict) else (res or [])
    return [t for row in rows for t in [_idj_map_item(source, row)] if t and t.title]




# ---------------- 缓存预取主线：detail 后补 / 热门预热 / 快照 / 按分类取窗 ----------------
# 首屏只出墙、detail 后台补选集（detail_prefetch 门控：全局并发 2、
# 前台优先、失败退避不永久标记）；独立库流状态落盘快照
# （standalone_snapshot：原子写/版本校验/体积与隐私上限），重启
# 首屏直读、后台刷新。开关见 detail_prefetch.enabled() 与
# FNM_STANDALONE_SNAPSHOT。
import detail_prefetch as _detail_prefetch
import standalone_snapshot as _snapshot

_snapshot_loaded = False
_snapshot_save_handle = None
_SNAPSHOT_SAVE_DELAY = 3.0
_DETAIL_PREFETCH_LIMIT = 12
_HOT_DETAIL_PREFETCH_LIMIT = 24


def _title_snapshot_dict(t) -> dict:
    return {
        "online_id": t.online_id, "title": t.title,
        "type_name": t.type_name, "year": t.year, "area": t.area,
        "updated": t.updated, "remarks": t.remarks, "score": t.score,
        "poster": t.poster, "overview": t.overview, "actor": t.actor,
        "director": t.director, "duration": int(t.duration or 0),
        "type_id": t.type_id,
        "poster_candidates": list(t.poster_candidates or []),
        "locator": dict(t.locator or {}),
        "lines": {name: [dict(e.__dict__) for e in eps]
                  for name, eps in (t.sources or {}).items()},
    }


def _title_from_snapshot_dict(row: dict, source_id: str = ""):
    """快照 dict -> OnlineTitle；字段已在 snapshot 层白名单清洗。"""
    if not isinstance(row, dict) or not row.get("title"):
        return None
    online_id = str(row.get("online_id") or "")
    provider, _, vod_id = online_id.partition(":")
    loc = dict(row.get("locator") or {})
    if not vod_id:
        vod_id = str(loc.get("vod_id") or "")
    if not provider:
        provider = str(loc.get("source_id") or source_id or "")
    if not vod_id or not provider:
        return None
    ep_fields = {f.name for f in Episode.__dataclass_fields__.values()}
    sources = {}
    for name, eps in (row.get("lines") or {}).items():
        cleaned = []
        for e in eps or []:
            if not isinstance(e, dict) or not e.get("url"):
                continue
            kw = {k: v for k, v in e.items() if k in ep_fields}
            kw.setdefault("title", "")
            kw.setdefault("direct", False)
            cleaned.append(Episode(**kw))
        if cleaned:
            sources[str(name)] = cleaned
    return OnlineTitle(
        provider=provider, vod_id=vod_id, title=str(row["title"]),
        type_name=str(row.get("type_name") or ""),
        year=str(row.get("year") or ""), area=str(row.get("area") or ""),
        updated=str(row.get("updated") or ""),
        remarks=str(row.get("remarks") or ""),
        score=str(row.get("score") or ""),
        poster=str(row.get("poster") or ""),
        overview=str(row.get("overview") or ""),
        actor=str(row.get("actor") or ""),
        director=str(row.get("director") or ""),
        sources=sources, duration=int(row.get("duration") or 0),
        locator=loc, type_id=str(row.get("type_id") or ""),
        poster_candidates=list(row.get("poster_candidates") or []))


def _cats_snapshot(cats) -> list[dict]:
    return [{"id": c.get("id", ""), "name": c.get("name", ""),
             "page": c.get("page", 1), "done": bool(c.get("done")),
             "fails": int(c.get("fails") or 0),
             "stalled": bool(c.get("stalled"))}
            for c in cats or [] if isinstance(c, dict)]


def _cats_restore(rows) -> list[dict]:
    # next_try_at 是 monotonic 时钟不落盘：重启后退避清零可立即重试，
    # fails/stalled 保留供诊断与后续退避阶梯。
    return [_deep_cat_init({
        "id": str(c.get("id") or ""), "name": str(c.get("name") or ""),
        "page": max(1, int(c.get("page") or 1)),
        "done": bool(c.get("done")), "fails": int(c.get("fails") or 0),
        "stalled": bool(c.get("stalled"))})
        for c in rows or [] if isinstance(c, dict)]


def _cat_windows_snapshot(windows) -> dict:
    out = {}
    for cid, win in (windows or {}).items():
        if not isinstance(win, dict):
            continue
        out[str(cid)] = {
            "titles": [_title_snapshot_dict(t)
                       for t in win.get("titles") or []],
            "cats": _cats_snapshot([win.get("cat") or {}]),
            "exhausted": bool(win.get("exhausted")),
            "saved_at": time.time(),
        }
    return out


def _cat_windows_restore(rows, source_id: str) -> dict:
    out = {}
    for cid, win in (rows or {}).items():
        if not isinstance(win, dict):
            continue
        titles = [t for t in (_title_from_snapshot_dict(r, source_id)
                              for r in win.get("titles") or []) if t]
        cats = _cats_restore(win.get("cats"))
        out[str(cid)] = {
            "titles": titles,
            "seen": {_idj_title_key(t) for t in titles},
            "cat": cats[0] if cats else _deep_cat_init(
                {"id": str(cid), "page": 1, "done": False}),
            "exhausted": bool(win.get("exhausted")), "fut": None,
        }
    return out


def _collect_snapshot_streams() -> dict:
    streams = {}
    for key, st in list(_idj_deep.items()):
        if not isinstance(st, dict) or not st.get("titles"):
            continue
        streams[f"idj:{key}"] = {
            "kind": "idj", "source_id": key,
            "titles": [_title_snapshot_dict(t) for t in st["titles"]],
            "pending": [_title_snapshot_dict(t)
                        for t in st.get("pending") or []],
            "cats": _cats_snapshot(st.get("cats")),
            "exhausted": bool(st.get("exhausted")),
            "cat_windows": _cat_windows_snapshot(st.get("cat_windows")),
            "saved_at": time.time(),
        }
    for key, st in list(globals().get("_drpy_browse", {}).items()):
        if not isinstance(st, dict) or not st.get("titles"):
            continue
        streams[f"drpy:{key}"] = {
            "kind": "drpy", "source_id": key,
            "titles": [_title_snapshot_dict(t) for t in st["titles"]],
            "cats": _cats_snapshot(st.get("cats")),
            "exhausted": bool(st.get("exhausted")),
            "cat_windows": _cat_windows_snapshot(st.get("cat_windows")),
            "saved_at": time.time(),
        }
    return streams


def save_standalone_snapshot_now() -> int:
    """立即落盘当前独立库流（关停钩子/测试用）；返回字节数。"""
    try:
        streams = _collect_snapshot_streams()
        if not streams:
            return 0
        n = _snapshot.save_streams(streams)
        if n:
            _log.info("standalone snapshot saved: sources=%d bytes=%d",
                      len(streams), n)
        return n
    except (OSError, ValueError, TypeError, RuntimeError):
        _log.debug("standalone snapshot save failed", exc_info=True)
        return 0


def _schedule_snapshot_save() -> None:
    """合并调度落盘：连续翻页只排一次，3 秒后写（不在首屏路径）。"""
    global _snapshot_save_handle
    if not _snapshot.enabled():
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        _log.debug("snapshot save schedule without loop")
        return
    if _snapshot_save_handle is not None:
        handle_loop, _handle = _snapshot_save_handle
        if handle_loop is loop and not loop.is_closed():
            return  # 已有待写合并
        _snapshot_save_handle = None  # 旧循环残留句柄作废

    def _fire():
        global _snapshot_save_handle
        _snapshot_save_handle = None
        # 真机日志：快照落盘（收集+序列化+fsync）同步跑在事件循环，
        # saved 日志后紧跟 loop lag 3.5-4.4s。移线程池执行。
        try:
            loop.create_task(asyncio.to_thread(
                save_standalone_snapshot_now),
                name="standalone-snapshot-save")
        except RuntimeError:
            _log.debug("snapshot save fire without loop", exc_info=True)

    _snapshot_save_handle = (loop, loop.call_later(
        _SNAPSHOT_SAVE_DELAY, _fire))


def _ensure_snapshot_loaded() -> int:
    """进程内只恢复一次：快照条目进深翻状态，首屏直读不打源站。

    已有内存状态的源不覆盖（恢复只填空位）；恢复源打 restored
    标记与 saved_at，窗口路径据此后台刷新 home。返回恢复源数。
    """
    global _snapshot_loaded
    if _snapshot_loaded:
        return 0
    _snapshot_loaded = True
    try:
        streams = _snapshot.load_streams()
    except (OSError, ValueError, TypeError, RuntimeError):
        _log.debug("standalone snapshot load failed", exc_info=True)
        return 0
    restored = 0
    now_mono = time.monotonic()
    for key, stream in streams.items():
        kind = str(stream.get("kind") or "")
        sid = str(stream.get("source_id") or key.split(":", 1)[-1])
        titles = [t for t in (_title_from_snapshot_dict(r, sid)
                              for r in stream.get("titles") or []) if t]
        if not titles:
            continue
        age = max(0.0, time.time() - float(stream.get("saved_at") or 0))
        cats = _cats_restore(stream.get("cats"))
        if kind == "idj" and sid not in _idj_deep:
            pending = [t for t in (
                _title_from_snapshot_dict(r, sid)
                for r in stream.get("pending") or []) if t]
            _idj_deep[sid] = {
                "titles": titles, "pending": pending,
                "seen": {_idj_title_key(t) for t in titles + pending},
                "cats": cats, "exhausted": bool(stream.get("exhausted")),
                "fut": None, "built_at": now_mono - age,
                "restored": True, "restored_saved_at": stream.get(
                    "saved_at"),
                "cat_windows": _cat_windows_restore(
                    stream.get("cat_windows"), sid),
            }
            if sid not in _idj_home_cache:
                _idj_home_cache[sid] = _IdjHomeCacheEntry(
                    titles[:200], now_mono - age, fut=None,
                    categories=[{"id": c["id"], "name": c.get("name", "")}
                                for c in cats],
                    has_more=not stream.get("exhausted"))
            restored += 1
        elif kind == "drpy" and "_drpy_browse" in globals() \
                and sid not in _drpy_browse:
            _drpy_browse[sid] = {
                "titles": titles,
                "seen": {t.vod_id for t in titles},
                "cats": cats, "built_at": now_mono - age,
                "fut": None, "fill_fut": None,
                "exhausted": bool(stream.get("exhausted")),
                "exhausted_at": now_mono if stream.get(
                    "exhausted") else 0.0,
                "failed_at": 0.0, "home_fails": 0,
                "restored": True,
                "restored_saved_at": stream.get("saved_at"),
                "cat_windows": _cat_windows_restore(
                    stream.get("cat_windows"), sid),
            }
            restored += 1
    if restored:
        _log.info("standalone snapshot restored: sources=%d", restored)
    return restored


def standalone_prefetch_info() -> dict:
    """预取/快照计数（管理状态/诊断用，不含任何条目内容）。"""
    return {"detail": _detail_prefetch.info(),
            "snapshot": _snapshot.info(),
            "snapshot_loaded": _snapshot_loaded}


# ---- detail 后补：判定 / 拉取 / 合并入库 ----

_CN_DIGITS = {"零": 0, "一": 1, "二": 2, "两": 2, "三": 3, "四": 4,
              "五": 5, "六": 6, "七": 7, "八": 8, "九": 9}


def _cn_ep_number(text: str) -> int:
    section, number = 0, 0
    for ch in text or "":
        if ch in _CN_DIGITS:
            number = _CN_DIGITS[ch]
        elif ch == "十":
            section += (number or 1) * 10
            number = 0
        elif ch == "百":
            section += (number or 1) * 100
            number = 0
        else:
            return 0
    return section + number


def _remarks_ep_count(remarks: str) -> int:
    """remarks 里的集数信号：更新至20集/全40集/第12话/共8期/二十集。"""
    text = remarks or ""
    nums = [int(n) for n in re.findall(
        r"(\d{1,4})\s*[集话期回]", text)]
    nums += [_cn_ep_number(n) for n in re.findall(
        r"([零一二两三四五六七八九十百]{1,5})\s*[集话期回]", text)]
    return max(nums) if nums else 0


# 剧集类型词（与 inject._TV_TYPE_WORDS 同口径并放宽真人秀/纪录等
# 连载形态；providers 不能 import inject，词表在此独立维护）。
_TV_DETAIL_WORDS = ("电视剧", "连续剧", "日剧", "韩剧", "美剧", "英剧",
                    "泰剧", "国剧", "国产剧", "日本剧", "韩国剧", "欧美剧",
                    "海外剧", "港台", "动漫", "番剧", "动画", "日漫",
                    "国漫", "美漫", "综艺", "真人秀", "剧集", "短剧",
                    "漫剧")
# detail 已加载后多久内不重复补（连载剧 remarks 集数超过已补集数
# 且过了这个窗口才允许再补，防每次打开详情都打源站）。
_DETAIL_RELOAD_AFTER_S = 6 * 3600


def brief_max_eps(lines) -> int:
    """单条线路最大集数（多线平行资源不能跨线求和，issue#25 P0-2）。"""
    if not isinstance(lines, dict):
        return 0
    return max((sum(1 for e in (v or []) if ep_is_playable(e))
                for v in lines.values()), default=0)


def title_needs_detail(item) -> bool:
    """条目是否值得补 detail（占位集/无选集/集数不足应有多集）。

    OnlineTitle 与 brief dict 同判。集数口径取单线最大集数而非
    跨线求和：聚合 brief 多线各 1 集时求和会误判「已有多集」
    不补 detail，选集墙只剩第 1 集（issue#25 P0-2）。电影单集、
    已加载 detail 且集数与 remarks 相符时不补，避免无谓打源站。
    """
    if isinstance(item, dict):
        loc = item.get("locator") or {}
        lines = item.get("lines") or {}
        remarks = str(item.get("remarks") or "")
        type_name = str(item.get("type_name") or "")
    else:
        loc = getattr(item, "locator", None) or {}
        lines = item.sources or {}
        remarks = str(item.remarks or "")
        type_name = str(item.type_name or "")
    if loc.get("kind") in ("t4", "zhibo"):
        return False  # 各自有详情链，不走 CMS/script detail 补集
    eps = brief_max_eps(lines)
    want = _remarks_ep_count(remarks)
    loaded = loc.get("loaded_at")
    if loaded:
        # 已补过：连载更新（remarks 集数已超过已补集数）且距上次
        # 补集够久才再补；loaded_at=1 是旧标记（无时间），remarks
        # 明显超过时允许补一次，补完写真实时间戳后进入窗口纪律。
        try:
            loaded_ts = float(loaded)
        except (TypeError, ValueError):
            loaded_ts = 1.0
        if want > eps and (loaded_ts <= 1
                           or time.time() - loaded_ts
                           >= _DETAIL_RELOAD_AFTER_S):
            return True
        return False
    if loc.get("kind") in ("idj", "drpy"):
        return True
    if eps == 0:
        return True
    if want > eps:
        return True
    if eps <= 1 and any(w in type_name for w in ("电影", "影片")) \
            and "动画剧" not in type_name:
        return False  # 动画电影/剧情片单集是正片，不误补
    if eps <= 1 and any(w in type_name for w in _TV_DETAIL_WORDS):
        return True
    if eps <= 1 and any(w in remarks for w in
                        ("更新至", "更新到", "连载", "更新中")):
        return True
    return False


async def fetch_title_detail(source: dict, vod_id: str,
                             timeout: float = 15.0):
    """按源类型拉一条 detail -> OnlineTitle|None（不入库）。

    CMS 走 MacCMS 标准 ac=detail&ids=<vod_id>（vod_play_url 全选集）；
    idj/drpy 走 sidecar detail。t4/zhibo/网盘不走此路（各自有链）。
    """
    vod_id = str(vod_id or "").strip()
    if not vod_id or not source:
        return None
    if features.hongguo_source_blocked(source) \
            or features.pyspider_source_blocked(source):
        return None
    kind = str(source.get("kind") or "")
    if kind == "dblib":
        import dblib as _dblib
        return await asyncio.to_thread(_dblib.detail, source, vod_id)
    if kind == "poolcat":
        import sourcepool as _pool
        from config import config as _cfg
        return await _pool.cat_lib_detail(_cfg, source, vod_id)
    if kind == "idj":
        import idj as _idjmod
        fut = netutil.spawn_blocking_source(
            lambda: _idjmod.detail(source, vod_id), name="idj-detail")
        res = await asyncio.wait_for(asyncio.shield(fut), timeout=timeout)
        if isinstance(res, dict) and "result" in res \
                and "lines" not in res:
            res = res.get("result")
        title = _idj_map_detail(source, res, fallback_id=vod_id)
        return title if title and title.sources else None
    if kind == "drpy" or source.get("drpy"):
        title = await drpy_detail_title(source, vod_id, timeout=timeout)
        return title if title and title.sources else None
    if kind in ("t4", "zhibo") or source.get("pansou") \
            or source.get("xsrc"):
        return None
    api = str(source.get("api") or "")
    if not api.startswith("http"):
        return None
    base = api.split("/at/json")[0].split("/at/xml")[0].split("?")[0]
    # 响应体上限：detail 一条正常几十 KB，异常源站回超大 JSON/XML
    # 不能把内存打爆（预取/懒加载都在后台/详情路径上）。
    _cap = 16 * 1024 * 1024
    async with netutil.async_client(timeout=timeout) as client:
        async with client.stream(
                "GET", base, params={"ac": "detail", "ids": vod_id},
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=timeout) as r:
            r.raise_for_status()
            chunks, total = [], 0
            async for chunk in r.aiter_bytes():
                total += len(chunk)
                if total > _cap:
                    raise ValueError("cms detail response too large")
                chunks.append(chunk)
            text = b"".join(chunks).decode(
                r.encoding or "utf-8", errors="replace")
    if _is_xml_api(api) or text.lstrip().startswith("<"):
        data = parse_cms_xml(text) or {}
    else:
        import json as _json
        data = _json.loads(text)
    rows = data.get("list") if isinstance(data, dict) else None
    if not isinstance(rows, list) or not rows:
        return None
    row = next((x for x in rows if isinstance(x, dict)
                and str(x.get("vod_id")) == vod_id), rows[0])
    if not isinstance(row, dict):
        return None
    title = _map_vod(row, source)
    if not title or not title.title or not title.sources:
        return None
    if str(title.vod_id) != vod_id:
        title.vod_id = vod_id
    return title


def _apply_detail(orig, detail, guid: str = "") -> bool:
    """detail 合并进原条目对象与 store brief（不丢其他源线路）。

    与详情打开路径 _merge_idj_detail 同口径：本源旧线路（占位集）
    换成真实选集，其他源线路保留；catalog_* 归属字段保留，
    libfilter 不因补 detail 串库。同步函数，调用方放线程池。
    """
    if detail is None or not detail.sources:
        return False
    if orig is not None and not isinstance(orig, dict):
        orig.sources = detail.sources
        loc = dict(orig.locator or {})
        loc.update(detail.locator or {})
        loc["loaded_at"] = int(time.time())
        orig.locator = loc
        for f in ("overview", "poster", "actor", "director", "remarks",
                  "year", "area", "score"):
            if not getattr(orig, f, "") and getattr(detail, f, ""):
                setattr(orig, f, getattr(detail, f))
        if detail.duration and not orig.duration:
            orig.duration = detail.duration
    try:
        import inject as _inj
        from store import make_guid, store as _store
    except (ImportError, AttributeError):
        _log.debug("apply detail store import failed", exc_info=True)
        return orig is not None
    og = guid or make_guid(detail)
    old = _store.get_title_by_guid(og) or {}
    brief = _inj.brief_of(detail)
    brief["guid"] = og
    provider = str(detail.provider or "")
    # 线路键形态跟旧 brief 走：聚合 brief 是 provider::线名，detail
    # 线也带同一前缀替换本源旧线；单源 brief 是裸线名。旧实现 CMS
    # detail 一律裸线名并入聚合 brief，留下 1 集旧线 + 全集新线
    # 两条同源重复线（issue#25 P0-1 关联）。
    prefix = (detail.locator or {}).get("kind") in ("idj", "drpy") \
        or any("::" in str(k) for k in (old.get("lines") or {}))
    detail_keys = {f"{provider}::{name}" if prefix else name
                   for name in brief["lines"]}
    merged: dict[str, list] = {}
    for key, eps in (old.get("lines") or {}).items():
        eps = eps or []
        if eps and all(isinstance(e, dict) and str(
                e.get("play_from") or "").split(":", 1)[0] == provider
                for e in eps):
            continue  # 本源旧线路（占位/单集），由 detail 替换
        if str(key) in detail_keys:
            continue  # 本源同名线由 detail 全选集替换
        merged[str(key)] = eps
    for name, eps in brief["lines"].items():
        merged[f"{provider}::{name}" if prefix else name] = eps
    brief["lines"] = merged
    # locator 必须落 store brief 且带 loaded_at：CMS detail 的
    # locator 为空，旧实现只更新 orig dict，store brief 永远
    # 「未加载」，每次打开详情都重复打源站补 detail。
    loc = dict(old.get("locator") or {})
    if isinstance(orig, dict):
        loc.update(orig.get("locator") or {})
    loc.update(detail.locator or {})
    loc["loaded_at"] = int(time.time())
    brief["locator"] = loc
    if old.get("online_id"):
        brief["online_id"] = old["online_id"]
    if isinstance(orig, dict):
        orig["lines"] = merged
        orig["locator"] = dict(loc)
    for f in ("catalog_cat", "catalog_scope", "catalog_source",
              "catalog_route", "ep_durations"):
        if old.get(f) and not brief.get(f):
            brief[f] = old[f]
    cands = list(brief.get("poster_candidates") or [])
    for c in old.get("poster_candidates") or []:
        if c not in cands:
            cands.append(c)
    if len(cands) > 1:
        brief["poster_candidates"] = cands[:4]
    if old.get("type_name") and not brief.get("type_name"):
        brief["type_name"] = old["type_name"]
    _store.remember_merged([brief])
    return True


# ---- 详情/季/集同步懒加载（issue#25 P0-1）----
# CMS brief 集数不足时详情/季/集路由同步补 detail（与 idj 同款
# 有界等待），不再只靠后台预取——聚合搜索/分类库不排预取时
# 选集墙恒只有 brief 里的 1 集。单飞 + 失败退避：源站挂时
# 不让每次打开详情都等满超时；超时后后台任务继续，下次命中。
_DETAIL_LAZY_FUT: dict[str, "asyncio.Future"] = {}
_DETAIL_LAZY_FAIL: dict[str, float] = {}
_DETAIL_LAZY_BACKOFF_S = 30.0


def _detail_candidates(brief: dict, sources) -> list[tuple[dict, str]]:
    """brief -> [(source, vod_id)] CMS 候选（聚合 origins 优先序）。

    聚合合并时各源 vod_id 记在 locator.origins（见 aggregate_search
    / catalog_dense 合并处）；无 origins 的存量 brief 回退
    online_id 的 provider:vod_id。只认标准 CMS 源（api http 且
    非 t4/zhibo/dblib/idj/drpy/网盘/xsrc），脚本源走各自懒加载。
    """
    by_id = {}
    for s in sources or []:
        if isinstance(s, dict) and s.get("id"):
            by_id[str(s["id"])] = s
    wanted: list[tuple[str, str]] = []
    loc = brief.get("locator") or {}
    for o in loc.get("origins") or []:
        if isinstance(o, dict):
            wanted.append((str(o.get("source_id") or ""),
                           str(o.get("vod_id") or "")))
    oid = str(brief.get("online_id") or "")
    if ":" in oid:
        wanted.append(tuple(oid.split(":", 1)))
    if loc.get("source_id") and loc.get("vod_id"):
        wanted.append((str(loc["source_id"]), str(loc["vod_id"])))
    out: list[tuple[dict, str]] = []
    seen: set[tuple[str, str]] = set()
    for sid, vid in wanted:
        if not sid or not vid or (sid, vid) in seen:
            continue
        seen.add((sid, vid))
        src = by_id.get(sid)
        if not src or not src.get("enabled", True):
            continue
        kind = str(src.get("kind") or "")
        if kind in ("t4", "zhibo", "dblib", "idj", "drpy") \
                or src.get("drpy") or src.get("pansou") \
                or src.get("xsrc"):
            continue
        if kind != "poolcat" and not str(
                src.get("api") or "").startswith("http"):
            continue
        out.append((src, vid))
    return out[:3]


def _same_title(a: str, b: str) -> bool:
    def norm(s):
        return re.sub(r"[\s·・:：,，.。!！?？'’\"\-—_()（）\[\]【】]+",
                      "", str(s or "").lower())
    na, nb = norm(a), norm(b)
    return bool(na and nb and (na == nb or na in nb or nb in na))


async def _ensure_brief_detail_once(brief: dict, sources,
                                    timeout: float) -> bool:
    guid = str(brief.get("guid") or "")
    before = brief_max_eps(brief.get("lines") or {})
    want = _remarks_ep_count(str(brief.get("remarks") or ""))
    improved = False
    for src, vid in _detail_candidates(brief, sources):
        try:
            detail = await fetch_title_detail(
                src, vid, timeout=max(1.0, timeout))
        except (httpx.HTTPError, OSError, ValueError, RuntimeError,
                TypeError, KeyError):
            _log.debug("cms detail lazy fetch failed: %s/%s",
                       src.get("id"), vid, exc_info=True)
            continue
        if detail is None or not detail.sources:
            continue
        if brief.get("title") and not _same_title(
                str(brief["title"]), detail.title):
            continue  # vod_id 被源站复用/串片，不把别片选集并进来
        got = brief_max_eps(detail.sources)
        if got < before:
            continue  # detail 还不如 brief，不覆盖、不标记已加载
        try:
            ok = await asyncio.to_thread(
                _apply_detail, brief, detail, guid)
        except (OSError, ValueError, RuntimeError, TypeError,
                KeyError, AttributeError):
            _log.debug("cms detail lazy apply failed: %s/%s",
                       src.get("id"), vid, exc_info=True)
            continue
        if ok:
            improved = True
            before = max(before, got)
            if not want or before >= want:
                break
    return improved


async def ensure_brief_detail(brief: dict, sources, *,
                              timeout: float = 6.0) -> bool:
    """CMS brief 集数不足时同步补 detail（有界等待，单飞+退避）。

    返回是否补到更全选集。等待超时不取消后台任务（shield），
    调用方先用现有 brief 渲染，下次打开命中已补结果。
    """
    if not isinstance(brief, dict) or not title_needs_detail(brief):
        return False
    if not _detail_candidates(brief, sources):
        return False
    guid = str(brief.get("guid") or brief.get("online_id") or "")
    if not guid:
        return False
    now = time.monotonic()
    fut = _DETAIL_LAZY_FUT.get(guid)
    if fut is None or fut.done():
        if now - _DETAIL_LAZY_FAIL.get(guid, 0.0) \
                < _DETAIL_LAZY_BACKOFF_S and guid in _DETAIL_LAZY_FAIL:
            return False
        fut = asyncio.ensure_future(
            _ensure_brief_detail_once(brief, sources, timeout))
        _DETAIL_LAZY_FUT[guid] = fut

        def _cleanup(done, _guid=guid):
            if _DETAIL_LAZY_FUT.get(_guid) is done:
                _DETAIL_LAZY_FUT.pop(_guid, None)
            if done.cancelled() or done.exception() is not None \
                    or not done.result():
                _DETAIL_LAZY_FAIL[_guid] = time.monotonic()
                if len(_DETAIL_LAZY_FAIL) > 512:
                    for old in list(_DETAIL_LAZY_FAIL)[:256]:
                        _DETAIL_LAZY_FAIL.pop(old, None)
            else:
                _DETAIL_LAZY_FAIL.pop(_guid, None)

        fut.add_done_callback(_cleanup)
    try:
        return bool(await asyncio.wait_for(
            asyncio.shield(fut), timeout=max(0.1, timeout) + 2))
    except (asyncio.TimeoutError, TimeoutError, RuntimeError,
            OSError, ValueError, TypeError, KeyError):
        _log.debug("cms detail lazy join pending: guid=%s",
                   guid, exc_info=True)
        return False


def schedule_detail_prefetch(source: dict, items, *,
                             kind: str = "detail",
                             limit: int = _DETAIL_PREFETCH_LIMIT) -> int:
    """首屏窗口条目后台补 detail：立即返回排入数，不阻塞首屏。

    items 为 OnlineTitle 或 brief dict 列表；只补 title_needs_detail
    的前 limit 条。源被删（generation 变化）后在飞任务不再回写。
    """
    if not source or not items:
        return 0
    sid = str(source.get("id") or "")
    gen = _standalone_generation(sid)
    jobs = []
    for item in items:
        if len(jobs) >= max(0, int(limit)):
            break
        if not title_needs_detail(item):
            continue
        if isinstance(item, dict):
            loc = item.get("locator") or {}
            vod_id = str(loc.get("vod_id") or "")
            if not vod_id:
                _p, _, vod_id = str(
                    item.get("online_id") or "").partition(":")
            guid = str(item.get("guid") or "")
            orig = item  # brief dict 原地更新选集，窗口缓存同步变热
        else:
            vod_id = str(item.vod_id or "")
            guid = ""
            orig = item
        if not vod_id:
            continue

        def _factory(vod_id=vod_id, guid=guid, orig=orig):
            async def _one():
                if not _standalone_gen_ok(sid, gen):
                    return False
                detail = await fetch_title_detail(source, vod_id)
                if detail is None or not _standalone_gen_ok(sid, gen):
                    return False
                return await asyncio.to_thread(
                    _apply_detail, orig, detail, guid)
            return _one()

        jobs.append((f"{sid}:{vod_id}", _factory))
    return _detail_prefetch.schedule(jobs, kind=kind)


def schedule_hot_detail_prewarm(briefs, sources, *,
                                limit: int = _HOT_DETAIL_PREFETCH_LIMIT
                                ) -> int:
    """热门/榜单条目后台预热 detail：按 brief 的 online_id 找源补选集。

    只补缺选集的条目（已有全选集跳过）；sources 为源 dict 列表或
    {id: source}。榜单（豆瓣）条目无 online_id/源，不在此路——
    那条链由 chart_bind 绑定预热负责。
    """
    if not briefs:
        return 0
    by_id = sources if isinstance(sources, dict) else {
        str(s.get("id") or ""): s for s in sources or []
        if isinstance(s, dict)}
    per_source: dict[str, list] = {}
    total = 0
    for brief in briefs:
        if total >= max(0, int(limit)):
            break
        if not isinstance(brief, dict) or not title_needs_detail(brief):
            continue
        loc = brief.get("locator") or {}
        sid = str(loc.get("source_id") or "")
        if not sid:
            sid = str(brief.get("online_id") or "").partition(":")[0]
        if sid and sid in by_id:
            per_source.setdefault(sid, []).append(brief)
            total += 1
    queued = 0
    for sid, rows in per_source.items():
        queued += schedule_detail_prefetch(
            by_id[sid], rows, kind="hot", limit=len(rows))
    return queued


# ---- 按分类取窗（indie/URL 导入预留接口） ----

def _script_cat_state(source: dict):
    """脚本源分类缓存状态（只读内存/快照，绝不打 sidecar）。

    返回 (categories, deep_state)：categories 为 home 分类表
    [{id, name}]（idj 取 home 缓存，drpy 取浏览状态）；非脚本源
    或缓存未就绪返回 ([], None)。快照恢复只填空位、进程内一次，
    故分类卡在重启后可凭快照分类表直接建卡，不等 home 预暖。
    """
    kind = str(source.get("kind") or "")
    _ensure_snapshot_loaded()
    if kind == "idj":
        key = _idj_home_cache_key(source)
        entry = _idj_home_cache.get(key)
        cats = list(entry.categories or []) if entry is not None else []
        return cats, _idj_deep.get(key)
    if kind == "drpy" or source.get("drpy"):
        browse = globals().get("_drpy_browse") or {}
        st = browse.get(_drpy_key(source)) \
            if "_drpy_key" in globals() else None
        return list((st or {}).get("cats") or []), st
    return [], None


def standalone_cached_categories(source: dict,
                                 include_windows: bool = False
                                 ) -> list[dict]:
    """脚本源已缓存的原生分类表 [{id, name}]（非阻塞，空表回 []）。

    按分类建库的候选/命名/guid 反查共用：缓存为空时调用方保持
    混合卡并点火预暖，下次刷新分类表就绪后才拆卡，混合卡不消失。
    include_windows=True 时并入已取过窗的分类（旧卡 guid 反查用，
    分类表已变也不让已打开的分类库变孤儿）；候选建卡只认当前
    分类表，不传。空 id（drpy 无分类兜底「全部」）不算分类。
    """
    try:
        cats, st = _script_cat_state(source)
    except (AttributeError, TypeError, ValueError, KeyError,
            OSError, RuntimeError):
        _log.debug("standalone_cached_categories failed: %s",
                   source.get("id"), exc_info=True)
        return []
    rows = list(cats)
    if st is not None:
        rows += list(st.get("cats") or [])
        if include_windows:
            for cid, win in (st.get("cat_windows") or {}).items():
                if isinstance(win, dict):
                    rows.append({"id": cid,
                                 "name": (win.get("cat") or {}).get(
                                     "name", "")})
    out: list[dict] = []
    by_id: dict[str, dict] = {}
    for c in rows:
        if not isinstance(c, dict):
            continue
        cid = str(c.get("id") or "")
        if not cid:
            continue
        name = str(c.get("name") or "")
        prev = by_id.get(cid)
        if prev is None:
            prev = {"id": cid, "name": name or cid}
            by_id[cid] = prev
            out.append(prev)
        elif name and prev["name"] == cid:
            prev["name"] = name
    return out


def _standalone_cat_cached_titles(source: dict, cat: str):
    """某分类已缓存条目 (titles, exhausted, known)：只读不取数。

    优先单分类窗累积；窗未建时用整库流里带 cat_id 标记的条目
    （home 条目无标记不猜归属）。known 表示分类表/窗里确有该类。
    """
    cat = str(cat or "")
    if not cat:
        return [], True, False
    try:
        cats, st = _script_cat_state(source)
    except (AttributeError, TypeError, ValueError, KeyError,
            OSError, RuntimeError):
        _log.debug("standalone cat cached titles failed: %s",
                   source.get("id"), exc_info=True)
        return [], False, False
    known = any(str(c.get("id") or "") == cat
                for c in cats if isinstance(c, dict))
    if st is None:
        return [], False, known
    known = known or any(str(c.get("id") or "") == cat
                         for c in st.get("cats") or []
                         if isinstance(c, dict))
    win = (st.get("cat_windows") or {}).get(cat)
    if isinstance(win, dict):
        return (list(win.get("titles") or []),
                bool(win.get("exhausted")), True)
    titles = [t for t in st.get("titles") or []
              if str((getattr(t, "locator", None) or {}).get(
                  "cat_id") or "") == cat]
    return titles, False, known


def standalone_cached_cat_window(source: dict, cat: str, offset: int,
                                 limit: int):
    """分类窗超时降级：已缓存条目切片 + total（只读不取数）。

    total 口径同 standalone_window_cat：翻完精确，未翻完给下一页
    地平线（分类确知存在时），客户端可继续滚动、后台窗继续补。
    """
    offset = max(0, int(offset))
    limit = max(1, int(limit))
    titles, exhausted, known = _standalone_cat_cached_titles(source, cat)
    have = len(titles)
    if exhausted or not known:
        total = have
    else:
        total = max(have, offset + 2 * limit)
    return titles[offset:offset + limit], total


def standalone_cached_cat_count(source: dict, cat: str) -> int:
    """分类已物化条数（sum/详情计数用，不触发取数、不报地平线）。"""
    titles, _exhausted, _known = _standalone_cat_cached_titles(source, cat)
    return len(titles)


def standalone_cached_cat_posters(source: dict, cat: str,
                                  limit: int = 8) -> list[str]:
    """分类卡海报：只取该分类已缓存条目的海报，不串混合流海报。"""
    titles, _exhausted, _known = _standalone_cat_cached_titles(source, cat)
    out: list[str] = []
    for t in titles:
        poster = str(getattr(t, "poster", "") or "")
        if poster and poster not in out:
            out.append(poster)
            if len(out) >= limit:
                break
    return out


async def _cat_fill(source: dict, win: dict, need: int,
                    fetch_page) -> dict:
    """单分类深翻一截：fetch_page(cat_id, page)->(titles, done)。

    单飞、失败退避（_deep_note_failure，不置 done/exhausted）、
    成功空页才 exhausted；与整库深翻同纪律。
    """
    if len(win["titles"]) >= need or win.get("exhausted"):
        return win
    fut = win.get("fut")
    if fut is not None and not fut.done():
        try:
            await asyncio.wait_for(asyncio.shield(fut), timeout=30)
        except asyncio.CancelledError:
            if asyncio.current_task() is not None \
                    and asyncio.current_task().cancelling():
                raise
            _log.debug("cat fill join cancelled: %s", source.get("id"))
            return win
        except (OSError, RuntimeError, ValueError, TimeoutError):
            _log.debug("cat fill join failed: %s", source.get("id"),
                       exc_info=True)
        return await _cat_fill(source, win, need, fetch_page) \
            if len(win["titles"]) < need \
            and not win.get("exhausted") else win
    sid = str(source.get("id") or "")
    gen = _standalone_generation(sid)

    async def _run():
        cat = win["cat"]
        while len(win["titles"]) < need and not win.get("exhausted"):
            if not _standalone_gen_ok(sid, gen):
                return win
            if cat.get("done") or cat.get("page", 1) > 50:
                cat["done"] = True
                win["exhausted"] = True
                break
            if not _deep_cat_ready(cat):
                break  # 退避未到期：先回已累积，到期后同页重试
            await asyncio.sleep(0)
            page = int(cat.get("page") or 1)
            try:
                titles, done = await fetch_page(str(cat.get("id") or ""),
                                               page)
            except (OSError, RuntimeError, ValueError, TypeError,
                    TimeoutError) as exc:
                if not _standalone_gen_ok(sid, gen):
                    return win
                delay = _deep_note_failure(cat, exc)
                _log.warning(
                    "cat window fill failed: source=%s cat=%s pg=%s "
                    "retry_in=%.0fs err=%s", sid, cat.get("id"), page,
                    delay, type(exc).__name__)
                break
            if not _standalone_gen_ok(sid, gen):
                return win
            _deep_note_success(cat)
            cat["inflight"] = None
            cat["page"] = page + 1
            added = 0
            for t in titles or []:
                if not t or not t.title or not t.vod_id:
                    continue
                k = _idj_title_key(t)
                if k in win["seen"]:
                    continue
                win["seen"].add(k)
                win["titles"].append(t)
                added += 1
            if done or not titles:
                cat["done"] = True
                win["exhausted"] = True
            elif added == 0 and page > 1:
                # 整页重复：插件忽略 page/分类，停翻不无限打源站。
                cat["done"] = True
                win["exhausted"] = True
        return win

    fut = _spawn_standalone(_run(), source_id=sid, kind="fill",
                            name="cat-window-fill")
    if fut is None:
        return win
    win["fut"] = fut
    try:
        return await fut
    finally:
        if win.get("fut") is fut:
            win["fut"] = None


async def standalone_window_cat(source: dict, cat, offset: int,
                                limit: int, wait: float = 6.0):
    """按分类取独立库窗口：返回 (list[OnlineTitle], total)。

    cat 语义按源类型：
    - None/""：整库交错流（等价 idj/drpy_standalone_window，
      CMS 等价 catalog.standalone_window）；
    - idj/drpy：源站原生分类 id（home categories 的 id），单分类
      深翻累积（游标/exhausted 进快照），total 翻完精确、未翻完
      给下一页地平线；
    - CMS：catalog 大类名（movie/tv/anime/.../福利类），走
      catalog.standalone_window_cat 的 brief 窗口并转 OnlineTitle。
    等待有界：超时先回已累积，深翻后台继续（单飞）。
    """
    offset = max(0, int(offset))
    limit = max(1, int(limit))
    cat = "" if cat is None else str(cat)
    _ensure_snapshot_loaded()
    _detail_prefetch.note_foreground()
    kind = str(source.get("kind") or "")
    if kind == "dblib":
        import dblib as _dblib
        return await asyncio.to_thread(
            _dblib.window, source, offset, limit, category=cat)
    if kind == "poolcat":
        # 源池聚合分流库：当前池该分类本地分页，不联网
        import sourcepool as _pool
        return await asyncio.to_thread(
            _pool.cat_lib_window, source, offset, limit)
    if not cat:
        if kind == "idj":
            return await idj_standalone_window(source, offset, limit,
                                               wait=wait)
        if kind == "drpy" or source.get("drpy"):
            return await drpy_standalone_window(source, offset, limit,
                                                wait=wait)
        from catalog import catalog as _catalog
        briefs, total = await _catalog.standalone_window(
            str(source.get("id") or ""), offset, limit)
        return [t for t in (_title_from_snapshot_dict(
            b, str(source.get("id") or "")) for b in briefs) if t], total
    if kind not in ("idj", "drpy") and not source.get("drpy"):
        from catalog import catalog as _catalog
        briefs, total = await _catalog.standalone_window_cat(
            str(source.get("id") or ""), cat, offset, limit)
        return [t for t in (_title_from_snapshot_dict(
            b, str(source.get("id") or "")) for b in briefs) if t], total
    # idj/drpy 单分类流
    if kind == "idj":
        st = _idj_deep.get(_idj_home_cache_key(source))
        if st is None:
            entry = _idj_home_cache.get(_idj_home_cache_key(source))
            if entry is None:
                await idj_home_quick(source, limit=200, wait=wait)
                st = _idj_deep_state(source)
                entry = _idj_home_cache.get(
                    _idj_home_cache_key(source))
            if st is None and entry is not None:
                # home 条目为空但分类表已知：单分类流可直接深翻，
                # 不因 home 首屏空就整库无数据。
                titles = list(entry.titles or [])
                st = {"titles": titles,
                      "seen": {_idj_title_key(t) for t in titles},
                      "cats": [_deep_cat_init({
                          "id": c["id"], "name": c.get("name", ""),
                          "page": 1, "done": False})
                          for c in entry.categories or []],
                      "exhausted": False, "fut": None,
                      "built_at": entry.built_at}
                _idj_deep[_idj_home_cache_key(source)] = st
        if st is None:
            return [], 0

        async def fetch_page(cat_id, page):
            import idj as _idjmod
            fut = netutil.spawn_blocking_source(
                lambda: _idjmod.category(source, cat_id, page, None,
                                         timeout=12.0),
                name="idj-category-cat")
            res = await asyncio.wait_for(asyncio.shield(fut), timeout=13)
            rows = (res.get("items") or []) if isinstance(res, dict) \
                else (res or [])
            titles = [t for t in (_idj_map_item(source, r)
                                  for r in rows
                                  if isinstance(rows, list)) if t]
            done = not rows or (isinstance(res, dict)
                                and res.get("hasMore") is False)
            return titles, done
    else:
        st = await _drpy_ensure_home(source, wait=wait)
        cat_name = next((str(c.get("name") or "") for c in st.get(
            "cats") or [] if str(c.get("id")) == cat), "")

        async def fetch_page(cat_id, page):
            import drpy as _mod
            site = _drpy_site(source)
            res = await _drpy_call(
                lambda: _mod.category(site, cat_id, page),
                "drpy-category-cat", 15)
            rows = _drpy_rows(res)
            titles = []
            for r in rows:
                t = _drpy_map_item(
                    source, r,
                    type_name="" if cat_name == "全部" else cat_name)
                if t.title and t.vod_id:
                    titles.append(t)
            pc = _drpy_pagecount(res)
            return titles, (not rows
                            or (pc is not None and page >= pc))
    windows = st.setdefault("cat_windows", {})
    win = windows.get(cat)
    if win is None:
        cat_row = next((dict(c) for c in st.get("cats") or []
                        if str(c.get("id")) == cat), None)
        win = {"titles": [], "seen": set(),
               "cat": _deep_cat_init(cat_row or {
                   "id": cat, "page": 1, "done": False}),
               "exhausted": False, "fut": None}
        # 整库流里已带 cat 标记的条目先并入（home 条目无标记不猜）。
        for t in st.get("titles") or []:
            if str((t.locator or {}).get("cat_id") or "") == cat:
                k = _idj_title_key(t)
                if k not in win["seen"]:
                    win["seen"].add(k)
                    win["titles"].append(t)
        windows[cat] = win
    need = offset + limit
    if len(win["titles"]) < need and not win.get("exhausted"):
        task = _spawn_standalone(
            _cat_fill(source, win, need + limit, fetch_page),
            source_id=str(source.get("id") or ""), kind="window",
            name="cat-window")
        if task is not None:
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=wait)
            except asyncio.CancelledError:
                if asyncio.current_task() is not None \
                        and asyncio.current_task().cancelling():
                    raise
                _log.debug("cat window wait cancelled: %s",
                           source.get("id"))
            except (OSError, RuntimeError, ValueError, TimeoutError):
                _log.debug("cat window wait: %s", source.get("id"),
                           exc_info=True)
    rows = list(win["titles"][offset:need])
    have = len(win["titles"])
    total = have if win.get("exhausted") else max(have, need + limit)
    schedule_detail_prefetch(source, rows)
    _schedule_snapshot_save()
    return rows, total


# ---------------- zhibo 直播频道（隔离独立库） ----------------
# titles 版本缓存：键含直播数据版本/订阅指纹/enabled/hide_dead/
# categories/全局UA/direct/ua_auto_proxy/overview 分钟维度
# （zhibo.titles_cache_key）。命中时不重建 Episode、不重算
# overview/类别；返回隔离拷贝，调用方改 titles 不污染缓存。
_ZHIBO_TITLES_LOCK = threading.Lock()
_ZHIBO_TITLES_CACHE: dict = {"key": None, "titles": []}


def _copy_zhibo_title(t: OnlineTitle) -> OnlineTitle:
    import copy as _copy
    out = _copy.copy(t)
    out.sources = {}
    for name, eps in (t.sources or {}).items():
        copied = []
        for ep in eps:
            ep_copy = _copy.copy(ep)
            ep_copy.headers = dict(ep.headers or {})
            copied.append(ep_copy)
        out.sources[name] = copied
    out.locator = dict(t.locator or {})
    if isinstance(out.locator.get("origins"), list):
        out.locator["origins"] = list(out.locator["origins"])
    return out


def zhibo_titles(source: dict | None = None) -> list[OnlineTitle]:
    """频道 -> 伪剧集条目：每条线路一「集」，详情选集墙点哪条播哪条。

    形态：单条播放线路「直播线路」下挂 N 集（线路1/线路2…，带
    kbs 标注），而不是 N 条平行线路各 1 集——后者在客户端是
    Directory 线路墙，点线只是竞速种子、仍自动赛马。单线路多集
    时 store 按集序号确定性派生 episode_guid(og,"",i)，播放
    target 只含该集那一条 url（target_lines/_episode_candidates
    按集取线），不跨线竞速；播放中返回选集墙即可换线。
    type_name 含「电视剧」使 inject.is_tv 判 TV（单线路频道也
    出选集墙），locator.kind="zhibo" 供隔离判定（不进搜索/
    分类/榜单、不记续播，收藏保留）。
    provider 固定 "zhibo"，guid 走 make_guid 的 md5("on_zhibo_<频道id>")。
    同版本重复调用走缓存（见 _ZHIBO_TITLES_CACHE），不全量重算。
    """
    import zhibo as _zb
    with _ZHIBO_TITLES_LOCK:
        key = _zb.titles_cache_key()
        if _ZHIBO_TITLES_CACHE["key"] == key:
            return [_copy_zhibo_title(t)
                    for t in _ZHIBO_TITLES_CACHE["titles"]]
        out = _build_zhibo_titles(_zb)
        _ZHIBO_TITLES_CACHE["key"] = key
        _ZHIBO_TITLES_CACHE["titles"] = out
        return [_copy_zhibo_title(t) for t in out]


def _build_zhibo_titles(_zb) -> list[OnlineTitle]:
    out: list[OnlineTitle] = []
    for row in _zb.channels():
        cid = str(row.get("id") or "")
        eps: list[Episode] = []
        for ln in row.get("lines") or []:
            url = str(ln.get("url") or "").strip()
            if not url:
                continue
            # UA 优先级：线路自带 > 全局自定义/预设 > 默认
            # （默认由代理层兜底）；Referer 线路自带一并注入。
            headers = _zb.line_headers(ln)
            i = len(eps)
            try:
                kbs = int(float(ln.get("kbs") or 0))
            except (TypeError, ValueError):
                kbs = 0
            origin = str(ln.get("_origin") or "")
            origin_label = {"guoapp": "guoapp", "custom": "自定义",
                            "both": "guoapp+自定义"}.get(origin, "")
            label = f"线路{i + 1}" + (f" · {origin_label}" if origin_label
                                      else "") + (f" · {kbs}kbs" if kbs > 0
                                                  else "")
            eps.append(Episode(
                title=label, url=url, direct=True, headers=headers,
                play_from="zhibo", zhibo=True,
                episode_key=f"zhibo|{cid}|{i}"))
        if not eps:
            continue
        section = str(row.get("_dyn_category") or "")
        origins = [str(x) for x in (row.get("_origins") or [])]
        source_label = ("guoapp+自定义订阅" if len(origins) > 1 else
                        "guoapp直播" if origins == ["guoapp"] else
                        "自定义订阅" if origins == ["custom"] else "")
        # 卡片分类与管理台/TV 同口径：订阅实际分组名（多少
        # 分组显示多少，空分组明示订阅未分组）。
        cat_label = _zb.category_label(
            row.get("_dyn_category") or _zb.dynamic_category(row))
        remarks = " · ".join(x for x in (
            source_label, cat_label,
            f"{len(eps)}条线路") if x)
        out.append(OnlineTitle(
            provider="zhibo", vod_id=cid,
            title=str(row.get("name") or cid),
            type_name="直播电视剧", year="", area=cat_label,
            updated="", remarks=remarks, score="",
            poster=str(row.get("logo") or ""),
            poster_candidates=list(row.get("logo_candidates") or []),
            overview=_zb.overview_of(row), actor="", director="",
            sources={"直播线路": eps}, duration=0,
            locator={"kind": "zhibo", "source_id": "zhibo",
                     "source_name": "直播频道", "vod_id": cid,
                     "origins": origins,
                     "section": section,
                     "loaded_at": 1}))
    return out


# 每轮聚合搜索最多提交的 idj 插件数。sidecar 串行 + 5 秒预算下，
# 超过这个数的提交只会排队堵锁、回不来还拖后续播放/详情。
_IDJ_SEARCH_CAP = 10
# 慢源（drpy 脚本源）搜索预算：脚本源要起 sidecar+站内请求，
# 真机实测搜索常 >3.5s；与 40+ CMS 同池排队+早返回会被整批
# cancelled。独立信号量+优先调度+早返回门+总预算延长，单源上限 12s。
_SLOW_SEARCH_TIMEOUT = 12.0
_SLOW_EARLY_GATE = 4.0
_SLOW_BUDGET_EXTEND = 3.0


def _is_slow_search_source(source: dict) -> bool:
    return bool(source.get("drpy"))
_idj_search_cursor = 0


def _select_idj_for_search(idj_srcs: list[dict]) -> list[dict]:
    """按健康排序后取一个轮转窗口（窗口逐轮推进，覆盖全部插件）。"""
    global _idj_search_cursor
    try:
        import idj as _idjmod
        ordered = sorted(
            idj_srcs,
            key=lambda s: _idjmod.health_rank(str(s.get("_script_key") or "")))
    except (ImportError, OSError, RuntimeError, ValueError):
        _log.debug("_select_idj_for_search health sort failed", exc_info=True)
        ordered = list(idj_srcs)
    n = len(ordered)
    start = _idj_search_cursor % n
    _idj_search_cursor = start + _IDJ_SEARCH_CAP
    return [ordered[(start + i) % n] for i in range(_IDJ_SEARCH_CAP)]


async def search_all(keyword: str, sources=None,
                     timeout: float | None = None,
                     soft_timeout: float | None = None,
                     *, budget: float | None = None,
                     visible=None,
                     early_min_wait: float | None = None,
                     early_min_results: int | None = None) -> list[OnlineTitle]:
    """聚合搜索所有启用源。

    timeout/soft_timeout/budget：三者任一给出即为总预算（秒），到点返回已
    拿到的部分结果，未完成的源取消（不因单个慢源而整块超时清空）。
    三者全为 None 时默认 5.0 秒兜底（2A/P1-D4），不再等全部源完成；
    调用方显式传参仍优先。T4 与普通源交错排队、最多 8 路并发，避免 T4 源
    排在所有慢 CMS 后面。sources=[] 保持空列表，不恢复默认源。

    visible：可选回调 ``OnlineTitle -> bool``，早返回阈值按它判为可见的
    标题数计算（增量计数，到达的标题逐条判定，不重算）。不传时沿用旧行
    为：按原始结果总数计算。调用方（app.online_search）传按查看者可打开
    的库判定的回调：快源先回的 25 条若全属被隐藏的库，可见数为 0，不触
    发早返回，慢源里本可见的标题就不会被提前取消；判定异常按不可见算。
    本函数只用该回调做早返回决策，返回的仍是全部结果，过滤仍在上层做。
    """
    from itertools import zip_longest
    sources = DEFAULT_SOURCES if sources is None else sources
    # zhibo 直播与影视库隔离：不进全局搜索（只在独立库内浏览）。
    enabled = [s for s in sources if s.get("enabled")
               and s.get("kind") != "zhibo"]
    # idj 插件全挤一个串行 sidecar：42 个一起提交只会排队堵锁（取消的
    # 线程仍会依次跑完），预算内真正能回的只有前几个。每轮限量轮转
    # （健康且快的排前面，窗口逐轮推进，人人有机会），其余本轮不提交。
    # 不动总预算/早返回/竞速，只改 idj 的提交方式。
    idj_srcs = [s for s in enabled if s.get("kind") == "idj"]
    # 修 bug「停用/失效插件影片停在库卡不能播放」纵深：失效插件不进
    # 搜索；超时慢源不排除。
    try:
        import idj as _idjmod
        _invalid = set(_idjmod.invalid_keys())
        if _invalid:
            idj_srcs = [s for s in idj_srcs
                        if str(s.get("_script_key") or "") not in _invalid]
            _keep_ids = {id(s) for s in idj_srcs}
            enabled = [s for s in enabled
                       if s.get("kind") != "idj" or id(s) in _keep_ids]
    except (ImportError, OSError, RuntimeError, AttributeError,
            TypeError, ValueError):
        _log.debug("search invalid idj filter failed", exc_info=True)
    if len(idj_srcs) > _IDJ_SEARCH_CAP:
        idj_srcs = _select_idj_for_search(idj_srcs)
        keep = {id(s) for s in idj_srcs}
        enabled = [s for s in enabled
                   if s.get("kind") != "idj" or id(s) in keep]
    # T4 源不排在所有普通源后面：T4/普通交错，最多 8 路并发。
    # PanSou 不进全局搜索（仅播放菜单手动线）。
    # idj 排在 legacy 最前：任务先创建、先占 sidecar 队列，不被 CMS 挤后。
    remote = [s for s in enabled if s.get("kind") == "t4"]
    # 慢源（drpy）不进 CMS 池：不占 CMS 8 路名额、不被
    # 健康排序沉底，任务排在 CMS 前先占各自的独立信号量。
    _slow = [s for s in enabled if _is_slow_search_source(s)
             and s.get("kind") not in ("t4", "idj")]
    _cms = [s for s in enabled if s.get("kind") not in ("t4", "idj")
            and not _is_slow_search_source(s)]
    # 健康预过滤+排序：死源冷却窗内不占并发名额（到期自动试探，
    # usable 语义不变）；健康快的 CMS 先跑，早返回不再把排在后面
    # 的健康 custom 源整批取消（日志 cancelled ~27 的主因）。
    if _health is not None and _source_health_enabled():
        _cms = [s for s in _cms if _health.usable(s.get("id", ""))]
        _cms.sort(key=lambda s: _health.weight(s.get("id", "")))
    legacy = idj_srcs + _slow + _cms
    scheduled = [s for pair in zip_longest(remote, legacy)
                 for s in pair if s is not None]
    if budget is None:
        budget = soft_timeout if soft_timeout is not None else timeout
    if budget is None:
        # 2A/P1-D4：无显式预算时默认 5.0 秒兜底，不再等全部源完成。
        # 最慢源（CMS 12s / 爬虫 25s 单源超时）不再拖死全局搜索；
        # 调用方显式传参（budget/timeout/soft_timeout）仍优先。
        budget = 5.0
    sem = asyncio.Semaphore(8)
    # idj/drpy 等的是 Node 进程池：信号量按池容量放行（默认 4，小内存
    # 档位自动收紧），不同插件并行、同一插件池内串行不竞速；不占 CMS
    # 的 8 路名额。等信号量期间被取消的任务不会真正提交 sidecar。
    try:
        import drpy as _drpy_pool_mod
        _pool_n = max(1, min(4, _drpy_pool_mod.pool_size()))
    except (ImportError, AttributeError, TypeError, ValueError):
        _log.debug("drpy pool size failed", exc_info=True)
        _pool_n = 2
    idj_sem = asyncio.Semaphore(_pool_n)
    drpy_sem = asyncio.Semaphore(_pool_n)
    # 每源结果数（可观测性）：汇总后落一条 INFO，只记源 id 与条数，
    # 不记搜索关键词。排查「某源搜不到」先看这里是 0 条/失败/被取消。
    per_source: dict[str, int] = {}

    async def _one(source):
        started = time.monotonic()
        sid = str(source.get("id") or "unknown")
        try:
            _slow_src = _is_slow_search_source(source)
            _sem = (idj_sem if source.get("kind") == "idj"
                    else drpy_sem if source.get("drpy") else sem)
            # 单源有界：CMS 3.5s 不回就放弃，不占并发名额等满预算；
            # 脚本慢源给 12s 独立预算（总时长由下方 deadline+早返回
            # 门封顶，不会无限拖）。
            _src_timeout = _SLOW_SEARCH_TIMEOUT if _slow_src else 3.5
            async with _sem:
                rows = await asyncio.wait_for(
                    _dispatch_search(client, source, keyword,
                                     timeout=_src_timeout),
                    timeout=_src_timeout)
            per_source[sid] = len(rows) if isinstance(rows, list) else 0
            record_search_metric(sid, status="success", duration_ms=(time.monotonic()-started)*1000,
                                 result_count=per_source[sid])
            return rows
        except asyncio.TimeoutError:
            # 单源 3.5s 超时记健康失败：旧实现 CancelledError 不进
            # search_source 的 except，慢挂死源永不熔断、每轮白占
            # 名额。idj/drpy 超时不记插件坏（拥堵口径不变）。
            if (source.get("kind") != "idj"
                    and not source.get("drpy")
                    and _health is not None
                    and _source_health_enabled()):
                _health.record(sid, False, time.monotonic() - started)
            record_search_metric(sid, status="timeout",
                                 duration_ms=(time.monotonic()-started)*1000)
            return []
        except asyncio.CancelledError:
            # 早返回取消不记账，避免误伤慢而健康的源。
            record_search_metric(sid, status="cancelled",
                                 duration_ms=(time.monotonic()-started)*1000)
            raise
        except Exception:
            record_search_metric(sid, status="failed",
                                 duration_ms=(time.monotonic()-started)*1000)
            raise

    async with netutil.async_client() as client:
        if not scheduled:
            return []
        tasks = [asyncio.create_task(_one(s), name=f"search-{s.get('id', 'source')}")
                 for s in scheduled]
        if budget is None:
            results = await asyncio.gather(*tasks, return_exceptions=True)
        else:
            # 够快即返回（上游 v0.2.70）：快源先完成、累计结果达到阈值且过了最小
            # 等待后，立即取消仍在途的慢源，不必干等满预算；预算仍作兜底，保证
            # 慢词/冷门词能拿全结果。只改预算分支的等待方式，不动源健康降级
            # （search_source 内）与并发/交错调度。
            # early_* 由调用方覆盖（二级目录冷片绑定传 0.4s/15 条，让最快源
            # ~0.5s 即收手）；不传时保持旧默认 0.8s/25 条，其他调用方行为不变。
            _caller_early = early_min_wait is not None \
                or early_min_results is not None
            if early_min_results is None:
                early_min_results = 15
            if early_min_wait is None:
                early_min_wait = 0.8
            loop = asyncio.get_running_loop()
            _start = loop.time()
            deadline = _start + float(budget)
            # 慢源窗口：有脚本慢源且调用方没显式 early_* 时，总预算
            # 延长至多 3s（封顶 12s）给慢源返回机会；快源结果已在
            # 手，早返回门（下）保证不为慢源无限等。
            _slow_ids = {id(t) for s_, t in zip(scheduled, tasks)
                         if _is_slow_search_source(s_)}
            if _slow_ids and not _caller_early:
                deadline = _start + max(
                    float(budget),
                    min(_SLOW_SEARCH_TIMEOUT,
                        float(budget) + _SLOW_BUDGET_EXTEND))
            early_gate = loop.time() + min(early_min_wait, float(budget))
            # idj 早返回门（仅默认参数时）：CMS 快源凑满 25 条时 idj 往往
            # 还没轮到 sidecar，早返回会把 idj 线路整批取消。给 idj 一个
            # 有界窗口（最多 2 秒，任一 idj 回来即放行）；调用方显式传
            # early_* 时尊重调用方，不加门。
            idj_task_ids = {id(t) for s, t in zip(scheduled, tasks)
                            if s.get("kind") == "idj"}
            idj_gate = loop.time() + min(2.0, float(budget)) \
                if idj_task_ids and not _caller_early else 0.0
            idj_done = 0
            # 慢源早返回门：同 idj 门理——快源凑满时脚本源往往还在
            # 跑，早返回会整批取消。等慢源全回来或满 4s（不超
            # deadline）才放行；调用方显式 early_* 时尊重调用方。
            slow_gate = min(deadline, _start + _SLOW_EARLY_GATE) \
                if _slow_ids and not _caller_early else 0.0
            slow_done = 0
            pending = set(tasks)
            results = []
            seen_ids = set()
            # 早返回判定全部增量维护（到达即判，不重算）：可见数/原始
            # 总数逐批累加，同名命中逐条比对预计算的 exact_key。旧实现
            # 每 0.25s 轮询都全表 sum + flatten + has_exact 重扫已到达
            # 的全部标题（且每轮重跑 parse_query），源越多越贵。
            visible_total = 0
            raw_total = 0
            exact_found = False
            try:
                import search_rank as _sr
                _exact_key = _sr.exact_key(keyword)
                _norm_title = _sr.norm
            except (ImportError, AttributeError, TypeError):
                _log.debug("search quality gate failed", exc_info=True)
                _exact_key = None
                _norm_title = None
            while pending and loop.time() < deadline:
                done, pending = await asyncio.wait(
                    pending, timeout=min(0.25, deadline - loop.time()),
                    return_when=asyncio.FIRST_COMPLETED)
                for t in done:
                    if id(t) in idj_task_ids:
                        idj_done += 1
                    if id(t) in _slow_ids:
                        slow_done += 1
                    if not t.cancelled() and t.exception() is None:
                        r = t.result()
                        if isinstance(r, list):
                            results.append(r)
                            seen_ids.add(id(t))
                            raw_total += len(r)
                            for title in r:
                                if visible is not None:
                                    try:
                                        if visible(title):
                                            visible_total += 1
                                    except Exception:
                                        _log.debug("search_all failed", exc_info=True)
                                if (not exact_found
                                        and _exact_key is not None
                                        and _norm_title(str(
                                            getattr(title, "title", "")
                                            or "")) == _exact_key):
                                    exact_found = True
                total = visible_total if visible is not None else raw_total
                # 质量门：凑满条数还不够，已有同名命中才早返回，
                # 否则等满预算，避免慢源里的同名片被取消。
                # _exact_key 为 None（search_rank 不可用）时沿用旧兜底放行。
                _exact = exact_found or _exact_key is None
                if loop.time() >= early_gate and total >= early_min_results and _exact \
                        and (not idj_gate or idj_done or loop.time() >= idj_gate) \
                        and (not slow_gate
                             or slow_done >= len(_slow_ids)
                             or loop.time() >= slow_gate):
                    break
            for t in pending:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            # 被取消/超时的任务若已产出也尽量回收。按任务身份去重，不再用
            # 列表相等比较（OnlineTitle 是 dataclass，逐字段比较是 O(n²)）。
            for t in tasks:
                if (t.done() and not t.cancelled() and t.exception() is None
                        and id(t) not in seen_ids):
                    r = t.result()
                    if isinstance(r, list):
                        results.append(r)
                        seen_ids.add(id(t))
    # 汇总：聚合搜索里单个源抛异常会被上面的结果过滤悄悄丢掉，这里按源记一条日志
    # （只记源 id 与数量，不记搜索关键词）。
    failed = [s.get("id", "?") for s, t in zip(scheduled, tasks)
              if t.done() and not t.cancelled() and t.exception() is not None]
    if failed:
        _log.warning("search_all: %d/%d sources failed: ids=%s",
                     len(failed), len(scheduled), failed)
    _summary = []
    for s, t in zip(scheduled, tasks):
        sid = str(s.get("id") or "unknown")
        if sid in per_source:
            _summary.append(f"{sid}={per_source[sid]}")
        elif t.cancelled():
            _summary.append(f"{sid}=cancelled")
        elif t.done() and t.exception() is not None:
            _summary.append(f"{sid}=failed")
        else:
            _summary.append(f"{sid}=pending")
    _log.info("search_all per-source results (%d sources, total=%d): %s",
              len(scheduled), sum(per_source.values()),
              " ".join(_summary))
    titles: list[OnlineTitle] = []
    for r in results:
        if isinstance(r, list):
            titles.extend(r)
    return titles


async def _dispatch_search(client, source, keyword,
                           timeout: float = 8.0):
    """按源类型把一次搜索分发到对应的搜索实现。"""
    # 修 bug「红果模块很卡」：红果已移除，存量配置回流的红果源
    # （id/kind=hongguo 或 api 含 hongguo_web/18821）搜索恒空，
    # 不再打内嵌引擎/resolver。idj/guoapp 红果插件不受影响。
    if features.hongguo_source_blocked(source):
        return []
    # >>> PRIVATE:DRPY
    if features.DRPY and source.get("drpy"):
        return await drpy_search_source(client, source, keyword,
                                        timeout=timeout)
    # <<< PRIVATE:DRPY
    # Python Spider 已移除：存量源直接返回空，不落 CMS 分支拿
    # 非 http api 打请求/记健康失败（源枚举过滤后自然不再命中）。
    if features.pyspider_source_blocked(source):
        return []
    # >>> PRIVATE:PAN
    # PanSou 网盘搜索：结果映射为真实的一集（上游同款行为 ——
    # 上游 pansou.py 把每条分享链接作为该标题下的一集，播放时转存出直链）。
    if source.get("pansou"):
        import pansou_search as _pss
        try:
            return await _pss.search(client, source, keyword)
        except Exception as exc:
            _log.warning("pansou search failed: %s", exc, exc_info=True)
            return []
    # <<< PRIVATE:PAN
    # >>> PRIVATE:DDUO
    if features.DDUO and source.get("xsrc"):
        return await dduo_search_source(client, source, keyword)
    # <<< PRIVATE:DDUO
    if source.get("kind") == "idj":
        return await idj_search_source(client, source, keyword)
    if source.get("kind") == "zhibo":
        return []  # 隔离：直播不进全局搜索
    if source.get("kind") == "poolcat":
        # 源池分流库本地搜索（成人库 adult=True 已在聚合层隔离）
        import sourcepool as _pool
        return await asyncio.to_thread(_pool.cat_lib_search, source, keyword)
    if source.get("kind") == "dblib":
        # 本地 .db 标题搜索（成人库已在聚合层按 adult 源过滤隔离，
        # 这里只会被非成人库或库内搜索调用）。
        import dblib as _dblib
        return await asyncio.to_thread(_dblib.search, source, keyword)
    return await search_source(client, source, keyword)
