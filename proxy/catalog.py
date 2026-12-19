#!/usr/bin/env python3
"""海量分类片库（方案 C）：直接按资源站苹果 CMS 分类深翻。

与豆瓣“热榜”（charts.py，精选 ~160 部、点击才搜源）不同，这里面向“无限浏览”：
- 启动/定时拉取各资源站的分类表 ac=list，把所有子分类按名称归并为
  movie / tv / anime / variety 四个标准大类；
- 每个大类选一个“规范源”（可深翻、页数多、稳定），浏览时按页直连
  ac=detail&t=<子类id>&pg=N，每页 20 条且自带播放地址，点开即可播，无需再搜索；
- 页级短 TTL 内存缓存 + 单 flight；规范源某页失败自动回退到备选源；
- 条目 guid 绑定 (源, vod_id)，brief 入库后复用既有详情/选集/播放/续播链。
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import tempfile
import threading
import time
from typing import Any
from pathlib import Path

import httpx

import features
import netutil
import providers
from store import make_guid

try:
    from fnlog import get_logger
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("catalog")


def _monotonic() -> float:
    """页缓存 TTL 用单调钟：墙钟可能被 NTP 回拨，单调钟不受影响。
    只用于内存缓存时间戳；落盘的 _updated/built_at 仍用墙钟。"""
    return time.monotonic()


async def _gather_partial(coros, timeout):
    """有界等待一批协程：超时只取消未完成的，已完成结果保留。

    旧实现 wait_for(gather(...)) 超时后整批结果被丢弃（first=[None]*n），
    慢源拖满 150s 时连已探通的分类（如 ai_adult）也一起没了。
    返回 (results, timed_out)：results 与 coros 等长，未完成/异常为 None。
    """
    tasks = [asyncio.ensure_future(c) for c in coros]
    if not tasks:
        return [], False
    done, pending = await asyncio.wait(tasks, timeout=timeout)
    timed_out = bool(pending)
    for t in pending:
        t.cancel()
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)
    out = []
    for t in tasks:
        if t in done and not t.cancelled() and t.exception() is None:
            out.append(t.result())
        else:
            out.append(None)
    return out, timed_out


PAGE_SIZE = 20
# 每个大类最多可浏览的页数（页数×20=条数）。250 页 ≈ 5000 部。
MAX_PAGES = 250
# P1-17：分类深翻有界并发度。一批最多同时在途这么多页；CMS 源多为
# 慢源/共享带宽，并发度取 4 既能把逐页等待折叠，又不至于冲垮源站。
DEEP_FETCH_CONCURRENCY = 4
# 内存工人 3：路由探测有界并发。首轮每个 (源,类) 只探首选叶子，源多
# 时约 100 路突发；信号量 12 把在途探测压到有界范围，慢源不再互相
# 挤占连接，也不放大对源站的请求压力（只限流，不多发请求）。
PROBE_CONCURRENCY = 6  # 建库探测并发下调，避免 CPU 打满停服
# 内存工人 3：单源独立库交错 merged 缓存 TTL。页缓存本身 10 分钟，
# merged 只取 60s：同一浏览会话内翻页直接切片，深翻不再每次从 0
# 重建 O(offset) 合并；路由刷新/_updated 变化时立即失效，不靠 TTL。
STANDALONE_MERGED_TTL = 60.0
# Retain only a bounded prefix per standalone scope. A deep request still
# returns its full window from the local build, but does not pin an unbounded
# merged list until TTL expiry.
_STANDALONE_MERGED_MAX = 5000
CLASS_REFRESH = 6 * 3600
PAGE_TTL = 10 * 60
ROUTE_STATE = Path(__file__).resolve().parent.parent / "state" / "catalog_routes.json"
ROUTE_STATE_TTL = 6 * 3600
# 密集缓冲快照：冷启动后首窗直接命中，不用等跨源翻页。
# 测试用临时目录隔离（FNM_STATE_DIR），绝不读写真实 state/。
DENSE_STATE = Path(__file__).resolve().parent.parent / "state" / "catalog_dense.json"
CATALOG_SCHEMA_VERSION = 7  # v7: ai_adult 合成 idj/guoapp 路由，旧路由/dense 作废重建
# 空页（多为慢源抖动超时）只短缓存，避免该页被长时间冻结
EMPTY_TTL = 15
HTTP_TIMEOUT = 12.0
# 建库（refresh_routes）预算统一定义（单处）：各阶段串行执行，
# 最坏总时长 = 分类表 + 首轮探测 + rescue + ai_adult 派生探测。
# 调用方只等状态（REFRESH_WAIT_TIMEOUT / REFRESH_FULL_WAIT_TIMEOUT），
# 等待超时不取消 owner 任务，建库在后台跑完（见 refresh_routes）。
REFRESH_CLASS_LIST_TIMEOUT = 60.0   # 全部源分类表请求总时限（此前无上限）
REFRESH_PROBE_TIMEOUT = 150.0       # 首轮 (源,类) 代表叶子探测总时限
REFRESH_RESCUE_TIMEOUT = 90.0       # rescue 轮总时限
REFRESH_RESCUE_LEAF_TIMEOUT = 60.0  # 单个 (源,类) rescue 叶子探测时限
REFRESH_DERIVED_TIMEOUT = 60.0      # ai_adult 派生候选探测总时限
REFRESH_TOTAL_BUDGET = (REFRESH_CLASS_LIST_TIMEOUT + REFRESH_PROBE_TIMEOUT
                        + REFRESH_RESCUE_TIMEOUT + REFRESH_DERIVED_TIMEOUT)
# 调用方等待预算：只等状态、不取消 owner。短等 90s（启动/热刷新/管理页），
# 全等给总预算 + 落盘/调度余量（定时清理重建）。
REFRESH_WAIT_TIMEOUT = 90.0
REFRESH_FULL_WAIT_TIMEOUT = REFRESH_TOTAL_BUDGET + 120.0
# 缓存上限（memory-caches 批）：淘汰的都是可再生的分页/去重派生内容，
# 删后下次浏览重新翻页，不动用户数据。
_DENSE_TOTAL_MAX = 50000  # dense 去重列表全作用域总条数（10 作用域 × 5000；
# 实测 10 大类 × 5000 条重 brief 时 _dense 13.7MB + _seen_guids 9.2MB，
# 5 万条总量约 23MB 级，可控）
_DENSE_PER_SCOPE_MAX = 5000  # 单作用域上限（P1-C8）：仅聚合作用域活跃时
# 单作用域可达约 10 万条，总量上限形同虚设；单作用域超限即按类淘汰。
_PAGE_CACHE_MAX = 500      # 页缓存总页数（每页 ≤20 条 brief，500 页约万条量级）


def _mem_cap(key: str, fallback: int) -> int:
    """小内存档位收紧上限（memguard）；normal 档与历史值一致。"""
    try:
        import memguard
        val = int(memguard.budget(key, fallback))
        return min(fallback, val) if val > 0 else fallback
    except (ImportError, TypeError, ValueError):
        _log.debug("catalog mem cap failed", exc_info=True)
        return fallback


def _log_background_task(task: asyncio.Task) -> None:
    """读取后台任务结果，避免异常变成未回收的 Task exception。"""
    try:
        task.result()
    except asyncio.CancelledError:
        return
    except Exception:
        _log.warning("catalog background task failed", exc_info=True)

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
    "live": "465e85f3a6cb1a4ce5d4e397de29384b",
    "kids": "cd91e59c8f342225b8741f18d70a26be",
    "opera": "495704bcc69d765082a218219fbf3c1e",
    "music": "00a744b183e5c4ef1d375ab8514f515b",
}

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
    "live": ("直播视频", "TV"),
    "kids": ("少儿", "Mix"),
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
# cat-core 新增：体育 / 直播 / 少儿 / 戏曲 / 音乐（判定顺序见 classify）。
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
    # “体育/赛事”“音乐/MV”在排除表里，须先截获；“电视直播”含“电视”、
    # “少儿动画”含“动画”、“音乐纪录片”含“纪录”，须先于 tv/anime/
    # documentary 判定；五类之间互不重叠，顺序不限。
    if _norm_in(n, _SPORTS_KW):
        return "sports"
    if _norm_in(n, _LIVE_KW):
        return "live"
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
_NON_CMS_KINDS = {"t4", "spider", "drpy", "catvod", "xsrc", "idj", "zhibo"}


def _is_non_cms_source(source: dict) -> bool:
    """该源是否不是苹果 CMS 源（无 kind 时按 spider/drpy/catvod/xsrc 标记判）。"""
    if features.hongguo_source_blocked(source):
        return True  # 红果已移除：不探分类表、不建路由、不进签名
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


class Catalog:
    def __init__(self):
        self._lock = threading.RLock()
        # source_id -> [ {type_id, type_name, type_pid, cat} ]
        self._classes: dict[str, list[dict]] = {}
        # "scope:cat" -> [ {source_id, type_id, type_name, pagecount?} ]（首选在最前）
        # scope 为 AGG_SCOPE（跨源聚合）或某个 source_id（单源独立媒体库）。
        self._routes: dict[str, list[dict]] = {}
        self._updated = 0.0
        self._refreshing = False
        # 建库 owner 任务：调用方 shield 等它，等待超时/取消不取消 owner。
        self._refresh_task: asyncio.Task | None = None
        # key = (scope, cat, page)
        self._page_cache: dict[tuple, tuple[float, list[dict]]] = {}
        self._inflight: dict[tuple, asyncio.Future] = {}
        # "scope:cat" -> 去重缓冲（资源站分页会重复个别 vod）
        self._seen_guids: dict[str, set[str]] = {}
        self._dense: dict[str, list[dict]] = {}
        # "scope:cat" -> 内容键去重集合（P1-C8）：_append_unique 原先每次
        # 重建全量去重集合（O(n) 每页），现增量维护；与 _seen_guids 同步清理。
        self._dense_content: dict[str, set] = {}
        self._scanned_page: dict[str, int] = {}
        self._dense_count: dict[str, int] = {}
        # "scope:cat" -> get_window 单飞锁（见 get_window 的 _window_lock）
        self._window_locks: dict[str, asyncio.Lock] = {}
        # (sid, cat) -> [备用叶子 route...]（首选分类探测失败时 rescue 得到）
        self._fallbacks: dict[tuple[str, str], list[dict]] = {}
        # 内存工人 3：单源独立库交错 merged 缓存。
        # scope -> {merged, total, cats, updated, built_at}；失效见
        # standalone_window（TTL / 路由刷新 / reset）。
        self._standalone_cache: dict[str, dict] = {}
        self._standalone_inflight: dict[str, asyncio.Future] = {}
        self._standalone_warm_tasks: dict[str, asyncio.Task] = {}
        # 修 bug「打开影视卡死崩溃-建库后独立库预热无界并发」：
        # warm_standalone 原先每作用域 gather 全部类、多作用域并行，
        # 建库一完成就几十路 get_page 叠加抢事件循环/sidecar。
        self._standalone_warm_sem = None
        self._standalone_warm_sem_loop = None
        self._task_registrar = None
        self._cache_generation = 0
        self._route_state_loaded = False
        self._route_state_signature: str | None = None
        self._cms_signature: str | None = None
        self._route_state_sequence = 0
        self._route_state_lock = threading.Lock()
        # (scope, cat, 子类归一化名) -> 该子类在源站的实际页数（首次翻页后回填，
        # 供 total() 给出可滚动的真实上界；未回填前按 MAX_PAGES 兜底）。
        self._subcat_pc: dict[tuple[str, str, str], int] = {}
        # 合成路由插件分类表缓存：source_id -> (ts, [category_id...])，
        # home 返回 categories 后供 category 深翻复用，不必每页先 home。
        self._idj_categories: dict[str, tuple[float, list[str]]] = {}
        # 已删除源墓碑：forget_source 后在飞独立库/分类构建不回写
        # 缓存防复活；源重新出现在 refresh_routes 入参时解除。
        self._forgotten_sources: set[str] = set()
        # 快照回填必须在 _dense/_dense_count/_seen_guids/_scanned_page 初始化之后。
        self._load_dense()

    # 移植上游 v0.2.54（缓存管理）：清空海量库分类路由/分页/聚合缓冲
    # （管理页一键清缓存），下次浏览海量库时重新探测分类并深翻。
    # fork 适配：上游无 _fallbacks 字段，这里一并清空，避免残留备用路由
    # 与已清空的路由表不一致。
    def reset(self) -> None:
        with self._lock:
            self._classes.clear()
            self._routes.clear()
            self._updated = 0.0
            self._page_cache.clear()
            self._inflight.clear()
            self._seen_guids.clear()
            self._dense.clear()
            self._dense_content.clear()
            self._scanned_page.clear()
            self._dense_count.clear()
            self._window_locks.clear()
            self._fallbacks.clear()
            self._subcat_pc.clear()
            self._idj_categories.clear()
            self._standalone_cache.clear()
            self._forgotten_sources.clear()
            for task in self._standalone_warm_tasks.values():
                task.cancel()
            self._standalone_warm_tasks.clear()
            for fut in self._standalone_inflight.values():
                if not fut.done():
                    fut.cancel()
            self._standalone_inflight.clear()
            self._route_state_loaded = False
            self._route_state_signature = None
            self._cms_signature = None
            self._route_state_sequence += 1
            self._cache_generation += 1
        # Serialize deletion with an in-progress atomic snapshot write. Acquiring
        # this lock after releasing _lock avoids holding the catalog lock on I/O.
        with self._route_state_lock:
            try:
                ROUTE_STATE.unlink()
            except FileNotFoundError:
                pass
            except OSError:
                _log.debug("catalog route state remove failed", exc_info=True)
        try:
            self._dense_path_obj().unlink()
        except FileNotFoundError:
            pass
        except OSError:
            _log.debug("catalog dense state remove failed", exc_info=True)

    def forget_source(self, source_id: str) -> int:
        """删除源后同步清独立库合并缓存/插件分类表/预热任务。

        修 bug「idj健康检查失败插件残留难管理」：config 行删掉后
        standalone merged 缓存与分类表仍残留，计数/翻页可能读到
        旧数据。墓碑防在飞构建回写；路由刷新由调用方调度，
        refresh_routes 见到源重新出现时解除墓碑。
        """
        sid = str(source_id or "")
        if not sid:
            return 0
        n = 0
        with self._lock:
            self._forgotten_sources.add(sid)
            if self._idj_categories.pop(sid, None) is not None:
                n += 1
            if self._standalone_cache.pop(sid, None) is not None:
                n += 1
            task = self._standalone_warm_tasks.pop(sid, None)
            if task is not None and not task.done():
                task.cancel()
                n += 1
        return n

    @staticmethod
    def _scope_key(scope: str, cat: str) -> str:
        return f"{scope}:{cat}"

    def _routes_for(self, scope: str, cat: str) -> list[dict]:
        """某作用域某类当前路由。ai_adult 聚合额外动态合并合成路由：
        启停/删除/健康冷却到期立即反映，不等下轮全量重建；落盘的
        旧合成路由只作 probe partial 保留底稿，入选以动态判定为准。"""
        with self._lock:
            stored = list(self._routes.get(self._scope_key(scope, cat)) or [])
        if scope != AGG_SCOPE or cat != AI_ADULT_CAT:
            return stored
        cms = [r for r in stored if r.get("kind") != "idj"]
        return _merge_ai_adult_routes(cms, ai_adult_synthetic_routes())

    @staticmethod
    def _ai_adult_est_total(routes: list[dict]) -> int:
        """ai_adult 聚合估算总数：CMS（显式页数或派生折算）+ 合成 est。

        合成每插件按深翻上限 12 页 × 20 估算，是上界估计而非实测
        条数；已物化 dense 更大时 total() 以物化量为准。"""
        explicit = [r for r in routes
                    if not r.get("derived") and r.get("kind") != "idj"]
        derived = [r for r in routes if r.get("derived")]
        synthetic = [r for r in routes if r.get("kind") == "idj"]
        if explicit:
            pc = int(explicit[0].get("pagecount") or 0)
            cms_est = (min(pc, MAX_PAGES) if pc > 0 else MAX_PAGES) * PAGE_SIZE
        elif derived:
            cms_est = int(derived[0].get("est_total") or 0)
        else:
            cms_est = 0
        return cms_est + sum(int(r.get("est_total") or 0)
                             for r in synthetic)

    def _enforce_dense_limits_locked(self, keep_sk: str | None = None) -> None:
        """dense 总量超限时整作用域淘汰最旧分类（keep_sk 除外：正在浏览的
        作用域不动）。按作用域整删，不动作用域内条目——dense 按全局偏移
        索引，删中间条目会错位 get_window 的偏移；删整作用域只会让该分类
        下次重新翻页。
        单作用域上限（P1-C8）：单个作用域独自超限时也淘汰——从队首删最旧
        条目（保留最近的 _DENSE_PER_SCOPE_MAX 条），偏移会整体前移，
        客户端下次翻页按新长度重算窗口；不淘汰则单作用域可达 10 万条，
        总量上限形同虚设。"""
        with self._lock:
            # P2：单作用域上限与总量上限都在循环外算一次——旧实现在每个
            # 作用域内都 import memguard 并重算 budget（每次都要走 tier()/
            # limit_mb() 与 os.environ 扫描），作用域多时是纯重复开销。
            # 单作用域上限随档位缩放（normal 与历史 5000 一致）；
            # 不取 _DENSE_TOTAL_MAX 作 fallback，避免与总量淘汰语义耦合。
            try:
                import memguard as _mg
                _per = min(_DENSE_PER_SCOPE_MAX,
                           max(500, int(_mg.budget(
                               "dense_items", _DENSE_TOTAL_MAX)) // 10))
            except (ImportError, TypeError, ValueError):
                _log.debug("dense per-scope cap failed", exc_info=True)
                _per = _DENSE_PER_SCOPE_MAX
            _total_cap = _mem_cap("dense_items", _DENSE_TOTAL_MAX)
            # 先按单作用域上限修剪（keep_sk 正在浏览，也修剪其最旧条目，
            # 但保留当前窗口之后的条目不被删——窗口外的旧条目才可删）。
            for sk in list(self._dense.keys()):
                dense = self._dense[sk]
                if len(dense) > _per:
                    excess = len(dense) - _per
                    dropped = dense[:excess]
                    del dense[:excess]
                    _seen = self._seen_guids.get(sk)
                    if _seen is not None:
                        for b in dropped:
                            if isinstance(b, dict) and b.get("guid"):
                                _seen.discard(b["guid"])
                    _content = self._dense_content.get(sk)
                    if _content is not None:
                        for b in dropped:
                            if isinstance(b, dict):
                                _k = self._content_key(b)
                                if _k is not None:
                                    _content.discard(_k)
                    self._dense_count[sk] = len(dense)
            total = sum(len(v) for v in self._dense.values())
            while total > _total_cap:
                victim = next((sk for sk in self._dense if sk != keep_sk),
                              None)
                if victim is None:
                    break
                total -= len(self._dense.pop(victim, []))
                self._seen_guids.pop(victim, None)
                self._scanned_page.pop(victim, None)
                self._dense_count.pop(victim, None)
                self._dense_content.pop(victim, None)

    def trim_memory(self, level: int = 1) -> dict:
        """memguard 回调：只裁可重建的页缓存/dense 作用域，不动路由。"""
        dropped_pages = 0
        with self._lock:
            cap = _mem_cap("page_items", _PAGE_CACHE_MAX)
            if level >= 2:
                cap = max(20, cap // 2)
            while len(self._page_cache) > cap:
                self._page_cache.pop(next(iter(self._page_cache)), None)
                dropped_pages += 1
        before = sum(len(v) for v in self._dense.values())
        self._enforce_dense_limits_locked()
        if level >= 2:
            # 激进档：dense 总量压到档位上限一半（整作用域淘汰最旧）。
            with self._lock:
                cap_total = _mem_cap("dense_items", _DENSE_TOTAL_MAX) // 2
                total = sum(len(v) for v in self._dense.values())
                while total > cap_total and len(self._dense) > 1:
                    victim = next(iter(self._dense))
                    total -= len(self._dense.pop(victim, []))
                    self._seen_guids.pop(victim, None)
                    self._scanned_page.pop(victim, None)
                    self._dense_count.pop(victim, None)
                    self._dense_content.pop(victim, None)
        after = sum(len(v) for v in self._dense.values())
        return {"pages": dropped_pages, "dense_dropped": before - after,
                "dense": after}

    def set_task_registrar(self, registrar) -> None:
        """Set optional application task registrar: registrar(coro, *, name)."""
        self._task_registrar = registrar

    def _create_background_task(self, coro, *, name: str) -> asyncio.Task:
        if self._task_registrar is not None:
            return self._task_registrar(coro, name=name)
        task = asyncio.create_task(coro, name=name)
        task.add_done_callback(_log_background_task)
        return task

    def standalone_scopes(self) -> list[str]:
        """当前需要独立成库的源 id（来源配置中的 standalone 标记）。"""
        try:
            from config import config
            # 红果已移除：存量红果源不进独立作用域（不建路由/不预热）；
            # idj/guoapp 红果插件（idj-hongguo）不受影响。
            return [s["id"] for s in config.all_sources()
                    if s.get("standalone")
                    and not features.hongguo_source_blocked(s)]
        except Exception:
            _log.debug("standalone_scopes failed", exc_info=True)
            return []

    # -------------------------------------------------- 分类表 / 路由
    @staticmethod
    def _route_signature(sources: list[dict]) -> str:
        rows = []
        for src in sources:
            if _is_adult_shortdrama_source(src):
                # 合成路由源进签名：启停/安装/删除成人插件后旧路由
                # 快照失效重建，不等 6 小时（健康状态不进签名，
                # 冷却恢复走动态入选，不触发全量重探）。
                rows.append(("idj", str(src.get("id") or ""),
                             str(src.get("engine") or "idj"),
                             bool(src.get("enabled", True))))
                continue
            if _is_non_cms_source(src):
                continue
            rows.append(("cms", str(src.get("id") or ""),
                         str(src.get("api") or ""), bool(src.get("adult"))))
        # Include category/routing policy so a classification update cannot reuse
        # a snapshot created by an older taxonomy.
        policy = {
            "schema": CATALOG_SCHEMA_VERSION,
            "welfare": _welfare_on(),
            "categories": list(CATALOG_DEFS.items()),
            "welfare_categories": list(WELFARE_CATS),
        }
        return json.dumps({"sources": sorted(rows), "policy": policy},
                          ensure_ascii=False, separators=(",", ":"))

    @staticmethod
    def _cms_route_signature(sources: list[dict]) -> str:
        """仅 CMS 拓扑+分类策略的签名（不含 idj/guoapp 合成源）。

        合成路由浏览时动态合并（_routes_for），成人插件安装/启停/
        删除不改变任何 CMS 分类表与探测结果；把它们混进全量签名会
        让每次插件变化都触发全部 CMS 源重拉分类+重探（真机日志
        10 分钟 8 轮建库、5 轮纯因 synthetic 变化）。拆开后合成-only
        变化走快路径零网络。"""
        rows = [("cms", str(src.get("id") or ""),
                 str(src.get("api") or ""), bool(src.get("adult")))
                for src in sources
                if not _is_adult_shortdrama_source(src)
                and not _is_non_cms_source(src)]
        policy = {
            "schema": CATALOG_SCHEMA_VERSION,
            "welfare": _welfare_on(),
            "categories": list(CATALOG_DEFS.items()),
            "welfare_categories": list(WELFARE_CATS),
        }
        return json.dumps({"sources": sorted(rows), "policy": policy},
                          ensure_ascii=False, separators=(",", ":"))

    @staticmethod
    def _read_route_state_file() -> dict | None:
        try:
            if (not ROUTE_STATE.exists()
                    or time.time() - ROUTE_STATE.stat().st_mtime > ROUTE_STATE_TTL):
                return None
            raw = json.loads(ROUTE_STATE.read_text(encoding="utf-8"))
            return raw if isinstance(raw, dict) else None
        except (OSError, ValueError, TypeError):
            _log.debug("catalog route state file read failed", exc_info=True)
            return None

    async def _load_route_state(self, sources: list[dict]) -> bool:
        signature = self._route_signature(sources)
        with self._lock:
            if self._route_state_loaded:
                return (bool(self._routes)
                        and self._route_state_signature == signature
                        and time.time() - self._updated <= ROUTE_STATE_TTL)
            # In-memory state always wins over disk, but is valid only for the
            # configuration that produced it.
            if self._classes or self._routes:
                self._route_state_loaded = True
                self._route_state_signature = signature
                return False
            self._route_state_loaded = True
            self._route_state_signature = signature
            generation = self._cache_generation
        raw = await asyncio.to_thread(self._read_route_state_file)
        if raw is None or raw.get("schema") != CATALOG_SCHEMA_VERSION:
            return False
        if raw.get("signature") != signature:
            # 仅合成源变化（cms 签名一致）：盘上 CMS 路由仍有效，
            # 载入作基底后由 owner 快路径只更新合成底稿，不全量重探。
            if raw.get("cms_signature") != self._cms_route_signature(sources):
                return False
        classes = raw.get("classes") or {}
        routes = raw.get("routes") or {}
        if not isinstance(classes, dict) or not isinstance(routes, dict):
            return False
        # 路由状态里的叶子按**当时的**关键词表归类；升级后关键词表可能演进
        # （如新增/调整海外·动漫判定），旧盘态会把动漫类目一直错挂在海外剧集
        # （真机串分类根因）。这里逐叶子复算并**就地改写**不一致的条目，
        # 修完顺手落盘；不再整份作废触发全量重探（大库升级后每次启动都要
        # 重探一轮，且短剧叶子因父类信息未落盘会永远判不一致）。
        _t0 = time.perf_counter()
        try:
            fixed, dropped = revalidate_route_classes(classes, self._source_by_id)
        except Exception:  # noqa: BLE001
            _log.debug("route state revalidate failed", exc_info=True)
            fixed = dropped = 0
        _elapsed_ms = (time.perf_counter() - _t0) * 1000.0
        repaired = bool(fixed or dropped)
        if repaired:
            _log.info("route state repaired: %d reclassified, %d dropped (%.1fms)",
                      fixed, dropped, _elapsed_ms)
        else:
            _log.debug("route state revalidated: %.1fms", _elapsed_ms)
        with self._lock:
            if generation != self._cache_generation or not self._route_state_loaded:
                return False
            self._classes = classes
            self._routes = routes
            self._updated = float(raw.get("updated") or time.time())
            self._route_state_signature = signature
            self._cms_signature = self._cms_route_signature(sources)
        _log.info("catalog routes restored from disk: %d routes", len(routes))
        if repaired:
            # 修好的盘态写回去，下次启动不用再复算一遍。
            await self._persist_route_state(sources, generation)
        return bool(routes)

    @staticmethod
    def _write_route_state(data: dict) -> None:
        try:
            ROUTE_STATE.parent.mkdir(parents=True, exist_ok=True)
            tmp = ROUTE_STATE.with_suffix(".tmp")
            tmp.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
            tmp.replace(ROUTE_STATE)
        except Exception:
            _log.debug("catalog route state persist failed", exc_info=True)

    async def _persist_route_state(self, sources: list[dict],
                                   generation: int | None = None) -> None:
        # Snapshot under the lock, then write off the event loop. Route refreshes
        # can contain hundreds of entries and should not block request handling.
        with self._lock:
            if generation is not None and generation != self._cache_generation:
                return
            signature = self._route_signature(sources)
            self._route_state_sequence += 1
            sequence = self._route_state_sequence
            data = {"schema": CATALOG_SCHEMA_VERSION,
                    "sequence": sequence,
                    "signature": signature,
                    "cms_signature": self._cms_route_signature(sources),
                    "updated": self._updated,
                    "classes": {k: [dict(item) for item in items]
                                for k, items in self._classes.items()},
                    "routes": {k: [dict(item) for item in items]
                               for k, items in self._routes.items()}}
        await asyncio.to_thread(self._write_route_state_if_current,
                                data, generation, sequence)

    def _write_route_state_if_current(self, data: dict,
                                      generation: int | None,
                                      sequence: int) -> None:
        with self._route_state_lock:
            with self._lock:
                if generation is not None and generation != self._cache_generation:
                    return
                if sequence != self._route_state_sequence:
                    return
            self._write_route_state(data)

    async def refresh_routes(self, sources: list[dict],
                             force: bool = False) -> dict[str, Any]:
        """建库入口：owner 在独立任务里跑，调用方只 shield 等状态。

        建库各阶段串行最坏 REFRESH_TOTAL_BUDGET（360s），远超调用方
        90s 等待预算。旧实现 owner 就是第一个调用方本身，wait_for 到点
        把 owner 一并取消，建库永远跑不完（follower 的 shield 只护
        follower）。现在首个调用方只负责点火 owner 任务，所有调用方
        （含首个）都 shield 等它：等待超时/调用方取消只放弃等待，
        owner 在后台跑完并落盘；并发调用搭同一轮（单飞不变）。
        """
        task = self._refresh_task
        if task is None or task.done():
            self._refreshing = True
            task = self._create_background_task(
                self._refresh_routes_guarded(sources, force),
                name="catalog-refresh-routes")
            self._refresh_task = task
        return await asyncio.shield(task)

    async def _refresh_routes_guarded(self, sources: list[dict],
                                      force: bool) -> dict[str, Any]:
        # owner 失败不把异常抛给每个等待者（旧 follower 语义：拿到
        # 当前状态）；旧路由保留继续服务，下一轮刷新重试。
        try:
            return await self._refresh_routes_owner(sources, force)
        except Exception:
            _log.warning("catalog refresh_routes failed", exc_info=True)
            return self.status()

    async def _refresh_routes_owner(self, sources: list[dict],
                                    force: bool = False) -> dict[str, Any]:
        # 只有苹果 CMS 源能走分类表深翻；T4 与 spider/drpy/catvod/xsrc
        # 均非 CMS 协议（spider:// 等），当成 CMS 请求只会报 UnsupportedProtocol
        # 且独立库恒为空，故在入口一并排除。
        # Snapshot source fields once: callers may reload config while probing runs.
        # sources 保留全量（含 idj 合成路由源，供签名/合成判定）；
        # CMS 分类探测只走 cms_sources。
        sources = [dict(s) for s in sources]
        with self._lock:
            # 源重新出现（重装）解除删除墓碑，缓存可正常回写。
            self._forgotten_sources.difference_update(
                str(s.get("id") or "") for s in sources)
        cms_sources = [s for s in sources if not _is_non_cms_source(s)]
        synthetic_routes = ai_adult_synthetic_routes(sources)
        _class_timed_out = False
        try:
            # force=True：不走盘上路由的快速恢复（定时清理/手动重建时用），
            # 直接全量重探；失败时旧路由仍留在内存里继续服务，绝不先清空。
            if not force and await self._load_route_state(sources):
                return self.status()
            generation = self._cache_generation
            _t_refresh0 = time.monotonic()
            # 合成-only 快路径：CMS 拓扑未变且已有路由时，成人插件
            # 安装/启停/删除只更新 ai_adult 合成底稿并落盘，零网络
            # （浏览侧本就动态合并，行为不变）；不刷新 _updated，
            # CMS 新鲜度口径不变。福利开关在 cms 签名 policy 内，
            # 开关变化不会误走快路径。
            if (not force and self._routes
                    and self._cms_signature is not None
                    and self._cms_signature
                    == self._cms_route_signature(sources)
                    and time.time() - self._updated <= ROUTE_STATE_TTL):
                _src_ids = {str(x.get("id") or "") for x in sources}
                with self._lock:
                    _key = self._scope_key(AGG_SCOPE, AI_ADULT_CAT)
                    _cms_routes = [r for r in self._routes.get(_key, [])
                                   if r.get("kind") != "idj"]
                    if _welfare_on():
                        self._routes[_key] = _merge_ai_adult_routes(
                            _cms_routes, synthetic_routes)
                    # 修剪已删除源的 standalone 作用域键，防复活。
                    for _k in [k for k in self._routes
                               if ":" in k
                               and k.split(":", 1)[0] != AGG_SCOPE
                               and k.split(":", 1)[0] not in _src_ids]:
                        self._routes.pop(_k, None)
                    self._route_state_signature = \
                        self._route_signature(sources)
                await self._persist_route_state(sources, generation)
                _log.info("catalog routes synthetic-only update: "
                          "synthetic=%d (no CMS reprobe)",
                          len(synthetic_routes))
                return self.status()
            # 上游同位置走 netutil.async_client（按代理模式直连/走代理/自动切代理），
            # 与本文件 _load_page 的两处用法一致。
            async with netutil.async_client(
                    timeout=HTTP_TIMEOUT) as client:
                _cls_sem = asyncio.Semaphore(4)

                async def _load_cls(s):
                    async with _cls_sem:
                        await self._load_source_classes(client, s)

                # 分类表总时限：此前 gather 无上限，154 源 × 信号量 4 ×
                # 单请求 12s 最坏数分钟且无界（慢源 DNS/连接阶段更久）。
                # 超时只取消未完成的，已拉到的分类表保留；未拉到的源
                # 沿用旧分类表（_load_source_classes 失败保留口径），
                # 并按 partial 合并保留旧路由，不整批缩水。
                _cls_res, _class_timed_out = await _gather_partial(
                    [_load_cls(s) for s in cms_sources],
                    timeout=REFRESH_CLASS_LIST_TIMEOUT)
                if _class_timed_out:
                    _log.warning(
                        "catalog class list timeout after %.0fs, "
                        "partial classes (%d sources)",
                        REFRESH_CLASS_LIST_TIMEOUT, len(cms_sources))

            # 每个源每类先探测一个代表性叶子；首选超时/空时，回退探测该类下
            # 其它叶子，选能连通且页数最多的（部分私有源个别分类响应很慢）。
            # all_by_cat[(sid,cat)] = [cl,...]，首个为首选。
            all_by_cat: dict[tuple[str, str], list[dict]] = {}
            order: list[tuple[str, str]] = []
            # 只探当前启用源：已停用源的旧分类表不得复活其路由。
            _cur_ids = {str(s.get("id") or "") for s in cms_sources}
            with self._lock:
                for _sid in [k for k in self._classes if k not in _cur_ids]:
                    self._classes.pop(_sid, None)
                _classes_items = list(self._classes.items())
            for sid, classes in _classes_items:
                per_cat: dict[str, list[dict]] = {}
                for cl in classes:
                    cat = cl.get("cat")
                    if cat:
                        per_cat.setdefault(cat, []).append(cl)
                for cat, cls in per_cat.items():
                    key = (sid, cat)
                    all_by_cat[key] = cls
                    order.append(key)
            # 福利类优先探测：慢源排队时 ai_adult 等先探，避免总时限
            # 到点时福利类还没轮到、整类无路由。
            _welfare_set = set(WELFARE_CATS)
            order.sort(key=lambda k: 0 if k[1] in _welfare_set else 1)
            probed: dict[tuple[str, str], dict] = {}
            # 轮内首屏缓存：derived 候选叶子常刚被 round1/rescue 探过，
            # 复用同一页判定，零陈旧、省一次回源。
            _first_page: dict[tuple[str, str], tuple[list, int]] = {}
            # ai_adult 派生路由（候选叶子逐条过滤后建，见下方探测段）
            derived_routes: list[dict] = []

            probe_sem = asyncio.Semaphore(PROBE_CONCURRENCY)

            async with netutil.async_client(
                    timeout=HTTP_TIMEOUT) as client:
                async def probe_one(sid, cat, cl):
                    # 探测有界并发：首轮 + rescue 共用同一信号量，约 100 路
                    # (源,类) 探测突发变为最多 PROBE_CONCURRENCY 路在途。
                    async with probe_sem:
                        source = self._source_by_id(sid)
                        if not source:
                            return None
                        try:
                            _lst, pc = await _fetch_category_page(
                                client, source, cl["type_id"], 1)
                        except Exception:
                            _log.debug("probe_one failed: sid=%s", sid, exc_info=True)
                            return {"_probe_failed": True}
                        _first_page[(sid, str(cl["type_id"]))] = (_lst, pc)
                        if not _lst:
                            return {"_probe_failed": True}
                        return {"source_id": sid, "type_id": cl["type_id"],
                                "type_name": cl["type_name"],
                                "pagecount": int(pc or 0)}

                # 第一轮：每个 (源,类) 只探首选（总时限 150s，超时用已探结果建库，
                # 不让管理页长期停在“建库中”）
                first, _timed_out = await _gather_partial(
                    [probe_one(sid, cat, all_by_cat[(sid, cat)][0])
                     for sid, cat in order],
                     timeout=REFRESH_PROBE_TIMEOUT)
                _probe_partial = bool(_timed_out) or _class_timed_out
                if _timed_out:
                    _log.warning("catalog probe round1 timeout, partial routes")
                missing: list[tuple[str, str]] = []
                _tried_failed: set[tuple[str, str]] = set()
                for (sid, cat), res in zip(order, first):
                    if isinstance(res, dict) and not res.get("_probe_failed"):
                        probed[(cat, sid)] = res
                    else:
                        missing.append((sid, cat))
                        if isinstance(res, dict):
                            _tried_failed.add((sid, cat))

                # 第二轮：对首轮失败/空的(源,类)，并发尝试其余叶子，取页数最多者
                async def rescue(sid, cat):
                    # 首叶已探且失败/空：不再重试同一叶（旧实现再吃
                    # 一次 12s 超时，是探测阶段恒定 ~25s 的主因）；
                    # 首叶没轮到（round1 总时限取消）才含首叶。
                    _all = all_by_cat[(sid, cat)]
                    cls = (_all[1:4] if (sid, cat) in _tried_failed
                           else _all[:4])
                    if not cls:
                        return
                    res, _to = await _gather_partial(
                        [probe_one(sid, cat, cl) for cl in cls],
                        timeout=REFRESH_RESCUE_LEAF_TIMEOUT)
                    ok = [r for r in res if isinstance(r, dict)
                          and not r.get("_probe_failed")]
                    if ok:
                        ok.sort(key=lambda r: -(r.get("pagecount") or 0))
                        probed[(cat, sid)] = ok[0]
                        # 记录备用叶子，供翻页超时/空页时同类并发竞速回退
                        self._fallbacks[(sid, cat)] = ok[1:7]
                _res, _timed_out = await _gather_partial(
                    [rescue(s, c) for s, c in missing],
                    timeout=REFRESH_RESCUE_TIMEOUT)
                _probe_partial = _probe_partial or bool(_timed_out)
                if _timed_out:
                    _log.warning("catalog probe rescue timeout, partial routes")

                # ai_adult 派生路由：显式路由不足时，探候选叶子
                # （擦边短剧/AI短剧/AI漫剧）第一页，按标题/备注成人
                # 信号逐条过滤，命中足够才建派生路由。显式路由排在
                # 派生前面（见 routes_for_scope），派生只作补充/兜底；
                # 候选整类不进 ai_adult，叶子原归属不变。
                _explicit_ai = [r for (c2, _s), r in probed.items()
                                if c2 == AI_ADULT_CAT]
                if _welfare_on() and len(_explicit_ai) < _AI_ADULT_EXPLICIT_ENOUGH:
                    # 每优先级配额，避免擦边叶子占满名额、AI短剧/漫剧
                    # 根本探不到；同优先级内成人叶子多的源优先。
                    _quota = {0: 12, 1: 8, 2: 8}
                    _cand: list[tuple[int, str, dict]] = []
                    for _sid, _cls in _classes_items:
                        if _sid not in _cur_ids:
                            continue
                        _adult_n = sum(1 for cl in _cls
                                       if cl.get("cat") in WELFARE_CATS)
                        for cl in _cls:
                            _prio = _ai_adult_candidate_priority(
                                str(cl.get("type_name") or ""))
                            if _prio is None:
                                continue
                            _cand.append((_prio, _sid, cl, _adult_n))
                    _cand.sort(key=lambda x: (x[0], -x[3], x[1]))
                    _picked: list[tuple[int, str, dict]] = []
                    _used: dict[int, int] = {}
                    for _prio, _sid, _cl, _n in _cand:
                        if _used.get(_prio, 0) >= _quota.get(_prio, 0):
                            continue
                        _used[_prio] = _used.get(_prio, 0) + 1
                        _picked.append((_prio, _sid, _cl))

                    async def probe_candidate(prio, sid, cl):
                        async with probe_sem:
                            source = self._source_by_id(sid)
                            if not source:
                                return None
                            _cached = _first_page.get((sid, str(cl["type_id"])))
                            if _cached is not None:
                                _lst, pc = _cached
                            else:
                                try:
                                    _lst, pc = await _fetch_category_page(
                                        client, source, cl["type_id"], 1)
                                except Exception:
                                    _log.debug("ai_adult candidate probe failed: "
                                               "sid=%s", sid, exc_info=True)
                                    return None
                            hits, sample = _ai_adult_probe_hits(
                                _lst, str(cl.get("type_name") or ""))
                            if (hits < _AI_ADULT_DERIVED_MIN_HITS
                                    or not sample
                                    or hits / sample < _AI_ADULT_DERIVED_MIN_RATIO):
                                return None
                            pc = int(pc or 0)
                            # est_total 按第一页命中率折算，不拿候选类
                            # 整类页数×20 报虚数；页数未知时只报已
                            # 探到的命中数（保守，不虚报）。
                            est = (int(round(min(pc, MAX_PAGES) * PAGE_SIZE
                                             * hits / sample))
                                   if pc > 0 else hits)
                            return {"source_id": sid,
                                    "type_id": cl["type_id"],
                                    "type_name": cl["type_name"],
                                    "pagecount": pc,
                                    "derived": True,
                                    "derived_from": cl["type_name"],
                                    "derived_hits": hits,
                                    "derived_sample": sample,
                                    "est_total": max(est, hits),
                                    "_prio": prio}

                    _dres, _dto = await _gather_partial(
                        [probe_candidate(p, s, cl) for p, s, cl in _picked],
                        timeout=REFRESH_DERIVED_TIMEOUT)
                    if _dto:
                        _probe_partial = True
                        _log.warning("ai_adult candidate probe timeout, "
                                     "partial derived routes")
                    _ok = [r for r in _dres if isinstance(r, dict)]
                    # 命中多、命中率高、优先级高的排前面；每源最多
                    # 两条派生路由，聚合回退不被单源占满。
                    _ok.sort(key=lambda r: (-r["derived_hits"],
                                            -(r["derived_hits"]
                                              / max(1, r["derived_sample"])),
                                            r["_prio"]))
                    _per_src: dict[str, int] = {}
                    for r in _ok:
                        if _per_src.get(r["source_id"], 0) >= 2:
                            continue
                        _per_src[r["source_id"]] = \
                            _per_src.get(r["source_id"], 0) + 1
                        r.pop("_prio", None)
                        derived_routes.append(r)
                        if len(derived_routes) >= 10:
                            break
                    _log.info(
                        "ai_adult derived routes: explicit=%d probed=%d "
                        "derived=%d %s",
                        len(_explicit_ai), len(_picked),
                        len(derived_routes),
                        [(r["source_id"], r["type_name"],
                          r["derived_hits"], r["derived_sample"])
                         for r in derived_routes])

            def routes_for_scope(scope: str) -> dict[str, list[dict]]:
                out: dict[str, list[dict]] = {}
                # 福利分类由 welfare_library_enabled 独立开关控制：
                # 开关开 → 聚合与单源独立库都纳入 ADULT 池；开关关 → 一律不建。
                cats = list(dict.fromkeys(CATS + (list(WELFARE_CATS) if _welfare_on() else [])))
                for cat in cats:
                    if scope == AGG_SCOPE:
                        rs = [probed[(cat, sid)] for (c2, sid) in probed if c2 == cat]
                        rs.sort(key=lambda r: -(r.get("pagecount") or 0))
                        if cat == AI_ADULT_CAT:
                            # 显式 CMS → 合成 idj/guoapp → 派生 CMS，
                            # 同 (源,叶子) 去重；福利关时 synthetic 为空、
                            # 且 ai_adult 不在 cats 里，整库不建。
                            rs = _merge_ai_adult_routes(
                                rs + derived_routes, synthetic_routes)
                        # 聚合：首选最深的源，并附带其余可深翻源做回退
                        out[cat] = rs
                    else:
                        # 单源独立库：不依赖建库探测是否成功——直接纳入该类下
                        # 全部叶子（探测到页数的排前面，未探测到的用 MAX_PAGES
                        # 兜底），取页时并发抓取合并、天然容错慢/超时叶子。
                        by_id = {}
                        seed = []
                        hit = probed.get((cat, scope))
                        if hit:
                            seed.append(hit)
                        seed.extend(self._fallbacks.get((scope, cat), []))
                        for r in seed:
                            by_id[r["type_id"]] = r
                        for cl in self._classes.get(scope, []):
                            if cl.get("cat") == cat and cl["type_id"] not in by_id:
                                by_id[cl["type_id"]] = {
                                    "source_id": scope,
                                    "type_id": cl["type_id"],
                                    "type_name": cl["type_name"],
                                    "pagecount": MAX_PAGES}
                        rs = list(by_id.values())
                        rs.sort(key=lambda r: -(r.get("pagecount") or 0))
                        if cat == AI_ADULT_CAT and derived_routes:
                            # 单源独立库同样带该源的派生路由（排在显式
                            # 叶子之后），否则聚合库有内容、独立库为空。
                            rs = rs + [r for r in derived_routes
                                       if r.get("source_id") == scope
                                       and r["type_id"] not in by_id]
                        out[cat] = rs
                return out

            new_routes: dict[str, list[dict]] = {}
            agg = routes_for_scope(AGG_SCOPE)
            # 瞬时探测失败保留旧路由：红果引擎启动等高负载时刻触发的
            # 重建里，某源分类页超时/空页会让整类（如 ai_adult）路由
            # 被替换为空并落盘，前端显示「暂无可用分类」。旧路由的源
            # 仍在启用列表且分类表里仍有该类叶子时保留旧路由；
            # 源被停用/分类真消失时不保留，正常下架。
            _src_ids = {str(s.get("id") or "") for s in sources}
            with self._lock:
                _old_routes = {k: list(v) for k, v in self._routes.items()}
                _classes_snap = {k: list(v) for k, v in self._classes.items()}

            def _route_alive(route: dict, cat: str) -> bool:
                """旧路由的叶子是否还在分类表里（保留判定）。

                派生路由的叶子归原库（adult/shortdrama/ai_comic），
                分类表里没有 ai_adult 叶子——按候选叶子 type_id 还在
                判定，否则派生路由一遇探测失败就被丢弃且无法自愈。
                """
                if cat == AI_ADULT_CAT and route.get("kind") == "idj":
                    # 合成路由无 CMS 分类表：源仍启用且仍是成人短剧
                    # 插件即保留（probe partial 不丢批）；停用/删除/
                    # 改成非成人则不保留，正常下架。健康冷却由动态
                    # 入选判定，落盘底稿保留不等于当前入选。
                    src = next((s for s in sources
                                if str(s.get("id") or "")
                                == str(route.get("source_id") or "")), None)
                    return bool(src and src.get("enabled", True)
                                and _is_adult_shortdrama_source(src))
                leaves = _classes_snap.get(
                    str(route.get("source_id") or ""), [])
                if any(cl.get("cat") == cat for cl in leaves):
                    return True
                if cat == AI_ADULT_CAT and route.get("derived"):
                    return any(
                        str(cl.get("type_id")) == str(route.get("type_id"))
                        and _ai_adult_candidate_priority(
                            str(cl.get("type_name") or "")) is not None
                        for cl in leaves)
                return False

            for cat, rs in agg.items():
                if rs and _probe_partial:
                    # probe 超时 partial：已探到的不丢，未探到的旧路由
                    # （源仍启用且分类叶子仍在）合并保留，不让一次超时
                    # 把 ai_adult 等库的路由整批缩水；下轮探通自然换新。
                    _have_rs = {(str(r.get("source_id") or ""),
                                 str(r.get("type_id"))) for r in rs}
                    _kept = [r for r in _old_routes.get(
                        self._scope_key(AGG_SCOPE, cat), [])
                        if str(r.get("source_id") or "") in _src_ids
                        and (str(r.get("source_id") or ""),
                             str(r.get("type_id"))) not in _have_rs
                        and _route_alive(r, cat)]
                    if _kept:
                        _log.info("catalog routes retained on probe "
                                  "partial: cat=%s kept=%d", cat, len(_kept))
                        rs = (_merge_ai_adult_routes(
                            rs + _kept, synthetic_routes)
                            if cat == AI_ADULT_CAT else rs + _kept)
                if not rs:
                    old = [r for r in _old_routes.get(
                        self._scope_key(AGG_SCOPE, cat), [])
                        if str(r.get("source_id") or "") in _src_ids
                        and _route_alive(r, cat)]
                    if old:
                        _log.info("catalog route retained on probe failure: "
                                  "cat=%s routes=%d", cat, len(old))
                        rs = old
                    else:
                        # 自愈：旧路由此前已被清空落盘时 retained 无从保留；
                        # 分类表里仍有该类叶子就用叶子种子路由（同单源独立
                        # 库策略），取页时容错慢叶子，库先恢复可用，
                        # 下轮探测成功后换真实页数路由。
                        seed = [{"source_id": sid, "type_id": cl["type_id"],
                                 "type_name": cl["type_name"],
                                 "pagecount": MAX_PAGES}
                                for sid in _src_ids
                                for cl in _classes_snap.get(sid, [])
                                if cl.get("cat") == cat]
                        if seed:
                            _log.info("catalog route seeded from classes: "
                                      "cat=%s routes=%d", cat, len(seed))
                            rs = seed[:20]
                new_routes[self._scope_key(AGG_SCOPE, cat)] = rs
            for sid in self.standalone_scopes():
                for cat, rs in routes_for_scope(sid).items():
                    if not rs and cat == AI_ADULT_CAT:
                        # 派生探测本轮失败时保留旧派生路由（候选叶子
                        # 还在），与聚合保留同口径，不整库闪空。
                        rs = [r for r in _old_routes.get(
                            self._scope_key(sid, cat), [])
                            if r.get("derived") and _route_alive(r, cat)]
                    if rs:
                        new_routes[self._scope_key(sid, cat)] = rs
            with self._lock:
                if generation != self._cache_generation:
                    return self.status()
                # 清理已不再需要的作用域缓冲
                valid_keys = set(new_routes.keys())
                self._routes = new_routes
                self._route_state_signature = self._route_signature(sources)
                self._cms_signature = self._cms_route_signature(sources)
                # 路由换代：子类页数是按旧路由探出来的，一并作废，下次翻页重填。
                self._subcat_pc.clear()
                for d in (self._seen_guids, self._dense, self._scanned_page):
                    for k in list(d.keys()):
                        if k not in valid_keys:
                            d.pop(k, None)
                self._updated = time.time()
            await self._persist_route_state(sources, generation)
            # 重建完成日志：每类叶子/路由数一眼定位空库（此前成功路径
            # 无日志，刷新后无法确认重建结果）。
            _leaf_counts: dict[str, int] = {}
            for _cls in _classes_snap.values():
                for _cl in _cls:
                    _c = str(_cl.get("cat") or "")
                    if _c:
                        _leaf_counts[_c] = _leaf_counts.get(_c, 0) + 1
            _log.info("catalog refresh stages: total_ms=%d "
                      "cms_sources=%d probed=%d missing=%d",
                      int((time.monotonic() - _t_refresh0) * 1000),
                      len(cms_sources), len(probed), len(missing))
            _log.info(
                "catalog routes refreshed: %s",
                {c: {"leaves": _leaf_counts.get(c, 0),
                     "routes": len(new_routes.get(
                         self._scope_key(AGG_SCOPE, c), []))}
                 for c in agg})
            if _welfare_on():
                _log.info("ai_adult synthetic routes: %d %s",
                          len(synthetic_routes),
                          [(r["source_id"], r.get("engine"))
                           for r in synthetic_routes])
            if (_welfare_on() and not _leaf_counts.get(AI_ADULT_CAT)
                    and not new_routes.get(
                        self._scope_key(AGG_SCOPE, AI_ADULT_CAT))):
                # ai_adult 0 叶子且派生也没建出路由的诊断：列出各源
                # 分类表里带 ai/成人/擦边/伦理/情色 的近似类目名，
                # 一眼看出是词表没覆盖、候选命中不足还是源根本没有
                # 相关分类（不猜、不放宽判定）。派生已建库时不报警。
                _near = sorted({
                    str(_cl.get("type_name") or "")
                    for _cls in _classes_snap.values() for _cl in _cls
                    if any(k in str(_cl.get("type_name") or "").lower()
                           for k in ("ai", "成人", "擦边", "擦邊",
                                     "伦理", "情色"))})
                _log.warning(
                    "ai_adult leaves=0; near-miss category names: %s",
                    _near[:30])
            warm_scopes = [sid for sid in self.standalone_scopes()
                           if any(self.available(c, sid) for c in
                                  (list(dict.fromkeys(CATS + (list(WELFARE_CATS) if _welfare_on() else [])))))]
            for sid in warm_scopes:
                old = self._standalone_warm_tasks.get(sid)
                if old is not None and not old.done():
                    continue
                task = self._create_background_task(self.warm_standalone(sid),
                                                  name=f"catalog-warm-{sid}")
                self._standalone_warm_tasks[sid] = task
                task.add_done_callback(_log_background_task)
                task.add_done_callback(
                    lambda done, sid=sid: self._standalone_warm_tasks.pop(sid, None))
            # 4K 派生预热：源没有 4K 分类时，后台先翻电影页把 4K 片抄进
            # uhd 密集列表——库卡才有海报、首次点开才有内容；只在 uhd
            # 还是空的时候跑一次（密集列表在路由刷新时保留，不会反复跑）。
            if (not self._routes.get(self._scope_key(AGG_SCOPE, "uhd"))
                    and self._routes.get(self._scope_key(AGG_SCOPE, "movie"))
                    and not self._dense.get(self._scope_key(AGG_SCOPE, "uhd"))):
                task = self._create_background_task(self.get_window("uhd", 0, 40), name="catalog-warm-uhd")
                task.add_done_callback(_log_background_task)
        finally:
            result = self.status()
            # 只清自己这一轮：reset/新一轮已接管时不误清新 owner 状态。
            if self._refresh_task is asyncio.current_task():
                self._refresh_task = None
                self._refreshing = False
        return result

    async def _load_source_classes(self, client: httpx.AsyncClient, source: dict):
        # 非 http(s) api（如 drpy://x.js）不是 CMS 接口，直接跳过：交给
        # _fetch_class_list 会把 "drpy://..." 当 URL 请求，httpx 报
        # UnsupportedProtocol。
        api = str(source.get("api") or "")
        if not api.lower().startswith(("http://", "https://")):
            _log.info("_load_source_classes skipped non-http source: id=%s",
                      source.get("id"))
            return
        try:
            cls = filter_category_list(await _fetch_class_list(client, source))
        except (httpx.HTTPError, TimeoutError, OSError, ValueError, TypeError):
            _log.debug("_load_source_classes failed: source=%s", source, exc_info=True)
            # 瞬时失败保留旧分类表：清空会让该源全部类别路由在本次
            # 重建中消失（如红果启动高负载时成人源超时 → ai_adult 没了）。
            with self._lock:
                if self._classes.get(source["id"]):
                    _log.info("catalog classes retained on fetch failure: "
                              "source=%s", source.get("id"))
                    return
            cls = []
        if not cls:
            with self._lock:
                if self._classes.get(source["id"]):
                    _log.info("catalog classes retained on empty fetch: "
                              "source=%s", source.get("id"))
                    return
        # 只取叶子子类：苹果CMS 的父类（电影片/连续剧…）不聚合子类、只有零星条目，
        # 真正可深翻的是动作片/国产剧这类子分类。
        parent_ids = {str(x.get("type_id")) for x in cls}
        pids_with_child = {str(x.get("type_pid") or "0") for x in cls
                           if str(x.get("type_pid") or "0") not in ("", "0")}
        norm = []
        adult_allowed = bool(source.get("adult"))
        # Explicit short-drama parent categories are authoritative for child
        # leaves whose names (e.g. 都市/逆袭) carry no type signal themselves.
        parent_cat = {str(x.get("type_id")): classify_source_class(
            str(x.get("type_name") or ""), adult_allowed) for x in cls}
        # 显式命中福利关键词的父类 pid：只有这些父类的福利归属可被子类继承。
        parent_explicit_welfare = {
            str(x.get("type_id"))
            for x in cls
            if welfare_cat_hit(str(x.get("type_name") or "")) is not None}
        for x in cls:
            try:
                tid = x.get("type_id")
                pid = str(x.get("type_pid") or "0")
                name = str(x.get("type_name") or "")
                cat = resolve_leaf_cat(name, pid, parent_cat, adult_allowed,
                                       parent_explicit_welfare)
                if tid is None or cat is None:
                    continue
                is_leaf = pid != "0" or str(tid) not in pids_with_child
                if not is_leaf:
                    continue
                leaf = {"type_id": tid, "type_name": name,
                        "type_pid": pid, "cat": cat}
                # 记录父类继承来源，供 revalidate 区分“真继承”与“错分类”：
                # 叶子自身无显式福利命中、且 cat 与父类一致时才是继承。
                if (cat in WELFARE_CATS and welfare_cat_hit(name) is None
                        and parent_cat.get(pid) == cat):
                    leaf["inherited_from"] = cat
                norm.append(leaf)
            except Exception:
                _log.debug("_load_source_classes failed: source=%s", source, exc_info=True)
                continue
        _near_miss = sorted({
            str(x.get("type_name") or "") for x in cls
            if any(k in str(x.get("type_name") or "").lower()
                   for k in ("ai", "成人", "擦边", "擦邊", "伦理", "情色"))
            and resolve_leaf_cat(
                str(x.get("type_name") or ""),
                str(x.get("type_pid") or "0"),
                parent_cat, adult_allowed,
                parent_explicit_welfare) != AI_ADULT_CAT})
        if _near_miss and _welfare_on():
            _log.info("ai_adult near-miss categories: source=%s names=%s",
                      source.get("id"), _near_miss[:20])
        with self._lock:
            self._classes[source["id"]] = norm

    def _source_by_id(self, sid: str) -> dict | None:
        try:
            from config import config
            return next((s for s in config.all_sources() if s["id"] == sid), None)
        except Exception:
            _log.debug("_source_by_id failed: sid=%s", sid, exc_info=True)
            return None

    def cat_for_source_type(self, source_id: str, type_id) -> str | None:
        """(source_id, type_id) → 该源分类路由的 cat；路由未加载/无匹配返回 None。

        供聚合搜索 brief 补 ``catalog_route`` 用：搜索返回的 vod 自带
        type_id，与建库时抓到的分类表（``_classes``）同一 id 空间；
        cat 由建库时的 ``classify_source_class`` 定，与分类库路由一致。
        """
        if not source_id or type_id is None or str(type_id) == "":
            return None
        tid = str(type_id)
        with self._lock:
            for cl in self._classes.get(source_id, []) or []:
                if str(cl.get("type_id")) == tid:
                    return cl.get("cat") or None
        return None

    def status(self) -> dict[str, Any]:
        with self._lock:
            cats = list(CATALOG_CATEGORIES)
            if _welfare_on():
                cats.extend((cat, catalog_title(cat), catalog_mdb(cat))
                            for cat in WELFARE_CATS)

            def _cat_status(cat: str) -> dict[str, Any]:
                routes = self._routes_for(AGG_SCOPE, cat)
                first = routes[0] if routes else {}
                if cat == AI_ADULT_CAT:
                    # 状态页数按 total 同口径折算（显式/派生/合成
                    # est 求和），不拿派生候选整类页数充数。
                    est = self._ai_adult_est_total(routes)
                    pc = -(-est // PAGE_SIZE) if est > 0 else 0
                else:
                    pc = min(int(first.get("pagecount") or 0), MAX_PAGES)
                return {"routes": len(routes),
                        "source": first.get("source_id", ""),
                        "type_name": first.get("type_name", ""),
                        "pagecount": pc}

            return {
                "updated_at": int(self._updated),
                "categories": {cat: _cat_status(cat)
                               for cat, _, _ in dict.fromkeys(cats)},
            }

    def state_matches(self, sources: list[dict]) -> bool:
        """内存路由是否已按 ``sources`` 当前配置建立（配置/福利开关签名一致）。

        供管理页在“开关切换撞上一次并发刷新”时判断是否需要补跑。
        """
        try:
            sig = self._route_signature(sources)
        except Exception:  # noqa: BLE001
            _log.debug("state_matches signature failed", exc_info=True)
            return False
        with self._lock:
            return self._route_state_signature == sig

    def _uhd_fallback_routes(self, scope: str) -> list[dict]:
        """4K 回退路由：源没有“4K”分类名时，借电影分类的路由翻页，
        再由 _briefs_from_vods 按片名画质信号过滤出真 4K。"""
        with self._lock:
            return list(self._routes.get(self._scope_key(scope, "movie")) or [])

    def subgenres(self, cat: str, scope: str = AGG_SCOPE,
                  limit: int = 12) -> list[str]:
        """某大类下的二级子类名（各源分类表叶子按名字归并），供二级库卡。

        纯本地、零网络：只读已加载的分类表 ``_classes``。名字按“覆盖源数”
        降序、再按 _GENRE_ORDER 的常用顺序排，最多 limit 个。没有子类
        （如派生 4K 库）返回 []，调用方据此不注入二级卡片。
        """
        base, _genre = _split_subcat(cat)
        with self._lock:
            sids = (list(self._classes.keys()) if scope == AGG_SCOPE
                    else [scope])
            counts: dict[str, int] = {}
            names: dict[str, str] = {}
            for sid in sids:
                seen: set[str] = set()
                for cl in self._classes.get(sid) or []:
                    if cl.get("cat") != base:
                        continue
                    name = str(cl.get("type_name") or "").strip()
                    gk = _genre_key(name)
                    if not name or not gk or gk in seen:
                        continue
                    seen.add(gk)
                    counts[gk] = counts.get(gk, 0) + 1
                    names.setdefault(gk, name)
        # 只保留“像子类”的名字：2~6 字，且不是大类自身的名字/别名。
        skip = {_genre_key(catalog_title(base)), _genre_key(base)} | _GENERIC_GENRES
        items = [(gk, nm) for gk, nm in names.items()
                 if 2 <= len(gk) <= 6 and gk not in skip]
        if not items:
            return []

        def _rank(item: tuple[str, str]) -> tuple[int, int, str]:
            gk = item[0]
            pos = next((i for i, k in enumerate(_GENRE_ORDER) if k in gk),
                       len(_GENRE_ORDER))
            return (pos, -counts.get(gk, 0), gk)

        items.sort(key=_rank)
        return [nm for _gk, nm in items[:max(1, int(limit))]]

    def _subcat_routes(self, scope: str, cat: str, genre: str) -> list[dict]:
        """子类路由：从分类表叶子直接构造，聚合作用域每源取一条。

        不走 ``_routes``（那里每个 (源,大类) 只留探测到的代表叶子），
        否则大部分子类会“查无路由”。页数优先用探测结果，未知按 0，
        由 _load_page 首次抓取时回填（见 _subcat_pc）。
        """
        gk = _genre_key(genre)
        if not gk:
            return []
        out: list[dict] = []
        with self._lock:
            sids = (list(self._classes.keys()) if scope == AGG_SCOPE
                    else [scope])
            probed: dict[tuple[str, str], int] = {}
            for r in self._routes.get(self._scope_key(scope, cat)) or []:
                probed[(str(r.get("source_id")), str(r.get("type_id")))] = \
                    int(r.get("pagecount") or 0)
            for sid in sids:
                best = None
                for cl in self._classes.get(sid) or []:
                    if cl.get("cat") != cat:
                        continue
                    if _genre_key(str(cl.get("type_name") or "")) != gk:
                        continue
                    pc = probed.get((sid, str(cl.get("type_id"))), 0)
                    if best is None or pc > best["pagecount"]:
                        best = {"source_id": sid, "type_id": cl["type_id"],
                                "type_name": cl["type_name"],
                                "pagecount": pc}
                if best is not None:
                    out.append(best)
        out.sort(key=lambda r: -int(r.get("pagecount") or 0))
        return out

    def available(self, cat: str, scope: str = AGG_SCOPE) -> bool:
        base, genre = _split_subcat(cat)
        if genre:
            return bool(self._subcat_routes(scope, base, genre))
        if self._routes_for(scope, cat):
            return True
        with self._lock:
            # 4K：没有 4K 分类名、但有电影路由时也可派生；或已从浏览中抄到 4K 片。
            if cat == "uhd":
                if self._routes.get(self._scope_key(scope, "movie")):
                    return True
                return bool(self._dense.get(self._scope_key(scope, "uhd")))
            # ai_adult 降级：probe 超时把路由暂时清空时，
            # 已物化 dense 仍可打开出缓存首屏（福利开关仍由 app 层门控）。
            if cat == AI_ADULT_CAT:
                return bool(self._dense.get(
                    self._scope_key(scope, AI_ADULT_CAT)))
            return False

    def find_brief_by_guid(self, guid: str) -> dict | None:
        """纯本地、零网络：在已缓存的密集列表/分页里按 guid 反查目录片 brief。

        供二级线路墙对“海量库冷片”（非 chart、尚未 remember 进 store）按需
        落库使用；找不到返回 None（调用方再走搜索绑定或返回空）。
        _page_cache 同时兼容早期 (ts, briefs) 与当前 (ts, briefs, ttl) 记录。
        """
        if not guid:
            return None
        with self._lock:
            for briefs in list(self._dense.values()):
                for b in briefs:
                    if b.get("guid") == guid:
                        return b
            for entry in list(self._page_cache.values()):
                briefs = entry[1]
                for b in briefs:
                    if b.get("guid") == guid:
                        return b
        return None

    def pagecount(self, cat: str, scope: str = AGG_SCOPE) -> int:
        base, genre = _split_subcat(cat)
        if genre:
            gk = _genre_key(genre)
            with self._lock:
                pc = int(self._subcat_pc.get((scope, base, gk)) or 0)
            if pc:
                return min(pc, MAX_PAGES)
            # 还没翻过该子类：先按 MAX_PAGES 让 _extend_dense 有上界可翻，
            # 首次抓取成功后 _load_page 回填真实页数，total() 随之收紧。
            return MAX_PAGES
        routes = self._routes_for(scope, cat)
        if not routes and cat == "uhd":
            routes = self._routes_for(scope, "movie")
        if not routes:
            return 0
        if cat == AI_ADULT_CAT and scope == AGG_SCOPE:
            # 合并翻页上界取各路最大页数：合成至多 12 页，CMS
            # 显式/派生更深时继续翻 CMS；显式页数未知按 MAX 兜底。
            pcs = []
            for r in routes:
                pc_r = int(r.get("pagecount") or 0)
                if pc_r <= 0 and not r.get("derived") \
                        and r.get("kind") != "idj":
                    return MAX_PAGES
                pcs.append(pc_r)
            return min(max(pcs), MAX_PAGES) if pcs else 0
        with self._lock:
            pc = int(routes[0].get("pagecount") or 0)
            # 部分源 ac=detail 返回了 list 但缺 pagecount（0）：探测已证明
            # 该分类有内容，按未知页数给 MAX_PAGES 上界（与子类/单源未探测
            # 叶子同策略），避免 total()=0 被前端当成空库而一直“建库中”。
            if pc <= 0:
                return MAX_PAGES
            return min(pc, MAX_PAGES)

    def dense_count(self, cat: str, scope: str = AGG_SCOPE) -> int:
        """已实际找到并去重的条目数（密集列表长度）。"""
        with self._lock:
            return len(self._dense.get(self._scope_key(scope, cat)) or [])

    def cached_dense(self, cat: str, limit: int = 40,
                     scope: str = AGG_SCOPE) -> list[dict]:
        """纯本地、零网络：取某大类已物化的去重密集列表前 limit 条。

        只返回已在内存里的 brief（浏览分类时由 _extend_dense 填入），
        未物化的分类返回 []，不触发任何网络拉取。供详情页关联作品冷启动
        兜底用：新装/未浏览时已浏览池为空，靠它补候选。
        """
        with self._lock:
            dense = self._dense.get(self._scope_key(scope, cat)) or []
            return list(dense[:max(0, int(limit))])

    def dense_fingerprint(self, scope: str = AGG_SCOPE) -> tuple[int, ...]:
        """各大类 dense 长度元组（纯本地、零网络）：详情关联缓存的
        dense 侧指纹。dense 只追加不清零（reset 除外），长度变化即
        代表候选池变化；与 store.titles_version 一起作缓存失效依据。"""
        with self._lock:
            return tuple(len(self._dense.get(self._scope_key(scope, c)) or [])
                         for c in CATS)

    def total(self, cat: str, scope: str = AGG_SCOPE) -> int:
        # 用规范源页数估算 total；最后一页条数未知，前端以空页自然停止。
        # 例外：4K 没有原生路由时是派生库，电影页数 × 20 是虚数——源备注里
        # 没有 4K 信号时库是空的，却报几十条，前端会一直翻空页转圈；
        # 只报实际找到的数，没找到就是 0。
        base, genre = _split_subcat(cat)
        if genre:
            # 子类页数未知时按 MAX_PAGES 给上界（与单源未探测叶子同策略），
            # 首次翻页后收紧为真实页数；不按 dense_count 报，否则前端会
            # 认为只有一页而停止滚动。
            return self.pagecount(cat, scope) * PAGE_SIZE
        if cat == "uhd" and not self._routes.get(self._scope_key(scope, cat)):
            return self.dense_count(cat, scope)
        if cat == AI_ADULT_CAT:
            routes = self._routes_for(scope, cat)
            if scope == AGG_SCOPE:
                # CMS 显式/派生 + 合成 idj/guoapp est 求和（见
                # _ai_adult_est_total）；已物化量更大时以物化量为准，
                # 路由被暂时清空时只报已物化数、不报虚数。
                return max(self._ai_adult_est_total(routes),
                           self.dense_count(cat, scope))
            if routes and routes[0].get("derived"):
                # 单源独立库合并翻全部派生路由，est 求和。
                est = sum(int(r.get("est_total") or 0) for r in routes
                          if r.get("derived"))
                return max(est, self.dense_count(cat, scope))
            return max(self.pagecount(cat, scope) * PAGE_SIZE,
                       self.dense_count(cat, scope))
        return self.pagecount(cat, scope) * PAGE_SIZE

    def routes_stale(self, sources=None) -> bool:
        if (not self._updated) or (time.time() - self._updated) >= CLASS_REFRESH:
            return True
        # 新登记的源（如红果 CMS 源）不在路由表里：不等 6h，立即重探。
        if sources:
            known = set(self._classes.keys())
            for src in sources:
                sid = str(src.get("id") or "")
                if sid and sid not in known and not _is_non_cms_source(src):
                    return True
        # 自愈：分类表有叶子但无路由（如 ai_adult 被清空落盘）且距
        # 上次刷新 >10 分钟，判 stale 触发重建，不等 6 小时。
        if self._updated and (time.time() - self._updated) > 600:
            cats = list(CATS) + (list(WELFARE_CATS) if _welfare_on() else [])
            with self._lock:
                have = {cl.get("cat") for cls in self._classes.values()
                        for cl in cls}
                routed = {c for c in cats
                          if self._routes.get(self._scope_key(AGG_SCOPE, c))}
                # ai_adult 派生自愈：无显式叶子时 have 里没有
                # ai_adult，上面的判定看不见它；有候选叶子却无路由
                # （派生探测超时/失败）同样判 stale，10 分钟后重探，
                # 不等 6 小时。候选命中真不足时也会周期重探，属
                # 已知代价（每轮至多 28 个第一页请求）。
                ai_candidate = _welfare_on() and any(
                    _ai_adult_candidate_priority(
                        str(cl.get("type_name") or "")) is not None
                    for cls in self._classes.values() for cl in cls)
            if (have & set(cats)) - routed:
                return True
            if ai_candidate and AI_ADULT_CAT not in routed:
                return True
            # 合成入选变化（新装/启停/健康冷却到期恢复）与落盘路由
            # 不一致时判 stale 重建落盘；动态入选已先行生效，这里
            # 只负责把底稿追平，不让健康抖动触发高频全量重探
            # （已由 >600s 门控）。
            if _welfare_on():
                want = {r["source_id"]
                        for r in ai_adult_synthetic_routes(sources)}
                with self._lock:
                    have_syn = {str(r.get("source_id") or "")
                                for r in self._routes.get(
                                    self._scope_key(AGG_SCOPE,
                                                    AI_ADULT_CAT)) or []
                                if r.get("kind") == "idj"}
                if want != have_syn:
                    return True
        return False

    async def _fetch_pages(self, scope: str, cat: str,
                         pages: list[int],
                         need: int = 0) -> list[tuple[int, list[dict]]]:
        """P1-17：有界并发取一批 CMS 页，返回 [(页号, rows)]，按页号升序。

        并发只发生在取页层：信号量把同时在途的 get_page 控制在
        DEEP_FETCH_CONCURRENCY 以内；get_page/_load_page 内部的
        3 轮重试与 (16, 10, 8) 三档超时回退原样不动。
        任一页失败（get_page 本身已吞异常返 []；此处再防非常规抛错）
        只记该页为空，不丢同批其它页；调用方按页号顺序合并，去重、
        空页容忍与游标语义与串行逐页完全一致。
        """
        sem = asyncio.Semaphore(DEEP_FETCH_CONCURRENCY)

        async def bound(pg: int) -> tuple[int, list[dict]]:
            async with sem:
                try:
                    # need 只对 ai_adult 合并页有意义，其余分类保持
                    # 原调用形状（测试桩/旧调用方签名不变）。
                    if cat == AI_ADULT_CAT:
                        rows = await self.get_page(cat, pg, scope, need=need)
                    else:
                        rows = await self.get_page(cat, pg, scope)
                except (httpx.HTTPError, TimeoutError, OSError, ValueError, TypeError):
                    _log.debug("bound failed: scope=%s cat=%s page=%s",
                               scope, cat, pg, exc_info=True)
                    return pg, []
                return pg, rows if isinstance(rows, list) else []

        results = await asyncio.gather(
            *[bound(pg) for pg in pages], return_exceptions=True)
        out: list[tuple[int, list[dict]]] = []
        for pg, res in zip(pages, results):
            if isinstance(res, tuple) and len(res) == 2:
                out.append(res)
            else:
                out.append((pg, []))
        return out

    @staticmethod
    def _content_key(brief: dict) -> tuple | None:
        """仅在标题、明确年份、类型均可确认时跨来源合并展示卡片。

        不剥离季数、版本或标点，不把未知年份当成同一年；guid 和
        播放线路保持原样，来源记录仍由 store 保存。
        """
        title = str(brief.get("title") or "").strip().casefold()
        year = str(brief.get("year") or "").strip()
        kind = classify(str(brief.get("type_name") or ""))
        if not kind:
            kind = brief.get("catalog_cat")
        if kind == "uhd":  # 画质不能判断电影/剧集身份
            return None
        if (not title or len(year) != 4 or not year.isascii()
                or not year.isdigit() or not 1800 <= int(year) <= 2199 or not kind):
            return None
        return title, year, kind

    @staticmethod
    def _merge_brief_lines(kept: dict, dup: dict) -> None:
        """把重复条目的线路并入保留卡（详情/播放里切换），不丢线。

        同名线路冲突且集表不同时改名 source::line 保留两条；集表
        相同（同一线路重复出现）跳过。缺失的海报/年份/备注顺手补。
        """
        lines = kept.setdefault("lines", {})
        for name, eps in (dup.get("lines") or {}).items():
            if name not in lines:
                lines[name] = eps
            elif lines[name] != eps:
                src = str(dup.get("catalog_source") or
                          (dup.get("online_id") or "").split(":", 1)[0]
                          or "line")
                alt = f"{src}::{name}"
                n = 2
                while alt in lines and lines[alt] != eps:
                    alt = f"{src}::{name} ({n})"
                    n += 1
                lines.setdefault(alt, eps)
        for f in ("poster", "year", "remarks", "overview"):
            if not kept.get(f) and dup.get(f):
                kept[f] = dup[f]
        # 海报多候选：保留卡死链时同名他源好图不能丢，海报代理
        # 主图失败依次试候选（限 4 张防 token 膨胀）。
        cands = []
        for src in (kept, dup):
            for c in [src.get("poster")] + list(
                    src.get("poster_candidates") or []):
                c = str(c or "").strip()
                if c.startswith("http") and c not in cands:
                    cands.append(c)
        if len(cands) > 1:
            kept["poster_candidates"] = cands[:4]

    @classmethod
    def _append_unique(cls, rows: list[dict], dense: list[dict], seen: set,
                       content: set | None = None) -> int:
        """去重追加。content 为调用方增量维护的内容键集合（P1-C8）：
        传了就直接用，不再每次重建全量去重集合；不传则按旧逻辑重建
        （一次性合并的临时列表用）。内容键重复时把对方线路并入保留
        卡，不再整卡丢弃丢线（修 bug「独立库双线路重复显示」）。"""
        if content is None:
            content = {key for b in dense if (key := cls._content_key(b)) is not None}
        by_key: dict | None = None
        added = 0
        for brief in rows:
            guid = brief.get("guid")
            key = cls._content_key(brief)
            if guid and guid in seen:
                continue
            if guid:
                seen.add(guid)
            if key is not None and key in content:
                if by_key is None:
                    by_key = {}
                    for b in dense:
                        k = cls._content_key(b)
                        if k is not None and k not in by_key:
                            by_key[k] = b
                kept = by_key.get(key)
                if kept is not None and kept is not brief:
                    cls._merge_brief_lines(kept, brief)
                continue
            if key is not None:
                content.add(key)
                if by_key is not None:
                    by_key.setdefault(key, brief)
            dense.append(brief)
            added += 1
        return added

    @classmethod
    def _merge_standalone_duplicates(cls, rows: list[dict]) -> list[dict]:
        """独立库单源内重复合并：同名（归一）+ 年份不冲突 + 类型
        不冲突（uhd/未知为通配）视为同一条目多线路，合并为一张卡、
        线路并入保留卡。年份都明确且不同（翻拍）或类型明确不同
        （电影 vs 剧集）不合并。"""
        def norm_title(b):
            return re.sub(r"[\s\W_]+", "", str(b.get("title") or ""),
                          flags=re.UNICODE).casefold()

        def valid_year(b):
            y = str(b.get("year") or "").strip()
            return y if len(y) == 4 and y.isdigit() else ""

        def kind_of(b):
            k = classify(str(b.get("type_name") or "")) or b.get("catalog_cat")
            return None if k in (None, "uhd") else k

        out: list[dict] = []
        for brief in rows:
            title = norm_title(brief)
            kept = None
            if title:
                for cand in out:
                    if norm_title(cand) != title:
                        continue
                    ya, yb = valid_year(cand), valid_year(brief)
                    if ya and yb and ya != yb:
                        continue
                    ka, kb = kind_of(cand), kind_of(brief)
                    if ka and kb and ka != kb:
                        continue
                    kept = cand
                    break
            if kept is None:
                out.append(brief)
            elif kept is not brief:
                cls._merge_brief_lines(kept, brief)
        return out

    # -------------------------------------------------- dense 快照
    def _dense_path_obj(self) -> Path:
        env = os.environ.get("FNM_STATE_DIR")
        if env:
            return Path(env) / "catalog_dense.json"
        return DENSE_STATE

    def _dense_path(self) -> str:
        return str(self._dense_path_obj())

    def _save_dense(self) -> None:
        """密集缓冲快照（每类前 44 条）：冷重启首窗秒回，不必等跨源翻页。"""
        # P2-24：调度合并标志——连续滚动 20 页原先排 20 个 2 秒后全量
        # 快照写盘；现只保留一个待触发的调度，写完才允许再排。
        self._dense_save_scheduled = False
        try:
            with self._lock:
                snap = {k: v[:44] for k, v in list(self._dense.items())[:80] if v}
                cur = dict(self._scanned_page)
            path = self._dense_path_obj()
            path.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp = tempfile.mkstemp(dir=str(path.parent), suffix=".tmp")
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump({"schema": CATALOG_SCHEMA_VERSION, "dense": snap, "scanned": cur}, f, ensure_ascii=False)
            os.replace(tmp, path)
        except Exception:
            _log.debug("catalog dense save failed", exc_info=True)

    def _load_dense(self) -> None:
        try:
            with open(self._dense_path(), encoding="utf-8") as f:
                data = json.load(f)
            if data.get("schema") != CATALOG_SCHEMA_VERSION:
                return
            dense = data.get("dense") or {}
            scanned = data.get("scanned") or {}
            for k, v in dense.items():
                if not isinstance(v, list) or not v:
                    continue
                self._dense[k] = v
                self._dense_count[k] = len(v)
                self._seen_guids[k] = {b.get("guid") for b in v
                                       if isinstance(b, dict) and b.get("guid")}
                self._dense_content[k] = {
                    key for b in v
                    if isinstance(b, dict)
                    and (key := self._content_key(b)) is not None}
                try:
                    self._scanned_page[k] = int(scanned.get(k) or 1)
                except (TypeError, ValueError):
                    self._scanned_page[k] = 1
        except Exception:
            _log.debug("catalog dense load failed", exc_info=True)

    # -------------------------------------------------- 页级抓取
    async def _extend_dense(self, scope: str, cat: str, need_count: int) -> int:
        """顺序翻页直到去重后的累计条目数达到 need_count（或翻到该源末页）。

        P1-17：按 DEEP_FETCH_CONCURRENCY 分批并发取页，批内按页号顺序
        合并——每页的去重、游标前移、空页计数与串行版逐页体完全一致。
        达到 need / 空页到限时停下：批次里已取到但未处理到的页只留在
        _page_cache，不并入 dense、不前移游标，下次接着翻时从缓存取，
        不重复请求。"""
        generation = self._cache_generation
        sk = self._scope_key(scope, cat)
        pc = self.pagecount(cat, scope)
        seen = self._seen_guids.setdefault(sk, set())
        dense = self._dense.setdefault(sk, [])
        pg = self._scanned_page.get(sk, 0) + 1
        if not dense and pg > 1:
            # 游标中毒自愈：dense 仍空却已翻过第 1 页（首翻全超时/
            # 路由换代保留旧游标），从第 1 页重翻，否则永远翻空页、
            # 打开无数据。页缓存空结果只有 EMPTY_TTL，不会 hammer。
            pg = 1
            self._scanned_page[sk] = 0
        empty_streak = 0
        # 4K 回退是借电影页过滤，4K 片稀疏时连续多页都可能 0 新增，
        # 空页容忍放宽到 10 页，别翻两页就断。ai_adult 派生路由同理
        # 是借候选页逐条过滤，命中稀疏时放宽到 6 页；显式路由不变。
        ai_routes = self._routes_for(scope, cat) \
            if cat == AI_ADULT_CAT else []
        has_synthetic = any(r.get("kind") == "idj" for r in ai_routes)
        if cat == "uhd":
            streak_limit = 10
        elif cat == AI_ADULT_CAT and any(
                r.get("derived") for r in ai_routes):
            streak_limit = 6
        else:
            streak_limit = 3
        while len(dense) < need_count and pg <= pc:
            # ai_adult 合成页逐页串行：sidecar 本就串行，并发 4 页
            # 只会排队堵锁、首屏等满 4 页才返回；逐页取、攒够即停，
            # 首屏有界等待内部分返回。
            batch_n = 1 if has_synthetic else DEEP_FETCH_CONCURRENCY
            batch = list(range(pg, min(pg + batch_n, pc + 1)))
            if cat == AI_ADULT_CAT:
                pages = await self._fetch_pages(
                    scope, cat, batch,
                    need=max(0, need_count - len(dense)))
            else:
                pages = await self._fetch_pages(scope, cat, batch)
            if generation != self._cache_generation:
                return 0
            stopped = False
            for pg_i, rows in pages:
                added = self._append_unique(
                    rows, dense, seen,
                    self._dense_content.setdefault(sk, set()))
                if added:
                    # 只有真正取到新增才把游标前移，慢源抖动的空页下次可重试
                    self._scanned_page[sk] = pg_i
                    empty_streak = 0
                else:
                    # 连续多页空（超时/末页）才停止，容忍慢源的偶发抖动
                    empty_streak += 1
                    if empty_streak >= streak_limit:
                        # 空页不越界前移游标：dense 仍空时首翻全超时
                        # 后下次打开必须能重翻第 1 页（真机打开无数据
                        # 根因）；ai_adult 合成/派生页空多为插件/源
                        # 抖动，同样不越过空页，冷却/恢复后重翻该页。
                        # 其余分类已有物化时保持旧语义防末页反复翻。
                        if dense and cat != AI_ADULT_CAT:
                            self._scanned_page[sk] = pg_i
                        stopped = True
                        break
                pg = pg_i + 1
                if len(dense) >= need_count:
                    stopped = True
                    break
            if stopped:
                break
        self._dense_count[sk] = len(dense)
        self._enforce_dense_limits_locked(keep_sk=sk)
        # P2-24：合并调度——已有一个待触发的快照时不再重复排。
        if not getattr(self, "_dense_save_scheduled", False):
            self._dense_save_scheduled = True
            try:
                # 写盘移出事件循环：dense 快照全量 json.dump 在 loop 里
                # 会卡住所有请求（单 worker）。Timer 线程执行，_save_dense
                # 内部已用锁取快照。
                import threading as _threading
                _t = _threading.Timer(2.0, self._save_dense)
                _t.daemon = True
                _t.start()
            except Exception:
                _log.debug("catalog dense save schedule failed", exc_info=True)
                self._dense_save_scheduled = False
        return len(dense)

    async def get_window(self, cat: str, offset: int, limit: int,
                         scope: str = AGG_SCOPE) -> list[dict]:
        """按“去重后的全局偏移”取一窗 brief，自动顺序跨 CMS 页，密集无重复。

        调用方可能用 wait_for/shield 加等待上限：超时取消后同一 (scope, cat)
        的下一次请求必须能接着翻，而不是把游标/空页计数半途改坏。
        """
        # P2-17：二级分类已整体下线（SUBCAT_CATS=frozenset()），入口显式
        # 拒绝含 SUBCAT_SEP 的 cat，不让旧客户端的二级键走到深翻路径。
        if isinstance(cat, str) and SUBCAT_SEP in cat:
            return []
        offset = max(0, int(offset))
        limit = max(1, min(int(limit), 100))
        sk = self._scope_key(scope, cat)
        generation = self._cache_generation
        # 注意：不要在这里 setdefault 建键——reset() 之后会把 _dense 清空，
        # 这里新建的空键会让 reset 语义（_dense == {}）失效。
        dense = self._dense.get(sk) or []
        if len(dense) < offset + limit:
            # 同一 (scope, cat) 单飞：网页端超时后继续刷新、TV/App 同时进库
            # 时，不要让两个协程同时写 _dense/_scanned_page/_seen_guids。
            async with self._window_lock(sk):
                cur = self._dense.get(sk) or []
                if len(cur) < offset + limit:
                    await self._extend_dense(scope, cat, offset + limit)
            dense = self._dense.get(sk) or []
        if generation != self._cache_generation:
            return []
        return dense[offset:offset + limit]

    def _window_lock(self, sk: str) -> asyncio.Lock:
        lock = self._window_locks.get(sk)
        if lock is None:
            lock = self._window_locks[sk] = asyncio.Lock()
        return lock

    async def _tmdb_poster_fill(self, briefs: list[dict]) -> None:
        """电影/4K 类后台 TMDB 海报补全（限量 8 张/页、不阻塞出墙）。

        只补无海报条目，成人分类不进此路（include_adult 不全局开）；
        相似度校验在 tmdb_client 内，配不上不补。补到后写回 brief
        并追加候选，下次打开/翻页即有图。"""
        try:
            import os as _os
            from config import config as _cfg
            if not _cfg.read("tmdb_enabled", False):
                return
            key = _os.environ.get("TMDB_API_KEY", "") or _cfg.read(
                "tmdb_api_key", "")
            if not key:
                return
            import tmdb_client as _tmdb
            todo = [b for b in briefs
                    if not str(b.get("poster") or "").strip()
                    and b.get("title")][:8]
            for b in todo:
                meta = await _tmdb.lookup(
                    b.get("title", ""), b.get("year") or "",
                    kind="movie", api_key=key,
                    language=_cfg.read("tmdb_language", "zh-CN"),
                    timeout=float(_cfg.read("tmdb_timeout", 5)),
                    api_base=_cfg.read(
                        "tmdb_api_base", "https://api.themoviedb.org/3"))
                if meta and meta.get("poster"):
                    b["poster"] = meta["poster"]
                    cands = list(b.get("poster_candidates") or [])
                    if meta["poster"] not in cands:
                        b["poster_candidates"] = (
                            [meta["poster"]] + cands)[:4]
        except Exception:
            _log.debug("tmdb poster fill failed", exc_info=True)

    async def get_page(self, cat: str, page: int, scope: str = AGG_SCOPE,
                       need: int = 0) -> list[dict]:
        """取某作用域某大类第 page 页（1 起）的可播放 brief 列表（已入库）。"""
        # P2-17：同 get_window，二级键入口直接拒绝。
        if isinstance(cat, str) and SUBCAT_SEP in cat:
            return []
        page = max(1, int(page))
        if page > MAX_PAGES:
            return []
        key = (scope, cat, page)
        generation = self._cache_generation
        with self._lock:
            hit = self._page_cache.get(key)
            if hit:
                ts, data, ttl = hit
                if _monotonic() - ts < ttl:
                    return data
                self._page_cache.pop(key, None)
            fut = self._inflight.get(key)
            if fut is not None and fut.get_loop() is not asyncio.get_running_loop():
                # 旧事件循环残留的 future（循环已关闭、拉取任务已取消）：
                # 丢弃重建，否则新循环里等一个永远不会完成的 future。
                fut = None
                self._inflight.pop(key, None)
        if fut is None:
            fut = asyncio.get_running_loop().create_future()
            with self._lock:
                self._inflight[key] = fut

            async def work():
                try:
                    # need 只对 ai_adult 合并页有意义，其余保持原形状。
                    if cat == AI_ADULT_CAT:
                        briefs = await self._load_page(scope, cat, page,
                                                       need=need)
                    else:
                        briefs = await self._load_page(scope, cat, page)
                    with self._lock:
                        if generation != self._cache_generation:
                            if not fut.done():
                                fut.set_result([])
                            return
                        # 空结果只短缓存，避免慢源一次抖动把该页冻结 10 分钟
                        ttl = EMPTY_TTL if not briefs else PAGE_TTL
                        self._page_cache[key] = (_monotonic(), briefs, ttl)
                        # 页缓存总页数上限：按插入序删最旧页（可重新拉取）
                        while len(self._page_cache) > _mem_cap(
                                "page_items", _PAGE_CACHE_MAX):
                            self._page_cache.pop(
                                next(iter(self._page_cache)), None)
                    if cat in ("movie", "uhd") and briefs:
                        asyncio.create_task(
                            self._tmdb_poster_fill(briefs))
                    if not fut.done():
                        fut.set_result(briefs)
                except asyncio.CancelledError:
                    # 拉取任务被取消：先给等它的人一个空结果再重抛，
                    # 别把 key 永远挂在 _inflight 让后来的人等死。
                    if not fut.done():
                        fut.set_result([])
                    raise
                except Exception:
                    _log.debug("work failed", exc_info=True)
                    if not fut.done():
                        fut.set_result([])
                finally:
                    with self._lock:
                        if self._inflight.get(key) is fut:
                            self._inflight.pop(key, None)

            asyncio.create_task(work())
        return await asyncio.shield(fut)

    def cached_page_posters(self, cat: str, n: int = 8,
                            scope: str = AGG_SCOPE) -> list[str]:
        """纯本地、零网络：从已缓存的首页/密集列表取海报，供媒体库卡片秒回。"""
        out: list[str] = []
        with self._lock:
            # 优先已翻好的去重密集列表（最新），其次首页缓存
            dense = self._dense.get(self._scope_key(scope, cat)) or []
            pool = list(dense)
            hit = self._page_cache.get((scope, cat, 1))
            if hit and _monotonic() - hit[0] < hit[2]:
                for b in hit[1]:
                    if b not in pool:
                        pool.append(b)
            seen = set()
            for b in pool:
                p = b.get("poster") or ""
                if p and p not in seen:
                    seen.add(p)
                    out.append(p)
                    if len(out) >= n:
                        break
        return out

    def _briefs_from_vods(self, vods: list, source: dict, route: dict,
                          scope: str, cat: str) -> list[dict]:
        from config import config as _cfg
        briefs = []
        for v in vods:
            try:
                t = providers._map_vod(v, source)
            except Exception:
                _log.debug("_briefs_from_vods failed: source=%s", source, exc_info=True)
                continue
            if not t or not t.title:
                continue
            playable = [e for line in t.sources.values() for e in line
                        if e.direct or e.resolve]
            if not playable:
                continue
            # 硬红线（任何模式都不放行）：涉未成年/非自愿，标题或备注命中即丢。
            if is_redline(t.title, t.remarks):
                continue
            # 私有源放宽：单源作用域且该源开启 loose_filter 时，
            # 跳过标题/备注噪音过滤；硬红线与常规分类红线仍在。
            loose = (scope != AGG_SCOPE and bool(source.get("loose_filter")))
            if not loose and _cfg.is_junk(t.title, t.remarks):
                continue
            # 4K 库只收带画质信号的片（见 _load_page 的 uhd 回退路由）。
            if cat == "uhd" and not is_uhd_title(t.title, t.remarks):
                continue
            # ai_adult 派生路由逐条过滤：候选叶子（擦边短剧/AI短剧/
            # AI漫剧）整类不进库，只有标题/备注带足够成人信号的
            # 条目进；显式 ai_adult 路由整类可信，不做此过滤。
            # loose_filter 只免噪音过滤，不免派生信号门槛。
            if (cat == AI_ADULT_CAT and route.get("derived")
                    and not _ai_adult_item_pass(
                        t.title, t.remarks,
                        str(route.get("derived_from")
                            or route.get("type_name") or ""))):
                continue
            briefs.append({
                "guid": make_guid(t),
                "online_id": t.online_id, "title": t.title,
                "type_name": t.type_name, "year": t.year,
                "poster": t.poster, "overview": t.overview,
                "remarks": t.remarks, "score": t.score,
                "actor": t.actor, "director": t.director, "area": t.area,
                "lines": {name: [e.__dict__ for e in eps]
                          for name, eps in t.sources.items()},
                "catalog_cat": cat, "catalog_scope": scope,
                "catalog_source": route["source_id"],
                # P0-6：来源分类路由（与 catalog_* 同源，供 libfilter
                # 并集归属；聚合搜索 brief 由 app 层补同一形状字段）。
                "catalog_route": {"source": source["id"],
                                  "type_id": route["type_id"], "cat": cat},
            })
        # 派生 4K：浏览电影/剧集等分类时，带 4K 画质信号的片顺手抄一份进
        # 同作用域的 uhd 密集列表——源分类名里没有“4K”时 4K 库也能有内容。
        if cat != "uhd" and briefs:
            uhd_sk = self._scope_key(scope, "uhd")
            uhd_seen = self._seen_guids.setdefault(uhd_sk, set())
            uhd_dense = self._dense.setdefault(uhd_sk, [])
            self._append_unique([
                {**b, "catalog_cat": "uhd",
                 "catalog_route": {**b["catalog_route"], "cat": "uhd"}}
                for b in briefs if is_uhd_title(b["title"], b["remarks"])
            ], uhd_dense, uhd_seen,
                self._dense_content.setdefault(uhd_sk, set()))
            # uhd 追加也走淘汰（P1-C8）：原先只 _extend_dense 调淘汰，
            # uhd 派生追加可绕过上限独自膨胀。
            self._enforce_dense_limits_locked(keep_sk=uhd_sk)
            self._dense_count[uhd_sk] = len(uhd_dense)
        return briefs

    def _briefs_from_idj_rows(self, rows: list, source: dict,
                              route: dict, scope: str) -> list[dict]:
        """插件 items → ai_adult brief（locator 保留，详情/播放走 idj 链）。

        type_name 统一「成人短剧」：libfilter 靠显式福利类型守住
        ai_adult 归属门，不让插件条目串进普通短剧库。红线/噪音
        过滤与 CMS 同口径。"""
        from config import config as _cfg
        briefs = []
        for row in rows or []:
            try:
                t = providers._idj_map_item(source, row)
            except (ValueError, TypeError, KeyError, AttributeError):
                _log.debug("_briefs_from_idj_rows failed: source=%s",
                           source.get("id"), exc_info=True)
                continue
            if not t or not t.title:
                continue
            if is_redline(t.title, t.remarks):
                continue
            if _cfg.is_junk(t.title, t.remarks):
                continue
            briefs.append({
                "guid": make_guid(t),
                "online_id": t.online_id, "title": t.title,
                "type_name": "成人短剧", "year": t.year,
                "poster": t.poster, "overview": t.overview,
                "remarks": t.remarks, "score": t.score,
                "actor": t.actor, "director": t.director, "area": t.area,
                "duration": int(t.duration or 0),
                "lines": {name: [e.__dict__ for e in eps]
                          for name, eps in t.sources.items()},
                "locator": dict(t.locator or {}),
                "catalog_cat": AI_ADULT_CAT, "catalog_scope": scope,
                "catalog_source": route["source_id"],
                "catalog_route": {"source": source["id"],
                                  "type_id": _AI_ADULT_IDJ_TYPE_ID,
                                  "cat": AI_ADULT_CAT},
            })
        return briefs

    async def _fetch_idj_route_page(self, route: dict, page: int,
                                    timeout: float,
                                    scope: str = AGG_SCOPE) -> list[dict]:
        """单个合成路由一页：home=第 1 页，category 深翻至多 12 页。

        guoapp 模块同走 kind=idj 运行时桥（engine=guoapp，sidecar
        分流 guoapp_host，信封已在 idj._call 解包）。单插件失败抛
        给调用方跳过，不拖垮整批。"""
        if page > AI_ADULT_IDJ_MAX_PAGES:
            return []
        source = self._source_by_id(route["source_id"])
        if not source or not source.get("enabled", True) \
                or not _is_adult_shortdrama_source(source):
            return []
        import idj as _idjmod
        timeout = max(0.4, float(timeout))

        async def _call(fn, *args):
            fut = netutil.spawn_blocking_source(fn, *args, name="idj-catalog")
            # 宽限只给 0.3s：旧 +2s 让单插件 overshoot 页预算，
            # app 层 6s 窗口先超时回陈旧 dense（日志撞顶集群）。
            return await asyncio.wait_for(asyncio.shield(fut),
                                          timeout=timeout + 0.3)

        if page <= 1:
            res = await _call(_idjmod.home, source, timeout)
            cats = []
            if isinstance(res, dict):
                for c in res.get("categories") or []:
                    if isinstance(c, dict) and str(c.get("id") or ""):
                        cats.append(str(c["id"]))
            if cats and source["id"] not in self._forgotten_sources:
                self._idj_categories[source["id"]] = (_monotonic(), cats)
        else:
            cached = self._idj_categories.get(source["id"])
            cat_id = cached[1][0] if cached and cached[1] else ""
            if not cat_id and str(source.get("engine") or "idj") != "guoapp":
                # 没翻过第 1 页就深翻：先 home 拿分类表（失败则用
                # 空分类试 category，不因拿不到分类表整插件放弃）。
                try:
                    home_res = await _call(_idjmod.home, source,
                                           max(0.4, timeout / 2))
                    if isinstance(home_res, dict):
                        cats = [str(c["id"]) for c in
                                home_res.get("categories") or []
                                if isinstance(c, dict)
                                and str(c.get("id") or "")]
                        if cats and source["id"] not in \
                                self._forgotten_sources:
                            self._idj_categories[source["id"]] = (
                                _monotonic(), cats)
                            cat_id = cats[0]
                except (RuntimeError, ValueError, OSError, TimeoutError):
                    _log.debug("idj catalog home for categories failed: %s",
                               source.get("id"), exc_info=True)
            res = await _call(_idjmod.category, source, cat_id, page,
                              None, timeout)
        rows = (res.get("items") or []) if isinstance(res, dict) \
            else (res or [])
        return self._briefs_from_idj_rows(
            rows if isinstance(rows, list) else [], source, route, scope)

    async def _load_ai_adult_page(self, scope: str, page: int, need: int,
                                  routes: list[dict],
                                  generation: int) -> list[dict]:
        """ai_adult 合并页：CMS 显式/派生 + 合成插件同页合并去重。

        取页预算内部分返回：CMS 先行（快），插件按健康序轮转逐个
        取（sidecar 串行不并发竞速），攒够 need 提前收手，单插件
        失败/超时跳过。预算外插件由后续页轮转覆盖。"""
        from store import store
        deadline = _monotonic() + AI_ADULT_PAGE_BUDGET
        briefs: list[dict] = []
        seen: set[str] = set()

        def _extend(rows: list[dict]) -> int:
            added = 0
            for b in rows:
                g = b.get("guid")
                if g and g in seen:
                    continue
                if g:
                    seen.add(g)
                briefs.append(b)
                added += 1
            return added

        cms_routes = [r for r in routes if r.get("kind") != "idj"][:4]
        if cms_routes:
            async with netutil.async_client(
                    timeout=HTTP_TIMEOUT) as client:
                for route in cms_routes:
                    remaining = deadline - _monotonic()
                    if remaining < 0.4:
                        break
                    source = self._source_by_id(route["source_id"])
                    if not source:
                        continue
                    try:
                        vods, _pc = await _fetch_category_page(
                            client, source, route["type_id"], page,
                            timeout=min(HTTP_TIMEOUT, remaining))
                    except (httpx.HTTPError, TimeoutError, OSError,
                            ValueError, TypeError):
                        _log.debug("ai_adult cms page failed: %s",
                                   route.get("source_id"), exc_info=True)
                        continue
                    if generation != self._cache_generation:
                        return []
                    if _extend(self._briefs_from_vods(
                            vods, source, route, scope, AI_ADULT_CAT)):
                        break
        synthetic = [r for r in routes if r.get("kind") == "idj"]
        if synthetic and page <= AI_ADULT_IDJ_MAX_PAGES:
            # 轮转起点随页推进：预算内只取前几个插件时，后续页
            # 覆盖其余插件，聚合量靠多页累积而非首屏全等。
            start = ((page - 1) * 2) % len(synthetic)
            ordered = synthetic[start:] + synthetic[:start]
            target = max(int(need or 0), PAGE_SIZE)
            syn_added = 0
            for route in ordered:
                if syn_added and len(briefs) >= target:
                    break
                remaining = deadline - _monotonic()
                if remaining < 0.4:
                    _log.info("ai_adult page budget exhausted: page=%d "
                              "briefs=%d", page, len(briefs))
                    break
                try:
                    rows = await self._fetch_idj_route_page(
                        route, page,
                        timeout=min(AI_ADULT_IDJ_CALL_TIMEOUT, remaining),
                        scope=scope)
                except (RuntimeError, ValueError, OSError, TimeoutError,
                        TypeError, KeyError):
                    # 单插件失败跳过（健康已由 idj._call 记录，冷却
                    # 期内动态剔除、到期恢复），不拖垮整批。
                    _log.debug("ai_adult idj page failed: %s page=%d",
                               route.get("source_id"), page, exc_info=True)
                    continue
                if generation != self._cache_generation:
                    return []
                syn_added += _extend(rows)
        if briefs:
            _log.info("ai_adult page merged: page=%d briefs=%d "
                      "cms_routes=%d synthetic=%d",
                      page, len(briefs), len(cms_routes), len(synthetic))
            return store.remember_merged(briefs)
        return []

    async def _load_page(self, scope: str, cat: str, page: int,
                         need: int = 0) -> list[dict]:
        from store import store
        generation = self._cache_generation
        # 虚拟分类键（大类 + 子类）只影响路由选择与缓存键；下面的分类语义
        # （4K 画质过滤、catalog_cat 落库）一律用 base_cat。
        base_cat, genre = _split_subcat(cat)
        if genre:
            routes = self._subcat_routes(scope, base_cat, genre)
        elif scope == AGG_SCOPE and base_cat == AI_ADULT_CAT:
            # 聚合 ai_adult 合并页（CMS+合成插件），不走首选回退。
            routes = self._routes_for(scope, cat)
            if not routes:
                return []
            return await self._load_ai_adult_page(
                scope, page, need, routes, generation)
        else:
            routes = self._routes_for(scope, cat)
            if not routes and base_cat == "uhd":
                # 源没有“4K”分类名：借电影分类翻页，片名画质信号过滤在
                # _briefs_from_vods 里做（cat 仍是 uhd，只留真 4K）。
                routes = self._uhd_fallback_routes(scope)
        if scope == AGG_SCOPE:
            routes = routes[:4]
        if not routes:
            return []

        async def fetch_one(client, route, timeout):
            source = self._source_by_id(route["source_id"])
            if not source:
                return None
            try:
                vods, pc = await _fetch_category_page(
                    client, source, route["type_id"], page, timeout=timeout)
            except Exception:
                _log.debug("fetch_one failed", exc_info=True)
                return None
            if not vods:
                return None
            return source, route, vods, int(pc or 0)

        # 单源独立库：把该类下全部叶子的同一页并发抓取后“合并去重”，
        # 而不是竞速只取一个——慢/不稳的私有源单页常超时，合并所有叶子
        # 才能保证条目完整。首轮给较长超时，全空再重试两轮。
        if scope != AGG_SCOPE and len(routes) > 1:
            sem = asyncio.Semaphore(10)

            async def once(timeout):
                # 上游 v1.0.0 做法：深翻经 netutil.async_client（按代理模式
                # 直连/走代理/自动切代理），与 providers.py 已有用法一致。
                # 证书校验开启（与 providers.py 的 CMS 抓取一致；用户源
                # API 与搜索/详情走同一批主机，不应在此处单独关校验）。
                async with netutil.async_client(
                        timeout=HTTP_TIMEOUT) as client:
                    async def bound(r):
                        async with sem:
                            return await fetch_one(client, r, timeout)
                    results = await asyncio.gather(
                        *[bound(r) for r in routes],
                        return_exceptions=True)
                if generation != self._cache_generation:
                    return []
                merged: list[dict] = []
                seen_g: set[str] = set()
                for res in results:
                    if not isinstance(res, tuple):
                        continue
                    source, route, vods, _pc = res
                    for b in self._briefs_from_vods(vods, source, route, scope, base_cat):
                        g = b.get("guid")
                        if g and g not in seen_g:
                            seen_g.add(g)
                            merged.append(b)
                return merged

            for attempt, tmo in enumerate((16.0, 10.0, 8.0)):
                briefs = await once(tmo)
                if generation != self._cache_generation:
                    return []
                if briefs:
                    return store.remember_merged(briefs)
            return []

        # 跨源聚合：串行回退（不同源结果应一致，并发会无谓翻倍请求）
        # 证书校验开启，理由同上（与 providers.py 的 CMS 抓取一致）。
        async with netutil.async_client(timeout=HTTP_TIMEOUT) as client:
            for route in routes:
                got = await fetch_one(client, route, HTTP_TIMEOUT)
                if generation != self._cache_generation:
                    return []
                if not got:
                    continue
                source, _route, vods, _pc = got
                if genre and _pc:
                    # 回填子类真实页数：total() 立刻从 MAX_PAGES 收紧到源站
                    # 实际页数，前端不会对着空页无限滚动。
                    self._subcat_pc[(scope, base_cat, _genre_key(genre))] = _pc
                briefs = self._briefs_from_vods(vods, source, route, scope, base_cat)
                if briefs:
                    return store.remember_merged(briefs)
        return []

    async def warm_standalone(self, scope: str):
        """建库后后台预热独立库各分类首页，缓解慢源首屏空白。

        修 bug「打开影视卡死崩溃-建库后独立库预热无界并发」：
        全局同时最多2个作用域预热、每作用域内最多4类并行，
        其余排队等待（预热可迟到，不与前台打开影视抢资源）。
        """
        try:
            if scope == "hongguo" or features.hongguo_source_blocked(
                    self._source_by_id(scope) or {}):
                return  # 红果已移除：预热跳过（作用域被 mock 注入也拦）
            loop = asyncio.get_running_loop()
            if (self._standalone_warm_sem is None
                    or self._standalone_warm_sem_loop is not loop):
                self._standalone_warm_sem = asyncio.Semaphore(2)
                self._standalone_warm_sem_loop = loop
            async with self._standalone_warm_sem:
                src = self._source_by_id(scope)
                pool = list(dict.fromkeys(CATS + list(WELFARE_CATS))) if (_welfare_on() and src and src.get("adult")) else CATS
                page_sem = asyncio.Semaphore(4)

                async def _warm_page(cat):
                    async with page_sem:
                        return await self.get_page(cat, 1, scope)

                await asyncio.gather(
                    *[_warm_page(c) for c in pool
                      if self.available(c, scope)],
                    return_exceptions=True)
        except Exception:
            _log.debug("warm_standalone failed", exc_info=True)
            pass

    async def _source_cat_window(self, scope: str, cat: str,
                                 offset: int, limit: int) -> list[dict]:
        """单源某类窗口：每页 = 该类下全部叶子同页合并去重（首页约数百条）。

        顺序取合并大页直到攒够 offset+limit；容忍慢源偶发的整页空（重试到
        连续 3 个空页才认为到底），避免一次抖动就把分页永久截断。

        P1-17：按 DEEP_FETCH_CONCURRENCY 分批并发取页，批内按页号顺序
        合并；任一页失败只记该页为空，不丢同批其它页。
        """
        generation = self._cache_generation
        out: list[dict] = []
        seen: set[str] = set()
        pg = 1
        empty_streak = 0
        while len(out) < offset + limit and pg <= MAX_PAGES and empty_streak < 3:
            batch = list(range(pg, min(pg + DEEP_FETCH_CONCURRENCY,
                                       MAX_PAGES + 1)))
            pages = await self._fetch_pages(scope, cat, batch)
            if generation != self._cache_generation:
                return []
            stopped = False
            for pg_i, rows in pages:
                added = self._append_unique(rows, out, seen)
                if added:
                    empty_streak = 0
                else:
                    empty_streak += 1
                pg = pg_i + 1
                if len(out) >= offset + limit or empty_streak >= 3:
                    stopped = True
                    break
            if stopped:
                break
        return self._merge_standalone_duplicates(out)[offset:offset + limit]

    # --------------------------------------- 单源独立库：跨四类交错窗口
    async def standalone_window(self, scope: str, offset: int,
                                limit: int) -> tuple[list[dict], int]:
        """单源独立库：把该源的电影/剧/动漫/综艺按轮次交错成一条“最近更新”流。

        返回 (brief 列表, 估算 total)。四类各取 offset..offset+limit 的窗，
        再按排名轮次合并去重，最后按全局 offset 切片。

        内存工人 3：交错 merged 结果按 scope 缓存。同一浏览会话内翻页
        （offset 增大、但仍在已缓存 merged 覆盖范围内）直接切片返回，
        不再每次从 0 重建 O(offset) 合并、重复调 _source_cat_window。
        失效：TTL 60s、路由刷新（_updated 变化）、分类集合变化、reset()；
        请求超出已缓存 merged 长度时按新 end 重建一次并更新缓存。
        合并顺序/去重逻辑与旧版完全一致，只是不重复算。
        """
        src = self._source_by_id(scope)
        pool = list(dict.fromkeys(CATS + list(WELFARE_CATS))) if (_welfare_on() and src and src.get("adult")) else CATS
        cats = [c for c in pool if self.available(c, scope)]
        if not cats:
            return [], 0
        offset = max(0, int(offset))
        limit = max(1, int(limit))
        end = offset + limit
        with self._lock:
            entry = self._standalone_cache.get(scope)
            updated = self._updated
            generation = self._cache_generation
        if (entry is not None
                and entry.get("cats") == tuple(cats)
                and entry.get("updated") == updated
                and time.time() - entry.get("built_at", 0) < STANDALONE_MERGED_TTL
                and len(entry.get("merged") or []) >= end):
            return list(entry["merged"][offset:end]), entry["total"]
        with self._lock:
            inflight = self._standalone_inflight.get(scope)
            if inflight is None:
                inflight = asyncio.get_running_loop().create_future()
                self._standalone_inflight[scope] = inflight
                owner = True
            else:
                owner = False
        if not owner:
            merged, total = await asyncio.shield(inflight)
            return list(merged[offset:offset + limit]), total
        try:
            results = await asyncio.gather(
                *[self._source_cat_window(scope, c, 0, end) for c in cats],
                return_exceptions=True)
            per: list[list[dict]] = []
            total = 0
            for c, r in zip(cats, results):
                per.append(r if isinstance(r, list) else [])
                if isinstance(r, list):
                    total += self.total(c, scope)
            merged: list[dict] = []
            seen: set[str] = set()
            maxlen = max((len(x) for x in per), default=0)
            # 轮次交错：第 i 轮依次取每类第 i 条，近似源站“最近更新”混合排序
            interleaved = [arr[i] for i in range(maxlen) for arr in per if i < len(arr)]
            self._append_unique(interleaved, merged, seen)
            merged = self._merge_standalone_duplicates(merged)
            with self._lock:
                if generation != self._cache_generation or \
                        scope in self._forgotten_sources:
                    if not inflight.done():
                        inflight.set_result(([], 0))
                    return [], 0
                # Keep the complete local build for this request and shared
                # waiters, but retain only a bounded prefix for later slices.
                cached_merged = merged[:_STANDALONE_MERGED_MAX]
                self._standalone_cache[scope] = {
                    "merged": cached_merged, "total": total, "cats": tuple(cats),
                    "updated": self._updated, "built_at": time.time()}
                if not inflight.done():
                    inflight.set_result((merged, total))
            return merged[offset:offset + limit], total
        except BaseException as exc:
            with self._lock:
                if not inflight.done():
                    inflight.set_exception(exc)
            raise
        finally:
            with self._lock:
                if self._standalone_inflight.get(scope) is inflight:
                    self._standalone_inflight.pop(scope, None)

    async def ensure_source_routes(self, source: dict) -> bool:
        """单源快速建路由：新源（如红果）不必等全量重探 154 个源。

        只拉该源分类表，按叶子直接建独立库路由（与 routes_for_scope
        单源分支同语义：不依赖探测成功，页数 MAX_PAGES 兜底）。
        """
        sid = str(source.get("id") or "")
        if not sid or features.hongguo_source_blocked(source) \
                or _is_non_cms_source(source):
            return False
        if self.standalone_available(sid):
            return True
        async with netutil.async_client(timeout=HTTP_TIMEOUT) as client:
            await self._load_source_classes(client, source)
        cats = list(dict.fromkeys(
            CATS + (list(WELFARE_CATS) if _welfare_on() else [])))
        with self._lock:
            for cat in cats:
                rs = [{"source_id": sid, "type_id": cl["type_id"],
                       "type_name": cl["type_name"], "pagecount": 40}
                      for cl in self._classes.get(sid, [])
                      if cl.get("cat") == cat]
                if rs:
                    self._routes[self._scope_key(sid, cat)] = rs
        return self.standalone_available(sid)

    def standalone_available(self, scope: str) -> bool:
        src = self._source_by_id(scope)
        pool = list(dict.fromkeys(CATS + list(WELFARE_CATS))) if (_welfare_on() and src and src.get("adult")) else CATS
        return any(self.available(c, scope) for c in pool)


catalog = Catalog()
