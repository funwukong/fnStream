#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""片库健康检查：源层 / 标题层抽样 / 系统层三层体检。

设计红线（方案 2026-12-20）：
- 全部后台执行：重活走 asyncio.to_thread，海报抽查限并发 4，
  绝不占事件循环（刚修过阻塞误杀）。
- 抽样预算：标题抽样 50 部、源站请求上限 300 次、总时长上限
  300 秒，可取消；失败不重试，避免触发源站限速。
- 只建议不自动删：死源只标记「建议停用」，一键停用须用户在
  管理台确认；内置源同样只停用（隐藏）不删除，可恢复。
- 结果落 state/health.json，历史保留最近 30 次。
"""
from __future__ import annotations

import asyncio
import json
import os
import random
import sqlite3
import threading
import time
from collections import Counter
from pathlib import Path

import httpx
import netutil
import statejson

from fnlog import get_logger

_log = get_logger("healthcheck")

_STATE_PATH = Path(__file__).resolve().parent.parent / "state" / "health.json"
_LOCK = threading.RLock()

SAMPLE_TITLES = 50          # 标题层抽样部数
CONCURRENCY = 4             # 海报抽查并发上限
REQUEST_BUDGET = 300        # 单次检查源站请求上限
TIME_BUDGET = 300.0         # 单次检查总时长上限（秒）
HISTORY_KEEP = 30           # 历史报告保留次数
POSTER_TIMEOUT = 5.0        # 单张海报抽查超时（秒）

# 层权重：源层最重要（播不了多半是源的问题），标题层次之，系统层兜底。
_LAYER_WEIGHTS = {"sources": 0.5, "titles": 0.3, "system": 0.2}


def level_of(score: float) -> str:
    """分数 → 红黄绿：>=80 green，>=55 yellow，其余 red。"""
    if score >= 80:
        return "green"
    if score >= 55:
        return "yellow"
    return "red"


# ---------------------------------------------------------------- 源层

def classify_source(src: dict, stat: dict | None, now: float) -> str:
    """单个源判级：disabled / dead / degraded / slow / unknown / ok。

    dead 口径与 sourcehealth 熔断一致：死亡冷却窗内，或连续失败
    达阈值且样本足够——宁可漏报不误杀（样本不足判 unknown）。
    """
    if not src.get("enabled"):
        return "disabled"
    st = stat or {}
    n = int(st.get("samples", 0) or 0)
    if n == 0:
        return "unknown"
    if now < float(st.get("dead_until", 0) or 0):
        return "dead"
    grade = st.get("grade")
    if grade == 3:
        return "dead"
    fails = int(st.get("fails", 0) or 0)
    rate = st.get("success_rate")
    if fails >= 3 and n >= 6 and (rate is None or rate < 0.4):
        return "dead"
    if grade == 2 or (n >= 6 and rate is not None and rate < 0.4):
        return "degraded"
    if grade == 1 or float(st.get("avg_latency", 0) or 0) > 12.0:
        return "slow"
    return "ok"


def check_sources(sources: list[dict], snap: dict, now: float) -> dict:
    """源层检查（纯函数）：判级汇总 + 死源清单 + 问题清单。"""
    counts: Counter = Counter()
    dead: list[dict] = []
    issues: list[dict] = []
    for src in sources:
        sid = str(src.get("id") or "")
        cls = classify_source(src, snap.get(sid), now)
        counts[cls] += 1
        if cls == "dead":
            st = snap.get(sid) or {}
            dead.append({
                "id": sid,
                "name": src.get("name") or sid,
                "builtin": bool(src.get("builtin")),
                "samples": int(st.get("samples", 0) or 0),
                "success_rate": st.get("success_rate"),
                "fails": int(st.get("fails", 0) or 0),
            })
    enabled = sum(v for k, v in counts.items() if k != "disabled")
    if enabled == 0:
        score = 0
        issues.append({"level": "red", "layer": "sources",
                       "title": "没有启用的资源站",
                       "detail": "全部源已停用，在线搜索与播放无源可用",
                       "action": "open_sources"})
    else:
        # 死源每个扣得最重，高失败率次之，慢源轻扣，未知源微扣
        # （未知=没探过，不代表坏，只提示覆盖不足）。
        penalty = (counts["dead"] * 1.0 + counts["degraded"] * 0.6
                   + counts["slow"] * 0.3 + counts["unknown"] * 0.1)
        score = max(0, round(100 * (1 - penalty / enabled)))
    if dead:
        issues.append({
            "level": "red" if len(dead) >= max(1, enabled // 3) else "yellow",
            "layer": "sources",
            "title": f"{len(dead)} 个源已失效（建议停用）",
            "detail": "连续失败达熔断阈值，搜索时被跳过仍拖慢聚合；"
                      "停用后可随时恢复，内置源只隐藏不删除",
            "action": "disable_dead",
            "ids": [d["id"] for d in dead],
        })
    if counts["degraded"]:
        issues.append({"level": "yellow", "layer": "sources",
                       "title": f"{counts['degraded']} 个源失败率偏高",
                       "detail": "成功率低于 40%，播放时容易卡顿或选线失败",
                       "action": "open_sources"})
    if counts["unknown"] and enabled:
        issues.append({"level": "yellow", "layer": "sources",
                       "title": f"{counts['unknown']} 个源尚无健康样本",
                       "detail": "从未被搜索/播放打中，健康状态未知；"
                                 "可在资源站页批量体检补样本",
                       "action": "open_sources"})
    return {
        "score": score,
        "level": level_of(score),
        "total": len(sources),
        "enabled": enabled,
        "counts": dict(counts),
        "dead": dead,
        "issues": issues,
    }


# ---------------------------------------------------------------- 标题层

def _brief_title(b: dict) -> str:
    return str(b.get("title") or "").strip()


def metadata_stats(briefs: list[dict]) -> dict:
    """元数据完整度（纯函数）：无海报/无简介/无年份占比。"""
    n = len(briefs)
    if n == 0:
        return {"sampled": 0, "no_poster": 0, "no_overview": 0,
                "no_year": 0, "no_play_url": 0}
    no_poster = sum(1 for b in briefs if not str(b.get("poster") or "").strip())
    no_overview = sum(1 for b in briefs
                      if not str(b.get("overview") or "").strip())
    no_year = sum(1 for b in briefs if not str(b.get("year") or "").strip())
    no_play = sum(1 for b in briefs if not _has_play_url(b))
    return {"sampled": n, "no_poster": no_poster,
            "no_overview": no_overview, "no_year": no_year,
            "no_play_url": no_play}


def _has_play_url(brief: dict) -> bool:
    """解析可达：任一线路任一集有 http(s) 播放地址即算可达（不实际取流）。"""
    lines = brief.get("lines")
    if not isinstance(lines, dict):
        return False
    for eps in lines.values():
        if isinstance(eps, dict):          # 紧凑形态 {headers, eps}
            eps = eps.get("eps") or []
        if not isinstance(eps, list):
            continue
        for ep in eps:
            if isinstance(ep, dict):
                url = str(ep.get("url") or "")
                if url.startswith(("http://", "https://")):
                    return True
    return False


def duplicate_groups(briefs: list[dict]) -> dict:
    """重复标题组统计（纯函数）：同名+同年出现多次的组数与多余条目数。"""
    keys = Counter()
    for b in briefs:
        title = _brief_title(b)
        if title:
            keys[(title, str(b.get("year") or ""))] += 1
    groups = sum(1 for v in keys.values() if v > 1)
    extra = sum(v - 1 for v in keys.values() if v > 1)
    return {"groups": groups, "extra": extra}


def score_titles(meta: dict, poster_ok: int, poster_checked: int,
                 dup: dict) -> tuple[int, list[dict]]:
    """标题层评分（纯函数）。抽样为空时给中性分并提示先入库。"""
    issues: list[dict] = []
    n = int(meta.get("sampled", 0) or 0)
    if n == 0:
        issues.append({"level": "yellow", "layer": "titles",
                       "title": "标题库为空，无法抽样",
                       "detail": "先搜索/浏览几部片入库后再检查",
                       "action": "none"})
        return 60, issues
    score = 100.0
    # 海报可达率权重最高（整墙占位最伤体验）
    if poster_checked:
        rate = poster_ok / poster_checked
        score -= (1 - rate) * 45
        if rate < 0.8:
            issues.append({
                "level": "red" if rate < 0.5 else "yellow",
                "layer": "titles",
                "title": f"海报抽查可达率 {rate:.0%}（{poster_ok}/{poster_checked}）",
                "detail": "图床失效或被墙，列表会出现占位图；"
                          "可清理海报缓存后重新抓取",
                "action": "clear_poster_cache"})
    score -= (meta["no_poster"] / n) * 20
    score -= (meta["no_overview"] / n) * 10
    score -= (meta["no_year"] / n) * 5
    if meta["no_play_url"]:
        score -= (meta["no_play_url"] / n) * 30
        issues.append({
            "level": "red" if meta["no_play_url"] / n > 0.3 else "yellow",
            "layer": "titles",
            "title": f"抽样 {meta['no_play_url']}/{n} 部无可用播放地址",
            "detail": "线路为空或地址非 http，点开播不了；"
                      "多为源站下架，重新搜索入库可刷新",
            "action": "none"})
    if meta["no_poster"] / n > 0.3:
        issues.append({"level": "yellow", "layer": "titles",
                       "title": f"抽样 {meta['no_poster']}/{n} 部无海报",
                       "detail": "源站未给海报或已被瘦身丢弃",
                       "action": "none"})
    if dup["groups"]:
        score -= min(10, dup["extra"] / n * 20)
        issues.append({"level": "yellow", "layer": "titles",
                       "title": f"抽样内 {dup['groups']} 组重复标题"
                                f"（多余 {dup['extra']} 条）",
                       "detail": "同名同年多条目，搜索结果会重复出现",
                       "action": "none"})
    return max(0, round(score)), issues


# ---------------------------------------------------------------- 系统层

def check_system(info: dict) -> dict:
    """系统层检查（纯函数）：入参为已采集的系统信息。"""
    issues: list[dict] = []
    score = 100.0
    integrity = info.get("sqlite_integrity")
    if integrity is False:
        score -= 50
        issues.append({"level": "red", "layer": "system",
                       "title": "titles.db 完整性检查未通过",
                       "detail": "SQLite integrity_check 异常，"
                                 "建议备份后清理标题缓存重建",
                       "action": "clear_titles_cache"})
    if not info.get("token_customized"):
        score -= 15
        issues.append({"level": "yellow", "layer": "system",
                       "title": "管理令牌仍为安装生成值",
                       "detail": "未自定义前登录页会显示令牌，局域网内"
                                 "打开管理页即可见；改一次即永久关闭显示",
                       "action": "open_security"})
    exposed = int(info.get("restricted_grants", 0) or 0)
    if exposed:
        score -= min(20, exposed * 5)
        issues.append({"level": "yellow", "layer": "system",
                       "title": f"{exposed} 个子账号被授予限制级库",
                       "detail": "确认是管理员有意授权；未配置账号默认"
                                 "看不到限制级库",
                       "action": "open_acl"})
    if info.get("acl_default_visible") or info.get("acl_default_online"):
        score -= 10
        issues.append({"level": "yellow", "layer": "system",
                       "title": "未配置账号默认可见虚拟库",
                       "detail": "新子账号/未知身份默认能看到一般库"
                                 "（限制级仍隐藏）；介意可改回默认隐藏",
                       "action": "open_acl"})
    score = max(0, round(score))
    return {"score": score, "level": level_of(score),
            "info": info, "issues": issues}


def overall_score(layers: dict) -> int:
    total = sum(layers[k]["score"] * w for k, w in _LAYER_WEIGHTS.items())
    return max(0, min(100, round(total)))


# ---------------------------------------------------------------- 采集

def _collect_inputs() -> dict:
    """同步采集检查输入（在 to_thread 里跑，不占事件循环）。"""
    import config as cfgmod
    import sourcehealth
    import vlibs as vlibsmod
    from store import store

    cfg = cfgmod.config
    sources = cfg.all_sources()
    snap = sourcehealth.snapshot()
    with store._lock:
        briefs = [dict(b) for b in store._titles.values()
                  if isinstance(b, dict)]
    db_path = store._db_path()
    db_size = 0
    integrity = None
    try:
        db_size = db_path.stat().st_size
    except OSError:
        db_size = 0
    if db_size:
        try:
            conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True,
                                   timeout=5)
            try:
                row = conn.execute("PRAGMA integrity_check").fetchone()
                integrity = bool(row and str(row[0]).lower() == "ok")
            finally:
                conn.close()
        except sqlite3.Error as exc:
            _log.warning("titles.db integrity_check failed: %s", exc)
            integrity = False
    lib_acl = cfg.read("lib_acl") or {}
    restricted_grants = 0
    if isinstance(lib_acl, dict):
        for allow in lib_acl.values():
            if isinstance(allow, (list, tuple, set)) and any(
                    vlibsmod.is_restricted_key(str(k)) for k in allow):
                restricted_grants += 1
    system = {
        "titles_count": len(briefs),
        "titles_db_bytes": db_size,
        "sqlite_integrity": integrity,
        "token_customized": bool(cfg.read("admin_token_customized", False)),
        "restricted_grants": restricted_grants,
        "acl_default_visible": bool(cfg.read("acl_default_visible", False)),
        "acl_default_online": bool(cfg.read("acl_default_online", False)),
    }
    return {"sources": sources, "snap": snap, "briefs": briefs,
            "system": system}


async def _check_posters(urls: list[str], budget: int,
                         progress: dict,
                         fetch=None) -> tuple[int, int, int]:
    """海报可达性抽查：限并发、限预算、失败不重试。

    返回 (可达数, 已查数, 实际请求数)。fetch 可注入便于测试：
    async fetch(url) -> bool。
    """
    todo = [u for u in urls
            if u.startswith(("http://", "https://"))][:max(0, budget)]
    if not todo:
        return 0, 0, 0
    sem = asyncio.Semaphore(CONCURRENCY)
    ok = 0
    done = 0        # 已判定数（DNS 失败 inconclusive 不计入分母）
    processed = 0

    async def one(url: str, client):
        nonlocal ok, done, processed
        async with sem:
            try:
                if fetch is not None:
                    good = bool(await fetch(url))
                else:
                    # 批D-7：逐跳 SSRF 校验 + 流式限长（此前
                    # follow_redirects 直跟、全量读体无上限）；同时
                    # 带海报抓取头（UA/Referer 防盗链口径与 serve
                    # 一致，无头抽查会误报不可达）。client 为
                    # PosterClient，send 按资源站代理模式选路，
                    # proxied 交 netutil 按当前代理配置判定。
                    from poster_proxy import _poster_fetch_headers
                    req = client.build_request(
                        "GET", url,
                        headers={**_poster_fetch_headers(url),
                                 "Range": "bytes=0-1023"},
                        timeout=POSTER_TIMEOUT)
                    resp = await netutil.safe_send(
                        client, req, stream=True)
                    try:
                        await netutil.read_limited(resp, 256 * 1024)
                        good = resp.status_code < 400
                    finally:
                        await resp.aclose()
            except netutil.DnsResolveError as exc:
                # DNS 失败是瞬时问题：不记不可达、不拉低评分（批D-7）
                _log.debug("poster check dns inconclusive %s: %s",
                           url[:80], exc)
                good = None
            except (httpx.HTTPError, httpx.InvalidURL, OSError,
                    ValueError, RuntimeError) as exc:
                # 抽查失败即记不可达；取消异常不在此列，正常上抛
                _log.debug("poster check failed %s: %s", url[:80], exc)
                good = False
            processed += 1
            progress["done"] = processed
            if good is not None:
                done += 1
                if good:
                    ok += 1
            return good

    if fetch is not None:
        await asyncio.gather(*(one(u, None) for u in todo))
    else:
        # 与海报 serve 同口径：PosterClient 尊重资源站代理模式
        # （旧抽查直连+无 UA，代理才能通/防盗链图床会误报不可达）；
        # 单张超时经 build_request 的 timeout extension 生效。
        from poster_proxy import make_poster_client
        client = make_poster_client()
        try:
            await asyncio.gather(*(one(u, client) for u in todo))
        finally:
            await client.aclose()
    return ok, done, len(todo)


# ---------------------------------------------------------------- 报告

def render_markdown(report: dict) -> str:
    ts = time.strftime("%Y-%m-%d %H:%M:%S",
                       time.localtime(_safe_ts(report.get("finished_at"))
                                      or time.time()))
    layers = report.get("layers") or {}
    lines = [
        "# fnStream 片库健康检查报告",
        "",
        f"- 时间：{ts}",
        f"- 总分：**{report.get('score', '-')} / 100**"
        f"（{report.get('level', '-')}）",
        f"- 耗时：{report.get('duration_s', 0)} 秒，"
        f"源站请求 {report.get('requests', 0)} 次",
        "",
        "## 三层评分",
        "",
        "| 层 | 分数 | 状态 |",
        "|---|---|---|",
    ]
    names = {"sources": "源层", "titles": "标题层", "system": "系统层"}
    for key in ("sources", "titles", "system"):
        lay = layers.get(key) or {}
        lines.append(f"| {names[key]} | {lay.get('score', '-')} "
                     f"| {lay.get('level', '-')} |")
    src = layers.get("sources") or {}
    if src:
        lines += ["", "## 源层", "",
                  f"- 源总数 {src.get('total', 0)}，启用 {src.get('enabled', 0)}，"
                  f"判级 {src.get('counts', {})}"]
        for d in src.get("dead") or []:
            lines.append(f"- 失效源：{d.get('name')}（{d.get('id')}）"
                         f"样本 {d.get('samples')}，"
                         f"成功率 {d.get('success_rate')}")
    tit = layers.get("titles") or {}
    if tit:
        meta = tit.get("meta") or {}
        lines += ["", "## 标题层（抽样）", "",
                  f"- 抽样 {meta.get('sampled', 0)} 部；"
                  f"无海报 {meta.get('no_poster', 0)}，"
                  f"无简介 {meta.get('no_overview', 0)}，"
                  f"无年份 {meta.get('no_year', 0)}，"
                  f"无播放地址 {meta.get('no_play_url', 0)}",
                  f"- 海报可达 {tit.get('poster_ok', 0)}/"
                  f"{tit.get('poster_checked', 0)}；"
                  f"重复组 {(tit.get('dup') or {}).get('groups', 0)}"]
    sysinfo = (layers.get("system") or {}).get("info") or {}
    if sysinfo:
        lines += ["", "## 系统层", "",
                  f"- titles {sysinfo.get('titles_count', 0)} 条，"
                  f"db {sysinfo.get('titles_db_bytes', 0)} 字节，"
                  f"完整性 {sysinfo.get('sqlite_integrity')}",
                  f"- 令牌已自定义：{sysinfo.get('token_customized')}；"
                  f"限制级授权账号 {sysinfo.get('restricted_grants', 0)}"]
    issues = report.get("issues") or []
    lines += ["", "## 问题清单", ""]
    if not issues:
        lines.append("无问题。")
    for it in issues:
        lines.append(f"- [{it.get('level')}] {it.get('title')}："
                     f"{it.get('detail', '')}")
    lines.append("")
    return "\n".join(lines)


def _safe_ts(value) -> float:
    """历史时间戳归一：非数字/超大/inf/未来过远一律 0。
    坏条目曾让 daily_loop float() OverflowError 静默死亡、
    inf 永久抑制每日检查、render_markdown 500（复核确证）。"""
    try:
        ts = float(value or 0)
    except (TypeError, ValueError, OverflowError):
        return 0.0
    if ts != ts or ts in (float("inf"), float("-inf")) or ts < 0:
        return 0.0
    if ts > time.time() + 86400:
        return 0.0
    return ts


def _load_history() -> list[dict]:
    try:
        data = statejson.read_json(_STATE_PATH, {}, want_dict=True)
        hist = data.get("history") if isinstance(data, dict) else None
        if not isinstance(hist, list):
            return []
        out = []
        for h in hist:
            if isinstance(h, dict):
                h = dict(h)
                if "finished_at" in h:
                    h["finished_at"] = _safe_ts(h.get("finished_at"))
                out.append(h)
        return out
    except (OSError, ValueError) as exc:
        _log.debug("health history load failed: %s", exc)
        return []


def _save_history(history: list[dict]) -> None:
    try:
        statejson.atomic_write_json(
            _STATE_PATH, {"history": history[-HISTORY_KEEP:]})
    except OSError as exc:
        _log.warning("health history save failed: %s", exc)


# ---------------------------------------------------------------- 管理器

class HealthCheckManager:
    """单例检查任务：同时只跑一个，可取消，进度可查。"""

    def __init__(self):
        self._task: asyncio.Task | None = None
        self._state = "idle"          # idle/running/done/error/cancelled
        self._progress = {"phase": "", "done": 0, "total": 0}
        self._last: dict | None = None
        self._error = ""

    def status(self) -> dict:
        history = _load_history()
        last = self._last or (history[-1] if history else None)
        return {
            "state": self._state,
            "progress": dict(self._progress),
            "error": self._error,
            "last": last,
            "history": [{"finished_at": h.get("finished_at"),
                         "score": h.get("score"),
                         "level": h.get("level")} for h in history],
        }

    def start(self, fetch=None) -> bool:
        if self._task is not None and not self._task.done():
            return False
        self._state = "running"
        self._error = ""
        self._progress = {"phase": "collect", "done": 0, "total": 0}
        self._task = asyncio.create_task(self._run(fetch=fetch),
                                         name="healthcheck")
        return True

    def cancel(self) -> bool:
        if self._task is not None and not self._task.done():
            self._task.cancel()
            return True
        return False

    async def _run(self, fetch=None) -> None:
        started = time.monotonic()
        try:
            report = await asyncio.wait_for(
                self._check(fetch=fetch), timeout=TIME_BUDGET)
            report["duration_s"] = round(time.monotonic() - started, 1)
            self._last = report
            self._state = "done"
            history = await asyncio.to_thread(_load_history)
            history.append(report)
            await asyncio.to_thread(_save_history, history)
            _log.info("healthcheck done score=%s requests=%s",
                      report.get("score"), report.get("requests"))
        except asyncio.CancelledError:
            self._state = "cancelled"
            _log.info("healthcheck cancelled")
        except asyncio.TimeoutError:
            self._state = "error"
            self._error = f"检查超过总时长上限 {int(TIME_BUDGET)} 秒已中止"
            _log.warning("healthcheck timeout")
        except (OSError, ValueError, RuntimeError, KeyError,
                TypeError, AttributeError, IndexError) as exc:
            self._state = "error"
            self._error = f"{type(exc).__name__}: {exc}"
            _log.warning("healthcheck failed: %s", exc)

    async def _check(self, fetch=None) -> dict:
        inputs = await asyncio.to_thread(_collect_inputs)
        now = time.time()
        self._progress = {"phase": "sources", "done": 0,
                          "total": len(inputs["sources"])}
        src_layer = check_sources(inputs["sources"], inputs["snap"], now)
        self._progress["done"] = len(inputs["sources"])

        briefs = inputs["briefs"]
        rng = random.Random(int(now))
        sampled = (rng.sample(briefs, SAMPLE_TITLES)
                   if len(briefs) > SAMPLE_TITLES else list(briefs))
        meta = metadata_stats(sampled)
        dup = duplicate_groups(sampled)
        poster_urls = [str(b.get("poster") or "") for b in sampled]
        self._progress = {"phase": "posters", "done": 0,
                          "total": min(len(poster_urls), REQUEST_BUDGET)}
        poster_ok, poster_checked, requests = await _check_posters(
            poster_urls, REQUEST_BUDGET, self._progress, fetch=fetch)
        t_score, t_issues = score_titles(meta, poster_ok, poster_checked, dup)
        title_layer = {
            "score": t_score, "level": level_of(t_score),
            "meta": meta, "dup": dup,
            "poster_ok": poster_ok, "poster_checked": poster_checked,
            "issues": t_issues,
        }

        self._progress = {"phase": "system", "done": 0, "total": 1}
        sys_layer = check_system(inputs["system"])
        self._progress["done"] = 1

        layers = {"sources": src_layer, "titles": title_layer,
                  "system": sys_layer}
        score = overall_score(layers)
        issues = (src_layer["issues"] + t_issues + sys_layer["issues"])
        order = {"red": 0, "yellow": 1, "green": 2}
        issues.sort(key=lambda i: order.get(i.get("level"), 3))
        return {
            "finished_at": time.time(),
            "score": score,
            "level": level_of(score),
            "layers": layers,
            "issues": issues,
            "requests": requests,
        }


manager = HealthCheckManager()


def disable_dead_sources(ids: list[str]) -> dict:
    """一键停用死源（同步落盘，调用方走 to_thread）。

    只停用不删除：内置源停用即隐藏，可在资源站页恢复；
    自定义源同样保留配置。未知 id 跳过并计数。
    """
    import config as cfgmod

    cfg = cfgmod.config
    known = {str(s.get("id") or "") for s in cfg.all_sources()}
    done, skipped = [], []
    for sid in ids or []:
        sid = str(sid or "")
        if sid and sid in known and cfg.set_source_enabled(sid, False):
            done.append(sid)
        else:
            skipped.append(sid)
    return {"done": done, "skipped": skipped}


async def daily_loop(stop: asyncio.Event, hour: int = 3) -> None:
    """每日凌晨自动检查：到点跑一次，结果落盘管理台可见，不推送打扰。"""
    while not stop.is_set():
        now = time.localtime()
        target = time.mktime((now.tm_year, now.tm_mon, now.tm_mday,
                              hour, 0, 0, 0, 0, -1))
        if target <= time.time():
            target += 86400
        try:
            await asyncio.wait_for(stop.wait(),
                                   timeout=max(1.0, target - time.time()))
            return
        except asyncio.TimeoutError:
            pass
        history = await asyncio.to_thread(_load_history)
        last_at = _safe_ts(history[-1].get("finished_at")) if history else 0.0
        if time.time() - last_at < 20 * 3600:
            continue                    # 20 小时内跑过（手动/重启）不重复
        if manager.start():
            _log.info("healthcheck daily run started")
