#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""在线源健康画像：按源（source key）统计成功率/延迟/连续失败，用于排序与自动降权。

设计目标：轻量、无外部依赖、进程内热路径零 IO（统计落盘由后台/低频触发）。
- record(key, ok, latency) 记录一次探测/播放结果；
- weight(key) 给出排序权重（越小越靠前）：健康且快的源在前，死源沉底；
- usable(key) 在“死源冷却窗”内返回 False，供搜索/候选短路跳过高失败源；
- 数据持久化到 state/source_health.json，重启不丢历史画像。

这是通用运维能力（不含任何凭据/私有源信息），公开构建保留。
"""
from __future__ import annotations

import json
import os
import threading
import time

try:
    from fnlog import get_logger
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("sourcehealth")

_STATE_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "state", "source_health.json")
_LOCK = threading.RLock()

# 连续失败达到阈值进入“死亡冷却”：该窗口内该源降权/可被跳过。
# 搜索级与取流级分开记：搜索域正常时取流域仍可能整片不可达，反之亦然，
# 两级共用同一计数会互相误杀（取流抖动拖垮搜索、搜索抖动拖垮播放）。
# 搜索级：3 次失败 / 冷却 3 分钟起指数退避（超时已记账后，
# 慢死源 3 轮即排除；到期自动试探，误熔断最迟 3 分钟恢复）。
DEAD_FAILS = 3
DEAD_COOLDOWN = 3 * 60           # 判死后冷却 3 分钟，之后给一次试探
# 取流级（上游 v0.2.70）：5 次失败 / 冷却 3 分钟。
STREAM_DEAD_FAILS = 5
STREAM_DEAD_COOLDOWN = 3 * 60
# 指数退避上限：连续熔断越多次，冷却越长（3min → 6 → 12 → 24 → 48 → 60min 封顶），
# 死源不再被每 3 分钟白探一次；上限 1 小时保证源站恢复后最多 1 小时内被重新启用。
DEAD_COOLDOWN_MAX = 60 * 60
DEGRADED_FAIL_RATE = 0.6         # 样本足够时，失败率高于此判差
MIN_SAMPLES = 6                  # 低于此样本不做失败率判级，避免偶发误杀
SLOW_LATENCY = 12.0              # 平均延迟超过此秒视为慢源
_MAX_KEYS = 2000
# 健康画像衰减半衰期：n/ok/lat 按指数衰减，旧账权重随时间减半。
# 源站变快/恢复后，新样本相对旧账权重更大，排序能恢复；长期
# 不用的源画像自动趋向中性，不被远古慢账永久压底。搜索/取流
# 两级各自衰减（各自 updated_at）。连续失败/死亡冷却不衰减，
# 熔断语义不变。
HALF_LIFE = 3 * 24 * 3600.0


def _blank() -> dict:
    return {"n": 0, "ok": 0, "lat": 0.0, "fails": 0,
            "last_ok": 0.0, "last_fail": 0.0, "dead_until": 0.0,
            # 取流级独立统计（第一阶段）：与搜索级 n/ok/lat 彻底分开，
            # 搜索成功不抬高取流成功率、取流失败不污染搜索失败率。
            "stream_n": 0, "stream_ok": 0, "stream_lat": 0.0,
            "stream_last_ok": 0.0, "stream_last_fail": 0.0,
            "stream_fails": 0, "stream_dead_until": 0.0,
            # 连续熔断次数：驱动指数退避。成功即清零，冷却到期不清零
            # （保留退避级别，源站真恢复后靠一次成功归零）。
            "dead_count": 0, "stream_dead_count": 0,
            # 最近一次失败原因（探活路径传入，截断 160 字）：成功不清
            # 历史原因，靠 last_ok/last_fail 时间区分是否仍在失败。
            "last_fail_reason": "", "stream_last_fail_reason": "",
            # 衰减锚点：本级统计最后更新时刻。旧数据缺失时由
            # _ensure 以首次见到时刻为锚（升级不清零历史权重，
            # 衰减从升级后开始计）。
            "updated_at": 0.0, "stream_updated_at": 0.0}


# level -> (失败计数字段, 死亡截止字段, 触发阈值, 冷却秒数, 连熔计数键)
_LEVELS = {
    "search": ("fails", "dead_until", DEAD_FAILS, DEAD_COOLDOWN, "dead_count"),
    "stream": ("stream_fails", "stream_dead_until",
               STREAM_DEAD_FAILS, STREAM_DEAD_COOLDOWN, "stream_dead_count"),
}


def _level_fields(level: str) -> tuple:
    try:
        return _LEVELS[level]
    except KeyError:
        raise ValueError(f"unknown sourcehealth level: {level!r}") from None


# level -> (样本数, 成功数, 延迟累计, 最近成功, 最近失败, 衰减锚点) 字段
_LEVEL_STATS = {
    "search": ("n", "ok", "lat", "last_ok", "last_fail", "updated_at"),
    "stream": ("stream_n", "stream_ok", "stream_lat",
               "stream_last_ok", "stream_last_fail", "stream_updated_at"),
}


def _ensure(s: dict) -> dict:
    """旧数据迁移：缺字段补 _blank 默认值。旧版 n/ok/lat 是两级混合
    统计，沿用为搜索级；stream_* 从 0 起，绝不把混合统计复制到
    取流级（否则取流画像一出生就带着搜索域的成功率）。"""
    for k, v in _blank().items():
        s.setdefault(k, v)
    # 旧数据无衰减锚点：以新代码首次见到它的时刻为锚，避免
    # last_ok 是远古时间戳时升级瞬间把历史权重清零。只给已有
    # 样本的级别设锚：新源另一级尚无样本时锚点保持 0，否则
    # 锚点被设成真实时刻、单调锚点下该级首批样本无法落锚。
    now = time.time()
    if not s.get("updated_at") and float(s.get("n") or 0) > 0:
        s["updated_at"] = now
    if not s.get("stream_updated_at") and float(
            s.get("stream_n") or 0) > 0:
        s["stream_updated_at"] = now
    return s


def _decay_factor(s: dict, level: str, now: float) -> float:
    """本级统计到 now 的衰减因子 0.5^(dt/半衰期)，dt<=0 不衰减。
    无锚点（未经 _ensure 的旧形状）退回 last_ok/last_fail 为锚；
    两者皆无则不衰减。"""
    _, _, _, last_ok_key, last_fail_key, upd_key = _LEVEL_STATS[level]
    anchor = float(s.get(upd_key) or 0.0)
    if not anchor:
        anchor = max(float(s.get(last_ok_key) or 0.0),
                     float(s.get(last_fail_key) or 0.0))
    if not anchor or now <= anchor:
        return 1.0
    return 0.5 ** ((now - anchor) / HALF_LIFE)


def _decayed(s: dict, level: str, now: float) -> tuple:
    """本级折算到 now 的 (n, ok, lat)：三者同因子衰减，成功率/
    平均延迟比值不变、样本置信度下降——新样本进来时相对权重
    变大，等级判定（MIN_SAMPLES 门槛）随闲置自动放松。"""
    n_key, ok_key, lat_key, _, _, _ = _LEVEL_STATS[level]
    f = _decay_factor(s, level, now)
    return (float(s.get(n_key, 0) or 0) * f,
            float(s.get(ok_key, 0) or 0) * f,
            float(s.get(lat_key, 0.0) or 0.0) * f)


def _load() -> dict:
    try:
        with open(_STATE_PATH, "r", encoding="utf-8") as f:
            d = json.load(f)
        if not isinstance(d, dict):
            return {}
        return {k: _ensure(v) for k, v in d.items()
                if isinstance(v, dict)}
    except (OSError, ValueError, TypeError, AttributeError):
        _log.debug("_load failed", exc_info=True)
        return {}


_STATS: dict[str, dict] = _load()


def _save_locked() -> None:
    try:
        import statejson
        statejson.atomic_write_json(_STATE_PATH, _STATS)
    except (OSError, ValueError, TypeError):
        _log.debug("_save_locked failed", exc_info=True)


def source_key_of(line: str | None, picked: dict | None = None) -> str:
    """从线路名（"src::显示名"）或 picked 记录取稳定的源 key。"""
    if picked:
        for k in ("source", "src", "source_key", "spider_src", "provider_key",
                  "play_from"):
            v = picked.get(k)
            if v:
                return str(v)
    if line and "::" in line:
        return line.split("::", 1)[0]
    return line or ""


def record(key: str, ok: bool, latency: float = 0.0,
           level: str = "search", now: float | None = None,
           reason: str | None = None) -> None:
    """记一次结果。level="search"（默认）记搜索/API 域，level="stream" 记取流域；
    两级的样本/成功/延迟/失败计数/死亡冷却全部独立，只更新本级字段，
    成功只复活本级。记账前先把本级旧账按半衰期衰减到 now 再加
    新样本（n/ok/lat 变为浮点有效样本数），锚点更新为 now。
    reason 为失败原因（探活路径传入）：失败且非空时截断 160 字存
    本级 last_fail_reason；成功不清历史原因（stats 以 last_ok/
    last_fail 时间区分当前状态与历史失败）。"""
    fails_key, dead_key, threshold, cooldown, count_key = _level_fields(level)
    (n_key, ok_key, lat_key, last_ok_key, last_fail_key,
     upd_key) = _LEVEL_STATS[level]
    key = (key or "").strip()
    if not key:
        return
    now = time.time() if now is None else float(now)
    with _LOCK:
        s = _STATS.get(key)
        if s is None:
            if len(_STATS) >= _MAX_KEYS:
                # 超容量：淘汰最久没动静的（两级 last 都算）
                old = min(_STATS, key=lambda k: max(
                    _STATS[k].get("last_ok", 0), _STATS[k].get("last_fail", 0),
                    _STATS[k].get("stream_last_ok", 0),
                    _STATS[k].get("stream_last_fail", 0)))
                _STATS.pop(old, None)
            s = _blank()
            _STATS[key] = s
        else:
            _ensure(s)
        # 时钟回拨：锚点单调不回退。否则回拨期间记一条把锚点
        # 拖回过去，时钟恢复后历史权重被多半衰期一次清零、
        # 冷却落到过去被绕过（复核确证 S1）。有效时刻取
        # max(now, 旧锚点)，衰减/冷却都按有效时刻算。
        anchor = float(s.get(upd_key) or 0.0)
        if now < anchor:
            now = anchor
        dn, dok, dlat = _decayed(s, level, now)
        s[n_key] = dn + 1
        s[ok_key] = dok
        s[lat_key] = dlat
        s[upd_key] = now
        if latency and latency > 0:
            s[lat_key] = dlat + float(latency)
        if ok:
            s[ok_key] = dok + 1
            s[fails_key] = 0
            s[last_ok_key] = now
            s[dead_key] = 0.0
            s[count_key] = 0            # 真恢复：退避级别归零
        else:
            s[fails_key] = int(s.get(fails_key, 0)) + 1
            s[last_fail_key] = now
            _reason = str(reason or "").strip()
            if _reason:
                s["stream_last_fail_reason" if level == "stream"
                  else "last_fail_reason"] = _reason[:160]
            if s[fails_key] >= threshold:
                # 连续熔断：冷却按 2 的幂递增，封顶 DEAD_COOLDOWN_MAX。
                n_dead = int(s.get(count_key, 0)) + 1
                s[count_key] = n_dead
                backoff = cooldown * (2 ** min(n_dead - 1, 6))
                s[dead_key] = now + min(backoff, DEAD_COOLDOWN_MAX)


def stats(key: str, now: float | None = None) -> dict:
    """单源画像。samples/success_rate/avg_latency 等原字段保持搜索级
    口径（管理台兼容）；取流级另以 stream_* 字段给出。样本数/
    成功率/平均延迟按衰减折算到 now（samples 为有效样本数取整）。"""
    now = time.time() if now is None else float(now)
    with _LOCK:
        s = _STATS.get(key)
        if not s:
            return {}
        dn, dok, dlat = _decayed(s, "search", now)
        sn_, sok, slat = _decayed(s, "stream", now)
        n = max(1.0, dn)
        sn = max(1.0, sn_)
        return {
            "key": key,
            "samples": int(round(dn)),
            "success_rate": round(min(1.0, dok / n), 3),
            "avg_latency": round(dlat / n, 2),
            "fails": s.get("fails", 0),
            "last_ok": s.get("last_ok", 0),
            "last_fail": s.get("last_fail", 0),
            "last_fail_reason": str(s.get("last_fail_reason") or ""),
            "dead_until": s.get("dead_until", 0),
            "dead_count": s.get("dead_count", 0),
            "stream_samples": int(round(sn_)),
            "stream_success_rate": round(min(1.0, sok / sn), 3),
            "stream_avg_latency": round(slat / sn, 2),
            "stream_fails": s.get("stream_fails", 0),
            "stream_last_ok": s.get("stream_last_ok", 0),
            "stream_last_fail": s.get("stream_last_fail", 0),
            "stream_last_fail_reason": str(
                s.get("stream_last_fail_reason") or ""),
            "stream_dead_until": s.get("stream_dead_until", 0),
            "stream_dead_count": s.get("stream_dead_count", 0),
        }


def is_dead(key: str, now: float | None = None,
            level: str = "search") -> bool:
    """本级死亡冷却窗内返回 True。level 默认为 "search"（搜索级 3 次/3 分钟）；
    取流熔断传 level="stream"（5 次/3 分钟）。沉底不排除的语义由调用方保持。"""
    _, dead_key, _, _, _ = _level_fields(level)
    now = now if now is not None else time.time()
    with _LOCK:
        s = _STATS.get(key)
        if not s:
            return False
        dead_until = float(s.get(dead_key, 0) or 0)
        if dead_until - now > DEAD_COOLDOWN_MAX:
            # 时钟前跳时记的冷却落在远未来：合法冷却至多
            # DEAD_COOLDOWN_MAX，超出部分夹回，避免源被误
            # 熔断一个月（复核确证 S2）。
            dead_until = now + DEAD_COOLDOWN_MAX
            s[dead_key] = dead_until
        if now < dead_until:
            return True
        # 冷却已过：清除死亡标记，放行一次试探（但保留长期失败率供排序）
        if s.get(dead_key):
            s[dead_key] = 0.0
        return False


def usable(key: str, now: float | None = None, level: str = "search") -> bool:
    """死源冷却窗内返回 False（供搜索阶段短路跳过）。默认搜索级。"""
    return not is_dead(key, now, level)


def _grade(s: dict, now: float, level: str = "search") -> int:
    """本级等级：0 健康 / 1 慢 / 2 高失败率 / 3 死亡冷却。
    只看本级的 dead_until 与 n/ok/lat，另一级状态不串扰。"""
    _, dead_key, _, _, _ = _level_fields(level)
    if now < s.get(dead_key, 0):
        return 3
    # 有效样本数衰减后判级：远古高失败/慢账闲置足够久自动放松，
    # 给恢复的源站重新试探的机会（死亡冷却不衰减，上面先判）。
    n, ok, lat = _decayed(s, level, now)
    # 有效样本数取整判门槛：6 次快速记账衰减后 n=5.999… 不应
    # 跌出 MIN_SAMPLES，与 stats 显示的 samples 口径一致。
    if round(n) >= MIN_SAMPLES:
        if (ok / n) < (1 - DEGRADED_FAIL_RATE):
            return 2
        if (lat / n) > SLOW_LATENCY:
            return 1
    return 0


def weight(key: str, now: float | None = None,
           level: str = "search") -> tuple:
    """本级排序权重，元组越小越优先：健康等级 → 平均延迟 → 成功率。
    无本级样本给中性值 (1, 5.0, 1.0)（未知源给一次机会）；但本级
    死亡冷却中（grade 3）即使样本为 0（旧数据迁移）也必须沉底。"""
    now = now if now is not None else time.time()
    with _LOCK:
        s = _STATS.get(key)
        if not s:
            return (1, 5.0, 1.0)  # 未知源给中间档，给一次机会
        grade = _grade(s, now, level)
        n, ok, lat = _decayed(s, level, now)
        if n < 0.5 and grade != 3:
            # 本级无画像或旧账已衰减到不足半个有效样本：中性，
            # 不借另一级统计，也不被远古慢账永久压底。
            return (1, 5.0, 1.0)
        # grade 3 且样本不足（旧数据迁移）也要沉底：分母按 1 兜底
        denom = n if n >= 0.5 else 1.0
        avg = lat / denom
        rate = min(1.0, ok / denom)
        # 死亡冷却最末；高失败率次之；慢源次之；健康按延迟/成功率细排
        return (grade, round(avg, 2), round(1 - rate, 3))


def ordered(keys, now: float | None = None, level: str = "search") -> list:
    """按本级健康权重排序一组源 key（稳定排序，未知源保持相对靠中）。
    默认搜索级；竞速侧传 level="stream"。"""
    now = now if now is not None else time.time()
    return sorted(keys, key=lambda k: weight(k, now, level=level))


def display_grade(key: str, now: float | None = None,
                  level: str = "search"):
    """海报/UI 角标用等级：本级无任何统计样本时返回 None（不显示点），
    避免给从未探测过的新源误标黄/红点。默认搜索级（角标语义不变）。
    返回 0~3 或 None。"""
    now = now if now is not None else time.time()
    with _LOCK:
        s = _STATS.get(key)
        n_key = _LEVEL_STATS[level][0]
        if not s or not s.get(n_key, 0):
            return None
        grade = _grade(s, now, level)
        if grade != 3 and _decayed(s, level, now)[0] < 0.5:
            return None     # 画像已衰减殆尽：不给陈旧结论标点
        return grade


def snapshot() -> dict:
    """管理页用：全部源画像。grade 为搜索级（兼容），另加 stream_grade。"""
    now = time.time()
    with _LOCK:
        out = {}
        for k in _STATS:
            st = stats(k, now=now)
            st["grade"] = _grade(_STATS[k], now)
            st["stream_grade"] = _grade(_STATS[k], now, level="stream")
            out[k] = st
        return out


def reset(key: str | None = None) -> None:
    with _LOCK:
        if key:
            _STATS.pop(key, None)
        else:
            _STATS.clear()
        _save_locked()


def flush() -> None:
    with _LOCK:
        _save_locked()
