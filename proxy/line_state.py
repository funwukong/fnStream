"""线路实测状态（阶段 3 从 hls_race.py 拆出）。

线路吞吐 EMA、每集码率、idj 慢线判定与起播选线、手动选线记忆。
纯内存状态 + 纯决策函数，不发网络请求。
"""
from __future__ import annotations

import re
import time

import linepredict
import sourcehealth

from fnlog import get_logger

_log = get_logger("app")


def _now() -> float:
    return time.monotonic()


def _episode_key(picked: dict) -> str:
    return f'{picked.get("online_guid", "")}|{int(picked.get("index", 0) or 0)}'


_LINE_BAD_TTL = 300.0          # 坏线记忆 5 分钟（签名时效内，避免长期误判偶发抖动）
_LINE_BAD: dict[str, float] = {}
_PROBE_TIMEOUT = 8.0
_PROBE_MAX_CANDIDATES = 8     # 最多探测候选线路数（控制起播开销）
_PROBE_RANGE = "bytes=0-2047"


def _line_bad_key(picked: dict) -> str:
    return f'{picked.get("online_guid", "")}|{picked.get("line", "")}|{int(picked.get("index", 0) or 0)}'


def _mark_line_bad(picked: dict) -> None:
    if not picked or not picked.get("line"):
        return
    # 红果单线本地转码：冷启动失败不是坏线，标记只会放大重试。
    if "hongguo_web" in str(picked.get("url") or ""):
        return
    _LINE_BAD[_line_bad_key(picked)] = _now()
    if len(_LINE_BAD) > 1000:
        for k in list(_LINE_BAD)[:500]:
            _LINE_BAD.pop(k, None)


def _line_is_bad(picked: dict) -> bool:
    ts = _LINE_BAD.get(_line_bad_key(picked))
    if ts is None:
        return False
    if _now() - ts >= _LINE_BAD_TTL:
        _LINE_BAD.pop(_line_bad_key(picked), None)
        return False
    return True


def _autofail_on() -> bool:
    from app import config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        return bool(config.read("line_autofail",True))
    except Exception:
        _log.debug("_autofail_on failed", exc_info=True)
        return True


def _source_health_enabled() -> bool:
    """源健康自动降级开关（config.source_health_enabled，默认 True）。

    关时：搜索不再跳过冷却窗内的死源，也不再记录新的健康画像
    （降级不记录/不冷却）；取流级熔断（播放 dodge/竞速沉底）不受此开关影响，
    那是播放链的故障切换，不是搜索降级。
    """
    from app import config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        return bool(config.read("source_health_enabled",True))
    except Exception:
        _log.debug("_source_health_enabled failed", exc_info=True)
        return True


def _domain_heal_enabled() -> bool:
    """域名自愈开关（config.domain_heal_enabled，默认 True）。

    关时：/v/api/ext/source/heal 不再试备用域名，直接返回空结果，不换域名。
    """
    from app import config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        return bool(config.read("domain_heal_enabled",True))
    except Exception:
        _log.debug("_domain_heal_enabled failed", exc_info=True)
        return True


def _episode_candidates(picked: dict, include_current: bool = True) -> list[dict]:
    """枚举该集在各线路下的可播目标（按 store 默认顺序：默认线在前）。
    直接复用索引，不发起任何网络请求。"""
    from app import store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    og = picked.get("online_guid", "")
    idx = int(picked.get("index", 0) or 0)
    cur_line = picked.get("line")
    brief = store.get_title_by_guid(og) if og else None
    if not brief:
        return []
    default = store.best_line(og)
    ordered = ([default] if default else []) + \
              [ln for ln in brief.get("lines", {}) if ln != default]
    out: list[dict] = []
    seen = set()
    for ln in ordered:
        if not include_current and ln == cur_line:
            continue
        eps = store._direct_eps(brief, ln)
        if idx >= len(eps):
            continue  # 该线路没有这一集（如小雅仅 1 集），直接排除
        t = store.resolve_episode(og, ln, idx)
        if not t or not t.get("url"):
            continue
        t = dict(t, ep_guid=picked.get("ep_guid", ""),
                 kind=picked.get("kind", "title"))
        # 同 store.target_lines：idj 双线同 eid，去重键带线名。
        dedup_key = ((t["url"], ln) if t.get("idj") else t["url"])
        if dedup_key in seen:
            continue
        seen.add(dedup_key)
        out.append(t)
    return out


def _ordered_candidates(picked: dict) -> list[dict]:
    """候选排序：当前线置顶，已知坏线沉底。"""
    from app import _episode_candidates, _line_is_bad  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    cands = _episode_candidates(picked)
    cur = picked.get("line")

    def rank(t: dict) -> tuple:
        from app import _line_is_bad  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        sk = sourcehealth.source_key_of(t.get("line"), t)
        # 当前线置顶 → 坏线/死源沉底 → 按源健康画像（成功率/延迟）排序
        return (t["line"] != cur,
                _line_is_bad(t),
                sourcehealth.weight(sk, level="search") if sk else (1, 5.0, 1.0))

    cands.sort(key=rank)
    return cands


# --- 线路实测吞吐（KB/s，指数滑动平均） ------------------------------------
# 竞速只比"首字节延迟"，会挑中"响应快、吞吐烂"的线：实测同一部片里既有 250 KB/s
# 的线，也有 26 KB/s 的坑，延迟上看不出差别，播起来差 10 倍。播放时顺便把每条线
# 真实下片速度记下来（零额外流量），下次选线优先用真快的。
_LINE_SPEED: dict[str, tuple[float, float]] = {}   # line -> (KB/s, ts)


def _remember_speed(picked: dict | None, kbps: float) -> None:
    if not picked or not picked.get("line") or kbps <= 0:
        return
    k = str(picked["line"])
    old = _LINE_SPEED.get(k)
    val = kbps if old is None else old[0] * 0.6 + kbps * 0.4
    _LINE_SPEED[k] = (val, _now())
    if len(_LINE_SPEED) > 800:
        for kk in list(_LINE_SPEED)[:400]:
            _LINE_SPEED.pop(kk, None)


def _line_speed(picked: dict) -> float:
    rec = _LINE_SPEED.get(str(picked.get("line", "")))
    if not rec:
        return 0.0
    if _now() - rec[1] > 3600:           # 一小时前的观测不再作数
        _LINE_SPEED.pop(str(picked.get("line", "")), None)  # 过期即删，不占位
        return 0.0
    return rec[0]


_SPEED_PRIOR = 150.0   # 未知线路的先验吞吐（KB/s）：没测过的线当作"可能还行"
_SPEED_GOOD = 200.0    # 达到这个实测吞吐才值得直接单发复用，低于它就换线再找


def _line_score(cand: dict) -> float:
    """选线用的吞吐评分：测过的用实测值，没测过的给先验值。

    没测过的线不能排在"实测很差（如 60 KB/s）"的线后面——否则一次测到烂线就
    永远不再试别的线。先验 150 介于"已知很差"和"已知不错"之间。"""
    s = _line_speed(cand)
    return s if s > 0 else _SPEED_PRIOR


# ---- 修 bug「idj慢线有实测吞吐却永不换线」----
# idj 不竞速（串行 sidecar，判定不动）：默认线实测吞吐（_LINE_SPEED，
# 真实播放记的）低于该集该线码率一半时，下次起播自动换同集其他线。
# 码率来源：master BANDWIDTH（_fetch_playlist 捕获）或首分片
# 字节/EXTINF（验活下载/分片播放实测），按 集+线路 记 1 小时。
# 手切尊重：手切记录 30 分钟内不自动换走；自动选择记录复用，
# 换过去的线也慢时冷却 10 分钟内不横跳（留在自动线，不弹回默认）。
_EP_BITRATE: dict[str, tuple[float, float]] = {}  # og|idx|line -> (ts, KB/s)
_EP_BITRATE_TTL = 3600.0
_IDJ_AUTO_LINE: dict[str, tuple[float, str, str]] = {}  # ep -> (ts, from, to)
_IDJ_HAND_PICK: dict[str, tuple[float, str]] = {}       # ep -> (ts, line)
_IDJ_LAST_SERVED: dict[str, tuple[float, str]] = {}     # ep -> (ts, line)
_IDJ_SWITCH_COOLDOWN = 600.0
_IDJ_HAND_TTL = 1800.0


def _ep_line_key(og: str, idx, line: str) -> str:
    try:
        idx = int(idx or 0)
    except (TypeError, ValueError):
        idx = 0
    return f"{og}|{idx}|{line}"


def _remember_ep_bitrate(picked: dict | None, kbps: float) -> None:
    if not picked or not picked.get("online_guid") or not picked.get("line"):
        return
    try:
        kbps = float(kbps)
    except (TypeError, ValueError):
        return
    if not (0 < kbps < 102400):
        return
    _EP_BITRATE[_ep_line_key(picked["online_guid"],
                             picked.get("index", 0), picked["line"])] = \
        (_now(), kbps)
    while len(_EP_BITRATE) > 2000:
        _EP_BITRATE.pop(next(iter(_EP_BITRATE)), None)


def _ep_bitrate(og: str, idx, line: str) -> float:
    rec = _EP_BITRATE.get(_ep_line_key(og, idx, line))
    if not rec:
        return 0.0
    if _now() - rec[0] > _EP_BITRATE_TTL:
        _EP_BITRATE.pop(_ep_line_key(og, idx, line), None)
        return 0.0
    return rec[1]


def _line_known_slow(og: str, idx, line: str) -> bool:
    """实测吞吐 < 码率一半（两者都有新鲜实测才判定，不猜）。"""
    speed = _line_speed({"line": line})
    bitrate = _ep_bitrate(og, idx, line)
    return bool(speed > 0 and bitrate > 0 and speed < bitrate / 2.0)


def clear_idj_slow_state() -> None:
    _EP_BITRATE.clear()
    _IDJ_AUTO_LINE.clear()
    _IDJ_HAND_PICK.clear()
    _IDJ_LAST_SERVED.clear()


def _idj_hand_line(og: str, idx) -> str:
    rec = _IDJ_HAND_PICK.get(_episode_key(
        {"online_guid": og, "index": idx}))
    if not rec or _now() - rec[0] > _IDJ_HAND_TTL:
        return ""
    return rec[1]


def note_idj_hand_pick(og: str, idx, line: str) -> None:
    if og and line:
        _IDJ_HAND_PICK[_episode_key(
            {"online_guid": og, "index": idx})] = (_now(), line)
        while len(_IDJ_HAND_PICK) > 1000:
            _IDJ_HAND_PICK.pop(next(iter(_IDJ_HAND_PICK)), None)


def note_idj_served(og: str, idx, line: str) -> None:
    if og and line:
        _IDJ_LAST_SERVED[_episode_key(
            {"online_guid": og, "index": idx})] = (_now(), line)
        while len(_IDJ_LAST_SERVED) > 1000:
            _IDJ_LAST_SERVED.pop(next(iter(_IDJ_LAST_SERVED)), None)


def idj_note_explicit_line(picked: dict, explicit_line: str) -> None:
    """显式带 line 的起播里识别手切（与自动首变体区分）。

    - 选非默认线且不是上次自动换过去的线 -> 手切；
    - 选默认线、而上一集次实际播的是别的线且那不是自动线
      -> 用户手切回默认线，记手切（自动换线不许再换走）；
    - 选默认线且上次播的是自动线 -> 只是新一次起播的默认，
      不是手切，自动选择继续生效。"""
    if not picked or not explicit_line or not picked.get("online_guid"):
        return
    og = picked["online_guid"]
    idx = picked.get("index", 0)
    try:
        cands = _episode_candidates(picked)
    except (AttributeError, TypeError, ValueError, KeyError):
        cands = []
    if not (picked.get("idj") or picked.get("_idj_orig")
            or any(c.get("idj") for c in cands)):
        return
    default = cands[0].get("line") if cands else picked.get("line")
    ep = _episode_key(picked)
    auto = _IDJ_AUTO_LINE.get(ep)
    last = _IDJ_LAST_SERVED.get(ep)
    if explicit_line != default:
        if not (auto and explicit_line == auto[2]):
            note_idj_hand_pick(og, idx, explicit_line)
    elif last and last[1] != default \
            and not (auto and last[1] == auto[2]):
        note_idj_hand_pick(og, idx, explicit_line)
    note_idj_served(og, idx, explicit_line)


def choose_idj_start_line(picked: dict, targets: list[dict],
                          explicit_line: str = "") -> dict | None:
    """下次起播自动换线决策（纯内存，不竞速不探测）。

    返回应排到首位的同集目标，或 None（保持默认）。explicit_line
    非空（手切/已 pin 线）一律不换。"""
    if explicit_line or not picked or not picked.get("online_guid"):
        return None
    real = [t for t in (targets or [])
            if t.get("line") and not t.get("_pansou_manual")]
    if len(real) < 2:
        return None
    if not (picked.get("idj") or any(t.get("idj") for t in real)):
        return None
    og, idx = picked["online_guid"], picked.get("index", 0)
    default = real[0]
    if _idj_hand_line(og, idx) == default["line"]:
        return None  # 手切尊重：用户刚亲手选了这条慢线
    ep = _episode_key(picked)
    auto = _IDJ_AUTO_LINE.get(ep)
    if auto and auto[1] == default["line"]:
        chosen = next((t for t in real if t["line"] == auto[2]), None)
        if chosen is not None:
            if not _line_known_slow(og, idx, chosen["line"]):
                return chosen  # 自动选择复用，不重置冷却
            if _now() - auto[0] < _IDJ_SWITCH_COOLDOWN:
                return chosen  # 冷却防抖：不横跳、不弹回默认慢线
            # 冷却已过且自动线也慢：下面再挑第三条（排除已知慢线）
    if not _line_known_slow(og, idx, default["line"]):
        return None
    cands = []
    for order, t in enumerate(real[1:], 1):
        if _line_is_bad({**t, "online_guid": og, "index": idx}):
            continue
        if _line_known_slow(og, idx, t["line"]):
            continue
        # 已测吞吐高的优先；都没测过保持菜单原序（不赌、不竞速）
        cands.append((-_line_speed(t), order, t))
    if not cands:
        return None
    cands.sort(key=lambda x: (x[0], x[1]))
    chosen = cands[0][2]
    _IDJ_AUTO_LINE[ep] = (_now(), default["line"], chosen["line"])
    while len(_IDJ_AUTO_LINE) > 1000:
        _IDJ_AUTO_LINE.pop(next(iter(_IDJ_AUTO_LINE)), None)
    _log.info("idj慢线自动换线: 《%s》%s -> %s (实测%.0fKB/s < 码率%.0fKB/s一半)",
              picked.get("title"), default["line"], chosen["line"],
              _line_speed(default), _ep_bitrate(og, idx, default["line"]))
    return chosen


def reorder_idj_start_targets(picked: dict, targets: list[dict],
                              explicit_line: str = "") -> list[dict]:
    chosen = choose_idj_start_line(picked, targets, explicit_line)
    if chosen is None:
        return targets
    note_idj_served(picked.get("online_guid", ""),
                    picked.get("index", 0), chosen["line"])
    return [chosen] + [t for t in targets if t is not chosen]


# ===== 完全自动选最快线 =====
_LINE_FAST_TTL = 600.0          # 最快线记忆 10 分钟
_LINE_FAST: dict[str, tuple[float, str]] = {}   # 集 key -> (ts, line)
_RACE_CONCURRENCY = 4


def _remember_fast(picked: dict, line: str, latency: float | None = None) -> None:
    """记下竞速实测最快线（竞速胜者记忆，turbo 实测结果为准）。

    只有竞速胜者能写这里；预测结果绝不写这里，零竞速直出也不写——直出
    只是复用预测记忆，不把它升级成竞速实测结果。
    另把实测胜者同步给本片预测缓存（单向：turbo 实测 → linepredict，供下次
    起播作可信直出候选或竞速优先种子；linepredict 绝不反向写竞速记忆）。
    """
    if not line:
        return
    _LINE_FAST[_episode_key(picked)] = (_now(), line)
    if len(_LINE_FAST) > 1000:
        for k in list(_LINE_FAST)[:500]:
            _LINE_FAST.pop(k, None)
    try:
        linepredict.remember(
            _episode_key(picked), line,
            float(latency) if latency is not None else 0.0)
    except Exception:
        _log.debug("_remember_fast failed: line=%s", line, exc_info=True)
        pass


def remembered_fast_line(picked: dict) -> str | None:
    """该集上一次竞速选出的最快线（未过期、且当前未被标记为坏线）。

    只读 turbo 竞速记忆。预测线的可信直出不在这里回落——它走
    trusted_predicted_target（_ensure_playable 在竞速前先试直出），
    预测线在竞速内部仍只作候选排序种子（见 _race_candidates）。
    """
    from app import _line_is_bad  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    rec = _LINE_FAST.get(_episode_key(picked))
    if not rec:
        return None
    ts, line = rec
    if _now() - ts >= _LINE_FAST_TTL:
        _LINE_FAST.pop(_episode_key(picked), None)
        return None
    if _line_is_bad({**picked, "line": line}):
        _LINE_FAST.pop(_episode_key(picked), None)
        return None
    return line


def _fastest_on() -> bool:
    from app import config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        return bool(config.read("line_fastest",True))
    except Exception:
        _log.debug("_fastest_on failed", exc_info=True)
        return True


def _fixed_line_direct_on() -> bool:
    """固定线直出开关（config.fixed_line_direct，默认 True）。

    开时：用户手动选线直接用该线，不再先探活（见 _ensure_playable）；
    自动起播不受此开关影响，仍走竞速流程。
    """
    from app import config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        return bool(config.read("fixed_line_direct",True))
    except Exception:
        _log.debug("_fixed_line_direct_on failed", exc_info=True)
        return True


# ---- 播放中静默换线（解冻第 3 项）----
# 触发点：播放器重取 main.m3u8 时（seek/分片报错后恢复/清单刷新），_serve_normal
# 在 _ensure_playable 之后调用 _maybe_mid_switch。首播不换线：无分片历史时
# cur_line_slow 为 None，直接返回。
# 决策只用已有实测数据：分片耗时（linepredict._SEG）、线路实测吞吐
# （_LINE_SPEED，经 _line_score/_line_speed）、冠军线记忆
# （linepredict.fastest）；不为决策新增同步探测。
# 防抖：每集 30 秒内最多换一次（linepredict._SWITCH_COOLDOWN，样本路径与
# 后备路径共用同一冷却戳）；上限：同一集连续换线失败 3 次后不再主动换线。
_MID_SWITCH_MAX_FAILS = 3        # 同一集连续换线失败上限（换过去的新线取不到清单）
_MID_SWITCH_FAIL_TTL = 600.0     # 失败计数有效期（秒）；过期后重新计数
_MID_SWITCH_FAILS: dict[str, tuple[int, float]] = {}  # 集 key -> (失败次数, 最近失败时间)


def _mid_switch_on() -> bool:
    """播放中静默换线开关（config.mid_playback_switch，默认 True）。
    关时恢复旧行为：劣化走既有失败路径。"""
    from app import config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        return bool(config.read("mid_playback_switch",True))
    except Exception:
        _log.debug("_mid_switch_on failed", exc_info=True)
        return True


def _mid_switch_failures(picked: dict) -> int:
    """该集当前连续换线失败次数（过期清零）。"""
    key = _episode_key(picked)
    rec = _MID_SWITCH_FAILS.get(key)
    if not rec:
        return 0
    n, ts = rec
    if _now() - ts >= _MID_SWITCH_FAIL_TTL:
        _MID_SWITCH_FAILS.pop(key, None)
        return 0
    return n


def _mid_switch_note_fail(picked: dict) -> None:
    """记一次换线失败（换过去的新线取不到清单）。达到上限后不再主动换线。"""
    key = _episode_key(picked)
    n = _mid_switch_failures(picked)
    _MID_SWITCH_FAILS[key] = (n + 1, _now())
    if len(_MID_SWITCH_FAILS) > 1000:
        for k in list(_MID_SWITCH_FAILS)[:500]:
            _MID_SWITCH_FAILS.pop(k, None)


def _mid_switch_note_ok(picked: dict) -> None:
    """换线成功出流：清零该集失败计数。"""
    _MID_SWITCH_FAILS.pop(_episode_key(picked), None)


def _pick_mid_switch_target(picked: dict) -> dict | None:
    """播放中静默换线的决策（纯内存数据，不发任何网络请求）。

    返回应切换到的同集目标，或 None（不换线）。不换线的几种情况：
    当前线不慢、无可用备选、备选已被记坏、30 秒冷却未过、连续失败已达上限、
    备选线没有任何实测数据（不赌没测过的线）。
    """
    from app import _episode_candidates, _line_is_bad, _line_score, _line_speed  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    if not picked or not picked.get("online_guid") or not picked.get("line"):
        return None
    og = picked["online_guid"]
    idx = int(picked.get("index", 0) or 0)
    cur_line = picked["line"]
    if _mid_switch_failures(picked) >= _MID_SWITCH_MAX_FAILS:
        return None
    if not linepredict.switch_allowed(og, idx):
        return None
    cands = [c for c in _episode_candidates(picked, include_current=False)
             if not _line_is_bad(c)]
    if not cands:
        return None
    by_line = {c.get("line"): c for c in cands}
    # ① 分片耗时实测：另一条线有新鲜的更快分片样本（冷却戳由其内部记下）
    fast = linepredict.pick_faster_line(og, idx, cur_line)
    if fast and fast in by_line:
        return by_line[fast]
    # pick_faster_line 为 None 时当前线未必不慢（可能只是他线无样本）：
    # ② 确认当前线是否持续慢，不慢则不换
    if linepredict.cur_line_slow(og, idx, cur_line) is None:
        return None
    # ③ 只用已实测数据挑备选：实测吞吐达标，或 linepredict 冠军线记忆；
    # 实测达标者按吞吐分排序，冠军线次之；都没测过的线不碰
    pred = None
    try:
        pred = linepredict.fastest(linepredict.ep_key(og, idx))
    except Exception:
        _log.debug("_pick_mid_switch_target failed", exc_info=True)
        pred = None
    ranked = []
    for c in cands:
        ln = c.get("line")
        if not ln or ln == cur_line:
            continue
        good = _line_speed(c) >= _SPEED_GOOD
        is_pred = bool(pred) and ln == pred
        if not (good or is_pred):
            continue
        ranked.append((0 if good else 1, -_line_score(c), ln))
    if not ranked:
        return None
    ranked.sort()
    linepredict.mark_switched(og, idx)
    return by_line[ranked[0][2]]


def _maybe_mid_switch(picked: dict, auto: bool) -> dict | None:
    """_serve_normal 的换线入口：仅 auto 起播（系统选线）可静默换线。

    auto=False = 用户手动选线（query 带 line）：绝不擅自换走，劣化只走
    既有故障切换（第 1 项固定线直出的语义）。开关关时返回 None（旧行为）。
    返回新目标或 None（不换线）。"""
    if not auto:
        return None
    if not _mid_switch_on():
        return None
    target = _pick_mid_switch_target(picked)
    if target is not None:
        _log.info("播放中静默换线 %s -> %s 《%s》",
                  picked.get("line"), target.get("line"), picked.get("title"))
    return target


def _zero_race_on() -> bool:
    """零竞速直出开关（config.linepredict_zero_race，默认开）。

    关时恢复旧行为：预测线只在竞速候选排序里作 tiebreak，起播仍全量竞速。
    """
    from app import config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        return bool(config.read("linepredict_zero_race",True))
    except Exception:
        _log.debug("_zero_race_on failed", exc_info=True)
        return True


def trusted_predicted_target(picked: dict) -> dict | None:
    """可信预测线直出目标（零竞速秒播）；不可信/缺失时返回 None，回退竞速。

    “可信” = 以下全部成立，缺一不可：
    1. 开关开（linepredict_zero_race）且预测功能开（linepredict_enabled）；
    2. 新鲜：linepredict.fastest 在 30 分钟 TTL 内（沿用 linepredict 现有
       口径；过期由 fastest 自行丢弃）；
    3. 该线是本集的真实候选（_episode_candidates 里有这一集），否则无从直出；
    4. 未被标记坏线；一旦是坏线，失效该条预测记忆并回退竞速；
    5. 够快（二者居其一）：
       a. 探测延迟 < linepredict.SLOW_SEC（1.5s）——linepredict 自己的“不够
          秒播”阈值，ready_or_reprobe 判定就绪也用它；不用 grade() 作门：
          grade 只是海报角标档位（<0.8s 快 / <2.5s 中 / >=2.5s 慢），其中
          2 档 0.8–2.5s 横跨了 1.5s 慢阈值，分不清“能直出”与“慢线”；
       b. 或该线实测吞吐 >= _SPEED_GOOD（200 KB/s）——与竞速内已知快线
          单发直探用同一条线；吞吐达标时即使某次探测延迟偏高（如探活时
          抖动）也可直出。
    只读记忆、不发任何网络请求；绝不写竞速最快线记忆（直出只是复用预测，
    不把它升级成竞速实测结果）。
    """
    if not picked or not picked.get("online_guid"):
        return None
    if not _zero_race_on():
        return None
    from app import _episode_candidates, _line_is_bad, _line_speed, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        if not bool(config.read("linepredict_enabled",True)):
            return None
    except Exception:
        _log.debug("trusted_predicted_target failed", exc_info=True)
        return None
    key = _episode_key(picked)
    pred = linepredict.fastest(key)
    if not pred:
        return None
    if _line_is_bad({**picked, "line": pred}):
        linepredict.invalidate(key)
        return None
    lat = linepredict.latency(key)
    fast_by_latency = lat is not None and lat < linepredict.SLOW_SEC
    fast_by_throughput = _line_speed({"line": pred}) >= _SPEED_GOOD
    if not (fast_by_latency or fast_by_throughput):
        return None
    for cand in _episode_candidates(picked):
        if cand.get("line") == pred:
            return cand
    return None

def _race_candidates(picked: dict, seed: str = "") -> list[dict]:
    """竞速候选：默认线/上次最快线在前，坏线排除（除非全坏），限量。"""
    from app import _episode_candidates, _line_is_bad, _line_score, config, remembered_fast_line, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    cands = _episode_candidates(picked)
    default = store.best_line(picked.get("online_guid", ""))
    fast = remembered_fast_line(picked)
    # 预测线在竞速内只作优先种子——在吞吐打分相同、且非上次竞速最快线时
    # 排前一位。竞速仍全量跑（first-success wins 不变），取流健康/吞吐
    # 仍在预测种子之前，预测线不进竞速最快线记忆、不替代竞速结果。
    # 可信预测的零竞速直出不在竞速里发生：_ensure_playable 在调竞速前先试
    # trusted_predicted_target，可信就直接起播、根本不进这里。
    pred = None
    try:
        if bool(config.read("linepredict_enabled",True)):
            pred = linepredict.fastest(_episode_key(picked))
    except Exception:
        _log.debug("_race_candidates failed", exc_info=True)
        pred = None
    cands = [c for c in cands if not _line_is_bad(c)] or cands
    try:
        n = int(config.read("line_fastest_max",6))
    except Exception:
        _log.debug("_race_candidates failed", exc_info=True)
        n = 6
    # 先算 rank 排序、再截断（第一阶段）：旧逻辑先按源顺序截到 n 条
    # 再排序，会把排在后面但更优（吞吐高/取流健康）的线路提前丢掉。

    def _src_dead(c: dict) -> bool:
        # 源级取流熔断（上游 v0.2.70）：某资源站取流域名整片不可达时（搜索域可能
        # 仍正常），其所有线路在竞速里沉底，避免每部片都先撞长超时再换线。
        # 取流级阈值 5 次/3 分钟（level="stream"），与搜索级 3 次/3 分钟分开记。
        # 关键：熔断源只沉底、绝不排除——健康候选不足 n 时用它们补足，保证竞速总有
        # 候选，避免“源被熔断→候选只剩 1 条且恰好是死链→起播直接失败”。
        try:
            sk = sourcehealth.source_key_of(c.get("line"), c)
            return bool(sk) and sourcehealth.is_dead(sk, level="stream")
        except Exception:
            _log.debug("_src_dead failed", exc_info=True)
            return False

    def _stream_weight(c: dict) -> tuple:
        # 取流级健康权重（第一阶段）：grade 3 即取流熔断沉底，grade 2
        # 高取流失败率、grade 1 取流慢依次靠后；无取流样本给中性值。
        # 只沉底不排除，候选不足时仍靠它们补足竞速。
        try:
            sk = sourcehealth.source_key_of(c.get("line"), c)
            return (sourcehealth.weight(sk, level="stream")
                    if sk else (1, 5.0, 1.0))
        except (AttributeError, TypeError, ValueError):
            _log.debug("_stream_weight failed", exc_info=True)
            return (1, 5.0, 1.0)

    def rank(c: dict) -> tuple:
        from app import _line_score  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        return (_src_dead(c),                          # 熔断源沉底（仍在候选内）
                _stream_weight(c),                   # 取流级健康（熔断之后、吞吐之前）
                -round(_line_score(c), 1),           # 实测/先验吞吐高的线优先
                c["line"] != fast if fast else True,
                c["line"] != pred if pred else True,
                c["line"] != default if default else True,
                # 种子只作最后一级 tiebreak，绝不盖过吞吐打分/最快线/默认线
                # （竞速内的排序规则不变；零竞速直出在 _ensure_playable 里
                # 先于竞速发生，不走这里）。
                c["line"] != seed if seed else True)

    cands.sort(key=rank)
    return cands[:max(2, n)]
# idj1 线路可播过滤预算（秒）：单条 8 秒、总预算 15 秒。
# 单条超时必须由 sidecar 内执行（_resolve_idj 的 timeout 参数直达
# Sidecar.call，超时即杀进程放锁），绝不能用 asyncio.wait_for 包
# _resolve_idj：wait_for 只取消等待方不取消跑 sidecar 的线程，超
# 时的 play() 会继续占着串行锁，后面的线排队等锁、逐个 5 秒超时被
# 误判成死线——实测症状就是只剩第一条线（见 2026-12-05 ai_adult）。
_IDJ_FILTER_PER_LINE = 8.0
_IDJ_FILTER_TOTAL = 15.0
_IDJ_PROBE_TIMEOUT = 5.0


_PROBE_LAST_STATUS: dict[str, int] = {}
