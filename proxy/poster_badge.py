"""海报角标/速度（阶段 3 从 app.py 拆出）。

网盘名+健康等级角标、实测速度角标。只读内存表，不发网络请求。
_line_speed 在 hls_race（app 后段才导入），这里惰性取，避免
模块级循环导入；config 读取由 app 层注入（便于测试替身）。
"""
from __future__ import annotations

import inject as inj
import sourcehealth
from panmatch import _pan_match

try:
    from fnlog import get_logger
except ImportError:
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")


_log = get_logger("poster_badge")


def _line_speed_fn():
    from hls_race import _line_speed
    return _line_speed


def _default_config_read(key, default=None):
    from config import config
    return config.read(key, default)


def brief_line_flags(brief: dict) -> tuple[str, int | None, set]:
    """扫描 brief 的所有线路，返回 (网盘名标注, 最优健康等级, 网盘源key集合)。

    网盘名：任一线路播放地址命中网盘特征即给出（如"夸克"/"UC"/"阿里"），多盘取首个；
    健康等级：在非死线路里取最优（grade 数值越小越优）；全死则返回 3。"""
    pan_names: list[str] = []
    pan_keys: set = set()
    grades: list[int] = []
    for lname, eps in (brief.get("lines") or {}).items():
        src_key = sourcehealth.source_key_of(lname)
        if src_key:
            g = sourcehealth.display_grade(src_key)
            if g is not None:
                grades.append(g)
        for e in eps:
            url = str(e.get("url") or "")
            pv = _pan_match(url) if url else None
            if pv is not None:
                nm = pv.get("name", "")
                tag = nm.replace("网盘", "")
                if tag and tag not in pan_names:
                    pan_names.append(tag)
                if src_key:
                    pan_keys.add(src_key)
    pan_label = "/".join(pan_names[:3])
    # 只在有真实探测样本时显示健康点；全死(3)且无更优时显示红点
    live = [g for g in grades if g != 3] or grades
    grade = min(live) if live else None
    return pan_label, grade, pan_keys


def format_speed_badge(kbps: float) -> str:
    try:
        v = float(kbps)
    except (TypeError, ValueError):
        return ""
    if v <= 0:
        return ""
    if v >= 1024:
        return f"⚡{v / 1024:.1f}MB/s"
    return f"⚡{v:.0f}KB/s"


def brief_best_speed(brief: dict) -> float:
    """该片各线路实测吞吐的最大值（KB/s）；无实测/全部过期返回 0.0。"""
    best = 0.0
    for lname in (brief or {}).get("lines") or {}:
        try:
            s = _line_speed_fn()({"line": lname})
        except Exception:  # noqa: BLE001
            _log.debug("_brief_best_speed failed", exc_info=True)
            continue
        if s > best:
            best = s
    return best


def poster_speed_badge_on(config_read=None) -> bool:
    try:
        return bool((config_read or _default_config_read)("poster_speed_badge", True))
    except Exception:  # noqa: BLE001
        _log.debug("_poster_speed_badge_on failed", exc_info=True)
        return True


def brief_speed_badge(brief: dict, config_read=None) -> str:
    """该片海报角标文本；开关关 / 无实测值 / 全部过期时为空串。"""
    if not poster_speed_badge_on(config_read):
        return ""
    return format_speed_badge(brief_best_speed(brief))


def line_speed_badge(line: str, config_read=None) -> str:
    """单条线路的实测速度角标文本（线路墙卡用）；无实测/过期/开关关为空串。"""
    if not poster_speed_badge_on(config_read) or not line:
        return ""
    return format_speed_badge(_line_speed_fn()({"line": line}))


def brief_poster_badged(brief: dict) -> str:
    """按 brief 线路的网盘/健康情况生成带角标的海报路径。"""
    cover = brief.get("poster") or ""
    if not cover:
        return ""
    pan_label, grade, _ = brief_line_flags(brief)
    try:
        return inj._poster_badged(cover, pan_label, grade)
    except Exception:  # noqa: BLE001
        _log.debug("_brief_poster_badged failed", exc_info=True)
        return inj._poster(cover)
