#!/usr/bin/env python3
"""本地占位海报（无海报条目用，不依赖外网）。

.db 条目没有可用海报（无海报列/全空/相对路径/非 http 形态）时，
海报墙与详情不能空白：注入层生成 ``fnstream-placeholder://<b64>``
引用，走既有 ``/online/<token>.jpg`` 海报路由，本模块在服务端
现生成图片——分类色渐变 + 标题字（有 Pillow 与 CJK 字体时烧字；
无 Pillow 时纯标准库生成 PNG 分类色占位，各端图片加载器可解，
不学 SVG 在 App/TV 端空白）。

引用里只带标题/分类/年份（截断），成人库调用方传通用标题，
不把成人标题写进海报 URL。
"""
from __future__ import annotations

import base64
import hashlib
import io
import json
import struct
import threading
import zlib

try:
    from fnlog import get_logger
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("poster_placeholder")

PREFIX = "fnstream-placeholder://"
_CACHE: dict[tuple, tuple[bytes, str]] = {}
_CACHE_MAX = 256
_LOCK = threading.Lock()

# 分类色：常见分类固定色，其余按分类名哈希取色（同类同色）。
_CATEGORY_COLORS = {
    "剧情": (37, 99, 235), "喜剧": (234, 179, 8), "动作": (220, 38, 38),
    "爱情": (219, 39, 119), "科幻": (124, 58, 237), "恐怖": (55, 65, 81),
    "电视剧": (8, 145, 178), "电影": (37, 99, 235), "动漫": (16, 185, 129),
    "综艺": (249, 115, 22), "纪录片": (101, 163, 13), "短剧": (190, 24, 93),
    "未分类": (71, 85, 105), "本地库": (71, 85, 105),
}
_PALETTE = ((37, 99, 235), (8, 145, 178), (16, 185, 129), (101, 163, 13),
            (234, 179, 8), (249, 115, 22), (220, 38, 38), (219, 39, 119),
            (124, 58, 237), (79, 70, 229))


def placeholder_ref(title: str, category: str = "",
                    year: str = "") -> str:
    """标题/分类/年份 -> 占位海报引用（注入层再签 /online token）。"""
    payload = {"t": str(title or "本地库")[:60],
               "c": str(category or "")[:24],
               "y": str(year or "")[:8]}
    tok = base64.urlsafe_b64encode(
        json.dumps(payload, ensure_ascii=False).encode()).decode()
    return PREFIX + tok.rstrip("=")


def is_placeholder_ref(value: str) -> bool:
    return str(value or "").startswith(PREFIX)


def parse_placeholder_ref(value: str) -> dict | None:
    if not is_placeholder_ref(value):
        return None
    tok = str(value)[len(PREFIX):].strip()
    try:
        raw = base64.urlsafe_b64decode(tok + "=" * (-len(tok) % 4))
        data = json.loads(raw.decode())
    except (ValueError, UnicodeDecodeError):
        _log.debug("placeholder ref parse failed", exc_info=True)
        return None
    if not isinstance(data, dict):
        return None
    return {"title": str(data.get("t") or "本地库")[:60],
            "category": str(data.get("c") or "")[:24],
            "year": str(data.get("y") or "")[:8]}


def _color(category: str, title: str) -> tuple[int, int, int]:
    cat = str(category or "").strip()
    for word, color in _CATEGORY_COLORS.items():
        if word in cat:
            return color
    digest = hashlib.md5((cat or title or "本地库").encode()).digest()
    return _PALETTE[digest[0] % len(_PALETTE)]


def _shade(color: tuple[int, int, int], factor: float) -> tuple:
    return tuple(max(0, min(255, int(c * factor))) for c in color)


def _render_pillow(title: str, category: str, year: str,
                   landscape: bool) -> bytes | None:
    try:
        from PIL import Image, ImageDraw
    except (ImportError, OSError):
        return None
    try:
        import posterbadge
        w, h = (480, 270) if landscape else (300, 450)
        base = _color(category, title)
        im = Image.new("RGB", (w, h), base)
        draw = ImageDraw.Draw(im, "RGBA")
        for y in range(h):
            draw.line([(0, y), (w, y)],
                      fill=_shade(base, 1.15 - 0.55 * y / max(h - 1, 1)))
        # 播放三角（半透明圆底）
        cx, cy = w // 2, int(h * 0.36)
        r = int(min(w, h) * 0.16)
        draw.ellipse((cx - r, cy - r, cx + r, cy + r),
                     fill=(255, 255, 255, 56))
        draw.polygon([(cx - r // 3, cy - r // 2),
                      (cx - r // 3, cy + r // 2),
                      (cx + r // 2, cy)], fill=(255, 255, 255, 235))
        # 标题字：按字宽折行（CJK 字体优先），最多 4 行
        font = posterbadge._cjk_font(30 if not landscape else 26)
        max_w = w - 40
        lines, cur = [], ""
        for ch in title:
            trial = cur + ch
            if draw.textlength(trial, font=font) > max_w and cur:
                lines.append(cur)
                cur = ch
                if len(lines) >= 4:
                    break
            else:
                cur = trial
        if cur and len(lines) < 4:
            lines.append(cur)
        if len(lines) == 4 and len("".join(lines)) < len(title):
            lines[3] = lines[3][:-1] + "…"
        y = int(h * 0.56)
        for line in lines:
            tw = draw.textlength(line, font=font)
            draw.text(((w - tw) / 2, y), line, font=font,
                      fill=(255, 255, 255, 255))
            y += 40
        meta = " · ".join(x for x in (category, year) if x)
        if meta:
            small = posterbadge._cjk_font(18)
            tw = draw.textlength(meta, font=small)
            draw.text(((w - tw) / 2, h - 42), meta, font=small,
                      fill=(255, 255, 255, 205))
        out = io.BytesIO()
        im.save(out, format="JPEG", quality=86)
        return out.getvalue()
    except (OSError, ValueError, TypeError, AttributeError):
        _log.debug("placeholder pillow render failed", exc_info=True)
        return None


def _png_chunk(tag: bytes, data: bytes) -> bytes:
    return (struct.pack(">I", len(data)) + tag + data
            + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF))


def _render_png(title: str, category: str, landscape: bool) -> bytes:
    """纯标准库 PNG：分类色渐变 + 播放三角（无 Pillow 兜底）。"""
    w, h = (480, 270) if landscape else (300, 450)
    base = _color(category, title)
    cx, cy = w // 2, int(h * 0.42)
    r = int(min(w, h) * 0.18)
    rows = []
    for y in range(h):
        top = _shade(base, 1.15 - 0.55 * y / max(h - 1, 1))
        row = bytearray(b"\x00")
        for x in range(w):
            px = top
            dx, dy = x - cx, y - cy
            if dx * dx + dy * dy <= r * r:
                px = tuple(min(255, int(c + (255 - c) * 0.25))
                           for c in top)
                # 播放三角
                if -r // 3 <= dx <= r // 2 and \
                        abs(dy) <= (r // 2) * (1 - (dx + r // 3)
                                               / max(r * 5 // 6, 1)):
                    px = (255, 255, 255)
            row += bytes(px)
        rows.append(bytes(row))
    ihdr = struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0)
    return (b"\x89PNG\r\n\x1a\n" + _png_chunk(b"IHDR", ihdr)
            + _png_chunk(b"IDAT", zlib.compress(b"".join(rows), 6))
            + _png_chunk(b"IEND", b""))


def render_placeholder(title: str, category: str = "", year: str = "",
                       landscape: bool = False) -> tuple[bytes, str]:
    """生成占位海报字节 + content-type（有界缓存，确定性同图）。"""
    title = str(title or "本地库")[:60]
    category = str(category or "")[:24]
    year = str(year or "")[:8]
    key = (title, category, year, bool(landscape))
    with _LOCK:
        hit = _CACHE.get(key)
        if hit is not None:
            return hit
    data = _render_pillow(title, category, year, landscape)
    if data:
        result = (data, "image/jpeg")
    else:
        result = (_render_png(title, category, landscape), "image/png")
    with _LOCK:
        if len(_CACHE) >= _CACHE_MAX:
            for old in list(_CACHE)[:_CACHE_MAX // 4]:
                _CACHE.pop(old, None)
        _CACHE[key] = result
    return result
