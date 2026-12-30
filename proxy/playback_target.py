"""Compatibility view over legacy playback target dictionaries.

The playback pipeline still exchanges dicts for wire compatibility. This module
centralizes mode detection so callers stop duplicating boolean-field precedence.
"""
from __future__ import annotations


def mode(target: dict | None) -> str:
    """Return the next resolver mode without mutating the target."""
    if not isinstance(target, dict):
        return "none"
    if str(target.get("url") or "").startswith("poolpy://"):
        return "poolpy"
    if target.get("drpy"):
        return "drpy"
    if target.get("pyspider"):
        # 存量已移除脚本源的集：不可播，不拿 token 当直链打。
        return "none"
    if target.get("idj"):
        return "idj"
    if target.get("client_direct"):
        # 客户端直连优先于 dblib/zhibo 的代理判定：.db 库勾「直连」
        # 后原始地址直给客户端，不经 preset/HLS 代理/去广告/竞速。
        return "client_direct"
    if target.get("dblib"):
        # 本地 .db：勾直连播放时客户端直连原地址；默认 m3u8 走 HLS
        # 代理（preset/去广告），其余直链代理。
        if target.get("client_direct"):
            return "client_direct"
        return "hls" if target.get("m3u8") else "direct"
    if target.get("zhibo"):
        # 直播直出流：m3u8 走 HLS 代理，其余走直链代理。
        return "hls" if target.get("m3u8") else "direct"
    if target.get("xsrc"):
        return "xsrc"
    if target.get("redirect"):
        return "redirect"
    if target.get("resolve"):
        return "resolve"
    if target.get("m3u8"):
        return "hls"
    if target.get("direct") or target.get("url"):
        return "direct"
    return "none"


def needs_special_resolution(target: dict | None) -> bool:
    """Whether a target must enter a resolver before ordinary media probing."""
    if not isinstance(target, dict):
        return False
    return bool(str(target.get("url") or "").startswith("poolpy://")
                or target.get("xsrc") or target.get("drpy") or target.get("idj")
                or target.get("catvod") or target.get("spider_src"))


def is_slow_line(target: dict | None) -> bool:
    """Whether the target should use the slow-line placeholder budget."""
    if not isinstance(target, dict):
        return False
    if target.get("client_direct"):
        return False  # 直连不解析、不占位、不走慢线预算
    if needs_special_resolution(target):
        return True
    line = str(target.get("line") or "")
    if line.startswith(("spider-", "drpy-")):
        return True
    # 红果线：首次点播要等 resolver 解密+HEVC 转 H264，清单常要
    # 数秒才出；走慢源占位预算，播放器周期重拉转正，不弹失败。
    url = str(target.get("url") or "")
    return "hongguo_web" in url or "18821" in url
