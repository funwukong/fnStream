# -*- coding: utf-8 -*-
"""FongMi 插件路线出口（自用）：飞牛作一条线路。

原版 FongMi（GPL-3.0，本项目不 fork、不混代码）扫码导入本模块
生成的 TVBox 配置：点播 = type3 蜘蛛站点「飞牛」（蜘蛛 jar 由
本服务下发，ext 带 NAS 地址+设备令牌），直播 = lives 一条
「飞牛直播」源（m3u + EPG xmltv），与用户原有站点/直播源并列
互切。合并配置把飞牛站点+直播并入用户现有配置，避免顶掉。

安全：配置/直播/EPG 出口须设备令牌（query dt 或设备令牌头，
中间件外本模块路由自行 authenticate）；令牌绑定飞牛账号，
成人/权限隔离走既有 device 身份链（蜘蛛调 device API）。
配置链接含令牌，只扫码不外发、不进日志原文。
"""
from __future__ import annotations

import copy
import hashlib
import urllib.parse
import xml.sax.saxutils as _xml

SITE_KEY = "fnstream_feiniu"
LIVE_NAME = "飞牛直播"


def _q(token: str) -> str:
    return "dt=" + urllib.parse.quote(token or "", safe="")


def build_config(base: str, token: str, spider_md5: str = "") -> dict:
    base = (base or "").rstrip("/")
    spider = f"{base}/v/api/ext/fongmi/spider.jar"
    if spider_md5:
        spider += f";md5;{spider_md5}"
    return {
        "spider": spider,
        "wallpaper": "",
        "sites": [{
            "key": SITE_KEY,
            "name": "飞牛 fnStream",
            "type": 3,
            "api": "csp_FnStream",
            "searchable": 1,
            "quickSearch": 1,
            "filterable": 0,
            "changeable": 0,
            "ext": {"base": base, "token": token or ""},
        }],
        "lives": [{
            "name": LIVE_NAME,
            "type": 0,
            "url": f"{base}/v/api/ext/fongmi/live.m3u?{_q(token)}",
            "epg": f"{base}/v/api/ext/fongmi/epg.xml?{_q(token)}",
            "logo": "",
        }],
        "parses": [],
        "flags": [],
        "rules": [],
        "ads": [],
    }


def merge_config(existing: dict, ours: dict) -> dict:
    """把飞牛站点/直播并入用户现有配置：同 key 站点、同名直播
    替换为新版，其余原样保留；spider 冲突时保留用户原 spider
    并把飞牛 jar 记入 sites 的 jar 字段（FongMi 支持站点级 jar）。"""
    if not isinstance(existing, dict):
        existing = {}
    out = copy.deepcopy(existing)
    our_site = (ours.get("sites") or [{}])[0]
    our_live = (ours.get("lives") or [{}])[0]
    sites = [s for s in (out.get("sites") or [])
             if isinstance(s, dict) and s.get("key") != SITE_KEY]
    site = copy.deepcopy(our_site)
    user_spider = str(out.get("spider") or "")
    our_spider = str(ours.get("spider") or "")
    if user_spider and our_spider and user_spider != our_spider:
        site["jar"] = our_spider
    elif our_spider:
        out["spider"] = our_spider
    sites.insert(0, site)
    out["sites"] = sites
    lives = [l for l in (out.get("lives") or [])
             if isinstance(l, dict) and l.get("name") != LIVE_NAME]
    lives.insert(0, copy.deepcopy(our_live))
    out["lives"] = lives
    return out


def _esc_attr(value: str) -> str:
    return str(value or "").replace('"', "'").replace("\n", " ").strip()


def live_m3u(channels: list[dict], epg_url: str = "") -> str:
    """tv_channels() 形态 → m3u：每频道每活线一条，group=实际分组
    （央视最上已由 tv_channels 排序），tvg-id=频道 id 对 EPG。"""
    head = "#EXTM3U"
    if epg_url:
        head += f' x-tvg-url="{_esc_attr(epg_url)}"'
    lines = [head]
    for ch in channels or []:
        name = _esc_attr(ch.get("name"))
        if not name:
            continue
        group = _esc_attr(ch.get("group") or ch.get("category"))
        logo = _esc_attr(ch.get("logo"))
        cid = _esc_attr(ch.get("id") or name)
        for ln in ch.get("lines") or []:
            url = str(ln.get("url") or "").strip()
            if not url.startswith(("http://", "https://")):
                continue
            attrs = f'tvg-id="{cid}" tvg-name="{name}"'
            if logo:
                attrs += f' tvg-logo="{logo}"'
            if group:
                attrs += f' group-title="{group}"'
            lines.append(f"#EXTINF:-1 {attrs},{name}")
            ua = str(ln.get("ua") or "").strip()
            ref = str(ln.get("referer") or "").strip()
            if ua:
                lines.append(f'#EXTVLCOPT:http-user-agent={ua}')
            if ref:
                lines.append(f'#EXTVLCOPT:http-referrer={ref}')
            lines.append(url)
    return "\n".join(lines) + "\n"


def live_txt(channels: list[dict]) -> str:
    """txt 形态：分组,#genre# / 台名,地址（多线同名多行）。"""
    out: list[str] = []
    cur_group = None
    for ch in channels or []:
        name = str(ch.get("name") or "").strip()
        if not name:
            continue
        group = str(ch.get("group") or ch.get("category") or "").strip()
        urls = [str(l.get("url") or "").strip()
                for l in ch.get("lines") or []
                if str(l.get("url") or "").startswith(
                    ("http://", "https://"))]
        if not urls:
            continue
        if group != cur_group:
            out.append(f"{group or '飞牛直播'},#genre#")
            cur_group = group
        out.extend(f"{name},{u}" for u in urls)
    return "\n".join(out) + ("\n" if out else "")


def epg_xmltv(channels: list[dict], epg: dict) -> str:
    """EPG dict {channel_id: [[start_ms, minutes, title], ...]} →
    XMLTV。只出当前频道表里有的台，时间 UTC +0000。"""
    import datetime
    ids = {}
    for ch in channels or []:
        cid = str(ch.get("id") or "").strip()
        name = str(ch.get("name") or "").strip()
        if cid and name:
            ids[cid] = name
    parts = ['<?xml version="1.0" encoding="UTF-8"?>',
             '<tv generator-info-name="fnStream">']
    for cid, name in ids.items():
        parts.append(
            f'<channel id="{_xml.escape(cid, {chr(34): "&quot;"})}">'
            f"<display-name>{_xml.escape(name)}</display-name></channel>")
    for cid in ids:
        for row in (epg or {}).get(cid) or []:
            if not isinstance(row, (list, tuple)) or len(row) < 3:
                continue
            try:
                start_ms, minutes = int(row[0]), int(row[1])
            except (TypeError, ValueError):
                continue
            title = str(row[2] or "").strip()
            if not title or minutes <= 0:
                continue
            fmt = "%Y%m%d%H%M%S +0000"
            start = datetime.datetime.fromtimestamp(
                start_ms / 1000, datetime.timezone.utc).strftime(fmt)
            stop = datetime.datetime.fromtimestamp(
                (start_ms + minutes * 60000) / 1000,
                datetime.timezone.utc).strftime(fmt)
            parts.append(
                f'<programme start="{start}" stop="{stop}" '
                f'channel="{_xml.escape(cid, {chr(34): "&quot;"})}">'
                f"<title>{_xml.escape(title)}</title></programme>")
    parts.append("</tv>")
    return "\n".join(parts) + "\n"


def spider_md5(data: bytes) -> str:
    return hashlib.md5(data or b"").hexdigest()
