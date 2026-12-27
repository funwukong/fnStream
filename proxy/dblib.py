#!/usr/bin/env python3
"""本地 .db 独立库（kind="dblib"）。

用户在管理台上传 SQLite .db（或内含单个 .db 的 .zip），文件落
``state/dblib/<source_id>.db``，在 ``config.sources`` 注册一行
``kind="dblib"`` + ``standalone=True`` 的源，每份 .db 各成一座独立库。
浏览/分类/搜索直接查本地 SQLite（只读连接），条目映射成
``providers.OnlineTitle``，guid 走既有约定
``md5("on_<provider>_<vodid>")``（provider=源 id），播放线路是
m3u8/mp4 直链 Episode，默认走既有 preset/代理/去广告链路；
管理台勾「直连播放」（源行 ``direct_play``，兼容旧名
``db_direct_play``，双字段同写）后播放地址直给客户端，绕过
代理/去广告/竞速；开关播放时动态判定即时生效，存量 brief
标记同步原地翻转，取消恢复代理，重传保留开关。

同名重传覆盖：源 id 由库名派生（``db-<md5(name)[:12]>``），同名
重传命中同一源 id、原子替换文件，vod_id 不变的条目 guid 稳定，
观看进度（按 guid 记）自然保留。改名只改显示名不改 id。

成人标记严格版口径：.db 本身无 adult 标记，导入默认不带 🔞、
进全局搜索；导入后在管理台已导入库列表勾「启用成人库显示」
才置 ``adult=True``（带 🔞 并与全局搜索隔离，见 aggregate_search
的 adult 源过滤），取消恢复。重传覆盖保留已有开关状态。

字段别名：标题/海报/播放地址等按别名表识别（见 ``_ALIASES``）；
识别不了（缺标题列或播放列、无可播条目、不是 SQLite）抛
``DbLibError`` 明示缺什么，绝不静默建成空库。
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import threading
import time
import zipfile
from pathlib import Path

import poster_placeholder
import statejson
import providers
from fnlog import get_logger

_log = get_logger("dblib")

KIND = "dblib"
MAX_BYTES = 200 * 1024 * 1024
_LOCK = threading.RLock()
_META_CACHE: dict[str, tuple[tuple, dict]] = {}
_INDEX_CACHE: dict[str, tuple[tuple, list]] = {}

# 逻辑字段 -> 候选列名（小写匹配，顺序即优先序）。
_ALIASES: dict[str, tuple[str, ...]] = {
    "vod_id": ("vod_id", "id", "vid", "video_id", "vodid"),
    "title": ("title", "vod_name", "name", "video_title", "vod_title"),
    "poster": ("vod_pic", "pic", "poster", "cover", "image", "img",
               "vod_poster", "poster_url", "thumb", "vod_pic_url",
               "pic_url", "cover_url", "thumbnail", "img_url",
               "poster_path", "vod_thumb", "image_url",
               # 修 bug「.db海报列名没认出来整墙蓝」：另一份 .db 海报列
               # 可能是这些名字（生成器/采集器口径不一），全认；
               # backdrop/fanart 排最后，只作无竖版海报时兜底。
               "cover_image", "poster_image", "vod_image", "image_path",
               "pic_path", "img_path", "cover_path", "thumb_url",
               "thumbnail_url", "vod_poster_url", "picurl", "imgurl",
               "vod_pic_thumb", "pic_thumb", "vod_pic_slide",
               "pic_slide", "haibao", "fengmian", "海报", "封面",
               "图片", "海报地址", "封面图", "海报图",
               "backdrop", "vod_backdrop", "fanart", "banner",
               "vod_banner"),
    # 相对海报路径的拼接基准（采集库常带站点域名列）
    "base_url": ("base_url", "site_url", "site_domain", "domain",
                 "vod_site", "pic_domain", "image_domain", "img_domain"),
    "play_url": ("play_url", "url", "video_url", "m3u8", "stream_url",
                 "link", "playurl", "media_url", "vod_url", "play_link",
                 "stream", "hls", "m3u8_url", "episode_url",
                 "source_url", "vod_play", "player_url"),
    "vod_play_url": ("vod_play_url", "play_urls", "urls"),
    "play_from": ("vod_play_from", "play_from", "source_name", "line_name"),
    "overview": ("vod_content", "content", "overview", "description",
                 "desc", "intro", "vod_blurb", "blurb", "summary"),
    "type_name": ("type_name", "category", "type", "genre", "class",
                  "vod_class", "cat", "cate_name"),
    "year": ("vod_year", "year", "release_year"),
    "remarks": ("vod_remarks", "remarks", "remark", "note"),
    "area": ("vod_area", "area", "region", "country"),
    "actor": ("vod_actor", "actor", "actors", "cast"),
    "director": ("vod_director", "director"),
    "score": ("vod_douban_score", "vod_score", "score", "rating"),
    "duration": ("vod_duration", "duration"),
    "season": ("vod_season", "season", "season_no"),
    "episode": ("vod_episode", "episode", "episode_no", "ep_no", "vod_ep"),
}
_REQUIRED = ("title",)  # 另需 play_url / vod_play_url 至少其一
# 字段映射版本：别名表扩充后存量库 config 行里的旧映射必须刷新，
# 否则新认的海报列对已导入库不生效、还得重传（修 bug 同上）。
DB_META_VERSION = 2
BLOB_POSTER_PREFIX = "fnstream-blobposter://"
_BLOB_POSTER_MAX = 3 * 1024 * 1024
_PREFERRED_TABLES = ("videos", "vod", "video", "movies", "movie", "list",
                     "items", "data")
_SQLITE_MAGIC = b"SQLite format 3\x00"


class DbLibError(ValueError):
    """导入/识别失败（信息直接回管理台给用户看）。"""


def is_dblib(src: dict | None) -> bool:
    return isinstance(src, dict) and str(src.get("kind") or "") == KIND


def is_direct_play(src: dict | None) -> bool:
    """该 .db 库是否勾了「直连」（默认关，存量源行无字段即关）。"""
    if not is_dblib(src):
        return False
    # 现行名优先；只有旧名（本地批存量配置）时认旧名。
    if "direct_play" in src:
        return bool(src.get("direct_play"))
    return bool(src.get("db_direct_play"))


def apply_direct_play(target: dict | None, sources, *,
                      brief: dict | None = None,
                      provider: str = "") -> bool:
    """播放时动态判定 .db 直连：命中则给 target 打 client_direct。

    target 只带 dblib 集标记、不带源 id，源身份依次认：聚合线路名
    前缀（<sid>::<线名>）、brief locator.source_id、标题 provider。
    线路名命中某 dblib 源时以它为准（同名多库合并也不串开关）。
    只认 http(s) 原始地址；未勾选/非 dblib 时不改 target。
    Episode.direct 是「直链地址」语义，与本开关无关。
    """
    if not isinstance(target, dict) or not target.get("dblib"):
        return False
    url = str(target.get("url") or "")
    if not url.startswith(("http://", "https://")):
        return False
    by_id = {str(s.get("id") or ""): s for s in sources or []
             if is_dblib(s)}
    if not by_id:
        return False
    line = str(target.get("line") or "")
    prefix = line.split("::", 1)[0] if "::" in line else ""
    src = by_id.get(prefix)
    if src is None:
        loc = (brief or {}).get("locator") or {}
        sid = str(loc.get("source_id") or "") \
            if loc.get("kind") == KIND else ""
        src = by_id.get(sid) or by_id.get(str(provider or ""))
    if src is None or not is_direct_play(src):
        return False
    target["client_direct"] = True
    return True


def state_dir() -> Path:
    env = os.environ.get("FNM_STATE_DIR")
    base = Path(env) if env else \
        Path(__file__).resolve().parent.parent / "state"
    return base / "dblib"


def db_path(source_id: str) -> Path:
    safe = re.sub(r"[^A-Za-z0-9_.-]", "_", str(source_id or ""))
    return state_dir() / f"{safe}.db"


def source_id_for_name(name: str) -> str:
    digest = hashlib.md5(str(name or "").strip().encode("utf-8")).hexdigest()
    return "db-" + digest[:12]


_DATE_PREFIX_RES = (
    re.compile(r"^\d{4}[-_.]\d{1,2}[-_.]\d{1,2}[-_. ]*"),
    re.compile(r"^\d{1,2}[.]\d{1,2}[.]\d{1,2}[-_. ]*"),
    re.compile(r"^\d{4}[-_.]\d{1,2}[-_. ]*"),
    re.compile(r"^\d{8}[-_ ]+"),
    re.compile(r"^\d{6}[-_ ]+"),
    re.compile(r"^\d{4}[-_ ]+"),
)


def default_name(filename: str) -> str:
    """文件名 -> 默认库名：去扩展名、去日期前缀（12.21.2某某 -> 某某）。"""
    base = Path(str(filename or "")).name
    for ext in (".db", ".sqlite3", ".sqlite", ".zip"):
        if base.lower().endswith(ext):
            base = base[: -len(ext)]
            break
    name = base.strip(" -_.")
    changed = True
    while changed and name:
        changed = False
        for rx in _DATE_PREFIX_RES:
            stripped = rx.sub("", name, count=1).strip(" -_.")
            if stripped and stripped != name:
                name = stripped
                changed = True
                break
    return name or "本地库"


def _qident(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


_MAX_ROWS = 500_000
_QUERY_DEADLINE_S = 30.0


def _connect(path: Path) -> sqlite3.Connection:
    # 路径含 ?/# 时裸拼 URI 会解析错位；quote 后再拼。
    from urllib.parse import quote
    con = sqlite3.connect(
        f"file:{quote(str(path))}?mode=ro", uri=True, timeout=5.0)
    con.row_factory = sqlite3.Row
    # 查询 deadline：异常 view/递归 CTE 不能无限占用线程。
    deadline = time.monotonic() + _QUERY_DEADLINE_S
    con.set_progress_handler(
        lambda: 1 if time.monotonic() > deadline else 0, 10000)
    return con


def _map_columns(columns: list[str]) -> dict[str, str]:
    lower = {c.lower(): c for c in columns}
    out: dict[str, str] = {}
    for field, aliases in _ALIASES.items():
        for alias in aliases:
            if alias in lower:
                out[field] = lower[alias]
                break
    return out


_URL_RE = re.compile(r"(?:https?:)?//[^\s\"'<>\\]+", re.I)


def _clean_url(url: str) -> str:
    url = str(url or "").strip().strip("\"'")
    # CMS 拼接值里 URL 后常跟 #集名 / $$$线路 分隔；但 URL 自身的
    # fragment/query 里的 #、$ 不能一刀切，调用方按上下文处理。
    if url.startswith("//"):
        url = "https:" + url
    return url.rstrip(".,;)")


def _extract_urls(value: str) -> list[str]:
    """从任意播放/海报字段值里抽 http(s) 地址（兼容 JSON/逗号/换行）。"""
    out: list[str] = []
    for m in _URL_RE.finditer(str(value or "")):
        url = _clean_url(m.group(0))
        # 地址后紧跟的 CMS 分隔符不属于地址本身。
        url = url.split("$$$", 1)[0]
        if url and url not in out:
            out.append(url)
    return out


def _blob_poster_ref(value) -> str:
    """海报列是图片 BLOB 字节 -> 落盘 state 并返回 blob 引用。

    离线 .db 常把封面图直接存 BLOB；此前 str(bytes) 变成 repr
    垃圾、判定无海报。按内容哈希落盘（同图一份），引用只带哈希，
    serve 侧按哈希读文件，路径不由外部输入拼。"""
    if not isinstance(value, (bytes, bytearray, memoryview)):
        return ""
    data = bytes(value)
    if not data or len(data) > _BLOB_POSTER_MAX:
        return ""
    head = data[:16]
    ext = ""
    if head[:3] == b"\xff\xd8\xff":
        ext = "jpg"
    elif head[:8] == b"\x89PNG\r\n\x1a\n":
        ext = "png"
    elif head[:6] in (b"GIF87a", b"GIF89a"):
        ext = "gif"
    elif head[:4] == b"RIFF" and head[8:12] == b"WEBP":
        ext = "webp"
    elif head[4:12] in (b"ftypavif", b"ftypavis"):
        ext = "avif"
    if not ext:
        return ""
    digest = hashlib.md5(data).hexdigest()
    try:
        folder = state_dir() / "poster_blob"
        folder.mkdir(parents=True, exist_ok=True)
        dest = folder / f"{digest}.{ext}"
        if not dest.is_file():
            tmp = folder / f".{digest}.tmp"
            tmp.write_bytes(data)
            os.replace(tmp, dest)
    except OSError:
        _log.debug("dblib blob poster write failed", exc_info=True)
        return ""
    return f"{BLOB_POSTER_PREFIX}{digest}.{ext}"


def blob_poster_path(ref: str) -> Path | None:
    """blob 海报引用 -> 落盘路径（只认哈希名，防路径穿越）。"""
    name = str(ref or "")[len(BLOB_POSTER_PREFIX):]
    if not re.fullmatch(r"[0-9a-f]{32}\.(jpg|png|gif|webp|avif)", name):
        return None
    path = state_dir() / "poster_blob" / name
    return path if path.is_file() else None


_BARE_DOMAIN_RE = re.compile(
    r"(?<![\w@/.-])((?:[A-Za-z0-9-]+\.)+[A-Za-z]{2,}"
    r"(?::\d+)?/[^\s\"'<>\\]+"
    r"|(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?/[^\s\"'<>\\]+"
    r"|localhost(?::\d+)?/[^\s\"'<>\\]+)")


def _quote_url(url: str) -> str:
    """URL 里空格/中文等未编码字符 -> 百分号编码（图床路径常见）。"""
    import urllib.parse as _up
    parts = _up.urlsplit(url)
    return _up.urlunsplit((
        parts.scheme.lower(), parts.netloc,
        _up.quote(parts.path, safe="/%:@!$&'()*+,;=~-._"),
        _up.quote(parts.query, safe="=&%:@!$\'()*+,;/?~-._"),
        parts.fragment))


def _normalize_poster(value, base: str = "") -> str:
    urls = _poster_urls(value, base)
    return urls[0] if urls else ""


def _poster_urls(value, base: str = "") -> list[str]:
    """海报字段值 -> 可用海报地址列表。

    修 bug「.db海报形态没认出来整墙蓝」：除 http/协议相对/JSON 外，
    再认 BLOB 字节、转义斜杠 https:\\/\\/、整体 URL 编码、
    裸域名 www.x.com/a.jpg、大写协议、单标签内网 host、
    相对路径+base_url 列拼接。file/本地路径仍剔除走占位。"""
    blob = _blob_poster_ref(value)
    if blob:
        return [blob]
    raw = str(value or "").strip().strip("\ufeff").strip().strip("\"'")
    if raw.lower().startswith(("file:", "blob:")) or \
            re.match(r"^[A-Za-z]:[\\/]", raw):
        return []
    text = raw.replace("\\/", "/")
    if "%3a%2f%2f" in text.lower():
        import urllib.parse as _up
        text = _up.unquote(text)
    out: list[str] = []
    for url in _extract_urls(text):
        host = url.split("://", 1)[-1].split("/", 1)[0].split(":")[0]
        if host and url not in out:
            out.append(_quote_url(url))
    if not out:
        for m in _BARE_DOMAIN_RE.finditer(text):
            cand = m.group(1).split("$$$", 1)[0].rstrip(".,;)")
            host = cand.split("/", 1)[0].split(":")[0].lower()
            scheme = "http" if host == "localhost" or \
                re.fullmatch(r"(\d{1,3}\.){3}\d{1,3}", host) else "https"
            url = _quote_url(f"{scheme}://{cand}")
            if url not in out:
                out.append(url)
    if not out and base:
        rel = text.strip()
        base_urls = _extract_urls(str(base).replace("\\/", "/"))
        if rel.startswith(("/", "./", "../")) or \
                re.match(r"^[\w.-]+/", rel):
            import urllib.parse as _up
            for b in base_urls:
                joined = _up.urljoin(b.rstrip("/") + "/", rel.lstrip("/"))
                if joined.startswith("http") and joined not in out:
                    out.append(_quote_url(joined))
    if not out and raw.startswith(("/online/", "data:image/")):
        out.append(raw)
    return out


def _poster_usable(value, base: str = "") -> bool:
    """海报值是否可用（形态见 _poster_urls；相对无 base 不可用）。"""
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bool(_blob_poster_ref(value))
    return bool(_normalize_poster(str(value or ""), base))


def _poster_form(value) -> str:
    """海报值形态分类（诊断用）：blob/http/relative/empty/other。"""
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "blob" if value else "empty"
    raw = str(value or "").strip()
    if not raw:
        return "empty"
    if _extract_urls(raw.replace("\\/", "/")) or \
            _BARE_DOMAIN_RE.search(raw):
        return "http"
    if raw.startswith(("/", "./", "../")) or \
            re.match(r"^[\w.-]+/", raw):
        return "relative"
    return "other"


def _poster_cols(columns) -> list[str]:
    """表里全部海报别名列，按别名优先序排（竖版优先于 backdrop）。"""
    lower = {str(c).lower(): c for c in (columns or [])}
    return [lower[a] for a in _ALIASES["poster"] if a in lower]


def _playable_predicate(fields: dict[str, str]) -> str:
    parts = []
    for field in ("play_url", "vod_play_url"):
        col = fields.get(field)
        if col:
            q = _qident(col)
            parts.append(
                f"({q} LIKE '%http://%' OR {q} LIKE '%https://%'"
                f" OR {q} LIKE '%//%.%' OR {q} LIKE '%//localhost%')")
    title = _qident(fields["title"])
    return f"({title} IS NOT NULL AND TRIM(CAST({title} AS TEXT)) <> ''" \
        f" AND ({' OR '.join(parts)}))"


def inspect_db(path: Path) -> dict:
    """识别表与字段并统计。失败抛 DbLibError 明示缺什么。"""
    path = Path(path)
    try:
        with open(path, "rb") as fh:
            magic = fh.read(len(_SQLITE_MAGIC))
    except OSError as exc:
        raise DbLibError(f"读取上传文件失败：{exc}") from exc
    if magic != _SQLITE_MAGIC:
        raise DbLibError("不是 SQLite .db 文件（文件头不匹配），"
                         "请上传 .db/.sqlite 或内含单个 .db 的 .zip")
    try:
        con = _connect(path)
    except sqlite3.Error as exc:
        raise DbLibError(f"打开 SQLite 失败：{exc}") from exc
    try:
        tables = [str(r[0]) for r in con.execute(
            "SELECT name FROM sqlite_master WHERE type IN ('table','view')"
            " AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        if not tables:
            raise DbLibError("库里没有任何数据表，无法导入")
        best = None
        for table in tables:
            cols = [str(r[1]) for r in con.execute(
                f"PRAGMA table_info({_qident(table)})")]
            if not cols:
                cols = [str(r[1]) for r in con.execute(
                    f"PRAGMA table_xinfo({_qident(table)})")]
            fields = _map_columns(cols)
            # 必需列齐全压倒 preferred 表名：preferred 表缺标题/播放
            # 列时不能压过另一张字段完整的表（导入误报识别不了）。
            complete = "title" in fields and (
                "play_url" in fields or "vod_play_url" in fields)
            score = (100 if complete else 0) \
                + (2 if "title" in fields else 0) \
                + (2 if ("play_url" in fields or "vod_play_url" in fields)
                   else 0) \
                + len(fields) \
                + (10 if table.lower() in _PREFERRED_TABLES else 0)
            if best is None or score > best[0]:
                best = (score, table, cols, fields)
        _score, table, cols, fields = best
        missing = [f for f in _REQUIRED if f not in fields]
        if "play_url" not in fields and "vod_play_url" not in fields:
            missing.append("play_url/vod_play_url（播放地址）")
        if missing:
            raise DbLibError(
                f"表「{table}」识别不了：缺 {'、'.join(missing)} 列；"
                f"现有列：{', '.join(cols)}；"
                "标题列认 title/vod_name/name，播放列认 "
                "play_url/url/vod_play_url")
        pred = _playable_predicate(fields)
        total_rows = int(con.execute(
            f"SELECT COUNT(*) FROM {_qident(table)}").fetchone()[0])
        if total_rows > _MAX_ROWS:
            raise DbLibError(
                f"表「{table}」共 {total_rows} 行，超过单库 "
                f"{_MAX_ROWS} 行上限，未导入；请拆分后再传")
        # WITHOUT ROWID 表/视图没有 rowid：查询与无 id 详情要换口径，
        # 不能静默建空库。先探测，meta 带 has_rowid 供 _query 使用。
        try:
            con.execute(
                f"SELECT rowid FROM {_qident(table)} LIMIT 0")
            has_rowid = True
        except sqlite3.Error:
            has_rowid = False
        if not has_rowid and "vod_id" not in fields:
            raise DbLibError(
                f"表「{table}」是 WITHOUT ROWID/视图且没有 id 列，"
                "无法稳定定位详情，未导入；请给表加 vod_id/id 列")
        # 计数按「卡」算：同剧多行（第X集/SxxExx）与同 vod_id 多行
        # 合并成一张剧集卡，库卡计数/分类计数与海报墙一致。
        meta0 = {"table": table, "fields": fields, "columns": cols,
                 "has_rowid": has_rowid}
        entries = _build_entries(_scan_rows(con, meta0))
        count = len(entries)
        if count <= 0:
            raise DbLibError(
                f"表「{table}」共 {total_rows} 条，但没有可播条目"
                "（标题为空或播放地址不是 http(s) 链接），未导入")
        cat_counts: dict[str, int] = {}
        for e in entries:
            cat_counts[e["category"]] = cat_counts.get(e["category"], 0) + 1
        categories = [[c, n] for c, n in sorted(
            cat_counts.items(), key=lambda kv: (-kv[1], kv[0]))]
        posters: list[str] = []
        poster_cols = _poster_cols(cols)
        if poster_cols:
            sel = ", ".join(_qident(c) for c in poster_cols)
            order = " ORDER BY rowid" if has_rowid else ""
            rows = con.execute(
                f"SELECT {sel} FROM {_qident(table)} WHERE {pred}"
                f"{order} LIMIT 24").fetchall()
            seen = set()
            for r in rows:
                for v in r:
                    url = _normalize_poster(v)
                    if url and url not in seen:
                        seen.add(url)
                        posters.append(url)
                if len(posters) >= 8:
                    break
        poster_field = fields.get("poster") or ""
        poster_usable = sum(
            1 for e in entries
            if any(m.get("poster_ok") for m in e["members"]))
        poster_missing = poster_usable <= 0
        if not poster_field:
            poster_notice = ("无海报列：已用本地占位图显示，"
                             "TMDB 有 Key 时自动补真海报")
        elif poster_missing:
            poster_notice = (
                f"海报列「{poster_field}」无可用海报"
                "（全空/相对路径/非 http）：已用本地占位图显示，"
                "TMDB 有 Key 时自动补真海报")
        elif poster_usable < count:
            poster_notice = (
                f"海报可用 {poster_usable}/{count}，"
                "缺失条目本地占位/TMDB 补全")
        else:
            poster_notice = ""
        return {
            "table": table, "fields": fields, "columns": cols,
            "count": count, "total_rows": total_rows,
            "skipped": max(0, total_rows - sum(len(e["members"]) for e in entries)),
            "categories": categories, "posters": posters,
            "has_rowid": has_rowid,
            "poster_field": poster_field,
            "poster_usable": poster_usable,
            "poster_missing": poster_missing,
            "poster_notice": poster_notice,
        }
    except sqlite3.Error as exc:
        raise DbLibError(f"读取 SQLite 失败：{exc}") from exc
    finally:
        con.close()


def extract_upload(data_path: Path, filename: str) -> tuple[Path, str]:
    """上传落盘文件 -> (待导入 .db 路径, 内层文件名)。

    .zip 只认内含单个 .db/.sqlite（多于一个报错明示）；解压后大小
    同样受 200MB 上限（防 zip 炸弹）。非 zip 原样返回。
    """
    if not str(filename or "").lower().endswith(".zip"):
        return data_path, filename
    try:
        with zipfile.ZipFile(data_path) as zf:
            members = [i for i in zf.infolist()
                       if not i.is_dir()
                       and i.filename.lower().endswith(
                           (".db", ".sqlite", ".sqlite3"))]
            if not members:
                raise DbLibError("zip 里没有 .db 文件")
            if len(members) > 1:
                raise DbLibError(
                    f"zip 里有 {len(members)} 个 .db，请一次只传一个"
                    "（每个 .db 各成一座独立库）")
            info = members[0]
            if info.file_size > MAX_BYTES:
                raise DbLibError("zip 内的 .db 超过 200MB 上限")
            out = data_path.with_suffix(".extracted.db")
            written = 0
            with zf.open(info) as src, open(out, "wb") as dst:
                while True:
                    chunk = src.read(1024 * 1024)
                    if not chunk:
                        break
                    written += len(chunk)
                    if written > MAX_BYTES:
                        dst.close()
                        out.unlink(missing_ok=True)
                        raise DbLibError("zip 内的 .db 超过 200MB 上限")
                    dst.write(chunk)
            return out, Path(info.filename).name
    except DbLibError:
        raise
    except (zipfile.BadZipFile, RuntimeError, OSError,
            NotImplementedError) as exc:
        # 加密 zip（RuntimeError: password required）/损坏成员等
        # 明示导入错误，不冒泡成 500。
        raise DbLibError(f"zip 无法解压（损坏或加密）：{exc}") from exc


def _meta(src: dict) -> dict | None:
    """源的表/字段映射：优先 config 行里导入时存的，缺失则现识别并缓存。"""
    sid = str(src.get("id") or "")
    table = str(src.get("db_table") or "")
    fields = src.get("db_fields")
    if table and isinstance(fields, dict) and fields.get("title") \
            and (fields.get("play_url") or fields.get("vod_play_url")) \
            and int(src.get("db_meta_version") or 0) >= DB_META_VERSION \
            and (src.get("db_poster_checked")
                 or ("poster" in fields and src.get("db_posters"))):
        # db_poster_checked：导入时已统计海报可用性，无海报库的
        # 空 db_posters 是真结论不是残缺映射，不必每次现识别。
        return {"table": table, "fields": dict(fields),
                "columns": src.get("db_columns") or list(fields.values()),
                "count": int(src.get("db_count") or 0),
                "categories": src.get("db_categories") or [],
                "posters": src.get("db_posters") or [],
                "has_rowid": bool(src.get("db_has_rowid", True)),
                "poster_field": src.get("db_poster_field") or "",
                "poster_usable": int(src.get("db_poster_usable") or 0),
                "poster_missing": bool(src.get("db_poster_missing")),
                "poster_notice": src.get("db_poster_notice") or ""}
    # 存量 config 行字段映射不全（无海报/播放列或无海报缓存）时
    # 现识别文件补齐，不能拿残缺映射出无图无播放的库。
    path = db_path(sid)
    try:
        stat = path.stat()
    except OSError:
        _log.debug("dblib file missing: %s", sid)
        return None
    key = (str(path), stat.st_mtime_ns, stat.st_size)
    with _LOCK:
        hit = _META_CACHE.get(sid)
        if hit and hit[0] == key:
            return hit[1]
    try:
        meta = inspect_db(path)
    except DbLibError:
        _log.debug("dblib inspect failed: %s", sid, exc_info=True)
        return None
    with _LOCK:
        _META_CACHE[sid] = (key, meta)
    return meta


def invalidate(source_id: str) -> None:
    with _LOCK:
        _META_CACHE.pop(str(source_id or ""), None)
        _INDEX_CACHE.pop(str(source_id or ""), None)


def trim_memory(level: int = 1) -> dict:
    """memguard 回调（批C 优化6）：全库索引常驻此前未注册裁剪，
    大 .db 索引（entries+members）在小内存机上无压力释放路径。
    level1 丢最旧一半索引（单库时丢该库，ceil 口径）、level2
    索引+meta 全清；只摘缓存表不碰文件/config，下次访问经
    _entries/_meta 按文件 stat 键懒重建，功能不变。海报补图
    缓存是落盘写穿的小表，不在此裁（避免丢未落盘成功的补图）。"""
    with _LOCK:
        n = len(_INDEX_CACHE) if level >= 2 \
            else (len(_INDEX_CACHE) + 1) // 2
        dropped_entries = 0
        dropped_libs = 0
        for sid in list(_INDEX_CACHE)[:n]:
            hit = _INDEX_CACHE.pop(sid, None)
            if hit is not None:
                dropped_libs += 1
                dropped_entries += len(hit[1] or [])
        dropped_meta = 0
        if level >= 2:
            dropped_meta = len(_META_CACHE)
            _META_CACHE.clear()
        return {"dblib_libs_dropped": dropped_libs,
                "dblib_entries_dropped": dropped_entries,
                "dblib_meta_dropped": dropped_meta}


# ------------------------------------------------ TMDB 补图缓存
# 无海报条目 TMDB 补到的真海报落 state/dblib_posters.json：
# 浏览每次 remember_merged 都用 .db 空海报重写 brief，只写 brief
# 下次进墙就被覆盖回空白，必须独立缓存并在建标题时套用。
_POSTER_CACHE: dict | None = None
_POSTER_CACHE_PATH: str = ""
_POSTER_CACHE_MAX = 5000


def _poster_cache_path() -> Path:
    return state_dir().parent / "dblib_posters.json"


def _poster_cache_key(source_id: str, vod_id: str, title: str,
                      year: str) -> str:
    raw = f"{source_id}|{vod_id}|{title}|{year}".encode()
    return hashlib.md5(raw).hexdigest()


def _load_poster_cache() -> dict:
    global _POSTER_CACHE, _POSTER_CACHE_PATH
    path = _poster_cache_path()
    if _POSTER_CACHE is not None and _POSTER_CACHE_PATH == str(path):
        return _POSTER_CACHE
    _POSTER_CACHE_PATH = str(path)
    data = statejson.read_json(path, {}, want_dict=True)
    _POSTER_CACHE = data if isinstance(data, dict) else {}
    return _POSTER_CACHE


def reset_poster_cache() -> None:
    """重置/清数据时清 TMDB 补图缓存（文件+内存），防同名重建套旧图。"""
    global _POSTER_CACHE, _POSTER_CACHE_PATH
    with _LOCK:
        _POSTER_CACHE = {}
        _POSTER_CACHE_PATH = str(_poster_cache_path())
        try:
            _poster_cache_path().unlink(missing_ok=True)
        except OSError:
            _log.debug("dblib poster cache reset failed", exc_info=True)


def cached_poster(source_id: str, vod_id: str, title: str,
                  year: str) -> str:
    with _LOCK:
        hit = _load_poster_cache().get(
            _poster_cache_key(source_id, vod_id, title, year))
    if isinstance(hit, dict):
        poster = str(hit.get("poster") or "")
        return poster if poster.startswith("http") else ""
    return ""


def remember_poster(source_id: str, vod_id: str, title: str,
                    year: str, poster: str) -> None:
    """TMDB 补到的海报落盘（原子写）；删库时按源清理。"""
    poster = str(poster or "").strip()
    if not poster.startswith("http"):
        return
    with _LOCK:
        cache = _load_poster_cache()
        cache[_poster_cache_key(source_id, vod_id, title, year)] = {
            "poster": poster, "source_id": str(source_id or ""),
            "ts": int(time.time())}
        if len(cache) > _POSTER_CACHE_MAX:
            for old in sorted(cache, key=lambda k: int(
                    (cache[k] or {}).get("ts") or 0)
                    if isinstance(cache[k], dict) else 0
                    )[:len(cache) - _POSTER_CACHE_MAX]:
                cache.pop(old, None)
        path = _poster_cache_path()
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(cache, ensure_ascii=False),
                           encoding="utf-8")
            os.replace(tmp, path)
        except OSError:
            _log.debug("dblib poster cache write failed", exc_info=True)


def _purge_poster_cache(source_id: str) -> None:
    with _LOCK:
        cache = _load_poster_cache()
        kept = {k: v for k, v in cache.items()
                if not (isinstance(v, dict)
                        and str(v.get("source_id") or "")
                        == str(source_id or ""))}
        if len(kept) == len(cache):
            return
        cache.clear()
        cache.update(kept)
        path = _poster_cache_path()
        try:
            tmp = path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(cache, ensure_ascii=False),
                           encoding="utf-8")
            os.replace(tmp, path)
        except OSError:
            _log.debug("dblib poster cache purge failed", exc_info=True)


# ---------------------------------------------------------------- 剧集整理
# .db 里剧集有三种形态，统一整理成「一张卡 + 可选集」：
#  1. 单行多集：vod_play_url = 第1集$url#第2集$url（$$$ 分多线路，
#     vod_play_from $$$ 线名与之对齐）；
#  2. 同剧多行：标题带第X集/第X话/SxxExx/EPx/[x] 等集标记，
#     按剧名+季归一分组（至少两行才合并，电影同名无集标记不
#     误合并，续集「第2部」不算集标记）；
#  3. 同 vod_id 多行：同一条目多行各带一集/一条线，合并选集
#     （旧实现只取第一行，后面的集全丢）。
# 集按集号排序，episode guid 按集序号派生（store 约定），进度按集记。

_CN_DIGITS = {"零": 0, "一": 1, "二": 2, "两": 2, "三": 3, "四": 4,
              "五": 5, "六": 6, "七": 7, "八": 8, "九": 9}


def _cn_to_int(text: str) -> int:
    text = str(text or "").strip()
    if text.isdigit():
        return int(text)
    section, number = 0, 0
    for ch in text:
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


_NUM = r"(\d{1,4}|[零一二两三四五六七八九十百]{1,5})"
_EP_PATTERNS = (
    (re.compile(r"(?i)\bS(\d{1,2})[\s._-]*E(\d{1,4})\b"), "se"),
    (re.compile(r"第\s*" + _NUM + r"\s*季\s*第\s*" + _NUM +
                r"\s*[集话期回]"), "season_ep"),
    (re.compile(r"(?<![全共])第\s*" + _NUM + r"\s*[集话期回]"), "ep"),
    (re.compile(r"(?i)\b(?:EP|Episode)[\s._-]*(\d{1,4})\b"), "ep"),
    (re.compile(r"[\[【(（]\s*(\d{1,4})\s*[\]】)）]\s*$"), "ep"),
    (re.compile(r"(?<![全共\d])(\d{1,4})\s*[集话]\s*$"), "ep"),
    (re.compile(r"[-_.\s](\d{1,3})\s*$"), "tail"),
)
_SEASON_RE = re.compile(r"第\s*" + _NUM + r"\s*季")
_QUALITY_RE = re.compile(
    r"(?i)\b(?:4k|8k|1080p|720p|2160p|hd|uhd|hdr|web-?dl|bluray|"
    r"x26[45]|h\.?26[45]|aac|mp4|mkv)\b")


def _clean_series_name(name: str) -> str:
    name = _QUALITY_RE.sub(" ", str(name or ""))
    name = re.sub(r"[\s\-_·:：|/\\]+$", "", name.strip())
    name = re.sub(r"^[\s\-_·:：|/\\]+", "", name)
    return re.sub(r"\s+", " ", name).strip()


def _norm_series_key(name: str) -> str:
    key = _clean_series_name(name).lower()
    return re.sub(r"[\s\-_·:：|/\\\[\]【】()（）《》<>\"'.,，。!！?？]+",
                  "", key)


def _split_episode_title(title: str, season_hint: str = "",
                         episode_hint: str = "") -> tuple | None:
    """标题 -> (剧名, 季, 集号)；无明确集标记返回 None（不误合并）。"""
    raw = str(title or "").strip()
    if not raw:
        return None
    hint_ep = _cn_to_int(episode_hint) if episode_hint else 0
    hint_season = _cn_to_int(season_hint) if season_hint else 0
    for rx, kind in _EP_PATTERNS:
        m = rx.search(raw)
        if not m:
            continue
        if kind == "se":
            season, ep = int(m.group(1)), int(m.group(2))
        elif kind == "season_ep":
            season = _cn_to_int(m.group(1))
            ep = _cn_to_int(m.group(2))
        else:
            season, ep = hint_season or 1, _cn_to_int(m.group(1))
            sm = _SEASON_RE.search(raw[:m.start()])
            if sm:
                season = _cn_to_int(sm.group(1)) or season
        if ep <= 0 or ep > 2000:
            continue
        if kind == "tail" and (1900 <= ep <= 2099 or ep in (720, 1080)):
            continue
        series = _clean_series_name(raw[:m.start()])
        if not series or len(_norm_series_key(series)) < 2:
            continue
        return series, max(1, season or 1), ep
    if hint_ep > 0:
        series = _clean_series_name(_SEASON_RE.sub("", raw))
        if series and len(_norm_series_key(series)) >= 2:
            return series, max(1, hint_season or 1), hint_ep
    return None


def _ep_number_of_label(label: str) -> int:
    text = str(label or "").strip()
    m = re.search(r"(?i)\bS\d{1,2}[\s._-]*E(\d{1,4})\b", text)
    if m:
        return int(m.group(1))
    m = re.search(r"第\s*" + _NUM + r"\s*[集话期回]", text)
    if m:
        return _cn_to_int(m.group(1))
    m = re.search(r"(?i)\b(?:EP|Episode)[\s._-]*(\d{1,4})\b", text)
    if m:
        return int(m.group(1))
    if re.fullmatch(r"\d{1,4}", text):
        return int(text)
    m = re.search(r"(\d{1,4})\s*$", text)
    return int(m.group(1)) if m else 0


def _parse_play_value(value: str, line_names,
                      out: dict[str, list]) -> None:
    """播放列值 -> 线路集（$$$ 多线路与 vod_play_from 线名对齐）。"""
    raw = str(value or "").strip()
    if not raw:
        return
    if isinstance(line_names, str):
        names = [n.strip() for n in line_names.split("$$$")]
    else:
        names = [str(n or "").strip() for n in (line_names or [])]
    groups = raw.split("$$$")
    for gi, group in enumerate(groups):
        if gi < len(names) and names[gi]:
            name = names[gi]
        elif len(groups) == 1 and names and names[0]:
            name = names[0]
        elif names and names[0]:
            name = f"{names[0]}{gi + 1}"
        else:
            name = f"线路{gi + 1}"
        eps = out.setdefault(name or "本地库", [])
        seen = {e.url for e in eps}
        # CMS 集分隔 #：只在「#集名$地址 / #地址」处切，签名 URL
        # 自身 fragment 里的 # 不切（后随文本无 $地址形态）。
        parts = re.split(
            r"#(?=[^#]*\$(?:https?:)?//)|#(?=(?:https?:)?//)", group)
        total_urls = sum(len(_URL_RE.findall(part)) for part in parts)
        for part in parts:
            for m in _URL_RE.finditer(part):
                url = _clean_url(m.group(0))
                if not url or url in seen:
                    continue
                prefix = part[:m.start()]
                ep_name = ""
                if "$" in prefix:
                    ep_name = prefix.split("$")[0]
                    ep_name = ep_name.strip(" \t\r\n#\"'[],{}")
                    if len(ep_name) > 40 or "http" in ep_name:
                        ep_name = ""
                seen.add(url)
                eps.append(providers.Episode(
                    title=ep_name or ("正片" if len(groups) == 1
                                      and total_urls == 1
                                      else f"第{len(eps) + 1}集"),
                    url=url,
                    direct=True,
                    headers={"User-Agent": "Mozilla/5.0"},
                    play_from=name or "本地库",
                    dblib=True,
                ))


def _finalize_lines(lines: dict[str, list]) -> dict[str, list]:
    """集序整理：按集号排序、纯数字集名补「第X集」、同线同址去重。"""
    out: dict[str, list] = {}
    for name, eps in lines.items():
        seen_url, uniq = set(), []
        for e in eps:
            if e.url in seen_url:
                continue
            seen_url.add(e.url)
            uniq.append(e)
        numbered = [_ep_number_of_label(e.title) for e in uniq]
        if len(uniq) > 1 and sum(1 for n in numbered if n) >= \
                max(2, len(uniq) - 1):
            order = sorted(range(len(uniq)),
                           key=lambda i: (numbered[i] or 10 ** 6, i))
            uniq = [uniq[i] for i in order]
            numbered = [numbered[i] for i in order]
        for i, e in enumerate(uniq):
            if re.fullmatch(r"\d{1,4}", e.title.strip()):
                e.title = f"第{int(e.title)}集"
            elif len(uniq) > 1 and e.title == "正片":
                e.title = f"第{numbered[i] or i + 1}集"
            e.play_from = name
        if uniq:
            out[name] = uniq
    return out


def _row_lines(data: dict, fields: dict) -> dict[str, list]:
    """一行播放列 -> 线路集。play_url 与 vod_play_url 同址只留一份，
    异址不混进同一选集列表（旧实现追加成假集数），另成线路。"""
    def val(field: str) -> str:
        col = fields.get(field)
        v = data.get(col) if col else None
        return "" if v is None else str(v).strip()

    from_names = [n.strip() for n in val("play_from").split("$$$")]
    base_name = from_names[0] if from_names and from_names[0] else "本地库"
    structured: dict[str, list] = {}
    _parse_play_value(val("vod_play_url"), from_names, structured)
    plain: dict[str, list] = {}
    _parse_play_value(val("play_url"), [base_name], plain)
    if not structured:
        return _finalize_lines(plain)
    if not plain:
        return _finalize_lines(structured)
    known = {e.url for eps in structured.values() for e in eps}
    extra = [e for eps in plain.values() for e in eps
             if e.url not in known]
    if not extra:
        return _finalize_lines(structured)
    struct_eps = sum(len(v) for v in structured.values())
    if struct_eps == 1 and len(extra) == 1:
        name = base_name if base_name not in structured else \
            f"{base_name}2"
        structured.setdefault(name, []).extend(extra)
    elif len(extra) == 1 and _ep_number_of_label(extra[0].title) == 0:
        structured.setdefault(f"{base_name}·直链", []).extend(extra)
    else:
        for name, eps in plain.items():
            fresh = [e for e in eps if e.url not in known]
            if fresh:
                key = name if name not in structured else f"{name}2"
                structured.setdefault(key, []).extend(fresh)
    return _finalize_lines(structured)


def _scan_rows(con, meta: dict) -> list[dict]:
    fields, table = meta["fields"], _qident(meta["table"])
    pred = _playable_predicate(fields)
    cols = {}
    for f in ("vod_id", "title", "type_name", "year", "season",
              "episode", "base_url"):
        if fields.get(f):
            cols[f] = _qident(fields[f])
    sel = ", ".join(f"{q} AS _{f}" for f, q in cols.items())
    # 海报可用性随扫描带出（全部海报别名列任一可用即算），供导入
    # 统计「无海报列/无可用海报」与占位判定，不另查一遍全表。
    poster_cols = _poster_cols(meta.get("columns") or [])
    if not poster_cols and fields.get("poster"):
        poster_cols = [fields["poster"]]
    if poster_cols:
        sel += ", " + ", ".join(
            f"{_qident(c)} AS _poster_{i}"
            for i, c in enumerate(poster_cols))
    has_rowid = bool(meta.get("has_rowid", True))
    if has_rowid:
        rows = con.execute(
            f"SELECT rowid AS _rowid, {sel} FROM {table} WHERE {pred}"
            f" ORDER BY rowid LIMIT {_MAX_ROWS + 1}").fetchall()
    else:
        rows = con.execute(
            f"SELECT {sel} FROM {table} WHERE {pred}"
            f" LIMIT {_MAX_ROWS + 1}").fetchall()
    if len(rows) > _MAX_ROWS:
        raise DbLibError(
            f"可播行超过单库 {_MAX_ROWS} 行上限，请拆分后再传")
    out = []
    for i, r in enumerate(rows):
        d = dict(r)
        out.append({
            "rowid": d.get("_rowid"),
            "order": int(d["_rowid"])
                     if d.get("_rowid") is not None else i,
            "vod_id": str(d.get("_vod_id") or "").strip()
                      or str(d.get("_rowid") or ""),
            "title": str(d.get("_title") or "").strip(),
            "category": str(d.get("_type_name") or "").strip()
                        or "未分类",
            "year": str(d.get("_year") or "").strip(),
            "season_hint": str(d.get("_season") or "").strip(),
            "episode_hint": str(d.get("_episode") or "").strip(),
            "poster_ok": any(
                _poster_usable(d.get(f"_poster_{i}"),
                               str(d.get("_base_url") or ""))
                for i in range(len(poster_cols))),
        })
    return [r for r in out if r["title"] and r["vod_id"]]


def _entry(vod_id: str, title: str, members: list[dict]) -> dict:
    cats: dict[str, int] = {}
    for m in members:
        cats[m["category"]] = cats.get(m["category"], 0) + 1
    category = max(cats.items(), key=lambda kv: kv[1])[0]
    return {
        "vod_id": vod_id, "title": title, "members": members,
        "category": category,
        "order": min(m["order"] for m in members),
        "search": " ".join([title] + [m["title"] for m in members]),
    }


def _build_entries(scanned: list[dict]) -> list[dict]:
    """扫描行 -> 卡片条目（同剧多行/同 id 多行合并一张卡）。"""
    by_id: dict[str, list[dict]] = {}
    for r in scanned:
        by_id.setdefault(r["vod_id"], []).append(r)
    grouped_ids = {vid for vid, rows in by_id.items() if len(rows) > 1}
    marker_groups: dict[tuple, list[tuple]] = {}
    for r in scanned:
        if r["vod_id"] in grouped_ids:
            continue
        split = _split_episode_title(r["title"], r["season_hint"],
                                     r["episode_hint"])
        r["_split"] = split
        if split:
            series, season, ep = split
            marker_groups.setdefault(
                (_norm_series_key(series), season), []).append((r, ep))
    final_groups: dict[tuple, list[tuple]] = {}
    for key, items in marker_groups.items():
        years: dict[str, list] = {}
        for r, ep in items:
            years.setdefault(r["year"], []).append((r, ep))
        dated = {y: v for y, v in years.items() if y and len(v) >= 2}
        if len(dated) > 1:
            for y, v in years.items():
                final_groups[key + (y,)] = v
        else:
            final_groups[key + ("",)] = items
    member_group: dict[int, tuple] = {}
    for key, items in final_groups.items():
        if len(items) >= 2:
            for r, _ep in items:
                member_group[id(r)] = key
    entries, done = [], set()
    for r in scanned:
        if id(r) in done:
            continue
        if r["vod_id"] in grouped_ids:
            members = by_id[r["vod_id"]]
            done.update(id(m) for m in members)
            split = _split_episode_title(r["title"], r["season_hint"],
                                         r["episode_hint"])
            title = split[0] if split else r["title"]
            if split and split[1] > 1:
                title = f"{title} 第{split[1]}季"
            entries.append(_entry(r["vod_id"], title, members))
        elif id(r) in member_group:
            key = member_group[id(r)]
            members = [m for m, _ep in final_groups[key]]
            done.update(id(m) for m in members)
            series, season, _ep = members[0]["_split"]
            title = series if season <= 1 else f"{series} 第{season}季"
            digest = hashlib.md5(
                f"series|{key[0]}|{key[1]}|{key[2]}".encode()
            ).hexdigest()[:16]
            entries.append(_entry(f"series-{digest}", title, members))
        else:
            done.add(id(r))
            entries.append(_entry(r["vod_id"], r["title"], [r]))
    entries.sort(key=lambda e: e["order"])
    return entries


def _entries(src: dict) -> list[dict]:
    meta = _meta(src)
    if meta is None:
        return []
    sid = str(src.get("id") or "")
    path = db_path(sid)
    try:
        stat = path.stat()
    except OSError:
        return []
    key = (str(path), stat.st_mtime_ns, stat.st_size)
    with _LOCK:
        hit = _INDEX_CACHE.get(sid)
        if hit and hit[0] == key:
            # LRU 触碰：trim 先丢久未打开的库索引。
            _INDEX_CACHE[sid] = _INDEX_CACHE.pop(sid)
            return hit[1]
    try:
        con = _connect(path)
        try:
            entries = _build_entries(_scan_rows(con, meta))
        finally:
            con.close()
    except (sqlite3.Error, DbLibError):
        _log.debug("dblib index failed: %s", sid, exc_info=True)
        return []
    with _LOCK:
        _INDEX_CACHE[sid] = (key, entries)
    return entries


def _fetch_member_rows(src: dict, meta: dict,
                       members: list[dict]) -> list[dict]:
    path = db_path(str(src.get("id") or ""))
    table = _qident(meta["table"])
    has_rowid = bool(meta.get("has_rowid", True))
    try:
        con = _connect(path)
        try:
            if has_rowid:
                ids = [m["rowid"] for m in members
                       if m.get("rowid") is not None]
                if not ids:
                    return []
                marks = ", ".join("?" * len(ids))
                rows = con.execute(
                    f"SELECT rowid AS _rowid, * FROM {table}"
                    f" WHERE rowid IN ({marks}) ORDER BY rowid",
                    ids).fetchall()
            else:
                qid = _qident(meta["fields"]["vod_id"])
                ids = list(dict.fromkeys(m["vod_id"] for m in members))
                marks = ", ".join("?" * len(ids))
                rows = con.execute(
                    f"SELECT * FROM {table} WHERE CAST({qid} AS TEXT)"
                    f" IN ({marks})", ids).fetchall()
        finally:
            con.close()
    except sqlite3.Error:
        _log.debug("dblib fetch rows failed: %s", src.get("id"),
                   exc_info=True)
        return []
    return [dict(r) for r in rows]


def _title_from_entry(src: dict, meta: dict,
                      entry: dict) -> providers.OnlineTitle | None:
    fields = meta["fields"]
    rows = _fetch_member_rows(src, meta, entry["members"])
    if not rows:
        return None
    def val(data: dict, field: str) -> str:
        col = fields.get(field)
        v = data.get(col) if col else None
        return "" if v is None else str(v).strip()

    merged: dict[str, dict] = {}
    for data in rows:
        split = _split_episode_title(
            val(data, "title"), val(data, "season"), val(data, "episode"))
        row_ep = split[2] if split else 0
        for name, eps in _row_lines(data, fields).items():
            slot = merged.setdefault(name, {})
            for e in eps:
                ep_no = _ep_number_of_label(e.title)
                if len(eps) == 1 and row_ep:
                    ep_no = row_ep
                    if e.title in ("正片", "") or \
                            _ep_number_of_label(e.title) == 0:
                        e.title = f"第{row_ep}集"
                key = ep_no or ("url", e.url)
                if key not in slot:
                    slot[key] = e
    lines: dict[str, list] = {}
    for name, slot in merged.items():
        lines[name] = sorted(
            slot.values(),
            key=lambda e: (_ep_number_of_label(e.title) or 10 ** 6,
                           e.title))
    lines = _finalize_lines(lines)
    if not lines:
        return None
    if is_direct_play(src):
        # 直连播放：每集打 client_direct，播放层直接下发原地址。
        for eps in lines.values():
            for e in eps:
                e.client_direct = True
    ep_count = max(len(v) for v in lines.values())

    def row_ep_no(data):
        split = _split_episode_title(
            val(data, "title"), val(data, "season"), val(data, "episode"))
        return split[2] if split else 10 ** 6

    rows_sorted = sorted(rows, key=row_ep_no)
    base = rows_sorted[0]
    poster_urls: list[str] = []
    for data in rows_sorted:
        pic_base = val(data, "base_url")
        lower = {str(c).lower(): c for c in data}
        for alias in _ALIASES["poster"]:
            col = lower.get(alias)
            if col is None:
                continue
            for url in _poster_urls(data.get(col), pic_base):
                if url not in poster_urls:
                    poster_urls.append(url)
    if poster_urls and poster_urls[0].startswith("http"):
        # 协议互翻候选：图床 https 握手坏（wrong version）或 http
        # 被拦时，serve 多候选依次试翻转协议，不必整墙蓝。
        main = poster_urls[0]
        flipped = ("http://" + main[len("https://"):]
                   if main.startswith("https://")
                   else "https://" + main[len("http://"):])
        if flipped not in poster_urls:
            poster_urls.append(flipped)
    overview = max((val(d, "overview") for d in rows),
                   key=len, default="")
    remarks = val(base, "remarks")
    if ep_count > 1:
        max_ep = max((_ep_number_of_label(e.title)
                      for eps in lines.values() for e in eps), default=0)
        remarks = f"全{ep_count}集" if max_ep <= ep_count else \
            f"更新至第{max_ep}集"
    sid = str(src.get("id") or "")
    if not poster_urls:
        # .db 无可用海报：套用 TMDB 已补缓存；仍无则 poster 留空，
        # 注入层生成本地占位图（brief 不存占位，真实状态不污染）。
        cached = cached_poster(sid, entry["vod_id"], entry["title"],
                               val(base, "year"))
        if cached:
            poster_urls = [cached]
    return providers.OnlineTitle(
        provider=sid,
        vod_id=entry["vod_id"],
        title=entry["title"],
        type_name=entry["category"],
        year=val(base, "year"),
        area=val(base, "area"),
        updated="",
        remarks=remarks,
        score=val(base, "score"),
        poster=poster_urls[0] if poster_urls else "",
        poster_candidates=poster_urls[1:4],
        overview=overview,
        actor=val(base, "actor"),
        director=val(base, "director"),
        duration=providers.parse_duration(val(base, "duration")),
        sources=lines,
        locator={"kind": KIND, "source_id": sid,
                 "source_name": str(src.get("name") or sid),
                 "adult": bool(src.get("adult")),
                 "direct_play": is_direct_play(src),
                 "episodes": ep_count,
                 "series": ep_count > 1 or len(entry["members"]) > 1},
    )


def _query(src: dict, *, category: str = "", keyword: str = "",
           vod_id: str = "", offset: int = 0, limit: int = 22) -> \
        tuple[list[providers.OnlineTitle], int]:
    meta = _meta(src)
    if meta is None:
        return [], 0
    entries = _entries(src)
    if vod_id:
        hit = [e for e in entries if e["vod_id"] == str(vod_id)]
        if not hit:
            hit = [e for e in entries
                   if any(m["vod_id"] == str(vod_id)
                          for m in e["members"])]
        entries = hit[:1]
    else:
        if category:
            entries = [e for e in entries if e["category"] == category]
        if keyword:
            kw = keyword.lower()
            entries = [e for e in entries
                       if kw in e["search"].lower()]
    total = len(entries)
    offset = max(0, int(offset))
    limit = max(1, min(int(limit), 500))
    titles = []
    for entry in entries[offset:offset + limit]:
        title = _title_from_entry(src, meta, entry)
        if title is not None:
            titles.append(title)
    return titles, total


def window(src: dict, offset: int, limit: int, *,
           category: str = "", keyword: str = "") -> \
        tuple[list[providers.OnlineTitle], int]:
    """独立库窗口（分类筛选/库内标题搜索 + 分页）。"""
    if not src.get("enabled", True):
        return [], 0
    return _query(src, category=category, keyword=keyword,
                  offset=offset, limit=limit)


def search(src: dict, keyword: str, limit: int = 50) -> \
        list[providers.OnlineTitle]:
    if not src.get("enabled", True):
        return []
    titles, _total = _query(src, keyword=str(keyword or "").strip(),
                            offset=0, limit=limit)
    return titles


def detail(src: dict, vod_id: str) -> providers.OnlineTitle | None:
    titles, _total = _query(src, vod_id=str(vod_id or ""), limit=1)
    return titles[0] if titles else None


def find_by_guid(guid: str, sources) -> providers.OnlineTitle | None:
    """冷 guid 反查本地库重建 brief（重启淘汰/历史直达时）。

    guid=md5("on_<sid>_<vod_id>") 不可逆，扫已启用 dblib 源的
    卡片条目（含剧集卡与成员行 id，旧历史链接落到整剧卡）。
    """
    guid = str(guid or "")
    if len(guid) != 32:
        return None
    for src in sources or []:
        if not is_dblib(src) or not src.get("enabled", True):
            continue
        sid = str(src.get("id") or "")
        for entry in _entries(src):
            ids = [entry["vod_id"]] + [m["vod_id"]
                                       for m in entry["members"]]
            if any(hashlib.md5(f"on_{sid}_{vid}".encode()).hexdigest()
                   == guid for vid in ids if vid):
                return detail(src, entry["vod_id"])
    return None


def find_by_derived_guid(guid: str, sources) -> providers.OnlineTitle | None:
    """冷派生 guid 反查本地库（media/video/season guid）。

    客户端缓存/继续观看可能拿 play/info 给的 media_guid 或季
    guid 直达 play/play、episode/list，store 淘汰后 hash 不可逆
    推标题、旧实现透传官方 404（没播放详情页/播放地址）。
    .db 条目本地可枚举：逐卡算标题 guid 及其派生 guid 比对，
    命中重建整卡 brief。集 guid 需集数不在此列（详情→季列表
    重建后集索引即恢复）。"""
    guid = str(guid or "")
    if len(guid) != 32:
        return None
    for src in sources or []:
        if not is_dblib(src) or not src.get("enabled", True):
            continue
        sid = str(src.get("id") or "")
        for entry in _entries(src):
            og = hashlib.md5(
                f"on_{sid}_{entry['vod_id']}".encode()).hexdigest()
            derived = (
                og,
                hashlib.md5(f"media:{og}".encode()).hexdigest(),
                hashlib.md5(f"video:{og}".encode()).hexdigest(),
                hashlib.md5(f"season1:{og}".encode()).hexdigest(),
            )
            if guid in derived:
                return detail(src, entry["vod_id"])
    return None


def count(src: dict) -> int:
    if not db_path(str(src.get("id") or "")).is_file():
        return 0
    return len(_entries(src))


def categories(src: dict) -> list[tuple[str, int]]:
    if not db_path(str(src.get("id") or "")).is_file():
        return []
    counts: dict[str, int] = {}
    for e in _entries(src):
        counts[e["category"]] = counts.get(e["category"], 0) + 1
    return sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))


def title_poster_ref(src: dict, title) -> str:
    """条目海报引用：真图（含 TMDB 缓存）优先，无则本地占位引用。"""
    if getattr(title, "poster", ""):
        return title.poster
    if src.get("adult"):
        return poster_placeholder.placeholder_ref("本地库", "本地库")
    return poster_placeholder.placeholder_ref(
        title.title, title.type_name, title.year)


def posters(src: dict, limit: int = 8) -> list[str]:
    if not db_path(str(src.get("id") or "")).is_file():
        return []
    meta = _meta(src)
    if meta is None:
        return []
    out = [_normalize_poster(str(p)) for p in (meta.get("posters") or [])]
    out = [p for p in out if p]
    if len(out) < limit:
        # 无真图（含 TMDB 缓存）条目用本地占位引用补齐库卡封面，
        # 调用方 inj._poster 签成 /online token；成人库不带标题。
        titles, _total = _query(src, limit=max(limit, 8))
        for t in titles:
            ref = title_poster_ref(src, t)
            if ref not in out:
                out.append(ref)
            if len(out) >= limit:
                break
    return out[:limit]


def install(tmp_db: Path, *, name: str, adult: bool, config) -> dict:
    """校验并落盘一份 .db，注册/覆盖 config.sources 行。返回摘要。

    同名覆盖：保留已有 enabled、adult 与 direct_play 开关；新库 enabled=True、
    adult=False（导入处不再勾选，adult 参数仅兼容旧调用并忽略，
    改开关走管理台已导入库列表「启用成人库显示」）。
    """
    meta = inspect_db(tmp_db)
    name = str(name or "").strip()[:60] or "本地库"
    sid = source_id_for_name(name)
    existing = next((s for s in config.all_sources()
                     if str(s.get("id") or "") == sid), None)
    if existing is not None and not is_dblib(existing):
        raise DbLibError(
            f"库名「{name}」派生的源 id 与已有非本地库源冲突，"
            "请换个库名再传")
    # 同名但已被改名占用的 id 冲突：id 由原名派生、显示名已改走时，
    # 新传同名仍覆盖该库（同名即同一库的口径不变）。
    dest = db_path(sid)
    dest.parent.mkdir(parents=True, exist_ok=True)
    staging = dest.with_suffix(".db.tmp")
    with _LOCK:
        with open(tmp_db, "rb") as src_fh, open(staging, "wb") as dst_fh:
            while True:
                chunk = src_fh.read(1024 * 1024)
                if not chunk:
                    break
                dst_fh.write(chunk)
            dst_fh.flush()
            os.fsync(dst_fh.fileno())
        os.replace(staging, dest)
        invalidate(sid)
        row = {
            "id": sid, "name": name, "api": f"db://{sid}",
            "kind": KIND, "builtin": False, "standalone": True,
            "loose_filter": True,
            "enabled": bool(existing.get("enabled", True))
            if existing else True,
            # 导入默认不勾；重传保留列表开关状态不重置。
            "adult": bool(existing.get("adult")) if existing else False,
            # 双字段同写、任一旧名存量都保留（见 is_direct_play）。
            "direct_play": is_direct_play(existing) if existing else False,
            "db_direct_play": is_direct_play(existing) if existing else False,
            "db_table": meta["table"], "db_fields": meta["fields"],
            "db_columns": meta["columns"],
            "db_has_rowid": bool(meta.get("has_rowid", True)),
            "db_count": meta["count"],
            "db_categories": meta["categories"],
            "db_posters": meta["posters"],
            "db_poster_checked": True,
            "db_meta_version": DB_META_VERSION,
            "db_poster_field": meta.get("poster_field") or "",
            "db_poster_usable": int(meta.get("poster_usable") or 0),
            "db_poster_missing": bool(meta.get("poster_missing")),
            "db_poster_notice": meta.get("poster_notice") or "",
            "db_size": dest.stat().st_size,
            "db_updated": int(time.time()),
        }
        sources = [dict(s) for s in config.all_sources()
                   if str(s.get("id") or "") != sid]
        # 覆盖时保持原位置；新库追加到末尾（新上传置底口径）。
        if existing:
            idx = next(i for i, s in enumerate(config.all_sources())
                       if str(s.get("id") or "") == sid)
            sources.insert(min(idx, len(sources)), row)
        else:
            sources.append(row)
        config.set_sources(sources)
    return {"id": sid, "name": name, "adult": row["adult"],
            "direct_play": row["direct_play"],
            "enabled": row["enabled"], "count": meta["count"],
            "total_rows": meta["total_rows"], "skipped": meta["skipped"],
            "categories": meta["categories"], "table": meta["table"],
            "fields": meta["fields"],
            "poster_field": meta["fields"].get("poster") or "",
            "play_field": meta["fields"].get("play_url")
            or meta["fields"].get("vod_play_url") or "",
            "poster_samples": len(meta["posters"]),
            "poster_usable": int(meta.get("poster_usable") or 0),
            "poster_missing": bool(meta.get("poster_missing")),
            "poster_notice": meta.get("poster_notice") or "",
            "overwritten": bool(existing),
            "size": row["db_size"]}


def remove_file(source_id: str) -> bool:
    invalidate(source_id)
    _purge_poster_cache(source_id)
    path = db_path(source_id)
    try:
        path.unlink(missing_ok=True)
        for suffix in ("-wal", "-shm"):
            Path(str(path) + suffix).unlink(missing_ok=True)
        return True
    except OSError:
        _log.debug("dblib remove file failed: %s", source_id, exc_info=True)
        return False


def list_libs(config) -> list[dict]:
    out = []
    for src in config.all_sources():
        if not is_dblib(src):
            continue
        path = db_path(str(src.get("id") or ""))
        out.append({
            "id": src.get("id"), "name": src.get("name"),
            "enabled": bool(src.get("enabled", True)),
            "adult": bool(src.get("adult")),
            "direct_play": is_direct_play(src),
            "count": count(src) if path.is_file() else 0,
            "categories": [list(c) for c in categories(src)]
            if path.is_file() else [],
            "size": int(src.get("db_size") or 0),
            "updated": int(src.get("db_updated") or 0),
            "file_ok": path.is_file(),
            "poster_missing": bool(
                (_meta(src) or {}).get("poster_missing")
                if path.is_file() else src.get("db_poster_missing")),
            "poster_notice": ((_meta(src) or {}).get("poster_notice")
                              if path.is_file() else None)
                             or src.get("db_poster_notice") or "",
        })
    return out


def poster_diag_libs(config) -> list[dict]:
    """海报诊断的 .db 库明细（管理台截图定责用）。

    每库：海报列名、可用/总数、样本海报 host 与形态计数。
    只记 host 不记完整 URL；无海报列/相对路径这类「根本没发
    请求」的失败此前诊断里一片空白、无从定责，现明示。"""
    out = []
    for src in config.all_sources():
        if not is_dblib(src):
            continue
        sid = str(src.get("id") or "")
        path = db_path(sid)
        meta = _meta(src) if path.is_file() else None
        hosts: dict[str, int] = {}
        forms: dict[str, int] = {}
        if meta is not None:
            try:
                con = _connect(path)
                try:
                    cols = _poster_cols(meta.get("columns") or [])
                    if cols:
                        sel = ", ".join(_qident(c) for c in cols)
                        rows = con.execute(
                            f"SELECT {sel} FROM {_qident(meta['table'])}"
                            " LIMIT 200").fetchall()
                        for r in rows:
                            form = "empty"
                            for v in r:
                                form = _poster_form(v)
                                if form != "empty":
                                    for url in _poster_urls(v):
                                        host = url.split("://", 1)[-1] \
                                            .split("/", 1)[0]
                                        if host:
                                            hosts[host] = \
                                                hosts.get(host, 0) + 1
                                    break
                            forms[form] = forms.get(form, 0) + 1
                finally:
                    con.close()
            except sqlite3.Error:
                _log.debug("dblib poster diag failed: %s", sid,
                           exc_info=True)
        out.append({
            "name": str(src.get("name") or sid),
            "enabled": bool(src.get("enabled", True)),
            "file_ok": path.is_file(),
            "poster_field": (meta or {}).get("poster_field") or "",
            "poster_usable": int((meta or {}).get("poster_usable") or 0),
            "count": int((meta or {}).get("count") or 0),
            "poster_notice": (meta or {}).get("poster_notice") or "",
            "hosts": sorted(hosts.items(), key=lambda kv: -kv[1])[:3],
            "forms": forms,
            "columns": list((meta or {}).get("columns") or [])[:20],
        })
    return out
