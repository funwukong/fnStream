"""修 bug「.db海报形态没认出来整墙蓝」多形态真实链路回归。

池田另一份 .db（12.21 影视）海报仍蓝：列名/值形态可能与样本
不同。逐形态构造测试库验：新列名、中文列名、转义斜杠、URL
编码、裸域名、大写协议、相对+base 列、BLOB 字节、存量旧映射
自动刷新、诊断明细、协议互翻候选、avif 嗅探。
"""
from __future__ import annotations

import asyncio
import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import dblib
import inject
import poster_proxy
import poster_serve

JPEG = b"\xff\xd8\xff\xe0" + b"\x22" * 300


class _FakeConfig:
    def __init__(self):
        self.sources = []

    def all_sources(self):
        return [dict(s) for s in self.sources]

    def set_sources(self, rows):
        self.sources = [dict(r) for r in rows]


def _db_bytes(path: Path, columns, rows) -> bytes:
    Path(path).unlink(missing_ok=True)
    con = sqlite3.connect(path)
    con.execute(f"CREATE TABLE videos ({', '.join(columns)})")
    for row in rows:
        con.execute(
            f"INSERT INTO videos VALUES ({', '.join('?' * len(columns))})",
            row)
    con.commit()
    con.close()
    return path.read_bytes()


class PosterFormsTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.tmp = Path(temp.name)
        env = patch.dict(os.environ, {"FNM_STATE_DIR": str(self.tmp),
                                      "FNM_ALLOW_PRIVATE_SOURCES": "1"})
        env.start()
        self.addCleanup(env.stop)
        self.config = _FakeConfig()

    def _install(self, name, columns, rows):
        data = _db_bytes(self.tmp / f"{name}.db", columns, rows)
        src_file = self.tmp / f"up-{name}.db"
        src_file.write_bytes(data)
        result = dblib.install(src_file, name=name, adult=False,
                               config=self.config)
        src = next(s for s in self.config.sources
                   if s["id"] == result["id"])
        return result, src

    def test_column_and_value_forms(self):
        cols = ["vod_id", "title", "cover_image", "play_url"]
        rows = [
            (1, "转义", r"https:\/\/img.example.com\/a.jpg",
             "https://cdn.example/1.m3u8"),
            (2, "编码", "https%3A%2F%2Fimg.example.com%2Fb.jpg",
             "https://cdn.example/2.m3u8"),
            (3, "裸域名", "www.img.example.com/c.jpg",
             "https://cdn.example/3.m3u8"),
            (4, "大写", "HTTPS://img.example.com/d.jpg",
             "https://cdn.example/4.m3u8"),
            (5, "中文路径", "https://img.example.com/海报 图.jpg",
             "https://cdn.example/5.m3u8"),
        ]
        result, src = self._install("形态库", cols, rows)
        self.assertEqual(result["poster_field"], "cover_image")
        self.assertEqual(result["poster_usable"], 5)
        titles, total = dblib.window(src, 0, 10)
        self.assertEqual(total, 5)
        posters = [t.poster for t in titles]
        self.assertTrue(all(p.startswith("https://") for p in posters),
                        posters)
        self.assertIn("www.img.example.com", posters[2])
        self.assertNotIn(" ", posters[4])
        # 协议互翻候选在候选列尾
        self.assertTrue(any(c.startswith("http://")
                            for c in titles[0].poster_candidates))

    def test_chinese_column_and_relative_base(self):
        cols = ["vod_id", "title", "海报", "base_url", "play_url"]
        rows = [(1, "相对", "/upload/vod/x.jpg",
                 "https://site.example.com", "https://cdn.example/1.m3u8")]
        result, src = self._install("中文列库", cols, rows)
        self.assertEqual(result["poster_field"], "海报")
        self.assertEqual(result["poster_usable"], 1)
        titles, _ = dblib.window(src, 0, 10)
        self.assertEqual(titles[0].poster,
                         "https://site.example.com/upload/vod/x.jpg")

    def test_blob_poster_real_serve(self):
        cols = ["vod_id", "title", "vod_pic BLOB", "play_url"]
        rows = [(1, "离线图", JPEG, "https://cdn.example/1.m3u8")]
        result, src = self._install("blob库", cols, rows)
        self.assertEqual(result["poster_usable"], 1)
        titles, _ = dblib.window(src, 0, 10)
        self.assertTrue(titles[0].poster.startswith(
            dblib.BLOB_POSTER_PREFIX))
        token = inject._poster(titles[0].poster)
        self.assertTrue(token.startswith("/online/"))
        resp = asyncio.run(poster_serve._serve_online_poster(
            token.split("/online/", 1)[1], _Req()))
        self.assertEqual(resp.body, JPEG)
        self.assertEqual(resp.media_type, "image/jpeg")

    def test_stale_meta_reinspect_and_diag(self):
        cols = ["vod_id", "title", "cover_image", "play_url"]
        rows = [(1, "存量", "https://img.example.com/a.jpg",
                 "https://cdn.example/1.m3u8"),
                (2, "相对无基", "/upload/y.jpg",
                 "https://cdn.example/2.m3u8")]
        _result, src = self._install("存量库", cols, rows)
        # 模拟旧版导入行：映射无海报列、无 meta 版本
        src["db_fields"] = {"title": "title", "play_url": "play_url"}
        src.pop("db_meta_version", None)
        src["db_poster_checked"] = True
        src["db_poster_field"] = ""
        src["db_poster_usable"] = 0
        self.config.sources = [src]
        dblib.invalidate(src["id"])
        titles, _ = dblib.window(src, 0, 10)
        self.assertEqual(titles[0].poster,
                         "https://img.example.com/a.jpg")
        diag = dblib.poster_diag_libs(self.config)
        self.assertEqual(len(diag), 1)
        self.assertEqual(diag[0]["poster_field"], "cover_image")
        self.assertEqual(diag[0]["poster_usable"], 1)
        self.assertEqual(diag[0]["forms"].get("http"), 1)
        self.assertEqual(diag[0]["forms"].get("relative"), 1)
        self.assertTrue(any(h[0] == "img.example.com"
                            for h in diag[0]["hosts"]))

    def test_sniff_avif_bmp(self):
        self.assertEqual(
            poster_proxy._sniff_image(b"\x00\x00\x00\x18ftypavif"),
            "image/avif")
        self.assertEqual(poster_proxy._sniff_image(b"BMxxxx"),
                         "image/bmp")


class _Req:
    query_params = {}

    class app:  # noqa: N801 - 测试桩
        class state:  # noqa: N801
            poster = None
            ext = None


if __name__ == "__main__":
    unittest.main()
