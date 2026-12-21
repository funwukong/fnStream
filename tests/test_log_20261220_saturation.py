"""2026-12-20 真机日志修复回归：循环饱和限流 + 脚本源 rows 别名。

_drpy_rows/_drpy_shape/_drpy_pagecount 是 drpy 独立库浏览引擎的
返回形状兼容层。
"""
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "proxy"))

import catalog_dense
import poster_proxy
import providers


def test_poster_concurrency_tightened():
    assert poster_proxy._POSTER_GLOBAL_LIMIT == 12
    assert poster_proxy._POSTER_HOST_LIMIT == 4


def test_page_load_gate_bounds_concurrency():
    async def run():
        active = peak = 0

        async def job():
            nonlocal active, peak
            async with catalog_dense._page_load_gate():
                active += 1
                peak = max(peak, active)
                await asyncio.sleep(0.01)
                active -= 1

        await asyncio.gather(*[job() for _ in range(40)])
        return peak

    assert asyncio.run(run()) <= catalog_dense._PAGE_LOAD_LIMIT


def test_drpy_rows_aliases_and_nested():
    row = {"vod_id": "1", "vod_name": "x"}
    assert providers._drpy_rows({"list": [row]}) == [row]
    assert providers._drpy_rows({"data": [row]}) == [row]
    assert providers._drpy_rows({"data": {"list": [row]}}) == [row]
    assert providers._drpy_rows({"result": {"items": [row]}}) == [row]
    assert providers._drpy_rows({"vod_list": [row]}) == [row]
    assert providers._drpy_rows([row]) == [row]
    assert providers._drpy_rows({"list": []}) == []
    assert providers._drpy_rows(None) == []


def test_drpy_shape_no_values_and_pagecount_aliases():
    shape = providers._drpy_shape({"list": [], "msg": "secret-value"})
    assert "list:list[0]" in shape
    assert "secret-value" not in shape
    assert providers._drpy_pagecount({"pageCount": "3"}) == 3
    assert providers._drpy_pagecount({"data": {"totalPage": 5}}) == 5
    assert providers._drpy_pagecount({}) is None


def test_merge_standalone_duplicates_indexed():
    def b(title, year, guid):
        return {"title": title, "year": year, "guid": guid,
                "type_name": "电影", "lines": {}}

    rows = [b("同 名", "2024", "1"), b("同名", "2024", "2"),
            b("同名", "1999", "3"), b("别片", "2024", "4")]
    out = catalog_dense.DenseWindowMixin._merge_standalone_duplicates(rows)
    assert [r["guid"] for r in out] == ["1", "3", "4"]
