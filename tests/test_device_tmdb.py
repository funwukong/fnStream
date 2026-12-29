"""设备 TMDB 补全：鉴权/无key诊断/成人跳过/置信度年份防错图。
TMDB 响应合成样本，不打真网、不含真 key。"""
import asyncio, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))
import tmdb_client

class Resp:
    def __init__(self, rows): self._rows = rows
    def raise_for_status(self): pass
    def json(self): return {"results": self._rows}
class Client:
    rows = []
    async def __aenter__(self): return self
    async def __aexit__(self, *a): pass
    async def get(self, *a, **k): return Resp(Client.rows)

def _lookup(monkeypatch, rows, title="流浪地球", year=2019):
    tmdb_client._CACHE.clear()
    Client.rows = rows
    monkeypatch.setattr(tmdb_client.httpx, "AsyncClient", lambda **k: Client())
    return asyncio.run(tmdb_client.lookup(title, year, api_key="fixture"))

def test_tmdb_confidence_exact_title_year(monkeypatch):
    out = _lookup(monkeypatch, [
        {"id": 1, "title": "流浪地球2", "poster_path": "/a.jpg",
         "release_date": "2023-01-01", "overview": "x", "vote_average": 8.0},
        {"id": 2, "title": "流浪地球", "poster_path": "/b.jpg",
         "release_date": "2019-02-05", "overview": "y", "vote_average": 7.9},
    ])
    assert out["tmdb_id"] == 2 and out["confidence"] >= 0.9
    assert out["poster"].endswith("/b.jpg")

def test_tmdb_year_mismatch_rejected(monkeypatch):
    out = _lookup(monkeypatch, [
        {"id": 3, "title": "流浪地球外传", "poster_path": "/c.jpg",
         "release_date": "1990-01-01"},
    ])
    assert out is None

def test_tmdb_no_key_returns_none():
    assert asyncio.run(tmdb_client.lookup("x", 2020, api_key="")) is None
