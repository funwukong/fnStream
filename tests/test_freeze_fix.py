import time
import app as _app  # 先导入 app 解循环
import store as store_mod
from store import Store

def _store_with_eps(n=2000):
    st=Store.__new__(Store)
    st._titles_data={}; st._ep_index_data={}; st._media_index_data={}
    st._orig={}; st._detail_cache={}; st._titles_version=0
    import threading; st._lock=threading.RLock()
    for i in range(n):
        eg=f"ep{i}"
        st._ep_index_data[eg]={"ep_guid":eg,"online_guid":f"t{i}","index":0,"default_line":"L","_per":{"L":{"url":"http://x/1.m3u8"}},"ep_title":"","title":"t","season":1,"season_guid":"s"}
    return st

def test_unknown_media_guid_scans_once_per_cooldown():
    st=_store_with_eps()
    t0=time.monotonic(); assert st.resolve_media_guid("unknown1") is None; first=time.monotonic()-t0
    t0=time.monotonic()
    for i in range(96):
        assert st.resolve_media_guid(f"unknown{i}") is None
    rest=time.monotonic()-t0
    assert rest < first  # 冷却内不再逐个全扫
    assert rest < 0.05

def test_known_title_guid_normalize_no_resolve(monkeypatch):
    import item_routes
    calls=[]
    monkeypatch.setattr(item_routes.store,"get_title_by_guid",lambda g:{"guid":g})
    monkeypatch.setattr(item_routes.store,"resolve_media_guid",lambda g: calls.append(g))
    assert item_routes._normalize_history_guid("abc")=="abc"
    assert calls==[]
