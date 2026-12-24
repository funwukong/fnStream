"""turbo 借鉴 3/4/5：目录反查真实集、失效记录删除、播放载荷兼容。"""
from __future__ import annotations
import sys, tempfile
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))
import app as appmod
import history as histmod
import store as storemod
from store import episode_guid, ep_media_guid, season_guid

LINE = "lzi::lzm3u8"
def brief():
    eps=[{"title":f"第{i+1}集","url":f"https://x.test/{i}.m3u8","direct":True} for i in range(8)]
    return {"guid":"og-tv","title":"测试剧","year":"2026","type_name":"电视剧",
            "poster":"","overview":"","score":"","actor":"","director":"",
            "area":"","remarks":"","lines":{LINE:eps}}

def setup_env(tmp):
    st=storemod.Store(); st._state=Path(tmp)/"titles.json"
    hist=histmod.History()
    patches=[patch.object(appmod,"store",st),patch.object(appmod,"history",hist),
             patch.object(storemod,"store",st),
             patch.object(histmod,"_STATE",Path(tmp)/"history.json")]
    for p in patches: p.start()
    st.remember_merged([brief()])
    return st,hist,patches

def test_directory_record_reverse_to_real_episode():
    with tempfile.TemporaryDirectory() as tmp:
        st,hist,ps=setup_env(tmp)
        try:
            eg3=episode_guid("og-tv","",3)
            hist.record({"item_guid":eg3,"ts":100,"duration":3600},
                        snapshot=histmod.build_snapshot(brief(),eg3,st.get_episode(eg3)))
            folder=appmod._line_folder_guid("og-tv")
            assert appmod._record_item_guid({"item_guid":folder,"ts":200})==eg3
            assert appmod._record_item_guid(
                {"item_guid":season_guid("og-tv"),"episode_number":6})==episode_guid("og-tv","",5)
        finally:
            [p.stop() for p in ps]; st.close()

def test_delete_stale_record_by_snapshot_guid():
    with tempfile.TemporaryDirectory() as tmp:
        st,hist,ps=setup_env(tmp)
        try:
            eg=episode_guid("og-tv","",2)
            hist.record({"item_guid":eg,"ts":100,"duration":3600},
                        snapshot=histmod.build_snapshot(brief(),eg,st.get_episode(eg)))
            assert hist.delete(["og-tv"])>=1
            assert hist.latest_episode_record("og-tv") is None
        finally:
            [p.stop() for p in ps]; st.close()

def test_play_payload_four_shapes():
    with tempfile.TemporaryDirectory() as tmp:
        st,hist,ps=setup_env(tmp)
        try:
            eg=episode_guid("og-tv","",4)
            assert appmod._play_payload_guid({"item_guid":eg})==eg
            assert appmod._play_payload_guid({"guid":"og-tv"})=="og-tv"
            assert appmod._play_payload_guid({"media_guid":ep_media_guid(eg)})==eg
            assert appmod._play_payload_guid({"item_guid":season_guid("og-tv")})=="og-tv"
            assert appmod._play_payload_guid(
                {"item_guid":appmod._line_folder_guid("og-tv")})=="og-tv"
            assert appmod._play_payload_guid({"item_guid":"local-unknown"})=="local-unknown"
        finally:
            [p.stop() for p in ps]; st.close()
