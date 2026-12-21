"""titles SQLite 迁移：JSON 导入、.bak 保留、db 往返、增量落盘、损坏不崩。"""
import json

import store as storemod
import titles_db


def _brief(guid, title="T"):
    return {"guid": guid, "title": title,
            "lines": {"A": [{"url": "http://x/%s.mp4" % guid,
                             "direct": True, "title": "第1集",
                             "headers": {}}]},
            "locator": {"kind": "cms"}}


def _store(tmp_path, monkeypatch):
    monkeypatch.setattr(storemod, "_STATE", tmp_path / "titles.json")
    monkeypatch.setattr(storemod, "_cache_cfg",
                        lambda: (4000, 4 * 1024 * 1024, 60.0))
    return storemod.Store()


def test_json_migrates_to_db_and_keeps_bak(tmp_path, monkeypatch):
    (tmp_path / "titles.json").write_text(json.dumps(
        {"titles": {"g1": _brief("g1")}, "orig": {"g1": "cms:g1"}},
        ensure_ascii=False), encoding="utf-8")
    s = _store(tmp_path, monkeypatch)
    try:
        assert "g1" in s._titles and s._orig["g1"] == "cms:g1"
        assert (tmp_path / "titles.db").exists()
        assert not (tmp_path / "titles.json").exists()
        assert (tmp_path / "titles.json.bak").exists()
    finally:
        s.close()
    # db 往返：重启读 db，数据一致
    s2 = _store(tmp_path, monkeypatch)
    try:
        assert s2._titles["g1"]["title"] == "T"
        assert s2.resolve_media_guid(storemod.media_guid("g1")) is not None
    finally:
        s2.close()


def test_incremental_flush_only_changed_rows(tmp_path, monkeypatch):
    s = _store(tmp_path, monkeypatch)
    try:
        s.remember_merged([_brief("g%d" % i) for i in range(50)])
        assert s.flush() is True
        assert len(titles_db.load_all(tmp_path / "titles.db")) == 50
        # 改一条：增量落盘后新值在 db，其余不变
        s.remember_merged([_brief("g7", title="T2")])
        assert s.flush() is True
        rows = {k: json.loads(b) for k, b, _ in
                titles_db.load_all(tmp_path / "titles.db")}
        assert rows["g7"]["title"] == "T2" and rows["g8"]["title"] == "T"
        assert len(rows) == 50
    finally:
        s.close()


def test_corrupt_json_empty_store_no_crash(tmp_path, monkeypatch):
    (tmp_path / "titles.json").write_text("{not json", encoding="utf-8")
    s = _store(tmp_path, monkeypatch)
    try:
        assert s._titles == {}
        # 损坏 json 不改名、不生成 db（无成功导入）
        assert (tmp_path / "titles.json").exists()
    finally:
        s.close()


def test_corrupt_db_empty_store_no_crash(tmp_path, monkeypatch):
    (tmp_path / "titles.db").write_bytes(b"not sqlite at all")
    s = _store(tmp_path, monkeypatch)
    try:
        assert s._titles == {}
    finally:
        s.close()


def test_corrupt_db_recovers_from_bak(tmp_path, monkeypatch):
    # db 损坏：隔离为 .corrupt，从迁移留下的 .bak 恢复并重建 db
    (tmp_path / "titles.json.bak").write_text(json.dumps(
        {"titles": {"g1": _brief("g1")}, "orig": {"g1": "cms:g1"}},
        ensure_ascii=False), encoding="utf-8")
    (tmp_path / "titles.db").write_bytes(b"not sqlite at all")
    s = _store(tmp_path, monkeypatch)
    try:
        assert s._titles["g1"]["title"] == "T"
        assert (tmp_path / "titles.db.corrupt").exists()
        assert len(titles_db.load_all(tmp_path / "titles.db")) == 1
    finally:
        s.close()


def test_corrupt_db_without_backup_self_heals(tmp_path, monkeypatch):
    # 无备份：空库启动后落盘重建新 db（旧 JSON 时代的自愈语义），
    # 而不是每次 flush 都撞在坏文件上永久丢持久化
    (tmp_path / "titles.db").write_bytes(b"not sqlite at all")
    s = _store(tmp_path, monkeypatch)
    try:
        assert s._titles == {}
        s.remember_merged([_brief("g1")])
        assert s.flush() is True
    finally:
        s.close()
    s2 = _store(tmp_path, monkeypatch)
    try:
        assert s2._titles["g1"]["title"] == "T"
    finally:
        s2.close()


def test_empty_db_does_not_block_json_migration(tmp_path, monkeypatch):
    # 迁移中断留下的空 db 不能把 titles.json 永久挡在门外
    titles_db.write_incremental(tmp_path / "titles.db", [], {})
    (tmp_path / "titles.json").write_text(json.dumps(
        {"titles": {"g1": _brief("g1")}, "orig": {}},
        ensure_ascii=False), encoding="utf-8")
    s = _store(tmp_path, monkeypatch)
    try:
        assert s._titles["g1"]["title"] == "T"
        assert (tmp_path / "titles.json.bak").exists()
    finally:
        s.close()
