"""P2 状态 JSON 收敛：统一原子写层 + 已迁移写路径 + 盘点守门。

只测本次引入的行为；落盘一律打到 tmp_path，绝不碰仓库真实 state/。
"""
import json
import os
import stat
import threading

import pytest

import statejson


def _mode(p):
    return stat.S_IMODE(os.stat(p).st_mode)


# ---------------------------------------------------------------- 原子写层

def test_atomic_write_json_private_mode_and_content(tmp_path):
    p = tmp_path / "sub" / "follow.json"
    statejson.atomic_write_json(p, {"items": {"a": 1}}, indent=1)
    assert json.loads(p.read_text(encoding="utf-8")) == {"items": {"a": 1}}
    if os.name == "posix":
        assert _mode(p) == 0o600
    # 无 tmp 残留
    assert [x.name for x in p.parent.iterdir()] == ["follow.json"]


def test_atomic_write_shared_mode(tmp_path):
    p = tmp_path / "plugins.json"
    statejson.atomic_write_json(p, {"a": 1}, mode=statejson.MODE_SHARED)
    if os.name == "posix":
        assert _mode(p) == 0o644


def test_atomic_write_tightens_preexisting_loose_file(tmp_path):
    # 旧文件 0644（含凭据的 catvod.local.json 等）：重写后必须 0600，
    # 且是 replace 前定权，不存在先宽后紧的窗口（tmp 即 0600）。
    p = tmp_path / "catvod.local.json"
    p.write_text("{}", encoding="utf-8")
    os.chmod(p, 0o644)
    statejson.atomic_write_json(p, {"xiaoya": {"password": "x"}}, indent=1)
    if os.name == "posix":
        assert _mode(p) == 0o600


def test_atomic_write_failure_cleans_tmp_and_keeps_old(tmp_path, monkeypatch):
    p = tmp_path / "marks.json"
    statejson.atomic_write_json(p, {"v": 1})
    real_replace = os.replace

    def boom(src, dst):
        raise OSError("disk full sentinel")

    monkeypatch.setattr(statejson.os, "replace", boom)
    with pytest.raises(OSError):
        statejson.atomic_write_json(p, {"v": 2})
    monkeypatch.setattr(statejson.os, "replace", real_replace)
    assert json.loads(p.read_text(encoding="utf-8")) == {"v": 1}
    assert [x.name for x in tmp_path.iterdir()] == ["marks.json"]


def test_atomic_write_concurrent_same_target_no_mixed_content(tmp_path):
    # 旧固定 .tmp 名并发写会互相踩出半截文件；唯一 tmp 下每次落盘
    # 必须是某个写入者的完整内容。
    p = tmp_path / "hot.json"
    payloads = [{"n": i, "pad": "x" * 5000} for i in range(8)]

    def write(i):
        for _ in range(20):
            statejson.atomic_write_json(p, payloads[i])

    threads = [threading.Thread(target=write, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert json.loads(p.read_text(encoding="utf-8")) in payloads
    assert [x.name for x in tmp_path.iterdir()] == ["hot.json"]


def test_backup_rotation_only_rotates_parseable(tmp_path):
    p = tmp_path / "history.json"
    statejson.atomic_write_json(p, {"v": 1}, backup=True)
    statejson.atomic_write_json(p, {"v": 2}, backup=True)
    assert json.loads((tmp_path / "history.json.bak1").read_text()) == {"v": 1}
    statejson.atomic_write_json(p, {"v": 3}, backup=True)
    assert json.loads((tmp_path / "history.json.bak1").read_text()) == {"v": 2}
    assert json.loads((tmp_path / "history.json.bak2").read_text()) == {"v": 1}
    # 主文件损坏时不轮转，避免污染好备份
    p.write_text("{broken", encoding="utf-8")
    statejson.atomic_write_json(p, {"v": 4}, backup=True)
    assert json.loads((tmp_path / "history.json.bak1").read_text()) == {"v": 2}


def test_read_json_backup_fallback_and_want_dict(tmp_path):
    p = tmp_path / "marks.json"
    p.write_text("{broken", encoding="utf-8")
    (tmp_path / "marks.json.bak1").write_text('{"v": 9}', encoding="utf-8")
    assert statejson.read_json(p, None, backup_fallback=True,
                               want_dict=True) == {"v": 9}
    # 主文件是合法 JSON 但非 dict：want_dict 时继续回退备份
    p.write_text("[1,2]", encoding="utf-8")
    assert statejson.read_json(p, None, backup_fallback=True,
                               want_dict=True) == {"v": 9}
    assert statejson.read_json(p) == [1, 2]
    assert statejson.read_json(tmp_path / "nope.json", {"d": 1}) == {"d": 1}


def test_tighten_permissions(tmp_path):
    p = tmp_path / "authx_secret.json"
    p.write_text("{}", encoding="utf-8")
    os.chmod(p, 0o644)
    assert statejson.tighten_permissions(p) is True
    if os.name == "posix":
        assert _mode(p) == 0o600
    assert statejson.tighten_permissions(p) is False  # 已达标
    assert statejson.tighten_permissions(tmp_path / "nope.json") is False


def test_netutil_state_json_delegates_with_backup_and_mode(tmp_path):
    import netutil
    p = tmp_path / "history.json"
    netutil.write_state_json(p, json.dumps({"v": 1}))
    netutil.write_state_json(p, json.dumps({"v": 2}))
    assert netutil.read_state_json(p) == {"v": 2}
    if os.name == "posix":
        assert _mode(p) == 0o600
    p.write_text("{broken", encoding="utf-8")
    assert netutil.read_state_json(p) == {"v": 1}  # 回退 .bak1


# ---------------------------------------------------------------- 已迁移写路径

def test_migrated_writers_use_private_mode(tmp_path, monkeypatch):
    import follow
    import skip_marks
    import subscriptions

    monkeypatch.setattr(skip_marks, "_STATE", tmp_path / "skip_marks.json")
    skip_marks._save({"u1": {"x": 1}})
    monkeypatch.setattr(subscriptions, "_STATE",
                        tmp_path / "subscriptions.json")
    subscriptions._save({"s": {"url": "https://example.com/?token=t"}})
    store = follow.FollowList(tmp_path / "follow.json")
    store._items = {"g": {"guid": "g", "updated_at": 1}}
    store._persist_locked()
    for name in ("skip_marks.json", "subscriptions.json", "follow.json"):
        p = tmp_path / name
        assert json.loads(p.read_text(encoding="utf-8"))
        if os.name == "posix":
            assert _mode(p) == 0o600, name


def test_pan_save_no_post_replace_chmod_window(tmp_path, monkeypatch):
    import pan
    import panali
    import panuc
    for mod, name in ((pan, "pan_quark.json"), (panali, "pan_ali.json"),
                      (panuc, "pan_uc.json")):
        p = tmp_path / name
        monkeypatch.setattr(mod, "_STATE_PATH", str(p))
        mod._save({"cookie": "secret"})
        assert json.loads(p.read_text(encoding="utf-8")) == {"cookie": "secret"}
        if os.name == "posix":
            assert _mode(p) == 0o600, name


def test_idj_shared_dir_writers_stay_shared_mode(tmp_path, monkeypatch):
    # state/idj/sub 与降权 sidecar（nobody）共享：0600 会让 sidecar 读不到
    import idj
    monkeypatch.setattr(idj, "_SUB_DIR", str(tmp_path))
    monkeypatch.setattr(idj, "_REG", str(tmp_path / "plugins.json"))
    idj._write_registry({"plugins": []})
    idj._atomic_write_json(str(tmp_path / "health.json"), {"h": 1})
    if os.name == "posix":
        assert _mode(tmp_path / "plugins.json") == 0o644
        assert _mode(tmp_path / "health.json") == 0o644


def test_catvod_private_conf_private_mode(tmp_path, monkeypatch):
    import catvod
    p = tmp_path / "catvod.local.json"
    monkeypatch.setattr(catvod, "_PRIVATE_CONF", str(p))
    catvod._save_private({"xiaoya": {"password": "pw"}})
    assert json.loads(p.read_text(encoding="utf-8"))["xiaoya"]["password"] == "pw"
    if os.name == "posix":
        assert _mode(p) == 0o600


def test_legacy_files_read_compatibly(tmp_path, monkeypatch):
    # 旧格式文件（0644、旧 schema）不经迁移直接可读：路径/格式未变
    import subscriptions
    p = tmp_path / "subscriptions.json"
    p.write_text(json.dumps({"subscriptions": {"a": {"url": "u"}}}),
                 encoding="utf-8")
    os.chmod(p, 0o644)
    monkeypatch.setattr(subscriptions, "_STATE", p)
    assert subscriptions._load() == {"a": {"url": "u"}}
    subscriptions._save({"a": {"url": "u2"}})
    assert subscriptions._load() == {"a": {"url": "u2"}}
    if os.name == "posix":
        assert _mode(p) == 0o600  # 重写时顺带收紧


# ---------------------------------------------------------------- 盘点守门

def test_no_state_writer_bypasses_atomic_layer():
    """已迁移模块不得再出现固定 .tmp 名 + write_text/json.dump 直写状态文件。

    新增状态文件应走 statejson；确需绕过（如流式 .jsonl）须在
    statejson 模块 docstring 盘点里说明原因并更新本名单。
    """
    import re
    from pathlib import Path
    proxy = Path(__file__).resolve().parent.parent / "proxy"
    migrated = ["adfilter", "catalog_routes", "chartbind", "charts", "drpy",
                "follow", "guoapp", "healthcheck", "hgdj", "hongguo_engine",
                "hot", "idj", "skip_marks", "subscriptions", "t4_browser",
                "updater", "xlib", "zhibo", "pan", "panali", "panuc",
                "catvod", "catalog_dense"]
    pat = re.compile(r"\.with_suffix\(\"[^\\\"]*\.tmp\"\)|\+ \"\.tmp\"")
    offenders = []
    for name in migrated:
        text = (proxy / f"{name}.py").read_text(encoding="utf-8")
        assert "import statejson" in text, f"{name} 未接入 statejson"
        if pat.search(text):
            offenders.append(name)
    assert offenders == [], f"仍有固定 .tmp 直写: {offenders}"
