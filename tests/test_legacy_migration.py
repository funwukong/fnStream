"""改名升级：首次启动自动迁移旧版 state（只迁不覆盖）。"""
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "proxy"))

import config as cfgmod


def _write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def test_no_legacy_config_no_migration(tmp_path):
    dest = tmp_path / "fnstream" / "repo" / "state"
    result = cfgmod.migrate_legacy_state(dest, candidates=[tmp_path / "nope"])
    assert result["migrated"] is False
    assert not (dest / "config.json").exists()


def test_migrates_legacy_state(tmp_path):
    old = tmp_path / "fnmedia-ext" / "repo" / "state"
    _write(old / "config.json", json.dumps({"sources": [{"id": "x"}]}))
    _write(old / "titles.json", "{}")
    _write(old / "history.json", "{}")
    _write(old / "zhibo_subscriptions.json", "[]")
    _write(old / "idj" / "sub" / "plugins.json", "{}")
    _write(old / "logs" / "old.log", "skip me")
    _write(old / "poster_disk" / "a.jpg", "skip me")
    dest = tmp_path / "fnstream" / "repo" / "state"
    # 候选给旧应用根，函数应自行定位 repo/state
    result = cfgmod.migrate_legacy_state(
        dest, candidates=[tmp_path / "fnmedia-ext"])
    assert result["migrated"] is True
    assert json.loads((dest / "config.json").read_text())["sources"]
    for name in ("titles.json", "history.json", "zhibo_subscriptions.json"):
        assert (dest / name).is_file(), name
    assert (dest / "idj" / "sub" / "plugins.json").is_file()
    assert not (dest / "logs" / "old.log").exists()
    assert not (dest / "poster_disk" / "a.jpg").exists()
    assert cfgmod.migration_status(dest)["migrated"] is True


def test_existing_new_config_not_overwritten(tmp_path):
    old = tmp_path / "old-state"
    _write(old / "config.json", '{"marker": "old"}')
    dest = tmp_path / "new-state"
    _write(dest / "config.json", '{"marker": "new"}')
    result = cfgmod.migrate_legacy_state(dest, candidates=[old])
    assert result["migrated"] is False
    assert json.loads((dest / "config.json").read_text())["marker"] == "new"


def test_env_override_and_disable(tmp_path):
    old = tmp_path / "old-state"
    _write(old / "config.json", "{}")
    dest = tmp_path / "new-state"
    result = cfgmod.migrate_legacy_state(
        dest, env={"FNSTREAM_LEGACY_STATE_DIR": "none"})
    assert result["migrated"] is False
    result = cfgmod.migrate_legacy_state(
        dest, env={"FNSTREAM_LEGACY_STATE_DIR": str(old)})
    assert result["migrated"] is True
    assert (dest / "config.json").is_file()
