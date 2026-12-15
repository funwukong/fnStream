"""品牌：飞流 fnStream，开发作者与更新源必须是自己的仓库
（funwukong/fnStream），不能再指向上游。"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "proxy"))

import updater

ROOT = os.path.join(os.path.dirname(__file__), "..")


def test_updater_repo_is_own():
    assert updater.REPO_SLUG == "funwukong/fnStream"
    assert updater.API_BASE.startswith(
        "https://api.github.com/repos/funwukong/fnStream/releases")


def test_manifest_branding():
    manifest = open(os.path.join(ROOT, "packaging", "fpk", "manifest.in"),
                    encoding="utf-8").read()
    assert "appname               = fnstream" in manifest
    assert "display_name          = 飞流" in manifest
    assert "maintainer            = funwukong" in manifest
    assert "https://github.com/funwukong/fnStream" in manifest
    assert "desktop_applaunchname = fnstream.main" in manifest
    assert "yujian0815" not in manifest


def test_about_page_names_own_author():
    ui = open(os.path.join(ROOT, "proxy", "assets", "admin.html"),
              encoding="utf-8").read()
    start = ui.find('id="page-about"')
    end = ui.find('</section>', start)
    about = ui[start:end]
    assert "飞流 fnStream" in about
    assert "funwukong" in about
    assert "https://github.com/funwukong/fnStream" in about
    assert "yujian0815" not in about


def test_updater_asset_pick_new_and_legacy_names():
    assets = [{"name": "fnmedia-ext-1.3.3.fpk"},
              {"name": "fnstream-1.4.0.fpk"},
              {"name": "fnstream-1.4.0.fpk.sha256"}]
    assert updater._pick_asset(assets, full=False)["name"] == \
        "fnstream-1.4.0.fpk"
    # 只有旧资产名时仍可识别（改名前已发布的 Release）
    legacy = [{"name": "fnmedia-ext-1.3.3.fpk"}]
    assert updater._pick_asset(legacy, full=False)["name"] == \
        "fnmedia-ext-1.3.3.fpk"
    full = [{"name": "fnmedia-ext-1.3.3-full.fpk"},
            {"name": "fnstream-1.4.0-full.fpk"}]
    assert updater._pick_asset(full, full=True)["name"] == \
        "fnstream-1.4.0-full.fpk"
