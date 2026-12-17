"""公开构建剥离器（tools/public_strip.py）回归测试。

P0 引入 pyproject.toml 后，公开构建在 CI 里失败：残留扫描在
pyproject.toml 里命中被剥离的运行时依赖名（剥离器只处理
requirements.txt）。本测试覆盖三种依赖清单写法与残留扫描本身。

注意：本文件故意不出现任何残留扫描的原样关键字，否则测试文件自身
会触发扫描——所有夹具字符串都由拼接构成。
"""

import os
import sys
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "tools"))

import public_strip

_WM = "wasmt" + "ime"          # 被剥离的运行时依赖名
_LEAK_IMPORT = "import " + "dduo"
_PRIV_OPEN = "# >>> PRIV" + "ATE:ADULT"
_PRIV_CLOSE = "# <<< PRIV" + "ATE:ADULT"
# 海阔批：针与块标签同样拼接触发扫描（本文件自身不得出现原样关键字）。
_HK = "hai" + "kuo"
_HK_LEAK_IMPORT = "import " + _HK
_HK_LEAK_PATH = "/assets/" + _HK
_HK_PRIV_OPEN = "# >>> PRIV" + "ATE:" + _HK.upper()
_HK_PRIV_CLOSE = "# <<< PRIV" + "ATE:" + _HK.upper()


def _tree(tmp_path: Path, leak: bool = False) -> Path:
    root = tmp_path / "repo"
    root.mkdir()
    (root / "requirements.txt").write_text(
        f"fastapi==0.162.2\n{_WM}==49.0.0\nhttpx==0.28.1\n",
        encoding="utf-8")
    (root / "requirements.lock").write_text(
        f"fastapi==0.162.2\n{_WM}==49.0.0\n", encoding="utf-8")
    (root / "pyproject.toml").write_text(
        "[project]\nname = \"fnstream\"\ndependencies = [\n"
        f"    \"fastapi==0.162.2\",\n"
        f"    \"{_WM}==49.0.0\",\n]\n",
        encoding="utf-8")
    (root / "proxy").mkdir()
    (root / "proxy" / "app.py").write_text(
        f"{_PRIV_OPEN}\nADULT = True\n{_PRIV_CLOSE}\nx = 1\n",
        encoding="utf-8")
    if leak:
        (root / "proxy" / "leak.py").write_text(
            _LEAK_IMPORT + "\n", encoding="utf-8")
    return root


def test_strip_removes_runtime_dep_from_all_manifests(tmp_path):
    root = _tree(tmp_path)
    assert public_strip.main(str(root)) == 0
    for rel in ("requirements.txt", "requirements.lock", "pyproject.toml"):
        assert _WM not in (root / rel).read_text(encoding="utf-8"), rel
    assert "fastapi" in (root / "requirements.txt").read_text(encoding="utf-8")
    assert "fastapi" in (root / "pyproject.toml").read_text(encoding="utf-8")
    # 特性标记块仍被剥离
    assert "ADULT" not in (root / "proxy" / "app.py").read_text(encoding="utf-8")


def test_residual_scan_still_catches_real_leak(tmp_path):
    root = _tree(tmp_path, leak=True)
    assert public_strip.main(str(root)) == 1





def test_strip_blocks_marker_with_chinese_suffix():
    # 2026-12-16：AUTOHEAL/RISK 开标记带中文说明后缀，旧 BLOCK_RE
    # 要求标签后只能是注释符号，整块漏剥进公开包。现须整段删除，
    # 且块外初始化（auto_disabled=False 模式）保留。
    open_a = "# >>> PRIV" + "ATE:AUTOHEAL 探活失败自动禁用（2026-11-13）"
    close_a = "# <<< PRIV" + "ATE:AUTOHEAL"
    open_r = "# >>> PRIV" + "ATE:RISK 风险源判定（2026-11-13）"
    close_r = "# <<< PRIV" + "ATE:RISK"
    text = (
        "auto_disabled = False\n"
        f"{open_a}\nauto_disabled = True\n{close_a}\n"
        f"{open_r}\ndef source_is_risky(s):\n    return True\n{close_r}\n"
        "result = auto_disabled\n")
    new, hit = public_strip.strip_blocks(text)
    assert hit == {"AUTOHEAL", "RISK"}
    assert "auto_disabled = True" not in new
    assert "source_is_risky" not in new
    assert "auto_disabled = False" in new
    assert "result = auto_disabled" in new


def test_strip_blocks_html_and_js_markers_still_work():
    # 放宽开标记后缀后，HTML/JS 注释形态仍须命中。
    text = ("<!-- >>> PRIV" + "ATE:ADULT -->\nsecret\n"
            "<!-- <<< PRIV" + "ATE:ADULT -->\nkeep = 1\n"
            "/* >>> PRIV" + "ATE:DDUO */\nsecret2\n"
            "/* <<< PRIV" + "ATE:DDUO */\nkeep2 = 2\n")
    new, hit = public_strip.strip_blocks(text)
    assert hit == {"ADULT", "DDUO"}
    assert "secret" not in new and "keep = 1" in new and "keep2 = 2" in new
