"""CI 门禁（tools/ci_gate.py）回归：清单外失败变红、到期变红、
总数下限、stale 只告警、--update-known 重写。全部用合成夹具，
不跑全量套件。"""
from __future__ import annotations

import os
import sys
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "tools"))

import ci_gate

KNOWN = """# 已知失败清单
# expires: 2027-01-15
tests/test_a.py::test_known_one
tests/test_b.py::Cls::test_known_two
"""


def _junit(tmp_path: Path, cases: list[tuple[str, str, str]],
           total: int | None = None) -> Path:
    """cases: (classname, name, kind) kind ∈ pass/failure/error/skipped。"""
    body = []
    for classname, name, kind in cases:
        inner = "" if kind == "pass" else f"<{kind} message='x'/>"
        body.append(f'<testcase classname="{classname}" name="{name}">'
                    f"{inner}</testcase>")
    xml = ('<?xml version="1.0"?><testsuites><testsuite name="pytest" '
           f'tests="{total if total is not None else len(cases)}">'
           + "".join(body) + "</testsuite></testsuites>")
    path = tmp_path / "junit.xml"
    path.write_text(xml, encoding="utf-8")
    return path


def _known(tmp_path: Path, text: str = KNOWN) -> Path:
    path = tmp_path / "known.txt"
    path.write_text(text, encoding="utf-8")
    return path


def _run(tmp_path, cases, total=2000, today="2026-12-16", known=KNOWN):
    return ci_gate.main([
        "--junit", str(_junit(tmp_path, cases, total)),
        "--known", str(_known(tmp_path, known)),
        "--min-tests", "1900", "--today", today])


def test_known_failures_only_passes(tmp_path, capsys):
    rc = _run(tmp_path, [
        ("tests.test_a", "test_known_one", "failure"),
        ("tests.test_b.Cls", "test_known_two", "error"),
        ("tests.test_c", "test_ok", "pass"),
    ])
    assert rc == 0
    assert "OK" in capsys.readouterr().out


def test_new_failure_turns_red(tmp_path, capsys):
    rc = _run(tmp_path, [
        ("tests.test_a", "test_known_one", "failure"),
        ("tests.test_c", "test_regression", "failure"),
    ])
    assert rc == 1
    out = capsys.readouterr()
    assert "NEW-FAIL: tests/test_c.py::test_regression" in out.out


def test_stale_known_only_warns(tmp_path, capsys):
    rc = _run(tmp_path, [("tests.test_c", "test_ok", "pass")])
    assert rc == 0
    assert "stale: tests/test_a.py::test_known_one" in capsys.readouterr().out


def test_expired_list_turns_red(tmp_path):
    rc = _run(tmp_path, [("tests.test_c", "test_ok", "pass")],
              today="2027-01-16")
    assert rc == 1


def test_missing_expiry_turns_red(tmp_path):
    rc = _run(tmp_path, [("tests.test_c", "test_ok", "pass")],
              known="tests/test_a.py::test_known_one\n")
    assert rc == 1


def test_below_min_tests_turns_red(tmp_path):
    rc = _run(tmp_path, [("tests.test_c", "test_ok", "pass")], total=100)
    assert rc == 1


def test_duplicate_and_bad_lines_turn_red(tmp_path):
    bad = KNOWN + "tests/test_a.py::test_known_one\nnot-a-nodeid\n"
    rc = _run(tmp_path, [("tests.test_c", "test_ok", "pass")], known=bad)
    assert rc == 1


def test_junit_nodeid_mapping():
    assert ci_gate.junit_nodeid("tests.test_x", "test_y[p]") == \
        "tests/test_x.py::test_y[p]"
    assert ci_gate.junit_nodeid("tests.test_x.Cls", "test_y") == \
        "tests/test_x.py::Cls::test_y"


def test_log_mode_and_update_known(tmp_path):
    log = tmp_path / "pytest.log"
    log.write_text("FAILED tests/test_a.py::test_known_one - assert\n"
                   "ERROR tests/test_b.py::Cls::test_known_two - boom\n"
                   "1 passed\n", encoding="utf-8")
    known = _known(tmp_path)
    assert ci_gate.main(["--log", str(log), "--known", str(known),
                         "--min-tests", "0",
                         "--today", "2026-12-16"]) == 0
    # update-known：保留文件头（含 expires），条目按本次失败重写
    log.write_text("FAILED tests/test_z.py::test_new_known - x\n",
                   encoding="utf-8")
    assert ci_gate.main(["--log", str(log), "--known", str(known),
                         "--update-known"]) == 0
    text = known.read_text(encoding="utf-8")
    assert "# expires: 2027-01-15" in text
    assert "tests/test_z.py::test_new_known" in text
    assert "test_known_one" not in text


def test_real_known_list_is_wellformed():
    entries, expires, problems = ci_gate.parse_known(ci_gate.DEFAULT_KNOWN)
    assert problems == []
    assert expires is not None and expires.isoformat() == "2027-01-15"
    assert entries == set()  # 2026-12-19 已知失败全部清零，清单应保持为空
