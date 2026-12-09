"""Unit tests for task orchestration without external tools."""

import json
from pathlib import Path
from unittest.mock import patch

import pytest

from scripts import tasks


def test_python_probe_blocks_unsupported_interpreter():
    with patch("scripts.tasks.sys.version_info", (3, 12)):
        assert tasks.python_probe().status == "BLOCKED"


def test_full_gate_keeps_unit_results_when_docker_unavailable():
    with (
        patch.object(tasks, "python_probe", return_value=tasks.Result("python", "PASSED", 0)),
        patch.object(tasks, "probe", return_value=tasks.Result("uv", "PASSED", 0)),
        patch.object(tasks, "mypy_probe", return_value=tasks.Result("mypy-config", "PASSED", 0)),
        patch.object(tasks, "docker_probe", return_value=tasks.Result("docker", "BLOCKED")),
        patch.object(tasks, "run_task", side_effect=lambda name: tasks.Result(name, "PASSED", 0)) as run,
    ):
        results = tasks.execute("check-all")
    assert [call.args[0] for call in run.call_args_list] == list(tasks.GROUPS["check"])
    assert results[-1].status == "BLOCKED"
    assert tasks.overall_exit(results) == tasks.BLOCKED_EXIT


def test_failure_does_not_stop_remaining_checks():
    def run(name):
        return tasks.Result(name, "FAILED", 1) if name == "lint" else tasks.Result(name, "PASSED", 0)

    with (
        patch.object(tasks, "python_probe", return_value=tasks.Result("python", "PASSED", 0)),
        patch.object(tasks, "probe", return_value=tasks.Result("uv", "PASSED", 0)),
        patch.object(tasks, "mypy_probe", return_value=tasks.Result("mypy-config", "PASSED", 0)),
        patch.object(tasks, "run_task", side_effect=run),
    ):
        results = tasks.execute("check")
    assert results[-1].task == "validate-ai"
    assert tasks.overall_exit(results) == 1


def test_missing_mypy_targets_block_typecheck(tmp_path):
    (tmp_path / "pyproject.toml").write_text("[tool.mypy]\nstrict = true\n", encoding="utf-8")
    with patch.object(tasks, "ROOT", tmp_path):
        assert tasks.mypy_probe().status == "BLOCKED"


@pytest.mark.parametrize(
    "config",
    [
        'tool = "bad"\n',
        '[tool]\nmypy = "bad"\n',
        "[tool.mypy]\nfiles = true\n",
        '[tool.mypy]\nfiles = ["app", 123]\n',
        '[tool.mypy]\nfiles = "   "\n',
    ],
)
def test_invalid_mypy_configuration_blocks_typecheck(tmp_path, config):
    (tmp_path / "pyproject.toml").write_text(config, encoding="utf-8")
    with patch.object(tasks, "ROOT", tmp_path):
        assert tasks.mypy_probe().status == "BLOCKED"


def test_interrupt_keeps_completed_results():
    with (
        patch.object(tasks, "python_probe", return_value=tasks.Result("python", "PASSED", 0)),
        patch.object(tasks, "probe", return_value=tasks.Result("uv", "PASSED", 0)),
        patch.object(tasks, "run_task", side_effect=[tasks.Result("lint", "PASSED", 0), KeyboardInterrupt]),
    ):
        results = tasks.execute("check")
    assert results[2] == tasks.Result("lint", "PASSED", 0)
    assert [r.task for r in results[3:-1]] == list(tasks.GROUPS["check"][1:])
    assert all(r.status == "SKIPPED" for r in results[3:-1])
    assert tasks.overall_exit(results) == 130


def test_json_report_contains_result_status(tmp_path, monkeypatch):
    report_path = tmp_path / "result.json"
    monkeypatch.setattr("sys.argv", ["tasks.py", "test-unit", "--json-report", str(report_path)])
    result = tasks.Result("test-unit", "FAILED", 5)
    with patch.object(tasks, "execute", return_value=[result]):
        assert tasks.main() == 5
    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["schema_version"] == 1
    assert report["exit_code"] == 5
    assert report["results"][0]["status"] == "FAILED"


def test_unwritable_report_does_not_pass(tmp_path, monkeypatch, capsys):
    report_path = tmp_path / "missing" / "result.json"
    monkeypatch.setattr("sys.argv", ["tasks.py", "test-unit", "--json-report", str(report_path)])
    with patch.object(tasks, "execute", return_value=[tasks.Result("test-unit", "PASSED", 0)]):
        assert tasks.main() == 1
    assert not report_path.exists()
    assert "Could not write JSON report." in capsys.readouterr().err


def test_no_tests_collected_is_failure():
    with patch("scripts.tasks.subprocess.run") as run:
        run.return_value.returncode = 5
        result = tasks.run_task("test-unit")
    assert result.status == "FAILED"
    assert tasks.overall_exit([result]) == 5


PASS_CASE = '<testcase name="passed" />'
SKIP_CASE = '<testcase name="skipped"><skipped /></testcase>'


def junit(cases: str, *, tests: int = 1, skipped: int = 0, failures: int = 0, errors: int = 0) -> str:
    return (
        f'<testsuites><testsuite tests="{tests}" skipped="{skipped}" failures="{failures}" errors="{errors}">'
        f"{cases}</testsuite></testsuites>"
    )


@pytest.mark.parametrize("task", ["test-unit", "test-integration", "test-all"])
def test_pytest_tasks_require_fresh_junit(task):
    reports = []

    def run(command, **kwargs):
        report = Path(command[-1])
        assert command[-2] == "--junitxml"
        assert not report.exists()
        reports.append(report)
        if len(reports) == 1:
            report.write_text(junit(PASS_CASE), encoding="utf-8")
        return type("Completed", (), {"returncode": 0})()

    with patch("scripts.tasks.subprocess.run", side_effect=run):
        passed = tasks.run_task(task)
        missing = tasks.run_task(task)
    assert (passed.status, passed.detail) == ("PASSED", "pytest: 1 passed, 0 skipped.")
    assert missing.status == "BLOCKED"
    assert reports[0] != reports[1]
    assert all(not report.parent.exists() for report in reports)
    assert tasks.overall_exit([missing]) == tasks.BLOCKED_EXIT


@pytest.mark.parametrize(
    ("xml", "status", "detail"),
    [
        (junit(SKIP_CASE, skipped=1), "BLOCKED", "0 passed, 1 skipped"),
        (junit(PASS_CASE + SKIP_CASE, tests=2, skipped=1), "PASSED", "1 passed, 1 skipped"),
        (None, "BLOCKED", "Missing, invalid or contradictory"),
        ("<testsuites>", "BLOCKED", "Missing, invalid or contradictory"),
        (junit(PASS_CASE, tests=2), "BLOCKED", "Missing, invalid or contradictory"),
        (junit(SKIP_CASE), "BLOCKED", "Missing, invalid or contradictory"),
        (
            junit(PASS_CASE + '<testcase name="skip"><skipped /><skipped /></testcase>', tests=2, skipped=1),
            "BLOCKED",
            "Missing, invalid or contradictory",
        ),
        (junit(PASS_CASE, failures=1), "BLOCKED", "Missing, invalid or contradictory"),
        (junit(PASS_CASE, errors=1), "BLOCKED", "Missing, invalid or contradictory"),
        (junit('<testcase name="failure"><failure /></testcase>'), "BLOCKED", "Missing, invalid or contradictory"),
        (junit("", tests=0), "BLOCKED", "No tests passed"),
    ],
)
def test_pytest_zero_exit_needs_consistent_execution_evidence(xml, status, detail):
    def run(command, **kwargs):
        if xml is not None:
            Path(command[-1]).write_text(xml, encoding="utf-8")
        return type("Completed", (), {"returncode": 0})()

    with patch("scripts.tasks.subprocess.run", side_effect=run):
        result = tasks.run_task("test-unit")
    assert result.status == status
    assert detail in result.detail
    assert "deselected" not in result.detail


@pytest.mark.parametrize(("returncode", "expected"), [(1, 1), (2, 2), (5, 5), (-2, 130)])
def test_passing_junit_cannot_override_pytest_failure(returncode, expected):
    def run(command, **kwargs):
        Path(command[-1]).write_text(junit(PASS_CASE), encoding="utf-8")
        return type("Completed", (), {"returncode": returncode})()

    with patch("scripts.tasks.subprocess.run", side_effect=run):
        result = tasks.run_task("test-unit")
    assert result.status == "FAILED"
    assert tasks.overall_exit([result]) == expected


def test_parent_interrupt_cleans_pytest_report():
    reports = []

    def interrupt(command, **kwargs):
        report = Path(command[-1])
        report.write_text(junit(PASS_CASE), encoding="utf-8")
        reports.append(report)
        raise KeyboardInterrupt

    with patch("scripts.tasks.subprocess.run", side_effect=interrupt), pytest.raises(KeyboardInterrupt):
        tasks.run_task("test-unit")
    assert len(reports) == 1
    assert not reports[0].parent.exists()


def test_doctor_docker_requirement():
    with (
        patch.object(tasks, "python_probe", return_value=tasks.Result("python", "PASSED", 0)),
        patch.object(tasks, "probe", return_value=tasks.Result("uv", "PASSED", 0)),
        patch.object(tasks, "mypy_probe", return_value=tasks.Result("mypy-config", "PASSED", 0)),
        patch.object(tasks, "docker_probe", return_value=tasks.Result("docker", "BLOCKED")),
    ):
        assert tasks.overall_exit(tasks.execute("doctor")) == 0
        assert tasks.overall_exit(tasks.execute("doctor", require_docker=True)) == tasks.BLOCKED_EXIT
