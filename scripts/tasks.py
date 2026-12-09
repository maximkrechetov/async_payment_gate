"""Cross-platform entry point for repository quality checks."""

import argparse
import json
import shlex
import subprocess
import sys
import tomllib
import xml.etree.ElementTree as ET
from dataclasses import asdict, dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal

ROOT = Path(__file__).resolve().parents[1]
Status = Literal["PASSED", "FAILED", "BLOCKED", "SKIPPED"]
COMMANDS: dict[str, tuple[str, ...]] = {
    "validate-ai": (sys.executable, "scripts/validate_ai.py"),
    "sync": ("uv", "sync", "--locked"),
    "lint": ("uv", "run", "--locked", "ruff", "check", "."),
    "format-check": ("uv", "run", "--locked", "ruff", "format", "--check", "."),
    "typecheck": ("uv", "run", "--locked", "mypy", "."),
    "test-unit": ("uv", "run", "--locked", "pytest", "-m", "not integration"),
    "test-integration": ("uv", "run", "--locked", "pytest", "-m", "integration"),
    "test-all": ("uv", "run", "--locked", "pytest"),
}
GROUPS = {
    "check": ("lint", "format-check", "typecheck", "test-unit", "validate-ai"),
    "check-all": ("lint", "format-check", "typecheck", "test-unit", "validate-ai", "test-integration"),
}
DOCKER_TASKS = {"test-integration", "test-all"}
PYTEST_TASKS = {"test-unit", "test-integration", "test-all"}
BLOCKED_EXIT = 3


@dataclass(frozen=True)
class Result:
    task: str
    status: Status
    exit_code: int | None = None
    command: tuple[str, ...] = ()
    detail: str = ""


def probe(name: str, command: tuple[str, ...]) -> Result:
    try:
        result = subprocess.run(command, cwd=ROOT, capture_output=True, timeout=15, check=False)
    except (OSError, subprocess.TimeoutExpired):
        return Result(name, "BLOCKED", command=command, detail="Probe unavailable or timed out.")
    if result.returncode:
        return Result(name, "BLOCKED", result.returncode, command, "Probe returned a nonzero exit code.")
    return Result(name, "PASSED", 0, command)


def python_probe() -> Result:
    minimum_version = (3, 13)
    if sys.version_info < minimum_version:
        return Result("python", "BLOCKED", detail="Python 3.13 or newer is required.")
    return Result("python", "PASSED", 0, detail=sys.version.split()[0])


def mypy_probe() -> Result:
    try:
        with (ROOT / "pyproject.toml").open("rb") as stream:
            config = tomllib.load(stream)
    except (OSError, ValueError):
        return Result("mypy-config", "BLOCKED", detail="Cannot read pyproject.toml.")

    tool_config = config.get("tool", {})
    mypy_config = tool_config.get("mypy", {}) if isinstance(tool_config, dict) else None
    targets = mypy_config.get("files") if isinstance(mypy_config, dict) else None
    if isinstance(targets, str):
        targets = targets.split(",")
    if not isinstance(targets, list) or not any(isinstance(target, str) and target.strip() for target in targets):
        return Result("mypy-config", "BLOCKED", detail="Set [tool.mypy].files in pyproject.toml.")
    if not all(isinstance(target, str) for target in targets):
        return Result("mypy-config", "BLOCKED", detail="[tool.mypy].files must contain strings.")
    return Result("mypy-config", "PASSED", 0)


def docker_probe() -> Result:
    # This checks the Docker CLI context, not Testcontainers connectivity.
    return probe("docker", ("docker", "info", "--format", "{{.ServerVersion}}"))


def run_command(name: str, command: tuple[str, ...]) -> Result:
    print(f"\n[{name}] {shlex.join(command)}", flush=True)
    try:
        result = subprocess.run(command, cwd=ROOT, check=False)
    except OSError:
        return Result(name, "BLOCKED", command=command, detail="Could not start command.")
    code = result.returncode
    if code < 0:
        code = 128 - code
    detail = ""
    if name in PYTEST_TASKS and code == 5:
        detail = "pytest collected no tests."
    return Result(name, "PASSED" if code == 0 else "FAILED", code, command, detail)


def pytest_evidence(report: Path) -> tuple[int, int]:
    root = ET.parse(report).getroot()
    suites = root.findall("testsuite")
    if root.tag != "testsuites" or len(suites) != 1:
        raise ValueError("Expected one pytest test suite.")
    suite = suites[0]
    tests, skipped, failures, errors = (int(suite.attrib[key]) for key in ("tests", "skipped", "failures", "errors"))
    cases = suite.findall("testcase")
    if (
        tests != len(cases)
        or skipped != sum(case.find("skipped") is not None for case in cases)
        or any(len(case.findall("skipped")) > 1 for case in cases)
        or failures != 0
        or errors != 0
        or any(case.find("failure") is not None or case.find("error") is not None for case in cases)
    ):
        raise ValueError("JUnit results disagree with pytest success.")
    return tests - skipped, skipped


def run_task(name: str) -> Result:
    command = COMMANDS[name]
    if name not in PYTEST_TASKS:
        return run_command(name, command)

    result = None
    try:
        with TemporaryDirectory(prefix="payment-gate-pytest-") as directory:
            report = Path(directory) / "junit.xml"
            result = run_command(name, (*command, "--junitxml", str(report)))
            if result.status != "PASSED":
                return result
            try:
                passed, skipped = pytest_evidence(report)
            except (OSError, ET.ParseError, LookupError, ValueError):
                return Result(
                    name, "BLOCKED", 0, result.command, "Missing, invalid or contradictory pytest JUnit report."
                )
            if passed == 0:
                return Result(
                    name, "BLOCKED", 0, result.command, f"pytest: 0 passed, {skipped} skipped. No tests passed."
                )
            return Result(name, "PASSED", 0, result.command, f"pytest: {passed} passed, {skipped} skipped.")
    except OSError:
        if result is not None and result.status == "FAILED":
            return result
        return Result(name, "BLOCKED", command=command, detail="Could not manage temporary pytest evidence.")


def execute(task: str, *, require_docker: bool = False) -> list[Result]:
    python = python_probe()
    uv = probe("uv", ("uv", "--version"))
    results = [python, uv]
    if task == "doctor":
        results.append(mypy_probe())
        docker = docker_probe()
        if docker.status == "BLOCKED" and not require_docker:
            docker = Result("docker", "SKIPPED", docker.exit_code, docker.command, "Optional Docker probe failed.")
        results.append(docker)
        return results
    tasks = GROUPS.get(task, (task,))
    try:
        for name in tasks:
            if any(item.status == "BLOCKED" for item in (python, uv)):
                results.append(Result(name, "BLOCKED", detail="Python or uv preflight failed."))
                continue
            if name == "typecheck":
                config = mypy_probe()
                if config.status == "BLOCKED":
                    results.append(Result(name, "BLOCKED", detail=config.detail))
                    continue
            if name in DOCKER_TASKS:
                docker = docker_probe()
                results.append(docker)
                if docker.status != "PASSED":
                    results.append(Result(name, "BLOCKED", detail="Docker CLI preflight failed."))
                    continue
            results.append(run_task(name))
    except KeyboardInterrupt:
        finished = {item.task for item in results}
        results.extend(Result(name, "SKIPPED", detail="Interrupted.") for name in tasks if name not in finished)
        results.append(Result("interrupt", "FAILED", 130, detail="Interrupted by user."))
    return results


def overall_exit(results: list[Result]) -> int:
    if any(item.task == "interrupt" for item in results):
        return 130
    for item in results:
        if item.status == "FAILED":
            return item.exit_code or 1
    return BLOCKED_EXIT if any(item.status == "BLOCKED" for item in results) else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("task", choices=sorted(COMMANDS.keys() | GROUPS.keys() | {"doctor"}))
    parser.add_argument("--require-docker", action="store_true", help="Require Docker for doctor.")
    parser.add_argument("--json-report", type=Path, help="Write JSON evidence to the specified path.")
    args = parser.parse_args()
    if args.require_docker and args.task != "doctor":
        parser.error("--require-docker is only valid with doctor")
    results = execute(args.task, require_docker=args.require_docker)
    code = overall_exit(results)
    print("\nSummary:")
    for item in results:
        print(f"  {item.task}: {item.status} (exit {item.exit_code}) {item.detail}")
    if args.json_report is not None:
        report = {"schema_version": 1, "task": args.task, "exit_code": code, "results": [asdict(r) for r in results]}
        try:
            args.json_report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        except OSError:
            print("Could not write JSON report.", file=sys.stderr)
            return code or 1
    return code


if __name__ == "__main__":
    raise SystemExit(main())
