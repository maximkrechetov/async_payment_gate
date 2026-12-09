"""Regression tests for the repository metadata validator."""

from pathlib import Path

import pytest

from scripts import validate_ai

PLAN = "docs/plans/active/task.md"
TEMPLATE = "docs/plans/PLAN-TEMPLATE.md"
PLAN_BODY = (
    "- Task ID: X\n- Status: In progress\n- Created / updated: 2026-12-09\n"
    "- Baseline: unavailable\n- Related issue / ADR / limitation: N/A\n\n"
)
TEMPLATE_BODY = (
    "- Task ID: <stable ID>\n- Status: Draft\n- Created / updated: YYYY-MM-DD\n"
    "- Baseline: <branch and commit, or unavailable>\n- Related issue / ADR / limitation: <references or none>\n\n"
)
SECTIONS = """## Objective and acceptance criteria
## Scope and non-goals
## Current behavior and evidence
## Proposed approach and decisions
## Approval record
## Execution milestones
## Verification matrix
## Risks and open questions
## Progress and decision log
## Handoff
## Closure
"""


@pytest.fixture
def valid_tree(tmp_path: Path) -> Path:
    files = dict.fromkeys(validate_ai.REQUIRED, "# Required document\n")
    files.update(
        {
            TEMPLATE: TEMPLATE_BODY + SECTIONS,
            PLAN: PLAN_BODY + SECTIONS,
            ".agents/skills/example/SKILL.md": "---\nname: example\ndescription: Example skill\n---\n",
            ".codex/agents/example.toml": 'name = "example"\ndescription = "Demo"\ndeveloper_instructions = "Read"\n',
        }
    )
    (tmp_path / "docs/plans/completed").mkdir(parents=True)
    for relative, content in files.items():
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    assert validate_ai.validate(tmp_path) == []
    return tmp_path


@pytest.mark.parametrize(
    ("relative", "content", "error"),
    [
        (".agents/skills/example/SKILL.md", "---\nname: other\ndescription: Example\n---\n", "mismatched"),
        (".codex/agents/example.toml", 'name = "example"\n', "required text field"),
        ("docs/plans/active/second.md", PLAN_BODY.replace("ID: X", "ID: X  ") + SECTIONS, "duplicate task ID"),
        (PLAN, PLAN_BODY.replace("In progress", "Completed") + SECTIONS, "lifecycle directory"),
        (PLAN, PLAN_BODY, "missing sections"),
        ("docs/decisions/ADR-9999-probe.md", "## Context\n", "missing ADR status"),
        ("docs/index.md", "[broken](missing.md)\n", "invalid local link"),
        ("docs/index.md", "[outside](../../outside.md)\n", "invalid local link"),
    ],
)
def test_invalid_document_in_valid_tree(valid_tree: Path, relative: str, content: str, error: str) -> None:
    (valid_tree / relative).write_text(content, encoding="utf-8")
    errors = validate_ai.validate(valid_tree)
    assert len(errors) == 1
    assert error in errors[0]


@pytest.mark.parametrize("fence", ["~~~", "```"])
def test_longer_fence_close_ignores_example_but_checks_following_link(valid_tree: Path, fence: str) -> None:
    index = valid_tree / "docs/index.md"
    example = f"{fence}markdown\n[example](missing.md)\n{fence + fence[0]}\n"
    index.write_text(example + "[plans](plans/README.md)\n", encoding="utf-8")
    assert validate_ai.validate(valid_tree) == []
    index.write_text(example + "[broken](actual-missing.md)\n", encoding="utf-8")
    errors = validate_ai.validate(valid_tree)
    assert len(errors) == 1
    assert "invalid local link actual-missing.md" in errors[0]


def test_one_character_adr_status(valid_tree: Path) -> None:
    (valid_tree / "docs/decisions/ADR-9999-probe.md").write_text("Status: X\n\n## Context\n", encoding="utf-8")
    assert validate_ai.validate(valid_tree) == []


def test_fenced_template_heading_is_an_example(valid_tree: Path) -> None:
    template = valid_tree / TEMPLATE
    template.write_text(TEMPLATE_BODY + SECTIONS + "\n~~~markdown\n## Example\n~~~\n", encoding="utf-8")
    assert validate_ai.validate(valid_tree) == []


@pytest.mark.parametrize("field", ["Task ID", "Status"])
def test_empty_duplicate_plan_field(valid_tree: Path, field: str) -> None:
    plan = valid_tree / PLAN
    plan.write_text(f"{plan.read_text(encoding='utf-8')}\n- {field}: \n", encoding="utf-8")
    errors = validate_ai.validate(valid_tree)
    assert len(errors) == 1
    assert f"duplicate plan field: {field}" in errors[0]


@pytest.mark.parametrize("relative", validate_ai.REQUIRED_INSTRUCTIONS)
def test_required_instructions_reject_whitespace_and_missing_file(valid_tree: Path, relative: str) -> None:
    instructions = valid_tree / relative
    instructions.write_text(" \n\t", encoding="utf-8-sig")
    assert validate_ai.validate(valid_tree) == [f"{relative}: empty required instructions"]
    instructions.unlink()
    assert validate_ai.validate(valid_tree) == [f"{relative}: missing required file"]


@pytest.mark.parametrize(("content", "valid"), [("[agents]\nmax = 3\n", True), ("[agents\n", False)])
def test_optional_project_config(valid_tree: Path, content: str, valid: bool) -> None:
    (valid_tree / ".codex/config.toml").write_text(content, encoding="utf-8")
    assert validate_ai.validate(valid_tree) == ([] if valid else [".codex/config.toml: cannot read valid TOML"])


@pytest.mark.parametrize("relative", [PLAN, TEMPLATE])
@pytest.mark.parametrize("field", validate_ai.PLAN_FIELDS)
@pytest.mark.parametrize("empty", [False, True])
def test_required_plan_field(valid_tree: Path, relative: str, field: str, empty: bool) -> None:
    path = valid_tree / relative
    original = path.read_text(encoding="utf-8").splitlines(keepends=True)
    prefix = f"- {field}:"
    path.write_text("".join((f"{prefix}  \n" if empty else "") if x.startswith(prefix) else x for x in original))
    errors = validate_ai.validate(valid_tree)
    assert len(errors) == 1
    assert f"plan field: {field}" in errors[0]


def test_plan_and_template_cannot_omit_same_required_section(valid_tree: Path) -> None:
    for relative, metadata in ((PLAN, PLAN_BODY), (TEMPLATE, TEMPLATE_BODY)):
        (valid_tree / relative).write_text(metadata + SECTIONS.replace("## Closure\n", ""), encoding="utf-8")
    errors = validate_ai.validate(valid_tree)
    assert len(errors) == 2
    assert all("missing sections: Closure" in error for error in errors)


def test_plans_follow_additional_template_sections(valid_tree: Path) -> None:
    (valid_tree / TEMPLATE).write_text(TEMPLATE_BODY + SECTIONS + "## Extra\n", encoding="utf-8")
    errors = validate_ai.validate(valid_tree)
    assert len(errors) == 1
    assert "missing sections: Extra" in errors[0]


@pytest.mark.parametrize("status", ["Draft", "In progress", "Completed", "Cancelled"])
def test_plan_accepts_explicit_absence_where_applicable(valid_tree: Path, status: str) -> None:
    plan = valid_tree / PLAN
    if status in {"Completed", "Cancelled"}:
        plan = plan.rename(valid_tree / "docs/plans/completed/task.md")
    plan.write_text(PLAN_BODY.replace("In progress", status) + SECTIONS, encoding="utf-8")
    assert validate_ai.validate(valid_tree) == []


@pytest.mark.parametrize(
    ("original", "replacement"),
    [
        ("Task ID: X", "Task ID: <stable ID>"),
        ("Task ID: X", "Task ID: <stable ID> # pending"),
        ("Task ID: X", "Task ID: N/A"),
        ("Created / updated: 2026-12-09", "Created / updated: YYYY-MM-DD"),
        ("Created / updated: 2026-12-09", "Created / updated: N/A"),
        ("Baseline: unavailable", "Baseline: <branch and commit, or unavailable>"),
        ("Related issue / ADR / limitation: N/A", "Related issue / ADR / limitation: <references or none>"),
    ],
)
def test_concrete_plan_rejects_template_placeholders(valid_tree: Path, original: str, replacement: str) -> None:
    (valid_tree / PLAN).write_text(PLAN_BODY.replace(original, replacement) + SECTIONS, encoding="utf-8")
    assert len(validate_ai.validate(valid_tree)) == 1


def test_skill_metadata() -> None:
    assert validate_ai.skill_metadata("---\nname: example\ndescription: Example skill\n---\n")["name"] == "example"


@pytest.mark.parametrize("metadata", ["name: x\nname: y", "name: x\ndescription: [a, b]", "name: x"])
def test_invalid_metadata(metadata: str) -> None:
    with pytest.raises(ValueError):
        validate_ai.skill_metadata(f"---\n{metadata}\n---\n")


def test_missing_files(tmp_path: Path) -> None:
    assert any("AGENTS.md: missing" in error for error in validate_ai.validate(tmp_path))


def test_broken_link_and_plan_status(tmp_path: Path) -> None:
    folder = tmp_path / "docs/plans/active"
    folder.mkdir(parents=True)
    (folder / "task.md").write_text("- Task ID: X\n- Status: Completed\n[missing](missing.md)\n", encoding="utf-8")
    errors = validate_ai.validate(tmp_path)
    assert any("invalid status" in error for error in errors)
    assert any("invalid local link" in error for error in errors)


def test_invalid_agent(tmp_path: Path) -> None:
    folder = tmp_path / ".codex/agents"
    folder.mkdir(parents=True)
    (folder / "config.toml").write_text("[agents]\n", encoding="utf-8")
    assert any("required text field" in error for error in validate_ai.validate(tmp_path))
