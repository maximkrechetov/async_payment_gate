"""Validate repository AI metadata using a documented, restricted format."""

import re
import sys
import tomllib
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
SLUG = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
REQUIRED_INSTRUCTIONS = (
    "AGENTS.md",
    "app/services/AGENTS.md",
    "app/broker/AGENTS.md",
    "alembic/AGENTS.md",
    "tests/AGENTS.md",
)
PLAN_TEMPLATE = "docs/plans/PLAN-TEMPLATE.md"
PROJECT_CONFIG = ".codex/config.toml"
REQUIRED = (
    *REQUIRED_INSTRUCTIONS,
    "docs/index.md",
    "docs/plans/README.md",
    PLAN_TEMPLATE,
    "docs/decisions/ADR-TEMPLATE.md",
    "docs/workflows/README.md",
    "docs/workflows/feature-development.md",
    "docs/workflows/bug-fixing.md",
    "docs/workflows/refactoring.md",
    "docs/workflows/architecture-change.md",
    "docs/workflows/release.md",
)
PLAN_STATES = {"Draft", "Awaiting approval", "In progress", "In review", "Blocked", "Completed", "Cancelled"}
TERMINAL = {"Completed", "Cancelled"}
PLAN_FIELDS = ("Task ID", "Status", "Created / updated", "Baseline", "Related issue / ADR / limitation")
PLAN_SECTIONS = {
    "Objective and acceptance criteria",
    "Scope and non-goals",
    "Current behavior and evidence",
    "Proposed approach and decisions",
    "Approval record",
    "Execution milestones",
    "Verification matrix",
    "Risks and open questions",
    "Progress and decision log",
    "Handoff",
    "Closure",
}
PLAN_PLACEHOLDERS = {
    "Task ID": "<stable ID>",
    "Created / updated": "YYYY-MM-DD",
    "Baseline": "<branch and commit, or unavailable>",
    "Related issue / ADR / limitation": "<references or none>",
}
PLAN_ABSENCE_VALUES = {"n/a", "none", "unavailable", "not applicable"}
PLAN_OPTIONAL_CONTEXT = {"Baseline", "Related issue / ADR / limitation"}


def skill_metadata(text: str) -> dict[str, str]:
    """Accept only the existing single-line plain scalar metadata convention."""
    lines = text.splitlines()
    if not lines or lines[0] != "---" or "---" not in lines[1:]:
        raise ValueError("Missing frontmatter delimiters")
    fields: dict[str, str] = {}
    for line in lines[1 : lines.index("---", 1)]:
        match = re.fullmatch(r"(name|description): +(.+)", line)
        if not match:
            raise ValueError("Expected single-line name or description")
        key, value = match.groups()
        value = value.strip()
        if key in fields or not value or value[0] in "!&*{}[]|>@`\"'%,?#:-" or re.search(r":\s|\s#|\t", value):
            raise ValueError("Duplicate, empty or unsupported YAML scalar")
        if value.lower() in {"true", "false", "null", "yes", "no", "on", "off", "~"} or re.fullmatch(r"[0-9.]+", value):
            raise ValueError("Metadata must be text")
        fields[key] = value
    if fields.keys() != {"name", "description"}:
        raise ValueError("Expected name and description")
    return fields


def markdown_body(text: str) -> str:
    body: list[str] = []
    fence = ""
    for line in text.splitlines(keepends=True):
        if fence:
            if re.fullmatch(rf" {{0,3}}{fence[0]}{{{len(fence)},}}[ \t]*", line.rstrip("\r\n")):
                fence = ""
        else:
            opening = re.match(r"^ {0,3}(`{3,}|~{3,})(.*)", line)
            if opening and (opening[1][0] == "~" or "`" not in opening[2]):
                fence = opening[1]
            else:
                body.append(line)
    return "".join(body)


def plan_metadata(body: str, *, is_template: bool) -> tuple[dict[str, str], list[str]]:
    values: dict[str, str] = {}
    errors: list[str] = []
    for field in PLAN_FIELDS:
        matches = re.findall(rf"^- {re.escape(field)}:[ \t]*(.*)$", body, re.M)
        value = matches[0].strip() if len(matches) == 1 else ""
        placeholder = PLAN_PLACEHOLDERS.get(field)
        if not value:
            errors.append(f"missing, empty or duplicate plan field: {field}")
        elif is_template and value == placeholder:
            values[field] = value
        elif value == placeholder or value.startswith("<"):
            errors.append(f"invalid plan placeholder: {field}")
        elif value.casefold() in PLAN_ABSENCE_VALUES and field not in PLAN_OPTIONAL_CONTEXT:
            errors.append(f"invalid plan absence value: {field}")
        else:
            values[field] = value
    return values, errors


def validate(root: Path) -> list[str]:
    errors: list[str] = []
    for name in REQUIRED:
        if not (root / name).is_file():
            errors.append(f"{name}: missing required file")
        elif name in REQUIRED_INSTRUCTIONS:
            try:
                if not (root / name).read_text(encoding="utf-8-sig").strip():
                    errors.append(f"{name}: empty required instructions")
            except (OSError, ValueError):
                errors.append(f"{name}: unable to read required instructions")
    project_config = root / PROJECT_CONFIG
    if project_config.exists() or project_config.is_symlink():
        try:
            with project_config.open("rb") as stream:
                tomllib.load(stream)
        except (OSError, ValueError):
            errors.append(f"{PROJECT_CONFIG}: cannot read valid TOML")
    for folder in ("docs/plans/active", "docs/plans/completed"):
        if not (root / folder).is_dir():
            errors.append(f"{folder}: missing directory")
    skills = sorted(root.glob(".agents/skills/*/SKILL.md"))
    agents = sorted(root.glob(".codex/agents/*.toml"))
    if not skills or not agents:
        errors.append("Missing skills or agent definitions")
    for skill_dir in (root / ".agents/skills").glob("*"):
        if skill_dir.is_dir() and not (skill_dir / "SKILL.md").is_file():
            errors.append(f"{skill_dir.relative_to(root)}: missing SKILL.md")
    for paths, kind in ((skills, "skill"), (agents, "agent")):
        seen: set[str] = set()
        for path in paths:
            try:
                fields: dict[str, Any]
                required: tuple[str, ...]
                if kind == "skill":
                    fields = skill_metadata(path.read_text(encoding="utf-8"))
                    expected = path.parent.name
                    required = ("name", "description")
                else:
                    fields = tomllib.loads(path.read_text(encoding="utf-8"))
                    expected = path.stem
                    required = ("name", "description", "developer_instructions")
                if any(not isinstance(fields.get(k), str) or not fields[k].strip() for k in required):
                    raise ValueError("Missing or empty required text field")
                name = fields["name"]
                if not SLUG.fullmatch(name) or name != expected or name in seen:
                    raise ValueError("Invalid, mismatched or duplicate name")
                seen.add(name)
            except (OSError, ValueError) as exc:
                errors.append(f"{path.relative_to(root)}: {exc}")
    template = root / PLAN_TEMPLATE
    required_plan_sections = PLAN_SECTIONS
    if template.is_file():
        template_body = markdown_body(template.read_text(encoding="utf-8"))
        required_plan_sections = PLAN_SECTIONS | set(re.findall(r"^## (.+)$", template_body, re.M))
    ids: set[str] = set()
    docs = sorted((root / "docs").rglob("*.md"))
    for path in docs:
        rel = path.relative_to(root)
        try:
            body = markdown_body(path.read_text(encoding="utf-8"))
            is_template = path == template
            is_plan = path.parent.name in {"active", "completed"} and path.parent.parent == template.parent
            if is_template or is_plan:
                metadata, issues = plan_metadata(body, is_template=is_template)
                errors.extend(f"{rel}: {issue}" for issue in issues)
                status = metadata.get("Status")
                if status is not None:
                    if is_template and status != "Draft":
                        errors.append(f"{rel}: plan template status must be Draft")
                    elif is_plan and (
                        status not in PLAN_STATES or (status in TERMINAL) != (path.parent.name == "completed")
                    ):
                        errors.append(f"{rel}: invalid status or lifecycle directory")
                if is_plan and (task_id := metadata.get("Task ID")) is not None:
                    if task_id in ids:
                        errors.append(f"{rel}: duplicate task ID")
                    ids.add(task_id)
                missing = required_plan_sections - set(re.findall(r"^## (.+)$", body, re.M))
                if missing:
                    errors.append(f"{rel}: missing sections: {', '.join(sorted(missing))}")
            if (
                path.parent == root / "docs/decisions"
                and re.fullmatch(r"ADR-\d+-.+\.md", path.name)
                and (not re.search(r"^Status: \S.*$", body, re.M) or not re.search(r"^## .+$", body, re.M))
            ):
                errors.append(f"{rel}: missing ADR status or sections")
            body = re.sub(r"`[^`\n]+`", "", body)
            for target in re.findall(r"\[[^\]\n]+\]\(([^\s()]+)\)", body):
                url = urlsplit(target)
                if url.scheme or url.netloc or not url.path:
                    continue
                dest = (path.parent / unquote(url.path)).resolve()
                if not dest.is_relative_to(root.resolve()) or not dest.exists():
                    errors.append(f"{rel}: invalid local link {target}")
        except (OSError, ValueError) as exc:
            errors.append(f"{rel}: {exc}")
    return errors


def main() -> int:
    try:
        errors = validate(ROOT)
    except (OSError, ValueError) as exc:
        print(f"Validation could not complete: {exc}", file=sys.stderr)
        return 2
    for error in errors:
        print(error)
    print(f"AI validation: {len(errors)} issue(s)")
    return int(bool(errors))


if __name__ == "__main__":
    raise SystemExit(main())
