# AI infrastructure validation

Run `uv run --locked python scripts/tasks.py validate-ai` from the repository root.
Both `check` and `check-all` include this read-only structural check. No Docker or new dependency is required.

## Repository conventions

- Required instruction files, workflow files and plan directories must exist. Each required `AGENTS.md` must contain non-whitespace text.
- Skills use a restricted frontmatter profile: exactly `name` and `description`, each a single-line unquoted plain text scalar. Names match their directory and use lowercase hyphen-separated identifiers. This is not a general YAML parser; valid YAML outside this profile is unsupported.
- Agent TOML must contain nonempty `name`, `description` and `developer_instructions` strings. Names match filenames and are unique. The optional session configuration `.codex/config.toml` must parse as TOML if present. Its settings are not checked against the Codex configuration schema.
- The template and plans have five required nonblank fields and eleven minimum level-two sections. The validator uses an explicit minimum independent of template edits and also requires any additional template headings in plans. See the [plan contract](../plans/README.md#structural-contract) for placeholders and lifecycle rules.
- Numbered ADRs require a status and a section. Historical observed ADRs remain valid.
- Simple inline relative Markdown link destinations under docs/ must exist within the repository. External URLs are not fetched. Anchors, reference links, complex destinations and arbitrary code-path mentions are not validated.

## Results and limitations

Exit 0 means no detected structural issues; exit 1 means issues found; exit 2 means validation could not complete. The runner records nonzero results as FAILED. This does not establish Codex discovery, semantic consistency, approval validity, completeness of plan content, or actual acceptance evidence. The validator does not enforce a fixed count of skills or agents. Use skill-maintenance, docs-sync and code-review for semantic review. Do not weaken validation to hide defects.

Structural validation does not judge the meaning of instruction text, date and baseline accuracy, adequacy of plan evidence, or the dependency graph between skills. Review those separately.
