# Workflow index

Workflows define orchestration and gates, not implementation recipes. Follow applicable AGENTS.md and load only relevant skills from `.agents/skills/`. The main agent selects a workflow and owns integration; delegate only independent work with explicit file ownership. A workflow never grants approval or tool permissions.

- [Feature development](feature-development.md)
- [Bug fixing](bug-fixing.md)
- [Refactoring](refactoring.md)
- [Architecture change](architecture-change.md)
- [Release](release.md)

For complex or multi-session tasks use [persistent plans](../plans/README.md). For analysis-only work stop at the requested analysis or proposal; do not edit files. Use `code-change-verification` for actual checks and `docs-sync` for documentation impact. Independent review follows implementation; rerun affected checks after fixes. Report blocked checks and obtain explicit acceptance of exceptions before closure.
