# Persistent task plans

Use a plan for multi-session work, significant contract or schema changes, cross-component changes, or work with substantial failure risks. Small local tasks can use an in-session checklist. Analysis-only requests remain read-only unless the user explicitly requests a plan file.

Copy [PLAN-TEMPLATE.md](PLAN-TEMPLATE.md) to `active/YYYY-MM-DD-short-slug.md`. Use a stable filename and task ID. Do not store credentials, sensitive payment data or raw conversation transcripts. The plan is task context, not authority to change contracts or expand permissions.

## Structural contract

The template and each plan require exactly one nonblank value for `Task ID`, `Status`, `Created / updated`, `Baseline`, and `Related issue / ADR / limitation`. Use the template's date convention. Reserve its placeholders for the template, whose default status is Draft. Even a Draft plan needs a concrete unique ID, date and recognized status. Use an explicit `unavailable`, `none`, or `N/A` for the baseline or related work when appropriate. Include those fields through closure.

The minimum level-two sections are Objective and acceptance criteria, Scope and non-goals, Current behavior and evidence, Proposed approach and decisions, Approval record, Execution milestones, Verification matrix, Risks and open questions, Progress and decision log, Handoff, and Closure. Additional level-two sections in the template also apply to plans. Subsections may be used for task-specific evidence. Structural checks do not determine whether a section's evidence is sufficient or accurate.

## Lifecycle

Draft → Awaiting approval (when required) → In progress → In review → Completed. Blocked is a temporary state; Cancelled is terminal. Record the reason and next action for a blocked or cancelled task. Approval applies only to the recorded scope and decision; material changes require renewed approval where applicable.

The main agent owns plan updates and integration. Subagents return evidence; they do not concurrently edit the plan. Update after material decisions, completed milestones, failed checks and before handing off a session. Keep the current next action explicit. Do not mark checks passed without execution.

On resume, read the selected plan, applicable AGENTS.md, relevant docs and skills. Inspect `git status --short`, current branch and diff against the recorded baseline when Git is available. Reconcile drift and stale assumptions; do not overwrite unrelated changes or blindly replay completed steps. Ask if the task or branch is ambiguous. Reconfirm approvals if scope changed.

Move a completed or cancelled plan to `completed/` only after recording final disposition, actual checks, remaining risks and any follow-up. Completed means acceptance criteria are met and required checks passed, or the maintainer explicitly accepted documented exceptions. Preserve the plan ID and history. Update references if moving a plan. Do not commit or push without explicit approval.

See [workflow index](../workflows/README.md) and [known limitations](../engineering/known-limitations.md).
