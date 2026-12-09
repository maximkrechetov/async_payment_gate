# Bug fixing

Primary skill: `bug-fixing`. See [workflow index](README.md) for shared rules.

## Stages and gates

1. Establish expected versus actual behavior and reproduce safely. Gate: distinguish a defect from an existing contract or known limitation.
2. Identify root cause and record evidence; use a plan for cross-component or multi-session fixes. Obtain approval for contract or architectural changes.
3. Add a failing regression test when feasible, then apply a focused fix. Record why a failing-before test was impossible if applicable.
4. Verify regression and neighboring behavior; independently review material fixes. Resolve findings and rerun affected checks.
5. Update affected documentation and known limitation status only with evidence. Close with root cause, actual results and remaining uncertainty.
