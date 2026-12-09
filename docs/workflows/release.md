# Release

Primary skill: `code-change-verification`. See [workflow index](README.md) for shared rules.

## Stages and gates

1. Identify release scope, target revision and intended environment; inspect Git status and existing release mechanisms. Do not invent a deployment pipeline or versioning policy.
2. Prepare a release checklist or persistent plan. Review compatibility, migrations, configuration, operational risks and recovery options. Do not assume downgrade is safe.
3. Run applicable checks against the intended revision, including real integration tests in isolated resources. Review outstanding findings and documentation. Gate: unresolved required checks block release unless explicitly accepted by the maintainer.
4. Prepare release notes, rollout and recovery instructions. Obtain explicit approval before commits, pushes, deployment, production access or destructive operations; separately agree on target and scope. No live action is implied by release preparation.
5. If authorized and supported, execute only agreed steps and record actual results. Otherwise hand off instructions. Post-release verification requires authorized access; report unverified outcomes and follow-up.
