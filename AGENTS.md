# AGENTS.md

## Comments

**Avoid comments by default**; express _what_ via clear naming and decomposition. Allow comments only for _why_ or tooling in these 5 cases:

1. External behavior: Non-obvious third-party/platform quirks (e.g., `// Delay scrolling by 100ms for Safari bug`).
2. Tool directives: Linter/formatter/TS suppressions, ideally with reason (e.g., `// oxlint-disable-next-line`, `// @ts-expect-error <reason>`).
3. Public API specs: Doc comments defining external contracts (`/** ... */`).
4. Design/context links: Issue or RFC URLs explaining constraints.
5. Test structure: AAA markers (`// Arrange`, `// Act`, `// Assert`).

Never explain logic already obvious from code; refactor instead.

## Commit Messages

Write commit messages in **Japanese** using Conventional Commits: `<type>[(<scope>)]: <subject>` (English `<type>`/`<scope>`, Japanese `<subject>` and optional body).

- Types: `feat`, `fix`, `refactor`, `docs`, `test`, `style`, `perf`, `ci`, `chore`.
- Example: `feat: ユーザープロフィール編集画面を追加`
- Keep `<subject>` concise (~50 chars, no trailing `。`). Explain _why_ in the body only if needed. One logical change per commit.

## GitHub Monitoring

Monitor PR/CI state changes with `gh event listen`; **never poll** (`sleep` + `gh pr view`/`gh run view`/`gh run watch`/`gh api`).

```bash
gh event listen --resource "[https://github.com/OWNER/REPO/pull/NUMBER](https://github.com/OWNER/REPO/pull/NUMBER)" \
  --event com.github.pull_request.check_suite.status.changed.v1 --timeout 15m
```

- Events (`com.github.pull_request.*`): `check_suite.status.changed.v1`, `review.submitted.v1`, `state.changed.v1`, `head.changed.v1`, `merge_conflict.v1`.
- Rules: Always set `--timeout` (exit code `8` on timeout). It exits after the first event by default—use `--count` or `--follow` for multiple check suites. Check current PR/CI state around startup and after events, as pre-start events are missed and payloads are minimal.

