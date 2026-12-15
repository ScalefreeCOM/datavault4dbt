---
name: opening-datavault4dbt-pull-requests
description: Prepares and opens a pull request against the datavault4dbt package repository following its conventions - overlap check, branch naming, conventional title that becomes the release note, PR body with problem, root cause, per-adapter changes, compatibility and honest testing evidence, draft status, and answering review comments. Use when working in the datavault4dbt source repository and a change is ready to be pushed, a PR is to be opened or updated, or review comments need answers. Not for PRs in other repositories.
metadata:
  author: scalefree
  audience: contributors
---

# Opening a pull request

The repository squash-merges. **The PR title becomes the commit on `main` and the line in the release
notes**, and the PR body is the only record of why the change was made. Good examples are summarised in
[references/pr-examples.md](references/pr-examples.md).

Ask the user before you push or open the PR. Never push to `main`, never merge, never add labels.

## 1. Before you push

- Search for overlapping work: `gh pr list --state open --search "<macro or keyword>"` and
  `gh issue list --search "<keyword>"`. If another PR touches the same files, say so in the body
  ("Related: #N, no file overlap, can be merged in any order"), or coordinate first.
- Rebase on current `main`; run the `validating-datavault4dbt-changes` skill.
- Branch name: `<type>/<issue>-<short-slug>`, e.g. `fix/512-snowflake-string-to-timestamp`.
- Commits: conventional style (`fix(snowflake): ...`). They are squashed, so a few clear commits beat many
  "Update hub.sql" commits.

## 2. Title

`<type>(<scope>): <imperative summary>`, lower case after the colon, no issue number, no trailing period.

| Type | Use for |
|---|---|
| `fix` | wrong SQL, errors, wrong defaults on some adapter |
| `feat` | new parameter, variable, macro or adapter |
| `docs` | changes only under `docs/`, `.md`, `.yml` descriptions, README |
| `refactor` | no behavior change |
| `chore` | repository tooling, CI, release housekeeping |

Scope: the adapter (`exasol`, `fabric/sqlserver`) or the area (`hash`, `stage`, `pit`, `eff_sat`,
`control_snap_v0`, `rehashing`, `docs`). Read it as a release note: "fix(exasol): type the NULLs of the
disappeared hashkeys in eff_sat_v0" says what users get; "added subquery logic" does not.

## 3. Body

Follow `.github/pull_request_template.md` and delete the HTML comments. Content that reviewers look for:

- **Problem:** what fails, with the exact error message or wrong output, and on which adapters.
- **Root cause:** where in the code and why (file and macro names).
- **Change:** what you changed. If several adapters change differently, a table
  `| Adapter | Change | Result |`. List adapters that need no change and why.
- **Compatibility:** "Compiled SQL with default settings is unchanged" (and how you know), or a
  "Breaking change" note with what existing tables or users must do.
- **Out of scope:** related problems you noticed but did not fix, with issue links.
- **Links:** `Fixes #<n>` exactly (not `Fixes #(<n>)`), related PRs. No links to private repositories or
  trackers: the repository is public.
- **Testing:** what you ran, on which adapter, dbt and adapter versions, with before/after evidence
  (error vs. PASS counts, compiled SQL diff). Mark what is not verified. "To be verified by CI" alone is
  not testing.
- New parameters: say so explicitly so a maintainer can align the premium package and the user-facing
  agent skills repository.

## 4. Open

```bash
gh pr create --draft --base main --title "<title>" --body-file <file>
```

Then tell the user the PR URL. A maintainer decides about the `testing` label, which runs the integration
tests on all adapters; check the bot's result for the adapters you changed. A failure that also fails on
`main` is not caused by your PR; say so with a link to a `main` run.

## 5. Review comments

Answer every comment, human or Copilot, in its thread:

- "Fixed in `<short sha>`." when you changed the code
- "Not changing this because <reason / evidence>." when you disagree

Push fixes as new commits (no force-push after review started, unless asked). Resolve threads only when
the reviewer agrees or the fix is obvious.

## Common mistakes

| Mistake | Correct |
|---|---|
| Template left with `Fixes #(issue)` and empty "Tests you ran" | Fill or delete every section |
| `fix: update hub.sql` | `fix(hub): <what users get>` |
| Head branch `main` or `patch-1` from a fork | A topic branch |
| Several unrelated fixes in one PR | One topic per PR |
| Linking an internal ticket | Describe the context in the PR itself |
