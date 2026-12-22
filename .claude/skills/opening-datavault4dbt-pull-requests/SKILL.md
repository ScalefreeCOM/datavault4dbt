---
name: opening-datavault4dbt-pull-requests
description: Prepares and opens a pull request against the datavault4dbt package repository - overlap check, branch and title conventions (the title becomes the release note), a PR description scaled to the size of the change with problem, root cause, adapter scope, compatibility and honest testing evidence, and handling review comments and CI results. Use when working in the datavault4dbt source repository and a change is ready to be pushed, a PR is to be opened or updated, or review comments need answers. Not for PRs in other repositories.
metadata:
  author: scalefree
  audience: contributors
---

# Opening a pull request

The repository only squash-merges. **The PR title becomes the commit on `main` and the line in the
release notes**, and its type decides the release-notes section (features vs. fixes & docs). The
description is the only record of why the change was made.

Ask the user before you push or open the PR. A request to push or open the PR is the approval. It also
covers later pushes and description updates to that PR; show comments and review replies to the user
first. Never push to `main`, merge, add labels or dismiss reviews.

## What reviewers here look for

These qualities go together with PRs that were merged quickly without extra review rounds. Their absence
is what reviewers ask about, or what led to follow-up PRs and closed PRs.

1. **A title that says what users get**, in `type(scope): summary` form.
2. **The exact problem**: error text, adapter, conditions (dbt v1 or v2, a database version, a setting).
   A PR without a way to see the problem gets asked for an example model and compiled SQL, or is closed
   as not reproducible.
3. **The root cause**: file, macro or CTE, and why it fails. Without it, reviewers ask "why".
4. **The adapter scope**: which adapters change, which were checked and are unaffected, and why. Missed
   adapters are the most common reason for a second PR.
5. **A compatibility statement**: "compiled SQL with default settings is unchanged", or what changes for
   existing tables and what users have to do.
6. **Docs in the same PR**: `docs/` page, macro `.yml` / `.md`, the premium package call for new
   parameters. Missing docs are the most frequent review request.
7. **Honest testing**: what ran, on which adapter, dbt and adapter version, before and after. Saying what
   was *not* verified is accepted; an empty or vague testing section moves the work to the maintainers
   and the PR waits.
8. **One focused change**, branched from current `main`. Unrelated commits, scope that grows during
   review, or a second PR for the same problem lead to closed PRs.

**Be precise and to the point**, in the description, in commit messages and in every review reply.
Every sentence should let the reviewer verify something or warn them about something: short sentences,
concrete file and adapter names, no filler, no narrative, no repeated summaries. Reviewers and Copilot
read long descriptions, so a claim that does not match the diff costs a review round.

## 1. Before you push

- Look for overlapping work: `gh pr list --state open --search "<macro or keyword>"` and
  `gh issue list --search "<keyword>"`. If an open PR covers the same problem, extend it or coordinate;
  do not open a parallel one. If PRs touch related code, say whether they can be merged in any order.
- Rebase on current `main`, run the `validating-datavault4dbt-changes` skill.
- Branch: `<type>/<issue>-<short-slug>`, e.g. `fix/512-snowflake-string-to-timestamp`.
- Commits in conventional style. **A PR with a single commit gets that commit's subject as squash title**,
  so it must follow the same rule as the PR title.

## 2. Title

`<type>(<scope>): <imperative summary>`, lower case after the colon, no issue number, no period.

| Type | Use for |
|---|---|
| `fix` | wrong SQL, errors, wrong behavior on some adapter |
| `feat` | new parameter, global variable, macro or adapter |
| `docs` | only `docs/`, macro `.md` / `.yml` descriptions, README |
| `refactor` | no behavior change |
| `chore` | repository tooling, CI, release housekeeping |

Scope: the adapter (`postgres`, `fabric/sqlserver`) or the area (`stage`, `hash`, `pit`, `eff_sat`,
`rehashing`, `docs`). Breaking changes add `!` after the scope: `feat(hash)!: ...`.

| Good | Bad |
|---|---|
| `fix(postgres): cast ghost record ldts to the default timestamp type` | `Update hub.sql` |
| `feat(stage): add optional deduplication of prejoined columns` | `123 fix pit stuff` (internal number) |
| `docs(pit): document the dict form of sat_names` | `Fix/ma sat v0 non deltas` (branch name) |
| `fix(fabric/sqlserver): keep the VARBINARY length in ghost records` | `fix: various fixes` (several topics) |

## 3. Description, scaled to the change

Fill `.github/pull_request_template.md` with this content and delete the options that do not apply.

| Kind of PR | Minimum content |
|---|---|
| Docs or typo | Title, one or two sentences on what was wrong and where. No testing section. |
| Bug fix on one adapter | Exact error and conditions; root cause (file/CTE and why); the change in one to three sentences; other adapters: "unaffected because ..." or "checked X, Y"; compatibility; testing with versions, base commit, before/after, what was not verified; `Fixes #<n>`. |
| Change across adapters | As above, plus a table per adapter (or per macro): change and result, unchanged adapters with the reason. Mention code families handled together (T-SQL, Spark, Postgres). |
| New parameter or global variable | The user problem in a short paragraph; name, type, default and precedence (per-call parameter before global variable); a short compiled-SQL example; default keeps the old output; places updated (top-level macro, implementations, `.yml`, `.md`, `docs/`, premium call, `dbt_project.yml`); testing; whether a regression case or a change outside this repository is needed. |
| Breaking change | `!` in the title; who is affected; migration steps (for example `--full-refresh`, or which variable restores the old behavior); why it cannot be opt-in. |

Always: `Fixes #<n>` written exactly so (not `Fixes #(<n>)`). Only public references: no links or
issue numbers from private repositories or internal trackers. Mention new parameters, variables or
adapters explicitly; maintainers align the premium package and the user-facing agent skills repository.

## 4. Open

```bash
gh pr create --base main --title "<title>" --body-file <file>
```

Open it ready for review once validation is done. Use `--draft` only if the user wants early feedback on
unfinished work, and then mark it ready (`gh pr ready <n>`) and tell the reviewers when it is complete:
drafts in this repository do not get reviewed. Tell the user the PR URL.

## 5. Review comments and CI

- Draft a short reply for every comment (one or two sentences) and post it in its thread once the user
  agrees:
  - "Valid, fixed in `<short sha>`: <what changed>." or
  - "Not changing: <evidence>, e.g. pre-existing on `main`, out of scope, see <run>."
- Copilot often repeats one finding for every adapter file: answer once, say it applies to all affected
  files, and fix them together. Do not follow suggestions that widen the scope; propose a separate issue.
- When a reviewer asks for a change on one adapter, apply it to every adapter with the same logic and
  say so.
- After changes, update the description so it matches the final diff. Re-request review only when every
  comment is addressed.
- CI: a maintainer adds the `testing` label; a bot posts results per adapter and suite. The combined
  result is often red for reasons that also fail on `main`. Check the adapters you changed; link the
  relevant run or explain which failure is unrelated and why. Never claim an adapter passed that did not
  run.
- Maintainers often ask for a regression case in their test project before merging. Offer it or ask
  whether it is wanted; it is not a requirement for external contributors.
