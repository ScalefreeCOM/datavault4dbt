---
name: reviewing-datavault4dbt-changes
description: Reviews a diff or pull request against the datavault4dbt package conventions - adapter parity, signature and .yml consistency, premium package call, backward compatible defaults, Fusion compatibility, unit-test safety, docs completeness, clutter, PR title and description quality - and reports findings ranked by severity. Use when working in the datavault4dbt source repository and asked to review a PR, a branch or local changes to macros or docs. Not for reviewing a user's Data Vault models.
metadata:
  author: scalefree
  audience: contributors
---

# Reviewing a change

The checks below are the review comments maintainers have written most often. Report only verified
findings; quote file and line.

## 1. Get the change

```bash
gh pr view <n> --json title,body,files,baseRefName,headRefName     # for a PR
gh pr diff <n>
gh pr checkout <n>          # only if the user agrees; otherwise review the diff
git diff origin/main...HEAD # for a local branch
```

Run the static checker on the checked-out change:
`python3 .claude/skills/validating-datavault4dbt-changes/scripts/check_package.py`.

## 2. Check, in this order

1. **Correctness on the touched adapters.** Read each changed implementation completely in its context
   (the CTE chain, incremental branch, ghost records). Does the SQL work for the dialect? Is the Jinja
   whitespace control producing valid SQL?
2. **Parity.** Same logic in other adapters or code families (`databricks`/`fabricspark`,
   `fabric`/`sqlserver`/`synapse`, `postgres`/`redshift`) left unchanged without explanation? Does the PR
   claim adapters that are not in the diff?
3. **Signatures.** Front end, `*_description`, parser call, premium call, dispatch call, every
   implementation and `.yml` arguments agree (the checker's `signature`, `yml-args`, `premium`).
4. **Compatibility.** Defaults keep the previous output? Renamed or reordered parameters or variables?
   Hashing changes that alter stored values? If yes, is it declared as breaking with migration steps?
5. **Fusion and unit tests.** Valid `.yml` types, static-analysis block kept, `this` handled as `none`
   and string where `is_incremental()` logic reads the target.
6. **Docs.** `docs/` page, `.md` docs block, `.yml` descriptions, global variables page, README (adapter
   list), "Available from" versions.
7. **Hygiene.** Commented-out code, unused variables, stale comments, debug logs, unrelated
   reformatting, tabs, CRLF, client data or private links.
8. **PR text.** Measure it against "What reviewers here look for" in the
   `opening-datavault4dbt-pull-requests` skill: title works as a release note line, the description matches
   the diff, `Fixes #n` links, the testing section says what was really run and what was not.

## 3. Report

Rank findings: **blocking** (wrong SQL, missing adapter, breaking change not declared, failed checker
ERROR), **should fix** (missing docs, parity WARN without explanation, premium call), **nit** (style).
For each: file:line, what is wrong, a concrete failure scenario, and the suggested fix. Then a short
summary and, if all is fine, say so plainly.

Post comments on GitHub only when the user asks for it.
