---
name: releasing-datavault4dbt
description: Prepares a datavault4dbt release for maintainers - collecting merged PRs since the last tag, choosing the semantic version, bumping the version field in dbt_project.yml, checking "Available from" notes in the docs, and drafting grouped release notes with a breaking-changes section. Use when working in the datavault4dbt source repository and a maintainer asks to prepare, draft or check a release. Not for upgrading datavault4dbt in a user's project.
metadata:
  author: scalefree
  audience: maintainers
---

# Preparing a release

Releases are GitHub releases on a tag `vX.Y.Z` created from `main`. dbt Hub picks up new tags
automatically and serves the GitHub archive of the tag. The tag also triggers the docs sync to the website.
Creating a tag or release is visible to every user: **prepare everything, then let the maintainer create
the tag and publish** (or do it only after explicit confirmation).

## 1. Collect the changes

```bash
LAST=$(git describe --tags --abbrev=0 origin/main)
git log --oneline "$LAST"..origin/main
gh pr list --state merged --base main --search "merged:>$(git log -1 --format=%cs "$LAST")" --json number,title,author --limit 100
```

## 2. Choose the version

| Since the last tag | Bump | Example |
|---|---|---|
| Any breaking change (changed default, removed or renamed parameter or variable, changed hash values or column types that need a full refresh) | major | v2.0.0 |
| New parameter, variable, macro or adapter | minor | v2.2.0 (`hashdiff_use_rtrim`), v2.4.0 (`overwrite_src_cols`) |
| Only fixes and docs | patch | v2.1.2 |

## 3. Bump `dbt_project.yml`

`version:` is not used by dbt Hub (it reads tags) and has no effect since dbt 1.5, but it must exist for
dbt <= 1.4 and it is what users see in `dbt_packages/datavault4dbt/dbt_project.yml` when they report a
bug. Set it to the new version in a small PR before tagging:

`chore(release): bump version to X.Y.Z`

## 4. Check the docs

```bash
grep -rn "Available from\|Since v" docs/ | grep -v "v[01]\."
```

Every "Available from vX.Y.Z" for a change in this release must name this version. Fix guesses that
assumed another number in the same chore PR.

## 5. Draft the release notes

Start from GitHub's generated notes (they list PR titles, which is why titles must read as release notes)
and group them:

```markdown
## What's Changed

### Breaking changes
* <what changes for existing users, and what they must do> (#n)

### New Features
* feat(...): ... by @author in #n

### Fixes & docs
* fix(...): ... by @author in #n
```

- Breaking changes get a short migration note (for example "rebuild affected tables with `--full-refresh`"
  or "set `datavault4dbt.<var>` to keep the old behavior").
- Mention new global variables by name; users have to copy them into their `dbt_project.yml`.
- Keep the "New Contributors" and "Full Changelog" parts.

## 6. Hand over

Give the maintainer: version, notes draft, the chore PR link, and the commands:

```bash
gh release create vX.Y.Z --target main --title "vX.Y.Z" --notes-file notes.md
```

After the release, open follow-up issues in the user-facing agent skills repository for new variables,
parameters or adapters if they are not tracked yet.
