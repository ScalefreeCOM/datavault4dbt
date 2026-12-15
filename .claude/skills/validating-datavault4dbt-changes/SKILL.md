---
name: validating-datavault4dbt-changes
description: Validates a change to the datavault4dbt package source before commit or PR - runs the bundled static checker (adapter parity, signature vs .yml, dispatch coverage, Fusion-valid yml types, file and macro naming, docs blocks, adapter-keyed variables, docs links), compiles in a sandbox project, and walks the golden-rules checklist. Use when working in the datavault4dbt source repository and you are about to commit, push or open a pull request, or after addressing review comments. Not for testing a user's Data Vault models.
metadata:
  author: scalefree
  audience: contributors
---

# Validating a change

Run all three steps. Report what you ran and what you could not run; never claim an adapter works
without having run it.

## 1. Static checks

```bash
python3 .claude/skills/validating-datavault4dbt-changes/scripts/check_package.py            # changes vs origin/main
python3 .claude/skills/validating-datavault4dbt-changes/scripts/check_package.py --base upstream/main   # forks
python3 .claude/skills/validating-datavault4dbt-changes/scripts/check_package.py --all      # whole package, backlog as INFO
```

Needs Python 3.8+ and PyYAML (installed with dbt-core). It compares committed, staged, unstaged and
untracked changes against the merge base. Exit code 1 means at least one ERROR.

| Check | Level | Fix |
|---|---|---|
| `signature` | ERROR | Implementation or dispatch call does not match the front-end signature: add the parameter everywhere |
| `yml-args` | ERROR | `.yml` `arguments` differ from the signature: update the `.yml` |
| `yml-type` | ERROR | Type not accepted by dbt/Fusion: use `string`, `bool`, `integer`, `any`, `relation`, `column`, `list[...]`, `dict[...]` |
| `yml-coverage` | ERROR | New macro without `.yml` entry: add one in the `.yml` of its folder |
| `yml` | ERROR | `.yml` entry without macro, or documented twice |
| `dispatch` | ERROR | Dispatched macro with neither `default__` nor a variant for every adapter |
| `naming` | ERROR / WARN | Adapter file must hold one macro `<adapter>__<file>`; new helpers belong in their own file |
| `docs-block` | ERROR | Jinja outside `{% raw %}` in a `.md` docs block, or `doc('x')` without a block |
| `parity` | WARN | Same file changed for some adapters only, or one `<adapter>__x` variant changed but not its siblings: apply the change or justify it in the PR |
| `premium` | WARN | Premium package call does not pass the same parameters as the dispatch call |
| `vars` | WARN | Adapter-keyed variable in `dbt_project.yml` misses adapter keys |
| `prefix` | WARN | Package macro called without `datavault4dbt.` |
| `docs` | WARN | `sidebar_position` differs from the file prefix, or a relative link does not resolve |

A WARN is not automatically wrong, but every remaining WARN needs a sentence in the PR description.

## 2. Compile

In a sandbox dbt project that installs this clone with `packages.yml` -> `- local: <path>` (or in the
repository root, where `models/` and `packages.yml` are git-ignored and the profile is `datavault4dbt`):

1. Write the smallest model that exercises the change (and one that does not use the new option).
2. `dbt compile -s <model>` on `main` and on your branch; diff `target/compiled/`.
3. With default settings the SQL must be identical unless the change is meant to alter it.
4. If you can, `dbt build` a full refresh and an incremental run on each changed adapter.

Do not read or print `profiles.yml` or other credential files.

## 3. Checklist

- [ ] Every adapter with the same logic changed, or the PR says why not
- [ ] Front end, implementations, premium call and dispatch call agree on parameters
- [ ] `.yml`, `.md` docs block and `docs/` page updated, "Available from vX.Y.Z" for new options
- [ ] Defaults unchanged, or the PR has a "Breaking change" section with migration steps
- [ ] New global variables have all adapter keys and a docs row
- [ ] No commented-out code, unused variables, debug output or unrelated reformatting
- [ ] No client data, credentials, internal hostnames or private links
- [ ] `git diff --check` is clean (no trailing whitespace, no CRLF)
