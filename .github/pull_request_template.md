<!--
PR title: type(scope): summary, for example "fix(postgres): cast ghost record ldts to the default timestamp type".
PRs are squash-merged, so the title becomes the commit message and the line in the release notes.
With a single commit, its subject becomes the squash title: give it the same format.
Docs-only PRs: a good title and one or two sentences in "Description" are enough, delete the rest.
Delete these comments and sections that do not apply, and keep the description in sync with the final diff.
-->

## Description

<!-- Problem: what fails, with the exact error or wrong output, and on which adapters.
     Root cause: where in the code and why.
     Change: what this PR does. -->

Fixes #

<!-- Related PRs or issues, and anything noticed but deliberately left out of scope. -->

### Changes per adapter

<!-- Only when more than one adapter is affected; delete for single-adapter changes.
     List unchanged adapters and why they are unaffected. -->

| Adapter | Change |
|---------|--------|
|         |        |

### Compatibility

- [ ] With default settings, existing models compile to the same SQL as before
- [ ] Breaking change: <!-- what changes for existing users and what they have to do -->

## How has this been tested?

<!-- What you ran (compile, full refresh, incremental run, test project), on which adapters, and the result,
     for example before/after error and PASS counts. Name what you did not verify. -->

- datavault4dbt version: <!-- main @ <sha> + this PR -->
- dbt version: <!-- Core or Fusion, version -->
- Adapters and versions:
- Regression case or companion change outside this repository needed: <!-- yes / no / unsure -->

## Checklist

- [ ] All adapters with the same logic are changed, or the PR explains why not
- [ ] Macro signature, adapter implementations, premium package call and macro `.yml` arguments match
- [ ] Docs updated: `docs/` page, macro `.md` / `.yml`, "Available from vX.Y.Z" for new options
- [ ] New global variables are in `dbt_project.yml` with a key for every adapter, and on the global variables page
- [ ] `check_package.py` passes (see [CONTRIBUTING.md](https://github.com/ScalefreeCOM/datavault4dbt/blob/main/CONTRIBUTING.md)); remaining warnings are explained above
- [ ] No client data, credentials or links to private resources
