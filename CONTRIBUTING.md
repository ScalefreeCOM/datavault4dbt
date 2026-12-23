## Contributing new features

## We'd love to hear from you

datavault4dbt is constantly evolving – we’re adding quality of life improvements and will be adding
new entities and supported databases regularly.
 
If you spot anything you’d like to bring to our attention, have a request for new features, have spotted an improvement we could make, 
or want to tell us about a typo or bug, then please don’t hesitate to let us know via [github](https://github.com/ScalefreeCOM/datavault4dbt/issues). 

We’d rather know you are making active use of this package than hearing nothing from all of you out there! 

Happy Data Vault modeling!

## Issue guidelines

### If it's a bug
We've tested the package rigorously, but if you think you've found a bug please provide the following 
at a minimum (or use the issue templates) so we can fix it as quickly as possible:

- The version of dbt being used
- The version of datavault4dbt being used.
- Steps to reproduce the issue
- Any error messages or dbt log files which can give more detail of the problem

### If it's a feature request, an idea, feedback or a general inquiry
We'd love to add new features to make this package even more useful for the community,
please feel free to submit ideas and thoughts!

You can contact datavault4dbt@scalefree.com anytime!

## Contributing code

The technical conventions of this repository (package layout, adapter dispatch, the rules every change
has to follow, testing) are described in [AGENTS.md](AGENTS.md). It is written for coding agents and
humans alike; please read its "Golden rules" before your first PR.

### Workflow

1. **Start from an issue.** For features and larger changes, open or comment on an issue first, so the
   scope can be agreed before you invest time.
2. **Branch** from the current `main` of your fork: `<type>/<issue>-<short-slug>`, for example
   `fix/512-snowflake-string-to-timestamp`.
3. **Change every affected adapter.** The package supports 12 adapters. A fix or feature goes into every
   adapter with the same logic; if an adapter is not affected, explain why in the PR.
4. **Keep everything together.** Macro code, the macro's `.yml` and `.md`, the page under `docs/` and new
   global variables in `dbt_project.yml` belong in the same PR.
5. **Keep defaults stable.** With default settings, existing projects must compile to the same SQL.
   Anything else is a breaking change and must be marked as such.
6. **Validate** before you push: run `dbt parse` in a dbt project that installs your clone via
   `packages.yml` -> `- local: <path>` (no database connection needed). If you have access to an adapter,
   also compile or build a small model there and compare the SQL with `main`. The checklist in
   [`.agents/skills/validating-datavault4dbt-changes/SKILL.md`](.agents/skills/validating-datavault4dbt-changes/SKILL.md)
   lists what reviewers look at.
7. **Open the PR** with a title in the form `type(scope): summary`, for example
   `fix(postgres): cast ghost record ldts to the default timestamp type`. PRs are squash-merged, so the
   title becomes the commit message and the line in the release notes. Fill in the PR template, including
   what you tested on which adapter.

### Testing and CI

There are no tests inside this repository. Maintainers run the integration test suite on all supported
adapters by adding the `testing` label to a PR; a bot posts the results as a comment. Contributors cannot
add the label themselves: just ask for a test run in the PR. Please describe your own checks (`dbt parse`,
compile or build on which adapter and version) in the PR.

### Using a coding agent

[AGENTS.md](AGENTS.md) is picked up automatically by most coding agents (Claude Code via
[CLAUDE.md](CLAUDE.md)). Task workflows for contributors, such as adding a macro parameter, validating a
change or opening a PR, live in [`.agents/skills/`](.agents/skills/). These skills are purely technical.
For help with *using* datavault4dbt and modeling in your own dbt project, use the
[datavault4dbt agent skills](https://github.com/ScalefreeCOM/datavault4dbt-agent-skills) instead; to
generate many standardized Data Vault models from metadata, have a look at
[TurboVault Engine](https://github.com/ScalefreeCOM/turbovault-engine).

`CLAUDE.md` and `.claude/skills` are symlinks to `AGENTS.md` and `.agents/skills`. On Windows, enable
Developer Mode and clone with `git clone -c core.symlinks=true <url>`; otherwise Git writes them as small
text files, and you have to point Claude Code to `AGENTS.md` yourself.

Whether a human or an agent wrote it: you are responsible for the change, and the PR must only report
tests that were actually run.
