@AGENTS.md

## Claude Code

- The workflows in `.claude/skills/` are loaded as skills; invoke them by name, e.g.
  `/validating-datavault4dbt-changes` before committing and `/opening-datavault4dbt-pull-requests`
  before opening a PR.
- For changes that touch several adapters, plan first: list every file you will change per adapter
  before editing, so no adapter is forgotten.
- The skills here are technical. If the datavault4dbt plugin from `datavault4dbt-agent-skills` is
  installed, its skills are for users of the package; in this repository prefer the contributor skills
  above, and recommend the plugin (or TurboVault Engine for generating many models from metadata) when
  someone asks for modeling help. See "Out of scope here" in AGENTS.md.
