# Code style

Match the file you are editing. The rules below are what most of the code base does and what reviewers
ask for. Do not reformat existing lines that you do not otherwise change.

## Jinja

- Whitespace control on control statements: `{%- set x = ... -%}`, `{%- if ... -%}`,
  `{%- macro name(...) -%}` / `{%- endmacro -%}`.
- Comments: `{# ... #}`, never `--` or `/* */` (those end up in compiled SQL). Keep them short and say
  why, not what the code already shows.
- Return values: `{{ return(value) }}`. Return dicts and lists as JSON strings (`| tojson`) and parse them
  with `fromjson(...)` in the caller.
- Mutable state inside loops: `{%- set ns = namespace(last_cte='', ...) -%}`.
- Package calls always with the namespace: `datavault4dbt.expand_column_list(...)`.
- Dispatch: `adapter.dispatch('<macro>', 'datavault4dbt')(<keyword arguments>)`.
- Errors: `{{ exceptions.raise_compiler_error("...") }}` with a message that names the parameter and how
  to fix it. Warnings: `{%- do exceptions.warn("...") -%}` inside `{% if execute %}`.
- Debug output only behind the flag:
  `{% if var('datavault4dbt.show_debug_logs', false) %}{{ log('...', false) }}{% endif %}`.
- Values from `yaml_metadata` or `var()` can be strings (`'true'`); keep the existing boolean handling
  when you simplify a condition.

## SQL

- Keywords in upper case: `SELECT`, `FROM`, `WHERE`, `UNION ALL`, `QUALIFY`, `COALESCE`, `CAST(... AS ...)`.
- The result is a chain of CTEs tracked in `ns.last_cte`, ending in `records_to_insert` and
  `SELECT * FROM records_to_insert`.
- Jinja control statements at column 0 in adapter files; SQL inside CTEs indented by 4 spaces.
- Use the configurable values instead of literals: `datavault4dbt.timestamp_default_dtype()`,
  `datavault4dbt.end_of_all_times()`, `datavault4dbt.string_to_timestamp(...)`, `var('datavault4dbt.ldts_alias', 'ldts')`.

## Files

- 4 spaces, no tabs, LF line endings, final newline, no trailing whitespace on lines you touch.
- One macro per file in `macros/tables/<adapter>/` and `macros/staging/<adapter>/`, named
  `<adapter>__<file>` (`default__<file>` in `bigquery/`).
- A new helper macro gets its own file named after the macro and an entry in the `.yml` of its folder.

## Front-end macro skeleton

```jinja
{%- macro my_entity(yaml_metadata=none, hashkey=none, src_ldts=none) -%}

    {% set hashkey_description = "
    hashkey::string     Name of the hashkey column inside the stage.
    " %}

    {%- set hashkey  = datavault4dbt.yaml_metadata_parser(name='hashkey', yaml_metadata=yaml_metadata, parameter=hashkey, required=True, documentation=hashkey_description) -%}
    {%- set src_ldts = datavault4dbt.yaml_metadata_parser(name='src_ldts', yaml_metadata=yaml_metadata, parameter=src_ldts, required=False, documentation='Name of the ldts column. Optional.') -%}

    {%- set src_ldts = datavault4dbt.replace_standard(src_ldts, 'datavault4dbt.ldts_alias', 'ldts') -%}

    {% set static_analysis_config = datavault4dbt.get_static_analysis_config('my_entity') %}
    {%- if datavault4dbt.is_something(static_analysis_config) -%}
        {{ config(static_analysis='off') }}
    {%- endif -%}

    {{ return(adapter.dispatch('my_entity', 'datavault4dbt')(hashkey=hashkey, src_ldts=src_ldts)) }}

{%- endmacro -%}
```

(Existing entity macros also call the premium package; a brand-new entity needs a maintainer decision on
that.)
