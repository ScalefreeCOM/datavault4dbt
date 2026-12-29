{%- macro eff_sat_combined(yaml_metadata=none, source_models=none, tracked_hashkey=none, src_ldts=none, src_rsrc=none, is_active_alias=none, inactive_when='all', lookback_days=7) -%}

{%- set source_models   = datavault4dbt.yaml_metadata_parser(name='source_models', yaml_metadata=yaml_metadata, parameter=source_models, required=True, documentation='List of at least two effectivity satellites (eff_sat_v0) to combine') -%}
{%- set tracked_hashkey = datavault4dbt.yaml_metadata_parser(name='tracked_hashkey', yaml_metadata=yaml_metadata, parameter=tracked_hashkey, required=True, documentation='Name of the tracked hashkey column') -%}
{%- set src_ldts        = datavault4dbt.yaml_metadata_parser(name='src_ldts', yaml_metadata=yaml_metadata, parameter=src_ldts, required=False, documentation='Name of the loaddate column. Optional.') -%}
{%- set src_rsrc        = datavault4dbt.yaml_metadata_parser(name='src_rsrc', yaml_metadata=yaml_metadata, parameter=src_rsrc, required=False, documentation='Name of the record source column. Optional.') -%}
{%- set is_active_alias = datavault4dbt.yaml_metadata_parser(name='is_active_alias', yaml_metadata=yaml_metadata, parameter=is_active_alias, required=False, documentation='Name of the active flag column. Optional.') -%}
{%- set inactive_when   = datavault4dbt.yaml_metadata_parser(name='inactive_when', yaml_metadata=yaml_metadata, parameter=inactive_when, required=False, documentation="'all' or 'any'. Optional, default 'all'.") -%}
{%- set lookback_days   = datavault4dbt.yaml_metadata_parser(name='lookback_days', yaml_metadata=yaml_metadata, parameter=lookback_days, required=False, documentation='Number of days a source may be loaded late. Optional, default 7.') -%}
{%- set inactive_when   = inactive_when | string | trim | lower -%}

{%- if inactive_when not in ['all', 'any'] -%}
    {{ exceptions.raise_compiler_error("eff_sat_combined: 'inactive_when' must be 'all' or 'any', got '" ~ inactive_when ~ "'.") }}
{%- endif -%}
{%- if source_models is string or source_models is mapping or source_models | length < 2 -%}
    {{ exceptions.raise_compiler_error("eff_sat_combined: 'source_models' must be a list of at least two effectivity satellites.") }}
{%- endif -%}
{%- if source_models | unique | list | length != source_models | length -%}
    {{ exceptions.raise_compiler_error("eff_sat_combined: 'source_models' contains the same model more than once.") }}
{%- endif -%}
{%- if lookback_days is not integer or lookback_days is boolean or lookback_days < 0 -%}
    {{ exceptions.raise_compiler_error("eff_sat_combined: 'lookback_days' must be an integer of 0 or more, got '" ~ lookback_days ~ "'.") }}
{%- endif -%}

{%- set src_ldts = datavault4dbt.replace_standard(src_ldts, 'datavault4dbt.ldts_alias', 'ldts') -%}
{%- set src_rsrc = datavault4dbt.replace_standard(src_rsrc, 'datavault4dbt.rsrc_alias', 'rsrc') -%}
{%- set is_active_alias = datavault4dbt.replace_standard(is_active_alias, 'datavault4dbt.is_active_alias', 'is_active') -%}

{#
    Only used by incremental models. The unique_key is the hashkey without the ldts on purpose: a late source can remove
    status changes, so all rows of a recalculated hashkey need to be replaced. BigQuery does not support delete+insert.
#}
{%- if target.type == 'bigquery' -%}
    {{ config(unique_key=[tracked_hashkey, src_ldts], incremental_strategy='merge') }}
{%- else -%}
    {{ config(unique_key=tracked_hashkey, incremental_strategy='delete+insert') }}
{%- endif -%}

{{ return(adapter.dispatch('eff_sat_combined', 'datavault4dbt')(source_models=source_models,
                                                                tracked_hashkey=tracked_hashkey,
                                                                src_ldts=src_ldts,
                                                                src_rsrc=src_rsrc,
                                                                is_active_alias=is_active_alias,
                                                                inactive_when=inactive_when,
                                                                lookback_days=lookback_days)) }}

{%- endmacro -%}
