{% docs eff_sat_combined %}

## Combined Effectivity Satellite

Combines two or more Effectivity Satellites (eff_sat_v0) that track the same hashkey, each for a different source
system, into one Effectivity Satellite with the same structure (hashkey, ldts, rsrc, is_active).

By default a hashkey is only inactive while all sources have it inactive. With `inactive_when='any'` it is inactive
as soon as any source has it inactive. A source that does not know the hashkey yet is ignored.

It can be materialized as view, table, or incremental.

### Usage

```jinja
{% raw %}
{{ datavault4dbt.eff_sat_combined(
    source_models=['account_contact_crm_es', 'account_contact_erp_es'],
    tracked_hashkey='hk_account_contact_l'
) }}
{% endraw %}
```

### Metadata block usage

`meta` is a Jinja string variable containing all macro parameters as YAML. Define it using a
`set` block in the model SQL file — the macro parses the YAML string at runtime:

```jinja
{% raw %}
{%- set meta -%}
source_models:
    - 'account_contact_crm_es'
    - 'account_contact_erp_es'
tracked_hashkey: 'hk_account_contact_l'
inactive_when: 'any'
{%- endset -%}

{{ datavault4dbt.eff_sat_combined(yaml_metadata=meta) }}
{% endraw %}
```

{% enddocs %}
