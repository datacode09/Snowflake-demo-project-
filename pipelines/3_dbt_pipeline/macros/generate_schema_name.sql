{#
  Override dbt's default schema naming so that the +schema config
  in dbt_project.yml is used as the *full* schema name rather than
  being prepended with the profile's default schema.

  Without this macro dbt would create schemas like PUBLIC_BRONZE;
  with it, the schema is just BRONZE / SILVER / GOLD.
#}

{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema | upper }}
    {%- else -%}
        {{ custom_schema_name | upper }}
    {%- endif -%}
{%- endmacro %}
