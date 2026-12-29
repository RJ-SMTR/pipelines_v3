-- fmt: off
{% macro generate_alias_name(custom_alias_name=none, node=none) -%}
    {%- set alias = adapter.dispatch("generate_alias_name", "dbt")(custom_alias_name, node) | trim -%}

    {%- if target.name == "reprocessamento" -%}
        {# The production profile uses dbt when a model has no custom schema. #}
        {%- set original_schema = (node.config.schema or "dbt") | trim -%}
        {{ return(original_schema ~ "__" ~ alias) }}
    {%- endif -%}

    {{ return(alias) }}
{%- endmacro %}
