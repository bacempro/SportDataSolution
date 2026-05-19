{#
    macros/generate_schema_name.sql
    Step 7 — sub-step 7.6

    Overrides dbt's default schema-name generation.

    Default dbt-postgres behaviour:
        target.schema = "public", model +schema: "staging"
        → output schema becomes "public_staging" (concatenated with `_`)

    What we want:
        +schema: staging  → write to schema literally named "staging"
        +schema: marts    → write to schema literally named "marts"
        no custom schema  → fall back to target.schema (`public`)

    Reference: https://docs.getdbt.com/docs/build/custom-schemas
#}

{% macro generate_schema_name(custom_schema_name, node) -%}

    {%- set default_schema = target.schema -%}

    {%- if custom_schema_name is none -%}

        {{ default_schema }}

    {%- else -%}

        {{ custom_schema_name | trim }}

    {%- endif -%}

{%- endmacro %}
