{%- macro silver_parquet_path(entity) -%}
{#
    Returns the full path to silver parquet files for a given entity.

    Behavior:
    - If storage_target='s3': Returns s3://bucket/prefix/data/silver/entity/**/*.parquet
    - If storage_target='local' (default): Returns data/silver/entity/**/*.parquet

    Args:
        entity: The entity name (e.g., 'orders', 'customers', 'products')

    Usage in models:
        FROM read_parquet('{{ silver_parquet_path("orders") }}')
#}
{%- set storage_target = var('storage_target', 'local') -%}
{%- if storage_target == 's3' -%}
    {#- S3 mode - construct s3:// path -#}
    {%- set s3_bucket = var('s3_bucket') -%}
    {%- set s3_prefix = var('s3_prefix', 'cap') -%}
s3://{{ s3_bucket }}/{{ s3_prefix }}/data/silver/{{ entity }}/**/*.parquet
{%- else -%}
    {#- Local mode - use relative path from dbt project root -#}
../../data/silver/{{ entity }}/**/*.parquet
{%- endif -%}
{%- endmacro -%}
