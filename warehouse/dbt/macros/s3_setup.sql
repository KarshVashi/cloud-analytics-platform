{% macro setup_duckdb_s3() %}
{#
    Setup DuckDB httpfs extension and S3 configuration for reading parquet from S3.

    This macro:
    - Is a no-op for any non-DuckDB target (e.g. Redshift)
    - Installs and loads the httpfs extension for DuckDB
    - Configures S3 credentials from environment variables
    - Only runs the S3 setup when storage_target is 's3'

    Environment variables used (DuckDB + S3 only):
    - AWS_REGION (or AWS_DEFAULT_REGION)
    - AWS_ACCESS_KEY_ID
    - AWS_SECRET_ACCESS_KEY
    - AWS_SESSION_TOKEN (optional)

    Usage: Called automatically via on-run-start hook in dbt_project.yml
#}

{% if target.type != 'duckdb' %}

    {{ log("Target is '" ~ target.type ~ "' — skipping DuckDB S3 setup", info=True) }}
    SELECT 1 AS noop

{% else %}

    {% set storage_target = var('storage_target', 'local') %}

    {% if storage_target == 's3' %}

        {{ log("Setting up DuckDB httpfs for S3 access...", info=True) }}

        -- Install and load httpfs extension
        INSTALL httpfs;
        LOAD httpfs;

        -- Configure S3 settings from environment variables
        {% set aws_region = env_var('AWS_REGION', env_var('AWS_DEFAULT_REGION', 'us-east-1')) %}
        {% set aws_access_key_id = env_var('AWS_ACCESS_KEY_ID', '') %}
        {% set aws_secret_access_key = env_var('AWS_SECRET_ACCESS_KEY', '') %}
        {% set aws_session_token = env_var('AWS_SESSION_TOKEN', '') %}

        SET s3_region='{{ aws_region }}';

        {% if aws_access_key_id %}
        SET s3_access_key_id='{{ aws_access_key_id }}';
        {% endif %}

        {% if aws_secret_access_key %}
        SET s3_secret_access_key='{{ aws_secret_access_key }}';
        {% endif %}

        {% if aws_session_token %}
        SET s3_session_token='{{ aws_session_token }}';
        {% endif %}

        {{ log("DuckDB httpfs configured for S3 region: " ~ aws_region, info=True) }}

    {% else %}

        {{ log("Storage target is 'local' - skipping S3 setup", info=True) }}
        SELECT 1 AS noop

    {% endif %}

{% endif %}

{% endmacro %}
