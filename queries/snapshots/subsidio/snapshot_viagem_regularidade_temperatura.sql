{% snapshot snapshot_viagem_regularidade_temperatura %}

    {{
        config(
            target_schema=get_snapshot_target_schema("subsidio_staging"),
            unique_key="id_viagem",
            strategy="timestamp",
            updated_at="timestamp_ultima_atualizacao",
            invalidate_hard_deletes=True,
            partition_by={"field": "data", "data_type": "date", "granularity": "day"},
        )
    }}

    select
        *,
        timestamp(
            datetime_ultima_atualizacao, "America/Sao_Paulo"
        ) as timestamp_ultima_atualizacao
    from {{ ref("viagem_regularidade_temperatura") }}

{% endsnapshot %}
