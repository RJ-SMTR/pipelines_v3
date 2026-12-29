{% snapshot snapshot_viagem_validacao %}
    {{
        config(
            target_schema="monitoramento_staging",
            unique_key=["data", "id_viagem"],
            strategy="timestamp",
            updated_at="timestamp_ultima_atualizacao",
            hard_deletes="invalidate",
            partition_by={"field": "data", "data_type": "date", "granularity": "day"},
            use_date_range=true,
        )
    }}

    select
        *,
        timestamp(
            datetime_ultima_atualizacao, "America/Sao_Paulo"
        ) as timestamp_ultima_atualizacao
    from {{ ref("viagem_validacao") }}

{% endsnapshot %}
