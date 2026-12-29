{% snapshot snapshot_autuacao %}

    {{
        config(
            alias="snapshot_transito_autuacao",
            target_schema="transito_staging",
            unique_key="id_autuacao",
            strategy="timestamp",
            updated_at="timestamp_ultima_atualizacao",
            invalidate_hard_deletes=True,
            partition_by={"field": "data", "data_type": "date", "granularity": "day"},
            use_date_range=true,
        )
    }}

    select
        *,
        timestamp(
            datetime_ultima_atualizacao, "America/Sao_Paulo"
        ) as timestamp_ultima_atualizacao
    from {{ ref("autuacao") }}
    where data >= '2023-05-01' and fonte = 'SERPRO'

{% endsnapshot %}
