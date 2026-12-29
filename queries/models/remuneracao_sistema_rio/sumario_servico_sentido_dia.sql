{{
    config(
        materialized="incremental",
        partition_by={
            "field": "data",
            "data_type": "date",
            "granularity": "day",
        },
        incremental_strategy="insert_overwrite",
    )
}}

{% set incremental_filter %}
    data between date('{{ var("date_range_start") }}') and date('{{ var("date_range_end") }}')
{% endset %}

with
    dados_novos as (
        select
            data,
            tipo_dia,
            lote,
            consorcio,
            servico,
            sentido,
            sum(desconto_operacao_precaria) as desconto_operacao_precaria_dia,
            sum(remuneracao_opex_faixa) as remuneracao_opex_dia,
            '{{ var("version") }}' as versao,
            current_datetime("America/Sao_Paulo") as datetime_ultima_atualizacao,
            '{{ invocation_id }}' as id_execucao_dbt
        from
            (
                select *
                from {{ ref("sumario_servico_sentido_faixa") }}
                where {{ incremental_filter }}
                qualify
                    datetime_processamento
                    = max(datetime_processamento) over (partition by data)
            )
        group by data, tipo_dia, lote, consorcio, servico, sentido
    )
    {{ historico_datetime_processamento(incremental_filter) }}
