{{
    config(
        meta={"quality_dimension": "freshness"},
        severity="error",
        description="Há datas de viagem com seis dias completos ou mais entre o primeiro e o último processamento das viagens informadas.",
    )
}}

with
    processamento_por_data as (
        select
            data,
            min(datetime_processamento) as primeiro_processamento,
            max(datetime_processamento) as ultimo_processamento
        from {{ ref("viagem_informada_monitoramento") }}
        where
            data between date('{{ var("date_range_start") }}') and date(
                '{{ var("date_range_end") }}'
            )
        group by data
    ),
    intervalo_processamento as (
        select
            data,
            primeiro_processamento,
            ultimo_processamento,
            timestamp_diff(
                timestamp(ultimo_processamento), timestamp(primeiro_processamento), day
            ) as dias_diferenca
        from processamento_por_data
    )
select data, primeiro_processamento, ultimo_processamento, dias_diferenca
from intervalo_processamento
where dias_diferenca >= 6
