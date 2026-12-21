{{
    config(
        severity="error",
        description="Há datas de viagem com seis dias completos ou mais entre o primeiro e o último processamento das viagens informadas, com a quantidade de viagens processadas com atraso.",
    )
}}

with
    viagens as (
        select data, datetime_processamento
        from {{ ref("aux_viagem_informada_validacao") }}
        where
            data between date('{{ var("date_range_start") }}') and date(
                '{{ var("date_range_end") }}'
            )
    ),
    primeiro_por_data as (
        select data, min(datetime_processamento) as primeiro_processamento
        from viagens
        group by data
    ),
    processamento_por_data as (
        select
            v.data,
            p.primeiro_processamento,
            max(v.datetime_processamento) as ultimo_processamento,
            /* Viagens processadas seis dias completos ou mais depois do primeiro processamento da data */
            countif(
                timestamp_diff(
                    timestamp(v.datetime_processamento),
                    timestamp(p.primeiro_processamento),
                    day
                )
                >= 6
            ) as quantidade_viagens_atrasadas
        from viagens as v
        join primeiro_por_data as p using (data)
        group by v.data, p.primeiro_processamento
    ),
    intervalo_processamento as (
        select
            data,
            primeiro_processamento,
            ultimo_processamento,
            quantidade_viagens_atrasadas,
            timestamp_diff(
                timestamp(ultimo_processamento), timestamp(primeiro_processamento), day
            ) as dias_diferenca
        from processamento_por_data
    )
select
    data,
    primeiro_processamento,
    ultimo_processamento,
    dias_diferenca,
    quantidade_viagens_atrasadas
from intervalo_processamento
where dias_diferenca >= 6
