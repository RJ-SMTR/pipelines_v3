{{
    config(
        severity="warn",
        description="Há viagens informadas enviadas fora do prazo de cinco dias após a data da viagem, sem exceção formal de prazo aprovada, com a quantidade de viagens atrasadas por data e fonte.",
    )
}}

with
    viagens as (
        select v.data, v.fonte_viagem, v.id_viagem, v.datetime_processamento
        from {{ ref("aux_viagem_informada_validacao") }} as v
        where
            v.data between date('{{ var("date_range_start") }}') and date(
                '{{ var("date_range_end") }}'
            )
            /* Fora do prazo de cinco dias e sem exceção formal aprovada (aux_viagem_validacao_excecao) */
            and not coalesce({{ indicador_prazo_envio_viagem("v") }}, false)
    )
select
    data,
    fonte_viagem,
    max(datetime_processamento) as ultimo_processamento,
    count(distinct id_viagem) as quantidade_viagens_atrasadas
from viagens
group by data, fonte_viagem
