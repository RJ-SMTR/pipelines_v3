{{
    config(
        severity="error",
        description="Toda viagem válida do SPPO a partir da V25 tem linha correspondente em `aux_viagem_temperatura`",
    )
}}

{#
    A auxiliar de temperatura parte de `viagem_classificada` e incorpora os
    indicadores por LEFT JOIN, então a cobertura vale inclusive para viagens sem
    leitura de temperatura. Uma ausência indica partição desatualizada da
    auxiliar e precisa ser sinalizada antes do cálculo da remuneração.
#}
{% set data_inicio %}
    greatest(
        date('{{ var("date_range_start") }}'),
        date('{{ var("DATA_SUBSIDIO_V25_INICIO") }}')
    )
{% endset %}

with
    viagem_valida as (
        select data, id_viagem
        from {{ ref("viagem_valida") }}
        -- `rj-smtr.monitoramento.viagem_valida`
        where
            data between {{ data_inicio }} and date('{{ var("date_range_end") }}')
            and sistema = 'SPPO'
    ),
    viagem_temperatura as (
        select data, id_viagem
        from {{ ref("aux_viagem_temperatura") }}
        -- `rj-smtr.subsidio_staging.aux_viagem_temperatura`
        where data between {{ data_inicio }} and date('{{ var("date_range_end") }}')
    )
select v.data, v.id_viagem
from viagem_valida as v
left join viagem_temperatura as t using (data, id_viagem)
where t.id_viagem is null
order by data, id_viagem
