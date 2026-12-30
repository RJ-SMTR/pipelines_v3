{{ config(materialized="view") }}

select
    data,
    id_viagem,
    id_veiculo,
    datetime_partida,
    datetime_chegada,
    servico,
    sentido,
    indicador_detectado_ar_inoperante,
    indicador_regularidade_ar_condicionado_viagem,
    indicadores,
    datetime_ultima_atualizacao,
    datetime_processamento
from {{ ref("viagem_valida_temperatura") }}
qualify datetime_processamento = max(datetime_processamento) over (partition by data)
