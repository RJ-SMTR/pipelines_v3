{{ config(materialized="ephemeral") }}

with
    envios as (
        select
            v.*,
            coalesce(
                {{ indicador_prazo_envio_viagem("v") }}, false
            ) as indicador_prazo_envio
        from {{ ref("viagem_informada_monitoramento") }} as v
    )
select * except (indicador_prazo_envio)
from envios
qualify
    row_number() over (
        partition by data, id_viagem
        order by
            indicador_prazo_envio desc,
            -- Antes da V26, mantém a preferência pela captura mais recente.
            if(
                data < date('{{ var("DATA_SUBSIDIO_V26_INICIO") }}'),
                datetime_captura,
                null
            ) desc,
            datetime_processamento desc,
            datetime_captura desc
    )
    = 1
