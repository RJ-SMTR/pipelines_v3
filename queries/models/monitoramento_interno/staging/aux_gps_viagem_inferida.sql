{{ config(materialized="ephemeral") }}

{% set gps_data_filter %}
    data between date('{{ var("date_range_start") }}') and date_add(
        date('{{ var("date_range_end") }}'), interval 1 day
    )
    and datetime_gps between datetime_trunc(
        date('{{ var("date_range_start") }}'), day
    ) and datetime_add(
        datetime_trunc(
            date_add(date('{{ var("date_range_end") }}'), interval 1 day), day
        ),
        interval 3 hour
    )
{% endset %}

with
    gps_onibus as (
        select
            data,
            datetime_gps,
            id_veiculo,
            trim(servico) as servico,
            latitude,
            longitude,
            fonte_gps,
            status,
            distancia
        from {{ ref("view_gps_onibus") }}
        where
            {{ gps_data_filter }}
            and status != "Parado garagem"
            and latitude is not null
            and longitude is not null
    ),
    gps_brt as (
        select
            data,
            datetime_gps,
            id_veiculo,
            trim(servico) as servico,
            latitude,
            longitude,
            "sonda" as fonte_gps,
            status,
            distancia
        from {{ ref("view_gps_brt_completo") }}
        where
            {{ gps_data_filter }}
            and ifnull(status, "") != "Parado garagem"
            and latitude is not null
            and longitude is not null
    ),
    gps_bordo as (
        select *
        from gps_onibus

        union all

        select *
        from gps_brt
    ),
    /*
    GPS de bordo SPPO usa prefixo (C47476); Jaé manda só a ordem (47476).
    Maxtrack (GTU/TUSA) usa A2-/B2-; hardcode das operadoras 2801/2802,
    mesmo padrão do gps_viagem.
    2801 - GTU (A2)
    2802 - TUSA (B2)
    */
    veiculos_bordo as (
        select
            case
                when regexp_contains(id_veiculo, r"^[A-D][0-9]{5}$")
                then substr(id_veiculo, 2)  /* SPPO: Jaé envia só a ordem (C47476 -> 47476) */
                else id_veiculo  /* Maxtrack e demais: Jaé já chega no formato final (A2-001) */
            end as id_veiculo_join,
            max(id_veiculo) as id_veiculo
        from
            (
                select id_veiculo
                from gps_onibus

                union distinct

                select id_veiculo
                from {{ ref("veiculo_licenciamento_dia") }}
                where
                    data between date_sub(
                        date('{{ var("date_range_start") }}'), interval 7 day
                    ) and date('{{ var("date_range_end") }}')
                    and modo = "ONIBUS"
            )
        group by id_veiculo_join
    ),
    gps_validador_filtrado as (
        select
            data,
            datetime_gps,
            coalesce(
                {{ id_veiculo_jae_rio("id_operadora", "id_veiculo") }}, id_veiculo
            ) as id_veiculo,
            trim(servico_jae) as servico,
            latitude,
            longitude,
            "jae" as fonte_gps,
            cast(null as string) as status,
            cast(null as float64) as distancia
        from {{ ref("gps_validador") }}
        where
            {{ gps_data_filter }}
            and id_veiculo is not null
            and id_veiculo != "99999"
            and modo = "Ônibus"
            and servico_jae is not null
            and latitude is not null
            and longitude is not null
            and latitude != 0
            and longitude != 0
    ),
    gps_validador as (
        select
            j.data,
            j.datetime_gps,
            coalesce(b.id_veiculo, j.id_veiculo) as id_veiculo,
            j.servico,
            j.latitude,
            j.longitude,
            j.fonte_gps,
            j.status,
            j.distancia
        from gps_validador_filtrado as j
        left join veiculos_bordo as b on j.id_veiculo = b.id_veiculo_join
    )
select *
from gps_bordo

union all

select *
from gps_validador
