{{
    config(
        description="Os testes diários de GPS de cada fonte passaram, sem falhas nem alertas, em todos os dias do período testado, conforme os resultados registrados pelo Elementary",
        severity="warn",
    )
}}

with
    /* Resultados dos testes registrados pelo Elementary a partir do início do período */
    resultados_elementary as (
        select
            invocation_id,
            model_unique_id,
            test_unique_id,
            test_name,
            status,
            detected_at
        from {{ source("elementary", "elementary_test_results") }}
        where
            detected_at
            >= timestamp("{{ var('date_range_start') }}", "America/Sao_Paulo")
    ),
    /*
    Modelos de GPS cujos testes rodam diariamente no post_test de cada flow de tratamento.
    gps_onibus_sppo e gps_onibus_cittati ficam de fora enquanto os flows estiverem desativados
    */
    modelos as (
        select concat('model.rj_smtr.', modelo) as model_unique_id, modelo
        from
            unnest(
                [
                    'gps_onibus_conecta',
                    'gps_onibus_zirix',
                    'gps_v2_onibus_maxtrack',
                    'gps_v2_onibus_conecta_sistema_rio'
                ]
            ) as modelo
    ),
    /*
    Dias do período testado. O intervalo testado de cada invocação só é registrado no
    dbt_invocations a partir de 2026-12-18, então dias anteriores não são verificados
    */
    dias as (
        select data
        from
            unnest(
                generate_date_array(
                    greatest(date("{{ var('date_range_start') }}"), date("2026-12-18")),
                    date("{{ var('date_range_end') }}")
                )
            ) as data
    ),
    /*
    Invocações de teste em prod com o intervalo testado, a partir das vars passadas ao dbt
    */
    invocacoes as (
        select
            invocation_id,
            date(json_value(invocation_vars, '$.date_range_start')) as data_inicio,
            date(json_value(invocation_vars, '$.date_range_end')) as data_fim
        from {{ source("elementary", "dbt_invocations") }}
        where
            date(created_at) >= date("{{ var('date_range_start') }}")
            and command = 'test'
            and target_name = 'prod'
            and json_value(invocation_vars, '$.date_range_start') is not null
    ),
    /*
    Último resultado de cada teste para cada dia coberto pela invocação
    */
    resultados as (
        select
            modelos.modelo, data, resultado.test_name, lower(resultado.status) as status
        from resultados_elementary as resultado
        join invocacoes using (invocation_id)
        join modelos using (model_unique_id)
        cross join unnest(generate_date_array(data_inicio, data_fim)) as data
        where
            data between date("{{ var('date_range_start') }}") and date(
                "{{ var('date_range_end') }}"
            )
        qualify
            row_number() over (
                partition by resultado.test_unique_id, data
                order by resultado.detected_at desc
            )
            = 1
    ),
    sem_resultado as (
        select modelos.modelo, dias.data, cast(null as string) as test_name
        from modelos
        cross join dias
        left join
            (select distinct modelo, data from resultados) as testados using (
                modelo, data
            )
        where testados.modelo is null
    )
select
    modelo,
    data,
    test_name,
    if(status = 'warn', 'Teste com alerta', 'Teste com falha') as motivo
from resultados
where status in ('warn', 'fail', 'error')
union all
select modelo, data, test_name, 'Sem resultado de teste' as motivo
from sem_resultado
