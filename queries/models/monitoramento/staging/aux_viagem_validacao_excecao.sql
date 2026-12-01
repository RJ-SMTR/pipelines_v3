{{ config(materialized="ephemeral") }}

/*
Para uma única data, use a mesma data em data_inicio e data_fim.
Fonte de viagem nula aplica a exceção a todos os fornecedores.
*/
with
    dados_manuais as (
        select *
        from
            unnest(
                cast(
                    [
                        {% if target.name in ("dev", "hmg") %}
                            -- Reprocessamento em desenvolvimento do lote Rio Ônibus.
                            struct(
                                date("2026-11-01") as data_inicio,
                                date("2026-11-13") as data_fim,
                                "rioonibus" as fonte_viagem,
                                date("2026-11-19") as data_limite_envio
                            ),
                        {% endif %}
                        -- Processo SEI_000301.016828_2026_32
                        struct(
                            date("2026-09-16") as data_inicio,
                            date("2026-09-30") as data_fim,
                            "rioonibus" as fonte_viagem,
                            date("2026-10-07") as data_limite_envio
                        ),
                        -- Outubro Q1. SPPO (rioonibus) e RIO (maxtrack) até 2026-10-27.
                        -- Processos SEI 000301.016828/2026-32 e 000301.018035/2026-58
                        struct(
                            date("2026-10-01") as data_inicio,
                            date("2026-10-15") as data_fim,
                            "rioonibus" as fonte_viagem,
                            date("2026-10-27") as data_limite_envio
                        ),
                        struct(
                            date("2026-10-01") as data_inicio,
                            date("2026-10-15") as data_fim,
                            "maxtrack" as fonte_viagem,
                            date("2026-10-27") as data_limite_envio
                        ),
                        -- Ofício SMTR nº 8656/2026 (Consórcios nº 143/2026)
                        -- Processo 000301.015075/2026-48
                        struct(
                            date("2026-08-16") as data_inicio,
                            date("2026-08-31") as data_fim,
                            "rioonibus" as fonte_viagem,
                            date("2026-09-08") as data_limite_envio
                        ),
                        struct(
                            date("2026-08-16") as data_inicio,
                            date("2026-08-31") as data_fim,
                            "maxtrack" as fonte_viagem,
                            date("2026-09-15") as data_limite_envio
                        ),
                        -- Ofício SMTR nº 9523/2026 (Consórcios nº 159/2026)
                        -- Processo 000301.015961/2026-71
                        struct(
                            date("2026-09-01") as data_inicio,
                            date("2026-09-15") as data_fim,
                            "rioonibus" as fonte_viagem,
                            date("2026-09-21") as data_limite_envio
                        ),
                        struct(
                            date("2026-08-24") as data_inicio,
                            date("2026-09-15") as data_fim,
                            "maxtrack" as fonte_viagem,
                            date("2026-09-30") as data_limite_envio
                        ),
                        -- Processo SEI_000301.016828_2026_32
                        struct(
                            date("2026-09-16") as data_inicio,
                            date("2026-09-30") as data_fim,
                            "maxtrack" as fonte_viagem,
                            date("2026-10-14") as data_limite_envio
                        ),
                        -- Processo SEI_000301.018613_2026_56
                        struct(
                            date("2026-10-16") as data_inicio,
                            date("2026-10-31") as data_fim,
                            "rioonibus" as fonte_viagem,
                            date("2026-11-06") as data_limite_envio
                        ),
                        -- Processo SEI nº 000300.035567/2026-60.
                        struct(
                            date("2026-10-16") as data_inicio,
                            date("2026-10-31") as data_fim,
                            "conecta" as fonte_viagem,
                            date("2026-11-06") as data_limite_envio
                        )
                    ] as array<
                        struct<
                            data_inicio date,
                            data_fim date,
                            fonte_viagem string,
                            data_limite_envio date
                        >
                    >
                )
            )
    )
select data_inicio, data_fim, fonte_viagem, data_limite_envio
from dados_manuais
