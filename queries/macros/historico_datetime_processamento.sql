{#
  Histórico por datetime_processamento, por partição inteira.

  Continua um bloco WITH que já define a CTE `dados_novos` (colunas finais do
  modelo, sem datetime_processamento). Se alguma linha da partição mudou em
  relação à última versão gravada, a partição inteira é gravada de novo com o
  datetime da execução. Versões anteriores são mantidas, inclusive as do mesmo
  dia. Reexecução sem mudança não gera versão nova.

  Leitura da versão vigente:
    qualify datetime_processamento = max(datetime_processamento) over (partition by data)

  Argumentos:
    filtro: filtro das partições reescritas em {{ this }} (mesmo período de dados_novos)
    particao: coluna de partição da tabela
    colunas_ignoradas: colunas voláteis fora do sha, além das de controle
    expressoes_sha: expressão usada no sha no lugar da coluna, ex.: remover
      datetimes de dentro de um JSON
#}
{% macro historico_datetime_processamento(
    filtro, particao="data", colunas_ignoradas=[], expressoes_sha={}
) %}
    ,
    /* current_datetime é constante na query: todas as linhas da execução têm a mesma versão */
    dados_processamento as (
        select *, current_datetime("America/Sao_Paulo") as datetime_processamento
        from dados_novos
    )
    {% if is_incremental() %}
        {% set ignoradas = [
            "datetime_processamento",
            "versao",
            "datetime_ultima_atualizacao",
            "id_execucao_dbt",
        ] + colunas_ignoradas %}
        {% set colunas = list_columns() | reject("in", ignoradas) | list %}
        {% set sha_linha %}
            to_hex(
                sha256(
                    concat(
                        {% for c in colunas %}
                            ifnull(to_json_string({{ expressoes_sha.get(c, c) }}), 'n/a')
                            {% if not loop.last %}, '|', {% endif %}
                        {% endfor %}
                    )
                )
            )
        {% endset %},
        dados_atuais as (select * from {{ this }} where {{ filtro }}),
        sha_atual as (
            select {{ particao }}, datetime_processamento, {{ sha_linha }} as sha
            from dados_atuais
        ),
        sha_novo as (
            select {{ particao }}, {{ sha_linha }} as sha from dados_processamento
        ),
        versao_anterior as (
            select {{ particao }}, string_agg(sha, '' order by sha) as sha_particao
            from sha_atual
            group by {{ particao }}, datetime_processamento
            qualify
                row_number() over (
                    partition by {{ particao }} order by datetime_processamento desc
                )
                = 1
        ),
        versao_nova as (
            select {{ particao }}, string_agg(sha, '' order by sha) as sha_particao
            from sha_novo
            group by {{ particao }}
        ),
        particao_alterada as (
            select n.{{ particao }}
            from versao_nova as n
            left join versao_anterior as a using ({{ particao }})
            where a.sha_particao is null or a.sha_particao != n.sha_particao
        )
        select *
        from dados_atuais

        union all by name

        select *
        from dados_processamento
        where {{ particao }} in (select {{ particao }} from particao_alterada)
    {% else %} select * from dados_processamento
    {% endif %}
{% endmacro %}
