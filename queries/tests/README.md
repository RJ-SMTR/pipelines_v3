# Testes singulares

## Referencie primeiro a tabela testada

O primeiro `ref` do SQL deve ser o da tabela que o teste valida. É nela que o resultado e os incidentes aparecem no OpenMetadata.

O dbt não registra qual tabela um teste singular valida, só a lista de tabelas usadas, na ordem em que aparecem no SQL. A ingestão no OpenMetadata usa a primeira.

```sql
with
    /* Tabela testada */
    viagens as (select data, id_viagem from {{ ref("viagem_planejada_planejamento_dia") }}),
    /* Tabelas de apoio */
    calendario as (select data from {{ ref("calendario") }})
```

- Vale a ordem do arquivo inteiro, incluindo os blocos Jinja antes do `with`. Se um deles usa outra tabela, declare a testada antes: `{% set viagens = ref("...") %}`.
- Os `source` só contam quando o teste não tem nenhum `ref`. Nesse caso, vale o primeiro `source`.
- Testes genéricos, declarados no `schema.yml`, já são associados ao modelo em que foram declarados.

Para conferir, rode na pasta `queries/` e veja o primeiro item de `depends_on.nodes`, desconsiderando os que começam com `source.`:

```bash
dbt ls --select <nome_do_teste> --output json --output-keys "name depends_on" --profiles-dir ./dev
```
