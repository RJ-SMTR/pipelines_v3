# Changelog - control__openmetadata_dbt_artifacts

## [0.1.2] - 2026-12-23

### Corrigido

- Cada teste dbt passa a gerar um único caso de teste no OpenMetadata, associado à tabela testada, em vez de um por tabela de `depends_on`. Os testes singulares usam `meta.override_primary_test_model_id` ou, sem ela, a primeira dependência (https://github.com/RJ-SMTR/pipelines_v3/pull/1017)

## [0.1.1] - 2026-09-10

### Adicionado

- Adiciona schedule de produção para reprocessamento semanal dos artefatos dbt às terças-feiras, às 01:30, no horário de São Paulo ([PR #638](https://github.com/RJ-SMTR/pipelines_v3/pull/638), [commit 017ff307](https://github.com/RJ-SMTR/pipelines_v3/commit/017ff307)).

## [0.1.0] - 2026-09-04

### Adicionado

- Cria flow para reprocessar artefatos dbt pendentes no bucket do OpenMetadata ([PR #638](https://github.com/RJ-SMTR/pipelines_v3/pull/638), [commit 14e826b7](https://github.com/RJ-SMTR/pipelines_v3/commit/14e826b7)).
