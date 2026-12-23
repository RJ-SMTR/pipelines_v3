# Changelog - default_quality_check

## [1.2.1] - 2026-12-23

### Corrigido

- Cada teste dbt passa a gerar um único caso de teste no OpenMetadata, associado à tabela testada, em vez de um por tabela de `depends_on`. Os testes singulares usam `meta.override_primary_test_model_id` ou, sem ela, a primeira dependência (https://github.com/RJ-SMTR/pipelines_v3/pull/1017)

## [1.2.0] - 2026-08-27

### Adicionado

- Adiciona a ingestão dos artefatos dbt no OpenMetadata após a execução dos testes de qualidade (https://github.com/RJ-SMTR/pipelines_v3/pull/579)

## [1.1.1] - 2026-06-23

### Alterado

- Passa o ambiente resolvido para `setup_dbt_queries`, mantendo o checkout de `queries/` consistente com a regra de deploy de dev/prod. (https://github.com/RJ-SMTR/pipelines_v3/pull/292)

## [1.1.0] - 2026-05-27

### Adicionado

- Adiciona tasks `setup_dbt_queries` e `install_dbt_packages` para download da pasta `queries/` e instalação de pacotes dbt em runtime (https://github.com/RJ-SMTR/pipelines_v3/pull/214)

## [1.0.0] - 2026-03-26

### Adicionado

- Cria flow genérico de qualidade de dados (https://github.com/RJ-SMTR/pipelines_v3/pull/97)
