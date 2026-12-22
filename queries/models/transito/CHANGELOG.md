# Changelog - transito

## [1.0.8] - 2026-12-21

### Corrigido

- Evita a leitura completa de `aux_autuacao_id` no modelo `autuacao` quando a janela de tratamento não tem partições a processar ([#1009](https://github.com/RJ-SMTR/pipelines_v3/pull/1009)).
- Mantém o `datetime_ultima_atualizacao` de `autuacao` quando o conteúdo da linha não muda, evitando novas versões sem alteração no `snapshot_autuacao` ([#1009](https://github.com/RJ-SMTR/pipelines_v3/pull/1009)).
- Aplica `infracoes_renainf` só às autuações capturadas na janela, para que uma correção em `tipificacao_resumida` ou `amparo_legal` atualize também o `datetime_ultima_atualizacao` ([#1009](https://github.com/RJ-SMTR/pipelines_v3/pull/1009)).

## [1.0.7] - 2026-12-18

### Corrigido

- Corrige a execução incremental de `aux_autuacao_id` quando a janela de tratamento não tem partições a processar ([#995](https://github.com/RJ-SMTR/pipelines_v3/pull/995)).

## [1.0.6] - 2026-09-15

### Alterado

- Altera policy tag das coluna `id_auto_infracao` e `endereco_autuacao` da tabela `autuacao`, e `id_auto_infracao` da tabela auxiliar `aux_autuacao_id` (https://github.com/RJ-SMTR/pipelines_v3/pull/675)

## [1.0.5] - 2026-06-26

### Adicionado

- Adiciona teste de freshness `dbt_expectations.expect_row_values_to_have_recent_data` na coluna `datetime_ultima_atualizacao` da tabela `autuacao`, com tags `freshness` e `daily` (https://github.com/RJ-SMTR/pipelines_v3/pull/317)

## [1.0.4] - 2025-04-14

### Adicionado

- Adicionada a view `autuacao_historico` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/547)

## [1.0.3] - 2025-04-09

### Adicionado

- Adicionada a view `autuacao_serpro` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/526)
- Adicionada a tabela `aux_autuacao_id` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/526)

### Alterado

- Alterado a tabela `autuacao` incluindo join da view `autuacao_serpro` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/526)

## [1.0.2] - 2024-09-06

### Adicionado

- Adicionada a tabela `receita_autuacao` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/194)

## [1.0.1] - 2024-09-04

### Corrigido

- Corrige colunas `status_infracao` e `descricao_situacao_autuacao` e o filtro incremental da tabela autuacao (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/186/)

## [1.0.0] - 2024-08-03

### Adicionado

- Adicionada a tabela `autuacao` e a view `autuacao_citran` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/184)
