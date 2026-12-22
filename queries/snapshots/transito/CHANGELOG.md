# Changelog - snapshots/transito

## [1.0.1] - 2026-12-21

### Alterado

- `snapshot_autuacao` passa a processar só as partições de `autuacao` modificadas no período de tratamento, com a nova configuração `use_date_range` na macro `get_modified_partitions_snapshot`. Com a variável `use_partition_dates`, o filtro inclui também as partições com data no intervalo informado ([#1009](https://github.com/RJ-SMTR/pipelines_v3/pull/1009)).

## [1.0.0] - 2025-04-14

### Adicionado

- Cria snapshot `snapshot_transito_autuacao` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/547)
