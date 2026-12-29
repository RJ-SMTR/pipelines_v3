# Changelog - capture__jae_transacao_ordem

## [1.1.2] - 2026-12-28

### Removido

- Deleta o arquivo `tasks.py`, sem uso desde a versão 1.1.1 (https://github.com/RJ-SMTR/pipelines_v3/pull/1026)

## [1.1.1] - 2026-12-03

### Alterado

- Altera task de geração de extractor para `create_payment_order_check_jae_extractor` (https://github.com/RJ-SMTR/pipelines_v3/pull/954)

## [1.1.0] - 2026-12-02

### Adicionado

- Adiciona novos schedules para recaptura (https://github.com/RJ-SMTR/pipelines_v3/pull/944)
- Cria task `create_transacao_ordem_extractor` adicionando a lógica de falhar caso não tenha a ordem do dia (https://github.com/RJ-SMTR/pipelines_v3/pull/944)

## [1.0.1] - 2026-06-12

### Adicionado

- Adiciona type hints nos parâmetros do flow (https://github.com/RJ-SMTR/pipelines_v3/pull/247)

## [1.0.0] - 2026-03-11

### Adicionado

- Cria flow `capture__jae_transacao_ordem` (https://github.com/RJ-SMTR/pipelines_v3/pull/77)
