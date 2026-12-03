# Changelog - capture__jae_integracao

## [1.1.0] - 2026-12-03

### Adicionado

- Adiciona novos schedules para recaptura (https://github.com/RJ-SMTR/pipelines_v3/pull/944)
- Cria task `create_transacao_ordem_extractor` adicionando a lógica de falhar caso não tenha a ordem do dia (https://github.com/RJ-SMTR/pipelines_v3/pull/944)

### Alterado

- Altera task de geração de extractor para `create_payment_order_check_jae_extractor`
- Altera schedule principal para 10h

## [1.0.1] - 2026-06-12

### Adicionado

- Adiciona type hints nos parâmetros do flow (https://github.com/RJ-SMTR/pipelines_v3/pull/247)

## [1.0.0] - 2026-02-26

### Adicionado

- Cria flow `capture__jae_integracao` (https://github.com/RJ-SMTR/pipelines_v3/pull/58)
