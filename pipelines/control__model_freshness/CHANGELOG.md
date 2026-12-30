# Changelog

## [1.2.3] - 2026-12-28

### Alterado

- Separa, na notificação do Discord, as tabelas desatualizadas dos testes com erro de execução (https://github.com/RJ-SMTR/pipelines_v3/pull/1030)
- Falha o flow, após a notificação, quando algum teste do dbt termina com `ERROR` (https://github.com/RJ-SMTR/pipelines_v3/pull/1030)

### Corrigido

- Notifica os testes do dbt com `ERROR`, que antes interrompiam o flow com `KeyError` sem enviar a notificação (https://github.com/RJ-SMTR/pipelines_v3/pull/1030)
- Mostra o nome da tabela, e não o da coluna, na notificação de testes sem a query compilada (https://github.com/RJ-SMTR/pipelines_v3/pull/1030)

## [1.2.2] - 2026-10-28

### Adicionado

- Inclui no monitoramento diário (`tag:daily`) o freshness de `servico_planejado_faixa_horaria`, com notificação no Discord quando o planejamento diário está atrasado (https://github.com/RJ-SMTR/pipelines_v3/pull/818)

## [1.2.1] - 2026-10-14

### Alterado

- Usa os resultados dos testes devolvidos por `run_dbt_tests`, sem reprocessar os logs do dbt (https://github.com/RJ-SMTR/pipelines_v3/pull/748)

## [1.2.0] - 2026-08-27

### Adicionado

- Adiciona a ingestão dos artefatos dbt no OpenMetadata após os testes de freshness dos modelos (https://github.com/RJ-SMTR/pipelines_v3/pull/579)

## [1.1.5] - 2026-08-17

### Adicionado

- Adiciona à execução diária os testes `planejamento_gtfs_freshness` dos modelos `viagem_planejada_planejamento` e `viagem_planejada_planejamento_dia`. (https://github.com/RJ-SMTR/pipelines_v3/pull/478)

## [1.1.4] - 2026-07-21

### Alterado

- Ajusta a janela de `date_range` dos testes de freshness por tag: `tag:hourly` usa 2h e `tag:daily` usa 1 dia (https://github.com/RJ-SMTR/pipelines_v3/pull/406)

## [1.1.3] - 2026-06-26

### Alterado

- Ativa o schedule daily do flow (https://github.com/RJ-SMTR/pipelines_v3/pull/317)

## [1.1.2] - 2026-06-24

### Alterado

- Altera para o minuto 30 o agendamento hourly do flow em produção (https://github.com/RJ-SMTR/pipelines_v3/pull/310)
- Passa o ambiente resolvido para `setup_dbt_queries`, mantendo o checkout de `queries/` consistente com a regra de deploy de dev/prod. (https://github.com/RJ-SMTR/pipelines_v3/pull/292)

## [1.1.1] - 2026-06-12

### Adicionado

- Adiciona type hints nos parâmetros do flow (https://github.com/RJ-SMTR/pipelines_v3/pull/247)

## [1.1.0] - 2026-05-27

### Adicionado

- Adiciona tasks `setup_dbt_queries` e `install_dbt_packages` para download da pasta `queries/` e instalação de pacotes dbt em runtime (https://github.com/RJ-SMTR/pipelines_v3/pull/214)

## [1.0.1] - 2026-05-21

### Adicionado

- Substitui `datetime.now()` por `get_scheduled_timestamp()` e amplia janela de teste de 1h para 2h para evitar race condition com captura na virada do dia (https://github.com/RJ-SMTR/pipelines_v3/pull/202)

## [1.0.0] - 2026-05-13

### Adicionado

- Cria flow `control__model_freshness` (https://github.com/RJ-SMTR/pipelines_v3/pull/181)
