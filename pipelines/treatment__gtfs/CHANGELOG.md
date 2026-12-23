# Changelog - treatment__gtfs

## [1.0.7] - 2026-12-23

### Alterado

- Exclui o `test_completude_servico_planejado_faixa_horaria` dos testes do GTFS, pois o fluxo não materializa `servico_planejado_faixa_horaria` (https://github.com/RJ-SMTR/pipelines_v3/pull/1020)


## [1.0.6] - 2026-12-09

### Adicionado

- Inclui o teste de sobreposição entre shapes regulares e alternativos nos pós-testes do feed GTFS. Uma falha impede o disparo do subfluxo de planejamento diário por essa execução. (https://github.com/RJ-SMTR/pipelines_v3/pull/975)

## [1.0.5] - 2026-12-07

### Alterado

- Exclui o `test_consistencia_calendario_manual` e o `test_consistencia_calendario__viagem_validacao` dos testes do feed (https://github.com/RJ-SMTR/pipelines_v3/pull/958)

## [1.0.4] - 2026-10-28

### Alterado

- Inclui o `test_consistencia_planejamento_feed` nos testes do feed e exclui os testes com a tag `freshness`, que rodam no `control__model_freshness` (https://github.com/RJ-SMTR/pipelines_v3/pull/818)

## [1.0.3] - 2026-10-21

### Alterado

- O título das notificações dos testes dbt no Google Chat e no Discord mostra o feed testado (`data_versao_gtfs`), em vez da janela de execução; no Google Chat, o nome do selector sai do título, como no Discord (https://github.com/RJ-SMTR/pipelines_v3/pull/786)
- Os testes dbt notificados passam a incluir o `not_null` e o relationship de `shape_id` em `staging_trips`, que substituem o `test_shape_id_gtfs` de `trips_gtfs`, o teste de regex de `trip_headsign` e os relationships de `route_id` e `service_id` em `staging_trips`, os relationships de `stop_times` e `frequencies`, os relationships de `tipo_os` e `servico` entre os stagings de trajetos alternativos e de faixas horárias da OS e o teste de `extensao` positiva na faixa horária (https://github.com/RJ-SMTR/pipelines_v3/pull/781)

## [1.0.2] - 2026-10-19

### Adicionado

- Configura o webhook `google_chat_planejamento` para notificar no Google Chat as falhas dos testes dbt em produção, mantendo as notificações no Discord (https://github.com/RJ-SMTR/pipelines_v3/pull/773)

## [1.0.1] - 2026-10-14

### Removido

- Remove as descrições dos testes das constantes; as notificações usam as descrições definidas no dbt (https://github.com/RJ-SMTR/pipelines_v3/pull/763)

## [1.0.0] - 2026-10-08

### Adicionado

- Cria o flow de materialização do GTFS sobre o flow genérico de tratamento, com o selector `gtfs` (https://github.com/RJ-SMTR/pipelines_v3/pull/736)
