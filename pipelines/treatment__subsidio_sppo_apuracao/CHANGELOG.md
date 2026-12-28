# Changelog - treatment__subsidio_sppo_apuracao

## [1.0.16] - 2026-12-23

### Adicionado

- Declara `monitoramento_temperatura` como fonte de dados do selector da apuração V25. A apuração passa a esperar a materialização da auxiliar de temperatura antes de rodar, falhando com `IncompleteDataError` nomeando a fonte em vez de acusar viagens sem temperatura no pré-teste ([#993](https://github.com/RJ-SMTR/pipelines_v3/issues/993)).

## [1.0.15] - 2026-12-21

### Adicionado

- Inclui `dbt_utils__relationships_where__data_id_viagem__viagem_valida` no pré-teste da apuração V25, bloqueando a remuneração quando houver viagem válida do SPPO sem linha em `aux_viagem_temperatura` ([#993](https://github.com/RJ-SMTR/pipelines_v3/issues/993)).

### Alterado

- Exclui de cada pré-teste as variantes de `check_km_planejada` e `test_tecnologia_servico_planejado` do outro modelo de planejamento, que entravam por seleção indireta e repetiam a checagem na janela errada ([#993](https://github.com/RJ-SMTR/pipelines_v3/issues/993)).

## [1.0.14] - 2026-12-18

### Adicionado

- Inclui no pré-teste da apuração V25 o teste `test_resultado_testes_diarios__gps_onibus`, que alerta quando os testes diários de GPS das fontes ativas falharam, geraram alerta ou não rodaram no período da apuração, sem executar novamente esses testes (https://github.com/RJ-SMTR/pipelines_v3/pull/997)

## [1.0.13] - 2026-12-07

### Adicionado

- Inclui um pré-teste que bloqueia a apuração V25 quando houver datas de viagem com seis dias completos ou mais entre o primeiro e o último processamento em `viagem_informada` ([#961](https://github.com/RJ-SMTR/pipelines_v3/issues/961)).

## [1.0.12] - 2026-12-04

### Adicionado

- Inclui `test_consistencia_calendario_manual` e `test_consistencia_calendario__viagem_validacao` no pré-teste da apuração V25 (https://github.com/RJ-SMTR/pipelines_v3/pull/958).

## [1.0.11] - 2026-11-27

### Adicionado

- Inclui `test_consistencia_planejamento_feed` no pré-teste da apuração V25 para validar os feeds GTFS presentes no calendário do intervalo da apuração (https://github.com/RJ-SMTR/pipelines_v3/pull/940).

## [1.0.10] - 2026-10-28

### Alterado

- Exclui do pré-teste os testes com a tag `freshness`, que rodam no `control__model_freshness`, no lugar da exclusão nominal do freshness de `gps_validador` (https://github.com/RJ-SMTR/pipelines_v3/pull/818)

## [1.0.9] - 2026-10-14

### Removido

- Remove as descrições dos testes das constantes; as notificações usam as descrições definidas no dbt (https://github.com/RJ-SMTR/pipelines_v3/pull/763)

## [1.0.8] - 2026-09-10

### Corrigido

- Substitui os dois testes genéricos de nulidade das tecnologias permitidas por um teste singular que valida ambas as colunas e identifica a coluna com nulidade no resultado ([PR #638](https://github.com/RJ-SMTR/pipelines_v3/pull/638), [commit 5a1ca494](https://github.com/RJ-SMTR/pipelines_v3/commit/5a1ca494)).

## [1.0.7] - 2026-09-02

### Adicionado

- Cria `PRE_TEST_V25_SELECT` e o selector `APURACAO_SUBSIDIO_V25_SELECTOR` para a apuração a partir de `DATA_SUBSIDIO_V25_INICIO`, usando `servico_planejado_faixa_horaria` e `viagem_valida` no lugar de `viagem_planejada` e `viagem_completa` (Viagens 2.0). (https://github.com/RJ-SMTR/pipelines_v3/pull/614)
- Adiciona no `PRE_CHECKS_LIST` as descrições do teste singular `test_consistencia_servico_planejado_faixa_horaria` e dos testes de `viagem_valida` para a notificação do Discord. (https://github.com/RJ-SMTR/pipelines_v3/pull/614)

### Alterado

- Define `final_datetime` do selector V14 no dia anterior a `DATA_SUBSIDIO_V25_INICIO`. (https://github.com/RJ-SMTR/pipelines_v3/pull/614)

## [1.0.6] - 2026-09-01

### Adicionado

- Adiciona ao pós-teste o teste `dbt_utils__expression_is_true__irk_tarifa_publica__valor_km_tipo_viagem`. (https://github.com/RJ-SMTR/pipelines_v3/pull/582)

## [1.0.5] - 2026-08-28

### Adicionado

- Adiciona descrições dos testes `unique__snapshot_key__viagem_planejada`, `dbt_utils__mutually_exclusive_ranges__id_veiculo__viagem_completa`, `check_viagem_completa__viagens_remuneradas`, `dbt_utils__not_constant__status__veiculo_dia` e `subsidio_viagens_atualizadas__sumario_servico_dia_historico` para notificação no Discord. (https://github.com/RJ-SMTR/pipelines_v3/pull/588)

## [1.0.4] - 2026-08-20

### Adicionado

- Adiciona descrições dos testes de `viagem_completa` no `PRE_CHECKS_LIST` para notificação no Discord. (https://github.com/RJ-SMTR/pipelines_v3/pull/522)

## [1.0.3] - 2026-07-28

### Adicionado

- Adiciona descrições dos testes `sumario_servico_dia_tipo_soma_km__km_apurada__sumario_servico_dia_tipo` e `sumario_servico_dia_tipo_soma_km__km_apurada_dia__sumario_servico_dia_pagamento`. (https://github.com/RJ-SMTR/pipelines_v3/pull/443)

## [1.0.2] - 2026-06-02

### Adicionado

- Adiciona parâmetro `test_only` (https://github.com/RJ-SMTR/pipelines_v3/pull/223)

## [1.0.1] - 2026-05-22

### Corrigido

- Ajusta horários de `DATA_SUBSIDIO_V9_INICIO`, `DATA_SUBSIDIO_V14_INICIO` e `SUBSIDIO_INITIAL_DATETIME` para coincidir com o horário do schedule (https://github.com/RJ-SMTR/pipelines_v3/pull/209)

## [1.0.0] - 2026-05-14

### Adicionado

- Cria flow `treatment__subsidio_sppo_apuracao` (https://github.com/RJ-SMTR/pipelines_v3/pull/185)
