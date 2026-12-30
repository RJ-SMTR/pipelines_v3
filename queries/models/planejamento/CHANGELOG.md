# Changelog - planejamento

## [1.12.10] - 2026-12-28

### Adicionado

- Adiciona `test_tecnologia_servico_planejado__servico_planejado_faixa_horaria`, com severidade `warn`, para serviço SPPO planejado sem cadastro de tecnologia vigente a partir de 01/08/2026 (https://github.com/RJ-SMTR/pipelines_v3/pull/1007)

### Alterado

- Altera `test_consistencia_planejamento_feed` para não acusar divergências de partidas e quilometragem no feed de 31/12/2026. A ausência de partidas no GTFS continua sendo acusada (https://github.com/RJ-SMTR/pipelines_v3/pull/1034)

## [1.12.9] - 2026-12-23

### Adicionado

- Adiciona o teste `test_completude_servico_planejado_faixa_horaria` para identificar serviços com viagens no GTFS ativas na data, conforme o calendário, que não constam em `servico_planejado_faixa_horaria`, inclusive os do sistema RIO (https://github.com/RJ-SMTR/pipelines_v3/pull/1020)

### Corrigido

- O `calendario` passa a escolher os calendários do Plano Verão (`S/U/D/F_VERAO` e `S/U/D/F_REG_VERAO`) pelo `tipo_dia` do calendário manual, quando informado, e não pelo dia da semana. Antes, esses calendários não eram ativados em dias úteis tratados como sábado ou domingo, como 24/12/2026 e 25/12/2026 (https://github.com/RJ-SMTR/pipelines_v3/pull/1016)
- Referencia primeiro a tabela testada em `test_consistencia_planejamento_feed` (`viagem_planejada_planejamento`) e `test_completude_viagem_planejada_gtfs_sem_os` (`viagem_planejada_planejamento_dia`) para associar os testes a elas no OpenMetadata (https://github.com/RJ-SMTR/pipelines_v3/pull/1017)
- O teste `check_km_planejada` passa a tratar quilometragem nula e zero como equivalentes e deixa de acusar faixas zeradas tanto na OS quanto no planejamento (https://github.com/RJ-SMTR/pipelines_v3/pull/1020)

## [1.12.8] - 2026-12-21

### Alterado

- Altera `test_consistencia_planejamento_feed` para não acusar divergências de partidas e quilometragem nos feeds de 24/12/2026 e 26/12/2026 com `tipo_os` `Atípico`, inclusive nas viagens sem ordem de serviço desses feeds. A ausência de partidas no GTFS continua sendo acusada (https://github.com/RJ-SMTR/pipelines_v3/pull/1008).

## [1.12.7] - 2026-12-09

### Adicionado

- Adiciona o teste `test_shape_regular_e_alternativo_gtfs` para identificar viagens planejadas cujo shape regular também aparece entre seus trajetos alternativos no mesmo feed. (https://github.com/RJ-SMTR/pipelines_v3/pull/975)

## [1.12.6] - 2026-12-07

### Corrigido

- Os calendários do Plano Verão do GTFS passam a valer conforme o `tipo_os`: `S/U/D/F_VERAO` somente para a OS de `Verão` e `S/U/D/F_REG_VERAO` somente para as demais OS. A regra fica na nova macro `service_id_tipo_os_compativel` e é aplicada no `calendario` (filtra os `service_ids` do dia) e no `viagem_planejada_planejamento` (liga a viagem à OS do `tipo_os` correspondente), evitando que as viagens dos dois calendários sejam somadas no mesmo dia. (https://github.com/RJ-SMTR/pipelines_v3/pull/970)
- O `calendario` ignora as exceções do `calendar_dates` para os calendários do Plano Verão: a ativação passa a ser definida somente pelo `tipo_os` do calendário manual. (https://github.com/RJ-SMTR/pipelines_v3/pull/970)

## [1.12.5] - 2026-12-04

### Adicionado

- Adiciona `test_consistencia_calendario_manual` para identificar datas em que o `calendario` diverge da última captura da planilha do calendário manual (https://github.com/RJ-SMTR/pipelines_v3/pull/958).

## [1.12.4] - 2026-12-03

### Corrigido

- Corrige `test_consistencia_planejamento_feed` e `dbt_expectations__expect_table_aggregation_to_equal_other_table__trajetos_alternativos__viagem_planejada_planejamento` para validar somente serviços do SPPO (https://github.com/RJ-SMTR/pipelines_v3/pull/931).
- No pré-teste do subsídio, `test_consistencia_planejamento_feed` valida apenas as combinações `(feed_start_date, tipo_dia, tipo_os)` vigentes no `calendario`, removendo falsos positivos de tipos de dia herdados do feed (https://github.com/RJ-SMTR/pipelines_v3/pull/931).

### Alterado

- Extrai a classificação de `sistema` de `aux_trips` para a macro `sistema_gtfs_case` (https://github.com/RJ-SMTR/pipelines_v3/pull/931).

## [1.12.3] - 2026-12-02

### Alterado

- No pré-teste V25 do subsídio, `test_consistencia_planejamento_feed` valida os feeds GTFS presentes no calendário do intervalo da apuração. No flow do GTFS, valida o feed informado em `data_versao_gtfs` (https://github.com/RJ-SMTR/pipelines_v3/pull/940).

### Adicionado

- Adiciona `test_consistencia_shapes_planejamento` para identificar divergências de shapes regulares e alternativos entre `viagem_planejada_dia` e `servico_planejado_faixa_horaria`, por data, feed, sistema, serviço e sentido. (https://github.com/RJ-SMTR/pipelines_v3/pull/952)

### Corrigido

- Estende a janela de `servico_planejado_faixa_horaria` e de `aux_os_sppo_faixa_horaria_sentido_dia` até dois dias após a data final solicitada, alinhando as partições ao planejamento diário. (https://github.com/RJ-SMTR/pipelines_v3/pull/952)

## [1.12.2] - 2026-11-27

### Alterado

- `test_consistencia_planejamento_feed` tolera divergências de partidas e quilometragem fora de domingo no feed `2026-11-15`, pois a OS foi emitida apenas para domingo (demais tipos de dia zerados); a ausência de partidas no GTFS continua sendo acusada. Solicitado pela TR/SUBTOP/CGR (Felipe Coriolano Siqueira) em 27/11/2026, 16:38 (https://github.com/RJ-SMTR/pipelines_v3/pull/937)
- Torna as exceções de `test_consistencia_planejamento_feed` null-safe com `coalesce(..., false)`, para que `tipo_dia`/`tipo_os` nulos não escondam divergências; recupera divergências de domingo omitidas no feed `2026-11-15` (https://github.com/RJ-SMTR/pipelines_v3/pull/937)

## [1.12.1] - 2026-11-23

### Alterado

- Em `test_check_km_planejada.sql`, troca `!=` por `IS DISTINCT FROM` para sinalizar distância planejada nula ou divergente quando há quilometragem na Ordem de Serviço (OS). As exceções usam a data operacional, `tipo_dia` e `tipo_os` da faixa planejada. Se a faixa estiver ausente, usam o calendário. Para o período anterior a Viagens 2.0, usam `subsidio_data_versao_efetiva`. O teste sinaliza faixas ausentes com partidas previstas na OS mesmo em dias de exceção (https://github.com/RJ-SMTR/pipelines_v3/pull/904)

## [1.12.0] - 2026-11-18

### Adicionado

- Adiciona três colunas indicadoras booleanas (`indicador_partidas_divergente`, `indicador_quilometragem_divergente` e `indicador_ausencia_partidas_gtfs`) à saída de `test_consistencia_planejamento_feed`, que explicitam o motivo de cada divergência, agilizando o troubleshooting sem alterar a lógica de agregação nem o conjunto de linhas acusadas (https://github.com/RJ-SMTR/pipelines_v3/pull/875)

### Alterado

- `test_consistencia_planejamento_feed` passa a tolerar as divergências de partidas e quilometragem do Ponto Facultativo a partir do feed `2026-11-07` e a OS de Verão a partir do feed `2026-11-14`, conforme solicitado pela TR/SUBTOP/CGR em 09/11/2026, 17:55 (https://github.com/RJ-SMTR/pipelines_v3/pull/875)
- `test_consistencia_planejamento_feed` passa a acusar sempre as faixas em que a OS tem partidas e o GTFS não tem nenhuma, inclusive nos casos tolerados (eleições, Ponto Facultativo e Verão) (https://github.com/RJ-SMTR/pipelines_v3/pull/875)

## [1.11.3] - 2026-11-17

### Alterado

- O teste `dbt_expectations__expect_table_aggregation_to_equal_other_table__servico_sentido__ordem_servico_trajeto_alternativo_sentido` passa a verificar apenas os feeds anteriores a `DATA_SUBSIDIO_V25_INICIO`, já que `ordem_servico_trips_shapes_gtfs` deixa de ser materializado a partir dessa data (https://github.com/RJ-SMTR/pipelines_v3/pull/889)

## [1.11.2] - 2026-10-28

### Adicionado

- Adiciona o teste `dbt_expectations__expect_row_values_to_have_recent_data__datetime_ultima_atualizacao__servico_planejado_faixa_horaria`, que verifica se a partição da data atual de `servico_planejado_faixa_horaria` foi materializada nas últimas 24 horas; o teste roda no monitoramento diário do `control__model_freshness` (tags `freshness` e `daily`), que notifica no Discord quando o `planejamento_diario` não atualiza o planejamento (https://github.com/RJ-SMTR/pipelines_v3/pull/818)
- Adiciona o teste `test_consistencia_planejamento_feed`, que compara as partidas e a quilometragem das viagens de `viagem_planejada_planejamento` com `ordem_servico_faixa_horaria_sentido` por `feed_start_date`, `tipo_dia`, `tipo_os`, `servico`, `sentido` e faixa horária, com exceção dos feeds das eleições (`2026-10-04` e `2026-10-25`) e do Ponto Facultativo dos feeds `2026-10-24` e `2026-10-26` (https://github.com/RJ-SMTR/pipelines_v3/pull/818)

### Removido

- Remove o teste `test_consistencia_servico_planejado_faixa_horaria`, que consultava `servico_planejado_faixa_horaria`, atualizada apenas pelo `planejamento_diario`, e por isso falhava nos testes do GTFS; a consistência do feed com a OS passa a ser verificada pelo `test_consistencia_planejamento_feed`, e a da tabela com a OS segue coberta pelo `check_km_planejada__servico_planejado_faixa_horaria` no pré-teste do subsídio (https://github.com/RJ-SMTR/pipelines_v3/pull/818)

## [1.11.1] - 2026-10-27

### Alterado

- Otimiza o processamento do modelo `aux_segmento_shape` (https://github.com/RJ-SMTR/pipelines_v3/pull/809)

## [1.11.0] - 2026-10-21

### Adicionado

- Cria `staging_ordem_servico_faixa_horaria_sentido`, com as colunas do arquivo bruto do anexo de faixas horárias da OS, usado na geração do contrato de dados (https://github.com/RJ-SMTR/pipelines_v3/pull/781)
- Adiciona os testes `dbt_utils.relationships_where` de `tipo_os` entre `staging_ordem_servico_trajeto_alternativo_sentido` e `staging_ordem_servico_faixa_horaria_sentido`, nas duas direções, e de `servico`, do trajeto alternativo para a faixa horária, e o teste de regex de `extensao` positiva em `staging_ordem_servico_faixa_horaria_sentido` (https://github.com/RJ-SMTR/pipelines_v3/pull/781)

### Alterado

- `ordem_servico_faixa_horaria_sentido` passa a ler de `staging_ordem_servico_faixa_horaria_sentido`, e a descrição de `servico` passa a ser a mesma do trajeto alternativo (`servico_variacao`) (https://github.com/RJ-SMTR/pipelines_v3/pull/781)

## [1.10.0] - 2026-10-19

### Adicionado

- Classifica viagens com `service_id` de prefixo `F_` como ponto facultativo em `viagem_planejada_planejamento` (https://github.com/RJ-SMTR/pipelines_v3/pull/773)

### Corrigido

- Ajusta `calendario` para permitir serviços `F_` da programação semanal somente em datas definidas manualmente como ponto facultativo, preservando as inclusões e remoções de `calendar_dates` e a prioridade do calendário manual (https://github.com/RJ-SMTR/pipelines_v3/pull/773)
- Limita a conversão dos identificadores para `F_` aos feeds a partir de `DATA_GTFS_V6_INICIO` (`2026-10-19`), preserva os identificadores dos feeds antigos e elimina repetições no array de serviços (https://github.com/RJ-SMTR/pipelines_v3/pull/773)

## [1.9.3] - 2026-10-14

### Corrigido

- Corrige os trajetos alternativos do Sistema RIO em `viagem_planejada_planejamento`, usando a extensão de `extensao_shape` quando a extensão da Ordem de Serviço estiver nula ou zerada e associando viagens e alternativas com `tipo_os` nulo (https://github.com/RJ-SMTR/pipelines_v3/pull/766)

## [1.9.2] - 2026-10-14

### Adicionado

- Adiciona a descrição dos testes no `config.description` do schema, usada nas notificações dos testes (https://github.com/RJ-SMTR/pipelines_v3/pull/763)

## [1.9.1] - 2026-10-13

### Alterado

- Alterada condição de teste para no caso do feed de `2026-10-04`, em razão da eleição, considere a alteração de sentido para "C" em relação ao Anexo II no teste `dbt_expectations__expect_table_aggregation_to_equal_other_table__servico_sentido__ordem_servico_trajeto_alternativo_sentido` e considere as partidas e quilometragem no GTFS apenas do sistema RIO no teste `test_consistencia_servico_planejado_faixa_horaria`. Neste feed, há diferenças na quantidade de partidas e quilometragem entre OS e GTFS, a pedido da TR/SUBTOP/CGR em razão das especificidades do feed eleitoral (https://github.com/RJ-SMTR/pipelines_v3/pull/760 e https://github.com/RJ-SMTR/pipelines_v3/pull/756)

## [1.9.0] - 2026-10-08

### Alterado

- Altera a origem dos modelos `ordem_servico_faixa_horaria`, `ordem_servico_faixa_horaria_sentido` e `ordem_servico_trajeto_alternativo_sentido` de `br_rj_riodejaneiro_gtfs_staging` para `source_gtfs` (https://github.com/RJ-SMTR/pipelines_v3/pull/736)
- Trata `data_versao` como `DATE` e remove os casts redundantes (https://github.com/RJ-SMTR/pipelines_v3/pull/736)

## [1.8.10] - 2026-09-30

### Adicionado

- Adiciona `tipo_bilhete_unico` nos modelos `aux_matriz_integracao_modo.sql`, `matriz_reparticao_tarifaria.sql` e `matriz_integracao.sql` (https://github.com/RJ-SMTR/pipelines_v3/pull/313)
- Adiciona transferências BUM no modelo `matriz_integracao.sql` (https://github.com/RJ-SMTR/pipelines_v3/pull/313)
- Adiciona tratamento das colunas de quarta perna no modelo `matriz_reparticao_tarifaria.sql` (https://github.com/RJ-SMTR/pipelines_v3/pull/313)
- Cria modelo `matriz_integracao_servico_modo.sql` (https://github.com/RJ-SMTR/pipelines_v3/pull/313)

## [1.8.9] - 2026-09-10

### Alterado

- Substitui os testes genéricos de nulidade das tecnologias permitidas por um teste singular que valida as colunas `maior_tecnologia_permitida` e `menor_tecnologia_permitida` ([PR #638](https://github.com/RJ-SMTR/pipelines_v3/pull/638), [commit 5a1ca494](https://github.com/RJ-SMTR/pipelines_v3/commit/5a1ca494)).

## [1.8.8] - 2026-08-28

### Alterado

- Ajusta `servico_planejado_faixa_horaria` para partir das viagens planejadas e preservar seus metadados de sistema, modo, feed e extensão ao associá-las às faixas horárias da Ordem de Serviço (https://github.com/RJ-SMTR/pipelines_v3/pull/577)

## [1.8.7] - 2026-08-26

### Adicionado

- Adiciona o teste `dbt_utils.unique_combination_of_columns` em `ordem_servico_faixa_horaria_sentido`(https://github.com/RJ-SMTR/pipelines_v3/pull/574)

## [1.8.6] - 2026-08-17

### Adicionado

- Adiciona testes `dbt_expectations.expect_table_aggregation_to_equal_other_table` para os trajetos alternativos em `viagem_planejada_planejamento` e `viagem_planejada_planejamento_dia` (https://github.com/RJ-SMTR/pipelines_v3/pull/478)
- Adiciona o teste `planejamento_gtfs_freshness` para validar que feeds GTFS com `feed_update_datetime` na janela foram materializados em `viagem_planejada_planejamento` e `viagem_planejada_planejamento_dia` com o `feed_start_date` esperado e partição gravada após a atualização do feed (https://github.com/RJ-SMTR/pipelines_v3/pull/478)
- Adiciona o teste `test_consistencia_servico_planejado_faixa_horaria` para comparar os totais de partidas e quilometragem dos serviços planejados com a Ordem de Serviço. (https://github.com/RJ-SMTR/pipelines_v3/pull/478)

### Alterado

- Adiciona as colunas `consorcio`, `sistema` e `vista` aos modelos `viagem_planejada_planejamento`, `viagem_planejada_planejamento_dia` e `servico_planejado_faixa_horaria`, inclui `vista` nos trajetos alternativos e remove os campos redundantes `evento` e `indicador_trajeto_alternativo` das estruturas de trajetos regulares (https://github.com/RJ-SMTR/pipelines_v3/pull/519)

## [1.8.5] - 2026-08-14

### Corrigido

- Ajusta os modelos `viagem_planejada_planejamento` e `viagem_planejada_planejamento_dia` para processar somente o feed atual e manter partidas com horários iguais ou superiores a 24:00:00 associadas ao mesmo dia operacional, normalizando `horario_partida` com módulo 24 (https://github.com/RJ-SMTR/pipelines_v3/pull/516)

## [1.8.4] - 2026-07-31

### Corrigido

- Corrigido o teste `dbt_expectations.expect_table_aggregation_to_equal_other_table__servico_sentido__ordem_servico_trajeto_alternativo_sentido` para tratar corretamente os sentidos circulares, considerando-os como sentido de ida (I) ao invés de circular (C) (https://github.com/RJ-SMTR/pipelines_v3/pull/468)

## [1.8.3] - 2026-07-30

### Adicionado

- Adiciona o teste `dbt_expectations.expect_column_values_to_match_regex__evento__ordem_servico_trajeto_alternativo_sentido` no modelo `ordem_servico_trajeto_alternativo_sentido` (planejamento) e registra `dbt_expectations.expect_column_values_to_match_regex__evento__ordem_servico_trajeto_alternativo_sentido_staging` (https://github.com/RJ-SMTR/pipelines_v3/pull/411)
- Adiciona o teste `dbt_utils.relationships_where__servico_evento__ordem_servico_trajeto_alternativo_sentido` para validar que todo `(servico, evento)` da OS existe em `trips_gtfs` (https://github.com/RJ-SMTR/pipelines_v3/pull/411)
- Adiciona o teste `dbt_expectations.expect_table_aggregation_to_equal_other_table__servico_sentido__ordem_servico_trajeto_alternativo_sentido` para validar que a quantidade distinta de `evento` por `(servico, sentido)` em `ordem_servico_trajeto_alternativo_sentido` é igual à quantidade distinta de eventos extraídos de `vista` em `ordem_servico_trips_shapes` (https://github.com/RJ-SMTR/pipelines_v3/pull/411)

## [1.8.2] - 2026-07-09

### Alterado

- Alterado o `tipo_dia` no modelo `aux_calendario_manual.sql` de `2026-06-29` -> `Ponto Facultativo` DECRETO RIO Nº 58230 DE 24 DE JUNHO DE 2026 (https://github.com/RJ-SMTR/pipelines_v3/pull/364)

## [1.8.1] - 2026-06-24

### Adicionado

- Adiciona leitura do calendário manual pela tabela `source_smtr.calendario_manual` a partir de `data_inicio_calendario_sheets` no modelo `aux_calendario_manual`, preservando o histórico hardcoded antes da data de corte. (https://github.com/RJ-SMTR/pipelines_v3/pull/306)
- Adiciona a coluna `subtipo_dia` ao calendário manual e passa a priorizá-la no modelo `calendario`. (https://github.com/RJ-SMTR/pipelines_v3/pull/306)

### Alterado

- Ajusta filtros de `servico_planejado_faixa_horaria` para não materializar dados quando não há feeds GTFS no intervalo incremental. (https://github.com/RJ-SMTR/pipelines_v3/pull/306)

## [1.7.5] - 2026-06-23

### Alterado

- Estende a materialização incremental do modelo `calendario` até o fim do mês seguinte por padrão, mantendo materialização exata apenas quando `materializar_periodo_exato=true`. (https://github.com/RJ-SMTR/pipelines_v3/pull/292)
- Estende a janela de `viagem_planejada_planejamento_dia` até D+2. (https://github.com/RJ-SMTR/pipelines_v3/pull/292)

## [1.7.4] - 2026-06-22

### Alterado

- Alterado o `tipo_os` no modelo `aux_calendario_manual.sql` para os dias `2026-06-13` -> `Copa_13_Junho`, `2026-06-19` -> `Copa_19_Junho`, `2026-06-24` -> `Copa_24_Junho`,  conforme Processo SEI 000399.016030/2026-59. (https://github.com/RJ-SMTR/pipelines_v3/pull/307)

## [1.7.3] - 2026-06-11

### Adicionado

- Cria modelo `viagem_planejada_planejamento_dia` com viagens planejadas por dia (https://github.com/RJ-SMTR/pipelines_v3/pull/101)
- Cria modelos `aux_ordem_servico_diaria_v1` e `aux_ordem_servico_diaria_v2` para separar lógica de cálculo da ordem de serviço diária por versão do GTFS (https://github.com/RJ-SMTR/pipelines_v3/pull/101)
- Cria modelos `aux_trajeto_alternativo_sentido`, `aux_trajeto_alternativo_sentido_v1` e `aux_trajeto_alternativo_sentido_v2` para separar lógica de tratamento do anexo de trajeto alternativo por versão do GTFS (https://github.com/RJ-SMTR/pipelines_v3/pull/101)
- Cria modelo `aux_trips` em substituição ao `aux_trips_dia`, com trajeto alternativo por sentido e join com `aux_ordem_servico_horario_tratado` por sentido (https://github.com/RJ-SMTR/pipelines_v3/pull/101)
- Adiciona testes de unicidade nos modelos `viagem_planejada_planejamento` e `viagem_planejada_planejamento_dia` (https://github.com/RJ-SMTR/pipelines_v3/pull/101)

### Alterado

- Refatora modelo `viagem_planejada_planejamento` para ser particionado por `feed_start_date` (quadro horário por tipo de dia), removendo a coluna `data` e a dependência da tabela `calendario`, e adicionando a coluna `trajetos_alternativos` (https://github.com/RJ-SMTR/pipelines_v3/pull/101)
- Refatora modelo `aux_ordem_servico_diaria` para utilizar novos modelos versionados (`v1` e `v2`) com separação pela variável `DATA_GTFS_V4_INICIO` (https://github.com/RJ-SMTR/pipelines_v3/pull/101)
- Altera modelos `aux_frequencies_horario_tratado` (`start_time`/`end_time` -> `start_seconds`/`end_seconds`) e `aux_stop_times_horario_tratado` (`arrival_time` -> `arrival_seconds`) para representar horários em segundos (int64) ao invés de `interval` (https://github.com/RJ-SMTR/pipelines_v3/pull/101)
- Altera modelo `servico_planejado_faixa_horaria` para utilizar `viagem_planejada_planejamento_dia` como fonte (https://github.com/RJ-SMTR/pipelines_v3/pull/101)

### Removido

- Remove modelo `aux_trips_dia`, substituído por `aux_trips` (https://github.com/RJ-SMTR/pipelines_v3/pull/101)

## [1.7.2] - 2026-06-09

### Alterado

- Alterado o `tipo_os` no modelo `aux_calendario_manual.sql` para o dia `2026-05-17` -> `Oper_634`, conforme Processo SEi 000399.011715/2026-17, e `tipo_dia` para o dia `2026-06-04` -> `Domingo` devido ao feriado de Corpus Christi e `2026-06-05` -> `Ponto Facultativo` conforme DECRETO RIO Nº 58105 DE 27 DE MAIO DE 2026 (https://github.com/RJ-SMTR/pipelines_v3/pull/234)

## [1.7.1] - 2026-05-22

### Alterado

- Alterado o `tipo_os` no modelo `aux_calendario_manual.sql` para o dia `2026-05-02` -> `Shakira_02-05` e para o dia `2026-05-03` -> `Shakira_03-05` conforme Processo SEI 000399.009326/2026-13 (https://github.com/RJ-SMTR/pipelines_v3/pull/204)

## [1.7.0] - 2026-05-04

### Alterado

- Alterado o `tipo_dia` no modelo `aux_calendario_manual.sql` de `2024-04-24` -> `Ponto Facultativo` conforme DECRETO RIO Nº 57867 DE 13 DE ABRIL DE 2026 (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/145)

## [1.6.9] - 2026-03-31

### Alterado

- Altera lógica das colunas `data_inicio_matriz` e `data_fim_matriz` no modelo `matriz_reparticao_tarifaria.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1356)

## [1.6.8] - 2026-03-23

### Alterado

- Alterado o `tipo_dia` no modelo `aux_calendario_manual.sql` de `2025-10-31` -> `Ponto Facultativo` conforme Recurso SMTR202511005101 (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1337)


## [1.6.7] - 2026-03-19

### Alterado

- Alterados no modelo `aux_calendario_manual` o `tipo_os` de `2026-03-14` para `Term_Marg` conforme `Processo 000399.003413/2026-67` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1334)

## [1.6.6] - 2026-03-13

### Corrigido

- Corrigida a conversão do valor da coluna `partidas` para int64 no modelo `ordem_servico_faixa_horaria_sentido` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1324)

## [1.6.5] - 2026-03-09

### Alterado

- Alterados no modelo `aux_calendario_manual` o `tipo_os` de `2026-02-21`, `2026-02-22` para `Verão` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1304)

## [1.6.4] - 2026-02-25

### Alterado

- Altera lógica de interseção no modelo `segmento_shape` para impedir redução de buffer no primeiro e último segmento, recortando apenas segmentos intermediários (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1240)

## [1.6.3] - 2026-02-23

### Alterado

- Alterados no modelo `aux_calendario_manual` o `tipo_os` de `2026-02-07`, `2026-02-08`, `2026-02-14`, `2026-02-15`, `2026-02-16`, `2026-02-17` e `2026-02-18` para `Verão`, dia `2026-02-13` o `tipo_dia` para `Ponto Facultativo`, dias `2026-02-16` e `2026-02-17` o `tipo_dia` para `Domingo` e dia `2026-02-18` o `tipo_dia` para `Sabado`(https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1258)

## [1.6.2] - 2026-02-09

### Alterado

- Altera lógica incremental do modelo `viagem_planejada_planejamento` para `insert_overwrite` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1161)

## [1.6.1] - 2026-02-02

### Alterado

- Alterados no modelo `aux_calendario_manual` o `tipo_os` de `2026-01-17`, `2026-01-18`, `2026-01-31` e `2026-02-01` para `Verão` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1203)

## [1.6.0] - 2026-01-13

### Adicionado

- Cria modelos `tarifa_publica.sql` e `aux_matriz_transferencia.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1162)

### Alterado

- Altera tarifa hardcoded no modelo `aux_matriz_integracao_modo.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1162)

## [1.5.9] - 2026-01-09

### Alterado

- Alterados no modelo `aux_calendario_manual` o `tipo_os` de `2025-12-20`, `2025-12-21`, `2025-12-27`, `2025-12-28`, `2026-01-03`, `2026-01-04`, `2026-01-10` e `2026-01-11` para `Verão` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1165)

## [1.5.8] - 2026-01-07

### Adicionado

- Corrige as colunas `sentido` e `evento` no modelo `ordem_servico_trajeto_alternativo_sentido` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1156)

## [1.5.7] - 2025-12-26

### Adicionado

- Adiciona as descrições do modelo `ordem_servico_faixa_horaria_sentido` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1119)
- Criado o modelo `ordem_servico_trajeto_alternativo_sentido`(https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1050)

## [1.5.6] - 2025-12-19

### Alterado

- Alterados no modelo `aux_calendario_manual` o `tipo_os` de `2025-12-06`, `2025-12-07`, `2025-12-13` e `2025-12-14` para `Verão` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1128)

## [1.5.5] - 2025-12-08

### Alterado

- Alterados no modelo `aux_calendario_manual` o tipo_dia de `2025-11-21` para `Ponto Facultativo`, o `tipo_os` de `2025-11-16` para `ENEM`, e o `tipo_os` dos dias `2025-11-22`, `2025-11-23`, `2025-11-29` e `2025-11-30` para `Verão` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1093)

## [1.5.4] - 2025-11-10

### Alterado

- Alterados o `tipo_dia` no modelo `aux_calendario_manual.sql` de `2025-10-20` -> `Ponto Facultativo` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1042)

## [1.5.3] - 2025-10-23

### Corrigido

- Corrigida a coluna `sentido` no modelo `ordem_servico_faixa_horaria_sentido` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/987)

## [1.5.2] - 2025-10-23

### Alterado

- Alterados o `tipo_dia` no modelo `aux_calendario_manual.sql` de `2025-10-04`, `2025-10-05` e `2025-10-12` -> `Atípico` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/987)

## [1.5.1] - 2025-10-14

### Adicionado

- Adiciona alias no modelo `tuneis` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/950)
- Adiciona descrição das colunas para o modelo `tuneis` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/950)

## [1.5.0] - 2025-09-17

### Alterado

- Altera valor da integração de 0 para 4.7 no modelo `matriz_integracao.sql` e `aux_matriz_integracao_modo.sql`
- Renomeia coluna `valor_transacao` para `valor_integracao` no modelo `matriz_integracao.sql` e `aux_matriz_integracao_modo.sql`

## [1.4.10] - 2025-08-19

### Adicionado

- Adiciona filtro para dados do metrô no modelo `aux_matriz_integracao_modo.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/793)

## [1.4.9] - 2025-07-22

### Alterado

- Alterados o `tipo_dia` no modelo `aux_calendario_manual.sql` de `2025-07-04` e `2025-07-07` -> `Ponto facultativo` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/718)

## [1.4.8] - 2025-07-08

### Alterado

- Alterados o `tipo_dia` no modelo `aux_calendario_manual.sql` de `2025-06-19` -> `Domingo` e `2025-06-20` -> `Ponto facultativo` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/671)

## [1.4.7] - 2025-06-24

### Adicionado

- Cria modelo `tuneis` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/617)

### Alterado

- Altera referência da CTE `tunel` no modelo `segmento_shape` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/617)
- Altera lógica do modelo `segmento_shape` para considerar vigência da camada dos túneis (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/617)

## [1.4.6] - 2025-06-09

### Alterado

- Alterado o `subtipo_dia` 'Marcha para Jesus' para o dia `2025-05-24` no modelo `calendario` em razão da Operação Especial "Todo Mundo no Rio" - Lady Gaga [Processo.Rio MTR-PRO-2025/04520] (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/619)

## [1.4.5] - 2025-05-29

### Adicionado

- Adiciona o `subtipo_dia` 'Lady Gaga' para os dias `2025-05-03` e `2025-05-04` no modelo `calendario` em razão da Operação Especial "Todo Mundo no Rio" - Lady Gaga [Processo.Rio MTR-PRO-2025/04520] (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/598)

### Alterado

- Refatora referências do modelo `calendario` em variáveis (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/598)
- Altera tratamento da coluna servico no modelo `tecnologia_servico` para corrigir serviços com menos de 3 dígitos (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/600)

## [1.4.4] - 2025-05-28

### Adicionado

- Adiciona os dias `2025-05-02` como Ponto facultativo e `2025-05-03` e `2025-05-04` como Dia Atípico no modelo `aux_calendario_manual` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/597)

## [1.4.3] - 2025-05-12

### Adicionado

- Adiciona os dias `2025-04-18` como Feriado e `2025-04-22` como Ponto Facultativo no modelo `aux_calendario_manual` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/573)

## [1.4.2] - 2025-04-30

### Adicionado

- Cria modelo `aux_ordem_servico_diaria` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/418)

### Alterado

- Refatora `aux_ordem_servico_horario_tratado` para remover dependência do `ordem_servico_gtfs` (desativado) (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/418)

## [1.4.1] - 2025-04-10

### Corrigido

- Corrige query para filtrar feeds no modelo `calendario.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/536)
- Remove datas nulas no modelo `viagem_planejada_planejamento.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/536)

## [1.4.0] - 2025-04-08

### Adicionado

- Cria modelos `aux_matriz_integracao_modo.sql` e `matriz_reparticao_tarifaria.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/524)

### Alterado

- Altera modelo `matriz_integracao.sql` para a nova arquitetura da matriz (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/524)
- Altera modelos `staging_tecnologia_servico` e `tecnologia_prioridade` para padrão antigo da planilha de controle (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/530)

## [1.3.5] - 2025-04-01

### Adicionado

- Cria modelo `aux_stop_times_horario_tratado.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/481)
- Adiciona viagens da stop_times no modelo `viagem_planejada_planejamento.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/481)

### Alterado

- Simplifica tratamento dos horários nos modelos `aux_frequencies_horario_tratado.sql` e `aux_ordem_servico_horario_tratado.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/481)
- Adiciona tratamento de horários vazios no modelo `aux_ordem_servico_horario_tratado.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/481)
- Modifica filtro para não permitir feeds antigos em incrementais no modelo `viagem_planejada_planejamento.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/481)

## [1.3.4] - 2025-03-25

### Alterado

- Altera o tipo_os de `2025-03-08` e `2025-03-08` no modelo `aux_calendario_manual.sql` para `Extraordinária - Verão` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/502)

## [1.3.5] - 2025-03-27

### Corrigido

- Corrigido o tipo_dia de `2025-03-02` no modelo `aux_calendario_manual.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/501)

## [1.3.4] - 2025-03-25

### Alterado

- Altera o tipo_os e tipo_dia entre `2025-03-01` e `2025-03-05` no modelo `aux_calendario_manual.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/495)
- Altera modelo `tecnologia_servico` em razão da inclusão de vigência do tipo de tecnologia (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/493)

### Adicionado

- Cria modelos `staging_tecnologia_servico` e `tecnologia_prioridade` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/493)
- Cria modelos: `aux_os_sppo_faixa_horaria_sentido_dia`, `aux_ordem_servico_faixa_horaria` [Temporário] e `servico_planejado_faixa_horaria` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/458)

## [1.3.3] - 2025-03-14

### Adicionado

- Adiciona novas datas no modelo `aux_calendario_manual.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/480)

## [1.3.2] - 2025-03-10

### Alterado

- Ativa materialização do modelo `viagem_planejada_planejamento.sql` a partir de `2025-01-02` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/471)

## [1.3.1] - 2025-01-27

### Adicionado

- Cria modelo `tecnologia_servico` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/390)

## [1.3.0] - 2024-12-30

### Adicionado

- Cria modelo `matriz_integracao.sql` com a matriz publicada pela SMTR (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/371)

## [1.2.0] - 2024-12-04

### Adicionado

- Cria modelos para tabela de viagens planejadas de acordo com o GTFS (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/352):
  - `aux_frequencies_horario_tratado.sql`
  - `aux_ordem_servico_horario_tratado.sql`
  - `aux_trips_dia.sql`
  - `viagem_planejada_planejamento.sql`

### Alterado

- Adiciona colunas start_pt e end_pt no modelo `shapes_geom_planejamento.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/352)

## [1.1.0] - 2024-11-08

### Adicionado

- Cria modelos para tabela de calendario: `aux_calendario_manual.sql` e `calendario.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/237)
- Cria modelos para divisão de shapes: `aux_segmento_shape.py`, `aux_shapes_geom_filtrada.sql`, `shapes_geom_planejamento.sql` e `segmento_shape.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/237)

## [1.0.2] - 2024-11-07

### Alterado

- Refatora modelo `ordem_servico_faixa_horaria` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/306)

## [1.0.1] - 2024-10-30

### Alterado

- Alterado modelo `ordem_servico_faixa_horaria` em razão das novas faixas horárias (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/295)

## [1.0.0] - 2024-08-29

### Adicionado

- Cria modelo `ordem_servico_faixa_horaria` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/114)
