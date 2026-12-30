# Changelog - monitoramento

## [2.7.4] - 2026-12-29

### Adicionado

- Adiciona `dbt_utils__relationships_where__data_id_viagem__viagem_valida`, que exige linha em `aux_viagem_temperatura` para cada viagem válida do SPPO a partir de 01/08/2026 (https://github.com/RJ-SMTR/pipelines_v3/pull/1007)

## [2.7.3] - 2026-12-28

### Adicionado

- Adiciona o teste unitário `viagem_validacao_mantem_uma_versao_valida_por_reenvio_em_outra_data` ([#1022](https://github.com/RJ-SMTR/pipelines_v3/pull/1022)).

### Corrigido

- Corrige a regra de sobreposição de `viagem_validacao` para que versões da mesma viagem (mesmo `id_viagem`) reenviadas com partida em outra data disputem entre si, evitando a contagem da viagem nas duas datas ([#1022](https://github.com/RJ-SMTR/pipelines_v3/pull/1022)).

## [2.7.2] - 2026-12-22

### Adicionado

- Adiciona a exceção de vistoria para 169 veículos de GTU e TUSE do processo SEI 000399.045615/2026-86, com vigência de 18/12/2026 a 31/12/2027 e prazo normal de processamento de D+7 (https://github.com/RJ-SMTR/pipelines_v3/pull/1014)

### Alterado

- Centraliza as exceções de vistoria de `veiculo_dia` no modelo ephemeral `aux_veiculo_dia_excecao_vistoria`, com vigência e lista de veículos por processo SEI. Mantém a exceção de vistoria para os oito pares dos processos 000301.009966/2026-65 e 000301.009968/2026-54 (https://github.com/RJ-SMTR/pipelines_v3/pull/1014)

### Removido

- Remove a exceção ao prazo de processamento de D+7 aplicada aos oito pares originais em `veiculo_dia` (https://github.com/RJ-SMTR/pipelines_v3/pull/1014)

## [2.7.1] - 2026-12-21

### Alterado

- Mantém o `datetime_ultima_atualizacao` e o `id_execucao_dbt` de `viagem_validacao` quando o conteúdo da linha não muda, evitando novas versões sem alteração no `snapshot_viagem_validacao` ([#1012](https://github.com/RJ-SMTR/pipelines_v3/pull/1012)).
- Altera `test_envio_atrasado__viagem_informada` para usar o prazo de cinco dias da macro `indicador_prazo_envio_viagem` no lugar do intervalo de seis dias entre o primeiro e o último processamento da data, retornar uma linha por `(data, fonte_viagem)` com `ultimo_processamento` e `quantidade_viagens_atrasadas` e ter severidade `warn` no lugar de `error`, sem interromper o pré-teste da apuração (https://github.com/RJ-SMTR/pipelines_v3/pull/1008).

### Removido

- Remove as colunas `primeiro_processamento` e `dias_diferenca` do resultado de `test_envio_atrasado__viagem_informada` (https://github.com/RJ-SMTR/pipelines_v3/pull/1008).

## [2.7.0] - 2026-12-16

### Adicionado

- Adiciona `aux_viagem_informada_validacao`, que seleciona um envio por viagem: o último envio no prazo e, na falta dele, o último envio. O prazo considera os cinco dias e as exceções de `aux_viagem_validacao_excecao` (https://github.com/RJ-SMTR/pipelines_v3/pull/992)

### Alterado

- Altera `viagem_informada_monitoramento` para manter todos os envios, com granularidade `(data, id_viagem, datetime_processamento)`. Recapturas do mesmo envio mantêm a captura mais recente (https://github.com/RJ-SMTR/pipelines_v3/pull/992)
- Altera `gps_viagem`, `gps_segmento_viagem`, `viagem_validacao` e `test_envio_atrasado__viagem_informada` para ler `aux_viagem_informada_validacao`. Reenvios fora do prazo não substituem mais envios no prazo na validação (https://github.com/RJ-SMTR/pipelines_v3/pull/992)
- Altera `viagem_validacao` para reprocessar todas as viagens das partições selecionadas. Com `use_partition_dates`, o reprocessamento do intervalo informado não exige mais exceção; a execução diária mantém a janela de `viagem_validacao_max_age_days` (6 dias) (https://github.com/RJ-SMTR/pipelines_v3/pull/992)
- Move os testes de `sequencial_viagem` (`unique`, `sequential_values` e `sequential_order`) e o teste de unicidade de `(data, id_viagem_planejada)` de `viagem_informada_monitoramento` para `aux_viagem_informada_validacao`, que mantém uma linha por viagem (https://github.com/RJ-SMTR/pipelines_v3/pull/992)
- Altera o teste de unicidade de `viagem_informada_monitoramento` para a combinação `(data, id_viagem, datetime_processamento)` e adiciona em `aux_viagem_informada_validacao` o teste de unicidade de `(data, id_viagem)` (https://github.com/RJ-SMTR/pipelines_v3/pull/992)

### Removido

- Remove de `viagem_validacao` a CTE `viagens_reprocessadas` e a união com as viagens não reprocessadas de `{{ this }}` (https://github.com/RJ-SMTR/pipelines_v3/pull/992)
- Remove o teste `unique` de `id_viagem` em `viagem_informada_monitoramento`, substituído pela unicidade de `(data, id_viagem)` em `aux_viagem_informada_validacao` (https://github.com/RJ-SMTR/pipelines_v3/pull/992)

## [2.6.1] - 2026-12-04

### Adicionado

- Adiciona `test_consistencia_calendario__viagem_validacao` para identificar datas do `calendario` sem viagens ou com `tipo_dia` ou `feed_start_date` divergente (https://github.com/RJ-SMTR/pipelines_v3/pull/958).

## [2.6.0] - 2026-11-30

### Adicionado

- Adiciona a macro `id_veiculo_jae_rio` para padronizar a normalização do `id_veiculo` dos validadores Jaé (prefixo `A2-`/`B2-` por operadora), reutilizada em `gps_viagem` e no novo `aux_gps_viagem_inferida` (https://github.com/RJ-SMTR/pipelines_v3/pull/938)

### Alterado

- Altera `gps_viagem` para usar a macro `id_veiculo_jae_rio` no lugar do `case` inline de normalização do `id_veiculo` dos validadores Jaé, mantendo o mesmo comportamento (https://github.com/RJ-SMTR/pipelines_v3/pull/938)

## [2.5.9] - 2026-11-26

### Corrigido

- `gps_segmento_viagem` passa a cruzar os dados do `calendario` com a `segmento_shape` (e modelos derivados) apenas por `feed_start_date`, removendo a exigência de `feed_version` idêntico ([PR #924](https://github.com/RJ-SMTR/pipelines_v3/pull/924)).

## [2.5.8] - 2026-11-11

### Corrigido

- Define o desempate de viagens sobrepostas em `viagem_validacao` pela captura mais recente, pela partida mais antiga, pelo processamento mais recente e pelo menor ID. Datas preenchidas têm prioridade sobre datas ausentes. A tolerância de cinco minutos é mantida ([PR #880](https://github.com/RJ-SMTR/pipelines_v3/pull/880)).
- Na validação incremental, uma viagem válida já armazenada que não será reprocessada tem prioridade sobre uma viagem sobreposta na disputa. Viagens não reprocessadas que estão inválidas ou ausentes da tabela não disputam ([PR #880](https://github.com/RJ-SMTR/pipelines_v3/pull/880)).
- Exige uma exceção aplicável ao reprocessar partições explícitas com `use_partition_dates` ([PR #880](https://github.com/RJ-SMTR/pipelines_v3/pull/880)).
- Reprocessa em `viagem_validacao` todas as viagens das partições selecionadas por `viagem_validacao_max_age_days` (6 dias), para validar as viagens enviadas no último dia do prazo e capturadas no dia seguinte. O prazo de envio de cinco dias continua verificado por `indicador_prazo_envio` ([PR #880](https://github.com/RJ-SMTR/pipelines_v3/pull/880)).
- Descarta de `viagem_validacao`, nas partições reescritas, as viagens não reprocessadas cujo par `(data, id_viagem)` não existe mais em `viagem_informada` ([PR #880](https://github.com/RJ-SMTR/pipelines_v3/pull/880)).

### Adicionado

- Adiciona testes de preenchimento de `datetime_processamento` em `viagem_informada` e de correspondência por `(data, id_viagem)` entre `viagem_validacao` e `viagem_informada` ([PR #880](https://github.com/RJ-SMTR/pipelines_v3/pull/880)).
- Adiciona o teste `test_sobreposicao_viagens_validas__viagem_validacao`, com severidade `warn`, para identificar pares de viagens válidas do mesmo veículo com sobreposição superior a 300 segundos, inclusive entre partições vizinhas ([PR #880](https://github.com/RJ-SMTR/pipelines_v3/pull/880)).

## [2.5.7] - 2026-11-10

### Adicionado

- Adiciona exceção de prazo de envio no modelo `aux_viagem_validacao_excecao` para viagens `conecta` (sistema RIO) na quinzena `2026-10-16` a `2026-10-31`, com data limite de envio em `2026-11-06`. A fonte é `conecta` porque as partidas do sistema RIO a partir de `2026-10-16` deixam de ser Maxtrack [Processo SEI nº 000300.035567/2026-60] (https://github.com/RJ-SMTR/pipelines_v3/pull/874).

## [2.5.6] - 2026-11-09

### Alterado

- Altera a fonte dos modelos `temperatura_alertario` e `temperatura_inmet` para o dataset `clima_estacao_meteorologia`, usando `data_medicao` como data em `temperatura_inmet` (https://github.com/RJ-SMTR/pipelines_v3/pull/866).
- Preserva em `temperatura_alertario` as partições já materializadas anteriores a `DATA_ALERTARIO_CADENCIA_5_MINUTOS` (`2026-10-16`) e desabilita o full refresh do modelo, pois as fontes não têm o histórico completo (https://github.com/RJ-SMTR/pipelines_v3/pull/866).
- Altera o teste de completude de `temperatura_alertario` para esperar 96 horários por dia antes de `2026-10-16` e 288 a partir dessa data, com a mudança da cadência de medição do AlertaRio para 5 minutos (https://github.com/RJ-SMTR/pipelines_v3/pull/866).

## [2.5.5] - 2026-11-06

### Adicionado

- Adiciona exceção de prazo de envio no modelo `aux_viagem_validacao_excecao` para viagens `rioonibus` (sistema SPPO) na quinzena `2026-10-16` a `2026-10-31`, com data limite de envio em `2026-11-06` [Processo SEI nº 000301.018613/2026-56] (https://github.com/RJ-SMTR/pipelines_v3/pull/850).

## [2.5.4] - 2026-11-05

### Adicionado

- Adiciona coluna `tipo_documento_operadora` no modelo `aux_gps_validador.sql` (https://github.com/RJ-SMTR/pipelines_v3/pull/843)

### Alterado

- Altera filtro dos modelos `gps_validador.sql` e `gps_validador_van.sql` para utilizar a coluna `tipo_documento_operadora` (https://github.com/RJ-SMTR/pipelines_v3/pull/843)

## [2.5.3] - 2026-10-29

### Alterado

- Estende a inclusão do GPS do validador Jaé em `gps_viagem` até `2026-10-16` [Processo SEI nº 000300.032337/2026-49] (https://github.com/RJ-SMTR/pipelines_v3/pull/831).
- Estende a exceção de divergência de serviço em `gps_segmento_viagem` até `2026-10-16`: registros com `fonte_gps` `jae` ou `maxtrack` continuam desconsiderados no indicador de serviço convergente e entram na partida e chegada automáticas e na contagem de GPS por segmento mesmo quando `servico_gps` difere de `servico_viagem` [Processo SEI nº 000300.032337/2026-49] (https://github.com/RJ-SMTR/pipelines_v3/pull/831).
- Altera `indicador_servico_planejado_gtfs` em `viagem_validacao` para preservar a verificação de serviço ativo no GTFS por feed, rota e dia e verificar adicionalmente o serviço e o shape na faixa horária da partida considerada, com quilometragem planejada positiva, apenas nos sistemas diferentes de SPPO (https://github.com/RJ-SMTR/pipelines_v3/pull/832).

## [2.5.2] - 2026-10-28

### Adicionado

- Adiciona a coluna `sistema` (`SPPO`, `SPPO Executivo` ou `RIO`) em `view_gps_onibus` (https://github.com/RJ-SMTR/pipelines_v3/pull/826)
- Adiciona a variável `use_partition_dates` à macro `get_modified_partitions_filter` para usar as datas do `date_range` em vez das partições modificadas (https://github.com/RJ-SMTR/pipelines_v3/pull/632)

### Alterado

- Altera `view_gps_onibus` para incluir o histórico de `gps_sppo` e `gps_onibus_sppo` (https://github.com/RJ-SMTR/pipelines_v3/pull/826)
- Altera `view_gps_sppo_completo` para ler de `view_gps_onibus`, com os sistemas `SPPO` e `SPPO Executivo` (https://github.com/RJ-SMTR/pipelines_v3/pull/826)
- Altera o teste de freshness de `view_gps_onibus` para agrupar por `sistema` e `fonte_gps` e ignorar `sppo` e `cittati` (https://github.com/RJ-SMTR/pipelines_v3/pull/826)
- Renomeia a coluna `timestamp_gps` para `datetime_gps` em `view_gps_brt_completo` (https://github.com/RJ-SMTR/pipelines_v3/pull/826)
- Altera a tolerância de atraso entre `datetime_envio` e `datetime_servidor` na macro `gps_staging_registros` para 12 horas na fonte `conecta` quando `datetime_gps` cai na excepcionalidade de `2026-10-06 20:00:00` até `2026-10-07 07:00:00` (exclusive). Nas demais fontes, e fora dessa janela, a tolerância permanece de 1 hora [Ofício Consórcios nº 184/2026, Processo SEI nº 000301.018035/2026-58] (https://github.com/RJ-SMTR/pipelines_v3/pull/791)
- Altera o prazo de envio de outubro Q1 (`2026-10-01` a `2026-10-15`) no modelo `aux_viagem_validacao_excecao` para `2026-10-27`, nas viagens SPPO (`rioonibus`) e RIO (`maxtrack`) [Processos SEI nº 000301.016828/2026-32 e nº 000301.018035/2026-58] (https://github.com/RJ-SMTR/pipelines_v3/pull/791)
- Altera `viagem_informada_monitoramento` para aceitar viagens da Maxtrack com `datetime_processamento` até `2026-10-27`. A partida permanece limitada a `2026-10-15` [Ofício SMTR nº 13428/2026, Processo SEI nº 000301.018035/2026-58] (https://github.com/RJ-SMTR/pipelines_v3/pull/791)
- Altera `aux_veiculo_falha_ar_condicionado` e `veiculo_regularidade_temperatura_dia` para processar as partições V25+ modificadas no upstream (https://github.com/RJ-SMTR/pipelines_v3/pull/632)

## [2.5.1] - 2026-10-22

### Adicionado

- Cria o teste `sequential_order__sequencial_viagem__viagem_informada_monitoramento`, que aponta viagens da Conecta inseridas após viagens de datas posteriores (https://github.com/RJ-SMTR/pipelines_v3/pull/790)

### Alterado

- Altera o teste `dbt_utils__sequential_values__sequencial_viagem__viagem_informada_monitoramento` para usar o intervalo do teste estendido em `viagem_validacao_max_age_days` dias, em vez da tabela inteira (https://github.com/RJ-SMTR/pipelines_v3/pull/790)

### Corrigido

- Corrige os testes de `sequencial_viagem` em `viagem_informada_monitoramento` para filtrar por `fonte_viagem` (Maxtrack e Conecta) em vez de `fonte_gps` (https://github.com/RJ-SMTR/pipelines_v3/pull/790)

## [2.5.0] - 2026-10-20

### Adicionado

- Cria os modelos `staging_gps_v2_conecta_sistema_rio`, `aux_gps_filtrada_v2_onibus_conecta_sistema_rio` e `gps_v2_onibus_conecta_sistema_rio` para o GPS da Conecta para o Sistema RIO (https://github.com/RJ-SMTR/pipelines_v3/pull/783)
- Cria o modelo `staging_viagem_informada_conecta_sistema_rio` para as viagens informadas da Conecta para o Sistema RIO (https://github.com/RJ-SMTR/pipelines_v3/pull/783)
- Cria o selector `gps_v2_conecta_sistema_rio` (https://github.com/RJ-SMTR/pipelines_v3/pull/783)

### Alterado

- Altera `viagem_informada_monitoramento` para considerar as viagens da Maxtrack apenas com partida até `2026-10-15` e processadas até `2026-10-20`, e as viagens da Conecta (`fonte_viagem = "conecta"`) com partida a partir de `2026-10-16` (https://github.com/RJ-SMTR/pipelines_v3/pull/783)
- Altera `view_gps_onibus` para incluir o GPS da Conecta para o Sistema RIO com `fonte_gps = "conecta"` (https://github.com/RJ-SMTR/pipelines_v3/pull/783)
- Altera `viagem_validacao` para classificar as viagens com `fonte_viagem = "conecta"` no sistema `RIO` (https://github.com/RJ-SMTR/pipelines_v3/pull/783)
- Altera a macro `gps_staging_registros_v2`, adicionando o parâmetro `table_id` (padrão `registros`) (https://github.com/RJ-SMTR/pipelines_v3/pull/783)

### Corrigido

- Corrige a macro `gps_aux_parada` para não gerar `feed_start_date in ()` quando não há feed GTFS no período, como na criação de tabelas com `--empty` (https://github.com/RJ-SMTR/pipelines_v3/pull/783)

## [2.4.2] - 2026-10-15

### Corrigido

- Corrige a recomposição das partições das tabelas de GPS filtradas e tratadas das fontes v1 e da Maxtrack (v2), preservando os registros já materializados nas datas da janela de processamento mesmo sem novas capturas ou na virada do dia (https://github.com/RJ-SMTR/pipelines_v3/pull/770).
- Corrige o tratamento GPS da Maxtrack para usar as partições de captura em `staging_gps_v2_maxtrack` e restringir a leitura de `aux_gps_filtrada_v2_onibus_maxtrack` à janela de processamento, preservando a recomposição das partições existentes e a data do evento em `gps_v2_onibus_maxtrack` (https://github.com/RJ-SMTR/pipelines_v3/pull/770).

## [2.4.1] - 2026-10-15

### Adicionado

- Adiciona exceção de prazo de envio no modelo `aux_viagem_validacao_excecao` para viagens `maxtrack` (sistema RIO) na quinzena `2026-09-16` a `2026-09-30`, com data limite de envio em `2026-10-14` [Processo SEI 000301.016828_2026_32] (https://github.com/RJ-SMTR/pipelines_v3/pull/764).

### Alterado

- Estende a inclusão do GPS do validador Jaé em `gps_viagem` até `2026-10-01` [Processo SEI nº 000300.032337/2026-49] (https://github.com/RJ-SMTR/pipelines_v3/pull/764).
- Estende a exceção de divergência de serviço em `gps_segmento_viagem` até `2026-10-01`: registros com `fonte_gps` `jae` ou `maxtrack` continuam desconsiderados no indicador de serviço convergente e entram na partida e chegada automáticas e na contagem de GPS por segmento mesmo quando `servico_gps` difere de `servico_viagem` [Processo SEI nº 000300.032337/2026-49] (https://github.com/RJ-SMTR/pipelines_v3/pull/764).

## [2.4.0] - 2026-10-14

### Adicionado

- Cria um modelo por tabela física de GPS, sem `alias` dinâmico: `staging_gps_<fonte>`, `staging_realocacao_<fonte>`, `aux_gps_filtrada_<modo>_<fonte>`, `gps_<modo>_<fonte>` e `gps_15_minutos_onibus_<fonte>` para as fontes `conecta`, `zirix`, `sppo` e `sonda`, e `staging_gps_v2_maxtrack`, `aux_gps_filtrada_v2_onibus_maxtrack` e `gps_v2_onibus_maxtrack` para a Maxtrack, mantendo nomes e configurações das tabelas existentes (https://github.com/RJ-SMTR/pipelines_v3/pull/757)
- Cria os modelos da fonte `cittati` desabilitados (`enabled=false`) (https://github.com/RJ-SMTR/pipelines_v3/pull/757)

### Alterado

- Altera `view_gps_onibus`, `view_gps_sppo_completo`, `view_gps_brt_completo` e `view_gps_sppo_15_minutos` para referenciar os modelos de GPS com `ref` em vez de `source` (https://github.com/RJ-SMTR/pipelines_v3/pull/757)

### Removido

- Remove os modelos versionados `staging_gps`, `aux_gps_filtrada` e `gps` (v1 e v2), os modelos `staging_realocacao` e `gps_15_minutos` e os modelos efêmeros `aux_gps_realocacao`, `aux_gps_velocidade`, `aux_gps_parada` e `aux_gps_trajeto_correto` (v1 e v2), substituídos pelos modelos por fonte e pelas macros de GPS (https://github.com/RJ-SMTR/pipelines_v3/pull/757)
- Remove o modelo `gps_15_minutos_union` (https://github.com/RJ-SMTR/pipelines_v3/pull/757)
- Remove as sources `monitoramento.gps_*` substituídas por `ref`, mantendo apenas `gps_onibus_cittati` (https://github.com/RJ-SMTR/pipelines_v3/pull/757)

## [2.3.4] - 2026-10-14

### Adicionado

- Adiciona a descrição dos testes no `config.description` do schema, usada nas notificações dos testes (https://github.com/RJ-SMTR/pipelines_v3/pull/763)

## [2.3.3] - 2026-10-08

### Alterado

- Altera o modelo `staging_viagem_informada_rioonibus` para aceitar fração de segundos opcional em `datetime_partida`, `datetime_chegada` e `datetime_processamento`, conforme a API v1.1 da Rio Ônibus (https://github.com/RJ-SMTR/pipelines_v3/pull/751).

### Adicionado

- Adiciona exceções de prazo de envio no modelo `aux_viagem_validacao_excecao` para viagens `rioonibus` nas quinzenas `2026-09-16` a `2026-09-30` (limite `2026-10-06`) e `2026-10-01` a `2026-10-15` (limite `2026-10-21`) [Processo SEI nº 000301.016828/2026-32]. (https://github.com/RJ-SMTR/pipelines_v3/pull/755).

## [2.3.2] - 2026-10-06

### Alterado

- Altera a coluna `modo` de `viagem_informada_monitoramento` para usar somente `fonte_viagem`: `mobirio` corresponde a `BRT` e os demais valores a `Ônibus`. Remove as consultas e os joins com `calendario` e `routes_gtfs`, preservando viagens sem correspondência no GTFS (https://github.com/RJ-SMTR/pipelines_v3/pull/741).

## [2.3.1] - 2026-10-05

### Alterado

- Altera `viagem_validacao` no modo monitoramento (`treatment__viagem_inferida`) para aplicar o desempate de `filtro_desvio`, `filtro_partida` e `filtro_chegada` (índice, distância e tipo de trajeto) e exclusão de viagens concorrentes sobrepostas do mesmo veículo. Só entram na disputa viagens com `indicador_viagem_valida` e match no planejado (`indicador_trajeto_alternativo` não nulo); inválidas e sem match permanecem na saída (https://github.com/RJ-SMTR/pipelines_v3/pull/673).

## [2.3.0] - 2026-09-30

### Adicionado

- Inclui GPS do validador Jaé (`gps_validador`) no modelo `gps_viagem` para as operadoras GTU (`2801`, prefixo `A2`) e TUSE (`2802`, prefixo `B2`), até `2026-09-16`, descartando coordenadas zeradas e o veículo `99999`. Posições Jaé passam a ser associadas a viagens com `fonte_gps = maxtrack` [Processo SEI nº 000300.032337/2026-49] (https://github.com/RJ-SMTR/pipelines_v3/pull/682).
- Adiciona exceção de prazo de envio no modelo `aux_viagem_validacao_excecao` para viagens `maxtrack` entre `2026-08-24` e `2026-09-15`, com data limite de envio em `2026-09-30` [Processo SEI nº 000300.032337/2026-49] (https://github.com/RJ-SMTR/pipelines_v3/pull/682).

### Alterado

- No modelo `gps_viagem`, a coluna `fonte_gps` passa a refletir o fornecedor do registro de GPS em vez da fonte declarada na viagem (https://github.com/RJ-SMTR/pipelines_v3/pull/682).
- No modelo `gps_segmento_viagem`, entre `2026-08-24` e `2026-09-15`, registros com `fonte_gps` `jae` ou `maxtrack` são desconsiderados no indicador de serviço convergente, e ambos são considerados na partida e chegada automáticas e na contagem de GPS por segmento mesmo quando `servico_gps` difere de `servico_viagem` [Processo SEI nº 000300.032337/2026-49] (https://github.com/RJ-SMTR/pipelines_v3/pull/682).

## [2.2.19] - 2026-09-29

### Alterado

- Amplia de 5 para 6 dias a janela de processamento incremental dos modelos `viagem_validacao`, `viagem_valida`, `gps_viagem` e `gps_segmento_viagem`. A alteração permite que a execução do dia seguinte capture viagens disponibilizadas na API ao fim do quinto dia do prazo de envio, após a captura das 7h20 (https://github.com/RJ-SMTR/pipelines_v3/pull/720).

## [2.2.18] - 2026-09-28

### Alterado

- Adiciona exceção no modelo `veiculo_dia` para tratamento de dados de licenciamento entre `2026-09-01` e `2026-09-15` com `data_processamento` entre `2026-09-01` e `2026-09-28` devido à ausência de dados brutos de licenciamento, o reprocessamento ocorreu em `2026-09-28`.(https://github.com/RJ-SMTR/pipelines_v3/pull/714)

## [2.2.18] - 2026-09-24

### Alterado

- Adiciona exceção no modelo `veiculo_dia` para tratamento de dados de licenciamento entre `2026-09-01` e `2026-09-15` com `data_processamento` entre `2026-09-01` e `2026-09-22` devido à ausência de dados brutos de licenciamento.(https://github.com/RJ-SMTR/pipelines_v3/pull/695)

## [2.2.17] - 2026-09-16

### Corrigido

- Corrige o `where` do teste `dbt_expectations.expect_row_values_to_have_data_for_every_n_datepart` em `staging_infracao` para converter `data` (string) para date e evitar erro de `BETWEEN` no BigQuery (https://github.com/RJ-SMTR/pipelines_v3/pull/687)

## [2.2.16] - 2026-09-16

### Alterado

- Adiciona exceção no modelo `veiculo_dia` para tratamento de dados de licenciamento entre `2026-08-16` e `2026-08-31` com `data_processamento` entre `2026-08-16` e `2026-09-10` devido à falha na captura dos dados de licenciamento.(https://github.com/RJ-SMTR/pipelines_v3/pull/684)

## [2.2.15] - 2026-09-15

### Adicionado

- Cria o modelo ephemeral `aux_viagem_validacao_excecao` e permite configurar exceções por período, fornecedor, prazo de envio e data limite no modelo `viagem_validacao` (https://github.com/RJ-SMTR/pipelines_v3/pull/642)
- Adiciona exceções de prazo de envio das viagens informadas das quinzenas 15 a 31/08/2026 (limite 06/09/2026, Ofício SMTR nº 8656/2026, processo 000301.015075/2026-48) e 01 a 15/09/2026 (limite 21/09/2026, Ofício SMTR nº 9523/2026, processo 000301.015961/2026-71) (https://github.com/RJ-SMTR/pipelines_v3/pull/642)
- Adiciona a coluna `fonte_viagem` em `viagem_informada`, `gps_viagem` e `gps_segmento_viagem` (`rioonibus`, `maxtrack`, `mobirio`) e a coluna `fonte_gps` em `gps_segmento_viagem`. (https://github.com/RJ-SMTR/pipelines_v3/pull/642)

## [2.2.14] - 2026-09-10

### Alterado

- Ajusta `indicador_servico_planejado_os` para ser aplicado somente ao sistema SPPO, buscando o sistema por data e serviço, independentemente da faixa horária da OS (https://github.com/RJ-SMTR/pipelines_v3/pull/664)
- Obtém `sistema` e `consorcio` do serviço planejado por data e serviço, independentemente da faixa horária da OS (https://github.com/RJ-SMTR/pipelines_v3/pull/664)

## [2.2.13] - 2026-09-09

### Adicionado

- Adiciona o teste `dbt_expectations.expect_row_values_to_have_data_for_every_n_datepart` em `data` de `staging_infracao` (severity `warn`, tags `freshness` e `daily`) para alertar quando faltar o arquivo de infração em alguma data da janela (https://github.com/RJ-SMTR/pipelines_v3/pull/658)


## [2.2.12] - 2026-09-02

### Adicionado

- Adiciona testes `not_null` e `unique` em `viagem_valida` para o pré-teste da apuração V25. (https://github.com/RJ-SMTR/pipelines_v3/pull/614)

## [2.2.11] - 2026-08-28

### Adicionado

- Adiciona suporte às viagens informadas da Maxtrack em `viagem_informada_monitoramento`, incluindo as colunas `sequencial_viagem`, `direction_id`, `tipo_viagem` e `tipo_execucao_viagem` (https://github.com/RJ-SMTR/pipelines_v3/pull/577)

### Alterado

- Reordena as colunas de `viagem_informada_monitoramento` conforme a ontologia (https://github.com/RJ-SMTR/pipelines_v3/pull/577)
- Adiciona fallback para a ausência de feeds GTFS recentes em `gps_segmento_viagem` e `viagem_validacao` (https://github.com/RJ-SMTR/pipelines_v3/pull/577)

## [2.2.10] - 2026-08-25

### Adicionado

- Adiciona o teste `dbt_utils.not_constant` em `veiculo_dia.status` agrupado por `data` para falhar quando todos os veículos de um dia têm o mesmo status(https://github.com/RJ-SMTR/pipelines_v3/pull/558)

### Alterado

- Adiciona `sistema` e `route_id` aos modelos `viagem_validacao` e `viagem_valida`, aplica o prazo de envio de cinco dias corridos a partir de `DATA_SUBSIDIO_V26_INICIO` e parametriza a janela de reprocessamento incremental da cadeia de validação (https://github.com/RJ-SMTR/pipelines_v3/pull/552)
- Altera `aux_veiculo_gps_dia` para usar `view_gps_onibus` a partir de `DATA_SUBSIDIO_V25_INICIO`, mantendo `view_gps_sppo_completo` para o período legado (https://github.com/RJ-SMTR/pipelines_v3/pull/552)

## [2.2.9] - 2026-08-24

### Alterado

- Altera a descrição da tabela `viagem_valida` conforme o tipo de materialização, identificando quando a tabela no `monitoramento_interno` deve ser utilizada exclusivamente para fins de monitoramento (https://github.com/RJ-SMTR/pipelines_v3/pull/540)

## [2.2.8] - 2026-08-13

### Alterado

- Altera exceção no modelo `veiculo_dia` para tratamento de dados de licenciamento e infração entre `2026-07-16` e `2026-07-31` com `data_processamento` entre `2026-07-16` e `2026-08-12` devido à falha no processamento dos dados. (https://github.com/RJ-SMTR/pipelines_v3/pull/499)

## [2.2.7] - 2026-07-31

### Alterado

- Altera `view_gps_onibus` para consolidar `gps_onibus_conecta` e `gps_onibus_zirix` (remove `gps_onibus_sppo`) (https://github.com/RJ-SMTR/pipelines_v3/pull/444)
- Usa `id_viagem_planejada` de `viagem_inferida` em `gps_segmento_viagem` no modo monitoramento (https://github.com/RJ-SMTR/pipelines_v3/pull/444)

## [2.2.6] - 2026-07-29

### Alterado

- Altera o modelo `viagem_validacao` para considerar o prazo de envio de até 5 dias corridos, usar `CEIL` no cálculo de segmentos tolerados e desconsiderar viagens com inconsistências temporais na verificação de sobreposição conforme Resolução SMTR 3934/2026 (https://github.com/RJ-SMTR/pipelines_v3/pull/439)
- Altera `gps_viagem`, `gps_segmento_viagem` e `viagem_validacao` para processar partições modificadas de `viagem_informada` via macro `get_modified_partitions_filter`, utilizando as partições adjacentes apenas como contexto na verificação de viagens sobrepostas, e altera `viagem_valida` para processar as partições modificadas de `viagem_validacao` (https://github.com/RJ-SMTR/pipelines_v3/pull/439)
- Renomeia indicadores de `viagem_validacao` / `gps_segmento_viagem` para polaridade única (`true` = critério atendido) e inclui `indicador_servico_convergente` na composição de `indicador_viagem_valida`(https://github.com/RJ-SMTR/pipelines_v3/pull/439)

## [2.2.5] - 2026-07-16

### Alterado

- Altera teste `not_null` das colunas `id_servico_jae` e `servico_jae` adicionando `severity: warn` na tabela `gps_validador.sql` (https://github.com/RJ-SMTR/pipelines_v3/pull/375)

## [2.2.4] - 2026-07-09

### Adicionado

- Adiciona exceção de vistoria para veículos incluídos no Processo Nº 000301.009966/2026-65 e no Processo Nº 000301.009968/2026-54. (https://github.com/RJ-SMTR/pipelines_v3/pull/364)

## [2.2.3] - 2026-06-26

### Corrigido

- Corrige o filtro de validade dos registros de GPS no modelo `staging_gps` para considerar o atraso entre `datetime_envio` e `datetime_servidor` (https://github.com/RJ-SMTR/pipelines_v3/pull/314)

## [2.2.2] - 2026-06-25

### Adicionado

- Adiciona a coluna `consorcio` nos modelos `viagem_validacao` e `viagem_valida` (https://github.com/RJ-SMTR/pipelines_v3/pull/311)

## [2.2.1] - 2026-06-23

### Alterado

- Adiciona tolerância de 5 minutos na regra de sobreposição de viagens do modelo `viagem_validacao`. (https://github.com/RJ-SMTR/pipelines_v3/pull/292)

## [2.2.0] - 2026-06-17

### Alterado

- Altera materialização do modelo `aux_gps_filtrada` de `ephemeral` para `incremental` (particionada por `data`, clusterizada por `datetime_gps`) quando `15_minutos = false`, eliminando leituras repetidas dos dados brutos de GPS nos modelos `gps`, `aux_gps_velocidade`, `aux_gps_parada`, `aux_gps_trajeto_correto` e no teste `check_gps_treatment` (redução de ~66% dos bytes processados por materialização horária) (https://github.com/RJ-SMTR/pipelines_v3/pull/248)
- Adiciona filtro de partição nas leituras de `aux_gps_filtrada` nos modelos `gps`, `gps_15_minutos`, `aux_gps_velocidade`, `aux_gps_parada` e `aux_gps_trajeto_correto` (https://github.com/RJ-SMTR/pipelines_v3/pull/248)
- Remove colunas não utilizadas e torna incondicional o filtro de partição na CTE `gps_filtrada` do teste `check_gps_treatment` (https://github.com/RJ-SMTR/pipelines_v3/pull/248)
- Adiciona `aux_gps_filtrada` ao seletor `gps` (https://github.com/RJ-SMTR/pipelines_v3/pull/248)

## [2.1.1] - 2026-06-16

### Corrigido

- Corrige o teste `dbt_utils.relationships_where__id_auto_infracao__autuacao_disciplinar_historico` para adicionar tolerância entre o teste das tabelas `veiculo_fiscalizacao_lacre` e `autuacao_disciplinar_historico` (https://github.com/RJ-SMTR/pipelines_v3/pull/265)

## [2.1.0] - 2026-05-19

### Alterado

- Altera exceção no modelo `veiculo_dia` para tratamento de dados de licenciamento e infração entre `2026-05-01` e `2026-05-18` com `data_processamento`entre `2026-05-01` e `2026-05-18` devido à falha no fornecimento e captura dos dados. (https://github.com/RJ-SMTR/pipelines_v3/pull/195)

## [2.0.9] - 2026-05-14

### Alterado

- Altera fonte dos dados de operador de `operadoras` para `operadora_historico` no modelo `aux_gps_validador.sql` (https://github.com/RJ-SMTR/pipelines_v3/pull/182)
- Ajusta `test_completude_temperatura` para aceitar parâmetro `expected_qtd` (default 24) e define 96 para `temperatura_alertario`. Substitui lógica de `data_fim_ajustada` por `least(date_range_end, ontem)` em `test_completude_temperatura` e `test_completude_temperatura_inmet` para evitar falso negativo no dia corrente sem perder cobertura em reprocessamentos. (https://github.com/RJ-SMTR/pipelines_v3/pull/183)

### Adicionado

- Adiciona teste `dbt_expectations.expect_row_values_to_have_recent_data__datetime_captura__gps_validador` ao modelo `gps_validador` para conferir atualização da tabela (https://github.com/RJ-SMTR/pipelines_v3/pull/181)

## [2.0.8] - 2026-05-13

### Alterado

- Remove filtro da coluna `data` nas CTEs dos modelos `view_gps_brt_completo` e `view_gps_sppo_completo`, forçando a obrigatoriedade de um filtro de partição explícito por parte do usuário e evitando o consumo acidental de grandes volumes de dados. (https://github.com/RJ-SMTR/pipelines_v3/pull/179)

## [2.0.7] - 2026-05-11

### Alterado

- Altera exceção no modelo `veiculo_dia` para tratamento de dados de licenciamento e infração entre `2026-04-16` e `2026-04-30` com `data_processamento`entre `2026-04-16` e `2026-05-11` devido à falha no fornecimento e captura dos dados. (https://github.com/RJ-SMTR/pipelines_v3/pull/175)

## [2.0.6] - 2026-05-08

### Adicionado

- Adiciona teste de completude aos modelos `temperatura_inmet` e `temperatura_alertario` (https://github.com/RJ-SMTR/pipelines_v3/pull/167)

## [2.0.5] - 2026-05-06

### Adicionado

- Cria exceção no modelo `veiculo_dia` para tratamento de dados de licenciamento e infração entre `2026-04-25` e `2026-05-06`  devido à falha no fornecimento e captura dos dados. (https://github.com/RJ-SMTR/pipelines_v3/pull/161)
- Cria o modelo `view_gps_sppo_15_minutos` (https://github.com/RJ-SMTR/pipelines_v3/pull/162)

### Alterado

- Adiciona `require_partition_filter=true` à configuração do modelo `gps` (https://github.com/RJ-SMTR/pipelines_v3/pull/162)

## [2.0.4] - 2026-05-06

### Adicionado

- Cria modelo `view_gps_brt_completo` que une o histórico legado `br_rj_riodejaneiro_veiculos.gps_brt` com o novo `monitoramento.gps_brt_sonda` (https://github.com/RJ-SMTR/pipelines_v3/pull/148)

### Alterado

- Altera modelo `gps_viagem` para referenciar `view_gps_brt_completo` em substituição a `gps_brt` (https://github.com/RJ-SMTR/pipelines_v3/pull/148)
- Altera modelo `staging_temperatura_inmet` para adicionar a coluna `temperatura_maxima` (`TEM_MAX`), mantendo `temperatura` (`TEM_INS`) (https://github.com/RJ-SMTR/pipelines_v3/pull/150)
- Altera modelo `temperatura_inmet` para utilizar `temperatura_maxima` a partir de `DATA_SUBSIDIO_V23_INICIO` (2026-04-16) e `temperatura` (instantânea) antes dessa data, aplicando a regra tanto na fonte `meteorologia_inmet` quanto na contingência via `staging_temperatura_inmet` (https://github.com/RJ-SMTR/pipelines_v3/pull/150)
- Altera modelo `temperatura` para aplicar deslocamento de 1 hora nos dados do INMET apenas a partir de `DATA_SUBSIDIO_V23_INICIO` (2026-04-16), ajustando a janela de referência da temperatura máxima (https://github.com/RJ-SMTR/pipelines_v3/pull/150)

### Removido

- Remove modelo temporário `gps_brt` (https://github.com/RJ-SMTR/pipelines_v3/pull/148)

## [2.0.3] - 2026-04-16

### Adicionado

- Cria modelo `view_gps_sppo_completo` que une o histórico legado `br_rj_riodejaneiro_veiculos.gps_sppo` com o novo `gps_onibus_sppo` (https://github.com/RJ-SMTR/pipelines_v3/pull/119)
-
## [2.0.2] - 2026-03-19

### Alterado

- Alterado o teste `dbt_utils.relationships_where__id_auto_infracao__veiculo_fiscalizacao_lacre` para adicionar um atraso de 5 dias ao teste (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1333)

## [2.0.1] - 2026-03-09

### Adicionado

- Adiciona colunas `indicador_primeiro_segmento_valido` e `indicador_ultimo_segmento_valido` no modelo `gps_segmento_viagem` para validar se o primeiro e último segmento da viagem são considerados e possuem registros de GPS (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1302)
- Adiciona colunas `indicador_primeiro_segmento_valido` e `indicador_ultimo_segmento_valido` no modelo `viagem_validacao` e inclui na composição do `indicador_viagem_valida` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1302)

## [2.0.0] - 2026-02-25

### Adicionado

- Adiciona colunas `datetime_partida_informada`, `datetime_chegada_informada`, `datetime_partida_automatica`, `datetime_chegada_automatica`, `datetime_partida_considerada` e `datetime_chegada_considerada` nos modelos `gps_segmento_viagem`, `viagem_validacao` e `viagem_informada_monitoramento` para validação de início e fim de viagem com base em cerca eletrônica (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1240)
- Adiciona colunas `indicador_processamento_posterior_captura`, `indicador_processamento_anterior_chegada` e `indicador_prazo_envio` no modelo `viagem_validacao` para validação de inconsistências temporais (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1240)
- Adiciona coluna `indicador_viagem_sobreposta` no modelo `viagem_validacao` utilizando `datetime_partida_considerada` e `datetime_chegada_considerada` para detecção de sobreposição temporal (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1240)
- Adiciona coluna `id_viagem_planejada` nos modelos `staging_viagem_informada_rioonibus`, `staging_viagem_informada_brt`, `viagem_informada_monitoramento`, `gps_segmento_viagem`, `viagem_validacao` e `viagem_valida` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1240)
- Adiciona coluna `indice_validacao` na saída do modelo `viagem_validacao` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1240)
- Adiciona colunas `datetime_inicio_segmento`, `datetime_fim_segmento` e `datetime_processamento` no modelo `gps_segmento_viagem` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1240)
- Adiciona desambiguação temporal para rotas circulares no modelo `gps_segmento_viagem` utilizando ponto médio da viagem para distinguir primeiro e último segmento (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1240)
- Adiciona macro `partida_chegada_automatica_case` para cálculo de partida e chegada automáticas com base em cerca eletrônica (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1240)

### Alterado

- Altera modelo `gps_segmento_viagem` para filtrar GPS apenas entre `datetime_partida_considerada` e `datetime_chegada_considerada` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1240)
- Altera cálculo de `velocidade_media` no modelo `viagem_validacao` para utilizar `datetime_partida_considerada` e `datetime_chegada_considerada` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1240)
- Altera filtros de deduplicação no modelo `viagem_validacao` para particionar por `datetime_partida_considerada` e `datetime_chegada_considerada` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1240)
- Altera modelo `viagem_valida` para expor `datetime_partida_considerada` e `datetime_chegada_considerada` como `datetime_partida` e `datetime_chegada` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1240)
- Renomeia coluna `quantidade_segmentos_verificados` para `quantidade_segmentos_considerados` no modelo `viagem_validacao` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1240)
- Altera critérios de `indicador_viagem_valida` no modelo `viagem_validacao` para incluir validações de `indicador_processamento_posterior_captura`, `indicador_processamento_anterior_chegada` e `indicador_prazo_envio` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1240)
- Separa validação `datetime_chegada_considerada > datetime_partida_considerada` do `indicador_campos_obrigatorios` em novo indicador `indicador_chegada_posterior_partida` no modelo `viagem_validacao` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1240)
- Altera parsing de `datetime_captura` nos modelos `staging_viagem_informada_rioonibus` e `staging_viagem_informada_brt` para utilizar coluna `timestamp_captura` diretamente (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1240)

## [1.9.4] - 2026-02-23

### Corrigido

- Corrige o teste `test_check_regularidade_temperatura`, ajustando a lógica para o `indicador_temperatura_transmitida_viagem` quando o `indicador_temperatura_nula_viagem` for `false`. (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1254)
- Corrige o teste `test_consistencia_indicadores_temperatura`para considerar o `indicador_regularidade_ar_condicionado_viagem`como true quando a temperatura for nula.(https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1254)

## [1.9.3] - 2026-02-12

### Alterado

- Alterados os testes do modelo `gps_validador` para testar apenas o modo `Ônibus` quando executado pelo flow do subsídio (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1247)

## [1.9.2] - 2026-02-10

### Adicionado

- Migração dos modelos `gps_validador.sql`, `gps_validador_van.sql`, `gps_validador_aux.sql` e `staging_gps_validador.sql` para o repositório v3 (https://github.com/RJ-SMTR/pipelines_v3/pull/42)

## [1.9.1] - 2026-01-29

### Adicionado

- Adiciona `status` de Não licenciado para `tipo_veiculo` rodoviário no modelo `aux_veiculo_dia_consolidada`  [Processo nº 000300.003323/2026-18] (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1198)

## [1.9.0] - 2026-01-26

### Corrigido

- Corrige o teste `test_completude_temperatura`, ajustando a lógica para o intervalo de datas. (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1189)

### Adicionado

- Adiciona obrigatoriedade no filtro de partição nos modelos das tabelas `gps_validador.sql` e `gps_validador_van.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1186)

## [1.8.9] - 2026-01-22

### Adicionado

- Adiciona ao modelo `veiculo_dia` exceção ao prazo final de vistoria para o período entre `2026-01-01` e `2026-01-31` conforme RESOLUÇÃO SMTR Nº 3894 DE 29 DE DEZEMBRO DE 2025 (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1183)

## [1.8.8] - 2026-01-19

### Corrigido

- Corrige o modelo `temperatura`, ajustando a lógica do join para utilizar dados do Alerta Rio quando não houver dados do INMET (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1176)

## [1.8.7] - 2026-01-13

### Alterado

- Altera data de processamento para a exceção de ajuste no modelo `veiculo_dia` para correção de tecnologia, conforme MTR-CAP-2025/59482 (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1169)

## [1.8.6] - 2026-01-06

### Adicionado

- Adiciona ao modelo `autuacao_disciplinar_historico` a coluna `status` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1147)

### Alterado

- Altera o modelo `veiculo_dia` para exclusão de registros de autuações com `status` igual a "cancelado" (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1147)

## [1.8.5] - 2025-12-22

### Alterado

- Altera o modelo `veiculo_fiscalizacao_lacre` para correção duplicação de veículo (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1131)

## [1.8.4] - 2025-12-19

### Alterado

- Altera data de processamento para a exceção de ajuste no modelo `veiculo_dia` para correção de tecnologia, conforme MTR-CAP-2025/59482 (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1129)

## [1.8.3] - 2025-12-15

### Alterado

- Altera data de processamento para a exceção de ajuste no modelo `veiculo_dia` para correção de tecnologia, conforme MTR-CAP-2025/59482 (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1149)

## [1.8.2] - 2025-12-10

### Alterado

- Altera o filtro no modelo `veiculo_dia` para considerar `data` e `id_veiculo`(https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1100)
- Altera o teste `unique_combination_of_columns`para considerar `data`e `id_veiculo` do modelo `veiculo_dia` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1100)

## [1.8.1] - 2025-12-04

### Alterado

- Altera exceção para tratamento da data_ultima_vistoria no modelo `veiculo_dia` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1082)
- Altera a data de processamento no modelo `veiculo_dia` para corrigir a tecnologia apurada no período compreendido entre 2025-11-01 e 2025-11-15 (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1083)

## [1.8.0] - 2025-12-03

### Alterado

- Altera data de processamento para a exceção de ajuste no modelo `veiculo_dia` para correção de tecnologia, conforme MTR-CAP-2025/59482 (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1079)

### Corrigido

- Corrigido modelo `veiculo_fiscalizacao_lacre`ao adicionar o hífen ao regex e filtrando os veículos com placa corrigida. (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1081)

## [1.7.9] - 2025-12-02

### Alterado

- Acrescenta data de processamento para a exceção de ajuste no modelo `veiculo_dia` para correção de tecnologia, conforme MTR-CAP-2025/59482 (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1078)

## [1.7.8] - 2025-11-11

### Adicionado

- Adicionada exceção para tratamento da data_ultima_vistoria no modelo `veiculo_dia` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1048)

## [1.7.7] - 2025-11-04

### Alterado

- Remoção do filtro `indicador_ativa` da CTE `garagens` no modelo `aux_gps_parada` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/1025)

## [1.7.6] - 2025-10-22

### Adicionado

- Cria modelos `temperatura_alertario` e `temperatura`, alteração conforme `MTR-MEM-2025/02796` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/977)

### Alterado

- Move modelo `temperatura_inmet` para staging (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/977)

## [1.7.5] - 2025-10-21

### Corrigido

- Corrigida a duplicidade de autuações de ar-condicionado(https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/967)

## [1.7.4] - 2025-10-06

### Adicionado

- Adicionado o modelo de dicionário `dicionario_monitoramento` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/926)

## [1.7.3] - 2025-10-01

### Adicionado

- Cria modelo `viagem_valida` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/910)

### Corrigido

- Corrige `indicador_campos_obrigatorios` no modelo `viagem_validacao` para invalidar viagens com `datetime_partida` maior que `datetime_chegada` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/910)
- Corrige divisão por 0 no cálculo da `velocidade_media` no modelo `viagem_validacao` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/910)

### Removido

- Ajusta o modelo efêmero `monitoramento_servico_dia` removendo a macro `is_incremental`.(https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/907)

## [1.7.2] - 2025-09-25

### Corrigido

- Corrige coluna `timestamp_gps` para `datetime_gps` nos modelos `gps_viagem` e `gps_segmento_viagem` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/799)
- Corrige filtro da `partitions_query` no modelo `viagem_informada_monitoramento` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/799)

### Adicionado

- Cria `indicador_campos_obrigatorios` no modelo `viagem_validacao` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/799)
- Adiciona coluna `datetime_captura_viagem` no modelo `gps_segmento_viagem` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/799)

### Alterado

- Altera lógica no modelo `viagem_informada_monitoramento` para particionar pela data do `datetime_partida` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/799)
- Altera `partition_filter` no modelo `aux_gps_realocacao` para teste diário do GPS (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/869)

## [1.7.1] - 2025-09-23

### Removido

- Remove teste `not_null` da coluna temperatura no modelo `temperatura_inmet` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/890)

## [1.7.0] - 2025-09-17

### Alterado

- Alterado o modelo `veiculo_fiscalizacao_lacre` para considerar atualizações de lacres anteriores ao início da tabela caso a coluna `datetime_ultima_atualizacao_fonte` seja superior a `2024-04-01` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/880)

### Adicionado

- Adicionada exceção para lacres adicionados após o prazo entre `2025-09-01` e `2025-09-18` no modelo `veiculo_dia` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/880)

### Corrigido

- Corrigido os percentuais no `aux_veiculo_falha_ar_condicionado` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/874)

## [1.6.9] - 2025-09-15

### Corrigido

- Corrigido o modelo `monitoramento_servico_dia_v2` para a apuração por sentido (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/790)

## [1.6.8] - 2025-09-09

### Corrigido

- Corrige filtro no modelo `aux_gps_realocacao` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/857)

## [1.6.7] - 2025-09-01

### Alterado

- Move modelos do dataset `br_rj_riodejaneiro_bilhetagem` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/822)

## [1.6.6] - 2025-08-27

### Adicionado

- Cria o modelo `staging_temperatura_inmet` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/811)

### Alterado

- Altera o modelo `temperatura_inmet` para unir os dados `staging_temperatura_inmet` com `source("clima_estacao_meteorologica", "meteorologia_inmet")` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/811)
- Adicionada exceção para licenciamento entre `2025-08-01` e `2025-08-18` no modelo `veiculo_dia` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/816)

## [1.6.5] - 2025-08-19

### Corrigido

- Corrige filtro no modelo `aux_veiculo_falha_ar_condicionado` para filtrar veículos que aplicam as regras de climatização (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/796)

### Alterado

- Altera lógica das colunas de controle no modelo `aux_veiculo_falha_ar_condicionado` para alterar a coluna `datetime_ultima_atualizacao` somente se a linha alterar (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/796)
- Refatora modelos `aux_veiculo_falha_ar_condicionado` e `veiculo_regularidade_temperatura_dia` para não materializar dados antes de `DATA_SUBSIDIO_V17_INICIO` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/796)

## [1.6.4] - 2025-08-15

### Alterado

- Refatora modelos `aux_veiculo_falha_ar_condicionado` e `veiculo_regularidade_temperatura_dia` para não materializar dados antes de `DATA_SUBSIDIO_V20_INICIO`, alteração referente ao Processo.rio `MTR-CAP-2025/25179` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/788)

## [1.6.3] - 2025-08-14

### Alterado

- Refatora modelos `aux_veiculo_falha_ar_condicionado` e `veiculo_regularidade_temperatura_dia`(https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/787)

## [1.6.2] - 2025-08-13

### Adicionado

- Adicionada exceção para lacres adicionados após o prazo entre `2025-07-16` e `2025-07-31` no modelo `veiculo_dia` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/785)

### Corrigido

- Corrige teste `dbt_utils.relationships_where__id_auto_infracao__autuacao_disciplinar_historico` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/785)

## [1.6.1] - 2025-08-05

### Adicionado

- Adiciona teste `test_completude__temperatura_inmet` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/761)

## [1.6.0] - 2025-07-31

### Adicionado

- Cria modelos `aux_veiculo_falha_ar_condicionado`, `temperatura_inmet` e `veiculo_regularidade_temperatura_dia` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/703)
- Adiciona coluna `ano_fabricacao` nos modelos `veiculo_dia` e `aux_veiculo_dia_consolidada` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/703)
- Adiciona teste dos modelos `aux_veiculo_falha_ar_condicionado`, `temperatura_inmet` e `veiculo_regularidade_temperatura_dia` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/703)

### Alterado

- Refatora modelo `monitoramento_viagem_transacao` para utilizar os modelos `viagem_transacao_aux_v1` e `viagem_transacao_aux_v2` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/703)

## [1.5.9] - 2025-07-28

### Adicionado

- Adiciona testes de unicidade no modelo `veiculo_fiscalizacao_lacre.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/708)

## [1.5.8] - 2025-07-23

### Alterado

- Alterado o modelo `veiculo_fiscalizacao_lacre.sql` para lidar com correções dos dados capturados (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/719)

## [1.5.7] - 2025-07-10

### Alterado

- Alterada exceção para as datas de autuações disciplinares e dados de licenciamento de veículos no modelo `veiculo_dia.sql` para considerar tambem `data_inclusao_datalake` e `data_processamento` iguais a `2025-07-10`(https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/686)

## [1.5.6] - 2025-07-09

### Corrigido

- Corrigida a coluna `datetime_infracao` no modelo `staging_infracao` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/668)
- Corrigido os filtros dos testes do modelo `veiculo_fiscalizacao_lacre` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/681)
- Corrigido nome do teste do modelo `veiculo_dia` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/681)

### Alterado

- Altera coluna `datetime_autuacao` no modelo `veiculo_dia` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/682)

## [1.5.5] - 2025-07-08

### Alterado

- Altera filtro no modelo `veiculo_fiscalizacao_lacre` para não materializar dados com `id_auto_infracao` nulo (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/668)

## [1.5.4] - 2025-07-07

### Corrigido

- Corrigida a coluna `datetime_infracao` no modelo `staging_infracao.sql` para datas anteriores a `2025-06-25` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/666)

## [1.5.3] - 2025-06-30

### Corrigido

- Corrigida a verificação do status `Registrado com ar inoperante` no modelo `veiculo_dia.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/652)

### Adicionado

- Adiciona `exclusion_condition` no teste `dbt_expectations.expect_row_values_to_have_data_for_every_n_datepart__veiculo_dia` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/653)

## [1.5.2] - 2025-06-27

### Adicionado

- Adicionado limite de data para utilização dos dados do modelo `sppo_veiculo_dia.sql` no modelo`aux_veiculo_dia_consolidada.sql`(https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/648)
- Adicionada exceção para as datas de autuações disciplinares no modelo `veiculo_dia.sql` para considerar tambem autuações com `data_inclusao_datalake` = `2025-06-25`(https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/649)

## [1.5.1] - 2025-06-26

### Removido

- Remove a coluna `modo` do modelo `aux_veiculo_dia_consolidada.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/648)

## [1.5.0] - 2025-06-25

### Adicionado

- Cria modelos `autuacao_disciplinar_historico.sql`, `aux_veiculo_dia_consolidada.sql`, `aux_veiculo_gps_dia.sql` e `veiculo_dia.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/632)
- Adiciona coluna `id_execucao_dbt` no modelo `veiculo_fiscalizacao_lacre.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/632)

### Alterado

- Move modelo `infracao_staging.sql` do dataset `veiculo_staging` para `monitoramento_staging` e renomeia para `staging_infracao.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/632)

## [1.4.2] - 2025-06-24

### Alterado

- Alterado o cálculo da `km_apurada` no modelo `monitoramento_servico_dia_v2.sql` para somar a quilometragem dos veículos não licenciados e não vistoriados (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/629)
- Altera lógica do modelo `gps_segmento_viagem` para considerar vigência da camada dos túneis (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/617)

## [1.4.1] - 2025-06-06

### Adicionado

- Adiciona testes nos modelos `staging_gps`, `staging_realocacao` e `gps` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/614)

## [1.4.0] - 2025-05-29

### Alterado

- Altera lógica de validação de viagens no modelo `viagem_validacao` [quantidade_segmentos_validos >= quantidade_segmentos_necessarios] (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/585)
- Altera modelo `gps_viagem` adicionando dados de GPS da API da Cittati (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/585)

## [1.3.9] - 2025-05-28

### Adicionado

- Cria modelos `staging_veiculo_fiscalizacao_lacre.sql` e `veiculo_fiscalizacao_lacre.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/594)

## [1.3.8] - 2025-05-28

### Adicionado

- Cria modelo `gps_15_minutos_union` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/586)

### Alterado

- Altera lógica do modelo `aux_gps_trajeto_correto` para considerar trajetos alternativos (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/595)

## [1.3.7] - 2025-05-20

### Adicionado

- Cria modelos `gps`, `gps_15_minutos`, `aux_gps`, `aux_gps_filtrada`, `aux_gps_parada`, `aux_gps_realocacao`, `aux_gps_trajeto_correto`, `aux_gps_velocidade` ,`aux_realocacao` e `staging_garagens`(https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/297)

## [1.3.6] - 2025-05-13

### Corrigido

- Corrige referências a modelos desabilitados nos modelos `monitoramento_servico_dia.sql`, `monitoramento_servico_dia_tipo_viagem.sql`, `monitoramento_servico_dia_historico.sql` e `monitoramento_servico_dia_tipo_viagem_historico.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/574)

## [1.3.5] - 2025-03-25

### Alterado

- Alterado a lógica dos modelos `gps_segmento_viagem` e `viagem_validacao` para o monitoramento de viagens (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/458)

## [1.3.4] - 2025-02-27

### Corrigido

- Corrige os valores as colunas `valor_subsidio_pago` e `valor_penalidade` antes da apuração por faixa no modelo `monitoramento_servico_dia.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/465)

## [1.3.2] - 2025-02-21

### Alterado

- Torna filtro de partição obrigatório no modelo `gps_viagem.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/448)

## [1.3.1] - 2025-02-03

### Corrigido

- Transforma dados em branco em nulos no modelo `viagem_informada_monitoramento.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/408)

## [1.3.0] - 2025-01-22

### Alterado

- Adiciona as colunas `indicador_servico_planejado_gtfs`, `indicador_servico_planejado_os`, `indicador_servico_divergente` e `indicador_shape_invalido` no modelo `viagem_validacao.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/392)

- Adiciona a coluna `indicador_servico_divergente` no modelo `gps_segmento_viagem.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/392)

- Remove tratamento de sentido no modelo `viagem_informada_monitoramento.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/392)

### Corrigido

- Corrige trip_id inteiro nos modelos `staging_viagem_informada_rioonibus.sql` e `staging_viagem_informada_brt.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/392)

- Corrige filtro incremental no modelo `viagem_informada_monitoramento.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/392)

## [1.2.2] - 2025-01-08

### Adicionado

- Cria modelos `sumario_servico_dia_pagamento_historico.sql` e `sumario_servico_dia_tipo_viagem_historico.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/258)

- Adicionado o label `dashboard` aos modelos `sumario_servico_dia_pagamento_historico.sql` e `sumario_servico_dia_tipo_viagem_historico.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/258)

## [1.2.1] - 2025-01-03

### Adicionado

- Cria modelo `monitoramento_viagem_transacao.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/372)

## [1.2.0] - 2024-11-28

### Adicionado

- Cria modelo `staging_viagem_informada_brt.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/337)

### Alterado

- Adiciona viagens BRT no modelo: `gps_viagem.sql` e `viagem_informada_monitoramento.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/337)
- Altera data hardcoded por variável no modelo `gps_viagem.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/337)
- Cria corte de viagens na execução full nos modelos `gps_viagem.sql` e `gps_segmento_viagem.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/337)

## [1.1.0] - 2024-11-08

### Adicionado

- Cria modelos de validação de viagens: `gps_viagem.sql`, `gps_segmento_viagem.sql` e `viagem_validacao.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/237)

### Alterado

- Adiciona coluna `modo` no modelo `viagem_informada_monitoramento.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/237)

## [1.0.1] - 2024-10-23

### Corrigido

- Remove fuso horário na conversão para data do campo data_viagem no modelo `staging_viagem_informada_rioonibus.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/284)

## [1.0.0] - 2024-10-21

### Adicionado

- Cria modelos para tratamento de viagens informadas: `staging_viagem_informada_rioonibus.sql` e `viagem_informada_monitoramento.sql` (https://github.com/prefeitura-rio/pipelines_rj_smtr/pull/276)
