# Design — Filtrar serviços não-SPPO no `test_consistencia_planejamento_feed`

## Intenção e porquê

O teste `test_consistencia_planejamento_feed` compara partidas e quilometragem entre o GTFS (lado planejado) e a Ordem de Serviço (OS), por feed, tipo de dia, tipo de OS, serviço, sentido e faixa horária. O lado planejado (`viagens`) já filtra `sistema = 'SPPO'`, mas o lado da OS (`ordem_servico`) não filtra sistema nenhum — puxa tudo de `ordem_servico_faixa_horaria_sentido` apenas pelo feed. Como a OS inclui serviços do sistema RIO e o GTFS do subsídio não contém dados do RIO, cada serviço RIO presente na OS cai no `full outer join` sem correspondência no lado planejado e dispara `indicador_ausencia_partidas_gtfs = true`. O resultado é um falso positivo: o teste acusa o GTFS, mas a inconsistência está na própria OS. Precisamos restringir o lado da OS ao universo SPPO.

## Objetivos

- Eliminar os falsos positivos causados por serviços não-SPPO (sistema RIO) presentes na OS.
- Preservar todas as divergências legítimas de serviços SPPO, inclusive ausências reais de partidas no GTFS.
- Usar a mesma definição de "SPPO" nos dois lados da comparação.

## Não-objetivos

- Não alterar a lógica de agregação, os indicadores de divergência nem as exceções de datas específicas já existentes no teste.
- Não classificar sistema no modelo da OS (`ordem_servico_faixa_horaria_sentido`) — a OS não carrega essa informação e isso seria mudança upstream desnecessária.
- Não mexer no comportamento do flow do GTFS (ramo `else` do `feed_filter`).

## Anti-objetivo

- Esconder lacunas reais do GTFS: uma solução que filtre a OS pela presença de planejamento mascararia serviços SPPO que existem na OS mas não têm viagem planejada. Isso seria uma falha mesmo "passando".

## Restrições

- É um teste dbt (`queries/tests/`), sem schema próprio; roda tanto no flow do subsídio (`treatment--subsidio-sppo-apuracao`, feeds vindos do calendário) quanto no flow do GTFS (feed único via `data_versao_gtfs`). O filtro precisa funcionar nos dois ramos do `feed_filter`.
- Formatar com `sqlfmt` após editar (regra do projeto).

## Abordagens consideradas

- **A1 — serviços SPPO direto de `routes_gtfs`:** `agency_id in ('22005','22002','22004','22003') and route_type = '700'`. Correto e robusto a nível de rota, mas duplica os "números mágicos" das agências já presentes em `aux_trips`.
- **A2 — serviços SPPO via `aux_trips` (escolhida):** reaproveita a classificação canônica `sistema = 'SPPO'` de `aux_trips`, a única fonte de verdade de sistema no projeto. Vantagem decisiva: o lado planejado (`viagens`) já deriva SPPO de viagem (`viagem_planejada.sistema`), então usar `aux_trips` (mesmo universo de viagens, mesma regra) faz os dois lados compararem exatamente o mesmo universo.
- **B — filtrar a OS pelos serviços com viagem planejada SPPO:** rejeitada. Enfraquece `indicador_ausencia_partidas_gtfs` — serviço SPPO presente na OS mas sem viagem planejada sumiria, escondendo lacunas reais do GTFS (viola o anti-objetivo).
- **C — adicionar coluna `sistema` na OS:** rejeitada. A OS não tem essa informação; exigiria mudança upstream (modelo, schema, testes) e ainda dependeria do GTFS para classificar.

Escolha: **A2**.

## Validação (dados reais, prod `rj-smtr`)

Varredura dos feeds de 2026-08 a 2026-12:

- O problema é real e recorrente: todo feed com contaminação tem 14 a 31 serviços do RIO na OS, todos com partidas — cada um é um falso positivo de ausência no teste atual.
- `os_sppo_sem_viagem_planejada = 0` em todos os feeds: o caso em que A e B divergiriam não ocorre neste histórico; A1, A2 e B produzem o mesmo resultado nos dados atuais. A2 é preferida por construção (coerência entre os dois lados e à prova do caso futuro que derrubaria B).

## Como fica (decisões de implementação)

- Adicionar uma CTE `servicos_sppo` no `test_consistencia_planejamento_feed.sql`: `select distinct feed_start_date, servico from {{ ref("aux_trips") }} where sistema = 'SPPO' and {{ feed_filter }}`.
- Restringir a CTE `ordem_servico` com `inner join servicos_sppo using (feed_start_date, servico)`.
- Reaproveitar o `feed_filter` existente, para funcionar nos dois ramos (subsídio e GTFS).
- Rodar `sqlfmt` no arquivo e `dbt parse` para validar.
- Registrar no `CHANGELOG` do planejamento.

## O que fica a cargo de quem implementa

- Confirmar via `dbt compile`/`parse` que a CTE inlined de `aux_trips` com o `feed_filter` compila nos dois ramos sem explosão de custo (predicado de feed empurrado para as partições de `routes_gtfs`/`trips_gtfs`).
