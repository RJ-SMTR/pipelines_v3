# Changelog - treatment__viagem_validacao

## [1.0.11] - 2026-12-21

### Alterado

- Exclui o `dbt_utils__relationships_where__data_id_viagem__viagem_valida` do pós-teste do flow, pois a auxiliar `aux_viagem_temperatura` ainda não foi atualizada para a janela nesse ponto da esteira ([#993](https://github.com/RJ-SMTR/pipelines_v3/issues/993)).

## [1.0.10] - 2026-12-21

### Adicionado

- Adiciona o selector `snapshot_viagem_validacao` ao flow para executar o snapshot dbt após a materialização e preservar o histórico de `monitoramento.viagem_validacao` ([#1012](https://github.com/RJ-SMTR/pipelines_v3/pull/1012)).

## [1.0.9] - 2026-12-16

### Alterado

- Atualiza a documentação do parâmetro `use_partition_dates`: todas as viagens do intervalo informado são recalculadas sem exigir exceção ([PR #992](https://github.com/RJ-SMTR/pipelines_v3/pull/992)).


## [1.0.8] - 2026-12-07

### Alterado

- Exclui o `test_consistencia_calendario__viagem_validacao` do pós-teste do flow, pois ele roda no pré-teste da apuração do subsídio ([PR #958](https://github.com/RJ-SMTR/pipelines_v3/pull/958)).

## [1.0.7] - 2026-11-11

### Adicionado

- Configura o pós-teste do flow para rodar os testes dos modelos `viagem_validacao` e `viagem_valida` ([PR #880](https://github.com/RJ-SMTR/pipelines_v3/pull/880)).

## [1.0.6] - 2026-10-26

### Adicionado

- Adiciona o parâmetro `use_partition_dates` para reprocessar diretamente as partições do intervalo informado (https://github.com/RJ-SMTR/pipelines_v3/pull/632)

## [1.0.5] - 2026-10-21

### Adicionado

- Inclui o selector `gps_v2_conecta_sistema_rio` nas fontes de dados do flow e as dependências correspondentes no Dockerfile (https://github.com/RJ-SMTR/pipelines_v3/pull/783)

### Corrigido

- Inclui a captura `capture__conecta_sistema_rio_viagem_informada` no Dockerfile do flow, dependência transitiva das constantes de `treatment__viagem_informada` (https://github.com/RJ-SMTR/pipelines_v3/pull/783)

## [1.0.4] - 2026-09-11

### Corrigido

- Inclui a fonte Maxtrack no selector de validação de viagens e as dependências correspondentes no Dockerfile do flow (https://github.com/RJ-SMTR/pipelines_v3/pull/665)

## [1.0.3] - 2026-09-10

### Alterado

- Remove o atraso de 24 horas da validação de viagens e usa diretamente o selector de `viagem_informada` como fonte de dados (https://github.com/RJ-SMTR/pipelines_v3/pull/664)

## [1.0.2] - 2026-07-29

### Alterado

- Altera `VIAGEM_VALIDACAO_DELAY_HOURS` para 24 horas, permitindo feedback diário da validação enquanto correções na janela de 5 dias são reprocessadas via partições modificadas de `viagem_informada` (https://github.com/RJ-SMTR/pipelines_v3/pull/439)

## [1.0.1] - 2026-07-07

### Removido

- Remove dependência do GPS do Cittati (https://github.com/RJ-SMTR/pipelines_v3/pull/360)

## [1.0.0] - 2026-04-29

### Adicionado

- Cria flow `treatment__viagem_validacao` (https://github.com/RJ-SMTR/pipelines_v3/pull/136)
