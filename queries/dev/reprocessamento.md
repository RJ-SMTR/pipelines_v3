# Reprocessamento local com dbt

Adicione a saída `reprocessamento` do [perfil de exemplo](profiles-example.yml)
ao seu `dev/profiles.yml`. Defina `DBT_REPROCESSAMENTO_DATASET` com o nome do
dataset da execução. O target materializa os modelos nesse dataset em
`rj-smtr-dev`. Cada tabela mantém o alias original, com o dataset original
como prefixo no formato `<dataset_original>__<alias>`. Por exemplo,
`monitoramento.viagem_informada` vira `<dataset>.monitoramento__viagem_informada`.
Para modelos sem dataset configurado, o prefixo é `dbt__`, seguindo o perfil
de produção. A seleção continua usando o nome do modelo no dbt.

## Manifesto para o defer

Em `queries/`, gere o manifesto de referência com o target `prod`. Use
`target-base/` para esse manifesto e `target/` para a saída do reprocessamento.

```bash
dbt parse --profiles-dir ./dev --target prod --target-path target-base
```

## Executar o reprocessamento

Copie o [exemplo de variáveis](reprocessamento-vars.example.yml) e ajuste o
intervalo e as demais configurações para o caso em análise.

```bash
cp dev/reprocessamento-vars.example.yml dev/reprocessamento-vars.yml
export DBT_REPROCESSAMENTO_DATASET=reprocessamento_2026_11_08
```

Se as tabelas ainda não existirem no dataset, inicialize-as com
`--empty`. O dbt cria as tabelas com as entradas de `ref()` e `source()`
limitadas a zero linhas.

```bash
dbt run --empty --profiles-dir ./dev --target reprocessamento \
  --defer --state target-base --favor-state \
  --select gps_viagem gps_segmento_viagem \
  --vars "$(cat dev/reprocessamento-vars.yml)"
```

Se apenas uma das tabelas estiver ausente, selecione somente o modelo
correspondente na inicialização. Com as tabelas criadas, rode a cadeia
normalmente:

```bash
dbt run --profiles-dir ./dev --target reprocessamento \
  --defer --state target-base --favor-state \
  --select gps_viagem gps_segmento_viagem viagem_validacao viagem_valida \
  --vars "$(cat dev/reprocessamento-vars.yml)"
```

Os modelos selecionados leem entre si no dataset do reprocessamento. Com
`--favor-state`, as dependências via `ref()` fora da seleção que constam no
manifesto usam as relações de produção. Omita essa flag para usar uma
dependência local preparada, como `<dataset>.monitoramento__viagem_informada`
reconstruída com um corte de captura. As chamadas a `source()` seguem as
definições do projeto.
