---
name: dbt-metadata
description: Implementa, completa e revisa metadados de governança em arquivos YAML do dbt nos níveis de modelo (schema.yml), origem (sources.yml), coluna (schema.yml) e produto de dados (exposures.yml), seguindo o guia SMTR, OpenMetadata e as classificações PII da LGPD. Use quando a tarefa envolver documentação, domínio, tags de privacidade, policy tags, freshness, recency ou linhagem de produtos de dados no dbt.
---

# Skill: Metadados dbt — modelos, origens, colunas e exposures

## Objetivo e escopo

Implementar ou revisar metadados de governança nos arquivos YAML do dbt conforme o guia de metadados da SMTR. Esta skill cobre os quatro níveis abaixo:

1. **Nível de modelo**: entradas em `models` de `queries/models/<dataset>/schema.yml`.
2. **Nível de origem**: entradas em `sources` e suas `tables` em `queries/models/sources.yml`.
3. **Nível de coluna**: entradas em `columns` de modelos em `queries/models/<dataset>/schema.yml`.
4. **Nível de produto de dados**: entradas em `exposures` de `queries/models/exposures.yml`.

Não confundir os campos e as regras de classificação entre os níveis. Em particular:

- Modelos e tabelas de origem devem ter uma classificação PII explícita, incluindo `PII.None` quando a ausência de dados pessoais tiver sido auditada.
- Colunas só recebem tag PII quando contêm dados pessoais; colunas sem dados pessoais não devem receber `PII.None`.
- `policy_tags` são controles técnicos do BigQuery e não substituem as tags PII do OpenMetadata.
- Exposures documentam produtos/consumidores de dados e sua finalidade; não são modelos dbt nem sources.

## Princípios obrigatórios

- Antes de editar, identificar o projeto dbt, os arquivos YAML relevantes, os ativos solicitados e o nível de metadados aplicável. Não alterar arquivos fora do escopo solicitado.
- Usar SQL dos modelos, YAMLs existentes, modelos upstream, declarações de sources, arquivos de ingestão, documentação e configurações disponíveis no repositório para fundamentar os metadados.
- **Não inventar** grão, chaves, fontes da verdade, regras de negócio, limitações, periodicidade, campos de carga, domínios, classificação PII, policy tags, direitos de acesso, tier, maturidade, owner, FQN ou finalidade de produto.
- Quando um campo obrigatório não puder ser determinado com segurança pelo repositório, solicitar apenas a informação que falta. Não preencher com texto genérico ou suposições.
- Preservar metadados existentes que continuem válidos. Ao atualizar listas de tags, manter tags não relacionadas à PII e acrescentar ou corrigir somente o necessário.
- Não renomear modelos, sources, tabelas ou colunas; não alterar SQL nem a lógica do pipeline como parte desta tarefa.
- Respeitar a organização e a formatação já usadas pelo projeto. Se não houver convenção, usar as estruturas desta skill.
- Não duplicar declarações. Atualizar a entrada existente quando o ativo já estiver declarado.
- Manter os valores de `meta.openmetadata.domain` em letras minúsculas e usar o nome cadastrado no OpenMetadata. Confirmar o valor em documentação/configuração do repositório ou em metadados existentes; não deduzir domínio apenas pelo nome do ativo.
- O domínio pode ser definido a nível de dataset. Se o modelo não possui a tag `meta.openmetadata.domain`, confira se o dataset possui domínio definido em `dbt_project.yml`.
- Não ampliar a tarefa para outros ativos ou níveis sem necessidade. Se a solicitação mencionar um modelo, avaliar também suas colunas quando o usuário pedir metadados completos; não modificar exposures relacionados sem solicitação ou evidência de que fazem parte do escopo.

## Fluxo de trabalho

1. **Entender a solicitação**: identificar o(s) ativo(s) e o(s) nível(is) solicitado(s): modelo, source/tabela, coluna ou exposure. Se o escopo não estiver explícito, examinar o contexto e os arquivos; perguntar antes de fazer alterações amplas.
2. **Localizar as declarações**: procurar YAMLs com `models:`, `sources:`, `columns:` e `exposures:`. O projeto pode dividir declarações em vários arquivos/diretórios.
3. **Inspecionar o contexto**:
   - Modelos: ler o SQL correspondente e acompanhar `ref()`/`source()` relevantes.
   - Sources: consultar declarações existentes, metadados do sistema/tabela de origem e arquivos de ingestão/documentação.
   - Colunas: conferir a expressão SQL, tipo, aliases, origem upstream e uso da coluna para descrever o conteúdo e identificar dados pessoais.
   - Exposures: identificar o produto consumidor, seu propósito, proprietário, tipo, maturidade, modelo Gold consumido e FQN já cadastrado no OpenMetadata.
   - Consultar declarações próximas para identificar convenções, sem copiar descrições ou classificações que não se apliquem ao ativo.
4. **Identificar lacunas**: verificar se os campos obrigatórios têm evidência suficiente. Pedir ao usuário/responsável somente os dados obrigatórios que não possam ser descobertos no repositório.
5. **Editar o YAML**: adicionar ou atualizar campos na hierarquia correta, mantendo os demais metadados e a estrutura do arquivo.
6. **Validar**: conferir indentação, sintaxe YAML, ausência de duplicatas e consistência dos campos. Não é necessário validar por meio de comandos do dbt, visto que há processos posteriores de validação no CI/CD. Não executar `dbt run`, `dbt build` ou operações que alterem dados apenas para validar metadados.
7. **Relatar o resultado**: informar arquivos/ativos/níveis alterados, validações realmente executadas e campos obrigatórios que permaneceram pendentes.

---

## 1. Nível de modelo — `models` em `queries/models/<dataset>/schema.yml`

### Campos obrigatórios

Cada modelo documentado deve conter (apenas modelos materializados devem conter documentação. Ou seja, não adicionar documentação para modelos ephemeral):

- `name`: nome técnico existente do modelo dbt, em minúsculas e `snake_case`. O nome do modelo dbt é o nome do arquivo sem a extensão. O guia recomenda nome no singular. Não renomear para adequar ao padrão; sinalizar eventual divergência separadamente.
- `description`: descrição informativa e contextual em bloco YAML multilinha (`>`). Deve responder, com base em evidências, a:
  - **Tipo do objeto**: Se é uma tabela ou uma view (Não especificar "tabela incremental").
  - **Grão**: o que representa uma linha da tabela.
  - **Natureza temporal**: se representa estado atual, fotografia/snapshot ou histórico.
  - **Chaves**: identificador único e/ou chaves relevantes para joins.
  - **Fontes da verdade**: tabelas, sistemas ou fontes que fundamentam o modelo. Não falar nomes específicos de tabelas de staging ou auxiliares (nesses casos faça uma descrição do dado), já que elas não estão disponíveis ao público em geral.
  - **Regras e premissas de negócio**: filtros, critérios, cálculos e interpretações relevantes.
  - **Limitações conhecidas**: exclusões, lacunas de cobertura, atrasos ou ressalvas importantes.
- `meta.openmetadata.domain`: domínio ou subdomínio cadastrado no OpenMetadata, obrigatoriamente em letras minúsculas. Adicione domain apenas se o domínio da tabela for diferente do domínio definido no dataset.
- `config.tags`: incluir obrigatoriamente uma classificação PII da taxonomia do OpenMetadata:
  - `PII.Sensitive`: o modelo contém dados pessoais sensíveis.
  - `PII.NonSensitive`: o modelo contém dados pessoais não sensíveis, como CPF, e-mail, nome ou placa de veículo.
  - `PII.None`: usar quando a ausência de dados pessoais tiver sido efetivamente verificada/auditada. É a declaração explícita do caso negativo.

A classificação deve refletir os dados presentes no modelo final, considerando também colunas herdadas de modelos e sources upstream. Se houver dados pessoais de categorias diferentes, seguir a taxonomia/convenção estabelecida no projeto ou pedir confirmação; não omitir dados pessoais nem escolher uma classificação por suposição.
Se já houver algum campo preenchido no modelo, substitua o que está preenchido apenas se for requisitado. Mesmo que os valores atuais não estejam seguindo o padrão do guia.

**Atenção**: as tabelas em um dataset com nome `_staging` ou dentro de uma pasta `staging` não necessitam de metadados a nível de coluna.

### Campos opcionais

- `meta.openmetadata.tier`: nível de criticidade do ativo no OpenMetadata, quando definido (por exemplo, `Tier.Tier1`). Não inferir o tier.
- Tags de criticidade em `config.tags` (por exemplo, `Tier.Tier1` ou `Tier.Tier2`) somente quando essa for a convenção efetivamente usada pelo projeto. O guia menciona `tier` em `meta.openmetadata`, mas também apresenta exemplos com `Tier.*` em `config.tags`; verificar o padrão existente e não duplicar a mesma classificação nos dois locais sem exigência explícita do pipeline.
- `tests` com `dbt_utils.recency`, quando houver campo temporal e intervalo de atualização conhecidos. Esse teste também pode alimentar `dcterms:accrualPeriodicity` no DCAT-BR. Não inventar `datepart`, `field` ou `interval`.
- Outros campos existentes devem ser preservados, desde que não conflitem com o padrão.

### Estrutura de referência

```yaml
version: 2

models:
  - name: indicador_viagem_completa
    description: >
      Uma linha por viagem realizada, identificada conforme os critérios de completude do modelo.
      A chave de identificação é composta pelos campos definidos na lógica SQL do modelo.
      Construída a partir das fontes operacionais documentadas no próprio modelo.
      Considera as regras de negócio e limitações descritas na transformação SQL.

    config:
      tags:
        - "PII.None" # Usar somente após auditoria de ausência de dados pessoais.
        # - "Tier.Tier1" # Incluir apenas quando o tier estiver definido.

    meta:
      openmetadata:
        domain: "mobilidade"

    # Incluir apenas quando a regra de atualização for conhecida e aplicável.
    # tests:
    #   - dbt_utils.recency:
    #       datepart: day
    #       field: data_atualizacao
    #       interval: 1
```

O conteúdo é apenas um molde estrutural. Substituir o texto ilustrativo pelos fatos verificados no modelo real.

---

## 2. Nível de origem — `sources` em `queries/models/sources.yml`

### Campos obrigatórios da source

Cada source deve conter:

- `name`: nome lógico da origem no dbt, em minúsculas e `snake_case`. Preservar o nome existente.
- `description`: explicar o propósito dos dados, o sistema operacional/externo de origem e a periodicidade ou dinâmica de carga. Não afirmar frequência sem documentação.
- `meta.openmetadata.domain`: domínio cadastrado no OpenMetadata, em letras minúsculas.
- `tables`: lista das tabelas pertencentes à source.

### Campos obrigatórios de cada tabela da source

Cada item de `tables` deve conter:

- `name`: nome lógico da tabela no dbt, preservando a declaração existente.
- `description`: explicar o conteúdo e a finalidade da tabela com base na documentação e no contexto disponível.
- `config.tags`: incluir obrigatoriamente uma classificação PII:
  - `PII.Sensitive` para dados pessoais sensíveis;
  - `PII.NonSensitive` para dados pessoais não sensíveis;
  - `PII.None` quando a ausência de dados pessoais tiver sido efetivamente verificada/auditada.

Classificar cada tabela individualmente. Não aplicar automaticamente a mesma tag a todas as tabelas de uma source. Se a classificação não puder ser confirmada, pedir validação ao responsável.

### Campos opcionais

- `database`, `schema` e `identifier`: localização física da tabela no BigQuery/Data Lake. Só preencher quando confirmados por configuração, catálogo ou documentação.
- `loaded_at_field`: campo que representa o momento de carga/ingestão.
- `freshness`: limites de atualização para alerta, com `warn_after` e `error_after`, quando houver SLA ou regra operacional conhecida. Não criar limites arbitrários.
- Outras tags já existentes devem ser preservadas.


### Estrutura de referência

```yaml
version: 2

sources:
  - name: bilhetagem_jae
    database: rj-smtr-dev
    schema: jae
    description: >
      Dados brutos de transações e validações do sistema de bilhetagem digital Jaé.
      Captados pelo pipeline de ingestão conforme a periodicidade operacional documentada.

    meta:
      openmetadata:
        domain: "bilhetagem"

    tables:
      - name: transacoes
        identifier: transacoes_validacao_jae
        description: >
          Registros brutos de validações de cartões nos validadores dos ônibus e estações.
          Utilizados como insumo para as análises de passageiros e subsídio.
        loaded_at_field: datetime_processamento
        freshness:
          warn_after: {count: 2, period: hour}
          error_after: {count: 6, period: hour}
        config:
          tags:
            - "PII.Sensitive"
```

O exemplo é ilustrativo. Confirmar sistema, finalidade, periodicidade, identificador físico, campo de carga, freshness, domínio e classificação PII antes de reutilizar valores.

---

## 3. Nível de coluna — `columns` em `schema.yml`

Este nível define os metadados semânticos, jurídicos e de classificação por campo de um modelo dbt. A classificação de coluna é granular e não deve ser confundida com a classificação global do modelo.

### Campos obrigatórios por coluna

Cada coluna documentada deve conter:

- `name`: nome técnico exatamente igual ao definido na query SQL, em letras minúsculas e `snake_case`. Não renomear a coluna.
- `description`: explicação clara e padronizada do conteúdo, incluindo:
  - **Descrição do dado**: o conceito representado pela coluna.
  - **Explicação/observação**: quando aplicável, entre colchetes e em minúsculas (por exemplo, `[818, 011sn]`). Não adicionar observações sem evidência.
  - **Unidade de medida**: quando aplicável, obrigatoriamente ao final da descrição, entre parênteses e usando as siglas indicadas no guia, como `(R$)`, `(km)`, `(R$/km)` ou `(km/h)`.
  - **Dado Protegido**: se a coluna for protegida por policy_tag, incluir `[protegido]` ao final da descrição. Caso o modelo seja uma view, adicione o `[protegido]` caso a coluna tenha policy_tag na fonte.
  - **Partição**: se a coluna for a coluna de partição da tabela, adicione `[partição]` ao final da descrição. Caso o modelo seja uma view, adicione o `[partição]` caso a coluna seja a partição na fonte.
  - A descrição da coluna pode estar definida em um doc no arquivo `queries/models/docs.md`. Antes de criar a descrição da coluna, verifique se já existe um doc que supre a necessidade e use-o.
    - é possível usar o doc desta forma `"{{ doc('nome') }}"` ou desta `"{{ doc('nome') }} ['protegido]"`

### Tags PII por coluna

As tags PII são necessárias quando a coluna contém dados pessoais:

- `tags: ["PII.Sensitive"]`: para dado pessoal sensível, como biometria ou dados de saúde.
- `tags: ["PII.NonSensitive"]`: para dado pessoal não sensível/genérico, como CPF, nome, placa de veículo ou e-mail.
- **Não adicionar tag PII** quando a coluna não contiver dado pessoal. Não usar `PII.None` no nível de coluna.

Avaliar o conteúdo real e a possibilidade de identificação direta ou indireta. Colunas com códigos ou identificadores também podem ser dados pessoais quando permitem associar o registro a uma pessoa, diretamente ou em conjunto com outras informações. Se a classificação for incerta, solicitar validação; não inferir ausência de dado pessoal pelo nome da coluna.

### Campos opcionais e condicionais

- `policy_tags`: lista com o Resource Name da Policy Tag do BigQuery Data Catalog. Usar **somente** quando a coluna exigir restrição de acesso e mascaramento/controle técnico nativo no BigQuery. Não inventar resource names. A policy tag não substitui `tags` PII.
- `meta.openmetadata.dct_access_rights`: preencher somente quando o direito de acesso da coluna for mais restritivo que o nível global do modelo. Não repetir o valor global em todas as colunas nem inferir a restrição. (Adicionar sempre que a coluna tiver policy tags)
  - Valores Permitidos para Nível de Acesso (dct_access_rights):
    - Restrito - Preparatório de Defesa Jurídica do MRJ (Art. 1º da Resolução PGM nº 1141/2023)
    - Restrito - Informação Preparatória (Art. 7º, §3º, da Lei nº 12.527/2011)
    - Restrito - Fase Interna da Licitação (Art. 34 da Lei nº 13.303/2016 e Lei nº 14.133/2021)
    - Restrito - Informação de Criança e Adolescente (Artigos 143 e 247 da Lei nº 8.069/1990 – ECA)
    - Restrito - Informação de Dados Pessoais (Art. 31 da Lei nº 12.527/2011)
    - Restrito - Informações Confidenciais da Assistência Social (Código de Ética do Assistente Social - Lei 8662/1993)
    - Restrito - Processo Disciplinar ou Sindicância (Decreto nº 38.256/2014)
    - Restrito - Processos de Autocomposição (Art. 30 da Lei nº 13.140/2015)
    - Restrito - Situação Econômico-Financeira de Sujeito Passivo (Art. 198, caput, da Lei nº 5.172/1966 - CTN)
    - Restrito - Tratados, Acordos e Atos Internacionais (Art. 36 da Lei nº 12.527/2011)
    - Restrito - Direito Autoral (Lei nº 9.610/1998)
    - Restrito - Propriedade Intelectual (software) (Lei nº 9.609/1998)
    - Restrito - Protocolo pendente de análise de restrição (Art. 6º, III, da Lei nº 12.527/2011)
    - Restrito - Segredo de Justiça no Processo Civil (Art. 189 da Lei 13.105/2015)
    - Restrito - Segredo de Justiça no Processo Penal (Art. 201, §6º, do Decreto-Lei 3.689/1941)
    - Restrito - Segredo Industrial (Lei nº 9.279/1996)
    - Restrito - Sigilo Comercial (Sociedades Anônimas) (Art. 155, § 2º da Lei nº 6.404/1976)
    - Restrito - Sigilo Contábil (Art. 1.190 da Lei nº 10.406/2002)
    - Restrito - Sigilo de nome, imagem, qualificação e demais info (Art. 5º, II da Lei 12.850/13)
    - Restrito - Sigilo do Inquérito Policial (Art. 20 do Decreto-Lei 3.689/1941)
    - Restrito - Sigilo dos autos (Art. 7° da Resolução CNMP n° 23/2007)
    - Restrito - Sigilo Empresarial (Art. 169 da Lei nº 11.101/2005)
    - Restrito - Sigilo Funcional - SFC (Art. 26, §3º, da Lei nº 10.180/2001)
    - Restrito - Sigilo por Possibilidade de Risco ou Dano (Art. 45 do Decreto nº 7.845/2012)
    - Restrito - Sigilo Procedimento Admin. de Responsabilização (Art. 5º do Decreto nº 11.129/2022)
    - Restrito - Sigilo Profissão do Advogado (Art. 7°, inciso II, da Lei n°11.767/2008)
    - Sigiloso - Documento Preparatório - Sigiloso (Art. 7º, § 3º, da Lei nº 12.527/2001)
    - Sigiloso - Informação Pessoal Sensível (Art. 31 da Lei nº 12.527/2011)
    - Sigiloso - Reserva do Processo Ético (Art. 13 do Decreto nº 6.029/2007 e Art. 14 da Reso)
    - Sigiloso - Segredo de Justiça no Processo Civil (Art. 189 da Lei 13.105/2015)
    - Sigiloso - Segredo de Justiça no Processo Penal (Art. 201, §6º, do Decreto-Lei 3.689/1941)
    - Sigiloso - Sigilo Bancário (Art. 1º da Lei Complementar nº 105/2001b)
    - Sigiloso - Sigilo Fiscal (Art. 198, caput, da Lei nº 5.172/1966)
    - Sigiloso - Sigilo de Acordo de Leniência (Art. 31, §1º, do Decreto nº 8.420/2015)
    - Sigiloso - Sigilo do Inquérito Policial (Art. 20 do Decreto-Lei 3.689/1941)
    - Sigiloso - Sigilo dos autos (Art. 7° da Resolução CNMP n° 23/2007)
    - Sigiloso - Sigilo Procedimento Administ. de Responsabilização (Art. 5º do Decreto nº 11.129/2022)
    - Sigiloso - Sigilo Profissão de Advogado (Art. 7°, inciso II, da Lei n°11.767/2008)
    - Outros da lista oficial da LAI/DCAT-BR: https://github.com/cgugovbr/guia-ckan/blob/master/INTEGRACAO-DCAT-BR.md

- Outras propriedades preexistentes devem ser preservadas.

### Estrutura de referência

```yaml
version: 2

models:
  - name: viagem_completa
    description: >
      Uma linha por viagem realizada, representando uma viagem completa identificada.

    columns:
      - name: data
        description: "Data da realização da viagem de transporte público (YYYY-MM-DD)."

      - name: id_veiculo
        description: "Identificador único do veículo de transporte coletivo [número da ordem do veículo]."

      - name: cpf_motorista
        description: "CPF do motorista responsável pela condução do veículo na viagem [apenas dígitos]."
        tags:
          - "PII.NonSensitive"
        # Incluir somente se houver necessidade real de restrição/masking no BigQuery.
        # policy_tags:
        #   - 'projects/<project>/locations/<location>/taxonomies/<taxonomy>/policyTags/<policy_tag>'
        # Incluir somente se mais restritivo que o acesso global do modelo.
        # meta:
        #   openmetadata:
        #     dct_access_rights: "Restrito - Informação de Dados Pessoais (Art. 31 da Lei nº 12.527/2011)"

      - name: distancia_percorrida
        description: "Distância total percorrida pelo veículo durante a viagem realizada (km)."
```

A estrutura acima é ilustrativa. Não adicionar tag PII à coluna `data`, `id_veiculo` ou qualquer outro campo sem avaliar o dado real e o contexto de identificação. A ausência de tag em coluna não substitui a classificação PII obrigatória do modelo.

---

## 4. Nível de produto de dados — `exposures` em `exposures.yml`

Exposures registram entregáveis analíticos e produtos finais (por exemplo, dashboards, modelos de Machine Learning e aplicações/APIs). Sua finalidade é estender a linhagem downstream do modelo dbt até o consumidor e documentar o propósito, o valor público/institucional e o amparo legal do produto.

### Campos obrigatórios

Cada exposure deve conter:

- `name`: nome técnico do produto em `snake_case`, único no projeto. Preservar o nome existente.
- `type`: tipo nativo suportado pelo fluxo de linhagem do OpenMetadata. Usar somente `dashboard`, `ml` ou `application`. Não usar tipos como `report` se o pipeline do projeto não os reconhecer.
- `description`: descrição estruturada em Markdown, normalmente em bloco YAML multilinha (`>`), contendo, quando aplicável:
  - **Propósito**: para que o produto existe e qual problema atende.
  - **Valor de negócio/institucional ou público**: como apoia decisões, serviços ou transparência.
  - **Amparo legal/contrato**: instrumento legal, TED, convênio ou referência aplicável, quando existente.
  - **Observações operacionais**: contexto relevante para uso, atualização ou interpretação.
  Não inventar finalidade, valor público ou fundamento legal; solicitar os dados faltantes quando forem obrigatórios para a documentação.
- `maturity`: nível de maturidade/estabilidade do produto: `high`, `medium` ou `low`.
- `depends_on`: lista com referência dbt ao modelo Gold consumido, por exemplo `- ref('viagem_completa')`.
- `owner`: responsável direto pelo produto de dados (time ou usuário que o criou/mantém), usando a estrutura aceita pelo projeto. Exemplo do guia: `owner: {name: "smtr_analytics"}`. Não confundir o owner do produto com Owners/Experts herdados do domínio no OpenMetadata.
- `meta.openmetadata.open_metadata_fqn`: FQN exato do produto já existente no OpenMetadata, usado para conectar o exposure à entidade consumidora ingerida no catálogo.
- `meta.openmetadata.domain`: domínio cadastrado no OpenMetadata, em letras minúsculas.

### Regra de linhagem

Para clareza do grafo e publicação em catálogos, cada exposure deve depender idealmente de apenas um modelo analítico da camada Gold. Se o produto consumir vários modelos, considerar — conforme a arquitetura e orientação da equipe — consolidá-los em uma view/modelo unificado antes de declarar o exposure. Não alterar dependências ou SQL automaticamente apenas para satisfazer essa recomendação.

### Campos opcionais

- `config.tags`: opcional conforme o guia. Quando utilizado, deve incluir o tier de criticidade do produto (por exemplo, `Tier.Tier1`), desde que o tier esteja definido. Preservar outras tags válidas.
- Outros campos já adotados pelo projeto podem ser mantidos, desde que não contrariem os requisitos acima.

### Estrutura de referência

```yaml
version: 2

exposures:
  - name: subsidio_viagens_dashboard
    type: dashboard # Valores suportados: dashboard, ml, application
    maturity: high

    description: >
      # Painel de Apuração de Viagens Realizadas (Subsídio Operacional)

      **Propósito:** Dashboard interativo para acompanhamento e validação das viagens realizadas
      conforme o planejamento da operação do transporte coletivo.

      **Valor Institucional:** Evidência técnica e estatística para subsidiar decisões financeiras,
      cálculo de repasses do subsídio público e transparência na prestação de contas.

      **Amparo Legal / Contrato:** Instrumento contratual aplicável, quando documentado.

    depends_on:
      - ref('viagem_completa')

    owner:
      name: "smtr_analytics"

    config:
      tags:
        - "Tier.Tier1"

    meta:
      openmetadata:
        domain: "mobilidade"
        open_metadata_fqn: "powerbi_pcrj.smtr_workspace.dashboard_subsidio_viagens"
```

O exemplo é ilustrativo. Confirmar tipo, maturidade, dependência, owner, domínio e FQN com as fontes do projeto e o catálogo. Nunca inventar FQN: ele deve corresponder exatamente à entidade consumidora já ingerida no OpenMetadata.

---

## 5. Regras gerais de edição e qualidade

- Usar `>` para descrições multilinha quando isso melhorar a legibilidade e seguir o padrão do guia.
- Escrever descrições em português claro, contextualizadas e específicas ao ativo; evitar textos vagos como “Tabela de dados” ou “Dados do sistema X”.
- Não confundir `config.tags` com `columns[].tags`: a classificação PII do modelo/source fica no local definido para aquele nível; a classificação granular da coluna fica em `columns[].tags`.
- Para modelos, garantir uma classificação PII adequada entre `PII.Sensitive`, `PII.NonSensitive` e `PII.None` em `config.tags`.
- Para cada tabela de source, garantir uma classificação PII adequada em `config.tags`.
- Para colunas, aplicar `PII.Sensitive` ou `PII.NonSensitive` somente quando houver dado pessoal; nunca aplicar `PII.None` a uma coluna sem dados pessoais.
- Para exposures, preencher os campos obrigatórios de produto e usar um FQN válido do OpenMetadata.
- `PII.None` não significa “não sei” ou “não encontrei evidência”; significa que foi verificada a ausência de dados pessoais no modelo/tabela.
- Não adicionar `policy_tags` apenas porque uma coluna possui PII. Elas são necessárias somente quando houver requisito específico de controle de acesso/mascaramento nativo no BigQuery e o resource name correto estiver disponível.
- Não adicionar `dct_access_rights` quando a restrição da coluna for igual à restrição global do modelo; usar apenas quando for mais restritiva.
- Preservar `tests`, `freshness`, `loaded_at_field`, `meta`, `config`, tags e demais propriedades existentes que continuem válidas.
- Se houver divergência entre o guia e a convenção atual do projeto, preservar o conteúdo existente que não comprometa os requisitos obrigatórios e apontar a divergência no resumo. Não fazer migrações amplas sem solicitação.
- Não adicionar descrições inventadas apenas para deixar o YAML aparentemente completo. Campos obrigatórios sem evidência devem ser reportados como pendentes e submetidos à validação humana.

## 6. Checklist antes de concluir

### Para cada modelo

- [ ] Declaração existente atualizada, sem duplicação.
- [ ] Descrição informa o grão e, quando aplicável, natureza temporal, chaves, fontes da verdade, regras de negócio e limitações.
- [ ] `meta.openmetadata.domain` existe e está em minúsculas.
- [ ] Existe uma classificação PII adequada em `config.tags`.
- [ ] Classificação sustentada por evidência ou confirmada pelo responsável.
- [ ] Tier e `dbt_utils.recency` só foram adicionados quando seus valores eram conhecidos.

### Para cada source e tabela

- [ ] Source tem `name`, `description`, `meta.openmetadata.domain` e `tables`.
- [ ] Descrição da source explica propósito, sistema de origem e periodicidade de carga conhecida.
- [ ] Cada tabela tem `name`, `description` e classificação PII em `config.tags`.
- [ ] `database`, `schema`, `identifier`, `loaded_at_field` e `freshness` só foram preenchidos com valores confirmados.
- [ ] Metadados e tags preexistentes que continuam válidos foram preservados.

### Para cada coluna

- [ ] `name` corresponde exatamente ao nome da coluna no SQL.
- [ ] `description` explica o dado e inclui observações/unidade quando aplicáveis.
- [ ] Colunas com dados pessoais têm `PII.Sensitive` ou `PII.NonSensitive` em `tags`.
- [ ] Colunas sem dados pessoais não receberam `PII.None`.
- [ ] `policy_tags` só foram usados quando exigidos para restrição/mascaramento e com resource name confirmado.
- [ ] `meta.openmetadata.dct_access_rights` só foi preenchido quando mais restritivo que o nível global do modelo.

### Para cada exposure

- [ ] `name`, `type`, `description`, `maturity`, `depends_on` e `owner` estão definidos.
- [ ] `type` é `dashboard`, `ml` ou `application`.
- [ ] `depends_on` referencia o(s) modelo(s) dbt corretos, preferencialmente um único modelo Gold.
- [ ] `meta.openmetadata.domain` está em minúsculas.
- [ ] `meta.openmetadata.open_metadata_fqn` corresponde exatamente a uma entidade existente no OpenMetadata.
- [ ] Quando `config.tags` for utilizado, o tier está definido e foi incluído.

### Validação geral

- [ ] YAML sintaticamente válido, indentação correta e sem entradas duplicadas.
- [ ] Apenas os arquivos e níveis solicitados foram alterados.
- [ ] Nenhum SQL ou lógica do pipeline foi alterado.
- [ ] O resumo final distingue alterações, validações executadas e informações pendentes de confirmação humana.
