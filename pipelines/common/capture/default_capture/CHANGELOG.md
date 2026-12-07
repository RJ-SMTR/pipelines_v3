# Changelog - default_capture

## [1.0.10] - 2026-12-04

### Alterado

- `download_contracts_from_commit` passa a usar uma sessão autenticada via GitHub App para baixar os contratos de dados, evitando falhas por limite de requisições (`429`) na API do GitHub (https://github.com/RJ-SMTR/pipelines_v3/pull/956)
- `setup_environment` cria o arquivo da chave privada do GitHub App a partir do segredo `github_v3_api` (https://github.com/RJ-SMTR/pipelines_v3/pull/956)

## [1.0.9] - 2026-12-02

### Adicionado

- Adiciona a função de pré-tratamento `add_context_columns` (`pipelines/common/utils/pretreatment.py`), que adiciona colunas com valor fixo definidas em `extra_parameters["context_columns"]`; as colunas vão para o `content` (https://github.com/RJ-SMTR/pipelines_v3/pull/946)

## [1.0.8] - 2026-11-26

### Alterado

- `transform_raw_to_nested_structure` passa a usar Polars no lugar do pandas para transformar o raw na estrutura aninhada, preservando o texto do raw no `content` (sem remover zeros à esquerda, adicionar ou remover `.0` ou converter booleanos em números) (https://github.com/RJ-SMTR/pipelines_v3/pull/897)
- `read_raw_data` lê o raw em blocos com Polars e traduz os `pretreatment_reader_args` do formato do pandas; `dtype` e `convert_dates` deixam de ter efeito e argumentos não suportados levantam erro (https://github.com/RJ-SMTR/pipelines_v3/pull/897)
- `pretreat_funcs` anotadas com `pd.DataFrame` continuam recebendo os dados em pandas; `strip_string_columns` passa a ser nativa em Polars (https://github.com/RJ-SMTR/pipelines_v3/pull/897)
- Adiciona as dependências `polars` e `pyarrow` (https://github.com/RJ-SMTR/pipelines_v3/pull/897)

## [1.0.7] - 2026-10-21

### Adicionado

- Adiciona a task `validate_data_contract_relationships`, que valida os relationships dos contratos com os arquivos brutos das fontes referenciadas, capturadas na mesma execução e na mesma partição; as falhas são notificadas junto com as da validação individual em `check_data_contract` (https://github.com/RJ-SMTR/pipelines_v3/pull/781)
- O importador dos contratos traduz os testes dbt `relationships` e `dbt_utils.relationships_where` em relationships do tipo `foreignKey` (https://github.com/RJ-SMTR/pipelines_v3/pull/781)

### Alterado

- `validate_raw_data_contract` deixa de validar os relationships, que dependem de outras fontes (https://github.com/RJ-SMTR/pipelines_v3/pull/781)
- Os arquivos brutos em CSV são validados a partir de uma cópia em Parquet: o datacontract relia o CSV a cada verificação de presença de coluna; se o CSV não puder ser convertido, a validação usa o arquivo original e as falhas são notificadas (https://github.com/RJ-SMTR/pipelines_v3/pull/781)

### Corrigido

- `SourceTable` passa a ignorar schedules com `active: false` ao obter o cron da captura, deixando de esperar arquivos de capturas desativadas na verificação de completude das fontes (https://github.com/RJ-SMTR/pipelines_v3/pull/783)

## [1.0.6] - 2026-10-13

### Corrigido

- Preserva o diretório inferido do flow em `SourceTable`, evitando `FileNotFoundError` na criação da tabela de logs e a interrupção da captura quando `flow_folder_name` não é informado. (https://github.com/RJ-SMTR/pipelines_v3/pull/758)

## [1.0.5] - 2026-10-08

### Adicionado

- Persiste o resultado de cada extração (`timestamp_captura`, `sucesso` e `erro`) na tabela externa `<table_id>_logs`, com a mesma partição da tabela de origem. (https://github.com/RJ-SMTR/pipelines_v3/pull/751)
- Adiciona o método `get_logs_table` em `SourceTable` (https://github.com/RJ-SMTR/pipelines_v3/pull/751)

### Alterado

- `get_api_data` passa a repetir a requisição em falhas de conexão, timeout e transferência incompleta, e a rejeitar respostas JSON que não sejam objeto ou lista (https://github.com/RJ-SMTR/pipelines_v3/pull/751)
- `get_raw_api_list` passa a exigir que cada resposta seja uma lista e `get_raw_api` passa a aceitar `timeout` (https://github.com/RJ-SMTR/pipelines_v3/pull/751)
- `SourceTable.create` passa a usar `exists_ok=True`, evitando falha na criação concorrente da tabela externa (https://github.com/RJ-SMTR/pipelines_v3/pull/751)

## [1.0.4] - 2026-09-10

### Alterado

- Reutiliza o retry de `get_api_data` quando uma resposta esperada como JSON é inválida (https://github.com/RJ-SMTR/pipelines_v3/pull/650).

## [1.0.3] - 2026-06-23

### Adicionado

- Adiciona suporte ao parâmetro opcional `should_capture_task` em `create_capture_flows_default_tasks`, permitindo interromper a captura antes da extração quando a fonte não tiver dados novos. (https://github.com/RJ-SMTR/pipelines_v3/pull/306)

## [1.0.2] - 2026-06-12

### Alterado

- Adiciona parâmetro `timeout` configurável em `get_api_data` e `get_raw_api_list` (https://github.com/RJ-SMTR/pipelines_v3/pull/246)

## [1.0.1] - 2026-02-24

### Alterado

- Torna parâmetro source_table_ids opcional (https://github.com/RJ-SMTR/pipelines_v3/pull/52)

## [1.0.0] - 2025-11-24

### Adicionado

- Cria flow genérico de captura (https://github.com/RJ-SMTR/pipelines_v3/pull/4)
