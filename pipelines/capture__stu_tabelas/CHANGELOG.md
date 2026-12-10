# Changelog - capture__stu_tabelas

## [1.3.0] - 2026-12-07

### Alterado

- `extract_stu_data` passa a usar Polars no lugar do pandas: o JSON do Airbyte é decodificado em blocos de 50 mil linhas com todos os campos como texto, e os registros novos ou alterados são encontrados por anti-join dos hashes da chave e da linha (https://github.com/RJ-SMTR/pipelines_v3/pull/903)
- Os arquivos do Airbyte são baixados antes da leitura, em vez de lidos em streaming do GCS (https://github.com/RJ-SMTR/pipelines_v3/pull/903)
- Campo aninhado ou objeto misturado com valores simples no mesmo campo falha a captura, em vez de pular o arquivo sem aviso (https://github.com/RJ-SMTR/pipelines_v3/pull/903)

### Corrigido

- Corrige chave primária da tabela `multa_postagem` de `Serie` e `CM` para `CodigoCIF`, que é única; a chave antiga fazia a captura regravar cerca de 120 mil linhas iguais por dia (https://github.com/RJ-SMTR/pipelines_v3/pull/903)
- Arquivos vazios ou com JSON malformado são pulados, em vez de descartar o dia anterior inteiro ou gravar o CSV sem cabeçalho (https://github.com/RJ-SMTR/pipelines_v3/pull/903)

## [1.2.0] - 2026-06-11

### Adicionado

- Refatora extract_stu_data para detectar registros novos/alterados por hashing por chave primária com PyArrow (https://github.com/RJ-SMTR/pipelines_v3/pull/238)

### Alterado

- Limita o número máximo de workers para 2 execuções simultâneas (https://github.com/RJ-SMTR/pipelines_v3/pull/238)
- Reduz período padrão de recaptura de 5 para 2 dias (https://github.com/RJ-SMTR/pipelines_v3/pull/238)
- Agrupa tabelas menores em um único shedule e ajusta horários (https://github.com/RJ-SMTR/pipelines_v3/pull/238)

### Corrigido

- Corrige chave primária da tabela `mod_chassi` de `cod_mod_chassi_carroceria` para `cod_mod_chassi` (https://github.com/RJ-SMTR/pipelines_v3/pull/238)

## [1.1.0] - 2026-04-27

### Alterado

- Divide a execução agendada em uma tabela por flow run (https://github.com/RJ-SMTR/pipelines_v3/pull/129)

## [1.0.0] - 2026-03-27

### Adicionado

- Cria flow `capture__stu_tabelas` (https://github.com/RJ-SMTR/pipelines_v3/pull/100)
