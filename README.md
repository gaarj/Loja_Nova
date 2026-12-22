# Pipeline ETL — Loja Nova (Arquitetura Medalhão no Databricks)

Projeto desenvolvido para o teste técnico de Engenharia de Dados, implementando um pipeline ponta a ponta (**Bronze → Silver → Gold**) sobre **Delta Lake** e **Unity Catalog** no **Azure Databricks**, com versionamento integrado via **Git Folders (`gaarj/Loja_Nova`)**.

---

## 1. Arquitetura e Infraestrutura

1. **Provisionamento Cloud (Azure):** Criação de Resource Group dedicado e implantação do workspace **Azure Databricks** (Premium/Trial) com computação Serverless.
2. **Governança e Armazenamento (Unity Catalog):** Criação do catálogo `databricks_vertem`, do schema `loja_nova` e de um **Managed Volume** (`/Volumes/databricks_vertem/default/source/`) para armazenar os arquivos brutos (`clientes.json`, `produtos.csv`, `pedidos_lote1.csv` e `pedidos_lote2.csv`).
3. **Versionamento (CI/Git):** Repositório `gaarj/Loja_Nova` conectado diretamente ao workspace via **Databricks Git Folders**.

### Estrutura do Repositório
* `01_bronze`: Ingestão dos 4 arquivos brutos em tabelas Delta físicas (`bronze_*`), preservando os tipos originais e adicionando metadados de auditoria (`arquivo_origem` e `data_ingestao`).
* `02_silver`: Limpeza, padronização, tratamento de quarentena (`silver_pedidos_quarentena`) e carga incremental idempotente via `MERGE INTO` (`silver_clientes`, `silver_produtos`, `silver_pedidos`).
* `03_gold`: Criação das tabelas analíticas físicas em Delta (`gold_receita_diaria_categoria`, `gold_vendas_por_estado`, `gold_top_clientes`).
* `04_qualidade`: Validações automatizadas de integridade que interrompem o pipeline (`raise_error`) em caso de violação.
* `Verificar inconsistencias nos dados`: Queries exploratórias de *Data Profiling* executadas diretamente sobre os arquivos no Volume via `read_files()`.
* `Verificar todas as tabelas SCHEMA loja_nova`: Queries de auditoria de volumetria e conferência final das 11 tabelas geradas.

---

## 2. Diagnóstico de Qualidade dos Dados (Data Profiling)

Antes de construir as transformações, foi realizada uma análise exploratória diretamente nos arquivos fonte, identificando as seguintes anomalias:

* **`clientes.json` (530 linhas → 500 clientes únicos):**
  * **30 registros duplicados** (CDC/atualizações de cadastro com diferentes `updated_at`, como o `customer_id = 30`).
  * **13 registros** com `email` nulo.
  * **46 registros** com `email` contendo espaços em branco nas extremidades e letras maiúsculas.
  * **35 registros** com `estado` em letras minúsculas.
* **`pedidos_lote1.csv` e `pedidos_lote2.csv` (5.920 linhas → 5.400 pedidos únicos):**
  * **520 registros** entre duplicatas exatas (ex.: `order_id = 100007` repetido no mesmo lote) e atualizações de status entre o Lote 1 e o Lote 2.
  * **87 registros** com `customer_id` nulo/vazio.
  * **71 registros** com `quantidade <= 0`.
  * **62 registros** com `preco_unitario <= 0`.
  * **808 registros** com `status` fora de padrão (minúsculas ou espaços extras).
  * **1.194 registros** com `order_date` em formato brasileiro (`dd/MM/yyyy`) misturado ao padrão ISO (`yyyy-MM-dd`).
  * **Chaves órfãs:** pedidos referenciando clientes inexistentes (IDs na faixa `900+`, ex.: `945`) e produtos inexistentes (`product_id = 999`).
* **`produtos.csv` (60 linhas → 60 produtos únicos):**
  * Arquivo delimitado por ponto e vírgula (`;`), exigindo configuração explícita (`sep => ';'`) na leitura Bronze. Sem duplicidades ou nulos.

---

## 3. Desenvolvimento por Camada

* **Camada Bronze:** Os pedidos foram ingeridos com `inferColumnTypes => false` para evitar que o Spark descartasse datas no formato `dd/MM/yyyy` como `NULL` antes da camada Silver. Todas as tabelas receberam `_metadata.file_name` e `current_timestamp()`.
* **Camada Silver e Quarentena:**
  * **Deduplicação:** Uso de `QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC) = 1` para garantir unicidade mantendo sempre o estado mais recente.
  * **Padronização de Datas:** Uso de `COALESCE(try_to_date(..., 'yyyy-MM-dd'), try_to_date(..., 'dd/MM/yyyy'))` para converter ambos os formatos para `DATE` sem perda de registros.
  * **Quarentena (`silver_pedidos_quarentena`):** Pedidos inválidos (`customer_id` nulo ou inexistente, `product_id` inexistente, `quantidade <= 0` ou `preco_unitario <= 0`) são desviados para a tabela de quarentena com a coluna `motivo` concatenando todas as falhas encontradas na linha.
  * **Idempotência:** A carga do Lote 1 e do Lote 2 utiliza `MERGE INTO` com a condição `WHEN MATCHED AND source.updated_at > target.updated_at`. Reexecutar qualquer lote não duplica registros nem sobrescreve dados mais novos com versões antigas.
* **Camada Gold:** Criadas como **tabelas Delta físicas** (`CREATE OR REPLACE TABLE ... USING DELTA`), desconsiderando pedidos com `status = 'CANCELADO'` no cálculo de receita (`quantidade * preco_unitario`) e utilizando `DENSE_RANK()` com `QUALIFY` para o Top 10 clientes.

---

## 4. Qualidade e Operação (Parte 4)

### 4.1. Checagens de Qualidade Implementadas
No notebook `04_qualidade`, foram implementadas 3 travas usando `raise_error()` (que falha a execução da task no Databricks caso a regra seja violada):
1. **Unicidade de chave primária:** Garante que `COUNT(*) = COUNT(DISTINCT order_id)` em `silver_pedidos`.
2. **Integridade de chaves:** Garante ausência de `NULL` em `order_id`, `customer_id` e `product_id` na Silver.
3. **Limite de quarentena:** Falha o pipeline se a proporção de registros rejeitados na quarentena ultrapassar **15%** do volume total processado, sinalizando possível quebra no sistema de origem.

### 4.2. Orquestração em Produção (Databricks Workflows / Jobs)
Para rodar este pipeline em produção de forma confiável, eu estruturaria um **Databricks Workflow (Job)** com a seguinte arquitetura:
* **Tarefas e Dependências (DAG):**
  1. `task_01_bronze` (ingestão dos arquivos diários) →
  2. `task_02_silver` (depende de `task_01_bronze` com condição *All succeeded*) →
  3. `task_03_qualidade` (depende de `task_02_silver`; atua como *quality gate* antes de atualizar os dados analíticos) →
  4. `task_04_gold` (depende de `task_03_qualidade`; só atualiza os dashboards comerciais se os testes de qualidade passarem).
* **Agendamento e Gatilhos:** Agendamento diário (*Scheduled Trigger*) após a janela de exportação do sistema transacional (ex.: `06:00 AM`), ou acionamento orientado a eventos (*File Arrival Trigger*) monitorando a chegada de novos arquivos no Volume do Unity Catalog.
* **Resiliência e Reprocessamento:**
  * Configuração de **Retries** (ex.: 2 tentativas com intervalo de 5 minutos) para falhas transitórias e alertas via e-mail/Slack em caso de falha (`On Failure`).
  * Como a camada Silver utiliza `MERGE INTO` condicionado ao `updated_at` e a quarentena também realiza *upsert* por chave e arquivo de origem, o reprocessamento (*backfill*) de qualquer lote histórico ou reexecução via botão **Repair Run** do Databricks Workflows é **100% idempotente**, sem risco de duplicação ou regressão de estado.

---

## 5. Perguntas Técnicas (Parte 5)

### 5.1. Qual a diferença entre particionamento, Z-ORDER e Liquid Clustering? Quando você escolheria cada um para `silver_pedidos`?
* **Particionamento (`PARTITIONED BY`):** Divide fisicamente os dados em subdiretórios distintos no storage com base nos valores de uma coluna. É indicado apenas para tabelas muito grandes (centenas de GBs ou TBs) usando colunas de **baixa cardinalidade** (ex.: ano/mês) que aparecem na maioria dos filtros. Na `silver_pedidos`, particionar por `order_date` geraria muitos arquivos pequenos (*small files*) devido ao baixo volume diário.
* **Z-ORDER (`OPTIMIZE ... ZORDER BY`):** Técnica de co-localização multidimensional que ordena os dados dentro dos arquivos Parquet existentes para melhorar o *data skipping* (leitura apenas dos arquivos relevantes) em colunas de **alta cardinalidade** usadas em filtros ou joins (ex.: `customer_id`, `product_id`). Exige reexecução manual periódica e reescreve arquivos já ordenados.
* **Liquid Clustering (`CLUSTER BY`):** Substituto moderno do particionamento estático e do Z-ORDER no Delta Lake. Organiza os dados de forma incremental e adaptativa sem criar diretórios rígidos, evitando *small files* e permitindo alterar as chaves de clusterização no futuro sem reescrever toda a tabela.
* **Escolha para `silver_pedidos`:** Para o volume atual do teste, nenhuma otimização física complexa é necessária; porém, em escala produtiva, eu escolheria **Liquid Clustering** (`CLUSTER BY (order_date, customer_id)`), pois atende simultaneamente aos filtros temporais das agregações Gold e aos joins por cliente/produto de forma incremental e sem gerar *small files*.

### 5.2. O que é o problema de *small files* e como você o resolveria em uma tabela Delta?
* **O problema:** Ocorre quando cargas frequentes (micro-batches, `MERGE INTO` diários ou particionamento excessivo) geram milhares de arquivos Parquet muito pequenos (poucos KBs ou MBs). Isso degrada drasticamente a performance de leitura porque o Spark gasta mais tempo listando metadados e abrindo/fechando arquivos no storage do que processando dados.
* **Como resolver no Delta Lake:**
  1. **Compactação manual/agendada:** Executar o comando `OPTIMIZE nome_tabela` para consolidar arquivos pequenos em arquivos maiores (idealmente entre 128 MB e 1 GB).
  2. **Otimização automática na escrita:** Habilitar `delta.autoOptimize.optimizeWrite = true` e `delta.autoOptimize.autoCompact = true` nas propriedades da tabela para que o próprio Databricks agrupe partições antes de gravar no disco.
  3. **Limpeza de arquivos obsoletos:** Executar periodicamente `VACUUM nome_tabela` (respeitando a retenção padrão de 7 dias) para remover arquivos antigos que ficaram órfãos após operações de `MERGE` e `OPTIMIZE`.

### 5.3. Como você usou IA neste teste?

Utilizei a IA para acelerar a codificação e a análise exploratória. Ao lidar com uma nova origem de dados como arquivos CSV ou JSON, o primeiro passo é realizar o profiling: verificar a volumetria e aplicar agrupamentos com HAVING e JOIN para entender a causa das duplicidades. Quando você já sabe exatamente o que procura nos dados, a IA agiliza muito a escrita das queries.

### Outras fontes de conhecimento:

https://www.udemy.com/certificate/UC-dddc9b3d-f106-412a-8f4a-417217cb247e/

https://www.udemy.com/certificate/UC-1a172684-0068-41a2-bb01-ca6265ec829e/


### Outros comandos:

Liquid Clustering: Substitui o particionamento estático e o Z-Order, reorganizando os dados de forma automática e flexível conforme as chaves de consulta mudam.

OPTIMIZE: Compacta vários arquivos pequenos em arquivos maiores e otimizados para acelerar a leitura da tabela (OPTIMIZE tabela).

Vacuum: Remove fisicamente arquivos antigos não referenciados pelo log do Delta para economizar armazenamento, após um período de retenção (VACUUM tabela RETAIN 168 HOURS).