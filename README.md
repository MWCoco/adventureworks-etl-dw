# Pipeline ETL Incremental e Data Warehouse — AdventureWorks

Projeto de Engenharia de Dados desenvolvido no curso de **Sistemas de Informação (UniSales)** que implementa uma arquitetura completa e containerizada de **ETL incremental**, extraindo dados transacionais do banco **AdventureWorks2016 (SQL Server)**, aplicando transformações em **Python/Pandas** orquestradas pelo **Apache Airflow** e carregando um **Data Warehouse em Star Schema (PostgreSQL)** pronto para consultas analíticas e indicadores de negócio (KPIs).

## 1. Arquitetura da Solução

Todo o ambiente é provisionado de forma reproduzível via **Docker Compose** (7 contêineres), com restauração automática do backup OLTP, inicialização automatizada do banco dimensional, credenciais padrão embutidas no `docker-compose.yml` (com suporte opcional a `.env`) e isolamento de portas.

```
┌────────────────────────┐      ┌──────────────────────────────────┐      ┌────────────────────────────┐
│   SQL Server 2022      │      │      Apache Airflow 2.8.1        │      │      PostgreSQL 15 (DW)    │
│   (OLTP - Porta 1433)  │ ───► │   LocalExecutor (Porta 8080)     │ ───► │     (OLAP - Porta 5434)    │
│  AdventureWorks2016    │      │  DAG: adventureworks_etl_pipeline│      │  Schemas: stage / dw       │
└────────────────────────┘      └──────────────────────────────────┘      └────────────────────────────┘
        ▲                                        │                                      │
        │                                        ▼                                      ▼
 sqlserver_restore                       postgres_airflow                       DBeaver / Power BI
 (Restore automático .bak)               (PostgreSQL 13 - Metadados)            (Validação e 10 KPIs)

```

### Serviços no `docker-compose.yml`

| Serviço | Imagem / Build | Porta (Host → Container) | Função | 
| ----- | ----- | ----- | ----- | 
| `sqlserver_oltp` | `mcr.microsoft.com/mssql/server:2022-latest` | `1433 → 1433` | Banco transacional de origem (OLTP) | 
| `sqlserver_restore` | `mcr.microsoft.com/mssql/server:2022-latest` | — | Executa o `RESTORE DATABASE` automático do `.bak` | 
| `postgres_dw` | `postgres:15` | `5434 → 5432` | Data Warehouse analítico (`adventureworks_dw`) | 
| `postgres_airflow` | `postgres:13` | Interna (`5432`) | Banco de metadados do Apache Airflow | 
| `airflow_init` | `Dockerfile_airflow` (Airflow 2.8.1) | — | Migração do banco e criação do usuário admin | 
| `airflow_webserver` | `Dockerfile_airflow` (Airflow 2.8.1) | `8080 → 8080` | Interface Web e monitoramento da DAG | 
| `airflow_scheduler` | `Dockerfile_airflow` (Airflow 2.8.1) | — | Agendamento (`@daily`) e execução das tasks | 

## 2. Modelagem Dimensional (Star Schema)

O Data Warehouse foi modelado no schema `dw` seguindo a abordagem dimensional de Kimball em **Star Schema**, com granularidade no **nível de item de pedido** (`bk_pedidoid` + `bk_itemid`), garantindo rastreabilidade com o sistema OLTP e precisão nos cálculos de desconto e rateio de frete.

### Tabelas do Schema `dw`

* **`dw.fato_vendas`**: Tabela fato central contendo chaves compostas de negócio (`bk_pedidoid`, `bk_itemid`), 6 chaves substitutas (`sk_tempo`, `sk_produto`, `sk_cliente`, `sk_territorio`, `sk_vendedor`, `sk_canal`), coluna de controle incremental (`data_modificacao`) e métricas (`quantidade`, `preco_unitario`, `desconto_unitario`, `valor_subtotal`, `valor_desconto_total`, `valor_receita_liquida`, `valor_frete_rateado`).

* **`dw.dim_tempo`**: Calendário analítico (`data_completa`, `ano`, `trimestre`, `mes`, `nome_mes`, `dia`, `dia_semana`) com nomes de meses e dias da semana em português.

* **`dw.dim_produto`**: Hierarquia de produtos (`bk_produto_id`, `codigo_produto`, `nome_produto`, `cor`, `nome_subcategoria`, `nome_categoria`).

* **`dw.dim_cliente`**: Cadastro de clientes e classificação (`bk_cliente_id`, `nome_cliente`, `tipo_cliente`).

* **`dw.dim_territorio`**: Estrutura geográfica (`bk_territorio_id`, `nome_regiao`, `codigo_pais`, `grupo_continente`).

* **`dw.dim_vendedor`**: Equipe comercial de vendas presenciais (`bk_vendedor_id`, `nome_vendedor`, `cargo`).

* **`dw.dim_canal`**: Canal de origem do pedido (`Presencial` e `Online`).

## 3. Pipeline ETL no Apache Airflow

A DAG `adventureworks_etl_pipeline` é configurada com agendamento `@daily`, `catchup=False` e **`max_active_runs=1`** (evitando condições de corrida no controle de marca d'água e na tabela de staging). As credenciais de banco são injetadas via variáveis `AIRFLOW_CONN_MSSQL_OLTP` e `AIRFLOW_CONN_POSTGRES_DW`, sem senhas hardcoded no código Python.

### Sequência de Tasks (6 Tasks)

1. **`sincronizar_dimensoes`**: Extrai e atualiza as dimensões no schema `dw` aplicando **SCD Tipo 1** (*Slowly Changing Dimension*), inserindo novos registros e sobrescrevendo atributos alterados sem duplicar chaves substitutas.

2. **`consultar_ultima_data`**: Consulta a maior `data_modificacao` presente em `dw.fato_vendas` (*High-Watermark*). Quando o DW está vazio, assume `1900-01-01 00:00:00.000`.

3. **`extrair_vendas_oltp`**: Extrai do SQL Server apenas registros inseridos ou modificados após a data de corte retornada via XCom.

4. **`transformar_vendas`**: Aplica limpeza, preenchimento da `dim_tempo` em português, mapeamento de chaves substitutas (`sk_*`), cálculo de receita líquida, descontos e rateio proporcional do frete por item (`valor_frete_rateado`).

5. **`carregar_fato_dw`**: Carrega os dados transformados na área temporária (`stage`) e executa `UPSERT` (`ON CONFLICT DO UPDATE`) em `dw.fato_vendas`, garantindo idempotência sem duplicidade de linhas.

6. **`validar_carga`**: Compara a contagem de linhas e a receita líquida total entre a origem (SQL Server) e o destino (PostgreSQL), garantindo a consistência dos dados após cada execução.

### Evidência da Carga Inicial vs. Carga Incremental

| Execução | Estratégia (*High-Watermark*) | Registros Extraídos | Duração Total | Total Final na `dw.fato_vendas` | 
| ----- | ----- | ----- | ----- | ----- | 
| **1ª Execução (Full)** | Após `1900-01-01 00:00:00.000` | `121.317` | `~19s` | `121.317` | 
| **2ª Execução (Incremental vazia)** | Após `2014-07-07 00:00:00.000` | `0` (-100%) | `~6s` | `121.317` (sem duplicatas) | 
| **3ª Execução (Incremental + SCD Tipo 1)** | Após `2014-07-07 00:00:00.000` (`UPDATE` simulado) | `1` fato + `1` produto | `~8s` | `121.317` (`0` inserida, `1` atualizada) | 

> **Roteiro de validação incremental:** Para reproduzir o teste com `UPDATE` na origem (SQL Server) e comprovar a atualização cirúrgica tanto na `dw.fato_vendas` quanto na `dw.dim_produto` (SCD Tipo 1), consulte o guia passo a passo em [`docs/demo_carga_incremental.md`](docs/demo_carga_incremental.md).

![Comparativo de execuções no Grid do Airflow](docs/imagens/grid.png)

![Log da carga inicial — extração OLTP](docs/imagens/extrair_vendas_oltp_logs_primeira_exec.png)

![Log da carga incremental — extração OLTP](docs/imagens/extrair_vendas_oltp_logs_segunda_exec.png)

![Log da validação de carga — primeira execução](docs/imagens/validar_carga_logs_primeira_exec.png)

![Log da validação de carga — segunda execução](docs/imagens/validar_carga_logs_segunda_exec.png)

## 4. Consultas Analíticas e Validação dos KPIs

Foram desenvolvidos e validados **10 indicadores de negócio (KPIs)** em SQL (PostgreSQL) no script `queries/consultas_pis.sql`:

 1. **KPI 1:** Faturamento total por período (ano/mês) e região geográfica.

 2. **KPI 2:** Ticket médio por cliente (`COUNT(DISTINCT bk_pedidoid)`).

 3. **KPI 3:** Média de desconto percentual (simples e ponderada) por categoria de produto.

 4. **KPI 4:** Quantidade vendida por categoria e subcategoria.

 5. **KPI 5:** Receita líquida histórica total (**`109.846.380,90`**).

 6. **KPI 6:** Desempenho e ranking de receita por vendedor (canal presencial).

 7. **KPI 7:** Comparativo de vendas por canal (`Presencial` vs. `Online`).

 8. **KPI 8:** Custo de frete médio por pedido por região geográfica.

 9. **KPI 9:** Volume de pedidos distintos faturados por mês e ano.

10. **KPI 10:** Top 10 produtos mais vendidos em volume e receita gerada.

### Destaques Validados no PostgreSQL

* **Receita e Pedidos Totais (KPI 5 e KPI 7):** `31.465` pedidos únicos e **`109.846.380,90`** de receita líquida. O canal **Presencial** concentra apenas **12,1%** dos pedidos (`3.806`), mas gera **73,3%** da receita (`80.487.703,01`), enquanto o canal **Online** responde por `27.659` pedidos e `29.358.677,89` em receita.

* **Frete Médio por Região (KPI 8):** Maior custo médio por pedido concentrado nas regiões `Central` (`621,08`), `Northeast` (`595,80`) e `Southeast` (`492,09`) dos EUA, contrastando com a `Australia` (`40,32` em `6.843` pedidos).

* **Líderes em Volume (KPI 10):** `AWC Logo Cap` (`8.311` unidades) e `Water Bottle - 30 oz.` (`6.815` unidades), com destaque de receita no Top 10 para `Long-Sleeve Logo Jersey, L` (`198.754,01`).

## 5. Estrutura do Repositório

```text
.
├── backup/
│   └── AdventureWorks2016.bak     # Backup oficial da Microsoft incluso para restauração automática
├── dags/
│   └── dag_adventureworks_etl.py  # Pipeline ETL incremental no Apache Airflow (6 tasks)
├── docs/
│   ├── demo_carga_incremental.md  # Roteiro passo a passo para testar carga incremental e SCD Tipo 1
│   └── imagens/                   # Evidências do Airflow, Star Schema e KPIs
├── logs/                          # Logs de execução do Airflow (ignorado no Git)
├── plugins/                       # Plugins customizados do Airflow
├── queries/
│   └── consultas_pis.sql          # Script com os 10 KPIs analíticos validados
├── sql/
│   └── init_dw.sql                # DDL de criação dos schemas stage/dw e tabelas Star Schema
├── .env.example                   # Modelo opcional de variáveis de ambiente
├── .gitignore                     # Arquivos ignorados (credenciais, logs e cache Python)
├── docker-compose.yml             # Orquestração dos 7 contêineres (com valores padrão)
├── Dockerfile_airflow             # Imagem customizada do Airflow com drivers ODBC SQL Server
├── requirements.txt               # Dependências Python da pipeline
└── README.md

```

## 6. Como Executar o Projeto Localmente

### Pré-requisitos

* [Docker Desktop](https://www.docker.com/products/docker-desktop/) instalado e em execução (com WSL 2 no Windows).

*(O backup `AdventureWorks2016.bak` já está incluso na pasta `backup/` do repositório para facilitar a reprodução imediata do ambiente.)*

### Passo a passo

1. **Clone o repositório:**

   ```
   git clone https://github.com/MWCoco/adventureworks-etl-dw.git
   cd adventureworks-etl-dw
   
   ```

2. **(Opcional) Personalize as variáveis de ambiente:**
   O projeto já sobe diretamente com credenciais padrão definidas no `docker-compose.yml` (sem necessidade de criar `.env`). Caso deseje alterar alguma senha ou porta, copie o modelo:

   ```
   cp .env.example .env
   
   ```

3. **Suba o ambiente completo:**

   ```
   docker compose up -d --build
   
   ```

   Aguarde cerca de 2 a 3 minutos até que os contêineres `sqlserver_restore` e `airflow_init` finalizem com status `Exited (0)`. Você pode conferir executando:

   ```
   docker ps -a
   
   ```

4. **Execute a pipeline no Airflow:**

   * Acesse **`http://localhost:8080`** (credenciais padrão: usuário `admin` e senha `admin`).

   * Ative a DAG **`adventureworks_etl_pipeline`** para disparar a carga inicial.

   * Após a conclusão das **6 tasks** em verde (incluindo `validar_carga`), clique em **Trigger DAG** novamente para validar a execução incremental vazia ou siga o roteiro de [`docs/demo_carga_incremental.md`](docs/demo_carga_incremental.md).

5. **Conecte ao Data Warehouse (DBeaver / PostgreSQL):**

   * **Host:** `localhost` (ou `127.0.0.1`)

   * **Porta:** `5434`

   * **Banco de Dados:** `adventureworks_dw`

   * **Usuário / Senha:** `admin_dw` / `password_dw`

   * Execute as consultas de `queries/consultas_pis.sql` para reproduzir os 10 KPIs.

## Autor

**Matheus Willian Côco**

Graduando em Sistemas de Informação — UniSales (Centro Universitário Salesiano)