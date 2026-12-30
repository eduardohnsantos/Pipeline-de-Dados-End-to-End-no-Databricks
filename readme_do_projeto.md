# Pipeline de Dados End-to-End no Databricks (Arquitetura Medallion)

Pipeline completo de Engenharia de Dados construído no **Databricks** com **Unity Catalog**, **Delta Lake** e **PySpark / Spark SQL**, seguindo a **Arquitetura Medallion (Bronze, Silver e Gold)** para inteligência no setor de **turismo e viagens** no Brasil.

O projeto integra previsões meteorológicas das 27 capitais brasileiras com o calendário oficial de feriados nacionais, permitindo análises de sazonalidade térmica, amplitude térmica e planejamento de ofertas turísticas.

---

## 🎯 Objetivos do Projeto

* Ingerir dados de forma resiliente a partir de APIs públicas (**OpenWeatherMap** e **BrasilAPI**) em zona de *landing* particionada no Unity Catalog.
* Estruturar o fluxo ponta a ponta em camadas **Bronze**, **Silver** e **Gold** com **Delta Lake**.
* Garantir **qualidade de dados**, **idempotência** (`MERGE INTO`), **otimização** (`OPTIMIZE` / `VACUUM`) e **auditoria** (*Time Travel*).
* Orquestrar a execução automatizada via **Databricks Workflows (Jobs)** com notebooks modularizados.

---

## 🏗️ Arquitetura e Fluxo de Dados

```text
[OpenWeatherMap API]   [BrasilAPI - Feriados]
          \                   /
           v                 v
    [Nb_01_ingestao_raw]  (Retry + Backoff)
                  |
                  v
   Volume Unity Catalog (Raw - JSON particionado por ano/mes/dia)
                  |
                  v
    [Nb_02_bronze_delta]  (Tabelas Delta + Metadados Técnicos)
                  |
                  v
    [Nb_03_silver_tratamento_upsert]  (Explode + Data Quality + MERGE INTO)
                  |
                  v
    [Nb_04_gold_modelagem_governanca]  (Star Schema + SQL + Governança + Time Travel)
```

---

## 📁 Estrutura do Repositório

```text
Pipeline-de-Dados-End-to-End-no-Databricks/
├── docs/
│   └── evidencia_workflow.png       # Print da execução do Databricks Workflow (DAG)
├── Nb_00_utils_config               # Configurações globais e widgets compartilhados (%run)
├── Nb_01_ingestao_raw               # Extração resiliente das APIs para Volume Raw
├── Nb_02_bronze_delta               # Carga bruta em tabelas Delta com metadados de auditoria
├── Nb_03_silver_tratamento_upsert   # Desaninhamento, validação e carga incremental idempotente
├── Nb_04_gold_modelagem_governanca  # Modelo dimensional, perguntas de negócio e governança Delta
└── README.md
```

---

## ⚙️ Camadas da Arquitetura Medallion

### 0. Configuração Compartilhada (`Nb_00_utils_config`)
Centraliza os **widgets dinâmicos** (`catalog`, `schema`, `volume`, `data_referencia`) e os caminhos de tabelas e volumes, sendo importado em todos os notebooks via `%run ./Nb_00_utils_config`.

### 1. Camada Raw / Landing (`Nb_01_ingestao_raw`)
* **Fontes:**
  * **OpenWeatherMap Forecast API:** previsão meteorológica para as 27 capitais do Brasil.
  * **BrasilAPI:** calendário de feriados nacionais do ano de referência.
* **Resiliência:** política de *retries* com *exponential backoff* e *timeout* para falhas de rede e *rate limit* (`429`/`5xx`).
* **Armazenamento:** arquivos JSON particionados por `ano=YYYY/mes=MM/dia=DD/` em Volume do Unity Catalog (`/Volumes/workspace/clima_turismo/raw/`).
* **Segurança:** chave da API parametrizada via widget (`openweather_api_key`), sem credenciais *hardcoded* no repositório.

### 2. Camada Bronze (`Nb_02_bronze_delta`)
Leitura fiel dos JSONs originais via PySpark e gravação em tabelas Delta gerenciadas em modo `append` com `mergeSchema=true`:
* `workspace.clima_turismo.bronze_feriados_raw`
* `workspace.clima_turismo.bronze_clima_raw`

**Metadados de auditoria adicionados:** `_data_ingestao`, `_arquivo_origem` e `_data_referencia`.

### 3. Camada Silver (`Nb_03_silver_tratamento_upsert`)
Tratamento, padronização e confiabilidade dos dados:
* Desaninhamento duplo (`explode`) do JSON de clima e agregação diária por cidade.
* Padronização de nomes (`snake_case`) e tipagem forte.
* **Data Quality:** remoção de nulos críticos, deduplicação por janela (`row_number`) e filtro de faixas físicas válidas (temperatura entre `-50 °C` e `60 °C`; umidade entre `0%` e `100%`).
* **Idempotência:** carga incremental via `MERGE INTO` nas tabelas:
  * `workspace.clima_turismo.silver_feriados`
  * `workspace.clima_turismo.silver_clima`

### 4. Camada Gold (`Nb_04_gold_modelagem_governanca`)
Modelagem dimensional (**Star Schema**) voltada ao negócio de turismo:

| Objeto | Tipo | Descrição |
| :--- | :--- | :--- |
| `gold_dim_cidades` | Dimensão | Capitais brasileiras monitoradas (`id_cidade`, `cidade`, `pais`) |
| `gold_dim_feriados` | Dimensão | Feriados nacionais, dia da semana e indicador de feriado prolongado |
| `gold_fato_medicoes_climaticas` | Fato | Métricas diárias, amplitude térmica, classificação térmica e flag `eh_feriado` |
| `gold_vw_clima_feriados` | View | Visão analítica integrada para consumo em BI |

**Governança e Otimização Delta:**
* Comentários documentados no **Unity Catalog** (`COMMENT ON TABLE` e `ALTER TABLE ... COMMENT`).
* Compactação e limpeza com **`OPTIMIZE`** e **`VACUUM RETAIN 168 HOURS`**.
* Auditoria e versionamento demonstrados com **`DESCRIBE HISTORY`** e **`VERSION AS OF 0`** (*Time Travel*).

---

## 📊 Perguntas de Negócio Respondidas (Spark SQL)

O notebook `Nb_04_gold_modelagem_governanca` responde a 4 análises diretamente sobre a camada Gold:
1. **Top 5 capitais mais quentes** (potenciais destinos de verão).
2. **Top 5 capitais com maior amplitude térmica média** (variação diária).
3. **Distribuição de capitais por perfil térmico** (`Calor Intenso`, `Agradável`, `Frio / Ameno`).
4. **Comparativo climático entre datas de feriado e dias comuns**.

---

## 🔄 Orquestração (Databricks Workflows)

O pipeline é executado de ponta a ponta pelo job **`pipeline_clima_turismo_medallion`** em compute **Serverless**, com encadeamento linear de dependências:

`01_ingestao_raw` → `02_bronze_delta` → `03_silver_tratamento_upsert` → `04_gold_modelagem_governanca`

![Evidência do Workflow no Databricks](docs/evidencia_workflow.PNG)

*(Execução validada com status **Succeeded** em **2m 8s**).*

---

---

## 📈 Visualização de Dados (AI/BI Dashboard)

Para consumo executivo, foi criado o painel **Painel Clima e Turismo - Brasil** diretamente no **Databricks AI/BI Dashboards**, conectado à view `workspace.clima_turismo.gold_vw_clima_feriados`.

O dashboard reúne os 4 indicadores principais do negócio:
* **Top 5 capitais mais quentes** (temperatura média em °C)
* **Top 5 capitais com maior amplitude térmica média**
* **Distribuição de capitais por perfil térmico** (`Calor Intenso`, `Agradável`, `Frio / Ameno`)
* **Comparativo climático entre feriados e dias comuns**

![Evidência do Dashboard no Databricks](docs/evidencia_dashboard.png)

## 🚀 Como Executar

1. No Databricks, vá em **Workspace → Create → Git folder** e clone este repositório.
2. Obtenha uma chave gratuita no [OpenWeatherMap](https://openweathermap.org/api).
3. Crie um **Job** no Databricks Workflows encadeando os notebooks na ordem `01` → `02` → `03` → `04`.
4. Na task `01_ingestao_raw`, configure o parâmetro `openweather_api_key` com a sua chave (ou utilize **Databricks Secrets**).
5. Execute o job (**Run now**) e consulte as tabelas no **Catalog Explorer** em `workspace.clima_turismo`.

---

## 🛠️ Stack Tecnológica

* **Plataforma:** Databricks (Serverless Compute & Workflows)
* **Governança & Storage:** Unity Catalog & Delta Lake
* **Processamento:** PySpark & Spark SQL
* **Versionamento:** GitHub (Databricks Git folders)
