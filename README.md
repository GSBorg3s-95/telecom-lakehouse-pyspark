# 📡 Telecom Lakehouse: pipeline medalhão com PySpark + Delta Lake

Pipeline de dados de ponta a ponta para uma operadora de telecom fictícia, na arquitetura
**Lakehouse (bronze → silver → gold)**, com **PySpark**, **Delta Lake**, **SCD Tipo 2**,
**Data Quality com quarentena**, orquestração em **Airflow** e deploy como Job no **Databricks**
(Declarative Automation Bundles).

> Os dados são **100% sintéticos**, gerados pelo próprio projeto. O cenário reproduz problemas
> reais de quem integra CRM, bilhetagem e recargas em telecom: duplicidade, número inválido,
> evento atrasado, mudança de plano no meio do mês.

## O problema de negócio

A área de Inteligência de Mercado precisa responder, todo mês:

- Qual o **ARPU** por segmento (pré, controle, pós), plano e UF?
- Quem está **consumindo perto da franquia** (oportunidade de upgrade)?
- Quais clientes têm **risco de churn** (queda de uso, poucas recargas, suspensão)?

E a resposta precisa considerar o **plano que o cliente tinha naquele mês**, não o plano de hoje.

## Arquitetura

<p align="center"><img src="docs/arquitetura.png" width="540" alt="Fluxo do projeto"></p>

```mermaid
flowchart LR
    subgraph Fontes
        A[CRM / SQL Server<br/>clientes.csv]
        B[Bilhetagem / Teradata<br/>uso.parquet]
        C[Recargas / SAS<br/>recargas.csv]
        D[Catálogo de planos<br/>planos.json]
    end
    subgraph Lakehouse [Delta Lake]
        BR[(Bronze<br/>bruto + linhagem)]
        SI[(Silver<br/>limpo, MERGE, SCD2)]
        GO[(Gold<br/>fatos e KPIs)]
        Q[(Quarentena)]
        DQ[(Resultados<br/>de Data Quality)]
    end
    A & B & C & D --> BR --> SI --> GO
    SI -. linhas inválidas .-> Q
    SI & GO -. checagens .-> DQ
    GO --> BI[Power BI /<br/>Databricks SQL]
    AF[Airflow / Databricks Jobs] -. orquestra .-> BR & SI & GO
```

| Camada | O que acontece | Técnicas |
|---|---|---|
| **Bronze** | Ingestão das 4 fontes como chegaram (CSV como texto), com `_batch_id`, `_source_file`, `_ingested_at` | Delta append particionado por lote, reprocessamento idempotente com `replaceWhere` |
| **Silver** | Tipagem, padronização (datas e valores no formato BR), validação, deduplicação, upsert | Quarentena com motivo do erro, `row_number` para dedup, `MERGE INTO` idempotente, **SCD Tipo 2** em clientes |
| **Gold** | `fct_customer_monthly`, `kpi_monthly_plan_uf`, `churn_risk` | **Join point-in-time** com a dimensão SCD2, window functions (`lag`), score de risco |

## Destaques técnicos

**1. SCD Tipo 2 com MERGE do Delta Lake.** Quando um cliente muda de plano ou status, a versão
atual é fechada (`valid_to`, `is_current = false`) e uma nova é inserida, tudo em um único
`MERGE` usando a técnica de *staged updates*. Um hash das colunas rastreadas evita versões falsas.

```
customer_id | plan_id  | status    | valid_from          | valid_to            | is_current
C0000019    | PRE-PLUS | ATIVO     | 2023-06-06 00:00:00 | 2026-11-30 23:00:00 | false
C0000019    | PRE-PLUS | CANCELADO | 2026-11-30 23:00:00 | NULL                | true
```

**2. Join point-in-time na Gold.** O consumo de outubro é cruzado com a versão do cliente válida
em 31/10. Quem migrou de plano em novembro aparece com o plano antigo em outubro e com o novo em
novembro, então ARPU e % de franquia ficam corretos historicamente.

**3. Idempotência e eventos atrasados.** Rodar o mesmo lote duas vezes não duplica nada (testado).
Um evento de outubro que chega no lote de novembro cai na partição de outubro via `MERGE`.

**4. Data Quality como código.** Um mini framework (`quality.py`) com checagens `not_null`,
`unique`, `accepted_values`, `in_range`, `relationship` e `min_rows`. O resultado de cada checagem
vai para uma tabela Delta de auditoria. Falha crítica interrompe o pipeline; falha leve só avisa.

**5. Pronto para produção.** DAG do Airflow com sensor, retries com backoff e uma task por camada.
Bundle do Databricks (`databricks.yml`) que empacota o projeto como wheel e cria o Job
bronze → silver → gold em compute serverless. CI no GitHub Actions com lint e testes.

## Resultado de uma execução (3.000 clientes, 2 lotes mensais)

| Etapa | Números |
|---|---|
| Bronze | 101.370 eventos de uso, 5.571 recargas, 3.453 registros de clientes |
| Silver | 503 eventos duplicados removidos, 4 linhas em quarentena, **295 novas versões SCD2** no lote 2 |
| Evento atrasado | 1 evento de outubro chegou em novembro e foi gravado em outubro |
| Gold | 5.437 linhas cliente/mês, 72 linhas de KPI, 2.743 clientes com score de churn |
| Tempo | cerca de 1m30 por lote em Spark local (notebook comum) |

## Como rodar

Pré-requisitos: Python 3.10+ e Java 17.

```bash
python -m venv .venv && source .venv/bin/activate
make install      # instala o projeto e as dependências de dev
make run          # gera os dados sintéticos e roda os lotes 1 e 2
make test         # 13 testes (pipeline completo em Spark local)
```

Rodar uma camada específica:

```bash
python -m telecom_lakehouse.pipeline --batch 2 --layers silver,gold
```

No Databricks:

```bash
databricks bundle deploy -t dev
databricks bundle run telecom_lakehouse_job -t dev
```

## Estrutura

```
├── src/telecom_lakehouse/
│   ├── generate_data.py   # dados sintéticos com problemas reais injetados
│   ├── bronze.py          # ingestão bruta + linhagem
│   ├── silver.py          # limpeza, quarentena, MERGE, SCD2
│   ├── gold.py            # fatos, KPIs e score de churn
│   ├── quality.py         # framework de Data Quality
│   ├── pipeline.py        # CLI que orquestra as camadas
│   └── spark.py           # SparkSession local ou Databricks
├── tests/                 # pytest: SCD2, dedup, idempotência, point-in-time, DQ
├── orchestration/airflow/dags/telecom_lakehouse_dag.py
├── databricks.yml + resources/   # Job do Databricks via bundle
└── .github/workflows/ci.yml
```

## Stack

`Python` · `PySpark 3.5` · `Delta Lake 3.2` · `Apache Airflow 3` · `Databricks (Bundles, Jobs, Unity Catalog Volumes)` · `pytest` · `GitHub Actions` · `ruff`

---

Feito por **Gabriel Borges**, Engenheiro de Dados ·
[LinkedIn](https://www.linkedin.com/in/gabrielsborges-dados)
