# Project tech stack

| Module | Technology | JD requirement it maps to |
|---|---|---|
| Frontend | **Next.js + React + TypeScript** | full-stack development, complex interaction, dashboards |
| Backend | **Python + FastAPI** | Python, RESTful APIs, service design |
| Agent | **LangGraph + LangChain** | workflows, context, multi-turn state, failure recovery |
| Tool access | **MCP + Tool Calling** | controlled queries, data-quality checks, reporting tools |
| Batch processing | **PySpark** | Spark, ETL/ELT |
| Warehouse storage | **Delta Lake + Parquet** | layered warehouse, Delta Lake |
| Application database | **PostgreSQL** | metric queries, tasks, review and report storage |
| Vector search | **pgvector** | RAG, vector databases |
| Cache | **Redis, added as needed** | caching, rate limiting |
| Delivery | **Git + CI/CD + Docker Compose** | testing, containers, deployment |

FastAPI, pgvector, and Docker Compose are implementation choices; they are **not products the JD mandates**.

## End-to-end flow

```text
Dingdong Parquet data
        ↓
PySpark processing
        ↓
Delta Lake layered warehouse
ODS → DWD → DWS → ADS
        ↓
ADS metrics written to PostgreSQL
        ↓
FastAPI / MCP tools
        ↓
LangGraph ← business-rule RAG (pgvector)
        ↓
Next.js: dashboards, chat, task progress, report review
```

**Two orchestration responsibilities stay separate:**
- Data processing runs as an independent batch job; a scheduler is added later as needed.
- LangGraph orchestrates user queries, analysis, review, and report generation. It does not schedule the warehouse.

## Should Hadoop and Flink be added too?

**Start with Spark and do not force three frameworks into the first version.** A JD asking for familiarity with the big-data ecosystem does not mean every project must use Hadoop, Spark, and Flink simultaneously.

- **Hadoop/HDFS/YARN**: learn storage and cluster resource management later; a local Spark run is not Hadoop cluster experience.
- **Flink**: a second phase can process simulated inventory events as a stream. The source data is static files, so it must be described as historical replay or a simulated stream, never as real-time business traffic.
- **Databricks**: a possible cloud runtime later; local Delta Lake is not hands-on Databricks experience.

**Next step: read the raw Parquet with PySpark, check fields, primary keys, date range, and missing values, then create the first Delta table. Get the data pipeline solid before wiring up the agent.**
