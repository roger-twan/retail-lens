# Retail Lens

A retail store analytics workbench. Starting from the FreshRetailNet-50K store-product-day sales data, it produces a queryable metric system and layers dashboards, conversational analysis, and report generation on top.

```text
FreshRetailNet-50K.parquet
        ↓
PySpark processing
        ↓
Delta Lake layered warehouse (ODS → DWD → DWS → ADS)
        ↓
ADS metrics loaded into PostgreSQL
        ↓
FastAPI / MCP tools
        ↓
LangGraph (business-rule RAG: pgvector)
        ↓
Next.js: dashboards, chat, task progress, report review
```

## Tech stack

| Module | Technology |
|---|---|
| Frontend | Next.js + React + TypeScript |
| Backend | Python + FastAPI |
| Agent | LangGraph + LangChain |
| Tool access | MCP + Tool Calling |
| Batch processing | PySpark |
| Warehouse storage | Delta Lake + Parquet |
| Application database | PostgreSQL |
| Vector search | pgvector |
| Cache | Redis (as needed) |
| Delivery | Git + CI/CD + Docker Compose |

Rationale and alternatives are in [docs/project-tech-stack.md](docs/project-tech-stack.md).

## Layout

```text
retail-lens/
├── src/retail_lens/
│   ├── config.py         # paths and connection settings, read from env vars
│   ├── spark.py          # SparkSession factory (Delta enabled)
│   ├── data/             # ODS → DWD → DWS → ADS
│   ├── storage/          # Delta Lake and PostgreSQL read/write wrappers
│   ├── api/              # FastAPI service
│   ├── agent/            # LangGraph state, graph, nodes, prompts
│   ├── tools/            # MCP tool server
│   └── rag/              # business-rule retrieval
├── scripts/              # one-off and exploratory scripts
├── web/                  # Next.js frontend
├── tests/                # tests
├── docs/                 # design documents and data dictionary
├── data/                 # raw data, read-only, not in Git
└── lakehouse/            # Delta table output, not in Git
```

## Environment

Python 3.13, JDK 21 (Spark runtime), and Node.js (frontend) are required.

```bash
uv sync
export JAVA_HOME=/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home
```

The `JAVA_HOME` line exists because a Homebrew openjdk is not registered with `/usr/libexec/java_home`, so Spark cannot find a runtime. Permanent fix:

```bash
sudo ln -sfn /opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk \
  /Library/Java/JavaVirtualMachines/openjdk-21.jdk
```

Environment variables are listed in `.env.example` and read by `src/retail_lens/config.py`.

## Commands

```bash
uv run python -m retail_lens.data.ods       # build the ODS table
uv run python -m retail_lens.data.dwd       # build the DWD table
uv run python scripts/explore_data.py      # data profiling
uv run pytest                              # tests
uv run python -m retail_lens.tools.server  # MCP tool server

# The API needs the web framework dependencies installed on demand
uv run --with "fastapi>=0.115" --with "uvicorn[standard]>=0.32" \
  uvicorn retail_lens.api.main:create_app --factory --reload
```

## Conventions

- `data/` holds external inputs only; never modify, do not commit.
- Processed output goes to `lakehouse/<layer>/<table>`, do not commit.
- Warehouse layers are fixed as ODS → DWD → DWS → ADS; field definitions live in [docs/data-dictionary.md](docs/data-dictionary.md).

Everything else — code style, Spark settings, verification requirements, documentation rules — is in [docs/AGENTS.md](docs/AGENTS.md).
