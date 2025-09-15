# FinLake | Large-Scale Data Processing & Agent-Based Trading

**Bullets (resume-ready):**
- Built a streaming ELT pipeline on Databricks using Autoloader and the Medallion Data Architecture, ingesting thousands of financial news feeds per minute and refining them with Apache Spark into Bronze, Silver, and Gold Delta tables.
- Stored curated datasets in Azure Data Lake Storage (ADLS) with Delta Lake and Unity Catalog for governance, exposing low-latency queryable Gold views through Databricks SQL Warehouse.
- Developed a full-stack platform where users create LangGraph-driven trading agents from natural-language prompts; agents persist in Supabase Postgres, leverage Gold table data as context via FastAPI services, and apply sentiment models with risk guardrails while logging all trades for auditability.

## Monorepo Overview

- `databricks_pipeline/` — Medallion (Bronze/Silver/Gold) pipeline (placeholders; slot your notebooks here).
- `fastapi_agents/` — FastAPI + LangGraph-style agent runner, Supabase persistence, tools (SQL Warehouse, sentiment, risk, broker).
- `models/` — Sentiment model stubs (fast vs accurate) + inference endpoints.
- `infra/` — Dockerfile and infra placeholders.
- `docs/` — Architecture and API docs.

## Quickstart (dev)

```bash
# Python env for agents API
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cd fastapi_agents && pip install -r requirements.txt

# env (copy .env.example -> .env and set values)
# Then run API:
uvicorn fastapi_agents.app.main:app --reload --port 8080
