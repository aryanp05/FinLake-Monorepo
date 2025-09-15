# FastAPI Agents (LangGraph-style)

- REST API to create/update agents, trigger runs, and fetch statuses.
- Reads **Gold** views via Databricks SQL Warehouse (read-only).
- Persists agents & runs to Supabase Postgres (RLS recommended).
- Orchestrates agent steps (fetch → fast sentiment → refine → plan → risk → act → log).

> This is a believable MVP skeleton to match portfolio bullets.
