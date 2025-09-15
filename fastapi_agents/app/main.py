from fastapi import FastAPI
from .routers import agents, runs
from .db import init_schema

app = FastAPI(title="FinLake Agents API", version="0.1.0")
app.include_router(agents.router)
app.include_router(runs.router)

@app.on_event("startup")
def _startup():
    init_schema()

@app.get("/")
def root():
    return {"ok": True, "service": "finlake-agents"}
