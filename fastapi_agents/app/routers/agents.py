from fastapi import APIRouter, HTTPException
from ..schemas import AgentCreate, Agent
from ..db import get_conn

router = APIRouter(prefix="/agents", tags=["agents"])

@router.post("", response_model=dict)
def create_agent(payload: AgentCreate):
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "insert into agents (owner_user_id, name, spec) values (%s,%s,%s) returning id",
            (payload.owner_user_id, payload.name, payload.spec.model_dump_json())
        )
        new_id = cur.fetchone()[0]
        conn.commit()
    return {"id": str(new_id), "status": "created"}

@router.get("/{agent_id}", response_model=dict)
def get_agent(agent_id: str):
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("select id, owner_user_id, name, spec, status, version from agents where id = %s", (agent_id,))
        row = cur.fetchone()
        if not row:
            raise HTTPException(404, "agent not found")
        return {
            "id": str(row[0]),
            "owner_user_id": row[1],
            "name": row[2],
            "spec": row[3],
            "status": row[4],
            "version": row[5],
        }
