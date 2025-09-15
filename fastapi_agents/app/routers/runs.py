from fastapi import APIRouter, BackgroundTasks, HTTPException
from uuid import uuid4
from datetime import datetime
from ..db import get_conn
from ..worker import run_once

router = APIRouter(prefix="/runs", tags=["runs"])

def _load_agent(conn, agent_id: str):
    with conn.cursor() as cur:
        cur.execute("select id, spec from agents where id = %s and status='active'", (agent_id,))
        row = cur.fetchone()
        if not row:
            return None
        return {"id": str(row[0]), "spec": row[1]}

@router.post("/start/{agent_id}", response_model=dict)
def start_run(agent_id: str, bg: BackgroundTasks):
    with get_conn() as conn:
        agent = _load_agent(conn, agent_id)
        if not agent:
            raise HTTPException(404, "agent not found or inactive")

        run_id = str(uuid4())
        with conn.cursor() as cur:
            cur.execute(
                "insert into agent_runs (id, agent_id, trigger, status, started_at) values (%s,%s,%s,%s,%s)",
                (run_id, agent_id, "manual", "queued", datetime.utcnow())
            )
            conn.commit()

        def on_event(node, payload):
            with get_conn() as ic, ic.cursor() as c:
                c.execute("insert into events (agent_run_id, node, payload) values (%s,%s,%s)", (run_id, node, payload))
                ic.commit()

        def _job():
            try:
                with get_conn() as ic, ic.cursor() as c:
                    c.execute("update agent_runs set status='running' where id=%s", (run_id,))
                    ic.commit()
                state = run_once(agent, run_hooks={"on_event": on_event})
                with get_conn() as ic, ic.cursor() as c:
                    c.execute("update agent_runs set status='succeeded', finished_at=%s, state=%s where id=%s",
                              (datetime.utcnow(), state, run_id))
                    ic.commit()
            except Exception as e:
                with get_conn() as ic, ic.cursor() as c:
                    c.execute("update agent_runs set status='failed', error=%s, finished_at=%s where id=%s",
                              (str(e), datetime.utcnow(), run_id))
                    ic.commit()

        bg.add_task(_job)
        return {"run_id": run_id, "status": "queued"}

@router.get("/{run_id}", response_model=dict)
def get_run(run_id: str):
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("select id, agent_id, status, error, started_at, finished_at from agent_runs where id=%s", (run_id,))
        row = cur.fetchone()
        if not row:
            raise HTTPException(404, "run not found")
        return {
            "run_id": str(row[0]),
            "agent_id": str(row[1]),
            "status": row[2],
            "error": row[3],
            "started_at": row[4],
            "finished_at": row[5],
        }
