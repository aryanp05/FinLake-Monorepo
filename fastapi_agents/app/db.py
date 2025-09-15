import psycopg
from .config import settings

def get_conn():
    return psycopg.connect(settings.PG_DSN)

def init_schema():
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("""
        create table if not exists agents(
          id uuid primary key default gen_random_uuid(),
          owner_user_id text not null,
          name text not null,
          spec jsonb not null,
          status text not null default 'active',
          version int not null default 1,
          created_at timestamptz default now(),
          updated_at timestamptz default now()
        );
        create table if not exists agent_runs(
          id uuid primary key default gen_random_uuid(),
          agent_id uuid references agents(id),
          trigger text,
          state jsonb,
          status text not null default 'queued',
          error text,
          started_at timestamptz,
          finished_at timestamptz
        );
        create table if not exists events(
          id bigserial primary key,
          agent_run_id uuid references agent_runs(id),
          ts timestamptz default now(),
          node text,
          payload jsonb
        );
        """)
        conn.commit()
