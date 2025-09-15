from databricks import sql
from ..config import settings

def query_gold_view(view: str, params: dict) -> list[dict]:
    allowed = set([v.strip() for v in settings.GOLD_ALLOWED_VIEWS.split(",")])
    if view not in allowed:
        raise ValueError(f"View {view} not allowed")

    with sql.connect(
        server_hostname=settings.DATABRICKS_SERVER_HOSTNAME,
        http_path=settings.DATABRICKS_HTTP_PATH,
        access_token=settings.DATABRICKS_PERSONAL_ACCESS_TOKEN
    ) as connection:
        with connection.cursor() as cursor:
            # simple param rendering (placeholder). Prefer parameterized queries in real code.
            where = " AND ".join([f"{k} = '{v}'" for k,v in params.items()]) if params else "1=1"
            q = f"SELECT * FROM {view} WHERE {where} LIMIT 5000;"
            cursor.execute(q)
            cols = [d[0] for d in cursor.description]
            return [dict(zip(cols, row)) for row in cursor.fetchall()]
