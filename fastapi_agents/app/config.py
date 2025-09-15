from pydantic import BaseSettings

class Settings(BaseSettings):
    # Databricks
    DATABRICKS_SERVER_HOSTNAME: str = "adb-xxx.azuredatabricks.net"
    DATABRICKS_HTTP_PATH: str = "/sql/1.0/warehouses/xxxx"
    DATABRICKS_PERSONAL_ACCESS_TOKEN: str = "dapi_xxx"

    # Supabase / Postgres
    PG_DSN: str = "postgresql://user:pass@host:5432/finlake"

    # Misc
    GOLD_ALLOWED_VIEWS: str = "gold.sentiment_5m,gold.ticker_universe"

    class Config:
        env_file = ".env"

settings = Settings()
