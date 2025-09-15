# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze — Streaming Ingest (Autoloader) + Multi-API Landers
# MAGIC
# MAGIC **Goal**: Ingest 1,000+ financial news sources per minute into ADLS Gen2, then stream them into Delta (Bronze) using Autoloader.  
# MAGIC **Outputs**:
# MAGIC - Delta table: `bronze.news_raw` partitioned by `ingest_date`, `ingest_hour`
# MAGIC - Schema & checkpoints stored in `_checkpoints` and `_schemas`
# MAGIC
# MAGIC **Sources (examples)**:
# MAGIC - Finnhub Market News API
# MAGIC - GDELT Doc API
# MAGIC - NewsAPI (headlines by category)
# MAGIC - Yahoo Finance RSS (fallback)
# MAGIC
# MAGIC Notes:
# MAGIC - Uses **Autoloader** (`cloudFiles`) for incremental file discovery.
# MAGIC - Batch "landers" write **NDJSON** files to `/raw/news/source=.../year=YYYY/month=MM/day=DD/`.
# MAGIC - Secrets/MSI preferred; SharedKey only for demo.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0) Config / Secrets / Storage

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from datetime import datetime, timezone
import time, json

# Widgets (allow overriding at job time)
dbutils.widgets.text("STORAGE_ACCOUNT", "macropulse")
dbutils.widgets.text("RAW_CONTAINER", "raw")
dbutils.widgets.text("DATASET", "news")

STORAGE_ACCOUNT = dbutils.widgets.get("STORAGE_ACCOUNT")
RAW_CONTAINER   = dbutils.widgets.get("RAW_CONTAINER")
DATASET         = dbutils.widgets.get("DATASET")

account_fqdn = f"{STORAGE_ACCOUNT}.dfs.core.windows.net"
RAW_BASE     = f"abfss://{RAW_CONTAINER}@{account_fqdn}/{DATASET}"
SCHEMA_HINTS = f"abfss://{RAW_CONTAINER}@{account_fqdn}/_schemas/{DATASET}/autoloader"
CHECKPOINT   = f"abfss://{RAW_CONTAINER}@{account_fqdn}/_checkpoints/{DATASET}/autoloader"
BRONZE_DB    = "bronze"
BRONZE_TABLE = f"{BRONZE_DB}.news_raw"

# Prefer MSI/SPN; fall back to SharedKey **only for demo**
# In prod, configure cluster to use Azure Managed Identity or a Service Principal.
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
spark.conf.set("spark.sql.shuffle.partitions", "auto")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1) Landers — Fetch → Write NDJSON → ADLS (raw)
# MAGIC
# MAGIC Each lander writes partitioned NDJSON files. Autoloader will pick them up.

# COMMAND ----------

import hashlib, requests
from urllib.parse import urlencode

def sha256(s: str) -> str:
    return hashlib.sha256(s.encode("utf-8")).hexdigest()

def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()

def write_ndjson_to_abfss(records: list[dict], source: str):
    """Write records as NDJSON into abfss://raw@acct/news/source=SOURCE/year=YYYY/month=MM/day=DD/file.ndjson"""
    if not records:
        return None
    ts = datetime.now(timezone.utc)
    path = f"{RAW_BASE}/source={source}/year={ts:%Y}/month={ts:%m}/day={ts:%d}/part-{int(time.time()*1000)}.ndjson"

    # Convert to NDJSON string (safer to write via dbutils.fs.put for demo)
    ndjson = "\n".join(json.dumps(r, ensure_ascii=False) for r in records)
    dbutils.fs.put(path, ndjson, overwrite=True)
    return path

# ---------- Finnhub ----------
def fetch_finnhub(categories=("general","forex","crypto","merger"), api_token=None, max_rps=4.0):
    base = "https://finnhub.io/api/v1/news"
    token = api_token or dbutils.secrets.get("finlake", "FINNHUB_TOKEN")
    headers = {"Accept": "application/json"}
    rs = []

    min_interval = 1.0/max_rps if max_rps>0 else 0
    last = 0.0
    for cat in categories:
        dt = time.time()-last
        if dt < min_interval: time.sleep(min_interval-dt)
        params = {"category": cat, "token": token}
        resp = requests.get(base, params=params, headers=headers, timeout=20)
        last = time.time()
        if resp.status_code!=200:
            continue
        arr = resp.json() or []
        seen = now_iso()
        for item in arr:
            ts = item.get("datetime")
            pub_iso = datetime.fromtimestamp(int(ts), tz=timezone.utc).isoformat() if ts else seen
            url = (item.get("url") or "").strip()
            headline = (item.get("headline") or "").strip()
            summ = (item.get("summary") or None)
            source = (item.get("source") or "").strip()
            related = (item.get("related") or "").strip()
            tickers = [t for t in related.split(",") if t] if related else []
            dedup = f"finnhub|{source}|{url}|{pub_iso}"
            rs.append({
                "provider":"finnhub","endpoint":"market_news","category":cat,"source":source,
                "headline":headline,"summary":summ,"url":url,"image":item.get("image"),
                "published_time":pub_iso,"seen_time":seen,"tickers":tickers,
                "content_hash": sha256(dedup)
            })
    return rs

# ---------- GDELT ----------
def fetch_gdelt(query="(finance OR stocks OR earnings OR guidance OR CPI OR PPI OR AI)"):
    base = "https://api.gdeltproject.org/api/v2/doc/doc"
    params = {"query": query, "mode": "ArtList", "format": "json", "maxrecords": 250}
    try:
        resp = requests.get(base, params=params, timeout=25)
        if resp.status_code!=200: return []
        data = resp.json() or {}
        arr = data.get("articles", [])
    except Exception:
        return []
    seen = now_iso()
    rs = []
    for a in arr:
        url = (a.get("url") or "").strip()
        title = (a.get("title") or "").strip()
        pub_iso = a.get("seendate") or seen
        source = (a.get("sourceCommonName") or a.get("domain") or "").strip()
        dedup = f"gdelt|{source}|{url}|{pub_iso}"
        rs.append({
            "provider":"gdelt","endpoint":"doc","category":"general","source":source,
            "headline":title,"summary":a.get("snippet"),
            "url":url,"image":None,"published_time":pub_iso,"seen_time":seen,
            "tickers":[], "content_hash": sha256(dedup)
        })
    return rs

# ---------- NewsAPI ----------
def fetch_newsapi(categories=("business","technology"), country="us", api_key=None):
    base = "https://newsapi.org/v2/top-headlines"
    key = api_key or dbutils.secrets.get("finlake","NEWSAPI_KEY")
    headers = {"X-Api-Key": key}
    rs = []
    for cat in categories:
        params = {"country": country, "category": cat, "pageSize": 100}
        try:
            resp = requests.get(base, params=params, headers=headers, timeout=25)
            if resp.status_code!=200: 
                continue
            data = resp.json() or {}
            arts = data.get("articles", [])
        except Exception:
            continue
        seen = now_iso()
        for a in arts:
            url = (a.get("url") or "").strip()
            title = (a.get("title") or "").strip()
            source = (a.get("source",{}) or {}).get("name","")
            pub_iso = (a.get("publishedAt") or seen).replace("Z","+00:00")
            dedup = f"newsapi|{source}|{url}|{pub_iso}"
            rs.append({
                "provider":"newsapi","endpoint":"top_headlines","category":cat,"source":source,
                "headline":title,"summary":a.get("description"),"url":url,"image":a.get("urlToImage"),
                "published_time":pub_iso,"seen_time":seen,"tickers":[], "content_hash": sha256(dedup)
            })
    return rs

# ---------- Yahoo Finance RSS (fallback) ----------
def fetch_yahoo_rss(feeds=("https://finance.yahoo.com/news/rssindex","https://finance.yahoo.com/tech/rssindex")):
    import feedparser
    rs = []
    seen = now_iso()
    for url in feeds:
        try:
            parsed = feedparser.parse(url)
        except Exception:
            continue
        for e in parsed.entries:
            link = (getattr(e, "link", "") or "").strip()
            title = (getattr(e, "title", "") or "").strip()
            pub_iso = (getattr(e, "published", "") or "") or seen
            dedup = f"yahoo_rss|{url}|{link}|{pub_iso}"
            rs.append({
                "provider":"yahoo","endpoint":"rss","category":"general","source":"yahoo",
                "headline":title,"summary":None,"url":link,"image":None,
                "published_time":pub_iso,"seen_time":seen,"tickers":[], "content_hash": sha256(dedup)
            })
    return rs

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2) Execute landers (optional per-run) — then Autoloader will read

# COMMAND ----------

finn_paths = []
try:
    finnhub_records = fetch_finnhub()
    p = write_ndjson_to_abfss(finnhub_records, "finnhub")
    if p: finn_paths.append(p)
except Exception as e:
    print("Finnhub lander error:", e)

gdelt_path = write_ndjson_to_abfss(fetch_gdelt(), "gdelt")
news_path  = write_ndjson_to_abfss(fetch_newsapi(), "newsapi")
yfh_path   = write_ndjson_to_abfss(fetch_yahoo_rss(), "yahoo")

print("Wrote lander files:", [p for p in [gdelt_path, news_path, yfh_path] if p] + finn_paths)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3) Define Autoloader stream → Delta (bronze.news_raw)

# COMMAND ----------

raw_schema = StructType([
    StructField("provider",       StringType(), True),
    StructField("endpoint",       StringType(), True),
    StructField("category",       StringType(), True),
    StructField("source",         StringType(), True),
    StructField("headline",       StringType(), True),
    StructField("summary",        StringType(), True),
    StructField("url",            StringType(), True),
    StructField("image",          StringType(), True),
    StructField("published_time", StringType(), True),
    StructField("seen_time",      StringType(), True),
    StructField("tickers",        ArrayType(StringType()), True),
    StructField("content_hash",   StringType(), True),
])

stream_df = (
    spark.readStream
         .format("cloudFiles")
         .option("cloudFiles.format", "json")
         .option("cloudFiles.schemaLocation", SCHEMA_HINTS)
         .option("rescuedDataColumn", "_rescued")
         .load(RAW_BASE + "/source=*/year=*/month=*/day=*/*", schema=raw_schema)
         .withColumn("published_ts", F.to_timestamp("published_time"))
         .withColumn("seen_ts",      F.to_timestamp("seen_time"))
         .drop("published_time","seen_time")
         .withColumn("ingest_ts", F.current_timestamp())
         .withColumn("ingest_date", F.to_date("ingest_ts"))
         .withColumn("ingest_hour", F.date_format("ingest_ts","HH"))
)

spark.sql(f"CREATE DATABASE IF NOT EXISTS {BRONZE_DB}")

(
  stream_df.writeStream
    .format("delta")
    .option("checkpointLocation", CHECKPOINT)
    .option("mergeSchema", "true")
    .partitionBy("ingest_date","ingest_hour")
    .outputMode("append")
    .toTable(BRONZE_TABLE)
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Sanity query (in a separate cell while stream runs)
# MAGIC ```sql
# MAGIC SELECT provider, category, COUNT(*) c
# MAGIC FROM bronze.news_raw
# MAGIC WHERE ingest_date >= current_date() - 1
# MAGIC GROUP BY provider, category
# MAGIC ORDER BY c DESC;
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4) Schema evolution, DLQ, and idempotency utilities

# COMMAND ----------

from typing import Optional

DLQ_BASE   = f"abfss://{RAW_CONTAINER}@{account_fqdn}/_dlq/{DATASET}"
AUDIT_BASE = f"abfss://{RAW_CONTAINER}@{account_fqdn}/_audit/{DATASET}"

spark.conf.set("spark.sql.streaming.schemaInference", "true")

def with_idempotency(df):
    return (
        df.withColumn("_load_id", F.lit(int(time.time()*1000)))
          .withColumn("_ingest_file", F.input_file_name())
          .withColumn("_record_hash", F.sha2(F.coalesce(F.col("content_hash"), F.md5(F.to_json(F.struct(*df.columns)))), 256))
    )

def write_to_dlq(err_df, reason: str):
    ts = datetime.now(timezone.utc)
    path = f"{DLQ_BASE}/reason={reason}/year={ts:%Y}/month={ts:%m}/day={ts:%d}/part-{int(time.time()*1000)}.json"
    (err_df
        .withColumn("dlq_reason", F.lit(reason))
        .withColumn("dlq_ts", F.current_timestamp())
        .write.mode("append").json(path))
    return path

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5) Stream with on-the-fly quality filters and DLQ branch

# COMMAND ----------

required_cols = ["provider","headline","url","published_ts"]

filtered = (
    stream_df.transform(with_idempotency)
             .withColumn("url", F.trim(F.col("url")))
             .withColumn("headline", F.trim(F.col("headline")))
             .withColumn("bad_row", 
                         F.when(F.col("provider").isNull() | F.col("headline").isNull() | F.col("url").isNull(), F.lit(True))
                          .otherwise(F.lit(False)))
)

good_rows = filtered.where(~F.col("bad_row"))
bad_rows  = filtered.where(F.col("bad_row"))

dlq_query = (
    bad_rows.writeStream
      .foreachBatch(lambda df, bid: write_to_dlq(df, reason="missing_required_fields"))
      .option("checkpointLocation", CHECKPOINT+"/dlq_missing")
      .start()
)

bronze_query = (
    good_rows.writeStream
      .format("delta")
      .option("checkpointLocation", CHECKPOINT+"/main")
      .option("mergeSchema", "true")
      .partitionBy("ingest_date","ingest_hour")
      .outputMode("append")
      .toTable(BRONZE_TABLE)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6) Streaming progress monitoring and autoscaling hints

# COMMAND ----------

import threading

def log_progress(q, name: str):
    try:
        while q.isActive:
            last = q.lastProgress
            if last:
                rows = last.get("numInputRows", 0)
                dur  = (last.get("durationMs") or {}).get("addBatch", 0)
                print(f"[{name}] rows={rows} addBatchMs={dur} watermark={last.get('eventTime',{}).get('watermark')} ")
            time.sleep(15)
    except Exception as e:
        print("progress logger error:", e)

threading.Thread(target=log_progress, args=(bronze_query, "bronze"), daemon=True).start()
threading.Thread(target=log_progress, args=(dlq_query, "dlq"), daemon=True).start()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7) Maintenance utilities: Z-ORDER, OPTIMIZE, VACUUM, compaction

# COMMAND ----------

from delta.tables import DeltaTable

def optimize_and_vacuum(table: str, zcols: Optional[list[str]] = None, retain_hours: int = 168):
    if zcols:
        spark.sql(f"OPTIMIZE {table} ZORDER BY ({', '.join(zcols)})")
    else:
        spark.sql(f"OPTIMIZE {table}")
    spark.sql(f"VACUUM {table} RETAIN {retain_hours} HOURS")

def compact_small_files(table: str, target_file_size_mb: int = 128):
    spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")
    spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
    spark.conf.set("spark.databricks.delta.targetFileSize", str(target_file_size_mb*1024*1024))
    spark.sql(f"OPTIMIZE {table}")

# Example on-demand call (run in a separate cell as needed):
# optimize_and_vacuum(BRONZE_TABLE, zcols=["ingest_date","provider"], retain_hours=72)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8) Auditing: write micro-batch metrics into audit table

# COMMAND ----------

spark.sql("CREATE DATABASE IF NOT EXISTS ops")
AUDIT_TABLE = "ops.bronze_audit"

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {AUDIT_TABLE} (
  ts TIMESTAMP,
  query_name STRING,
  input_rows LONG,
  batch_ms LONG,
  sources ARRAY<STRING>
) USING DELTA
PARTITIONED BY (date(ts))
""")

def write_audit(progress: dict, name: str):
    if not progress: return
    rows = progress.get("numInputRows", 0)
    dur  = (progress.get("durationMs") or {}).get("addBatch", 0)
    srcs = [s.get("description") for s in (progress.get("sources") or [])]
    df = spark.createDataFrame([(datetime.now(timezone.utc), name, rows, dur, srcs)],
                               schema="ts timestamp, query_name string, input_rows long, batch_ms long, sources array<string>")
    df.write.mode("append").format("delta").saveAsTable(AUDIT_TABLE)

def audit_listener(q, name: str):
    last_snapshot = None
    try:
        while q.isActive:
            prog = q.lastProgress
            if prog and prog != last_snapshot:
                write_audit(prog, name)
                last_snapshot = prog
            time.sleep(10)
    except Exception as e:
        print("audit listener error:", e)

threading.Thread(target=audit_listener, args=(bronze_query, "bronze"), daemon=True).start()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9) Graceful shutdown helper

# COMMAND ----------

def stop_all():
    for q in [bronze_query, dlq_query]:
        try:
            q.stop()
        except Exception as e:
            print("stop error:", e)

# Run `stop_all()` when you want to terminate streams from a notebook cell.
