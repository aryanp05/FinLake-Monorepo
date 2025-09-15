# Databricks notebook source
# MAGIC %md
# MAGIC # Silver — Clean, Normalize, Dedupe, and Enrich
# MAGIC
# MAGIC This notebook shapes the raw Bronze stream into analytic-grade Silver tables:
# MAGIC - `silver.news_clean`: normalized, deduplicated news with extracted domains and tickers
# MAGIC - `silver.headlines_scored_fast`: low-latency sentiment from fast model
# MAGIC - `silver.headlines_scored_refined`: higher-quality sentiment from accurate model
# MAGIC 
# MAGIC Key features:
# MAGIC - Streaming read from `bronze.news_raw` with watermarking
# MAGIC - Robust normalization of timestamps, URLs, sources, and arrays
# MAGIC - Rule-based and regex-based ticker extraction + reference join
# MAGIC - Idempotent deduplication on `content_hash`
# MAGIC - Built-in expectations/QA and DLQ for bad rows
# MAGIC - Hooks to call ML models (fast/refined) via UDFs or REST in `foreachBatch`
# MAGIC - Monitoring, maintenance, and audit helpers

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from datetime import datetime, timezone
import re, time, json, requests

SILVER_DB   = "silver"
BRONZE_DB   = "bronze"
RAW_TABLE   = f"{BRONZE_DB}.news_raw"
NEWS_CLEAN  = f"{SILVER_DB}.news_clean"
FAST_OUT    = f"{SILVER_DB}.headlines_scored_fast"
REF_OUT     = f"{SILVER_DB}.headlines_scored_refined"

spark.sql(f"CREATE DATABASE IF NOT EXISTS {SILVER_DB}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1) Utilities and reference data

# COMMAND ----------

def normalize_url(u: str) -> str:
    if not u:
        return None
    u = u.strip()
    u = re.sub(r"\s+", "", u)
    return u

def extract_domain(u: str) -> str:
    if not u:
        return None
    try:
        from urllib.parse import urlparse
        net = urlparse(u).netloc.lower()
        return net.replace("www.", "")
    except Exception:
        return None

def extract_tickers_from_text(text: str) -> list:
    if not text:
        return []
    caps = re.findall(r"\b[A-Z]{2,5}\b", text)
    return list({c for c in caps if c not in {"AND","THE","FOR","WITH","FROM","THIS","WILL"}})

@F.udf(ArrayType(StringType()))
def udf_extract_tickers(text: str):
    return extract_tickers_from_text(text)

@F.udf(StringType())
def udf_domain(url: str):
    return extract_domain(normalize_url(url))

# Simple reference table for valid tickers (can be replaced by full listing)
spark.sql("CREATE DATABASE IF NOT EXISTS ref")
spark.sql("""
CREATE TABLE IF NOT EXISTS ref.tickers (
  ticker STRING,
  company STRING
) USING DELTA
""")

if spark.table("ref.tickers").count() == 0:
    spark.createDataFrame([
      ("AAPL","Apple Inc."),
      ("MSFT","Microsoft Corp."),
      ("NVDA","NVIDIA Corp."),
      ("GOOGL","Alphabet Inc."),
      ("AMZN","Amazon.com Inc."),
      ("TSLA","Tesla Inc."),
    ], "ticker string, company string").write.mode("append").saveAsTable("ref.tickers")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2) Read Bronze as a stream and normalize

# COMMAND ----------

bronze = (
  spark.readStream.table(RAW_TABLE)
       .withWatermark("ingest_ts", "1 day")
)

normalized = (
  bronze
    .withColumn("headline", F.trim(F.col("headline")))
    .withColumn("summary",  F.trim(F.col("summary")))
    .withColumn("url",      F.trim(F.col("url")))
    .withColumn("domain",   udf_domain(F.col("url")))
    .withColumn("published_ts", F.coalesce("published_ts", "seen_ts"))
    .withColumn("published_date", F.to_date("published_ts"))
    .withColumn("tickers", F.when(F.size("tickers") > 0, F.col("tickers"))
                             .otherwise(udf_extract_tickers(F.col("headline"))))
    .withColumn("provider", F.coalesce("provider", F.lit("unknown")))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3) Expectations and DLQ for invalid rows

# COMMAND ----------

def expectation_flags(df):
    return (df
        .withColumn("exp_has_headline", F.col("headline").isNotNull())
        .withColumn("exp_has_url",      F.col("url").isNotNull())
        .withColumn("exp_has_domain",   F.col("domain").isNotNull())
        .withColumn("exp_has_pub_ts",   F.col("published_ts").isNotNull())
        .withColumn("all_expectations", F.col("exp_has_headline") & F.col("exp_has_url") & F.col("exp_has_domain") & F.col("exp_has_pub_ts"))
    )

flagged = expectation_flags(normalized)

good = flagged.where("all_expectations")
bad  = flagged.where("NOT all_expectations")

DLQ_TABLE = f"{SILVER_DB}.news_dlq"
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {DLQ_TABLE} (
  provider STRING,
  endpoint STRING,
  category STRING,
  source STRING,
  headline STRING,
  summary STRING,
  url STRING,
  image STRING,
  published_ts TIMESTAMP,
  seen_ts TIMESTAMP,
  tickers ARRAY<STRING>,
  content_hash STRING,
  ingest_ts TIMESTAMP,
  ingest_date DATE,
  ingest_hour STRING,
  domain STRING,
  published_date DATE,
  exp_has_headline BOOLEAN,
  exp_has_url BOOLEAN,
  exp_has_domain BOOLEAN,
  exp_has_pub_ts BOOLEAN,
  all_expectations BOOLEAN,
  dlq_ts TIMESTAMP
) USING DELTA
PARTITIONED BY (ingest_date)
""")

def write_bad(df, bid):
    (df.withColumn("dlq_ts", F.current_timestamp())
       .write.mode("append").saveAsTable(DLQ_TABLE))

dlq_q = (bad.writeStream.foreachBatch(write_bad)
                 .option("checkpointLocation", "/tmp/finlake/silver/dlq_ckpt")
                 .start())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4) Dedupe on content_hash and reference-join tickers

# COMMAND ----------

deduped = (
  good
    .withWatermark("published_ts", "2 days")
    .dropDuplicates(["content_hash"])  # idempotent
)

exploded = deduped.withColumn("ticker", F.explode_outer(F.col("tickers")))
joined = exploded.join(spark.table("ref.tickers"), on="ticker", how="left")

clean_projection = (
  joined.select(
    "published_ts","published_date","provider","domain","headline",
    F.array_distinct(F.col("tickers")).alias("tickers"),
    "content_hash","ingest_ts","ingest_date","ingest_hour",
    "ticker","company"
  )
)

clean_q = (clean_projection.writeStream
             .format("delta")
             .option("checkpointLocation", "/tmp/finlake/silver/clean_ckpt")
             .option("mergeSchema", "true")
             .outputMode("append")
             .toTable(NEWS_CLEAN))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5) Sentiment scoring: fast and refined

# COMMAND ----------

# Two strategies supported: (A) pandas UDF scoring for in-cluster models, (B) REST via foreachBatch.
# Below: REST approach using the model stubs in this repo (`models/inference/http_endpoints_stub.py`).

FAST_URL = "http://fastapi:8000/models/fast/predict"
REF_URL  = "http://fastapi:8000/models/accurate/predict"

def score_batch(df, endpoint: str, out_table: str, col_name: str):
    if df.isEmpty():
        return
    pdf = df.select("published_ts","headline").dropna().toPandas()
    if pdf.empty:
        return
    payload = {"inputs": pdf["headline"].tolist()}
    try:
        resp = requests.post(endpoint, json=payload, timeout=60)
        resp.raise_for_status()
        scores = resp.json().get("scores", [0.0]*len(pdf))
    except Exception:
        scores = [0.0]*len(pdf)
    pdf[col_name] = scores
    sdf = spark.createDataFrame(pdf)
    (sdf.write.mode("append").format("delta").saveAsTable(out_table))

def write_fast(df, bid):
    score_batch(df, FAST_URL, FAST_OUT, "sentiment_fast")

def write_refined(df, bid):
    score_batch(df, REF_URL, REF_OUT, "sentiment_refined")

# Derive distinct headlines to score to avoid duplicate calls per micro-batch
to_score = (
  deduped.select("published_ts","headline")
         .where("headline IS NOT NULL")
         .dropDuplicates(["published_ts","headline"])
)

fast_q = (to_score.writeStream.foreachBatch(write_fast)
                      .option("checkpointLocation", "/tmp/finlake/silver/fast_ckpt")
                      .start())

ref_q  = (to_score.writeStream.foreachBatch(write_refined)
                      .option("checkpointLocation", "/tmp/finlake/silver/ref_ckpt")
                      .start())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6) Monitoring and audit

# COMMAND ----------

spark.sql("CREATE DATABASE IF NOT EXISTS ops")
AUDIT = "ops.silver_audit"
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {AUDIT} (
  ts TIMESTAMP,
  name STRING,
  input_rows LONG,
  batch_ms LONG
) USING DELTA
PARTITIONED BY (date(ts))
""")

def log_progress(q, name: str):
    import threading
    def _loop():
        last = None
        while q.isActive:
            prog = q.lastProgress
            if prog and prog != last:
                rows = prog.get("numInputRows", 0)
                dur  = (prog.get("durationMs") or {}).get("addBatch", 0)
                spark.createDataFrame([(datetime.now(timezone.utc), name, rows, dur)],
                    "ts timestamp, name string, input_rows long, batch_ms long").write.mode("append").saveAsTable(AUDIT)
                last = prog
            time.sleep(10)
    threading.Thread(target=_loop, daemon=True).start()

for q, n in [(clean_q, "clean"), (fast_q, "fast"), (ref_q, "refined"), (dlq_q, "dlq")]:
    log_progress(q, n)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7) Maintenance helpers

# COMMAND ----------

def optimize_and_vacuum(table: str, retain_hours: int = 168):
    spark.sql(f"OPTIMIZE {table}")
    spark.sql(f"VACUUM {table} RETAIN {retain_hours} HOURS")

# Example manual runs:
# optimize_and_vacuum(NEWS_CLEAN, 72)
# optimize_and_vacuum(FAST_OUT, 72)
# optimize_and_vacuum(REF_OUT, 72)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8) Convenience: stop all streams

# COMMAND ----------

def stop_all():
    for q in [clean_q, fast_q, ref_q, dlq_q]:
        try:
            q.stop()
        except Exception as e:
            print("stop error:", e)


