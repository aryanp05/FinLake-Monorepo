# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — Curated, Queryable Views (Agents + BI)
# MAGIC
# MAGIC **Inputs**:
# MAGIC - `silver.news_clean`
# MAGIC - `silver.headlines_scored_fast`
# MAGIC - `silver.headlines_scored_refined`
# MAGIC
# MAGIC **Outputs** (`gold.*`):
# MAGIC - `gold.news_exploded` (one row per ticker)
# MAGIC - `gold.sentiment_5m` (tumbling 5-minute windows per ticker)
# MAGIC - `gold.sentiment_recent` (15-minute recent averages for agent context)
# MAGIC - `gold.sentiment_daily` (daily aggregates for BI/backtests)
# MAGIC
# MAGIC Designed for **Databricks SQL Warehouse (read-only)** access.

# COMMAND ----------

GOLD_DB = "gold"
spark.sql(f"CREATE DATABASE IF NOT EXISTS {GOLD_DB}")

# Prefer refined sentiment when available, else fallback to fast.
# We'll join by (published_ts, headline) which is stable post-Silver dedupe.

spark.sql("""
CREATE OR REPLACE TEMP VIEW _fast AS
SELECT published_ts, headline, sentiment_fast
FROM silver.headlines_scored_fast
""")

spark.sql("""
CREATE OR REPLACE TEMP VIEW _ref AS
SELECT published_ts, headline, sentiment_refined
FROM silver.headlines_scored_refined
""")

spark.sql("""
CREATE OR REPLACE TEMP VIEW _clean AS
SELECT published_ts, published_date, provider, domain, headline, tickers
FROM silver.news_clean
""")

# Explode tickers, calculate chosen sentiment column (refined > fast)
spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD_DB}.news_exploded AS
WITH preferred AS (
  SELECT
    c.published_ts,
    c.published_date,
    c.provider,
    c.domain,
    c.headline,
    explode_outer(c.tickers) AS ticker,
    COALESCE(r.sentiment_refined, f.sentiment_fast, 0.0) AS sentiment
  FROM _clean c
  LEFT JOIN _fast f
    ON c.published_ts = f.published_ts AND c.headline = f.headline
  LEFT JOIN _ref r
    ON c.published_ts = r.published_ts AND c.headline = r.headline
)
SELECT * FROM preferred
""")

# COMMAND ----------

# 5-minute tumbling window aggregates per ticker
spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD_DB}.sentiment_5m AS
SELECT
  ticker,
  window.start AS window_start,
  window.end   AS window_end,
  COUNT(*)     AS headlines,
  AVG(sentiment)           AS avg_sentiment,
  STDDEV_POP(sentiment)    AS std_sentiment
FROM TABLE(
  TUMBLE(TABLE {GOLD_DB}.news_exploded, DESCRIPTOR(published_ts), INTERVAL '5' MINUTES)
)
GROUP BY ticker, window
""")

# COMMAND ----------

# 15-minute recent context (agent-friendly, low-latency query)
spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD_DB}.sentiment_recent AS
SELECT
  e.ticker,
  MAX(e.published_ts)                        AS last_seen,
  AVG(e.sentiment)                           AS avg_sentiment_15m,
  COUNT(*)                                   AS headlines_15m
FROM {GOLD_DB}.news_exploded e
WHERE e.published_ts >= current_timestamp() - INTERVAL '15' MINUTES
GROUP BY e.ticker
""")

# COMMAND ----------

# Daily aggregates for dashboards/backtesting
spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD_DB}.sentiment_daily AS
SELECT
  date_trunc('day', published_ts) AS day,
  ticker,
  COUNT(*)                        AS headlines,
  AVG(sentiment)                  AS avg_sentiment,
  STDDEV_POP(sentiment)           AS std_sentiment
FROM {GOLD_DB}.news_exploded
GROUP BY day, ticker
""")

# COMMAND ----------

# Sanity queries (run as needed)
# SELECT * FROM gold.sentiment_recent ORDER BY headlines_15m DESC LIMIT 50;
# SELECT * FROM gold.sentiment_5m    WHERE ticker = 'AAPL' ORDER BY window_end DESC LIMIT 20;
# SELECT * FROM gold.sentiment_daily WHERE ticker = 'NVDA' ORDER BY day DESC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Performance, helper views, and QA

# COMMAND ----------

# Attempt to optimize curated tables if Delta OPTIMIZE is available
for v in ["gold.news_exploded", "gold.sentiment_5m", "gold.sentiment_daily"]:
    try:
        spark.sql(f"OPTIMIZE {v} ZORDER BY (ticker)")
    except Exception:
        pass

# Helper views for agents/BI
spark.sql("""
CREATE OR REPLACE VIEW gold.ticker_headlines_recent AS
SELECT ticker, headline, published_ts, sentiment
FROM gold.news_exploded
WHERE published_ts >= current_timestamp() - INTERVAL '2' HOURS
ORDER BY published_ts DESC
""")

spark.sql("""
CREATE OR REPLACE VIEW gold.ticker_sentiment_latest AS
SELECT e.ticker,
       MAX_BY(struct(e.published_ts, e.sentiment, e.headline), e.published_ts).published_ts AS last_ts,
       MAX_BY(struct(e.published_ts, e.sentiment, e.headline), e.published_ts).sentiment  AS last_sentiment,
       MAX_BY(struct(e.published_ts, e.sentiment, e.headline), e.published_ts).headline   AS last_headline
FROM gold.news_exploded e
GROUP BY e.ticker
""")

# QA examples (run on demand):
# SELECT ticker, COUNT(*) c FROM gold.news_exploded GROUP BY ticker ORDER BY c DESC LIMIT 50;
# SELECT * FROM gold.ticker_headlines_recent WHERE ticker IN ('AAPL','NVDA') LIMIT 100;
# SELECT * FROM gold.ticker_sentiment_latest WHERE ticker = 'MSFT';
