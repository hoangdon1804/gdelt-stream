"""Batch layer over Iceberg Silver: historical Gold tables + baselines.

1. Gold (Iceberg, 15-minute grain, exact): lake.gold.event_counts_15m,
   lake.gold.term_counts_15m, lake.gold.source_counts_15m for [--start, --end).
   Records are deduplicated exactly (not only within a watermark) and the
   affected day partitions are overwritten => re-runnable / idempotent.
2. Baselines for burst / emerging-topic detection over the trailing
   --baseline-days before --as-of, for each window size:
       buckets  = tumbling windows of that size in the baseline period
       mean     = sum(count) / n_buckets          (empty buckets count as 0)
       std      = sqrt(sum(count^2) / n_buckets - mean^2)
   Written to Iceberg (lake.gold.term_baseline, lake.gold.country_baseline)
   and pushed to ClickHouse (term_baseline, country_baseline).

Usage:
  spark-submit batch_gold.py --start 2026-09-01 --end 2026-11-24 \
      [--as-of 2026-11-24T00:00:00] [--baseline-days 28] [--windows 15m,1h,24h]
"""
import argparse
import logging
from datetime import datetime, timedelta

from pyspark.sql import functions as F

import gdelt_common as C
from stream_gold import _terms

log = logging.getLogger("batch_gold")
G = C.CATALOG + ".gold"
MINUTES = {"15m": 15, "1h": 60, "24h": 1440}


def ensure_tables(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS " + G)
    ddl = {
        "event_counts_15m": "window_start TIMESTAMP, country STRING, event_root_code STRING, "
                            "quad_class INT, events BIGINT, mentions BIGINT, articles BIGINT, "
                            "avg_goldstein DOUBLE, avg_tone DOUBLE",
        "term_counts_15m": "window_start TIMESTAMP, term_type STRING, term STRING, docs BIGINT, "
                           "avg_tone DOUBLE",
        "source_counts_15m": "window_start TIMESTAMP, source STRING, mentions BIGINT, "
                             "events BIGINT, avg_doc_tone DOUBLE",
    }
    for t, cols in ddl.items():
        spark.sql("CREATE TABLE IF NOT EXISTS {}.{} ({}) USING iceberg "
                  "PARTITIONED BY (days(window_start)) {}".format(G, t, cols, C.TABLE_PROPS))


def silver(spark, kind, start, end):
    df = spark.table("{}.silver.{}".format(C.CATALOG, kind)).where(
        (F.col("event_time") >= F.lit(start)) & (F.col("event_time") < F.lit(end)))
    return df.dropDuplicates(C.DEDUP_KEYS[kind])


def bucket15(c="event_time"):
    return F.window(c, "15 minutes").start.alias("window_start")


def build_gold(spark, start, end):
    ev = (silver(spark, "events", start, end)
          .withColumn("country", F.coalesce("action_country", F.lit("")))
          .groupBy(bucket15(), "country", "event_root_code", "quad_class")
          .agg(F.count(F.lit(1)).alias("events"), F.sum("num_mentions").alias("mentions"),
               F.sum("num_articles").alias("articles"), F.avg("goldstein").alias("avg_goldstein"),
               F.avg("avg_tone").alias("avg_tone")))
    ev.writeTo(G + ".event_counts_15m").overwritePartitions()

    tm = (_terms(silver(spark, "gkg", start, end))
          .groupBy(bucket15(), "term_type", "term")
          .agg(F.count(F.lit(1)).alias("docs"), F.avg("tone").alias("avg_tone")))
    tm.writeTo(G + ".term_counts_15m").overwritePartitions()

    sc = (silver(spark, "mentions", start, end)
          .groupBy(bucket15(), "source")
          .agg(F.count(F.lit(1)).alias("mentions"),
               F.countDistinct("event_id").alias("events"),
               F.avg("doc_tone").alias("avg_doc_tone")))
    sc.writeTo(G + ".source_counts_15m").overwritePartitions()


def baseline(df, keys, count_col, window, b_start, b_end, min_total):
    """Per-key mean/std of counts per `window` bucket, zeros included."""
    minutes = MINUTES[window]
    n_buckets = int((b_end - b_start).total_seconds() // (minutes * 60))
    per_bucket = (df.where((F.col("window_start") >= F.lit(b_start))
                           & (F.col("window_start") < F.lit(b_end)))
                  .groupBy(F.window("window_start", "{} minutes".format(minutes)).alias("b"), *keys)
                  .agg(F.sum(count_col).alias("c")))
    stats = (per_bucket.groupBy(*keys)
             .agg(F.sum("c").alias("s"), F.sum(F.col("c") * F.col("c")).alias("s2"))
             .where(F.col("s") >= min_total)
             .select(F.lit(window).alias("window_size"), *keys,
                     F.lit(n_buckets).alias("n_buckets"),
                     (F.col("s") / n_buckets).alias("mean"),
                     F.sqrt(F.greatest(F.lit(0.0), F.col("s2") / n_buckets
                                       - (F.col("s") / n_buckets) ** 2)).alias("std"),
                     F.lit(b_start).cast("timestamp").alias("baseline_start"),
                     F.lit(b_end).cast("timestamp").alias("baseline_end")))
    return stats


def build_baselines(spark, as_of, days, windows, min_total):
    b_start = as_of - timedelta(days=days)
    terms = spark.table(G + ".term_counts_15m")
    events = (spark.table(G + ".event_counts_15m").where(F.col("country") != ""))
    tb = cb = None
    for w in windows:
        t = baseline(terms, ["term_type", "term"], "docs", w, b_start, as_of, min_total)
        c = baseline(events, ["country"], "events", w, b_start, as_of, 1)
        tb = t if tb is None else tb.unionByName(t)
        cb = c if cb is None else cb.unionByName(c)
    tb = tb.cache()
    cb = cb.cache()
    tb.writeTo(G + ".term_baseline").using("iceberg").createOrReplace()
    cb.writeTo(G + ".country_baseline").using("iceberg").createOrReplace()

    conf = C.ch_conf()
    for name, df in (("term_baseline", tb), ("country_baseline", cb)):
        C.ch_post(conf, "TRUNCATE TABLE " + name)
        C.ch_insert_df(df, name)
        log.info("%s: %d rows", name, df.count())


def main():
    logging.basicConfig(level=logging.INFO)
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True, help="exclusive")
    ap.add_argument("--as-of", help="baseline end (default: --end)")
    ap.add_argument("--baseline-days", type=float, default=28)
    ap.add_argument("--windows", default="15m,1h,24h")
    ap.add_argument("--min-total", type=int, default=5,
                    help="ignore terms with fewer docs over the baseline period")
    ap.add_argument("--skip-gold", action="store_true")
    a = ap.parse_args()

    spark = C.spark_session("gdelt-batch-gold")
    ensure_tables(spark)
    start = datetime.fromisoformat(a.start)
    end = datetime.fromisoformat(a.end)
    if not a.skip_gold:
        build_gold(spark, start, end)
    as_of = datetime.fromisoformat(a.as_of) if a.as_of else end
    build_baselines(spark, as_of, a.baseline_days, a.windows.split(","), a.min_total)


if __name__ == "__main__":
    main()
