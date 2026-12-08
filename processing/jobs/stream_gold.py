"""Kafka -> windowed Gold aggregates -> ClickHouse (near-real-time serving).

One streaming query per (aggregate, window). Aggregates:
  events  : events by window x action country x CAMEO root code x QuadClass
  terms   : GKG documents by window x term (theme / person / organization)
  sources : mentions (media attention) by window x news source

Windows (event time = GDELT 15-min publication stamp):
  15m          tumbling 15 minutes
  1h           1 hour sliding every 15 minutes
  24h          24 hours sliding every 1 hour
  custom       "<size>/<slide>" e.g. 30m/5m

Output mode "update": every micro-batch emits the current value of each
window that changed, so dashboards see partial windows within one trigger
interval (low latency). ClickHouse gold_* tables are ReplacingMergeTree with
version=updated_at, so the latest emitted value wins. State older than the
watermark (event_time - --watermark) is dropped; later records are counted in
rows_dropped_by_watermark.

terms_24h keeps only themes (--terms-24h-types): persons/organizations are very
high-cardinality and each document lands in 24 overlapping windows, which made
that one query ~2/3 of ClickHouse and of the Gold state. The view
v_emerging_terms rebuilds 24h person/org counts from the 15m windows instead.

Usage: spark-submit stream_gold.py [--aggs events,terms,sources] [--windows 15m,1h,24h]
                                  [--watermark "2 hours"] [--trigger 10]
                                  [--terms-24h-types theme]
"""
import argparse
import logging

from pyspark.sql import functions as F

import gdelt_common as C

UNITS = {"m": "minutes", "h": "hours", "d": "days"}
DEFAULT_SLIDE = {"15m": "15m", "1h": "15m", "24h": "1h"}


def _dur(s):
    return "{} {}".format(int(s[:-1]), UNITS[s[-1]])


def parse_window(spec):
    """'1h' -> ('1h', '1 hours', '15 minutes');  '30m/5m' -> ('30m/5m', ...)"""
    size, _, slide = spec.partition("/")
    slide = slide or DEFAULT_SLIDE.get(size, size)
    return spec, _dur(size), _dur(slide)


def _terms(gkg):
    def tag(col, kind):
        return F.transform(F.col(col), lambda t: F.struct(F.lit(kind).alias("term_type"),
                                                         t.alias("term")))
    return (gkg.select("event_time", "ingest_ts", "tone",
                       F.explode(F.concat(tag("themes", "theme"), tag("persons", "person"),
                                          tag("organizations", "org"))).alias("t"))
               .select("event_time", "ingest_ts", "tone", "t.term_type", "t.term"))


AGGS = {
    "events": dict(
        kind="events", table="gold_event_counts",
        prep=lambda df: df.withColumn("country", F.coalesce("action_country", F.lit(""))),
        keys=["country", "event_root_code", "quad_class"],
        metrics=lambda: [F.count(F.lit(1)).alias("events"),
                         F.sum("num_mentions").alias("mentions"),
                         F.sum("num_articles").alias("articles"),
                         F.avg("goldstein").alias("avg_goldstein"),
                         F.avg("avg_tone").alias("avg_tone"),
                         F.max("ingest_ts").alias("max_ingest_ts")]),
    "terms": dict(
        kind="gkg", table="gold_term_counts", prep=_terms,
        keys=["term_type", "term"],
        metrics=lambda: [F.count(F.lit(1)).alias("docs"),
                         F.avg("tone").alias("avg_tone"),
                         F.max("ingest_ts").alias("max_ingest_ts")]),
    "sources": dict(
        kind="mentions", table="gold_source_counts",
        prep=lambda df: df,
        keys=["source"],
        metrics=lambda: [F.count(F.lit(1)).alias("mentions"),
                         F.approx_count_distinct("event_id").alias("events"),
                         F.avg("doc_tone").alias("avg_doc_tone"),
                         F.max("ingest_ts").alias("max_ingest_ts")]),
}


def term_types_for(agg_name, label, terms_24h_types):
    """Term types to keep for this query, or None for all."""
    if agg_name == "terms" and label == "24h" and terms_24h_types:
        return [t for t in terms_24h_types.split(",") if t]
    return None


def build(spark, agg_name, window_spec, watermark, trigger, terms_24h_types=""):
    a = AGGS[agg_name]
    label, size, slide = parse_window(window_spec)
    kind = a["kind"]
    src = (C.SILVER[kind](C.kafka_stream(spark, kind))
           .withWatermark("event_time", watermark)
           .dropDuplicatesWithinWatermark(C.DEDUP_KEYS[kind]))
    rows = a["prep"](src)
    keep = term_types_for(agg_name, label, terms_24h_types)
    if keep:
        # Filter before the aggregation, so dropped types take no state either.
        rows = rows.filter(F.col("term_type").isin(keep))
    agg = (rows
           .groupBy(F.window("event_time", size, slide).alias("w"), *a["keys"])
           .agg(*a["metrics"]()))
    out = agg.select(F.lit(label).alias("window_size"),
                     F.col("w.start").alias("window_start"),
                     F.col("w.end").alias("window_end"),
                     *[c for c in agg.columns if c != "w"])
    table = a["table"]

    def to_clickhouse(batch_df, _batch_id):
        C.ch_insert_df(batch_df, table)

    safe = label.replace("/", "_")
    return (out.writeStream.outputMode("update")
            .queryName("{}_{}".format(agg_name, safe))
            .trigger(processingTime="{} seconds".format(trigger))
            .option("checkpointLocation",
                    "{}/gold/{}/{}".format(C.CHECKPOINT_ROOT, agg_name, safe))
            .foreachBatch(to_clickhouse).start())


def main():
    logging.basicConfig(level=logging.INFO)
    ap = argparse.ArgumentParser()
    ap.add_argument("--aggs", default="events,terms,sources")
    ap.add_argument("--windows", default="15m,1h,24h")
    ap.add_argument("--watermark", default="2 hours",
                    help="GDELT sometimes publishes events/mentions ~1 h late")
    ap.add_argument("--trigger", type=int, default=10)
    ap.add_argument("--app-name", default="gold")
    ap.add_argument("--terms-24h-types", default="theme",
                    help="comma list of term types kept in the 24h terms window; empty = all")
    a = ap.parse_args()

    spark = C.spark_session("gdelt-stream-" + a.app_name)
    queries = [build(spark, g, w, a.watermark, a.trigger, a.terms_24h_types)
               for g in a.aggs.split(",") for w in a.windows.split(",")]
    C.monitor(spark, a.app_name, queries)


if __name__ == "__main__":
    main()
