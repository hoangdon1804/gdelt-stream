"""Kafka (Bronze stream) -> Silver.

For each kind (events, mentions, gkg) two streaming queries run:
  * <kind>_iceberg : typed + validated + deduplicated records appended to the
                     Iceberg table lake.silver.<kind> (historical store).
                     Iceberg's streaming sink commits once per epoch and the
                     Kafka offsets live in the checkpoint => exactly-once.
  * <kind>_ch      : same records to ClickHouse silver_<kind> (serving) via
                     foreachBatch. At-least-once; ReplacingMergeTree on the
                     natural key makes the result idempotent.

Usage: spark-submit stream_silver.py [--kinds events,mentions,gkg] [--trigger 10]
"""
import argparse
import logging

import gdelt_common as C

CH_COLUMNS = {
    # ClickHouse silver tables keep a subset (the serving layer only needs these).
    "events": None,  # all columns
    "mentions": None,
    "gkg": ["record_id", "event_time", "source", "url", "themes", "persons", "organizations",
            "countries", "tone", "polarity", "word_count", "ingest_ts"],
}


def build(spark, kind, trigger, dedup_watermark):
    raw = C.kafka_stream(spark, kind)
    silver = (C.SILVER[kind](raw)
              .withWatermark("event_time", dedup_watermark)
              .dropDuplicatesWithinWatermark(C.DEDUP_KEYS[kind]))
    ck = "{}/silver/{}".format(C.CHECKPOINT_ROOT, kind)

    q_ice = (silver.writeStream.format("iceberg").outputMode("append")
             .queryName(kind + "_iceberg")
             .trigger(processingTime="{} seconds".format(trigger))
             .option("checkpointLocation", ck + "/iceberg")
             .option("fanout-enabled", "true")
             .toTable("{}.silver.{}".format(C.CATALOG, kind)))

    cols = CH_COLUMNS[kind]
    ch_df = silver if cols is None else silver.select(*cols)

    def to_clickhouse(batch_df, _batch_id):
        C.ch_insert_df(batch_df, "silver_" + kind)

    q_ch = (ch_df.writeStream.outputMode("append").queryName(kind + "_ch")
            .trigger(processingTime="{} seconds".format(trigger))
            .option("checkpointLocation", ck + "/clickhouse")
            .foreachBatch(to_clickhouse).start())
    return [q_ice, q_ch]


def main():
    logging.basicConfig(level=logging.INFO)
    ap = argparse.ArgumentParser()
    ap.add_argument("--kinds", default="events,mentions,gkg")
    ap.add_argument("--trigger", type=int, default=10, help="micro-batch interval (s)")
    ap.add_argument("--dedup-watermark", default="6 hours",
                    help="dedupe horizon; rows older than this are dropped as late")
    a = ap.parse_args()

    spark = C.spark_session("gdelt-stream-silver")
    C.ensure_silver_tables(spark)
    queries = []
    for kind in a.kinds.split(","):
        queries += build(spark, kind, a.trigger, a.dedup_watermark)
    C.monitor(spark, "silver", queries)


if __name__ == "__main__":
    main()
