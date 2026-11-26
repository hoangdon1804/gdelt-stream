"""Iceberg table maintenance (run periodically, e.g. hourly CronJob).

Streaming appends every trigger interval create many small files and
snapshots. This job:
  * compacts small data files (rewrite_data_files, bin-pack)
  * rewrites manifests
  * expires old snapshots (keeps the last --retain snapshots / --max-age-hours)
"""
import argparse
import logging
from datetime import datetime, timedelta

import gdelt_common as C

log = logging.getLogger("maintenance")


def main():
    logging.basicConfig(level=logging.INFO)
    ap = argparse.ArgumentParser()
    ap.add_argument("--tables", default="silver.events,silver.mentions,silver.gkg")
    ap.add_argument("--retain", type=int, default=20)
    ap.add_argument("--max-age-hours", type=int, default=24)
    a = ap.parse_args()

    spark = C.spark_session("gdelt-iceberg-maintenance")
    cutoff = (datetime.utcnow() - timedelta(hours=a.max_age_hours)).strftime("%Y-%m-%d %H:%M:%S")
    cat = C.CATALOG
    for t in a.tables.split(","):
        r = spark.sql("CALL {}.system.rewrite_data_files(table => '{}', "
                      "options => map('min-input-files', '5', 'partial-progress.enabled', 'true'))"
                      .format(cat, t)).collect()
        log.info("%s compaction: %s", t, r)
        spark.sql("CALL {}.system.rewrite_manifests('{}')".format(cat, t)).collect()
        r = spark.sql("CALL {}.system.expire_snapshots(table => '{}', older_than => TIMESTAMP '{}', "
                      "retain_last => {})".format(cat, t, cutoff, a.retain)).collect()
        log.info("%s expire: %s", t, r)


if __name__ == "__main__":
    main()
