"""Replay raw GDELT files from MinIO into Kafka as a stream.

Usage:
  python -m gdelt_ingest.producer --start 2026-11-01 --end 2026-11-02 --speedup 900
  python -m gdelt_ingest.producer --start ... --end ... --rate 20000   # fixed rec/s
  python -m gdelt_ingest.producer --start ... --end ... --speedup 0    # as fast as possible

Pacing:
  --speedup S : GDELT publishes a file every 15 min of event time. With S=900
                one file is replayed per second.  S=0 disables pacing.
  --rate R    : fixed records/second (overrides --speedup); used for the
                throughput experiments.

Records are JSON, keyed by GLOBALEVENTID, with ``event_time`` (ISO UTC) and
``ingest_ts`` (epoch ms, set at produce time, used for end-to-end latency).
"""
from __future__ import annotations

import argparse
import io
import json
import logging
import time
import zipfile
from datetime import date

from confluent_kafka import Producer

from . import config, schema, storage

log = logging.getLogger("producer")
FILE_INTERVAL_S = 900


def iter_records(zip_bytes: bytes, kind: str):
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        for name in zf.namelist():
            with zf.open(name) as f:
                for raw in io.TextIOWrapper(f, encoding="utf-8", errors="replace"):
                    yield raw


def list_raw(mc, kind: str, start: date, end: date) -> list[str]:
    s, e = start.strftime("%Y%m%d000000"), end.strftime("%Y%m%d000000")
    keys = [o.object_name for o in mc.list_objects(config.RAW_BUCKET, prefix=f"{kind}/", recursive=True)
            if s <= o.object_name.rsplit("/", 1)[1].split(".")[0] < e]
    return sorted(keys, key=lambda k: k.rsplit("/", 1)[1])


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True, type=date.fromisoformat)
    ap.add_argument("--end", required=True, type=date.fromisoformat, help="exclusive")
    ap.add_argument("--kinds", default="export", help="export,mentions")
    ap.add_argument("--speedup", type=float, default=900)
    ap.add_argument("--rate", type=float, default=0)
    ap.add_argument("--loops", type=int, default=1, help="replay the range N times")
    a = ap.parse_args()

    mc = storage.client()
    prod = Producer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 20,
        "batch.size": 262144,
        "compression.type": "lz4",
    })
    sent = bad = 0
    t0 = time.time()
    for _ in range(a.loops):
        for kind in a.kinds.split(","):
            keys = list_raw(mc, kind, a.start, a.end)
            log.info("%s: %d files", kind, len(keys))
            for key in keys:
                f_start = time.time()
                body = mc.get_object(config.RAW_BUCKET, key).read()
                n_file = 0
                for line in iter_records(body, kind):
                    rec = schema.parse_line(line, kind)
                    if rec is None:
                        bad += 1
                        continue
                    rec["ingest_ts"] = int(time.time() * 1000)
                    while True:
                        try:
                            prod.produce(config.TOPICS[kind], key=rec[schema.KEY_COL],
                                         value=json.dumps(rec, separators=(",", ":")))
                            break
                        except BufferError:
                            prod.poll(0.1)
                    sent += 1
                    n_file += 1
                    if sent % 1000 == 0:
                        prod.poll(0)
                    if a.rate > 0:
                        ahead = sent / a.rate - (time.time() - t0)
                        if ahead > 0:
                            time.sleep(ahead)
                if a.rate <= 0 and a.speedup > 0:
                    wait = FILE_INTERVAL_S / a.speedup - (time.time() - f_start)
                    if wait > 0:
                        time.sleep(wait)
                log.info("%s -> %d records (total %d, bad %d, %.0f rec/s)", key, n_file, sent, bad,
                         sent / max(time.time() - t0, 1e-9))
    prod.flush()
    log.info("DONE sent=%d bad=%d elapsed=%.1fs", sent, bad, time.time() - t0)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
