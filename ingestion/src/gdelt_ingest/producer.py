"""Replay raw GDELT files from MinIO into Kafka as a stream.

Usage:
  # historical replay, 1 file-interval (15 min of event time) per second
  python -m gdelt_ingest.producer --start 2026-11-01 --end 2026-11-02 --speedup 900
  # fixed records/s for throughput experiments
  python -m gdelt_ingest.producer --start ... --end ... --rate 20000
  # as fast as possible
  python -m gdelt_ingest.producer --start ... --end ... --speedup 0
  # live: replay from --start, then keep following new raw files (checkpointed)
  python -m gdelt_ingest.producer --start today --follow --state-key live

Ordering: files of all requested kinds are grouped by their 15-minute
timestamp and replayed group by group, so events, mentions and GKG records of
the same interval arrive together (important for event-time windows).

Records are JSON, keyed by GLOBALEVENTID (events/mentions) or GKGRECORDID
(gkg), with ``event_time`` (ISO UTC) and ``ingest_ts`` (epoch ms at produce
time, used to measure end-to-end latency).

Delivery semantics: idempotent producer (no duplicates from retries) and, with
--state-key, a checkpoint per completed timestamp group. A crash in the middle
of a group re-sends that group on restart => at-least-once at file granularity;
downstream deduplicates by key.
"""
from __future__ import annotations

import argparse
import io
import json
import logging
import time
import zipfile
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

from confluent_kafka import Producer

from . import config, schema, storage

log = logging.getLogger("producer")
FILE_INTERVAL_S = 900


def iter_lines(zip_bytes: bytes):
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        for name in zf.namelist():
            with zf.open(name) as f:
                yield from io.TextIOWrapper(f, encoding="utf-8", errors="replace")


def _ts_of(key: str) -> str:
    return key.rsplit("/", 1)[1].split(".")[0]


def list_groups(mc, kinds: list[str], start: date, end: date, after_ts: str = "",
                mtimes: dict | None = None) -> list[tuple[str, list[tuple[str, str]]]]:
    """[(ts, [(kind, key), ...]), ...] for raw files with start <= ts < end, ts > after_ts.
    If `mtimes` is given it is filled with {key: time the file landed in Bronze}."""
    s, e = start.strftime("%Y%m%d000000"), end.strftime("%Y%m%d000000")
    groups: dict[str, list[tuple[str, str]]] = defaultdict(list)
    d = start
    while d < end:
        for kind in kinds:
            prefix = f"{kind}/{d:%Y/%m/%d}/"
            for o in mc.list_objects(config.RAW_BUCKET, prefix=prefix, recursive=True):
                ts = _ts_of(o.object_name)
                if s <= ts < e and ts > after_ts:
                    groups[ts].append((kind, o.object_name))
                    if mtimes is not None:
                        mtimes[o.object_name] = o.last_modified
        d += timedelta(days=1)
    order = {k: i for i, k in enumerate(kinds)}
    return [(ts, sorted(groups[ts], key=lambda x: order[x[0]])) for ts in sorted(groups)]


def read_object(mc, key: str) -> bytes:
    resp = mc.get_object(config.RAW_BUCKET, key)
    try:
        return resp.read()
    finally:
        resp.close()
        resp.release_conn()


class Replayer:
    def __init__(self, mc, rate: float, speedup: float):
        self.mc, self.rate, self.speedup = mc, rate, speedup
        self.prod = Producer({
            "bootstrap.servers": config.KAFKA_BOOTSTRAP,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 20,
            "batch.size": 262144,
            "compression.type": "lz4",
            "message.max.bytes": 2_000_000,
        })
        self.sent = self.bad = self.failed = 0
        self.t0 = time.time()

    def _on_delivery(self, err, _msg):
        if err is not None:
            self.failed += 1
            if self.failed <= 10:
                log.error("delivery failed: %s", err)

    def _send(self, topic: str, key: str, value: str) -> None:
        while True:
            try:
                self.prod.produce(topic, key=key, value=value, on_delivery=self._on_delivery)
                return
            except BufferError:
                self.prod.poll(0.1)

    def replay_group(self, ts: str, files: list[tuple[str, str]]) -> None:
        g_start = time.time()
        counts = {}
        for kind, key in files:
            n = 0
            topic, key_col = config.TOPICS[kind], schema.KEY_COLS[kind]
            for line in iter_lines(read_object(self.mc, key)):
                rec = schema.parse_line(line, kind)
                if rec is None:
                    self.bad += 1
                    continue
                rec["ingest_ts"] = int(time.time() * 1000)
                self._send(topic, rec[key_col], json.dumps(rec, separators=(",", ":")))
                self.sent += 1
                n += 1
                if self.sent % 1000 == 0:
                    self.prod.poll(0)
                if self.rate > 0:
                    ahead = self.sent / self.rate - (time.time() - self.t0)
                    if ahead > 0:
                        time.sleep(ahead)
            counts[kind] = n
        if self.rate <= 0 and self.speedup > 0:
            wait = FILE_INTERVAL_S / self.speedup - (time.time() - g_start)
            if wait > 0:
                time.sleep(wait)
        log.info("%s %s total=%d bad=%d failed=%d %.0f rec/s", ts, counts, self.sent, self.bad,
                 self.failed, self.sent / max(time.time() - self.t0, 1e-9))

    def flush(self) -> None:
        remaining = self.prod.flush(120)
        if remaining:
            self.failed += remaining
        if self.failed:
            raise RuntimeError(f"{self.failed} records were not delivered")


def group_ready(ts: str, files: list[tuple[str, str]], kinds: list[str], grace_min: float,
                now: datetime | None = None, arrived: datetime | None = None) -> bool:
    """Live mode: publish a 15-min group only when every kind has arrived, or once
    `grace_min` minutes have passed since the group's first file landed in Bronze
    (`arrived`; falls back to the group's own timestamp). Measuring from arrival
    matters after an outage: a catch-up downloads old groups whose timestamps are
    long past, but their remaining files are typically seconds away."""
    if {k for k, _ in files} >= set(kinds):
        return True
    now = now or datetime.now(timezone.utc)
    ref = arrived or datetime.strptime(ts, "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
    return now - ref > timedelta(minutes=grace_min)


def _tomorrow() -> date:
    return datetime.now(timezone.utc).date() + timedelta(days=1)


def follow(mc, r: "Replayer", kinds: list[str], a) -> None:
    """Live mode with per-file bookkeeping.

    * New 15-min groups are published in order, each only once all kinds have
      arrived or after --grace-minutes (GDELT sometimes publishes a kind late).
    * Files that arrive after their group was already published ("late files",
      up to --late-hours old) are still published. Downstream dedupe/watermarks
      decide whether the stream can still use them; Bronze keeps them anyway.
    * Checkpoint = last group + the set of raw keys already published (recent only).
    """
    st = storage.read_state_full(mc, a.state_key)
    last_ts = st.get("last_ts", "")
    published = set(st.get("published", []))
    if last_ts and "published" not in st:
        # legacy checkpoint (last_ts only): treat everything up to it as published
        lo = (datetime.now(timezone.utc) - timedelta(hours=a.late_hours)).date()
        published = {key for ts, files in list_groups(mc, kinds, lo, _tomorrow())
                     if ts <= last_ts for _, key in files}
    log.info("follow: resuming after %s (%d files tracked)", last_ts or "-", len(published))
    first = True
    while True:
        if not first:
            time.sleep(a.poll_seconds)
        first = False
        now = datetime.now(timezone.utc)
        cutoff = (now - timedelta(hours=a.late_hours)).strftime("%Y%m%d%H%M%S")
        start = a.start  # first run: everything from --start
        if last_ts:
            start = min(datetime.strptime(last_ts[:8], "%Y%m%d").date(),
                        (now - timedelta(hours=a.late_hours)).date())
        mtimes: dict = {}
        for ts, files in list_groups(mc, kinds, start, _tomorrow(), mtimes=mtimes):
            new = [(k, key) for k, key in files if key not in published]
            if not new:
                continue
            if ts > last_ts:
                arrived = min((mtimes[key] for _, key in files if mtimes.get(key)), default=None)
                if not group_ready(ts, files, kinds, a.grace_minutes, now, arrived):
                    break  # keep event-time order: later groups wait too
            elif ts < cutoff:
                continue
            else:
                log.info("late files for %s: %s", ts, [k for k, _ in new])
            r.replay_group(ts, new)
            r.flush()
            published.update(key for _, key in new)
            last_ts = max(last_ts, ts)
            published = {k for k in published if k.rsplit("/", 1)[1][:14] >= cutoff}
            storage.write_state(mc, a.state_key, last_ts, sorted(published))


def parse_day(s: str) -> date:
    """ISO date or 'today' (UTC)."""
    return datetime.now(timezone.utc).date() if s == "today" else date.fromisoformat(s)


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True, type=parse_day, help="YYYY-MM-DD or 'today'")
    ap.add_argument("--end", type=parse_day, help="exclusive; default: tomorrow (UTC)")
    ap.add_argument("--kinds", default="export,mentions,gkg")
    ap.add_argument("--speedup", type=float, default=900)
    ap.add_argument("--rate", type=float, default=0)
    ap.add_argument("--loops", type=int, default=1, help="replay the range N times (load tests)")
    ap.add_argument("--follow", action="store_true", help="keep polling for new raw files")
    ap.add_argument("--poll-seconds", type=int, default=60)
    ap.add_argument("--grace-minutes", type=float, default=20,
                    help="follow mode: wait at most this long (after the group's timestamp) for "
                         "missing kinds; afterwards publish what is there, the rest follows as "
                         "late files")
    ap.add_argument("--late-hours", type=float, default=24,
                    help="follow mode: still publish files that arrive this late")
    ap.add_argument("--state-key", help="checkpoint name; resume after the last completed group")
    a = ap.parse_args()

    kinds = a.kinds.split(",")
    unknown = set(kinds) - set(config.TOPICS)
    if unknown:
        ap.error(f"unknown kinds: {unknown}")
    mc = storage.client()
    storage.ensure_bucket(mc, config.STATE_BUCKET)
    r = Replayer(mc, a.rate, a.speedup)
    if a.follow:
        if not a.state_key:
            ap.error("--follow requires --state-key")
        follow(mc, r, kinds, a)  # never returns
    last_ts = storage.read_state(mc, a.state_key) if a.state_key else ""
    if last_ts:
        log.info("resuming after checkpoint %s", last_ts)

    for loop in range(a.loops):
        after = last_ts if loop == 0 else ""
        groups = list_groups(mc, kinds, a.start, a.end or _tomorrow(), after)
        log.info("loop %d: %d timestamp groups", loop + 1, len(groups))
        for ts, files in groups:
            r.replay_group(ts, files)
            if a.state_key:
                r.flush()
                storage.write_state(mc, a.state_key, ts)
            last_ts = max(last_ts, ts)
    r.flush()
    log.info("DONE sent=%d bad=%d elapsed=%.1fs", r.sent, r.bad, time.time() - r.t0)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
