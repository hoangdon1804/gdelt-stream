"""Automated GDELT 2.0 downloader -> immutable raw layer in MinIO.

Usage:
  python -m gdelt_ingest.downloader backfill --start 2026-11-01 --end 2026-11-08
  python -m gdelt_ingest.downloader backfill --start ... --end ... --kinds export,mentions,gkg
  python -m gdelt_ingest.downloader latest          # poll lastupdate.txt once
  python -m gdelt_ingest.downloader latest --loop   # poll every 15 minutes
  python -m gdelt_ingest.downloader live              # catch up since the newest raw file, then poll
                                       # (each poll also repairs files GDELT published late)

Files are downloaded once (skipped if already present), MD5-verified against
the GDELT master list, and stored write-once under
``s3://gdelt-raw/{export|mentions|gkg}/YYYY/MM/DD/<file>``.
"""
from __future__ import annotations

import argparse
import hashlib
import io
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

import requests

from . import config, storage

log = logging.getLogger("downloader")
KINDS = ("export", "mentions", "gkg")
_local = threading.local()


def _session() -> requests.Session:
    # requests.Session is not guaranteed thread-safe: one per worker thread.
    if not hasattr(_local, "s"):
        _local.s = requests.Session()
    return _local.s


@dataclass(frozen=True)
class Entry:
    size: int
    md5: str
    url: str

    @property
    def fname(self) -> str:
        return self.url.rsplit("/", 1)[1]

    @property
    def kind(self) -> str:
        return self.fname.split(".")[1]

    @property
    def ts(self) -> str:
        return self.fname.split(".")[0]


def parse_listing(text: str, kinds=KINDS) -> list[Entry]:
    out = []
    for line in text.splitlines():
        p = line.split()
        if len(p) != 3 or not p[0].isdigit():
            continue
        e = Entry(int(p[0]), p[1], p[2].replace("http://", "https://"))
        if e.kind in kinds and e.fname.endswith(".zip"):
            out.append(e)
    return out


def filter_range(entries: list[Entry], start: date, end: date) -> list[Entry]:
    """Entries whose file timestamp falls in [start, end)."""
    s, e = start.strftime("%Y%m%d000000"), end.strftime("%Y%m%d000000")
    return sorted((x for x in entries if s <= x.ts < e), key=lambda x: (x.ts, x.kind))


def recent(entries: list[Entry], hours: float, now: datetime | None = None) -> list[Entry]:
    """Entries whose file timestamp is within the last `hours` (UTC)."""
    now = now or datetime.now(timezone.utc)
    cutoff = (now - timedelta(hours=hours)).strftime("%Y%m%d%H%M%S")
    return sorted((e for e in entries if e.ts >= cutoff), key=lambda x: (x.ts, x.kind))


def auto_catchup_hours(mc, max_days: int = 7) -> float:
    """Hours since the newest export file in Bronze (+1 h margin), clamped to [24 h, max_days]."""
    now = datetime.now(timezone.utc)
    for back in range(max_days + 1):
        d = (now - timedelta(days=back)).strftime("%Y/%m/%d")
        names = [o.object_name.rsplit("/", 1)[1]
                 for o in mc.list_objects(config.RAW_BUCKET, prefix=f"export/{d}/", recursive=True)]
        if names:
            newest = datetime.strptime(max(names)[:14], "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
            return min(max(24.0, (now - newest).total_seconds() / 3600 + 1), max_days * 24.0)
    return max_days * 24.0


def fetch_tail(url: str, nbytes: int) -> list[Entry]:
    """Last `nbytes` of a (chronological) listing via an HTTP Range request.
    The master list is ~130 MB; its tail (~30 KB per day) is all live mode needs."""
    r = requests.get(url, headers={"Range": f"bytes=-{nbytes}"}, timeout=120)
    r.raise_for_status()
    lines = r.text.splitlines()
    if r.status_code == 206 and lines:
        lines = lines[1:]  # first line is probably cut
    return parse_listing("\n".join(lines))


def fetch_listing(url: str) -> list[Entry]:
    r = requests.get(url, timeout=120)
    r.raise_for_status()
    return parse_listing(r.text)


def ingest_one(mc, entry: Entry) -> str:
    key = storage.raw_key(entry.fname)
    if storage.exists(mc, config.RAW_BUCKET, key):
        return "skipped"
    for attempt in range(1, 4):
        try:
            r = _session().get(entry.url, timeout=300)
            r.raise_for_status()
            body = r.content
            if hashlib.md5(body).hexdigest() != entry.md5:
                raise ValueError("md5 mismatch")
            mc.put_object(config.RAW_BUCKET, key, io.BytesIO(body), len(body),
                          content_type="application/zip",
                          metadata={"source-url": entry.url, "md5": entry.md5})
            return "downloaded"
        except Exception as exc:  # noqa: BLE001
            log.warning("%s attempt %d failed: %s", entry.fname, attempt, exc)
            time.sleep(2 * attempt)
    return "failed"


def run(entries: list[Entry], workers: int = 4) -> dict:
    mc = storage.client()
    storage.ensure_raw_bucket(mc)
    stats = {"downloaded": 0, "skipped": 0, "failed": 0}
    with ThreadPoolExecutor(workers) as ex:
        for i, res in enumerate(ex.map(lambda e: ingest_one(mc, e), entries), 1):
            stats[res] += 1
            if i % 50 == 0 or i == len(entries):
                log.info("progress %d/%d %s", i, len(entries), stats)
    return stats


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("backfill")
    b.add_argument("--start", required=True, type=date.fromisoformat)
    b.add_argument("--end", required=True, type=date.fromisoformat, help="exclusive")
    b.add_argument("--kinds", default="export,mentions,gkg")
    b.add_argument("--workers", type=int, default=4)
    l = sub.add_parser("latest")
    l.add_argument("--loop", action="store_true")
    l.add_argument("--kinds", default="export,mentions,gkg")
    v = sub.add_parser("live", help="catch up on the last N hours, then poll lastupdate.txt")
    v.add_argument("--catchup-hours", type=float, default=-1,
                   help="hours to catch up at start-up; -1 (default) = since the newest file "
                        "already in Bronze (min 24 h, max 7 days), so outages leave no gap")
    v.add_argument("--poll-seconds", type=int, default=300)
    v.add_argument("--repair-hours", type=float, default=6,
                   help="every poll, re-check the last N hours for files GDELT published late")
    v.add_argument("--kinds", default="export,mentions,gkg")
    v.add_argument("--workers", type=int, default=8)
    a = ap.parse_args()
    kinds = tuple(a.kinds.split(","))

    if a.cmd == "live":
        # Catch-up uses the master list (MD5s for every file); it runs only at start-up
        # because the list is ~100 MB. Afterwards lastupdate.txt is polled.
        if a.catchup_hours < 0:
            a.catchup_hours = auto_catchup_hours(storage.client())
        if a.catchup_hours > 0:
            entries = [e for e in recent(fetch_listing(config.MASTERFILELIST), a.catchup_hours)
                       if e.kind in kinds]
            log.info("catch-up: %d files from the last %.0f h", len(entries), a.catchup_hours)
            log.info("catch-up done %s", run(entries, a.workers))
        tail_bytes = int(max(a.repair_hours, 1) / 24 * 40_000) + 20_000
        while True:
            try:
                # lastupdate.txt only names the newest files; a file GDELT publishes late
                # would never be seen again, so also scan the master-list tail.
                entries = {e.url: e for e in recent(fetch_tail(config.MASTERFILELIST, tail_bytes),
                                                    a.repair_hours)}
                entries.update({e.url: e for e in fetch_listing(config.LASTUPDATE)})
                stats = run([e for e in entries.values() if e.kind in kinds], a.workers)
                if stats["downloaded"] or stats["failed"]:
                    log.info("poll %s", stats)
            except Exception as exc:  # noqa: BLE001 - keep polling through network errors
                log.warning("poll failed: %s", exc)
            time.sleep(a.poll_seconds)

    if a.cmd == "backfill":
        entries = [e for e in filter_range(fetch_listing(config.MASTERFILELIST), a.start, a.end)
                   if e.kind in kinds]
        log.info("%d files to ingest (%.1f MB compressed)", len(entries),
                 sum(e.size for e in entries) / 1e6)
        stats = run(entries, a.workers)
        log.info("done %s", stats)
        return 1 if stats["failed"] else 0

    while True:
        stats = run([e for e in fetch_listing(config.LASTUPDATE) if e.kind in kinds])
        log.info("latest %s @ %s", stats, datetime.now(timezone.utc).isoformat())
        if not a.loop:
            return 1 if stats["failed"] else 0
        time.sleep(900)


if __name__ == "__main__":
    raise SystemExit(main())
