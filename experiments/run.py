#!/usr/bin/env python3
"""System experiments on the local docker-compose stack (dev/).

Every case gets its own Kafka topics, Spark checkpoint and the ClickHouse
database `gdelt_exp`, so the main pipeline data is never touched.

  ingestion/.venv/bin/python experiments/run.py all            # E1..E4
  ingestion/.venv/bin/python experiments/run.py throughput window scale fault

E1 throughput : sustained producer rate 2k/5k/10k/20k rec/s for 60 s -> processed rate,
                batch time, Kafka lag, drain time, Gold freshness
E2 window     : same pre-loaded input, gold windows 15m / 1h / 24h -> time, state, memory
E3 scale      : same pre-loaded input, Spark cores 1 / 2 / 4 -> drain time, rows/s
                (local stand-in for executors; on the cluster use EXECUTORS=1/2/4)
E4 fault      : kill -9 the Spark driver mid-stream, restart -> recovery time and
                exact-count check (no loss; duplicates collapsed by ReplacingMergeTree)

Results: experiments/results/<exp>.json (+ csv); charts: experiments/plot.py
"""
import csv
import json
import os
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RES = os.path.join(ROOT, "experiments", "results")
PY = os.path.join(ROOT, "ingestion", ".venv", "bin", "python")
SPARK_ENV = os.path.join(ROOT, "dev", "spark.env")
DB = "gdelt_exp"
CH_URL, CH_PW = "http://localhost:8123", os.environ.get("CLICKHOUSE_PASSWORD", "changeme")
RUN = time.strftime("%Y%m%d%H%M%S")
KINDS = {"export": "events", "mentions": "mentions", "gkg": "gkg"}


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


# ------------------------------------------------------------------ helpers
def ch(sql, db=DB, body=None):
    q = urllib.parse.urlencode({"query": sql, "database": db})
    req = urllib.request.Request(CH_URL + "/?" + q, data=body, method="POST")
    req.add_header("X-ClickHouse-User", "default")
    req.add_header("X-ClickHouse-Key", CH_PW)
    with urllib.request.urlopen(req, timeout=120) as r:
        return r.read().decode()


def ch_rows(sql):
    out = ch(sql + " FORMAT JSONEachRow")
    return [json.loads(l) for l in out.splitlines() if l.strip()]


def setup_db():
    sql = open(os.path.join(ROOT, "serving", "clickhouse", "init.sql")).read()
    sql = sql.replace("gdelt.", DB + ".").replace("DATABASE IF NOT EXISTS gdelt;",
                                                   "DATABASE IF NOT EXISTS %s;" % DB)
    for stmt in sql.split(";\n"):
        if "CREATE" in stmt:
            ch(stmt, db="default")


def truncate():
    for t in ("gold_event_counts", "gold_term_counts", "gold_source_counts", "stream_progress",
              "silver_events", "silver_mentions", "silver_gkg"):
        ch("TRUNCATE TABLE IF EXISTS " + t)


def sh(cmd, check=True, **kw):
    return subprocess.run(cmd, shell=isinstance(cmd, str), check=check, text=True,
                          capture_output=True, **kw)


def topics(prefix):
    return {k: "%s.%s" % (prefix, v) for k, v in KINDS.items()}


def create_topics(prefix, partitions=6):
    for t in topics(prefix).values():
        sh(["docker", "exec", "dev-kafka-1", "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server", "localhost:9092", "--create", "--if-not-exists",
            "--topic", t, "--partitions", str(partitions)])


def delete_topics(prefix):
    for t in topics(prefix).values():
        sh(["docker", "exec", "dev-kafka-1", "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server", "localhost:9092", "--delete", "--topic", t], check=False)


def producer(prefix, start, end, kinds, extra, timeout=None):
    env = dict(os.environ, KAFKA_BOOTSTRAP="localhost:9094",
               TOPIC_EVENTS=topics(prefix)["export"], TOPIC_MENTIONS=topics(prefix)["mentions"],
               TOPIC_GKG=topics(prefix)["gkg"])
    cmd = [PY, "-m", "gdelt_ingest.producer", "--start", start, "--end", end, "--kinds", kinds] + extra
    logf = os.path.join(RES, "producer-%s.log" % prefix)
    os.makedirs(RES, exist_ok=True)
    t0 = time.time()
    with open(logf, "w") as f:
        p = subprocess.Popen(cmd, env=env, cwd=os.path.join(ROOT, "ingestion"), stdout=f,
                             stderr=subprocess.STDOUT)
        try:
            p.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            p.terminate()
            p.wait()
    secs = time.time() - t0
    sent = 0
    for line in open(logf):
        if "total=" in line:
            sent = int(line.split("total=")[1].split()[0])
        if "DONE sent=" in line:
            sent = int(line.split("sent=")[1].split()[0])
    os.remove(logf)
    return sent, secs


class Spark:
    def __init__(self, name, prefix, case, args, cores=2, max_offsets=None, mem="2500m"):
        self.name = "exp-" + name
        env = ["-e", "TOPIC_EVENTS=" + topics(prefix)["export"],
               "-e", "TOPIC_MENTIONS=" + topics(prefix)["mentions"],
               "-e", "TOPIC_GKG=" + topics(prefix)["gkg"],
               "-e", "CHECKPOINT_ROOT=s3a://gdelt-checkpoints/exp/%s/%s" % (RUN, case),
               "-e", "CLICKHOUSE_DB=" + DB, "-e", "SPARK_MASTER=local[%d]" % cores,
               "-e", "DRIVER_MEMORY=1500m"]
        if max_offsets:
            env += ["-e", "MAX_OFFSETS_PER_TRIGGER=%d" % max_offsets]
        self.cmd = (["docker", "run", "-d", "--name", self.name, "--memory", mem,
                     "--network", "dev_default", "--env-file", SPARK_ENV] + env +
                    ["gdelt-spark:0.1.0", "stream_gold.py", "--app-name", case,
                     "--watermark", "30 minutes"] + args)  # as in the reported runs
        self.case = case
        self.peak_mem = 0.0
        self._stop = threading.Event()

    def start(self):
        sh(["docker", "rm", "-f", self.name], check=False)
        sh(self.cmd)
        self._stop.clear()
        threading.Thread(target=self._sample, daemon=True).start()

    def _sample(self):
        while not self._stop.is_set():
            r = sh(["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", self.name],
                   check=False)
            v = r.stdout.split("/")[0].strip()
            try:
                mb = float(v[:-3]) * (1024 if v.endswith("GiB") else 1) if v.endswith("iB") else 0
                self.peak_mem = max(self.peak_mem, mb)
            except ValueError:
                pass
            time.sleep(2)

    def kill(self):
        sh(["docker", "kill", "-s", "KILL", self.name], check=False)

    def restart(self):
        sh(["docker", "start", self.name])

    def stop(self):
        self._stop.set()
        sh(["docker", "rm", "-f", self.name], check=False)

    def wait_ready(self, n_queries, timeout=240):
        t0 = time.time()
        while time.time() - t0 < timeout:
            n = int(ch("SELECT uniqExact(query_name) FROM stream_progress WHERE app = '%s'"
                       % self.case) or 0)
            if n >= n_queries:
                return time.time() - t0
            if "true" not in sh(["docker", "inspect", "-f", "{{.State.Running}}", self.name],
                                check=False).stdout:
                raise RuntimeError("spark exited: " + sh(["docker", "logs", "--tail", "30",
                                                          self.name], check=False).stderr)
            time.sleep(2)
        raise TimeoutError("spark not ready")

    def wait_drained(self, expected_rows, timeout=1800, idle=12):
        """Until every query consumed its share (sum rows >= expected) and lag is 0."""
        t0, last = time.time(), None
        while time.time() - t0 < timeout:
            r = ch_rows("SELECT sum(num_input_rows) AS rows, max(ts) AS last FROM stream_progress "
                        "WHERE app = '%s' AND num_input_rows > 0" % self.case)[0]
            if int(r["rows"] or 0) >= expected_rows:
                if last == r["last"]:
                    return
                last = r["last"]
                time.sleep(idle)
                continue
            time.sleep(3)
        raise TimeoutError("not drained: %s" % r)


def progress_summary(case):
    return ch_rows(
        "SELECT sum(num_input_rows) AS rows, count() AS batches, "
        "round(avg(trigger_execution_ms)) AS avg_batch_ms, "
        "round(quantile(0.95)(trigger_execution_ms)) AS p95_batch_ms, "
        "max(state_rows) AS max_state_rows, max(state_memory_bytes) AS max_state_bytes, "
        "max(max_offsets_behind_latest) AS max_lag, "
        "min(ts) AS first_batch, max(addMilliseconds(ts, trigger_execution_ms)) AS last_batch_end, "
        "dateDiff('millisecond', min(ts), max(addMilliseconds(ts, trigger_execution_ms))) / 1000 "
        "AS busy_seconds FROM stream_progress WHERE app = '%s' AND num_input_rows > 0" % case)[0]


def freshness():
    return ch_rows("SELECT round(quantile(0.5)(dateDiff('millisecond', max_ingest_ts, updated_at))"
                   " / 1000, 2) AS p50_s, round(quantile(0.95)(dateDiff('millisecond', "
                   "max_ingest_ts, updated_at)) / 1000, 2) AS p95_s FROM gold_event_counts")[0]


def save(name, rows):
    os.makedirs(RES, exist_ok=True)
    with open(os.path.join(RES, name + ".json"), "w") as f:
        json.dump({"run": RUN, "rows": rows}, f, indent=1, default=str)
    keys = sorted({k for r in rows for k in r})
    with open(os.path.join(RES, name + ".csv"), "w", newline="") as f:
        w = csv.DictWriter(f, keys)
        w.writeheader()
        w.writerows(rows)
    log("saved", name, rows)


def preload(prefix, start, end, kinds):
    delete_topics(prefix)
    time.sleep(3)
    create_topics(prefix)
    sent, secs = producer(prefix, start, end, kinds, ["--speedup", "0"])
    log("preloaded %s: %d records in %.0fs" % (prefix, sent, secs))
    return sent


# ------------------------------------------------------------- experiments
def e1_throughput():
    rows = []
    aggs = ["--aggs", "events,terms,sources", "--windows", "15m", "--trigger", "5"]
    for rate in (2000, 5000, 10000, 20000):
        case, prefix = "e1-%d" % rate, "exp%s-e1-%d" % (RUN, rate)
        truncate()
        create_topics(prefix)
        sp = Spark(case, prefix, case, aggs, cores=2)
        sp.start()
        sp.wait_ready(3)
        sent, secs = producer(prefix, "2026-11-23", "2026-11-26", "export,mentions,gkg",
                              ["--rate", str(rate)], timeout=60)
        t_stop = time.time()
        # each record is read by exactly one query (one topic per kind)
        sp.wait_drained(sent * 0.98)
        drain = max(0.0, time.time() - t_stop - 12)
        s = progress_summary(case)
        rows.append(dict(rate_target=rate, sent=sent, offered_rps=round(sent / secs),
                         processed_rps=round(int(s["rows"]) / max(float(s["busy_seconds"]), 1)),
                         drain_after_stop_s=round(drain, 1), **s, **freshness(),
                         peak_mem_mb=round(sp.peak_mem)))
        sp.stop()
        delete_topics(prefix)
    save("e1_throughput", rows)


def e2_window():
    rows = []
    prefix = "exp%s-e2" % RUN
    sent = preload(prefix, "2026-11-24", "2026-11-26", "export,gkg")
    for w in ("15m", "1h", "24h"):
        case = "e2-" + w
        truncate()
        sp = Spark(case, prefix, case, ["--aggs", "events,terms", "--windows", w,
                                        "--trigger", "5"], cores=2, max_offsets=20000)
        t0 = time.time()
        sp.start()
        sp.wait_ready(2)
        sp.wait_drained(sent * 0.98)
        s = progress_summary(case)
        out = ch_rows("SELECT (SELECT count() FROM gold_term_counts) AS term_rows_written, "
                      "(SELECT count() FROM gold_term_counts FINAL) AS term_windows")[0]
        rows.append(dict(window=w, input_rows=sent, wall_s=round(time.time() - t0 - 12),
                         peak_mem_mb=round(sp.peak_mem), **s, **out, **freshness()))
        sp.stop()
    delete_topics(prefix)
    save("e2_window", rows)


def e3_scale():
    rows = []
    prefix = "exp%s-e3" % RUN
    sent = preload(prefix, "2026-11-24", "2026-11-26", "export,mentions,gkg")
    for cores in (1, 2, 4):
        case = "e3-%dc" % cores
        truncate()
        sp = Spark(case, prefix, case, ["--aggs", "events,terms,sources", "--windows", "15m",
                                        "--trigger", "5"], cores=cores, max_offsets=60000)
        sp.start()
        sp.wait_ready(3)
        sp.wait_drained(sent * 0.98)
        s = progress_summary(case)
        rows.append(dict(cores=cores, input_rows=sent, peak_mem_mb=round(sp.peak_mem),
                         rows_per_s=round(int(s["rows"]) / max(float(s["busy_seconds"]), 1)), **s))
        sp.stop()
    base = rows[0]["busy_seconds"]
    for r in rows:
        r["speedup"] = round(float(base) / max(float(r["busy_seconds"]), 1e-9), 2)
    delete_topics(prefix)
    save("e3_scale", rows)


def e4_fault():
    prefix = "exp%s-e4" % RUN
    preload(prefix, "2026-11-23", "2026-11-26", "export,gkg")
    expected = {r["d"]: int(r["n"]) for r in ch_rows(
        "SELECT toString(toDate(event_time)) AS d, count() AS n FROM gdelt.silver_events FINAL "
        "GROUP BY d")}
    case = "e4"
    truncate()
    sp = Spark(case, prefix, case, ["--aggs", "events,terms", "--windows", "15m", "--trigger", "5"],
               cores=2, max_offsets=15000)
    sp.start()
    sp.wait_ready(2)
    time.sleep(40)
    before = ch_rows("SELECT max(batch_id) AS b, sum(num_input_rows) AS rows FROM stream_progress "
                     "WHERE app = 'e4' AND query_name = 'events_15m'")[0]
    log("killing driver", before)
    t_kill = time.time()
    sp.kill()
    time.sleep(5)
    t_restart = time.time()
    restart_utc = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(t_restart))
    sp.restart()
    # recovery = restart -> first micro-batch with data that started after the restart
    # (count() instead of min(): ClickHouse returns 0, not NULL, for min() of no rows)
    recovery, first_batch = None, None
    while time.time() - t_restart < 600:
        r = ch_rows("SELECT count() AS n, min(batch_id) AS b FROM stream_progress "
                    "WHERE app = 'e4' AND num_input_rows > 0 AND ts >= toDateTime64('%s', 3)"
                    % restart_utc)[0]
        if int(r["n"]) > 0:
            recovery, first_batch = time.time() - t_restart, r["b"]
            break
        time.sleep(1)
    # done = every expected event is in Gold (or no progress for 90 s)
    total, last_change, last_val = sum(expected.values()), time.time(), -1
    while time.time() - last_change < 90:
        v = int(ch("SELECT sum(events) FROM gold_event_counts FINAL WHERE window_size = '15m'") or 0)
        if v >= total:
            time.sleep(10)  # let late updates land
            break
        if v != last_val:
            last_val, last_change = v, time.time()
        time.sleep(5)
    t_done = time.time()
    final = {r["d"]: int(r["n"]) for r in ch_rows(
        "SELECT toString(toDate(window_start)) AS d, sum(events) AS n FROM gold_event_counts FINAL "
        "WHERE window_size = '15m' GROUP BY d")}
    raw = {r["d"]: int(r["n"]) for r in ch_rows(
        "SELECT toString(toDate(window_start)) AS d, count() AS n FROM gold_event_counts "
        "WHERE window_size = '15m' GROUP BY d")}
    dedup = {r["d"]: int(r["n"]) for r in ch_rows(
        "SELECT toString(toDate(window_start)) AS d, count() AS n FROM gold_event_counts FINAL "
        "WHERE window_size = '15m' GROUP BY d")}
    got = {d: (final.get(d, 0), raw.get(d, 0) - dedup.get(d, 0)) for d in expected}
    checks = [dict(day=d, expected=expected[d], final=got[d][0], row_versions_collapsed=got[d][1])
              for d in sorted(expected)]
    rows = [dict(kill_after_batch=before["b"], rows_before_kill=before["rows"],
                 down_s=round(t_restart - t_kill, 1),
                 recovery_to_first_batch_s=round(recovery, 1) if recovery else None,
                 first_batch_after_restart=first_batch,
                 restart_to_complete_s=round(t_done - t_restart, 1), exact=all(c["expected"] == c["final"]
                                                            for c in checks),
                 checks=json.dumps(checks))]
    sp.stop()
    delete_topics(prefix)
    save("e4_fault", rows)


EXPS = {"throughput": e1_throughput, "window": e2_window, "scale": e3_scale, "fault": e4_fault}


def main():
    names = sys.argv[1:] or ["all"]
    if names == ["all"]:
        names = list(EXPS)
    setup_db()
    for n in names:
        log("=== experiment", n)
        EXPS[n]()
    log("ALL DONE")


if __name__ == "__main__":
    main()
