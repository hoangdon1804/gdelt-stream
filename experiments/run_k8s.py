#!/usr/bin/env python3
"""System experiments on the Kubernetes cluster (run on the k3s server, where kubectl works).

The K8s counterpart of experiments/run.py (docker-compose). Every case gets its own Kafka topics
(6 partitions, RF=3, like production), its own Spark checkpoint under
s3a://gdelt-checkpoints/exp/<run>/<case> and the ClickHouse database `gdelt_exp`; the production
tables are only read (as the reference for exact counts). Spark runs exactly as in production:
a driver Deployment (client mode) that launches executor pods spread over the nodes.

The production pipeline (gdelt-live, spark-silver, spark-gold) is paused while the experiments run,
so they do not compete for CPU/RAM, and resumed at the end (also after an error or Ctrl-C). Both
resume from their checkpoints; the live producer then catches up from Bronze.
If the script dies hard: `python3 experiments/run_k8s.py resume`.

  python3 experiments/run_k8s.py all                       # E1..E4 (~1.5 h)
  python3 experiments/run_k8s.py throughput --rates 1000   # one case (smoke test)
  python3 experiments/run_k8s.py scale --executors 1,2,4,6
  python3 experiments/run_k8s.py fault --faults driver,executor,broker

E1 throughput : sustained producer rate (one producer Job per kind, so each Spark query still sees
                one topic in event-time order) -> offered vs processed rate, Kafka lag over time,
                drain time, batch time, Gold freshness, CPU/RAM of the Spark pods
E2 window     : same pre-loaded input, gold window 15m / 1h / 24h (all term types) / 24h (themes
                only, the production setting) -> time, state rows, rows written, memory
E3 scale      : same pre-loaded backlog, EXECUTORS = 1 / 2 / 4 / 6 -> drain time, rows/s, speedup
E4 fault      : kill the driver pod / one executor pod / a Kafka broker mid-stream -> recovery
                time and exact per-day check against production Silver (no loss, no duplicates)

Results: experiments/results-k8s/<exp>.json (+ csv); charts: experiments/plot.py results-k8s
"""
import argparse
import base64
import csv
import json
import os
import re
import signal
import subprocess
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime

NS = "gdelt"
DB = "gdelt_exp"
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RES = os.path.join(ROOT, "experiments", "results-k8s")
STATE = os.path.expanduser("~/exp-paused.json")
RUN = time.strftime("%Y%m%d%H%M%S")
KAFKA = "kafka-0.kafka-headless.gdelt.svc.cluster.local:9092"
KINDS = {"export": "events", "mentions": "mentions", "gkg": "gkg"}
# share of each kind in the record stream (measured 2026-11-23: 102k / 269k / 101k per day)
SHARE = {"export": 0.22, "mentions": 0.57, "gkg": 0.21}
MAIN = ("gdelt-live", "spark-gold", "spark-silver")   # paused in this order, resumed in reverse
WATERMARK, TRIGGER = "2 hours", "10"                  # as in production (k8s/60-spark.yaml)
SHARED_MEM = dict(mem="2g", overhead="1536m", rocks=768)    # spark-env defaults
GOLD_MEM = dict(mem="3g", overhead="3g", rocks=1024)        # spark-gold overrides


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


# ------------------------------------------------------------------ kubectl / ClickHouse
def k(*args, input=None, check=True):
    r = subprocess.run(["kubectl", "-n", NS, *args], input=input, capture_output=True, text=True)
    if check and r.returncode:
        raise RuntimeError("kubectl %s: %s" % (" ".join(args[:3]), r.stderr.strip()[-500:]))
    return r.stdout


def apply(obj):
    k("apply", "-f", "-", input=json.dumps(obj))


def secret(name, key):
    return base64.b64decode(k("get", "secret", name, "-o", "jsonpath={.data.%s}" % key)).decode()


CH = {}


def ch(sql, db=DB, body=None):
    if not CH:
        CH["url"] = "http://%s:8123" % k("get", "svc", "clickhouse", "-o", "jsonpath={.spec.clusterIP}")
        CH["user"] = secret("clickhouse-credentials", "user")
        CH["pw"] = secret("clickhouse-credentials", "password")
    q = urllib.parse.urlencode({"query": sql, "database": db})
    req = urllib.request.Request(CH["url"] + "/?" + q, data=body, method="POST")
    req.add_header("X-ClickHouse-User", CH["user"])
    req.add_header("X-ClickHouse-Key", CH["pw"])
    with urllib.request.urlopen(req, timeout=300) as r:
        return r.read().decode()


def ch_rows(sql, db=DB):
    return [json.loads(l) for l in ch(sql + " FORMAT JSONEachRow", db).splitlines() if l.strip()]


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


# ------------------------------------------------------------------ Kafka
def topics(prefix):
    return {kind: "%s.%s" % (prefix, v) for kind, v in KINDS.items()}


def kafka_sh(cmd):
    return k("exec", "kafka-0", "--", "bash", "-c", cmd)


def create_topics(prefix):
    for t in topics(prefix).values():
        kafka_sh("/opt/kafka/bin/kafka-topics.sh --bootstrap-server %s --create --if-not-exists "
                 "--topic %s --partitions 6 --replication-factor 3" % (KAFKA, t))


def delete_topics(prefix, regex=None):
    """Delete the topics '<prefix>.*' (or matching regex); never matches the gdelt.* topics."""
    try:
        kafka_sh("/opt/kafka/bin/kafka-topics.sh --bootstrap-server %s --delete --topic '%s'"
                 % (KAFKA, regex or re.escape(prefix) + "\\..*"))
    except RuntimeError as e:
        if "does not exist" not in str(e) and "ensureTopicExists" not in str(e):
            log("delete topics:", str(e)[:200])


def end_offsets(tlist):
    out = kafka_sh("/opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server %s --time -1 --topic '%s'"
                   % (KAFKA, "|".join(re.escape(t) for t in tlist)))
    return sum(int(line.rsplit(":", 1)[1]) for line in out.split() if line.count(":") >= 2)


# ------------------------------------------------------------------ Spark checkpoints (MinIO)
# Progress events are not a reliable record count: Spark reported numInputRows = 0 for a batch that
# read ~15k records (seen in the smoke test). The checkpoint is exact: offsets/N is written when
# batch N is planned (its start), commits/N when it finished, and Kafka offsets start at 0, so the
# offsets of the newest committed batch = records consumed. Kafka lag = end offsets - that.
MC = "/opt/bitnami/minio-client/bin/mc"


def minio_sh(script):
    return k("exec", "minio-0", "--", "sh", "-c",
             MC + ' alias set m http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" '
             '>/dev/null && ' + script)


def _iso(t):
    return datetime.fromisoformat(t.replace("Z", "+00:00")).timestamp()


def ck_batches(case, latest_only=False):
    """{query_dir: [(batch, offsets_sum, t_start, t_commit)]} of committed batches."""
    base = "m/gdelt-checkpoints/exp/%s/%s" % (RUN, case)
    files = {}
    for line in minio_sh("%s ls -r --json %s/" % (MC, base)).splitlines():
        try:
            o = json.loads(line)
        except ValueError:
            continue
        m = re.match(r"(.+)/(offsets|commits)/(\d+)$", o.get("key", ""))
        if m:
            files.setdefault(m.group(1), {}).setdefault(int(m.group(3)), {})[m.group(2)] = \
                _iso(o["lastModified"])
    want = []
    for q, bs in files.items():
        done = sorted(b for b, f in bs.items() if "offsets" in f and "commits" in f)
        want += [(q, b) for b in (done[-1:] if latest_only else done)]
    if not want:
        return {}
    out = minio_sh("; ".join('echo "@@%s %d"; %s cat %s/%s/offsets/%d; echo' % (q, b, MC, base, q, b)
                             for q, b in want))
    res, cur = {}, None
    for line in out.splitlines():
        if line.startswith("@@"):
            q, b = line[2:].rsplit(" ", 1)
            cur = (q, int(b), 0)
        elif line.startswith("{") and "batchWatermarkMs" not in line and cur:
            cur = (cur[0], cur[1], cur[2] + sum(sum(p.values()) for p in json.loads(line).values()))
            q, b, n = cur
            f = files[q][b]
            res.setdefault(q, []).append((b, n, f["offsets"], f["commits"]))
    return {q: sorted(v) for q, v in res.items()}


def ck_consumed(case):
    return sum(v[-1][1] for v in ck_batches(case, latest_only=True).values())


def ck_summary(case):
    """records consumed and busy time (first data batch start -> last data batch commit)."""
    rows, starts, ends = 0, [], []
    for v in ck_batches(case).values():
        prev = 0
        for b, n, t0, t1 in v:
            if n > prev:
                starts.append(t0)
                ends.append(t1)
            prev = n
        rows += v[-1][1] if v else 0
    busy = (max(ends) - min(starts)) if starts else 0
    return dict(rows=rows, busy_seconds=round(busy, 1),
                rows_per_s=round(rows / busy) if busy > 0 else None)


# ------------------------------------------------------------------ producer Jobs
def producer_job(name, prefix, kinds, start, end, extra):
    env = [{"name": "TOPIC_EVENTS", "value": topics(prefix)["export"]},
           {"name": "TOPIC_MENTIONS", "value": topics(prefix)["mentions"]},
           {"name": "TOPIC_GKG", "value": topics(prefix)["gkg"]},
           {"name": "MINIO_ACCESS_KEY", "valueFrom": {"secretKeyRef": {
               "name": "minio-credentials", "key": "MINIO_ROOT_USER"}}},
           {"name": "MINIO_SECRET_KEY", "valueFrom": {"secretKeyRef": {
               "name": "minio-credentials", "key": "MINIO_ROOT_PASSWORD"}}}]
    apply({"apiVersion": "batch/v1", "kind": "Job",
           "metadata": {"name": name, "namespace": NS, "labels": {"app": "exp-producer"}},
           "spec": {"backoffLimit": 0, "template": {
               "metadata": {"labels": {"app": "exp-producer"}},
               "spec": {"restartPolicy": "Never", "containers": [{
                   "name": "producer", "image": "gdelt-ingest:0.2.0", "imagePullPolicy": "IfNotPresent",
                   "args": ["gdelt_ingest.producer", "--start", start, "--end", end, "--kinds", kinds]
                           + extra,
                   "envFrom": [{"configMapRef": {"name": "ingest-env"}}], "env": env,
                   "resources": {"requests": {"cpu": "500m", "memory": "256Mi"}}}]}}}})


def job_done(name):
    s = k("get", "job", name, "-o", "jsonpath={.status.succeeded}/{.status.failed}", check=False)
    if s.startswith("1/"):
        return True
    if s.endswith("/1"):
        raise RuntimeError("producer %s failed: %s" % (name, k("logs", "job/" + name, "--tail=20",
                                                               check=False)))
    return False


def producer_stats(name):
    """sent/failed from the job log (failed = Kafka delivery errors)."""
    out = k("logs", "job/" + name, check=False)
    failed = [int(m) for m in re.findall(r"failed=(\d+)", out)]
    return {"failed": max(failed) if failed else 0, "done": "DONE sent=" in out}


def delete_jobs():
    """Stop producers now: orphan the pods, then kill them without a grace period (a deleted Job's
    pod would keep writing to Kafka for 30 s), and wait until they are gone."""
    k("delete", "job", "-l", "app=exp-producer", "--cascade=orphan", "--ignore-not-found", check=False)
    k("delete", "pod", "-l", "app=exp-producer", "--grace-period=0", "--force", "--ignore-not-found",
      check=False)
    for _ in range(60):
        if not k("get", "pods", "-l", "app=exp-producer", "-o", "name", check=False).strip():
            return
        time.sleep(2)


def preload(prefix, start, end, kinds):
    delete_topics(prefix)
    create_topics(prefix)
    name = "exp-prod-preload"
    delete_jobs()
    t0 = time.time()
    producer_job(name, prefix, kinds, start, end, ["--speedup", "0"])
    while not job_done(name):
        time.sleep(5)
    st = producer_stats(name)
    sent = end_offsets([topics(prefix)[kd] for kd in kinds.split(",")])
    delete_jobs()
    log("preloaded %s: %d records in %.0f s (failed=%d)" % (prefix, sent, time.time() - t0,
                                                            st["failed"]))
    return sent


# ------------------------------------------------------------------ Spark
class Spark:
    """One exp-spark driver Deployment running stream_gold.py (executors are pods)."""
    NAME = "exp-spark"

    def __init__(self, case, prefix, args, executors=2, max_offsets=None, sizing=SHARED_MEM,
                 request_cores="800m"):
        self.case, self.prefix, self.executors = case, prefix, executors
        extra = ("--conf spark.executor.memoryOverhead=%s "
                 "--conf spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage=true "
                 "--conf spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB=%d "
                 "--conf spark.executorEnv.MALLOC_ARENA_MAX=2 "
                 "--conf spark.sql.streaming.minBatchesToRetain=10" % (sizing["overhead"],
                                                                       sizing["rocks"]))
        env = [("TOPIC_EVENTS", topics(prefix)["export"]), ("TOPIC_MENTIONS", topics(prefix)["mentions"]),
               ("TOPIC_GKG", topics(prefix)["gkg"]),
               ("CHECKPOINT_ROOT", "s3a://gdelt-checkpoints/exp/%s/%s" % (RUN, case)),
               ("CLICKHOUSE_DB", DB), ("EXECUTORS", str(executors)),
               ("REPORT_EXECUTORS", str(executors)), ("EXECUTOR_MEMORY", sizing["mem"]),
               ("EXECUTOR_REQUEST_CORES", request_cores), ("SPARK_EXTRA_ARGS", extra)]
        if max_offsets:
            env.append(("MAX_OFFSETS_PER_TRIGGER", str(max_offsets)))
        env = [{"name": n, "value": v} for n, v in env]
        for n, path in (("POD_NAME", "metadata.name"), ("POD_IP", "status.podIP"),
                        ("POD_NAMESPACE", "metadata.namespace")):
            env.append({"name": n, "valueFrom": {"fieldRef": {"fieldPath": path}}})
        for n, s, key in (("S3_ACCESS_KEY", "minio-credentials", "MINIO_ROOT_USER"),
                          ("S3_SECRET_KEY", "minio-credentials", "MINIO_ROOT_PASSWORD"),
                          ("ICEBERG_JDBC_USER", "iceberg-catalog", "POSTGRES_USER"),
                          ("ICEBERG_JDBC_PASSWORD", "iceberg-catalog", "POSTGRES_PASSWORD"),
                          ("CLICKHOUSE_USER", "clickhouse-credentials", "user"),
                          ("CLICKHOUSE_PASSWORD", "clickhouse-credentials", "password")):
            env.append({"name": n, "valueFrom": {"secretKeyRef": {"name": s, "key": key}}})
        self.obj = {
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": self.NAME, "namespace": NS},
            "spec": {"replicas": 1, "strategy": {"type": "Recreate"},
                     "selector": {"matchLabels": {"app": self.NAME}},
                     "template": {"metadata": {"labels": {"app": self.NAME}}, "spec": {
                         "serviceAccountName": "spark", "containers": [{
                             "name": "driver", "image": "gdelt-spark:0.1.0",
                             "imagePullPolicy": "IfNotPresent",
                             "args": ["stream_gold.py", "--app-name", case, "--watermark", WATERMARK,
                                      "--trigger", TRIGGER] + args,
                             "envFrom": [{"configMapRef": {"name": "spark-env"}}], "env": env,
                             "resources": {"requests": {"cpu": "500m", "memory": "1536Mi"},
                                           "limits": {"memory": "2Gi"}}}]}}}}
        self.samples = []       # (t, exec_cpu_m, exec_mem_mi_max, node_cpu_m)
        self.lag = []           # (t, produced, consumed)
        self._stop = threading.Event()

    # pods
    def driver_pod(self):
        out = k("get", "pods", "-l", "app=" + self.NAME, "--field-selector=status.phase=Running",
                "-o", "jsonpath={.items[*].metadata.name}", check=False).split()
        return out[0] if out else None

    def executor_pods(self):
        lines = k("get", "pods", "--no-headers", "-o",
                  "custom-columns=N:.metadata.name,S:.status.phase,NODE:.spec.nodeName",
                  check=False).splitlines()
        return [l.split() for l in lines if re.match(r"%s-\S+-exec-\d+\s" % self.NAME, l)]

    def start(self, watch_topics):
        delete_spark()
        apply(self.obj)
        self._stop.clear()
        threading.Thread(target=self._sample, daemon=True).start()
        threading.Thread(target=self._sample_lag, args=(watch_topics,), daemon=True).start()

    def stop(self):
        self._stop.set()
        delete_spark()

    def _sample(self):
        while not self._stop.is_set():
            try:
                cpu, mem = 0, 0
                for line in k("top", "pods", "--no-headers", check=False).splitlines():
                    f = line.split()
                    if len(f) == 3 and f[0].startswith(self.NAME) and "-exec-" in f[0]:
                        cpu += int(f[1].rstrip("m"))
                        mem = max(mem, int(f[2].rstrip("Mi")))
                node = sum(int(l.split()[1].rstrip("m")) for l in
                           subprocess.run(["kubectl", "top", "nodes", "--no-headers"],
                                          capture_output=True, text=True).stdout.splitlines()
                           if len(l.split()) >= 2)
                self.samples.append((time.time(), cpu, mem, node))
            except (ValueError, RuntimeError):
                pass
            self._stop.wait(10)

    def _sample_lag(self, tlist):
        while not self._stop.is_set():
            try:
                produced = end_offsets(tlist)
                consumed = ck_consumed(self.case)
                self.lag.append((time.time(), produced, consumed))
            except (ValueError, RuntimeError, OSError):
                pass
            self._stop.wait(5)

    def resources(self, t_from=0, t_to=None):
        s = [x for x in self.samples if x[0] >= t_from and (t_to is None or x[0] <= t_to) and x[1] > 0]
        if not s:
            return {}
        return dict(exec_cpu_avg_cores=round(sum(x[1] for x in s) / len(s) / 1000, 2),
                    exec_cpu_peak_cores=round(max(x[1] for x in s) / 1000, 2),
                    exec_mem_peak_mib=max(x[2] for x in s),
                    cluster_cpu_avg_cores=round(sum(x[3] for x in s) / len(s) / 1000, 2))

    def wait_ready(self, n_queries, timeout=420):
        t0 = time.time()
        while time.time() - t0 < timeout:
            n = int(ch("SELECT uniqExact(query_name) FROM stream_progress WHERE app = '%s'"
                       % self.case) or 0)
            if n >= n_queries:
                return time.time() - t0
            st = k("get", "pods", "-l", "app=" + self.NAME, "-o",
                   "jsonpath={.items[*].status.containerStatuses[*].restartCount}", check=False)
            if any(int(x) > 1 for x in st.split()):
                raise RuntimeError("driver crash-looping: " + k("logs", "deploy/" + self.NAME,
                                                                "--tail=30", check=False))
            time.sleep(3)
        raise TimeoutError("spark not ready after %d s" % timeout)

    def wait_drained(self, expected_rows, timeout=2400):
        """Until the committed checkpoint offsets reach the topic end offsets (exact)."""
        t0 = time.time()
        while time.time() - t0 < timeout:
            n = ck_consumed(self.case)
            if n >= expected_rows:
                return time.time() - t0
            time.sleep(5)
        raise TimeoutError("not drained: %d of %d" % (n, expected_rows))


def delete_spark():
    k("delete", "deploy", Spark.NAME, "--ignore-not-found", "--wait=true", check=False)
    for _ in range(60):   # executors are owned by the driver pod and garbage-collected after it
        if Spark.NAME not in k("get", "pods", "--no-headers", "-o", "name", check=False):
            return
        time.sleep(3)


def progress_summary(case):
    return ch_rows(
        "SELECT count() AS batches, "
        "round(avg(trigger_execution_ms)) AS avg_batch_ms, "
        "round(quantile(0.95)(trigger_execution_ms)) AS p95_batch_ms, "
        "max(trigger_execution_ms) AS max_batch_ms, "
        "max(state_rows) AS max_state_rows, max(state_memory_bytes) AS max_state_bytes, "
        "sum(rows_dropped_by_watermark) AS dropped_by_watermark, "
        "max(state_rows) AS state_rows_max FROM stream_progress WHERE app = '%s'" % case)[0]


def freshness():
    return ch_rows("SELECT round(quantile(0.5)(dateDiff('millisecond', max_ingest_ts, updated_at))"
                   " / 1000, 2) AS fresh_p50_s, round(quantile(0.95)(dateDiff('millisecond', "
                   "max_ingest_ts, updated_at)) / 1000, 2) AS fresh_p95_s FROM gold_event_counts")[0]


def lag_stats(sp, t_from, t_to=None):
    pts = [(t, p - c) for t, p, c in sp.lag if t >= t_from and (t_to is None or t <= t_to)]
    return dict(kafka_lag_max=max((l for _, l in pts), default=None),
                kafka_lag_end=pts[-1][1] if pts else None)


def save(name, rows, extra=None):
    os.makedirs(RES, exist_ok=True)
    with open(os.path.join(RES, name + ".json"), "w") as f:
        json.dump(dict({"run": RUN, "rows": rows}, **(extra or {})), f, indent=1, default=str)
    keys = sorted({kk for r in rows for kk in r})
    with open(os.path.join(RES, name + ".csv"), "w", newline="") as f:
        w = csv.DictWriter(f, keys)
        w.writeheader()
        w.writerows(rows)
    log("saved", name, json.dumps(rows, default=str)[:600])


def expected_events(days):
    """Reference: valid unique events per day in production Silver (= Bronze, checked before)."""
    return {r["d"]: int(r["n"]) for r in ch_rows(
        "SELECT toString(toDate(event_time)) AS d, count() AS n FROM gdelt.silver_events FINAL "
        "WHERE toDate(event_time) IN (%s) GROUP BY d" % ",".join("'%s'" % d for d in days))}


def gold_check(expected):
    final = {r["d"]: int(r["n"]) for r in ch_rows(
        "SELECT toString(toDate(window_start)) AS d, sum(events) AS n FROM gold_event_counts FINAL "
        "WHERE window_size = '15m' GROUP BY d")}
    versions = {r["d"]: int(r["n"]) for r in ch_rows(
        "SELECT toString(toDate(window_start)) AS d, count() - uniqExact(window_start, country, "
        "event_root_code, quad_class) AS n FROM gold_event_counts WHERE window_size = '15m' GROUP BY d")}
    checks = [dict(day=d, expected=expected[d], gold=final.get(d, 0),
                   row_versions_collapsed=versions.get(d, 0)) for d in sorted(expected)]
    return all(c["expected"] == c["gold"] for c in checks), checks


def days(start, end):
    t0 = time.mktime(time.strptime(start, "%Y-%m-%d"))
    t1 = time.mktime(time.strptime(end, "%Y-%m-%d"))
    return [time.strftime("%Y-%m-%d", time.localtime(t0 + i * 86400))
            for i in range(round((t1 - t0) / 86400))]


# ------------------------------------------------------------------ pause / resume production
def pause():
    if os.path.exists(STATE):
        log("production already paused (%s)" % STATE)
        return
    reps = {d: int(k("get", "deploy", d, "-o", "jsonpath={.spec.replicas}")) for d in MAIN}
    json.dump(reps, open(STATE, "w"))
    for d in MAIN:
        k("scale", "deploy", d, "--replicas=0")
    for _ in range(100):
        pods = k("get", "pods", "--no-headers", "-o", "name", check=False)
        if not any(d in pods for d in MAIN):
            break
        time.sleep(3)
    log("paused production", reps)


def resume():
    if not os.path.exists(STATE):
        log("production was not paused by this script")
        return
    reps = json.load(open(STATE))
    for d in reversed(MAIN):   # Spark first, then the live producer
        k("scale", "deploy", d, "--replicas=%d" % reps[d])
        if d.startswith("spark"):
            k("rollout", "status", "deploy/" + d, "--timeout=300s", check=False)
    os.remove(STATE)
    log("resumed production", reps)


def cleanup_run(run=None):
    """Remove this run's Spark app, producers, topics and checkpoints (run="" = every exp run)."""
    run = RUN if run is None else run
    delete_spark()
    delete_jobs()
    delete_topics("exp" + run, regex=None if run else "exp[0-9]+\\..*")
    try:
        k("exec", "minio-0", "--", "sh", "-c",
          '/opt/bitnami/minio-client/bin/mc alias set m http://localhost:9000 "$MINIO_ROOT_USER" '
          '"$MINIO_ROOT_PASSWORD" >/dev/null && /opt/bitnami/minio-client/bin/mc rm -r --force '
          'm/gdelt-checkpoints/exp/%s >/dev/null' % run)
    except RuntimeError as e:
        log("checkpoint cleanup:", e)


# ------------------------------------------------------------------ experiments
def e1_throughput(a):
    rows, series = [], {}
    aggs = ["--aggs", "events,terms,sources", "--windows", "15m"]
    for rate in a.rates:
        case, prefix = "e1-%d" % rate, "exp%s.e1-%d" % (RUN, rate)
        truncate()
        create_topics(prefix)
        sp = Spark(case, prefix, aggs, executors=2)
        tl = list(topics(prefix).values())
        sp.start(tl)
        sp.wait_ready(3)
        t_start = time.time()
        for kind in KINDS:   # one producer per kind: rates add up, each topic stays in order
            producer_job("exp-prod-" + kind, prefix, kind, "2026-11-10", "2026-11-30",
                         ["--rate", str(round(rate * SHARE[kind]))])
        time.sleep(a.duration)
        failed = sum(producer_stats("exp-prod-" + kind)["failed"] for kind in KINDS)
        t_stop = time.time()
        delete_jobs()
        sent = end_offsets(tl)
        first = next((t for t, p, _ in sp.lag if p > 0), t_start)
        # offered rate = slope of the topic end offsets while the producers ran (pod start excluded)
        pts = [(t, p) for t, p, _ in sp.lag if first <= t <= t_stop]
        offered = ((pts[-1][1] - pts[0][1]) / (pts[-1][0] - pts[0][0])
                   if len(pts) > 1 and pts[-1][0] > pts[0][0] else sent / max(t_stop - first, 1))
        sp.wait_drained(sent)
        drained = next((t for t, p, c in sp.lag if t > t_stop and c >= sent), time.time())
        s = progress_summary(case)
        c = ck_summary(case)
        rows.append(dict(rate_target=rate, sent=sent, producer_failed=failed,
                         offered_rps=round(offered),
                         processed_rps=c["rows_per_s"], busy_seconds=c["busy_seconds"],
                         drain_after_stop_s=round(max(0.0, drained - t_stop), 1),
                         **s, **lag_stats(sp, first, t_stop), **freshness(),
                         **sp.resources(first, t_stop), executors=2))
        series[case] = [(round(t - first, 1), p - c) for t, p, c in sp.lag if t >= first]
        sp.stop()
        delete_topics(prefix)
    save("e1_throughput", rows, {"lag_series": series})


def e2_window(a):
    rows = []
    prefix = "exp%s.e2" % RUN
    sent = preload(prefix, "2026-11-24", "2026-11-25", "export,gkg")
    tl = [topics(prefix)["export"], topics(prefix)["gkg"]]
    cases = [("15m", "15m", []), ("1h", "1h", []), ("24h-all-types", "24h", ["--terms-24h-types", ""]),
             ("24h-themes", "24h", ["--terms-24h-types", "theme"])]
    for label, w, extra in cases:
        case = "e2-" + label
        truncate()
        sp = Spark(case, prefix, ["--aggs", "events,terms", "--windows", w] + extra, executors=2,
                   max_offsets=20000, sizing=GOLD_MEM)
        t0 = time.time()
        sp.start(tl)
        sp.wait_ready(2)
        t_ready = time.time()
        sp.wait_drained(sent)
        s = progress_summary(case)
        out = ch_rows("SELECT (SELECT count() FROM gold_term_counts) AS term_rows_written, "
                      "(SELECT count() FROM gold_term_counts FINAL) AS term_windows, "
                      "(SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = '%s' "
                      "AND table = 'gold_term_counts') AS term_bytes" % DB)[0]
        rows.append(dict(window=label, input_rows=sent, wall_s=round(time.time() - t0),
                         startup_s=round(t_ready - t0), **ck_summary(case), **s, **out, **freshness(),
                         **sp.resources(t_ready)))
        sp.stop()
    delete_topics(prefix)
    save("e2_window", rows)


def e3_scale(a):
    rows = []
    prefix = "exp%s.e3" % RUN
    sent = preload(prefix, "2026-11-24", "2026-11-25", "export,mentions,gkg")
    tl = list(topics(prefix).values())
    for n in a.executors:
        case = "e3-%dx" % n
        truncate()
        sp = Spark(case, prefix, ["--aggs", "events,terms,sources", "--windows", "15m"], executors=n,
                   max_offsets=100000, request_cores="1")
        sp.start(tl)
        sp.wait_ready(3)
        t_ready = time.time()
        nodes = sorted(p[2] for p in sp.executor_pods())
        sp.wait_drained(sent)
        s = progress_summary(case)
        rows.append(dict(executors=n, input_rows=sent, **ck_summary(case),
                         executor_nodes=" ".join(x.split(".")[0] for x in nodes), **s,
                         **sp.resources(t_ready)))
        sp.stop()
    base = float(rows[0]["busy_seconds"])
    for r in rows:
        r["speedup"] = round(base / max(float(r["busy_seconds"]), 1e-9), 2)
        r["efficiency"] = round(r["speedup"] / (r["executors"] / rows[0]["executors"]), 2)
    delete_topics(prefix)
    save("e3_scale", rows)


def wait_gold_complete(expected, quiet=90):
    total, last_change, last_val = sum(expected.values()), time.time(), -1
    while time.time() - last_change < quiet:
        v = int(ch("SELECT sum(events) FROM gold_event_counts FINAL WHERE window_size = '15m'") or 0)
        if v >= total:
            time.sleep(15)   # let late updates land
            return
        if v != last_val:
            last_val, last_change = v, time.time()
        time.sleep(5)


def first_batch_after(case, t):
    """First data batch (offsets advanced) planned after t and committed: (found, commit time, batch)."""
    best = None
    for v in ck_batches(case).values():
        prev = 0
        for b, n, t0, t1 in v:
            if n > prev and t0 >= t and (best is None or t1 < best[0]):
                best = (t1, b)
            prev = n
    return (True, best[0], best[1]) if best else (False, None, None)


def e4_fault(a):
    rows = []
    prefix = "exp%s.e4" % RUN
    start, end = "2026-11-23", "2026-11-25"
    if {"driver", "executor"} & set(a.faults):
        preload(prefix, start, end, "export,gkg")
    tl = [topics(prefix)["export"], topics(prefix)["gkg"]]
    for fault in a.faults:
        case = "e4-" + fault
        truncate()
        if fault == "broker":   # Kafka broker dies while the producer is writing
            bprefix = prefix + "-broker"
            delete_topics(bprefix)
            create_topics(bprefix)
            sp = Spark(case, bprefix, ["--aggs", "events,terms", "--windows", "15m"], executors=2)
            sp.start([topics(bprefix)["export"], topics(bprefix)["gkg"]])
            sp.wait_ready(2)
            expected = expected_events(days("2026-11-27", "2026-11-28"))
            producer_job("exp-prod-broker", bprefix, "export,gkg", "2026-11-27", "2026-11-28",
                         ["--rate", "2500"])
            time.sleep(30)
            leaders = kafka_sh("/opt/kafka/bin/kafka-topics.sh --bootstrap-server %s --describe "
                               "--topic '%s'" % (KAFKA, re.escape(topics(bprefix)["export"])))
            led = len(re.findall(r"Leader: 1\b", leaders))
            t_kill = time.time()
            k("delete", "pod", "kafka-1", "--grace-period=0", "--force", check=False)
            log("killed kafka-1 (leader of %d/6 events partitions)" % led)
            back = None
            while time.time() - t_kill < 600:
                ready = k("get", "pod", "kafka-1", "-o",
                          "jsonpath={.status.containerStatuses[0].ready}", check=False)
                if ready == "true":
                    back = time.time() - t_kill
                    break
                time.sleep(2)
            while not job_done("exp-prod-broker"):
                time.sleep(5)
            pst = producer_stats("exp-prod-broker")
            delete_jobs()
            sent = end_offsets([topics(bprefix)["export"], topics(bprefix)["gkg"]])
            sp.wait_drained(sent)
            wait_gold_complete(expected)
            exact, checks = gold_check(expected)
            s = progress_summary(case)
            rows.append(dict(fault="kill Kafka broker kafka-1 during produce",
                             partitions_led_by_killed_broker=led, broker_back_ready_s=round(back or -1, 1),
                             producer_failed_deliveries=pst["failed"], records_in_kafka=sent,
                             max_batch_ms=s["max_batch_ms"], p95_batch_ms=s["p95_batch_ms"],
                             dropped_by_watermark=s["dropped_by_watermark"], exact=exact,
                             checks=json.dumps(checks)))
            sp.stop()
            delete_topics(bprefix)
            continue

        expected = expected_events(days(start, end))
        sp = Spark(case, prefix, ["--aggs", "events,terms", "--windows", "15m"], executors=2,
                   max_offsets=15000)
        sp.start(tl)
        sp.wait_ready(2)
        time.sleep(40)
        before = ch_rows("SELECT max(batch_id) AS b FROM stream_progress "
                         "WHERE app = '%s' AND query_name = 'events_15m'" % case)[0]
        before["rows"] = ck_consumed(case)
        t_kill = time.time()
        if fault == "driver":
            victim = sp.driver_pod()
        else:
            victim = sorted(p[0] for p in sp.executor_pods() if p[1] == "Running")[0]
        k("delete", "pod", victim, "--grace-period=0", "--force", check=False)
        log("killed %s %s after batch %s" % (fault, victim, before["b"]))
        recovery, first_batch, replacement = None, None, None
        while time.time() - t_kill < 900:
            if fault == "executor" and replacement is None:
                new = [p for p in sp.executor_pods() if p[0] != victim and p[1] == "Running"]
                if len(new) >= sp.executors and any(p[0] > victim for p in new):
                    replacement = time.time() - t_kill
            ok, t_commit, b = first_batch_after(case, t_kill)
            if ok and recovery is None:
                recovery, first_batch = t_commit - t_kill, b
            if recovery is not None and (fault == "driver" or replacement is not None):
                break
            time.sleep(1)
        wait_gold_complete(expected)
        t_done = time.time()
        exact, checks = gold_check(expected)
        s = progress_summary(case)
        rows.append(dict(fault="kill %s pod (force)" % fault, victim=victim,
                         kill_after_batch=before["b"], rows_before_kill=before["rows"],
                         kill_to_first_batch_s=round(recovery, 1) if recovery else None,
                         first_batch_after_kill=first_batch,
                         replacement_executor_running_s=round(replacement, 1) if replacement else None,
                         kill_to_complete_s=round(t_done - t_kill, 1), max_batch_ms=s["max_batch_ms"],
                         p95_batch_ms=s["p95_batch_ms"], dropped_by_watermark=s["dropped_by_watermark"],
                         exact=exact, checks=json.dumps(checks)))
        sp.stop()
    delete_topics(prefix)
    save("e4_fault", rows)


EXPS = {"throughput": e1_throughput, "window": e2_window, "scale": e3_scale, "fault": e4_fault}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("names", nargs="+", help="all | resume | " + " | ".join(EXPS))
    ap.add_argument("--rates", default="1000,2000,4000,8000")
    ap.add_argument("--duration", type=int, default=90, help="E1 seconds of sustained input")
    ap.add_argument("--executors", default="1,2,4,6")
    ap.add_argument("--faults", default="driver,executor,broker")
    a = ap.parse_args()
    a.rates = [int(x) for x in a.rates.split(",")]
    a.executors = [int(x) for x in a.executors.split(",")]
    a.faults = a.faults.split(",")
    if a.names == ["resume"]:   # after a hard kill: remove every exp leftover, resume production
        cleanup_run(run="")
        resume()
        return
    # A background process started by a non-interactive shell ignores SIGINT; make SIGINT and
    # SIGTERM both raise, so the finally block below always cleans up and resumes production.
    def _stop(signum, _frame):
        raise KeyboardInterrupt("signal %d" % signum)
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)
    names = list(EXPS) if a.names == ["all"] else a.names
    log("run", RUN, names)
    setup_db()
    pause()
    try:
        for n in names:
            log("=== experiment", n)
            EXPS[n](a)
    finally:
        cleanup_run()
        resume()
    log("ALL DONE")


if __name__ == "__main__":
    main()
