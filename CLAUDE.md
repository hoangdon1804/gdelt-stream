# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is
Capstone project 2 ("Global News Event Stream Analytics with GDELT", Big Data Storage & Processing, HUST).
Pipeline: GDELT 2.0 → downloader → MinIO raw (Bronze) → producer → Kafka → Spark Structured Streaming →
Iceberg (Silver/Gold) + ClickHouse (serving) → Grafana. The graded deployment target is Kubernetes on
3 machines (`k8s/`, `infra/`); `dev/docker-compose.yml` is the single-machine dev/demo stack that
currently runs on the owner's laptop. Docs (`docs/*.md`) are written in Vietnamese; the Grafana UI is
English-only.

## Commands
```bash
# ingestion (Python 3.12 venv, already created at ingestion/.venv)
cd ingestion && python3 -m venv .venv && .venv/bin/pip install -e '.[dev]'
.venv/bin/pytest -q                                          # all tests
.venv/bin/pytest -q tests/test_schema.py::test_group_ready   # one test

# processing tests run inside the Spark image (build it first)
docker build -t gdelt-spark:0.1.0 processing && processing/run-tests.sh
docker run --rm -v "$PWD/processing/tests:/opt/gdelt/tests:ro" --entrypoint bash gdelt-spark:0.1.0 -c \
  'export PYTHONPATH=/opt/gdelt/jobs:/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip); cd /opt/gdelt/tests && python3 -m unittest test_transforms.T.test_parse_window'

# local stack (run from dev/)
docker compose up -d            # everything incl. live mode; Grafana http://localhost:3000
docker compose stop             # NEVER `down`: volumes are anonymous, `down` loses all data
docker compose build downloader && docker compose up -d --force-recreate downloader producer-live   # ingest image
docker compose build spark-silver && docker compose up -d --force-recreate spark-silver spark-gold  # spark image
curl -s -u default:changeme localhost:8123/ --data-binary "SELECT ..."   # ClickHouse

# dashboards are generated; edit the generator, never the JSON
python3 dashboard/build_dashboards.py && (cd dev && docker compose build grafana && docker compose up -d grafana)

# experiments (local stack; stop Spark services first to free RAM)
(cd dev && docker compose stop spark-silver spark-gold)
ingestion/.venv/bin/python experiments/run.py throughput|window|scale|fault|all && ingestion/.venv/bin/python experiments/plot.py

# Kubernetes
./scripts/build-image.sh user@node2 user@vm && ./scripts/deploy.sh      # real cluster (k3s)
./scripts/kind-test.sh up|down                                          # 3-node rehearsal on kind
```
ClickHouse schema lives in `serving/clickhouse/init.sql` (all statements idempotent). The container only runs
it on an empty data dir, so re-apply changes: locally
`docker exec -i dev-clickhouse-1 clickhouse-client --password changeme --multiquery < serving/clickhouse/init.sql`,
on K8s `scripts/clickhouse-apply-schema.sh`.

## Architecture (cross-file contracts)
- **Kafka message contract** (`ingestion/src/gdelt_ingest/schema.py`): flat JSON, every GDELT field kept as a
  string or null, plus `event_time` (ISO UTC, from DATEADDED / MentionTimeDate / DATE) and `ingest_ts`
  (epoch ms at produce time, used for end-to-end latency). Keys: GLOBALEVENTID (events, mentions),
  GKGRECORDID (gkg). GKG forwards only `GKG_KEEP` (10 of 27 columns). Topics: `gdelt.events|mentions|gkg`.
  `processing/jobs/gdelt_common.py` mirrors this in `FIELDS`/`_json_schema`; change both together.
- **Bronze** `s3://gdelt-raw/{export|mentions|gkg}/YYYY/MM/DD/<ts>.<kind>.*.zip` with object lock
  (GOVERNANCE): objects cannot be deleted/overwritten; writers check existence first.
- **Producer** (`producer.py`) replays Bronze grouped by 15-min timestamp across kinds (event-time order).
  `--follow` (live) keeps a checkpoint in `s3://gdelt-state/producer/<state-key>.json` = `last_ts` + set of
  published raw keys; a group is published when all kinds are present or 20 min after its first file landed
  in Bronze; files arriving later are sent as "late files". The downloader's `live` mode catches up since the
  newest raw file and re-scans the master-list tail (HTTP Range) for files GDELT publishes late — this
  happens routinely (404 for ~1 h), so don't treat it as an error.
- **Spark** (`processing/jobs/`): `gdelt_common.py` holds session config (Iceberg catalog `lake` = JDBC/Postgres +
  S3FileIO; s3a checkpoints; RocksDB state store), Silver transforms/quality rules/DDL, dedupe keys, the
  ClickHouse HTTP JSONEachRow sink (runs on executors, stdlib only) and the progress monitor that writes every
  micro-batch to `gdelt.stream_progress`. `stream_silver.py`: per kind one Iceberg query (exactly-once) + one
  ClickHouse query (at-least-once, made idempotent by ReplacingMergeTree). `stream_gold.py`: one query per
  (aggregate × window), update mode, ClickHouse `gold_*` ReplacingMergeTree(updated_at) — read with `FINAL`.
  `batch_gold.py`: exact 15m Gold in Iceberg + mean/std baselines pushed to ClickHouse, which feed the views
  `v_emerging_terms(ws, min_docs)` (the project's required "which topics rose most" function) and
  `v_country_bursts`.
- **Spark image entrypoint** `processing/submit.sh`: forwards `executor`/`driver` args to `/opt/entrypoint.sh`
  (Spark-on-K8s executor pods rely on it); job modules come from `PYTHONPATH` baked into the image — do not
  reintroduce `--py-files` (executors can't write to the workdir). On K8s the driver runs in-pod (client mode)
  and launches executor pods; scale with env `EXECUTORS`.
- **Checkpoints**: `CHECKPOINT_ROOT` in compose names the current checkpoint generation; `STARTING_OFFSETS`
  only applies to a brand-new checkpoint. Never run a second Spark driver on the same checkpoint (e.g. a
  standalone `docker run` next to the compose services). Recovery procedure after an outage, including how to
  start a new generation and reset the producer checkpoint: `docs/operations.md`.
- **K8s first deploy order**: `gdelt-live` ships with `replicas: 0`; backfill → replay → batch-gold, then scale it to 1
  (Spark reads Kafka from `earliest`, so live data first would make the watermark drop all history).
  `deploy.sh` preserves the current live replica count on re-deploys.
- **Bulk history load** (compose, done 2026-12-08 for 2026-09-09 → now): history older than the watermark is
  dropped, so wipe derived state first (ClickHouse tables, Iceberg catalog rows + warehouse, checkpoints, Kafka
  topics; keep Bronze), set the producer state just before the first day, start Spark and wait for all 9 queries,
  then replay `--speedup 0 --state-key live` in 2-day chunks, waiting until every query has committed the topic end
  offsets before the next chunk; start `producer-live` last. Do **not** use `MAX_OFFSETS_PER_TRIGGER` on a large
  backlog: partitions drift more than the 2 h watermark and Gold silently drops rows.
- **Watermarks**: Silver dedupe 6 h, Gold 2 h (GDELT late files). `experiments/run.py` pins 30 min to match the
  results reported in `docs/report.md`.

## Gotchas
- The Spark image has Python 3.8: no `X | Y` type hints or other 3.9+ syntax in `processing/jobs/`.
- All data is stored in UTC; dashboards display `Asia/Ho_Chi_Minh` (UTC+7).
- ClickHouse `min()/max()` over zero rows returns 0/epoch, not NULL — use `count()` to test for presence.
- Grafana tables: numeric columns need an explicit unit, otherwise Firefox shows "2.47-" (handled in the
  generator's table override).
- Laptop has 16 GB RAM: Spark containers are capped at 2.5 GB; running batch jobs or experiments next to the
  streaming services once froze the host. During bulk loads the Spark containers still get OOM-killed now and
  then; they resume from checkpoint (check `RestartCount`).
- Compose `spark-gold` runs only `--windows 15m`; K8s runs 15m, 1h, 24h.
- MinIO comes from `bitnamilegacy/minio:2025.5.24` (official image discontinued); on K8s the minio binary is
  started directly in distributed mode (3 pods × 2 drives).
- Local credentials: MinIO minioadmin/minioadmin, ClickHouse default/changeme, Grafana admin/admin,
  Postgres iceberg/iceberg. K8s secrets use `change-me-*` placeholders.
- Correctness check used throughout: per day, valid unique events counted from Bronze zips must equal
  ClickHouse Silver (`FINAL`) = Σ Gold 15m = Iceberg Silver.

## GCP deployment (graded cluster, since 2026-12-08)
- Project `gdelt-bigdata`, zone `asia-southeast1-b`, 3 × e2-standard-4 (4 vCPU / 16 GB / 80 GB pd-balanced),
  free-trial quota = 12 vCPU, so no bigger nodes. Disks: SSD_TOTAL_GB quota is 250 GB per region (pd-balanced
  counts as SSD), so gdelt-1 was grown to 90 GB (2026-12-08) and the quota is now full; pd-standard (HDD,
  quota 2048 GB) is still free. Online grow: `gcloud compute disks resize` + `growpart /dev/sda 1` + `resize2fs`. `infra/gcp-create-vms.sh [create|stop|start]`.
  gcloud lives in `~/google-cloud-sdk/bin` (default project/zone are set). Budget alert on the credit exists.
- k3s installed directly (not `infra/install-server.sh`): gdelt-1 = server (10.148.0.3), gdelt-2/3 = agents,
  internal VPC IPs. Node names are FQDNs `gdelt-N.asia-southeast1-b.c.gdelt-bigdata.internal`; ClickHouse is
  pinned to gdelt-1 (`gdelt/serving=true`). Single control plane, ClickHouse and Postgres = single points of failure.
- **Run VM commands yourself** via `gcloud compute ssh gdelt-1 --command '...'` (kubectl works there). The owner
  pastes whole multi-machine blocks into one terminal (k3s once got installed on the laptop, and its uninstall run on
  gdelt-1); give them only laptop commands, labelled per terminal.
- The deployed copy is `gdelt-1:~/gdelt-stream` (tarball, not git). It holds the real passwords in `k8s/*.yaml`
  (laptop repo keeps `change-me-*`); a copy is in `~/gdelt-secrets.txt` on the laptop. Edit cluster manifests in
  place on gdelt-1 (small python patches), mirror the non-secret change in the repo.
- Images: built on gdelt-1 (docker.io installed there) with `./scripts/build-image.sh gdelt-2 gdelt-3`; needs
  `gcloud compute ssh gdelt-1 --ssh-flag=-A` so gdelt-1 can ssh to the agents with the laptop key.
- Nothing is exposed publicly. Grafana: `gcloud compute ssh gdelt-1 -- -N -L 3000:gdelt-1:30300`.
  Two teammates have project Editor (IAM); only the owner is Owner and gets budget emails.
- History load: `scripts/replay-history.sh START END|today [CHUNK_DAYS] [--live]` (runs on gdelt-1 under
  `setsid nohup`, log `~/replay.log`): 7-day chunks, waits until `scripts/spark-lag.py` reports every query has
  committed the Kafka end offsets, stops on watermark drops or disk > 75 %, then scales `gdelt-live` to 1.
  Do not `pkill -f` a pattern that also appears in your own ssh command line (it kills the ssh session).
- Sizing learned during the bulk load (all OOM kills were cgroup kills of the executor JVM: RocksDB and other
  native memory outside the heap): shared executors 2g heap + 1536m overhead, RocksDB bounded 768 MB; spark-gold
  overrides to 3g + 3g (6 GiB pods), RocksDB 1024 MB, `MALLOC_ARENA_MAX=2`. `minBatchesToRetain=10` (default 100
  filled ~27 GiB of checkpoints with 24h-window state). Gold is the bottleneck. `terms_24h` state was ~48 M
  rows; since 2026-12-08 it keeps only themes (`--terms-24h-types`) and `v_emerging_terms` sums the 15m windows
  for 24h person/org (verified equal): ~3.7 M state rows, ClickHouse -4 GiB.
- `stream_progress.max_offsets_behind_latest` is always 0 (reads are "all available"); use `scripts/spark-lag.py`.
  The Grafana "Kafka lag" panel is therefore meaningless.
- Spark also reports idle triggers (no batch ran) carrying the id of the *next* batch; `monitor()` records one row
  per batch id, so it must skip them (`_ran_batch`: no `addBatch` time). Before the fix (2026-12-12) every live
  data batch between two GDELT updates was lost from `stream_progress` (num_input_rows ~0 from 2026-12-10 on).
- Grafana pod needs `enableServiceLinks: false`: the Service `clickhouse` injects `CLICKHOUSE_PORT=tcp://…`.
- VM stop/start: the images have no `/etc/hostname`, so k3s can start before the guest agent sets the FQDN and
  register a new node `gdelt-1` (happened on the first test, 2026-12-08): the FQDN node goes NotReady and pods with
  local-path PVs (clickhouse-0, kafka-0, minio-2) hang in Terminating. Fixed by `node-name: <FQDN>` in
  `/etc/rancher/k3s/config.yaml` on all 3 VMs (+ `kubectl delete node gdelt-1`). Second test: all 17 pods Running
  ~2.5 min after start, fresh Spark batches after ~5 min, no manual step.
  Executor pods of the previous boot can linger as `Unknown` next to the new ones (harmless); delete only
  `Unknown` pods named `*-exec-*`, once the cluster has settled.

### Status at handover (2026-12-08 ~21:20 VN, second session)
- History replay 10-09 → 12-08 DONE; `gdelt-live` running since 12:46 UTC. Its first catch-up re-sent 12-07
  13:00–23:45 as "late files" (fresh live state) → 1.3 M rows_dropped_by_watermark in stream_progress at
  12:48–12:50 UTC: duplicates, verified no hourly gap. Possible fix: seed the live state in replay-history.sh.
- batch-gold done (10-09 → 12-08, baseline 28 d): term_baseline 959 k, country_baseline 756 rows.
- spark-gold now EXECUTORS=2 (cluster + repo). terms_24h keeps themes only (`--terms-24h-types`).
- Dashboard: refresh 1m / 30s, faster `v_emerging_terms`, minmax indexes on inserted_at/updated_at.
- gdelt-1 disk grown to 90 GB (SSD quota full). HA decided against (user, 2026-12-08).
- **Experiments on K8s: `experiments/run_k8s.py` written, NOT yet run successfully in full.** Smoke test
  (E1 5k rec/s, 2 executors x 1 core) worked end to end: processed ~3.1k rec/s, executors CPU-bound, batches
  ~30 s (≈20 s fixed cost even for empty batches: RocksDB state + checkpoint upload to MinIO). Results of the
  smoke run: gdelt-1:~/gdelt-stream/experiments/results-k8s-smoke/. Fixes made since: count records from
  Spark checkpoint offsets (numInputRows reported 0 for a 15 k-row batch), kill producer pods without grace,
  SIGTERM/SIGINT handler (background shells ignore SIGINT). Next: on gdelt-1 run
  `cd ~/gdelt-stream && (setsid nohup python3 experiments/run_k8s.py all > ~/exp-all.log 2>&1 < /dev/null &)`
  (~1–1.5 h, pauses production and resumes it), stop with `kill -TERM $(pgrep -f "^python3 experiments/run_k8s.py")`,
  after a hard kill `python3 experiments/run_k8s.py resume`. Then scp results-k8s/ back, run
  `ingestion/.venv/bin/python experiments/plot.py results-k8s`, rewrite docs/report.md §6 with cluster numbers.
- Still to do: report/architecture refresh (Tailscale, 30-min watermarks, laptop numbers, data size), demo on
  the cluster (must use live data: replaying old days after live started is dropped by the watermark).
- Uncommitted (whole day): stream_gold.py + test, init.sql, build_dashboards.py + JSON, k8s yaml edits,
  run_k8s.py, plot.py, docs, infra/gcp-create-vms.sh, scripts/replay-history.sh, scripts/spark-lag.py.
