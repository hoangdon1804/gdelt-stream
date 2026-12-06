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
- **Watermarks**: Silver dedupe 6 h, Gold 2 h (GDELT late files). `experiments/run.py` pins 30 min to match the
  results reported in `docs/report.md`.

## Gotchas
- The Spark image has Python 3.8: no `X | Y` type hints or other 3.9+ syntax in `processing/jobs/`.
- All data is stored in UTC; dashboards display `Asia/Ho_Chi_Minh` (UTC+7).
- ClickHouse `min()/max()` over zero rows returns 0/epoch, not NULL — use `count()` to test for presence.
- Grafana tables: numeric columns need an explicit unit, otherwise Firefox shows "2.47-" (handled in the
  generator's table override).
- Laptop has 16 GB RAM: Spark containers are capped at 2.5 GB; running batch jobs or experiments next to the
  streaming services once froze the host.
- MinIO comes from `bitnamilegacy/minio:2025.5.24` (official image discontinued); on K8s the minio binary is
  started directly in distributed mode (3 pods × 2 drives).
- Local credentials: MinIO minioadmin/minioadmin, ClickHouse default/changeme, Grafana admin/admin,
  Postgres iceberg/iceberg. K8s secrets use `change-me-*` placeholders.
- Correctness check used throughout: per day, valid unique events counted from Bronze zips must equal
  ClickHouse Silver (`FINAL`) = Σ Gold 15m = Iceberg Silver.
