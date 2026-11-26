#!/usr/bin/env bash
# Replay demo on the local docker-compose stack: an emerging event appears on the
# dashboard while a whole GDELT day is replayed fast. (For continuous live data the
# compose services `downloader` + `producer-live` already run; this script is for a
# fast, repeatable demo of one day.)
#   1. makes sure the compose stack (Spark silver + gold, Grafana) is up
#   2. downloads the newest GDELT day (default: today UTC) into MinIO
#   3. replays it into Kafka at SPEEDUP x (default 300: 15 min of news every 3 s)
# Watch http://localhost:3000 (dashboard "GDELT – Global News Analytics", time range "Last 24 hours").
set -euo pipefail
cd "$(dirname "$0")/.."
DAY=${DAY:-$(date -u +%F)}; NEXT=$(date -u -d "$DAY + 1 day" +%F); SPEEDUP=${SPEEDUP:-300}
PY=ingestion/.venv/bin/python
[[ -x $PY ]] || { python3 -m venv ingestion/.venv && $PY -m pip install -q -e ingestion; }
# the compose stack bootstraps topics/buckets and runs Spark silver + gold (same checkpoints;
# never start a second Spark driver for them outside compose)
docker compose -f dev/docker-compose.yml up -d kafka-init minio-init spark-silver spark-gold grafana
(cd ingestion && ../$PY -m gdelt_ingest.downloader backfill --start "$DAY" --end "$NEXT" --workers 8)
echo "replaying $DAY at ${SPEEDUP}x ... open http://localhost:3000"
(cd ingestion && ../$PY -m gdelt_ingest.producer --start "$DAY" --end "$NEXT" --speedup "$SPEEDUP")
echo "done. Refresh baselines afterwards (optional):"
echo "  docker run --rm --memory 2500m --network dev_default --env-file dev/spark.env gdelt-spark:0.1.0 \\"
echo "    batch_gold.py --start <first day> --end $NEXT --baseline-days 2"
