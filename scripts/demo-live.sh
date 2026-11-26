#!/usr/bin/env bash
# Live demo on the local docker-compose stack: an emerging event appears on the
# dashboard while news is replayed.
#   1. starts Spark silver + gold (15m) if not running
#   2. downloads the newest GDELT day (default: today UTC) into MinIO
#   3. replays it into Kafka at SPEEDUP x (default 300: 15 min of news every 3 s)
# Watch http://localhost:3000 (dashboard "GDELT – Global News Analytics", time range "Last 24 hours").
set -euo pipefail
cd "$(dirname "$0")/.."
DAY=${DAY:-$(date -u +%F)}; NEXT=$(date -u -d "$DAY + 1 day" +%F); SPEEDUP=${SPEEDUP:-300}
PY=ingestion/.venv/bin/python
[[ -x $PY ]] || { python3 -m venv ingestion/.venv && $PY -m pip install -q -e ingestion; }
# idempotent bootstrap: topics + buckets
for t in gdelt.events gdelt.mentions gdelt.gkg; do
  docker exec dev-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$t" --partitions 6 >/dev/null
done
docker exec dev-minio-1 bash -c 'export HOME=/tmp; mc alias set m http://localhost:9000 minioadmin minioadmin >/dev/null; mc mb --ignore-existing m/gdelt-warehouse m/gdelt-checkpoints >/dev/null'
docker image inspect gdelt-spark:0.1.0 >/dev/null 2>&1 || docker build -t gdelt-spark:0.1.0 processing
for job in silver gold; do
  if ! docker ps --format '{{.Names}}' | grep -qx "gdelt-$job"; then
    docker rm -f "gdelt-$job" >/dev/null 2>&1 || true
    args=(stream_silver.py); [[ $job == gold ]] && args=(stream_gold.py --windows 15m)
    docker run -d --memory 2500m --name "gdelt-$job" --network dev_default \
      --env-file dev/spark.env gdelt-spark:0.1.0 "${args[@]}" >/dev/null
    echo "started gdelt-$job"
  fi
done
(cd ingestion && ../$PY -m gdelt_ingest.downloader backfill --start "$DAY" --end "$NEXT" --workers 8)
echo "replaying $DAY at ${SPEEDUP}x ... open http://localhost:3000"
(cd ingestion && ../$PY -m gdelt_ingest.producer --start "$DAY" --end "$NEXT" --speedup "$SPEEDUP")
echo "done. Refresh baselines afterwards (optional):"
echo "  docker run --rm --memory 2500m --network dev_default --env-file dev/spark.env gdelt-spark:0.1.0 \\"
echo "    batch_gold.py --start <first day> --end $NEXT --baseline-days 2"
