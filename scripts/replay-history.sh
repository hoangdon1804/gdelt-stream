#!/usr/bin/env bash
# First-load of history on K8s (docs/cluster-setup.md steps 6 + 8), run on the k3s server:
# replays Bronze into Kafka in chunks with --speedup 0 and, between chunks, waits until every Spark
# query has committed the topic end offsets (scripts/spark-lag.py). Re-run with START = the first
# chunk not yet applied to resume after an interruption.
# With END=today the end day is re-evaluated (UTC) before every chunk, and with --live the live
# producer is started right after the last chunk, so no day is lost or replayed twice across midnight.
#
# Usage: ./scripts/replay-history.sh START END|today [CHUNK_DAYS=7] [--live]
#   e.g. ./scripts/replay-history.sh 2026-10-09 today 7 --live
set -euo pipefail
cd "$(dirname "$0")/.."
NS=gdelt
LIVE=0; ARGS=()
for a in "$@"; do [[ $a == --live ]] && LIVE=1 || ARGS+=("$a"); done
START=${ARGS[0]:?START}; END_ARG=${ARGS[1]:?END or today}; CHUNK=${ARGS[2]:-7}
MAX_DISK_PCT=${MAX_DISK_PCT:-75}

log() { echo "$(date -u +%FT%TZ) $*"; }
k() { kubectl -n "$NS" "$@"; }
ch() { k exec clickhouse-0 -- sh -c 'clickhouse-client --password "$CLICKHOUSE_PASSWORD" -q "$0"' "$1"; }
end_day() { [[ $END_ARG == today ]] && date -u +%F || echo "$END_ARG"; }

# Live data in Kafka before history moves the watermark forward and drops all history.
[[ $(k get deploy gdelt-live -o jsonpath='{.spec.replicas}') == 0 ]] || { log "gdelt-live is running: stop"; exit 1; }
if k get job gdelt-backfill >/dev/null 2>&1; then
  [[ $(k get job gdelt-backfill -o jsonpath='{.status.succeeded}') == 1 ]] || { log "backfill not finished"; exit 1; }
fi

# Every query has committed the Kafka end offsets (scripts/spark-lag.py reads the checkpoints), and no
# rows were dropped by the watermark. The progress metric max_offsets_behind_latest cannot be used: with
# "all available" reads it is always 0.
caught_up() {
  local dropped
  dropped=$(ch "SELECT sum(rows_dropped_by_watermark) FROM gdelt.stream_progress")
  (( dropped == 0 )) || { log "rows dropped by watermark: $dropped, see docs/operations.md"; exit 1; }
  local out; out=$(python3 scripts/spark-lag.py) && { log "  spark caught up"; return 0; }
  log "  $(tail -1 <<<"$out")"; return 1
}

wait_replay_job() {
  local s
  while :; do
    s=$(k get job gdelt-replay -o jsonpath='{.status.succeeded}/{.status.failed}' 2>/dev/null) || return 0
    [[ $s == 1/* ]] && { log "  producer done: $(k logs job/gdelt-replay --tail=1)"; return 0; }
    [[ $s == */1 ]] && { log "replay job failed"; k logs job/gdelt-replay --tail=30; exit 1; }
    sleep 30
  done
}

check_disk() {
  local p pct
  for p in kafka-0 kafka-1 kafka-2; do
    pct=$(k exec "$p" -- df --output=pcent /var/lib/kafka/data | tail -1 | tr -dc 0-9)
    log "  $p disk ${pct}%"
    (( pct < MAX_DISK_PCT )) || { log "kafka disk above ${MAX_DISK_PCT}%: stop"; exit 1; }
  done
}

# Resuming after an interrupted run: let a running chunk finish and Spark drain it first.
wait_replay_job
until caught_up; do sleep 120; done

d=$START
while [[ $d < $(end_day) ]]; do
  e=$(date -u -d "$d + $CHUNK days" +%F); [[ $e > $(end_day) ]] && e=$(end_day)
  log "chunk $d -> $e"
  k delete job gdelt-replay --ignore-not-found --wait=true >/dev/null
  manifest=$(sed -E "s/\"--start\", \"[0-9-]+\", \"--end\", \"[0-9-]+\", \"--speedup\", \"[0-9.]+\"/\"--start\", \"$d\", \"--end\", \"$e\", \"--speedup\", \"0\"/" k8s/jobs/replay.yaml)
  grep -q "\"--start\", \"$d\", \"--end\", \"$e\", \"--speedup\", \"0\"" <<<"$manifest" || { log "could not set dates in replay.yaml"; exit 1; }
  kubectl apply -f - <<<"$manifest" >/dev/null
  wait_replay_job
  sleep 30
  until caught_up; do sleep 120; done
  check_disk
  d=$e
done
log "history replayed up to $(end_day) (exclusive)"
if (( LIVE )); then
  k scale deploy/gdelt-live --replicas=1
  log "gdelt-live started (--start today = $(date -u +%F))"
fi
