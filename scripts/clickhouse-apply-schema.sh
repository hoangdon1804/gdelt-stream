#!/usr/bin/env bash
# (Re)apply serving/clickhouse/init.sql to the ClickHouse pod. Idempotent.
set -euo pipefail
cd "$(dirname "$0")/.."
PW=$(kubectl -n gdelt get secret clickhouse-credentials -o jsonpath='{.data.password}' | base64 -d)
kubectl -n gdelt exec -i clickhouse-0 -- clickhouse-client --password "$PW" --multiquery < serving/clickhouse/init.sql
echo "schema applied"
