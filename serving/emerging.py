#!/usr/bin/env python3
"""Answer the required question: which topics increased most strongly in the
latest window relative to historical behaviour? (stdlib only)

  python serving/emerging.py --window 1h --top 20 [--type theme|person|org] [--min-docs 5]
  python serving/emerging.py --bursts --window 15m --z 4     # country bursts

Env: CLICKHOUSE_URL (default http://localhost:8123), CLICKHOUSE_USER, CLICKHOUSE_PASSWORD
(on the cluster: kubectl -n gdelt port-forward svc/clickhouse 8123).
"""
import argparse
import os
import urllib.parse
import urllib.request


def query(sql, params):
    qs = {"query": sql, "default_format": "PrettyCompactMonoBlock"}
    qs.update({"param_" + k: str(v) for k, v in params.items()})
    req = urllib.request.Request(
        os.environ.get("CLICKHOUSE_URL", "http://localhost:8123") + "/?" + urllib.parse.urlencode(qs))
    req.add_header("X-ClickHouse-User", os.environ.get("CLICKHOUSE_USER", "default"))
    req.add_header("X-ClickHouse-Key", os.environ.get("CLICKHOUSE_PASSWORD", ""))
    with urllib.request.urlopen(req, timeout=60) as r:
        return r.read().decode()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--window", default="1h", help="15m | 1h | 24h")
    ap.add_argument("--top", type=int, default=20)
    ap.add_argument("--type", choices=["theme", "person", "org"])
    ap.add_argument("--min-docs", type=int, default=5)
    ap.add_argument("--bursts", action="store_true")
    ap.add_argument("--z", type=float, default=4.0)
    a = ap.parse_args()
    if a.bursts:
        print(query(
            "SELECT window_start, country, events, round(baseline_mean, 1) AS baseline, "
            "round(z_score, 1) AS z_score_r FROM gdelt.v_country_bursts(ws={ws:String}, z={z:Float64}) "
            "WHERE is_burst ORDER BY window_start DESC, z_score DESC LIMIT {top:UInt32}",
            {"ws": a.window, "z": a.z, "top": a.top}))
        return
    where = "WHERE term_type = {t:String}" if a.type else ""
    params = {"ws": a.window, "md": a.min_docs, "top": a.top}
    if a.type:
        params["t"] = a.type
    print(query(
        "SELECT window_start, term_type, term, docs, round(baseline_mean, 2) AS baseline, "
        "round(z_score, 1) AS z_score_r, round(growth_ratio, 1) AS ratio "
        "FROM gdelt.v_emerging_terms(ws={ws:String}, min_docs={md:UInt32}) " + where +
        " LIMIT {top:UInt32}", params))


if __name__ == "__main__":
    main()
