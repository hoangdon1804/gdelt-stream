#!/usr/bin/env python3
"""Generate the Grafana dashboards (JSON) from compact panel definitions.

  python3 dashboard/build_dashboards.py      # writes dashboard/dashboards/*.json

Two dashboards:
  gdelt-analytics : news analytics (events, geography, emerging topics, bursts, media)
  gdelt-pipeline  : streaming pipeline health (throughput, batch time, lag, state, latency)
"""
import json
import os

DS = {"type": "grafana-clickhouse-datasource", "uid": "clickhouse"}
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dashboards")
# Display timezone (data is stored in UTC; Grafana converts for display).
TZ = "Asia/Ho_Chi_Minh"
# Query result format of the ClickHouse plugin: 0 = time series, 1 = table.
TS, TABLE = 0, 1

QUAD = ("multiIf(quad_class = 1, '1 Verbal cooperation', quad_class = 2, '2 Material cooperation', "
        "quad_class = 3, '3 Verbal conflict', '4 Material conflict')")
CAMEO = ("transform(event_root_code, ['01','02','03','04','05','06','07','08','09','10','11','12',"
         "'13','14','15','16','17','18','19','20'], ['01 Public statement','02 Appeal',"
         "'03 Intent to cooperate','04 Consult','05 Diplomatic cooperation','06 Material cooperation',"
         "'07 Provide aid','08 Yield','09 Investigate','10 Demand','11 Disapprove','12 Reject',"
         "'13 Threaten','14 Protest','15 Exhibit force','16 Reduce relations','17 Coerce',"
         "'18 Assault','19 Fight','20 Mass violence'], event_root_code)")
TERM_FILTER = "term_type IN (${term_type:singlequote})"


class Board:
    def __init__(self, gap_ms=300000):
        # time-series lines break across gaps longer than gap_ms
        self.panels, self.y, self.x, self.row_h, self.next_id = [], 0, 0, 0, 1
        self.gap_ms = gap_ms

    def row(self, title):
        self._newline()
        self.panels.append({"type": "row", "title": title, "id": self._id(), "collapsed": False,
                            "gridPos": {"h": 1, "w": 24, "x": 0, "y": self.y}, "panels": []})
        self.y += 1

    def panel(self, ptype, title, sql, w=12, h=8, fmt=TABLE, desc="", label=None, **extra):
        if self.x + w > 24:
            self._newline()
        p = {"type": ptype, "title": title, "id": self._id(), "datasource": DS,
             "description": desc,
             "gridPos": {"h": h, "w": w, "x": self.x, "y": self.y},
             "targets": [{"refId": "A", "datasource": DS, "editorType": "sql", "format": fmt,
                          "queryType": "table" if fmt == TABLE else "timeseries",
                          "rawSql": " ".join(sql.split())}]}
        p.update(extra)
        if ptype == "table":
            # Grafana right-aligns unit-less numbers with CSS direction:rtl, which Firefox
            # renders as "2.47-". An explicit unit avoids that code path.
            fc = p.setdefault("fieldConfig", {"defaults": {}, "overrides": []})
            fc["overrides"].insert(0, {"matcher": {"id": "byType", "options": "number"},
                                       "properties": [{"id": "unit", "value": "none"}]})
        if ptype == "timeseries":  # break lines across gaps instead of joining them
            fc = p.setdefault("fieldConfig", {"defaults": {}, "overrides": []})
            fc["defaults"].setdefault("custom", {}).setdefault("insertNulls", self.gap_ms)
        if label:  # long->wide series: name each series by its label value only
            fc = p.setdefault("fieldConfig", {"defaults": {}, "overrides": []})
            fc["defaults"]["displayName"] = "${__field.labels.%s}" % label
        self.panels.append(p)
        self.x += w
        self.row_h = max(self.row_h, h)

    def _newline(self):
        if self.x:
            self.y += self.row_h
        self.x, self.row_h = 0, 0

    def _id(self):
        self.next_id += 1
        return self.next_id - 1


def custom_var(name, label, values, default, multi=False, include_all=False):
    opts = [{"text": v, "value": v, "selected": v == default} for v in values]
    cur = ({"text": ["All"], "value": ["$__all"]} if include_all
           else {"text": default, "value": default})
    return {"type": "custom", "name": name, "label": label, "query": ",".join(values),
            "options": opts, "current": cur, "multi": multi, "includeAll": include_all,
            "hide": 0}


def dashboard(uid, title, board, time_from, variables=(), refresh="10s", desc=""):
    return {"uid": uid, "title": title, "description": desc, "tags": ["gdelt"],
            "timezone": TZ, "schemaVersion": 39, "version": 1, "editable": True,
            "refresh": refresh, "time": {"from": time_from, "to": "now"},
            "templating": {"list": list(variables)}, "panels": board.panels,
            "links": [{"title": "Dashboards", "type": "dashboards", "tags": ["gdelt"],
                       "asDropdown": False}]}


def color_thresholds(*steps):
    return {"mode": "absolute",
            "steps": [{"color": c, "value": v} for v, c in steps]}


# ---------------------------------------------------------------------------
def analytics():
    b = Board(gap_ms=1800000)  # 15-min buckets: break only on gaps > 30 min
    b.row("Overview (selected time range · Vietnam time, UTC+7)")
    stat = {"options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "/.*/"},
                        "colorMode": "value", "graphMode": "none", "textMode": "value"}}
    blue = {"fieldConfig": {"defaults": {"color": {"mode": "fixed", "fixedColor": "#5794F2"}},
                            "overrides": []}}
    b.panel("stat", "Events",
            "SELECT count() FROM gdelt.silver_events FINAL WHERE $__timeFilter(event_time)",
            w=5, h=4, **stat, **blue)
    b.panel("stat", "Articles (GKG)",
            "SELECT count() FROM gdelt.silver_gkg FINAL WHERE $__timeFilter(event_time)",
            w=5, h=4, **stat, **blue)
    b.panel("stat", "Mentions",
            "SELECT count() FROM gdelt.silver_mentions FINAL WHERE $__timeFilter(event_time)",
            w=5, h=4, **stat, **blue)
    b.panel("stat", "Latest event time",
            "SELECT toUnixTimestamp(max(event_time)) * 1000 AS newest FROM gdelt.silver_events",
            w=5, h=4, desc="15-minute timestamp (DATEADDED) of the newest GDELT file in the system. GDELT stamps "
                           "each file with the end of its 15-minute slot and publishes it ~10-15 minutes "
                           "early, so this can be up to ~15 minutes AHEAD of the wall clock.",
            options=dict(stat["options"]),
            fieldConfig={"defaults": {"unit": "dateTimeAsIso",
                                      "color": {"mode": "fixed", "fixedColor": "#5794F2"}},
                         "overrides": []})
    b.panel("stat", "Latency p95 (last 15 min)",
            "SELECT quantile(0.95)(dateDiff('millisecond', ingest_ts, inserted_at)) / 1000 AS p95 "
            "FROM gdelt.silver_events WHERE inserted_at > now() - INTERVAL 15 MINUTE",
            w=4, h=4, desc="95th percentile of producer send (ingest_ts) → record visible in ClickHouse. "
                           "Empty when no new data arrived in the last 15 minutes.",
            fieldConfig={"defaults": {"unit": "s", "decimals": 1,
                                      "thresholds": color_thresholds((None, "green"), (30, "orange"),
                                                                     (120, "red"))},
                         "overrides": []}, **stat)

    b.row("Events over time")
    ts_stacked = {"fieldConfig": {"defaults": {"custom": {"stacking": {"mode": "normal"},
                                                          "fillOpacity": 60, "lineWidth": 1,
                                                          "drawStyle": "bars"}},
                                  "overrides": []}}
    b.panel("timeseries", "Events per 15 min by QuadClass",
            f"SELECT window_start AS time, {QUAD} AS quad, sum(events) AS events "
            "FROM gdelt.gold_event_counts FINAL WHERE window_size = '15m' "
            "AND $__timeFilter(window_start) GROUP BY time, quad ORDER BY time",
            fmt=TS, label="quad", **ts_stacked)
    b.panel("timeseries", "Top 6 countries (per 15 min)",
            "SELECT window_start AS time, country, sum(events) AS events "
            "FROM gdelt.gold_event_counts FINAL WHERE window_size = '15m' "
            "AND $__timeFilter(window_start) AND country IN ("
            "  SELECT country FROM gdelt.gold_event_counts FINAL WHERE window_size = '15m' "
            "  AND $__timeFilter(window_start) AND country != '' "
            "  GROUP BY country ORDER BY sum(events) DESC LIMIT 6) "
            "GROUP BY time, country ORDER BY time", fmt=TS, label="country",
            desc="GDELT FIPS 10-4 country codes (VM = Vietnam, US = United States, UK = United Kingdom, CH = China...)")

    b.row("Geography")
    b.panel("geomap", "Event density (ActionGeo)",
            "SELECT round(action_lat, 1) AS latitude, round(action_lon, 1) AS longitude, "
            "count() AS events, any(action_fullname) AS place FROM gdelt.silver_events "
            "WHERE $__timeFilter(event_time) AND action_lat IS NOT NULL "
            "GROUP BY latitude, longitude ORDER BY events DESC LIMIT 3000",
            w=16, h=12,
            options={"view": {"id": "zero", "lat": 20, "lon": 10, "zoom": 1.4},
                     "controls": {"showZoom": True, "mouseWheelZoom": True},
                     "basemap": {"type": "osm-standard", "name": "OpenStreetMap"},
                     "layers": [{"type": "heatmap", "name": "Events",
                                 "location": {"mode": "coords", "latitude": "latitude",
                                              "longitude": "longitude"},
                                 "config": {"weight": {"field": "events", "fixed": 1, "min": 0,
                                                       "max": 1},
                                            "blur": 10, "radius": 9}}]})
    b.panel("table", "Top countries",
            "SELECT country, sum(events) AS events, round(avg(avg_tone), 2) AS tone, "
            "round(avg(avg_goldstein), 2) AS goldstein FROM gdelt.gold_event_counts FINAL "
            "WHERE window_size = '15m' AND $__timeFilter(window_start) AND country != '' "
            "GROUP BY country ORDER BY events DESC LIMIT 25", w=8, h=12)

    b.row("Emerging topics & bursts (vs historical baseline)")
    zcol = {"fieldConfig": {"defaults": {}, "overrides": [
        {"matcher": {"id": "byName", "options": "z"},
         "properties": [{"id": "custom.cellOptions", "value": {"type": "color-background"}},
                        {"id": "thresholds", "value": color_thresholds(
                            (None, "transparent"), (3, "yellow"), (6, "orange"), (10, "red"))}]}]}}
    b.panel("table", "Fastest-rising topics — latest complete ${window} window",
            "SELECT term_type AS type, term, docs, round(baseline_mean, 2) AS baseline, "
            "round(z_score, 1) AS z, round(growth_ratio, 1) AS ratio "
            "FROM gdelt.v_emerging_terms(ws = '${window}', min_docs = ${min_docs}) "
            f"WHERE {TERM_FILTER} LIMIT 30",
            w=12, h=12,
            desc="z = (docs − mean) / sqrt(std² + 1) against the baseline for the same window size "
                 "(batch_gold). baseline = 0 means a newly appearing term.", **zcol)
    b.panel("table", "Country bursts (z ≥ 4)",
            "SELECT window_start, country, events, round(baseline_mean, 1) AS baseline, "
            "round(z_score, 1) AS z FROM gdelt.v_country_bursts(ws = '${window}', z = 4) "
            "WHERE is_burst AND $__timeFilter(window_start) "
            "ORDER BY window_start DESC, z_score DESC LIMIT 50", w=12, h=12, **zcol)
    b.panel("timeseries", "Top 6 emerging topics over time (docs per 15 min)",
            "SELECT window_start AS time, term, docs FROM gdelt.gold_term_counts FINAL "
            "WHERE window_size = '15m' AND $__timeFilter(window_start) AND (term_type, term) IN ("
            "  SELECT term_type, term FROM gdelt.v_emerging_terms(ws = '${window}', "
            f"  min_docs = ${{min_docs}}) WHERE {TERM_FILTER} LIMIT 6) ORDER BY time",
            w=24, h=9, fmt=TS, label="term")

    b.row("Event categories & media")
    b.panel("barchart", "Event categories (CAMEO root)",
            f"SELECT {CAMEO} AS category, sum(events) AS events FROM gdelt.gold_event_counts FINAL "
            "WHERE window_size = '15m' AND $__timeFilter(window_start) "
            "GROUP BY category ORDER BY category",
            w=8, h=11, options={"orientation": "horizontal", "showValue": "never",
                                "xTickLabelMaxLength": 30, "legend": {"showLegend": False}})
    b.panel("table", "Top themes",
            "SELECT term AS theme, sum(docs) AS docs, round(avg(avg_tone), 2) AS tone "
            "FROM gdelt.gold_term_counts FINAL WHERE window_size = '15m' AND term_type = 'theme' "
            "AND $__timeFilter(window_start) GROUP BY term ORDER BY docs DESC LIMIT 25", w=8, h=11)
    b.panel("table", "Top news sources (media attention)",
            "SELECT source, sum(mentions) AS mentions, sum(events) AS events, "
            "round(avg(avg_doc_tone), 2) AS tone FROM gdelt.gold_source_counts FINAL "
            "WHERE window_size = '15m' AND $__timeFilter(window_start) "
            "GROUP BY source ORDER BY mentions DESC LIMIT 25", w=8, h=11)

    variables = [
        custom_var("window", "Window", ["15m", "1h", "24h"], "15m"),
        custom_var("min_docs", "Min docs", ["3", "5", "10", "20"], "5"),
        custom_var("term_type", "Term type", ["theme", "person", "org"], None, multi=True,
                   include_all=True),
    ]
    # GDELT publishes every 15 minutes: refreshing every 10 s only re-ran ~18 queries that
    # returned the same rows and, under load, piled up faster than ClickHouse finished them.
    return dashboard("gdelt-analytics", "GDELT – Global News Analytics", b, "now-3d", variables,
                     refresh="1m", desc="Near-real-time global news analytics from GDELT 2.0")


def pipeline():
    b = Board()
    q = "FROM gdelt.stream_progress WHERE $__timeFilter(ts)"
    b.row("Throughput (per micro-batch, wall-clock time)")
    b.panel("timeseries", "Processed rows/s by query",
            f"SELECT ts AS time, query_name, processed_rows_per_second AS v {q} ORDER BY time",
            fmt=TS, label="query_name")
    b.panel("timeseries", "Input rows/s by query",
            f"SELECT ts AS time, query_name, input_rows_per_second AS v {q} ORDER BY time", fmt=TS,
            label="query_name")
    b.row("Latency & backlog")
    b.panel("timeseries", "Micro-batch duration (trigger execution)",
            f"SELECT ts AS time, query_name, trigger_execution_ms / 1000 AS v {q} ORDER BY time",
            fmt=TS, label="query_name", fieldConfig={"defaults": {"unit": "s"}, "overrides": []})
    b.panel("timeseries", "Kafka lag (max offsets behind latest)",
            f"SELECT ts AS time, query_name, max_offsets_behind_latest AS v {q} ORDER BY time",
            fmt=TS, label="query_name")
    b.panel("timeseries", "End-to-end latency, Silver (ingest → ClickHouse)",
            "SELECT toStartOfMinute(inserted_at) AS time, "
            "quantile(0.5)(dateDiff('millisecond', ingest_ts, inserted_at)) / 1000 AS p50, "
            "quantile(0.95)(dateDiff('millisecond', ingest_ts, inserted_at)) / 1000 AS p95 "
            "FROM gdelt.silver_events WHERE $__timeFilter(inserted_at) GROUP BY time ORDER BY time",
            fmt=TS, fieldConfig={"defaults": {"unit": "s"}, "overrides": []})
    b.panel("timeseries", "Gold freshness (newest record → window updated)",
            "SELECT minute AS time, window_size, p95_ms / 1000 AS p95 FROM gdelt.v_latency_gold "
            "WHERE $__timeFilter(minute) ORDER BY time",
            fmt=TS, label="window_size", fieldConfig={"defaults": {"unit": "s"}, "overrides": []})
    b.row("State & late data")
    b.panel("timeseries", "State rows (RocksDB)",
            f"SELECT ts AS time, query_name, state_rows AS v {q} ORDER BY time", fmt=TS,
            label="query_name")
    b.panel("timeseries", "Rows dropped by watermark (late / duplicate)",
            f"SELECT ts AS time, query_name, rows_dropped_by_watermark AS v {q} ORDER BY time",
            fmt=TS, label="query_name")
    b.panel("table", "Latest status per query",
            "SELECT query_name, max(ts) AS last_batch_at, argMax(batch_id, ts) AS batch, "
            "round(argMax(processed_rows_per_second, ts)) AS rows_per_s, "
            "argMax(trigger_execution_ms, ts) AS batch_ms, "
            "argMax(max_offsets_behind_latest, ts) AS lag, argMax(state_rows, ts) AS state_rows, "
            "argMax(watermark, ts) AS watermark FROM gdelt.stream_progress "
            "GROUP BY query_name ORDER BY query_name", w=24, h=9)
    return dashboard("gdelt-pipeline", "GDELT – Streaming Pipeline", b, "now-6h", refresh="30s",
                     desc="Spark Structured Streaming pipeline health (from gdelt.stream_progress)")


def main():
    os.makedirs(OUT, exist_ok=True)
    for d in (analytics(), pipeline()):
        path = os.path.join(OUT, d["uid"] + ".json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False, indent=1)
        print("wrote", path, len(d["panels"]), "panels")


if __name__ == "__main__":
    main()
