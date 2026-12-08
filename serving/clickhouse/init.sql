-- ClickHouse serving layer for GDELT stream analytics.
-- Silver tables: ReplacingMergeTree on the natural key -> idempotent at-least-once sink.
-- Gold tables  : ReplacingMergeTree(updated_at) -> latest emitted window value wins.
-- Query with FINAL (or argMax) for exact results before background merges.
CREATE DATABASE IF NOT EXISTS gdelt;

CREATE TABLE IF NOT EXISTS gdelt.silver_events
(
    event_id UInt64,
    event_time DateTime,
    sql_date Nullable(Date),
    actor1_code Nullable(String), actor1_name Nullable(String), actor1_country LowCardinality(Nullable(String)),
    actor2_code Nullable(String), actor2_name Nullable(String), actor2_country LowCardinality(Nullable(String)),
    is_root Bool DEFAULT false,
    event_code LowCardinality(String), event_base_code LowCardinality(String), event_root_code LowCardinality(String),
    quad_class UInt8,
    goldstein Nullable(Float32),
    num_mentions UInt32 DEFAULT 0, num_sources UInt32 DEFAULT 0, num_articles UInt32 DEFAULT 0,
    avg_tone Nullable(Float32),
    action_geo_type Nullable(UInt8),
    action_fullname Nullable(String),
    action_country LowCardinality(Nullable(String)),
    action_adm1 Nullable(String),
    action_lat Nullable(Float64), action_lon Nullable(Float64),
    source_url Nullable(String),
    ingest_ts DateTime64(3),
    inserted_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_time, event_id);

CREATE TABLE IF NOT EXISTS gdelt.silver_mentions
(
    event_id UInt64,
    event_time DateTime,
    event_added_time Nullable(DateTime),
    mention_type UInt8 DEFAULT 0,
    source LowCardinality(String) DEFAULT '',
    url String,
    sentence_id Nullable(UInt16),
    confidence Nullable(UInt8),
    doc_len Nullable(UInt32),
    doc_tone Nullable(Float32),
    ingest_ts DateTime64(3),
    inserted_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_time, event_id, url);

CREATE TABLE IF NOT EXISTS gdelt.silver_gkg
(
    record_id String,
    event_time DateTime,
    source LowCardinality(String) DEFAULT '',
    url String DEFAULT '',
    themes Array(LowCardinality(String)),
    persons Array(String),
    organizations Array(String),
    countries Array(LowCardinality(String)),
    tone Nullable(Float32), polarity Nullable(Float32), word_count Nullable(UInt32),
    ingest_ts DateTime64(3),
    inserted_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_time, record_id);

CREATE TABLE IF NOT EXISTS gdelt.gold_event_counts
(
    window_size LowCardinality(String),
    window_start DateTime, window_end DateTime,
    country LowCardinality(String), event_root_code LowCardinality(String), quad_class UInt8,
    events UInt64, mentions UInt64 DEFAULT 0, articles UInt64 DEFAULT 0,
    avg_goldstein Nullable(Float64), avg_tone Nullable(Float64),
    max_ingest_ts DateTime64(3),
    updated_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY (window_size, toYYYYMM(window_start))
ORDER BY (window_size, window_start, country, event_root_code, quad_class);

CREATE TABLE IF NOT EXISTS gdelt.gold_term_counts
(
    window_size LowCardinality(String),
    window_start DateTime, window_end DateTime,
    term_type LowCardinality(String), term String,
    docs UInt64, avg_tone Nullable(Float64),
    max_ingest_ts DateTime64(3),
    updated_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY (window_size, toYYYYMM(window_start))
ORDER BY (window_size, window_start, term_type, term);

CREATE TABLE IF NOT EXISTS gdelt.gold_source_counts
(
    window_size LowCardinality(String),
    window_start DateTime, window_end DateTime,
    source LowCardinality(String),
    mentions UInt64, events UInt64, avg_doc_tone Nullable(Float64),
    max_ingest_ts DateTime64(3),
    updated_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY (window_size, toYYYYMM(window_start))
ORDER BY (window_size, window_start, source);

-- Latency panels filter on insert/update time, which is not in the sort key: minmax skip
-- indexes let them skip old granules. (Existing parts: ALTER TABLE ... MATERIALIZE INDEX once.)
ALTER TABLE gdelt.silver_events ADD INDEX IF NOT EXISTS idx_inserted_at inserted_at TYPE minmax GRANULARITY 1;
ALTER TABLE gdelt.gold_event_counts ADD INDEX IF NOT EXISTS idx_updated_at updated_at TYPE minmax GRANULARITY 1;

-- Historical baselines (written by the Spark batch job batch_gold.py).
-- mean/std are per window bucket over the baseline period, zeros included.
CREATE TABLE IF NOT EXISTS gdelt.term_baseline
(
    window_size LowCardinality(String), term_type LowCardinality(String), term String,
    n_buckets UInt32, mean Float64, std Float64,
    baseline_start DateTime, baseline_end DateTime,
    computed_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(computed_at)
ORDER BY (window_size, term_type, term);

CREATE TABLE IF NOT EXISTS gdelt.country_baseline
(
    window_size LowCardinality(String), country LowCardinality(String),
    n_buckets UInt32, mean Float64, std Float64,
    baseline_start DateTime, baseline_end DateTime,
    computed_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(computed_at)
ORDER BY (window_size, country);

-- Spark streaming progress (one row per micro-batch per query).
CREATE TABLE IF NOT EXISTS gdelt.stream_progress
(
    app LowCardinality(String), query_name LowCardinality(String), run_id String,
    batch_id UInt64, ts DateTime64(3),
    num_input_rows UInt64, input_rows_per_second Float64, processed_rows_per_second Float64,
    trigger_execution_ms UInt64, add_batch_ms UInt64,
    state_rows UInt64, state_memory_bytes UInt64, rows_dropped_by_watermark UInt64,
    max_offsets_behind_latest UInt64, avg_offsets_behind_latest Float64,
    watermark Nullable(DateTime64(3)),
    executors UInt16 DEFAULT 0
)
ENGINE = MergeTree
ORDER BY (app, query_name, ts);

-- ---------------------------------------------------------------------------
-- Analytics views
-- ---------------------------------------------------------------------------
-- Latest complete window of a given size: its end <= the newest event time seen.
-- Required function: which topics increased most strongly in the latest window
-- relative to historical behaviour?
--   z     = (docs - mean) / sqrt(std^2 + 1)   (+1 avoids division by ~0 for rare terms)
--   ratio = (docs + 1) / (mean + 1)
-- Terms absent from the baseline get mean = std = 0 (i.e. "new" terms).
CREATE OR REPLACE VIEW gdelt.v_emerging_terms AS
WITH
    (SELECT max(event_time) FROM gdelt.silver_gkg) AS newest,
    -- Read the primary key backwards from the newest window (window_end is not in the key,
    -- so max(window_start) WHERE window_end <= ... would scan every window of this size).
    (SELECT window_start FROM gdelt.gold_term_counts
      WHERE window_size = {ws:String} AND window_end <= newest + INTERVAL 15 MINUTE
      ORDER BY window_size DESC, window_start DESC LIMIT 1) AS latest,
    cur AS (
      SELECT window_start, window_end, term_type, term, docs FROM gdelt.gold_term_counts FINAL
      WHERE window_size = {ws:String} AND window_start = latest
        AND ({ws:String} != '24h' OR term_type = 'theme')
      UNION ALL
      -- Spark keeps only themes in the 24h window (stream_gold --terms-24h-types):
      -- person/org 24h counts = sum of the 96 tumbling 15m windows.
      SELECT assumeNotNull(latest), assumeNotNull(latest) + INTERVAL 24 HOUR, term_type, term, sum(docs)
      FROM gdelt.gold_term_counts FINAL
      WHERE {ws:String} = '24h' AND window_size = '15m' AND term_type IN ('person', 'org')
        AND window_start >= latest AND window_start < latest + INTERVAL 24 HOUR
      GROUP BY term_type, term)
SELECT
    c.window_start, c.window_end, c.term_type, c.term, c.docs,
    b.mean AS baseline_mean, b.std AS baseline_std,
    (c.docs - b.mean) / sqrt(b.std * b.std + 1) AS z_score,
    (c.docs + 1) / (b.mean + 1) AS growth_ratio
FROM (SELECT * FROM cur WHERE docs >= {min_docs:UInt32}) AS c
-- Only the baseline rows of terms in the current window (the hash table stays small).
LEFT JOIN (SELECT term_type, term, mean, std FROM gdelt.term_baseline FINAL
           WHERE window_size = {ws:String}
             AND (term_type, term) IN (SELECT term_type, term FROM cur WHERE docs >= {min_docs:UInt32})) AS b
    ON b.term_type = c.term_type AND b.term = c.term
ORDER BY z_score DESC;

-- Burst detection per country: event count in each window vs the country baseline.
CREATE OR REPLACE VIEW gdelt.v_country_bursts AS
SELECT
    e.window_start, e.window_end, e.country, e.events,
    b.mean AS baseline_mean, b.std AS baseline_std,
    (e.events - b.mean) / sqrt(b.std * b.std + 1) AS z_score,
    z_score >= {z:Float64} AS is_burst
FROM (SELECT window_start, window_end, country, sum(events) AS events
      FROM gdelt.gold_event_counts FINAL
      WHERE window_size = {ws:String} AND country != ''
      GROUP BY window_start, window_end, country) AS e
LEFT JOIN (SELECT * FROM gdelt.country_baseline FINAL WHERE window_size = {ws:String}) AS b
    ON b.country = e.country;

-- End-to-end latency: producer send time (ingest_ts) -> row visible in ClickHouse.
CREATE OR REPLACE VIEW gdelt.v_latency_silver AS
SELECT 'events' AS kind, toStartOfMinute(inserted_at) AS minute,
       count() AS n,
       quantile(0.5)(dateDiff('millisecond', ingest_ts, inserted_at)) AS p50_ms,
       quantile(0.95)(dateDiff('millisecond', ingest_ts, inserted_at)) AS p95_ms,
       max(dateDiff('millisecond', ingest_ts, inserted_at)) AS max_ms
FROM gdelt.silver_events GROUP BY minute
UNION ALL
SELECT 'gkg', toStartOfMinute(inserted_at), count(),
       quantile(0.5)(dateDiff('millisecond', ingest_ts, inserted_at)),
       quantile(0.95)(dateDiff('millisecond', ingest_ts, inserted_at)),
       max(dateDiff('millisecond', ingest_ts, inserted_at))
FROM gdelt.silver_gkg GROUP BY 2;

-- Window freshness: newest contributing record -> window value updated in ClickHouse.
CREATE OR REPLACE VIEW gdelt.v_latency_gold AS
SELECT window_size, toStartOfMinute(updated_at) AS minute, count() AS updates,
       quantile(0.5)(dateDiff('millisecond', max_ingest_ts, updated_at)) AS p50_ms,
       quantile(0.95)(dateDiff('millisecond', max_ingest_ts, updated_at)) AS p95_ms
FROM gdelt.gold_event_counts GROUP BY window_size, minute;
