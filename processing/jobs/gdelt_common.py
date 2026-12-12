"""Shared Spark code: session/catalog config, Kafka source, Silver transforms,
ClickHouse sink, progress reporting. Python 3.8 compatible (apache/spark image)."""
import json
import logging
import os
import time
import urllib.parse
import urllib.request

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

log = logging.getLogger("gdelt")
logging.getLogger("py4j").setLevel(logging.WARNING)


def env(name, default=None):
    v = os.environ.get(name, default)
    if v is None:
        raise RuntimeError("missing env " + name)
    return v


CATALOG = "lake"
TOPICS = {
    "events": env("TOPIC_EVENTS", "gdelt.events"),
    "mentions": env("TOPIC_MENTIONS", "gdelt.mentions"),
    "gkg": env("TOPIC_GKG", "gdelt.gkg"),
}
CHECKPOINT_ROOT = env("CHECKPOINT_ROOT", "s3a://gdelt-checkpoints")


# --------------------------------------------------------------------------
# Session
# --------------------------------------------------------------------------
def spark_session(app_name: str) -> SparkSession:
    s3 = env("S3_ENDPOINT", "http://minio:9000")
    ak, sk = env("S3_ACCESS_KEY", "minioadmin"), env("S3_SECRET_KEY", "minioadmin")
    c = "spark.sql.catalog." + CATALOG
    b = (SparkSession.builder.appName(app_name)
         .config("spark.sql.extensions",
                 "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config(c, "org.apache.iceberg.spark.SparkCatalog")
         .config(c + ".type", "jdbc")
         .config(c + ".uri", env("ICEBERG_JDBC_URI", "jdbc:postgresql://postgres:5432/iceberg"))
         .config(c + ".jdbc.user", env("ICEBERG_JDBC_USER", "iceberg"))
         .config(c + ".jdbc.password", env("ICEBERG_JDBC_PASSWORD", "iceberg"))
         .config(c + ".warehouse", env("ICEBERG_WAREHOUSE", "s3://gdelt-warehouse/"))
         .config(c + ".io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
         .config(c + ".s3.endpoint", s3)
         .config(c + ".s3.path-style-access", "true")
         .config(c + ".s3.access-key-id", ak)
         .config(c + ".s3.secret-access-key", sk)
         .config(c + ".client.region", "us-east-1")
         .config("spark.sql.defaultCatalog", CATALOG)
         # s3a for streaming checkpoints
         .config("spark.hadoop.fs.s3a.endpoint", s3)
         .config("spark.hadoop.fs.s3a.access.key", ak)
         .config("spark.hadoop.fs.s3a.secret.key", sk)
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(s3.startswith("https")).lower())
         .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", env("SHUFFLE_PARTITIONS", "12"))
         .config("spark.sql.streaming.stateStore.providerClass",
                 "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
         .config("spark.sql.streaming.metricsEnabled", "true"))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel(env("SPARK_LOG_LEVEL", "WARN"))
    return spark


# --------------------------------------------------------------------------
# Kafka source -> parsed JSON
# --------------------------------------------------------------------------
EVENT_FIELDS = ["GLOBALEVENTID", "SQLDATE", "Actor1Code", "Actor1Name", "Actor1CountryCode",
                "Actor2Code", "Actor2Name", "Actor2CountryCode", "IsRootEvent", "EventCode",
                "EventBaseCode", "EventRootCode", "QuadClass", "GoldsteinScale", "NumMentions",
                "NumSources", "NumArticles", "AvgTone", "ActionGeo_Type", "ActionGeo_FullName",
                "ActionGeo_CountryCode", "ActionGeo_ADM1Code", "ActionGeo_Lat", "ActionGeo_Long",
                "DATEADDED", "SOURCEURL", "event_time"]
MENTION_FIELDS = ["GLOBALEVENTID", "EventTimeDate", "MentionTimeDate", "MentionType",
                  "MentionSourceName", "MentionIdentifier", "SentenceID", "Confidence",
                  "MentionDocLen", "MentionDocTone", "event_time"]
GKG_FIELDS = ["GKGRECORDID", "DATE", "SourceCollectionIdentifier", "SourceCommonName",
              "DocumentIdentifier", "Themes", "Locations", "Persons", "Organizations", "Tone",
              "event_time"]
FIELDS = {"events": EVENT_FIELDS, "mentions": MENTION_FIELDS, "gkg": GKG_FIELDS}


def _json_schema(kind: str) -> T.StructType:
    fs = [T.StructField(f, T.StringType()) for f in FIELDS[kind]]
    fs.append(T.StructField("ingest_ts", T.LongType()))
    return T.StructType(fs)


def kafka_stream(spark: SparkSession, kind: str, max_offsets=None) -> DataFrame:
    r = (spark.readStream.format("kafka")
         .option("kafka.bootstrap.servers", env("KAFKA_BOOTSTRAP", "kafka:9092"))
         .option("subscribe", TOPICS[kind])
         .option("startingOffsets", env("STARTING_OFFSETS", "earliest"))
         .option("failOnDataLoss", "false"))
    mo = max_offsets or os.environ.get("MAX_OFFSETS_PER_TRIGGER")
    if mo:
        r = r.option("maxOffsetsPerTrigger", str(mo))
    return parse_kafka(r.load(), kind)


def parse_kafka(df: DataFrame, kind: str) -> DataFrame:
    """Kafka rows (value: binary JSON) -> struct columns + kafka_ts."""
    return (df.select(F.from_json(F.col("value").cast("string"), _json_schema(kind)).alias("r"),
                      F.col("timestamp").alias("kafka_ts"))
            .select("r.*", "kafka_ts"))


# --------------------------------------------------------------------------
# Silver transforms (raw strings -> typed, validated)
# --------------------------------------------------------------------------
def _num(c, t):
    return F.col(c).cast(t)


def _ts14(c):
    return F.to_timestamp(F.col(c), "yyyyMMddHHmmss")


def _ingest(c="ingest_ts"):
    return (F.col(c) / 1000).cast("timestamp")


def _coord(c, lim):
    v = F.col(c).cast("double")
    return F.when(v.between(-lim, lim), v)


def silver_events(df: DataFrame) -> DataFrame:
    out = df.select(
        _num("GLOBALEVENTID", "long").alias("event_id"),
        F.to_timestamp("event_time").alias("event_time"),
        F.to_date("SQLDATE", "yyyyMMdd").alias("sql_date"),
        F.col("Actor1Code").alias("actor1_code"),
        F.col("Actor1Name").alias("actor1_name"),
        F.col("Actor1CountryCode").alias("actor1_country"),
        F.col("Actor2Code").alias("actor2_code"),
        F.col("Actor2Name").alias("actor2_name"),
        F.col("Actor2CountryCode").alias("actor2_country"),
        (_num("IsRootEvent", "int") == 1).alias("is_root"),
        F.col("EventCode").alias("event_code"),
        F.col("EventBaseCode").alias("event_base_code"),
        F.col("EventRootCode").alias("event_root_code"),
        _num("QuadClass", "int").alias("quad_class"),
        _num("GoldsteinScale", "double").alias("goldstein"),
        _num("NumMentions", "int").alias("num_mentions"),
        _num("NumSources", "int").alias("num_sources"),
        _num("NumArticles", "int").alias("num_articles"),
        _num("AvgTone", "double").alias("avg_tone"),
        _num("ActionGeo_Type", "int").alias("action_geo_type"),
        F.col("ActionGeo_FullName").alias("action_fullname"),
        F.col("ActionGeo_CountryCode").alias("action_country"),
        F.col("ActionGeo_ADM1Code").alias("action_adm1"),
        _coord("ActionGeo_Lat", 90).alias("action_lat"),
        _coord("ActionGeo_Long", 180).alias("action_lon"),
        F.col("SOURCEURL").alias("source_url"),
        _ingest().alias("ingest_ts"),
    )
    # Data-quality rules: valid id + time, CAMEO root code 01..20, QuadClass 1..4,
    # Goldstein in [-10, 10].
    return out.where(
        F.col("event_id").isNotNull() & F.col("event_time").isNotNull()
        & F.col("event_root_code").rlike("^(0[1-9]|1[0-9]|20)$")
        & F.col("quad_class").between(1, 4)
        & (F.col("goldstein").isNull() | F.col("goldstein").between(-10, 10)))


def silver_mentions(df: DataFrame) -> DataFrame:
    out = df.select(
        _num("GLOBALEVENTID", "long").alias("event_id"),
        F.to_timestamp("event_time").alias("event_time"),
        _ts14("EventTimeDate").alias("event_added_time"),
        _num("MentionType", "int").alias("mention_type"),
        F.lower(F.col("MentionSourceName")).alias("source"),
        F.col("MentionIdentifier").alias("url"),
        _num("SentenceID", "int").alias("sentence_id"),
        _num("Confidence", "int").alias("confidence"),
        _num("MentionDocLen", "int").alias("doc_len"),
        _num("MentionDocTone", "double").alias("doc_tone"),
        _ingest().alias("ingest_ts"),
    )
    return out.where(F.col("event_id").isNotNull() & F.col("event_time").isNotNull()
                     & F.col("url").isNotNull())


def _split_list(c):
    """'A;B;;A' -> ['A','B'] (distinct, non-empty)."""
    return F.array_distinct(F.filter(F.split(F.coalesce(F.col(c), F.lit("")), ";"),
                                     lambda x: x != ""))


def silver_gkg(df: DataFrame) -> DataFrame:
    tone = F.split(F.col("Tone"), ",")
    # V1 Locations: type#fullname#countrycode#adm1#lat#long#featureid ; ...
    countries = F.array_distinct(F.filter(
        F.transform(_split_list("Locations"), lambda l: F.split(l, "#").getItem(2)),
        lambda x: x.isNotNull() & (x != "")))
    out = df.select(
        F.col("GKGRECORDID").alias("record_id"),
        F.to_timestamp("event_time").alias("event_time"),
        _num("SourceCollectionIdentifier", "int").alias("source_collection"),
        F.lower(F.col("SourceCommonName")).alias("source"),
        F.col("DocumentIdentifier").alias("url"),
        _split_list("Themes").alias("themes"),
        F.transform(_split_list("Persons"), lambda x: F.lower(x)).alias("persons"),
        F.transform(_split_list("Organizations"), lambda x: F.lower(x)).alias("organizations"),
        countries.alias("countries"),
        tone.getItem(0).cast("double").alias("tone"),
        tone.getItem(3).cast("double").alias("polarity"),
        tone.getItem(6).cast("int").alias("word_count"),
        _ingest().alias("ingest_ts"),
    )
    return out.where(F.col("record_id").isNotNull() & F.col("event_time").isNotNull())


SILVER = {"events": silver_events, "mentions": silver_mentions, "gkg": silver_gkg}
# Dedupe keys (replays / at-least-once producer can deliver a record twice).
DEDUP_KEYS = {"events": ["event_id"], "mentions": ["event_id", "url"], "gkg": ["record_id"]}

SILVER_DDL = {
    "events": """
        event_id BIGINT, event_time TIMESTAMP, sql_date DATE,
        actor1_code STRING, actor1_name STRING, actor1_country STRING,
        actor2_code STRING, actor2_name STRING, actor2_country STRING,
        is_root BOOLEAN, event_code STRING, event_base_code STRING, event_root_code STRING,
        quad_class INT, goldstein DOUBLE, num_mentions INT, num_sources INT, num_articles INT,
        avg_tone DOUBLE, action_geo_type INT, action_fullname STRING, action_country STRING,
        action_adm1 STRING, action_lat DOUBLE, action_lon DOUBLE, source_url STRING,
        ingest_ts TIMESTAMP""",
    "mentions": """
        event_id BIGINT, event_time TIMESTAMP, event_added_time TIMESTAMP, mention_type INT,
        source STRING, url STRING, sentence_id INT, confidence INT, doc_len INT,
        doc_tone DOUBLE, ingest_ts TIMESTAMP""",
    "gkg": """
        record_id STRING, event_time TIMESTAMP, source_collection INT, source STRING, url STRING,
        themes ARRAY<STRING>, persons ARRAY<STRING>, organizations ARRAY<STRING>,
        countries ARRAY<STRING>, tone DOUBLE, polarity DOUBLE, word_count INT,
        ingest_ts TIMESTAMP""",
}
TABLE_PROPS = ("TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd', "
               "'write.target-file-size-bytes'='134217728', "
               "'write.metadata.delete-after-commit.enabled'='true', "
               "'write.metadata.previous-versions-max'='50')")


def ensure_silver_tables(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS {}.silver".format(CATALOG))
    for kind, cols in SILVER_DDL.items():
        spark.sql("CREATE TABLE IF NOT EXISTS {}.silver.{} ({}) USING iceberg "
                  "PARTITIONED BY (days(event_time)) {}".format(CATALOG, kind, cols, TABLE_PROPS))


# --------------------------------------------------------------------------
# ClickHouse HTTP sink (JSONEachRow), executed on executors
# --------------------------------------------------------------------------
def ch_conf() -> dict:
    return {"url": env("CLICKHOUSE_URL", "http://clickhouse:8123"),
            "user": env("CLICKHOUSE_USER", "default"),
            "password": env("CLICKHOUSE_PASSWORD", ""),
            "db": env("CLICKHOUSE_DB", "gdelt")}


def ch_post(conf: dict, sql: str, body: bytes = b"") -> str:
    params = {"query": sql, "database": conf["db"], "date_time_input_format": "best_effort",
              "input_format_skip_unknown_fields": "1"}
    req = urllib.request.Request(conf["url"] + "/?" + urllib.parse.urlencode(params),
                                 data=body or None, method="POST")
    req.add_header("X-ClickHouse-User", conf["user"])
    req.add_header("X-ClickHouse-Key", conf["password"])
    last = None
    for attempt in range(5):
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                return r.read().decode()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1 + 2 * attempt)
    raise RuntimeError("ClickHouse request failed: {}".format(last))


def ch_insert_df(df: DataFrame, table: str, chunk_rows: int = 50000) -> None:
    """Insert a (static) DataFrame into ClickHouse from the executors.

    At-least-once: a failed/retried task or micro-batch may insert rows twice;
    target tables are ReplacingMergeTree keyed on the natural key, so
    duplicates collapse (query with FINAL for exact results)."""
    conf = ch_conf()
    sql = "INSERT INTO {} FORMAT JSONEachRow".format(table)

    def send(rows):
        buf = []
        for r in rows:
            buf.append(r[0])
            if len(buf) >= chunk_rows:
                ch_post(conf, sql, ("\n".join(buf)).encode())
                buf = []
        if buf:
            ch_post(conf, sql, ("\n".join(buf)).encode())

    (df.select(F.to_json(F.struct(*df.columns),
                         {"timestampFormat": "yyyy-MM-dd HH:mm:ss.SSS"}).alias("j"))
       .foreachPartition(send))


# --------------------------------------------------------------------------
# Streaming progress -> ClickHouse (for throughput / latency experiments)
# --------------------------------------------------------------------------
def _ran_batch(p: dict) -> bool:
    """False for the progress event of an idle trigger (no new data, no batch executed).

    Spark reports idle triggers too (at most every 10 s while waiting), with the id of the batch it
    will run next and no addBatch time. Recording one would make monitor() skip the real batch
    that later runs under the same id, which happens in live mode between two GDELT updates."""
    return "addBatch" in (p.get("durationMs") or {})


def _progress_row(app: str, p: dict) -> dict:
    src = (p.get("sources") or [{}])[0]
    metrics = src.get("metrics") or {}
    state = p.get("stateOperators") or []
    dur = p.get("durationMs") or {}
    return {
        "app": app, "query_name": p.get("name") or "", "run_id": p.get("runId"),
        "batch_id": p.get("batchId"), "ts": p.get("timestamp"),
        "num_input_rows": p.get("numInputRows", 0),
        "input_rows_per_second": p.get("inputRowsPerSecond") or 0.0,
        "processed_rows_per_second": p.get("processedRowsPerSecond") or 0.0,
        "trigger_execution_ms": dur.get("triggerExecution", 0),
        "add_batch_ms": dur.get("addBatch", 0),
        "state_rows": sum(s.get("numRowsTotal", 0) for s in state),
        "state_memory_bytes": sum(s.get("memoryUsedBytes", 0) for s in state),
        "rows_dropped_by_watermark": sum(s.get("numRowsDroppedByWatermark", 0) for s in state),
        "max_offsets_behind_latest": int(float(metrics.get("maxOffsetsBehindLatest", 0) or 0)),
        "avg_offsets_behind_latest": float(metrics.get("avgOffsetsBehindLatest", 0) or 0),
        "watermark": (p.get("eventTime") or {}).get("watermark"),
        "executors": int(os.environ.get("REPORT_EXECUTORS", "0")),
    }


def monitor(spark: SparkSession, app: str, queries, interval: int = 10) -> None:
    """Block while queries run; ship every new progress record to ClickHouse."""
    conf = ch_conf()
    seen = {}
    while True:
        alive = [q for q in queries if q.isActive]
        for q in queries:
            if not q.isActive and q.exception() is not None:
                raise RuntimeError("query {} failed: {}".format(q.name, q.exception()))
        rows = []
        for q in alive:
            for p in q.recentProgress:
                if _ran_batch(p) and p["batchId"] > seen.get(p["runId"], -1):
                    seen[p["runId"]] = p["batchId"]
                    rows.append(json.dumps(_progress_row(app, p)))
        if rows:
            try:
                ch_post(conf, "INSERT INTO stream_progress FORMAT JSONEachRow",
                        "\n".join(rows).encode())
            except Exception as e:  # noqa: BLE001 - monitoring must not kill the job
                log.warning("progress insert failed: %s", e)
        if not alive:
            return
        time.sleep(interval)
