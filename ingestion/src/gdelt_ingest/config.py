import os

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_SECURE = os.getenv("MINIO_SECURE", "false").lower() == "true"
RAW_BUCKET = os.getenv("RAW_BUCKET", "gdelt-raw")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")
TOPICS = {
    "export": os.getenv("TOPIC_EVENTS", "gdelt.events"),
    "mentions": os.getenv("TOPIC_MENTIONS", "gdelt.mentions"),
}

GDELT_BASE = os.getenv("GDELT_BASE", "https://data.gdeltproject.org/gdeltv2")
MASTERFILELIST = f"{GDELT_BASE}/masterfilelist.txt"
LASTUPDATE = f"{GDELT_BASE}/lastupdate.txt"
