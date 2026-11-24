"""MinIO helpers: immutable raw layer (object lock + write-once)."""
from __future__ import annotations

from minio import Minio
from minio.commonconfig import GOVERNANCE
from minio.error import S3Error
from minio.objectlockconfig import DAYS, ObjectLockConfig

from . import config


def client() -> Minio:
    return Minio(config.MINIO_ENDPOINT, access_key=config.MINIO_ACCESS_KEY,
                 secret_key=config.MINIO_SECRET_KEY, secure=config.MINIO_SECURE)


def ensure_raw_bucket(mc: Minio, bucket: str = config.RAW_BUCKET) -> None:
    """Create the raw bucket with object lock + versioning (immutability)."""
    if mc.bucket_exists(bucket):
        return
    mc.make_bucket(bucket, object_lock=True)
    # Default governance retention: objects cannot be overwritten/deleted
    # without explicit bypass.
    mc.set_object_lock_config(
        bucket, ObjectLockConfig(GOVERNANCE, 36500, DAYS))


def exists(mc: Minio, bucket: str, key: str) -> bool:
    try:
        mc.stat_object(bucket, key)
        return True
    except S3Error as e:
        if e.code in ("NoSuchKey", "NoSuchObject", "NoSuchBucket"):
            return False
        raise


def raw_key(fname: str) -> str:
    """20261124063000.export.CSV.zip -> export/2026/11/24/<fname>"""
    ts, kind = fname.split(".")[0], fname.split(".")[1]
    return f"{kind}/{ts[0:4]}/{ts[4:6]}/{ts[6:8]}/{fname}"
