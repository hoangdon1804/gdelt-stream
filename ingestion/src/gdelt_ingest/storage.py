"""MinIO helpers: immutable raw layer (object lock + write-once) and small state."""
from __future__ import annotations

import io
import json

from minio import Minio
from minio.commonconfig import GOVERNANCE
from minio.error import S3Error
from minio.objectlockconfig import DAYS, ObjectLockConfig

from . import config


def client() -> Minio:
    return Minio(config.MINIO_ENDPOINT, access_key=config.MINIO_ACCESS_KEY,
                 secret_key=config.MINIO_SECRET_KEY, secure=config.MINIO_SECURE)


def ensure_raw_bucket(mc: Minio, bucket: str = config.RAW_BUCKET) -> None:
    """Create the raw bucket with object lock (implies versioning).

    Default GOVERNANCE retention: object versions cannot be deleted or
    overwritten-in-place without an explicit governance bypass. Writers must
    still check existence before writing (a PUT to an existing key would add
    a new version) -- see downloader.ingest_one.
    """
    if mc.bucket_exists(bucket):
        return
    try:
        mc.make_bucket(bucket, object_lock=True)
    except S3Error as e:  # concurrent creator won the race
        if e.code not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
            raise
        return
    mc.set_object_lock_config(bucket, ObjectLockConfig(GOVERNANCE, 36500, DAYS))


def ensure_bucket(mc: Minio, bucket: str) -> None:
    if mc.bucket_exists(bucket):
        return
    try:
        mc.make_bucket(bucket)
    except S3Error as e:
        if e.code not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
            raise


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


def _state_key(name: str) -> str:
    return f"producer/{name}.json"


def read_state_full(mc: Minio, name: str) -> dict:
    """Producer checkpoint: {"last_ts": str, "published": [raw keys] (optional)}."""
    try:
        resp = mc.get_object(config.STATE_BUCKET, _state_key(name))
    except S3Error as e:
        if e.code in ("NoSuchKey", "NoSuchObject", "NoSuchBucket"):
            return {"last_ts": ""}
        raise
    try:
        return json.loads(resp.read())
    finally:
        resp.close()
        resp.release_conn()


def read_state(mc: Minio, name: str) -> str:
    """Last completed timestamp group for a named producer checkpoint ('' if none)."""
    return read_state_full(mc, name).get("last_ts", "")


def write_state(mc: Minio, name: str, last_ts: str, published: list[str] | None = None) -> None:
    state = {"last_ts": last_ts}
    if published is not None:
        state["published"] = sorted(published)
    body = json.dumps(state).encode()
    mc.put_object(config.STATE_BUCKET, _state_key(name), io.BytesIO(body), len(body),
                  content_type="application/json")
