"""Shared configuration, lake access and DuckDB setup.

Every script imports from here so that paths, credentials and the
DuckDB/MinIO wiring live in one place. Settings come from `.env`
(see `.env.example`); nothing secret is hard-coded.

The lake can be MinIO (LAKE_URI=s3://lake, the normal setup) or a local
folder (LAKE_URI=./lake_local), which is handy for unit tests or for a
machine without Docker. All code goes through `Lake` and `duck()` so both
work the same way.
"""
from __future__ import annotations

import hashlib
import io
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(REPO_ROOT / ".env")


def env(name: str, default: str | None = None) -> str:
    val = os.getenv(name, default)
    if val is None:
        raise SystemExit(f"Missing setting {name}. Copy .env.example to .env and fill it in.")
    return val


LAKE_URI = env("LAKE_URI", "s3://lake").rstrip("/")
IS_S3 = LAKE_URI.startswith("s3://")
S3_ENDPOINT = env("S3_ENDPOINT", "localhost:9000")
S3_ACCESS_KEY = env("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = env("S3_SECRET_KEY", "minioadmin")

# Where the E-MM1 git clone (with the CSVs pulled through git lfs) lives.
EMM1_ROOT = Path(env("EMM1_ROOT", str(REPO_ROOT / "data" / "E-MM1")))
# Where the media sample was unzipped.
MEDIA_SAMPLE_DIR = Path(env("MEDIA_SAMPLE_DIR", str(REPO_ROOT / "data" / "media_sample" / "media")))
# Neighbour ranks in scope (E-MM1 ships nn_1 .. nn_16).
NN_RANKS = [int(x) for x in env("NN_RANKS", "1,2,3").split(",")]
# Size of the Silver development sample (captions). 0 = full volume.
SILVER_SAMPLE_CAPTIONS = int(env("SILVER_SAMPLE_CAPTIONS", "100000"))

OUTPUT_DIR = REPO_ROOT / "outputs"
OUTPUT_DIR.mkdir(exist_ok=True)


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def sha256_file(path: Path, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            b = f.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def p(rel: str) -> str:
    """Full lake path for DuckDB, e.g. p('silver/tables/links') -> s3://lake/silver/tables/links."""
    return f"{LAKE_URI}/{rel.lstrip('/')}"


class Lake:
    """Tiny object-store wrapper: MinIO through boto3, or a local folder."""

    def __init__(self) -> None:
        if IS_S3:
            import boto3
            from botocore.config import Config

            self.bucket = LAKE_URI[len("s3://"):].split("/")[0]
            self.s3 = boto3.client(
                "s3",
                endpoint_url=f"http://{S3_ENDPOINT}",
                aws_access_key_id=S3_ACCESS_KEY,
                aws_secret_access_key=S3_SECRET_KEY,
                config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 5}),
                region_name="us-east-1",
            )
            try:
                self.s3.head_bucket(Bucket=self.bucket)
            except Exception:
                self.s3.create_bucket(Bucket=self.bucket)
        else:
            self.root = Path(LAKE_URI)
            self.root.mkdir(parents=True, exist_ok=True)

    # --- writes -------------------------------------------------------
    def put_bytes(self, key: str, data: bytes) -> None:
        if IS_S3:
            self.s3.put_object(Bucket=self.bucket, Key=key, Body=data)
        else:
            dst = self.root / key
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_bytes(data)

    def put_file(self, key: str, src: Path) -> None:
        if IS_S3:
            self.s3.upload_file(str(src), self.bucket, key)
        else:
            dst = self.root / key
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_bytes(Path(src).read_bytes())

    # --- reads --------------------------------------------------------
    def get_bytes(self, key: str) -> bytes:
        if IS_S3:
            return self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        return (self.root / key).read_bytes()

    def size(self, key: str) -> int | None:
        """Size in bytes, or None when the object does not exist."""
        if IS_S3:
            try:
                return self.s3.head_object(Bucket=self.bucket, Key=key)["ContentLength"]
            except Exception:
                return None
        f = self.root / key
        return f.stat().st_size if f.exists() else None

    def list(self, prefix: str) -> list[str]:
        if IS_S3:
            keys, token = [], None
            while True:
                kw = {"Bucket": self.bucket, "Prefix": prefix}
                if token:
                    kw["ContinuationToken"] = token
                r = self.s3.list_objects_v2(**kw)
                keys += [o["Key"] for o in r.get("Contents", [])]
                if not r.get("IsTruncated"):
                    return keys
                token = r["NextContinuationToken"]
        base = self.root / prefix
        if not base.exists():
            return []
        return [str(f.relative_to(self.root)).replace(os.sep, "/") for f in base.rglob("*") if f.is_file()]

    def delete_prefix(self, prefix: str) -> None:
        """Remove a folder of Parquet output before rewriting it (keeps steps re-runnable)."""
        if IS_S3:
            keys = self.list(prefix)
            for i in range(0, len(keys), 1000):
                self.s3.delete_objects(
                    Bucket=self.bucket,
                    Delete={"Objects": [{"Key": k} for k in keys[i:i + 1000]]},
                )
        else:
            import shutil

            target = self.root / prefix
            if target.is_dir():
                shutil.rmtree(target)
            elif target.exists():
                target.unlink()

    def ensure_dir(self, prefix: str) -> None:
        """DuckDB COPY needs local parent folders; S3 needs nothing."""
        if not IS_S3:
            (self.root / prefix).mkdir(parents=True, exist_ok=True)


def duck(memory_limit: str | None = None) -> duckdb.DuckDBPyConnection:
    """DuckDB connection configured for the lake (httpfs + path-style MinIO)."""
    con = duckdb.connect()
    con.execute(f"SET memory_limit='{memory_limit or env('DUCKDB_MEMORY', '3GB')}'")
    con.execute(f"SET threads={int(env('DUCKDB_THREADS', '4'))}")
    con.execute("SET preserve_insertion_order=false")
    tmp = Path(env("DUCKDB_TEMP", str(REPO_ROOT / "data" / "duckdb_tmp")))
    tmp.mkdir(parents=True, exist_ok=True)
    con.execute(f"SET temp_directory='{tmp.as_posix()}'")
    if IS_S3:
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute(f"SET s3_endpoint='{S3_ENDPOINT}'")
        con.execute("SET s3_url_style='path'")
        con.execute("SET s3_use_ssl=false")
        con.execute("SET s3_region='us-east-1'")
        con.execute(f"SET s3_access_key_id='{S3_ACCESS_KEY}'")
        con.execute(f"SET s3_secret_access_key='{S3_SECRET_KEY}'")
    return con


def copy_to_parquet(con, select_sql: str, rel: str, lake: Lake, partition_by: list[str] | None = None) -> int:
    """Write a SELECT to the lake as Parquet, replacing what was there (idempotent).

    Returns the row count written.
    """
    lake.delete_prefix(rel)
    target = p(rel)
    if partition_by:
        lake.ensure_dir(rel)
        con.execute(
            f"COPY ({select_sql}) TO '{target}' "
            f"(FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY ({', '.join(partition_by)}), OVERWRITE_OR_IGNORE)"
        )
        return con.execute(f"SELECT count(*) FROM read_parquet('{target}/**/*.parquet')").fetchone()[0]
    lake.ensure_dir(str(Path(rel).parent))
    con.execute(f"COPY ({select_sql}) TO '{target}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    return con.execute(f"SELECT count(*) FROM read_parquet('{target}')").fetchone()[0]


def pq(rel: str) -> str:
    """read_parquet() expression for a lake table (single file or partitioned folder)."""
    if rel.endswith(".parquet"):
        return f"read_parquet('{p(rel)}')"
    return f"read_parquet('{p(rel)}/**/*.parquet', hive_partitioning=true)"


class Timer:
    def __enter__(self):
        self.t0 = time.perf_counter()
        return self

    def __exit__(self, *a):
        self.ms = (time.perf_counter() - self.t0) * 1000


def log(msg: str) -> None:
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)
