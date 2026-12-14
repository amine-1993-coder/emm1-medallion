"""Bronze: land the source CSVs and the media sample in Bronze, unchanged.

For every CSV:  upload it to bronze/tables/csv/..., write a Parquet copy to
bronze/tables/parquet/<name>.parquet with DuckDB, and record a load-log row
(file name, source, row count, size, SHA-256, load time).
For the media sample: upload every file to bronze/media/<same relative path>.

Re-runnable: a file whose checksum is already in the load log and whose
object is present with the same size is skipped, so running twice writes
nothing new and duplicates nothing.

    python -m pipeline.bronze            # CSVs + media
    python -m pipeline.bronze --csv-only
    python -m pipeline.bronze --media-only
"""
from __future__ import annotations

import argparse
import tempfile
from pathlib import Path

import pandas as pd

from .common import MEDIA_SAMPLE_DIR, Lake, duck, log, now_utc, p, sha256_file
from .sources import sources

LOAD_LOG = "bronze/load_log.parquet"
MEDIA_LOG = "bronze/media_load_log.parquet"
MEDIA_EXT = {".jpg", ".jpeg", ".png", ".webp", ".bmp", ".gif", ".tif", ".tiff",
             ".npy", ".npz", ".ply", ".obj", ".off", ".xyz", ".pts", ".txt", ".pcd", ".glb", ".las"}


def _read_log(lake: Lake, key: str) -> pd.DataFrame:
    if lake.size(key) is None:
        return pd.DataFrame()
    import io

    return pd.read_parquet(io.BytesIO(lake.get_bytes(key)))


def _write_log(lake: Lake, key: str, df: pd.DataFrame) -> None:
    with tempfile.TemporaryDirectory() as d:
        f = Path(d) / "log.parquet"
        df.to_parquet(f, index=False)
        lake.put_file(key, f)


def land_csvs(lake: Lake, force: bool = False) -> None:
    con = duck()
    # Bronze is an exact copy: keep the CSV row order in the Parquet copy, so
    # file_row_number (used for stable rating ids) means "line N of the CSV".
    con.execute("SET preserve_insertion_order=true")
    log_df = _read_log(lake, LOAD_LOG)
    known = {} if log_df.empty else dict(zip(log_df["file_name"], log_df["sha256"]))
    rows = [] if log_df.empty else log_df.to_dict("records")
    for s in sources():
        f = s.local
        if not f.exists():
            log(f"MISSING {s.rel}: pull it with git lfs (see README step 2)")
            continue
        size = f.stat().st_size
        if size < 1024 and f.read_text(errors="ignore").startswith("version https://git-lfs"):
            log(f"SKIP {s.rel}: still a git-lfs pointer, run git lfs pull for it")
            continue
        digest = sha256_file(f)
        if not force and known.get(s.rel) == digest and lake.size(s.bronze_csv_key) == size \
                and lake.size(s.bronze_parquet_rel) is not None:
            log(f"unchanged {s.rel} (sha256 {digest[:12]}), skipped")
            continue
        log(f"landing {s.rel} ({size/1e6:.1f} MB)")
        lake.put_file(s.bronze_csv_key, f)
        # Parquet copy: same columns, types inferred over a large sample. Nothing
        # is renamed or filtered in Bronze.
        src = f.as_posix()
        try:
            sel = f"SELECT * FROM read_csv('{src}', header=true, sample_size=200000)"
            con.execute(f"COPY ({sel}) TO '{p(s.bronze_parquet_rel)}' (FORMAT PARQUET, COMPRESSION ZSTD)")
        except Exception as e:  # odd rows later in the file: keep everything as text
            log(f"  typed read failed ({str(e)[:80]}...), writing all columns as VARCHAR")
            sel = f"SELECT * FROM read_csv('{src}', header=true, all_varchar=true)"
            con.execute(f"COPY ({sel}) TO '{p(s.bronze_parquet_rel)}' (FORMAT PARQUET, COMPRESSION ZSTD)")
        n = con.execute(f"SELECT count(*) FROM read_parquet('{p(s.bronze_parquet_rel)}')").fetchone()[0]
        rows = [r for r in rows if r["file_name"] != s.rel]
        rows.append({
            "file_name": s.rel,
            "source": f"github.com/encord-team/E-MM1 ({s.split})",
            "bronze_key": s.bronze_csv_key,
            "parquet_key": s.bronze_parquet_rel,
            "row_count": int(n),
            "size_bytes": int(size),
            "sha256": digest,
            "loaded_at": now_utc(),
        })
        log(f"  {n:,} rows")
        _write_log(lake, LOAD_LOG, pd.DataFrame(rows))  # after every file: a crash keeps progress
    if rows:
        print(pd.DataFrame(rows)[["file_name", "row_count", "size_bytes", "sha256"]].to_string(index=False))


def land_media(lake: Lake) -> None:
    root = MEDIA_SAMPLE_DIR
    if not root.exists():
        log(f"No media sample at {root}; set MEDIA_SAMPLE_DIR in .env")
        return
    log_df = _read_log(lake, MEDIA_LOG)
    known = {} if log_df.empty else dict(zip(log_df["file_name"], log_df["sha256"]))
    rows = [] if log_df.empty else log_df.to_dict("records")
    done = {r["file_name"] for r in rows}
    files = [f for f in root.rglob("*") if f.is_file() and f.suffix.lower() in MEDIA_EXT]
    # Published checksums (SHA256SUMS.txt beside the media/ folder), keyed by media/<path>
    sums_file = root.parent / "SHA256SUMS.txt"
    sums = {}
    if sums_file.exists():
        for line in sums_file.read_text().splitlines():
            if line.strip():
                d, path = line.strip().split("  ", 1)
                sums[path.split("media/", 1)[-1]] = d
    log(f"{len(files):,} media files under {root}")
    new = 0
    for i, f in enumerate(files, 1):
        rel = f.relative_to(root).as_posix()
        key = f"bronze/media/{rel}"
        size = f.stat().st_size
        if rel in done and lake.size(key) == size:
            continue
        digest = sha256_file(f)
        if known.get(rel) != digest or lake.size(key) != size:
            lake.put_file(key, f)
        rows = [r for r in rows if r["file_name"] != rel]
        rows.append({"file_name": rel, "source": "media sample", "bronze_key": key,
                     "row_count": None, "size_bytes": size, "sha256": digest,
                     "checksum_ok": (sums[rel] == digest) if rel in sums else None, "loaded_at": now_utc()})
        new += 1
        if i % 500 == 0:
            log(f"  {i:,}/{len(files):,}")
            _write_log(lake, MEDIA_LOG, pd.DataFrame(rows))
    # The sample's own tables (ratings, items, captions, checksums) land unchanged too.
    for name in ("ratings_sample.csv", "items.csv", "captions.csv", "SHA256SUMS.txt", "README.txt"):
        f = root.parent / name
        if not f.exists():
            continue
        key = f"bronze/tables/media_sample/{name}"
        lake.put_file(key, f)
        n_rows = sum(1 for _ in f.open("rb")) - 1 if name.endswith(".csv") else None
        rows = [r for r in rows if r["file_name"] != f"tables/{name}"]
        rows.append({"file_name": f"tables/{name}", "source": "media sample table", "bronze_key": key,
                     "row_count": n_rows, "size_bytes": f.stat().st_size, "sha256": sha256_file(f),
                     "checksum_ok": None, "loaded_at": now_utc()})
    _write_log(lake, MEDIA_LOG, pd.DataFrame(rows))
    df = pd.DataFrame(rows)
    log(f"media landed: {new:,} new or changed, {len(rows):,} in the log")
    if "checksum_ok" in df and df["checksum_ok"].notna().any():
        ok = df["checksum_ok"].dropna().astype(bool)
        log(f"published checksums: {int(ok.sum()):,} match, {int((~ok).sum()):,} differ, "
            f"{int(df['checksum_ok'].isna().sum()):,} files without a published checksum (planted test files, tables)")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv-only", action="store_true")
    ap.add_argument("--media-only", action="store_true")
    ap.add_argument("--force", action="store_true", help="rewrite the Parquet copies even if unchanged")
    a = ap.parse_args()
    lake = Lake()
    lake.ensure_dir("bronze/tables/parquet")
    if not a.media_only:
        land_csvs(lake, a.force)
    if not a.csv_only:
        land_media(lake)


if __name__ == "__main__":
    main()
