"""Media: validate and standardize the media sample (ETL for media).

Reads raw files from bronze/media/, checks each one, writes a standardized
copy to silver/media/ and one manifest row per file (failures included) to
silver/manifests/<modality>_manifest.parquet.

Layout of the sample (the dataset's own layout):
    <save_folder>/<modality>/<file_name>     e.g. shared/points/03b7...e81.npy
so `media_key = save_folder/modality/file_name` joins a file to Silver `items`.

Checks (hard = file rejected, no Silver copy; soft = flagged, still copied)
  image   missing, corrupt, too_small, wrong_shape             (hard)
          near_blank, extreme_aspect                            (soft)
  points  missing, corrupt, wrong_shape, too_few_points,
          nan_values, collapsed (to a point or a line)          (hard)
          outlier_points, duplicate_points                      (soft)

Standardization
  image   RGB JPEG, longest side at most 512 px (aspect kept), quality 90
  points  xyz centered on the centroid, scaled to the unit sphere, resampled
          to 2048 points (seeded by item id, so reruns are identical), saved
          as .npz with `points` (2048x3 float32) and `colors` when present

    python -m pipeline.validate_media --modality image  --limit 500
    python -m pipeline.validate_media --modality points --limit 500
"""
from __future__ import annotations

import argparse
import io
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd

from .common import Lake, duck, log, now_utc, pq, sha256_bytes

IMG_MAX_SIDE = 512
IMG_MIN_SIDE = 32
IMG_BLANK_STD = 4.0  # grey-level std below this = near-blank
IMG_MAX_ASPECT = 4.0
PTS_TARGET = 2048
PTS_MIN = 256
PTS_COLLAPSE_RATIO = 1e-3  # 2nd singular value / 1st below this = line (or point)
PTS_OUTLIER_MAD = 8.0  # distance > median + k*MAD counts as an outlier
PTS_OUTLIER_FRAC = 0.01
PTS_DUP_FRAC = 0.5  # fewer than half the points unique

HARD = {"missing", "corrupt", "too_small", "wrong_shape", "too_few_points", "nan_values", "collapsed"}


def _item_lookup(modality: str) -> pd.DataFrame:
    con = duck()
    try:
        return con.execute(
            f"SELECT media_key, split, item_id, item_uid FROM {pq('silver/tables/items.parquet')} WHERE modality = ?",
            [modality],
        ).df()
    except Exception:
        log("silver items not built yet: ids are taken from file names only")
        return pd.DataFrame(columns=["media_key", "split", "item_id", "item_uid"])


def _std_name(row: dict) -> str:
    """<encord_id> for the 100M split, 1m-<encord_id> for items only in the 1M split."""
    if pd.isna(row.get("item_id")):
        return "unmatched-" + Path(row["media_key"]).stem
    return (str(int(row["item_id"])) if row["split"] == "100m" else f"1m-{int(row['item_id'])}")


# ---------------------------------------------------------------- images
def check_image(data: bytes) -> tuple[list[str], dict, bytes | None]:
    from PIL import Image, ImageOps, UnidentifiedImageError
    import imagehash

    fails, m = [], {}
    if not data:
        return ["missing"], m, None
    try:
        Image.open(io.BytesIO(data)).verify()
        im = Image.open(io.BytesIO(data))
        im.load()
    except (UnidentifiedImageError, OSError, SyntaxError, ValueError) as e:
        m["detail"] = f"corrupt: {str(e)[:120]}"
        return ["corrupt"], m, None
    im = ImageOps.exif_transpose(im)
    w, h = im.size
    m.update(width_raw=w, height_raw=h, mode_raw=im.mode, aspect=round(max(w, h) / max(1, min(w, h)), 3))
    if getattr(im, "n_frames", 1) > 1:
        m["detail"] = f"{im.n_frames} frames"
    if im.mode not in {"RGB", "RGBA", "L", "LA", "P", "CMYK", "I;16", "I", "YCbCr"}:
        fails.append("wrong_shape")
    if min(w, h) < IMG_MIN_SIDE:
        fails.append("too_small")
    if fails:
        return fails, m, None
    rgb = im.convert("RGB")
    grey = np.asarray(rgb.convert("L"), dtype=np.float32)
    m["grey_std"] = round(float(grey.std()), 2)
    if m["grey_std"] < IMG_BLANK_STD:
        fails.append("near_blank")
    if m["aspect"] > IMG_MAX_ASPECT:
        fails.append("extreme_aspect")
    m["phash"] = str(imagehash.phash(rgb))
    rgb.thumbnail((IMG_MAX_SIDE, IMG_MAX_SIDE))
    m["width"], m["height"] = rgb.size
    out = io.BytesIO()
    rgb.save(out, format="JPEG", quality=90)
    return fails, m, out.getvalue()


# ---------------------------------------------------------------- points
def _load_points(data: bytes, name: str) -> np.ndarray:
    suf = Path(name).suffix.lower()
    if suf == ".npy":
        try:
            return np.load(io.BytesIO(data), allow_pickle=False)
        except ValueError:
            # OpenShape training files (as shipped in the E-MM1 media sample) are a
            # pickled dict per shape: xyz (10000x3 float16), rgb, captions, features.
            # Unpickling can run code: only point MEDIA_SAMPLE_DIR at files you trust.
            obj = np.load(io.BytesIO(data), allow_pickle=True)
            if obj.dtype == object and obj.shape == () and isinstance(obj.item(), dict) and "xyz" in obj.item():
                d = obj.item()
                xyz = np.asarray(d["xyz"], dtype=np.float32)
                rgb = d.get("rgb")
                if rgb is not None and np.shape(rgb) == xyz.shape:
                    return np.hstack([xyz, np.asarray(rgb, dtype=np.float32)])  # colors kept
                return xyz
            raise
    if suf == ".npz":
        z = np.load(io.BytesIO(data), allow_pickle=False)
        key = "points" if "points" in z else ("xyz" if "xyz" in z else z.files[0])
        return z[key]
    if suf in {".xyz", ".txt", ".pts"}:
        return np.loadtxt(io.BytesIO(data), ndmin=2)
    if suf == ".ply":
        return _read_ply(data)
    raise ValueError(f"unsupported point-cloud format {suf}")


def _read_ply(data: bytes) -> np.ndarray:
    head_end = data.index(b"end_header") + len(b"end_header")
    head = data[:head_end].decode("ascii", "replace").splitlines()
    body = data[head_end:].lstrip(b"\r\n")
    n = next(int(l.split()[2]) for l in head if l.startswith("element vertex"))
    props = [l.split() for l in head if l.startswith("property") and "list" not in l]
    fmt = next(l.split()[1] for l in head if l.startswith("format"))
    if fmt == "ascii":
        return np.loadtxt(io.BytesIO(body), max_rows=n, ndmin=2)[:, :3]
    tmap = {"float": "f4", "float32": "f4", "double": "f8", "uchar": "u1", "uint8": "u1", "int": "i4",
            "int32": "i4", "uint": "u4", "short": "i2", "ushort": "u2", "char": "i1"}
    end = "<" if "little" in fmt else ">"
    dt = np.dtype([(p[2], end + tmap[p[1]]) for p in props])
    v = np.frombuffer(body, dtype=dt, count=n)
    return np.stack([v["x"], v["y"], v["z"]], axis=1).astype(np.float64)


def check_points(data: bytes, name: str, seed: int) -> tuple[list[str], dict, bytes | None]:
    fails, m = [], {}
    if not data:
        return ["missing"], m, None
    try:
        arr = np.asarray(_load_points(data, name))
    except Exception as e:
        m["detail"] = f"corrupt: {str(e)[:120]}"
        return ["corrupt"], m, None
    m["shape_raw"] = "x".join(map(str, arr.shape))
    if arr.ndim != 2 or arr.shape[1] < 3 or not np.issubdtype(arr.dtype, np.number):
        return ["wrong_shape"], m, None
    xyz = arr[:, :3].astype(np.float64)
    colors = arr[:, 3:6] if arr.shape[1] >= 6 else None
    m["n_points_raw"] = int(len(xyz))
    finite = np.isfinite(xyz).all(axis=1)
    if not finite.all():
        fails.append("nan_values")
        m["n_nonfinite"] = int((~finite).sum())
    if len(xyz) < PTS_MIN:
        fails.append("too_few_points")
    if fails:
        return fails, m, None
    c = xyz - xyz.mean(axis=0)
    s = np.linalg.svd(c[:: max(1, len(c) // 20000)], compute_uv=False)
    m["sv_ratio_2_1"] = float(s[1] / s[0]) if s[0] > 0 else 0.0
    m["sv_ratio_3_1"] = float(s[2] / s[0]) if s[0] > 0 else 0.0
    if s[0] < 1e-9 or m["sv_ratio_2_1"] < PTS_COLLAPSE_RATIO:
        m["detail"] = "collapsed to a point" if s[0] < 1e-9 else "collapsed to a line"
        return ["collapsed"], m, None
    d = np.linalg.norm(c, axis=1)
    med, mad = np.median(d), np.median(np.abs(d - np.median(d))) + 1e-12
    out = d > med + PTS_OUTLIER_MAD * mad
    m["outlier_frac"] = round(float(out.mean()), 5)
    if m["outlier_frac"] > PTS_OUTLIER_FRAC:
        fails.append("outlier_points")
    uniq = len(np.unique(np.round(xyz, 6), axis=0))
    m["unique_frac"] = round(uniq / len(xyz), 4)
    if m["unique_frac"] < PTS_DUP_FRAC:
        fails.append("duplicate_points")
    m["extent"] = round(float(d.max()), 6)
    std = c / (d.max() if d.max() > 0 else 1.0)
    rng = np.random.default_rng(seed)
    idx = rng.choice(len(std), PTS_TARGET, replace=len(std) < PTS_TARGET)
    payload = {"points": std[idx].astype(np.float32)}
    if colors is not None:
        payload["colors"] = colors[idx].astype(np.float32)
    buf = io.BytesIO()
    np.savez_compressed(buf, **payload)
    m["n_points"] = PTS_TARGET
    return fails, m, buf.getvalue()


# ---------------------------------------------------------------- driver
def run(modality: str, limit: int, workers: int) -> pd.DataFrame:
    lake = Lake()
    keys = sorted(k for k in lake.list("bronze/media/") if f"/{modality}/" in k)
    if not keys:
        log(f"no {modality} files under bronze/media/: run `python -m pipeline.bronze --media-only` first")
        return pd.DataFrame()
    if limit and len(keys) > limit:  # deterministic sample, spread across the sample
        import hashlib

        keys = sorted(keys, key=lambda k: hashlib.md5(k.encode()).hexdigest())[:limit]
    lookup = _item_lookup(modality).drop_duplicates("media_key").set_index("media_key")
    ext = "jpg" if modality == "image" else "npz"
    log(f"validating {len(keys):,} {modality} files")

    def one(key: str) -> dict:
        media_key = key[len("bronze/media/"):]
        info = lookup.loc[media_key].to_dict() if media_key in lookup.index else {}
        info["media_key"] = media_key
        try:
            data = lake.get_bytes(key)
        except Exception:
            data = b""
        seed = int(info["item_id"]) if pd.notna(info.get("item_id")) else 0
        if modality == "image":
            fails, m, std = check_image(data)
        else:
            fails, m, std = check_points(data, key, seed)
        hard = [f for f in fails if f in HARD]
        status = ("missing" if "missing" in fails else "rejected") if hard else ("flagged" if fails else "ok")
        obj = None
        if std is not None and not hard:
            obj = f"silver/media/{modality}/{_std_name(info)}.{ext}"
            lake.put_bytes(obj, std)
        return {
            "modality": modality, "media_key": media_key, "bronze_key": key,
            "item_uid": info.get("item_uid"), "split": info.get("split"),
            "item_id": None if pd.isna(info.get("item_id", np.nan)) else int(info["item_id"]),
            "status": status, "checks_failed": ",".join(fails) or None,
            "object_key": obj, "size_bytes": len(data), "sha256": sha256_bytes(data) if data else None,
            "phash": m.get("phash"), "width": m.get("width"), "height": m.get("height"),
            "n_points": m.get("n_points"), "detail": m.pop("detail", None),
            "metrics_json": pd.Series({k: v for k, v in m.items() if k not in {"phash"}}).to_json(),
            "validated_at": now_utc(),
        }

    with ThreadPoolExecutor(workers) as ex:
        rows = list(ex.map(one, keys))
    df = pd.DataFrame(rows)
    for c in ("width", "height", "n_points", "item_id"):
        df[c] = df[c].astype("Int64")
    with tempfile.TemporaryDirectory() as d:
        f = Path(d) / "m.parquet"
        df.to_parquet(f, index=False)
        lake.put_file(f"silver/manifests/{modality}_manifest.parquet", f)
    log(f"{modality} manifest: " + ", ".join(f"{k}={v}" for k, v in df["status"].value_counts().items()))
    ch = df["checks_failed"].dropna().str.split(",").explode().value_counts()
    if len(ch):
        print(ch.to_string())
    return df


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--modality", choices=["image", "points"], required=True)
    ap.add_argument("--limit", type=int, default=500, help="0 = every file in the sample")
    ap.add_argument("--workers", type=int, default=8)
    a = ap.parse_args()
    run(a.modality, a.limit, a.workers)


if __name__ == "__main__":
    main()
