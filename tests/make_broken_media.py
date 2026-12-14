"""Write deliberately broken media files next to the media files, so every
media check can be shown catching something.

The files go to <MEDIA_SAMPLE_DIR>/_broken_tests/{image,points}/, a folder of their
own: Bronze lands them like any other file, and since no E-MM1 item points at that
folder, their manifest rows are also flagged media_not_in_items. They are synthetic
test files: never count them as dataset findings.

    python -m tests.make_broken_media            # uses MEDIA_SAMPLE_DIR from .env
    python -m tests.make_broken_media --root ./data/media_sample/media
"""
from __future__ import annotations

import argparse
import io
from pathlib import Path

import numpy as np
from PIL import Image

from pipeline.common import MEDIA_SAMPLE_DIR


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default=str(MEDIA_SAMPLE_DIR), help="the sample's media/ folder")
    root = Path(ap.parse_args().root)
    real = sorted(p for p in root.glob("*/image/*.jpg") if "_broken_tests" not in p.parts)
    if not real:
        raise SystemExit(f"no sample images under {root}: unzip the sample and set MEDIA_SAMPLE_DIR first")
    img_dir, pts_dir = root / "_broken_tests" / "image", root / "_broken_tests" / "points"
    img_dir.mkdir(parents=True, exist_ok=True)
    pts_dir.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(7)

    def jpg(arr: np.ndarray) -> bytes:
        b = io.BytesIO()
        Image.fromarray(arr.astype(np.uint8)).save(b, format="JPEG", quality=90)
        return b.getvalue()

    src = real[0].read_bytes()
    images = {
        "truncated.jpg": src[: len(src) * 2 // 5],                      # corrupt
        "not_an_image.jpg": b"this is a text file with a .jpg name\n",   # corrupt
        "tiny_16px.jpg": jpg(rng.integers(0, 255, (16, 16, 3))),         # too_small
        "near_blank.jpg": jpg(np.full((256, 256, 3), 128)),              # near_blank (soft)
        "extreme_aspect.jpg": jpg(rng.integers(0, 255, (100, 1000, 3))), # extreme_aspect (soft)
        f"duplicate_of_{real[0].stem}.jpg": src,                         # exact duplicate (quality check)
    }
    sphere = rng.normal(size=(4000, 3))
    sphere /= np.linalg.norm(sphere, axis=1, keepdims=True)
    nan = sphere.copy()
    nan[::50] = np.nan
    outl = sphere.copy()
    outl[:200] *= 50
    t = rng.uniform(-1, 1, (4000, 1))
    points = {
        "nan_values.npy": nan,                                           # nan_values
        "too_few_points.npy": sphere[:50],                               # too_few_points
        "wrong_shape.npy": sphere[:, :2],                                # wrong_shape
        "collapsed_line.npy": np.hstack([t, 2 * t, -t]),                 # collapsed
        "outlier_points.npy": outl,                                      # outlier_points (soft)
        "duplicate_points.npy": np.repeat(sphere[:1000], 4, axis=0),     # duplicate_points (soft)
    }
    for name, data in images.items():
        (img_dir / name).write_bytes(data)
    for name, arr in points.items():
        np.save(pts_dir / name, arr.astype(np.float32))
    (pts_dir / "corrupt.npy").write_bytes(rng.bytes(5000))               # corrupt
    n = len(images) + len(points) + 1
    print(f"wrote {n} broken files under {root / '_broken_tests'}")


if __name__ == "__main__":
    main()
