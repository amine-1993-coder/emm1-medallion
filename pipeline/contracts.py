"""Write contracts/data_contracts.md from the real Parquet schemas plus the meaning of each column.

Run after Gold so the types and row counts are the ones the files actually contain:
    python -m pipeline.contracts
"""
from __future__ import annotations

from .common import REPO_ROOT, duck, log, pq

TABLES = {
    # ------------------------------------------------------------------ Silver
    "silver/tables/captions.parquet": ("Silver", "One row per caption, both splits.", "(split, text_id)", {
        "split": "'100m' or '1m': which E-MM1 split the row comes from (ids are per split)",
        "text_id": "encord_text_id from infos/text.csv",
        "caption": "caption text, unchanged",
        "caption_norm": "lower-cased, whitespace-collapsed caption; used to match captions across splits and find repeats",
        "source_dataset": "original caption dataset (COCO, Flickr30k, AudioSetCaps, ...)",
        "dataset_license": "licence string exactly as written in the source file",
    }),
    "silver/tables/items.parquet": ("Silver", "One row per image or 3D shape (both splits), joined to the media manifests.",
                                    "(split, modality, item_id); item_uid is the cross-split key", {
        "split": "'100m' or '1m'",
        "modality": "'image' or 'points'",
        "item_id": "encord_image_id / encord_points_id in that split",
        "item_uid": "'<modality>:<100M id>' or '<modality>:1m-<1M id>' when the item has no 100M counterpart",
        "source_dataset": "original dataset (Google Conceptual Captions, ImageNet, COCO, OpenShape, ...)",
        "dataset_license": "licence string as written (spelling variants are flagged in the quality log)",
        "save_folder": "e-mm1_100m_only | e-mm1_1m_only | shared",
        "file_name": "file name inside <save_folder>/<modality>/",
        "file_id": "the item's id or URL in its source dataset; used to match the two splits",
        "media_key": "save_folder/modality/file_name: the path of the raw file in the media sample and in bronze/media/",
        "extra_json": "any other source columns, kept as JSON",
        "media_status": "NULL = not in the media sample; ok | flagged | rejected | missing (see manifests)",
        "checks_failed": "comma list of failed media checks",
        "object_key": "standardized file in MinIO: silver/media/<modality>/<id>.jpg|.npz (NULL if rejected)",
        "width": "standardized image width (px)", "height": "standardized image height (px)",
        "n_points": "standardized point count (2048)",
        "media_sha256": "SHA-256 of the raw file", "phash": "64-bit perceptual hash (hex) of the image",
    }),
    "silver/tables/caption_xref.parquet": ("Silver", "Crosswalk: 1M caption id to 100M caption id (same normalized text).",
                                           "(text_id_1m)", {
        "text_id_1m": "encord_text_id in the 1M split", "text_id_100m": "matching 100M id (smallest if several), NULL if none",
        "n_candidates": "how many 100M captions share the text"}),
    "silver/tables/item_xref.parquet": ("Silver", "Crosswalk: 1M item id to 100M item id (same modality, source_dataset and file_id).",
                                        "(modality, item_id_1m)", {
        "modality": "'image' or 'points'", "item_id_1m": "id in the 1M split", "item_id_100m": "id in the 100M split or NULL",
        "n_candidates": "number of 100M matches", "media_key": "the 1M item's media_key"}),
    "silver/tables/links/": ("Silver", "Machine links: one row per caption x modality x rank (unpivoted nn_k/data_groups.csv). "
                             "Partitioned by modality and rank.", "(text_uid, modality, rank)", {
        "text_uid": "100M encord_text_id as text", "text_id": "100M encord_text_id",
        "modality": "'image' or 'points' (partition column)", "rank": "k of nn_k: 1 = nearest neighbour (partition column)",
        "item_id": "encord_image_id / encord_points_id", "item_uid": "'<modality>:<item_id>'"}),
    "silver/tables/ratings.parquet": ("Silver", "Human judgments: triplets.csv rows where both modalities are image or points, "
                                      "joined to annotation_mapping.csv and mapped onto 100M ids.", "(rating_id)", {
        "rating_id": "'r' + line number in triplets.csv (stable across reruns)",
        "text_id_1m": "encord_text_id (1M split)",
        "text_uid": "100M caption id when the caption text exists there, else '1m-<id>'",
        "caption_in_100m": "true when the caption maps onto the 100M split",
        "paired_modality": "modality of the caption's own item", "paired_id_1m": "encord_paired_id",
        "paired_uid": "cross-split uid of the paired item",
        "annotated_modality": "modality of the candidate that was rated", "annotated_id_1m": "encord_annotated_id",
        "annotated_uid": "cross-split uid of the rated item", "annotated_in_100m": "true when the rated item maps onto 100M",
        "rating_code": "annotation: 1, 2 or 3", "rating_label": "label from annotation_mapping.csv (Good Match / Partial Match / No Match)",
        "rating_class": "Good / Partial / Bad (normalized class)", "rating_score": "Good 1.0, Partial 0.5, Bad 0.0"}),
    "silver/manifests/image_manifest.parquet": ("Silver", "One row per image in the media sample, failures included.", "(media_key)", {
        "status": "ok = passed every check; flagged = passed hard checks, failed a soft one (still standardized); "
                  "rejected = failed a hard check (no Silver copy); missing = empty or unreadable object",
        "checks_failed": "comma list: missing, corrupt, too_small, wrong_shape (hard); near_blank, extreme_aspect (soft)",
        "object_key": "standardized JPEG (RGB, longest side <= 512 px)", "metrics_json": "raw size, aspect, grey std, ..."}),
    "silver/manifests/points_manifest.parquet": ("Silver", "One row per point cloud in the media sample, failures included.", "(media_key)", {
        "status": "as for images",
        "checks_failed": "missing, corrupt, wrong_shape, too_few_points, nan_values, collapsed (hard); outlier_points, duplicate_points (soft)",
        "object_key": ".npz with points (2048 x 3 float32, centred, unit sphere) and colors when present"}),
    "silver/quality/quality_log.parquet": ("Silver", "Every quality finding.", "(check_name, issue_type, item_key)", {
        "check_name": "referential_integrity | media_validity | duplicates | provenance | coverage | conflicting_ratings | repeated_link_item",
        "issue_type": "finer reason inside the check", "table_name": "table the finding is about",
        "item_key": "row or item the finding is about", "severity": "error | warning | info", "detail": "human-readable reason",
        "checked_at": "run time"}),
    # ------------------------------------------------------------------ Gold
    "gold/ratings_batch.parquet": ("Gold", "Silver ratings minus the 10,000 held out for the stream.", "(rating_id)", {}),
    "gold/stream_holdout.parquet": ("Gold", "10,000 image-points ratings that only arrive through Kafka.", "(rating_id)", {}),
    "gold/rated_links.parquet": ("Gold", "Machine links (ranks loaded) that humans rated.", "(text_uid, item_uid, rating_id)", {}),
    "gold/precision_by_rank.parquet": ("Gold", "Share of rated links called Good / Partial / Bad, per modality and rank.",
                                       "(modality, rank)", {"n_links": "machine links at that rank in Silver",
                                                            "n_rated": "of which rated by humans"}),
    "gold/trust_by_source.parquet": ("Gold", "Same shares per source dataset; modality 'text' rows group by the caption's source.",
                                     "(source_dataset, modality)", {}),
    "gold/links_serving.parquet": ("Gold", "Serving subset for Cassandra: every link of captions with ratings or with media in the sample.",
                                   "(text_id, modality, rank, item_id)", {
        "trust_score": "human mean score if rated; else share_good + 0.5 share_partial at that modality and rank; else 0.5",
        "trust_basis": "human | rank_estimate | prior"}),
    "gold/issues.parquet": ("Gold", "Open quality issues (not info), at most 20,000 per type.", "(issue_type, detected_at, item_id)", {}),
    "gold/graph/judgments.parquet": ("Gold", "Judgments for Neo4j: 5,000 batch + 10,000 stream.", "(rating_id)", {}),
}


def main() -> None:
    con = duck()
    md = ["# Data contracts", "",
          "Generated by `python -m pipeline.contracts` from the Parquet files themselves, so names and types",
          "are the real ones. Producer of every Silver table: the Silver build; consumers: quality, Gold, loaders.",
          "Every Silver and Gold table is Parquet (ZSTD) in the `lake` bucket.", ""]
    for rel, (layer, what, key, desc) in TABLES.items():
        src = pq(rel.rstrip("/")) if not rel.endswith("/") else pq(rel.rstrip("/"))
        try:
            schema = con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()
            n = con.execute(f"SELECT count(*) FROM {src}").fetchone()[0]
        except Exception as e:
            log(f"skip {rel}: {str(e)[:80]}")
            continue
        md += [f"## {layer}: `{rel}`", "", what, "", f"Key: `{key}`. Rows in the last build: {n:,}.", "",
               "| column | type | meaning |", "|---|---|---|"]
        for col, typ, *_ in schema:
            md.append(f"| {col} | {typ} | {desc.get(col, '').replace('|', '/')} |")
        md.append("")
    out = REPO_ROOT / "contracts" / "data_contracts.md"
    out.write_text("\n".join(md), encoding="utf-8")
    log(f"wrote {out}")


if __name__ == "__main__":
    main()
