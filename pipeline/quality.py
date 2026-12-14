"""Quality: data-quality checks and the quality log.

Every finding becomes one row of silver/quality/quality_log.parquet:
    check_name, issue_type, table_name, item_key, severity, detail, checked_at
severity: error (row/file unusable), warning (usable but suspect), info (coverage facts).
A summary by check and severity goes to silver/quality/quality_summary.parquet
and outputs/quality_summary.md.

Checks
  referential_integrity  ids in links/ratings with no row in the lookups; ratings
                         that cannot be mapped onto the 100M split
  media_validity         manifest rows whose status is not ok
  duplicates             repeated captions; exact (sha256) and near (pHash)
                         duplicate images; repeated rating rows
  provenance             missing/unknown dataset_license, licence spelling
                         variants, unknown save_folder, missing source_dataset
  coverage               rated pairs that appear as machine links; links whose
                         item has media in the sample
  conflicting_ratings    (own) the same caption/item pair rated differently
  repeated_link_item     (own) one item retrieved at several ranks for one caption
  retrieval_hub          (own) one item retrieved for 10,000 or more captions

    python -m pipeline.quality
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from . import columns as C
from .common import OUTPUT_DIR, Lake, copy_to_parquet, duck, log, p, pq

LOG = "silver/quality/quality_log.parquet"
POPCOUNT = np.array([bin(x).count("1") for x in range(256)], dtype=np.uint8)


def _register(con, lake: Lake) -> bool:
    con.execute(f"CREATE OR REPLACE VIEW links AS SELECT * FROM {pq('silver/tables/links')}")
    for t in ("captions", "items", "ratings", "caption_xref", "item_xref"):
        con.execute(f"CREATE OR REPLACE VIEW {t} AS SELECT * FROM {pq(f'silver/tables/{t}.parquet')}")
    has_man = any(k.endswith(".parquet") for k in lake.list("silver/manifests/"))
    if has_man:
        con.execute(f"CREATE OR REPLACE VIEW manifests AS SELECT * FROM read_parquet('{p('silver/manifests')}/*.parquet', union_by_name=true)")
    return has_man


def _near_duplicate_pairs(con) -> pd.DataFrame:
    """Pairs of distinct images whose 64-bit pHash differ in <= 4 bits."""
    df = con.execute("SELECT media_key, phash, sha256 FROM manifests WHERE modality='image' AND phash IS NOT NULL").df()
    if len(df) < 2:
        return pd.DataFrame(columns=["a", "b", "dist"])
    h = np.array([int(x, 16) for x in df["phash"]], dtype=np.uint64)
    out = []
    for i in range(0, len(h), 2048):
        block = h[i:i + 2048, None] ^ h[None, :]
        dist = POPCOUNT[block.view(np.uint8)].reshape(*block.shape, 8).sum(-1)
        ii, jj = np.nonzero(dist <= 4)
        for a, b in zip(ii + i, jj):
            if a < b and df.sha256[a] != df.sha256[b]:
                out.append((df.media_key[a], df.media_key[b], int(dist[a - i, b])))
    return pd.DataFrame(out, columns=["a", "b", "dist"])


def build(con, lake: Lake) -> pd.DataFrame:
    has_man = _register(con, lake)
    parts = []

    def add(check: str, issue: str, table: str, severity: str, key_sql: str, detail_sql: str, from_sql: str):
        parts.append(f"""SELECT '{check}' AS check_name, '{issue}' AS issue_type, '{table}' AS table_name,
                                CAST({key_sql} AS VARCHAR) AS item_key, '{severity}' AS severity,
                                CAST({detail_sql} AS VARCHAR) AS detail {from_sql}""")

    # -- referential integrity -------------------------------------------
    add("referential_integrity", "link_caption_unknown", "links", "error", "l.text_uid",
        "'caption id not in infos/text.csv'",
        "FROM links l ANTI JOIN (SELECT CAST(text_id AS VARCHAR) t FROM captions WHERE split='100m') c ON c.t = l.text_uid")
    add("referential_integrity", "link_item_unknown", "links", "error", "l.text_uid || ' -> ' || l.item_uid",
        "'item id not in infos/' || l.modality || '.csv'",
        "FROM links l ANTI JOIN (SELECT item_uid FROM items WHERE split='100m') i ON i.item_uid = l.item_uid")
    add("referential_integrity", "link_item_null", "links", "error", "l.text_uid",
        "'null ' || l.modality || ' id at rank ' || l.rank", "FROM links l WHERE l.item_id IS NULL")
    add("referential_integrity", "rating_caption_unknown", "ratings", "error", "r.rating_id",
        "'text id ' || r.text_id_1m || ' not in 1M infos/text.csv'",
        "FROM ratings r ANTI JOIN (SELECT text_id FROM captions WHERE split='1m') c ON c.text_id = r.text_id_1m")
    for side in ("paired", "annotated"):
        add("referential_integrity", f"rating_{side}_unknown", "ratings", "error", "r.rating_id",
            f"r.{side}_modality || ' id ' || r.{side}_id_1m || ' not in 1M infos'",
            f"FROM ratings r ANTI JOIN (SELECT modality, item_id FROM items WHERE split='1m') i "
            f"ON i.modality = r.{side}_modality AND i.item_id = r.{side}_id_1m")
    add("referential_integrity", "rating_caption_not_in_100m", "ratings", "warning", "r.rating_id",
        "'caption text not found in the 100M split; rating cannot be compared with machine links'",
        "FROM ratings r WHERE NOT r.caption_in_100m")
    add("referential_integrity", "rating_item_not_in_100m", "ratings", "warning", "r.rating_id",
        "r.annotated_modality || ' ' || r.annotated_id_1m || ' has no 100M counterpart (source_dataset+file_id)'",
        "FROM ratings r WHERE NOT r.annotated_in_100m")
    add("referential_integrity", "rating_code_unknown", "ratings", "error", "r.rating_id",
        "'annotation code ' || coalesce(CAST(r.rating_code AS VARCHAR), 'NULL') || ' not in annotation_mapping.csv'",
        "FROM ratings r WHERE r.rating_label IS NULL")

    # -- media validity ----------------------------------------------------
    if has_man:
        for st in ("rejected", "missing"):
            add("media_validity", f"media_{st}", "manifests", "error", "m.media_key",
                "coalesce(m.checks_failed, '') || coalesce(': ' || m.detail, '')",
                f"FROM manifests m WHERE m.status = '{st}'")
        add("media_validity", "media_flagged", "manifests", "warning", "m.media_key",
            "m.checks_failed", "FROM manifests m WHERE m.status = 'flagged'")
        add("media_validity", "media_not_in_items", "manifests", "warning", "m.media_key",
            "'file in the sample has no row in infos/' || m.modality || '.csv'",
            "FROM manifests m WHERE m.item_uid IS NULL")

    # -- duplicates --------------------------------------------------------
    add("duplicates", "caption_repeated", "captions", "warning", "CAST(min_id AS VARCHAR)",
        "n || ' captions share this text (ids ' || ids || ')'",
        "FROM (SELECT min(text_id) min_id, count(*) n, string_agg(CAST(text_id AS VARCHAR), ',' ORDER BY text_id)[:200] ids "
        "FROM captions WHERE split='100m' GROUP BY caption_norm HAVING count(*) > 1)")
    if has_man:
        add("duplicates", "image_exact_duplicate", "manifests", "warning", "media_key",
            "'same sha256 as ' || first_key",
            "FROM (SELECT media_key, first_value(media_key) OVER (PARTITION BY sha256 ORDER BY media_key) first_key, "
            "row_number() OVER (PARTITION BY sha256 ORDER BY media_key) rn FROM manifests WHERE sha256 IS NOT NULL) WHERE rn > 1")
        near = _near_duplicate_pairs(con)
        con.register("near_pairs", near)
        add("duplicates", "image_near_duplicate", "manifests", "warning", "b",
            "'pHash within ' || dist || ' bits of ' || a", "FROM near_pairs")
    add("duplicates", "rating_repeated", "ratings", "warning", "rating_id",
        "'same triplet and code as ' || first_id",
        "FROM (SELECT rating_id, first_value(rating_id) OVER w first_id, row_number() OVER w rn FROM ratings "
        "WINDOW w AS (PARTITION BY text_id_1m, paired_id_1m, annotated_id_1m, rating_code ORDER BY rating_id)) WHERE rn > 1")

    # -- provenance --------------------------------------------------------
    for t in ("items", "captions"):
        add("provenance", "license_missing", t, "error",
            "split || ':' || " + ("item_uid" if t == "items" else "CAST(text_id AS VARCHAR)"),
            "'dataset_license is empty'", f"FROM {t} WHERE dataset_license IS NULL OR trim(dataset_license) = ''")
        add("provenance", "source_missing", t, "error",
            "split || ':' || " + ("item_uid" if t == "items" else "CAST(text_id AS VARCHAR)"),
            "'source_dataset is empty'", f"FROM {t} WHERE source_dataset IS NULL OR trim(source_dataset) = ''")
    # one row per licence spelling that is a variant of another spelling
    add("provenance", "license_spelling_variant", "items+captions", "warning", "lic",
        "'licence written ' || n_spellings || ' ways for the same licence: ' || spellings || ' (' || n_rows || ' rows)'",
        """FROM (SELECT regexp_replace(lower(dataset_license), '[^a-z0-9]', '', 'g') AS lic,
                        count(DISTINCT dataset_license) n_spellings,
                        string_agg(DISTINCT '"' || dataset_license || '"', ' | ') spellings, count(*) n_rows
                 FROM (SELECT dataset_license FROM items UNION ALL SELECT dataset_license FROM captions)
                 WHERE dataset_license IS NOT NULL GROUP BY 1 HAVING count(DISTINCT dataset_license) > 1)""")
    folders = ", ".join(f"'{f}'" for f in C.KNOWN_SAVE_FOLDERS)
    add("provenance", "save_folder_unknown", "items", "error", "split || ':' || item_uid",
        "'save_folder ' || coalesce(save_folder, 'NULL') || ' is not one of the documented folders'",
        f"FROM items WHERE save_folder IS NULL OR save_folder NOT IN ({folders})")

    # -- coverage (info rows: one per metric) --------------------------------
    add("coverage", "rated_pairs_in_links", "ratings", "info", "'rated_pairs_in_links'",
        "n_hit || ' of ' || n || ' rated caption/item pairs (' || round(100.0*n_hit/n, 2) || '%) appear as a machine link in ranks loaded'",
        "FROM (SELECT count(*) n, count(l.text_uid) n_hit FROM ratings r LEFT JOIN "
        "(SELECT DISTINCT text_uid, item_uid FROM links) l ON l.text_uid = r.text_uid AND l.item_uid = r.annotated_uid)")
    if has_man:
        add("coverage", "links_with_media", "links", "info", "'links_with_media_' || modality",
            "n_hit || ' of ' || n || ' ' || modality || ' links (' || round(100.0*n_hit/n, 3) || '%) point to an item in the media sample'",
            "FROM (SELECT l.modality, count(*) n, count(m.item_uid) n_hit FROM links l LEFT JOIN "
            "(SELECT DISTINCT item_uid FROM manifests WHERE item_uid IS NOT NULL) m USING (item_uid) GROUP BY 1)")
    add("coverage", "ratings_mapped_to_100m", "ratings", "info", "'ratings_mapped_to_100m'",
        "n_both || ' of ' || n || ' ratings have both caption and item in the 100M split'",
        "FROM (SELECT count(*) n, count(*) FILTER (caption_in_100m AND annotated_in_100m) n_both FROM ratings)")

    # -- own checks -----------------------------------------------------------
    add("conflicting_ratings", "pair_rated_differently", "ratings", "warning", "text_uid || ' -> ' || annotated_uid",
        "'rated ' || n || ' times with codes ' || codes",
        "FROM (SELECT text_uid, annotated_uid, count(*) n, string_agg(DISTINCT CAST(rating_code AS VARCHAR), ',') codes "
        "FROM ratings GROUP BY 1, 2 HAVING count(DISTINCT rating_code) > 1)")
    add("repeated_link_item", "same_item_several_ranks", "links", "warning", "text_uid || ' -> ' || item_uid",
        "'retrieved at ranks ' || ranks",
        "FROM (SELECT text_uid, item_uid, string_agg(CAST(rank AS VARCHAR), ',' ORDER BY rank) ranks "
        "FROM links GROUP BY 1, 2 HAVING count(*) > 1)")
    # (own) retrieval hubs: one item retrieved for an unusually large number of captions
    add("retrieval_hub", "item_retrieved_for_many_captions", "links", "warning", "item_uid",
        "'retrieved ' || n_links || ' times (' || n_rank1 || ' at rank 1)'",
        "FROM (SELECT item_uid, count(*) n_links, count(*) FILTER (WHERE rank = 1) n_rank1 "
        "FROM links GROUP BY 1 HAVING count(*) >= 10000)")

    sql = "SELECT *, now()::TIMESTAMPTZ AS checked_at FROM (" + " UNION ALL ".join(parts) + ")"
    n = copy_to_parquet(con, sql, LOG, lake)
    log(f"quality log: {n:,} rows")
    summary = con.execute(f"""
        SELECT check_name, issue_type, severity, count(*) AS issues
        FROM {pq(LOG)} GROUP BY ALL ORDER BY check_name, severity, issues DESC""").df()
    copy_to_parquet(con, f"SELECT check_name, issue_type, severity, count(*) AS issues FROM {pq(LOG)} GROUP BY ALL",
                    "silver/quality/quality_summary.parquet", lake)
    info = con.execute(f"SELECT issue_type, detail FROM {pq(LOG)} WHERE severity='info' ORDER BY 1").df()
    md = ["# Quality summary", "", "## Issue counts by check and severity", "", summary.to_markdown(index=False),
          "", "## Coverage", "", info.to_markdown(index=False), ""]
    (OUTPUT_DIR / "quality_summary.md").write_text("\n".join(md), encoding="utf-8")
    return summary


def main() -> None:
    con = duck()
    s = build(con, Lake())
    print(s.to_string(index=False))


if __name__ == "__main__":
    main()
