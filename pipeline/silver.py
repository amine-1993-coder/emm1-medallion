"""Silver: build the Silver tables with DuckDB SQL (ELT inside the lake).

Tables written to silver/tables/:
  captions/        one row per caption (both splits)                 key (split, text_id)
  items/           one row per image or 3D shape, joined to the manifests
  caption_xref     1M caption id -> 100M caption id (same caption text)
  item_xref        1M item id    -> 100M item id   (same save_folder/modality/file_name)
  links/           caption x modality x rank (partitioned by modality, rank)
  ratings          image<->points human judgments, joined to the rating codes
  sample_captions  the caption sample (all captions when SILVER_SAMPLE_CAPTIONS=0)

The two E-MM1 splits number their items separately, so ratings (1M ids) are
mapped onto the retrieval links (100M ids) through the crosswalks. Every
downstream key is a string uid: text_uid = '<100M id>' (or '1m-<id>' when the
caption is not in the 100M split), item_uid = '<modality>:<100M id>' (or
'<modality>:1m-<id>'). Unmapped rows are kept and flagged, never dropped.

    python -m pipeline.silver
"""
from __future__ import annotations

from . import columns as C
from .common import SILVER_SAMPLE_CAPTIONS, Lake, copy_to_parquet, duck, log, p, pq

BRONZE = "bronze/tables/parquet"


def _cols(con, view: str) -> set[str]:
    return {r[0] for r in con.execute(f"DESCRIBE {view}").fetchall()}


def _opt(cols: set[str], name: str, alias: str | None = None, typ: str = "VARCHAR") -> str:
    alias = alias or name
    return f"CAST({name} AS {typ}) AS {alias}" if name in cols else f"CAST(NULL AS {typ}) AS {alias}"


def _detect_mapping(con) -> tuple[str, str]:
    if C.MAP_CODE and C.MAP_LABEL:
        return C.MAP_CODE, C.MAP_LABEL
    desc = con.execute("DESCRIBE bronze_annotation_mapping").fetchall()
    ints = [r[0] for r in desc if any(t in r[1] for t in ("INT", "BIGINT", "SMALLINT", "TINYINT"))]
    txts = [r[0] for r in desc if "VARCHAR" in r[1]]
    if not ints or not txts:
        raise SystemExit(f"Cannot detect code/label columns in annotation_mapping: {desc}. Set MAP_CODE/MAP_LABEL in pipeline/columns.py")
    return ints[0], txts[0]


def register_bronze(con) -> None:
    names = ["text_infos_100m", "image_infos_100m", "points_infos_100m", "triplets_1m",
             "annotation_mapping_1m", "text_infos_1m", "image_infos_1m", "points_infos_1m"]
    for n in names:
        view = "bronze_" + n.replace("annotation_mapping_1m", "annotation_mapping")
        con.execute(f"CREATE OR REPLACE VIEW {view} AS SELECT * FROM read_parquet('{p(f'{BRONZE}/{n}.parquet')}', file_row_number=true)")
    from .common import NN_RANKS

    parts = [f"SELECT *, {k} AS nn_rank FROM read_parquet('{p(f'{BRONZE}/nn_{k}_data_groups.parquet')}')" for k in NN_RANKS]
    con.execute("CREATE OR REPLACE VIEW bronze_nn AS " + " UNION ALL BY NAME ".join(parts))


def build(con, lake: Lake) -> dict[str, int]:
    counts: dict[str, int] = {}
    register_bronze(con)

    # ---------- captions ------------------------------------------------
    sel = []
    for split in ("100m", "1m"):
        cols = _cols(con, f"bronze_text_infos_{split}")
        sel.append(f"""
            SELECT '{split}' AS split,
                   CAST({C.TEXT_ID} AS BIGINT) AS text_id,
                   CAST({C.CAPTION} AS VARCHAR) AS caption,
                   lower(trim(regexp_replace(CAST({C.CAPTION} AS VARCHAR), '\\s+', ' ', 'g'))) AS caption_norm,
                   {_opt(cols, C.SOURCE_DATASET)}, {_opt(cols, C.DATASET_LICENSE)}
            FROM bronze_text_infos_{split}""")
    captions_sql = " UNION ALL ".join(sel)
    counts["captions"] = copy_to_parquet(con, captions_sql, "silver/tables/captions.parquet", lake)
    con.execute(f"CREATE OR REPLACE VIEW captions AS SELECT * FROM {pq('silver/tables/captions.parquet')}")

    # ---------- crosswalks between the two splits --------------------------
    xref_cap = """
        SELECT o.text_id AS text_id_1m, min(h.text_id) AS text_id_100m, count(h.text_id) AS n_candidates
        FROM captions o LEFT JOIN captions h
          ON h.split = '100m' AND h.caption_norm = o.caption_norm
        WHERE o.split = '1m'
        GROUP BY o.text_id"""
    counts["caption_xref"] = copy_to_parquet(con, xref_cap, "silver/tables/caption_xref.parquet", lake)
    con.execute(f"CREATE OR REPLACE VIEW caption_xref AS SELECT * FROM {pq('silver/tables/caption_xref.parquet')}")

    item_sel = []
    for split in ("100m", "1m"):
        for mod, idcol in (("image", C.IMAGE_ID), ("points", C.POINTS_ID)):
            cols = _cols(con, f"bronze_{mod}_infos_{split}")
            extra = [c for c in cols if c not in {idcol, C.SOURCE_DATASET, C.DATASET_LICENSE, C.FILE_NAME, C.SAVE_FOLDER, C.FILE_ID, "file_row_number"}]
            item_sel.append(f"""
                SELECT '{split}' AS split, '{mod}' AS modality,
                       CAST({idcol} AS BIGINT) AS item_id,
                       {_opt(cols, C.SOURCE_DATASET)}, {_opt(cols, C.DATASET_LICENSE)},
                       {_opt(cols, C.SAVE_FOLDER)}, {_opt(cols, C.FILE_NAME)},
                       {_opt(cols, C.FILE_ID)},
                       to_json(struct_pack({', '.join(f'"{c}" := "{c}"' for c in extra) or 'none := NULL'})) AS extra_json
                FROM bronze_{mod}_infos_{split}""")
    con.execute("CREATE OR REPLACE TEMP TABLE items_raw AS " + " UNION ALL ".join(item_sel))
    con.execute("""CREATE OR REPLACE TEMP TABLE items_raw2 AS
        SELECT *, save_folder || '/' || modality || '/' || file_name AS media_key FROM items_raw""")
    # The splits share no ids, and images are stored under different file names
    # in each split, so items are matched on (modality, source_dataset, file_id):
    # the item's id or URL in its original dataset.
    xref_item = """
        SELECT o.modality, o.item_id AS item_id_1m, min(h.item_id) AS item_id_100m,
               count(h.item_id) AS n_candidates, o.media_key
        FROM items_raw2 o LEFT JOIN items_raw2 h
          ON h.split = '100m' AND h.modality = o.modality
         AND h.source_dataset = o.source_dataset AND h.file_id = o.file_id
        WHERE o.split = '1m'
        GROUP BY o.modality, o.item_id, o.media_key"""
    counts["item_xref"] = copy_to_parquet(con, xref_item, "silver/tables/item_xref.parquet", lake)
    con.execute(f"CREATE OR REPLACE VIEW item_xref AS SELECT * FROM {pq('silver/tables/item_xref.parquet')}")

    # ---------- ratings -------------------------------------------------
    code_col, label_col = _detect_mapping(con)
    con.execute(f"""CREATE OR REPLACE VIEW rating_codes AS
        SELECT CAST("{code_col}" AS INTEGER) AS code, CAST("{label_col}" AS VARCHAR) AS label FROM bronze_annotation_mapping""")
    ratings_sql = f"""
        SELECT 'r' || lpad(CAST(t.file_row_number + 1 AS VARCHAR), 7, '0') AS rating_id,  -- line N of triplets.csv
               CAST(t.{C.T_TEXT_ID} AS BIGINT) AS text_id_1m,
               COALESCE(CAST(cx.text_id_100m AS VARCHAR), '1m-' || CAST(t.{C.T_TEXT_ID} AS VARCHAR)) AS text_uid,
               cx.text_id_100m IS NOT NULL AS caption_in_100m,
               CAST(t.{C.T_PAIRED_MODALITY} AS VARCHAR) AS paired_modality,
               CAST(t.{C.T_PAIRED_ID} AS BIGINT) AS paired_id_1m,
               t.{C.T_PAIRED_MODALITY} || ':' || COALESCE(CAST(px.item_id_100m AS VARCHAR), '1m-' || CAST(t.{C.T_PAIRED_ID} AS VARCHAR)) AS paired_uid,
               CAST(t.{C.T_ANNOTATED_MODALITY} AS VARCHAR) AS annotated_modality,
               CAST(t.{C.T_ANNOTATED_ID} AS BIGINT) AS annotated_id_1m,
               t.{C.T_ANNOTATED_MODALITY} || ':' || COALESCE(CAST(ax.item_id_100m AS VARCHAR), '1m-' || CAST(t.{C.T_ANNOTATED_ID} AS VARCHAR)) AS annotated_uid,
               ax.item_id_100m IS NOT NULL AS annotated_in_100m,
               TRY_CAST(t.{C.T_ANNOTATION} AS INTEGER) AS rating_code,
               rc.label AS rating_label,
               CASE TRY_CAST(t.{C.T_ANNOTATION} AS INTEGER) WHEN 1 THEN 'Good' WHEN 2 THEN 'Partial' WHEN 3 THEN 'Bad' END AS rating_class,
               CASE TRY_CAST(t.{C.T_ANNOTATION} AS INTEGER) WHEN 1 THEN 1.0 WHEN 2 THEN 0.5 WHEN 3 THEN 0.0 END AS rating_score
        FROM bronze_triplets_1m t
        LEFT JOIN rating_codes rc ON rc.code = TRY_CAST(t.{C.T_ANNOTATION} AS INTEGER)
        LEFT JOIN caption_xref cx ON cx.text_id_1m = t.{C.T_TEXT_ID}
        LEFT JOIN item_xref px ON px.modality = t.{C.T_PAIRED_MODALITY} AND px.item_id_1m = t.{C.T_PAIRED_ID}
        LEFT JOIN item_xref ax ON ax.modality = t.{C.T_ANNOTATED_MODALITY} AND ax.item_id_1m = t.{C.T_ANNOTATED_ID}
        WHERE t.{C.T_PAIRED_MODALITY} IN ('image', 'points')
          AND t.{C.T_ANNOTATED_MODALITY} IN ('image', 'points')
          AND t.{C.T_PAIRED_MODALITY} <> t.{C.T_ANNOTATED_MODALITY}"""
    counts["ratings"] = copy_to_parquet(con, ratings_sql, "silver/tables/ratings.parquet", lake)
    counts["triplets_total"] = con.execute("SELECT count(*) FROM bronze_triplets_1m").fetchone()[0]
    con.execute(f"CREATE OR REPLACE VIEW ratings AS SELECT * FROM {pq('silver/tables/ratings.parquet')}")

    # ---------- caption sample -----------------------------------------
    # Rated captions first (they are what the trust metrics need), then a
    # deterministic hash-ordered fill up to SILVER_SAMPLE_CAPTIONS.
    limit = f"LIMIT {SILVER_SAMPLE_CAPTIONS}" if SILVER_SAMPLE_CAPTIONS > 0 else ""
    sample_sql = f"""
        WITH rated AS (SELECT DISTINCT TRY_CAST(text_uid AS BIGINT) AS text_id FROM ratings WHERE caption_in_100m)
        SELECT c.text_id, (r.text_id IS NOT NULL) AS has_rating
        FROM captions c LEFT JOIN rated r USING (text_id)
        WHERE c.split = '100m'
        ORDER BY has_rating DESC, hash(c.text_id)
        {limit}"""
    counts["sample_captions"] = copy_to_parquet(con, sample_sql, "silver/tables/sample_captions.parquet", lake)
    con.execute(f"CREATE OR REPLACE VIEW sample_captions AS SELECT * FROM {pq('silver/tables/sample_captions.parquet')}")

    # ---------- links (unpivoted) ---------------------------------------
    links_sql = f"""
        SELECT CAST(n.{C.NN_TEXT_ID} AS VARCHAR) AS text_uid,
               CAST(n.{C.NN_TEXT_ID} AS BIGINT) AS text_id,
               'image' AS modality, CAST(n.nn_rank AS TINYINT) AS rank,
               CAST(n.{C.NN_IMAGE_ID} AS BIGINT) AS item_id,
               'image:' || CAST(n.{C.NN_IMAGE_ID} AS VARCHAR) AS item_uid
        FROM bronze_nn n SEMI JOIN sample_captions s ON s.text_id = n.{C.NN_TEXT_ID}
        UNION ALL
        SELECT CAST(n.{C.NN_TEXT_ID} AS VARCHAR), CAST(n.{C.NN_TEXT_ID} AS BIGINT),
               'points', CAST(n.nn_rank AS TINYINT),
               CAST(n.{C.NN_POINTS_ID} AS BIGINT),
               'points:' || CAST(n.{C.NN_POINTS_ID} AS VARCHAR)
        FROM bronze_nn n SEMI JOIN sample_captions s ON s.text_id = n.{C.NN_TEXT_ID}"""
    counts["links"] = copy_to_parquet(con, links_sql, "silver/tables/links", lake, partition_by=["modality", "rank"])

    build_items(con, lake, counts)
    return counts


def build_items(con, lake: Lake, counts: dict[str, int] | None = None) -> None:
    """items = infos for both modalities and splits, joined to the media manifests (if any)."""
    counts = counts if counts is not None else {}
    if "items_raw2" not in {r[0] for r in con.execute("SHOW TABLES").fetchall()}:
        raise SystemExit("run the full silver build first")
    man_files = lake.list("silver/manifests/")
    has_man = any(k.endswith(".parquet") for k in man_files)
    man_sql = (f"SELECT modality, media_key, status, checks_failed, object_key, width, height, n_points, sha256, phash "
               f"FROM read_parquet('{p('silver/manifests')}/*.parquet', union_by_name=true)") if has_man else \
        "SELECT NULL::VARCHAR modality, NULL::VARCHAR media_key, NULL::VARCHAR status, NULL::VARCHAR checks_failed, " \
        "NULL::VARCHAR object_key, NULL::INT width, NULL::INT height, NULL::INT n_points, NULL::VARCHAR sha256, NULL::VARCHAR phash WHERE false"
    items_sql = f"""
        WITH man AS ({man_sql})
        SELECT i.split, i.modality, i.item_id,
               CASE WHEN i.split = '100m' THEN i.modality || ':' || CAST(i.item_id AS VARCHAR)
                    ELSE i.modality || ':' || COALESCE(CAST(x.item_id_100m AS VARCHAR), '1m-' || CAST(i.item_id AS VARCHAR)) END AS item_uid,
               i.source_dataset, i.dataset_license, i.save_folder, i.file_name, i.file_id, i.media_key, i.extra_json,
               m.status AS media_status, m.checks_failed, m.object_key, m.width, m.height, m.n_points,
               m.sha256 AS media_sha256, m.phash
        FROM items_raw2 i
        LEFT JOIN item_xref x ON i.split = '1m' AND x.modality = i.modality AND x.item_id_1m = i.item_id
        LEFT JOIN man m ON m.modality = i.modality AND m.media_key = i.media_key"""
    counts["items"] = copy_to_parquet(con, items_sql, "silver/tables/items.parquet", lake)


def main() -> None:
    lake = Lake()
    con = duck()
    counts = build(con, lake)
    log("Silver row counts:")
    for k, v in counts.items():
        print(f"  {k:<18} {v:>12,}")


if __name__ == "__main__":
    main()
