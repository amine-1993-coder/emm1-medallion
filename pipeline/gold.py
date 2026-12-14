"""Gold tables, trust metrics and the serving / graph subsets.

Outputs under gold/:
  ratings_batch.parquet     ratings used for Gold (everything except the hold-out)
  stream_holdout.parquet    10,000 ratings that only arrive later through Kafka
  rated_links.parquet       machine links that a human rated (batch ratings)
  precision_by_rank.parquet modality x rank: share Good / Partial / Bad
  trust_by_source.parquet   source dataset x modality: share Good / Partial / Bad
  links_serving.parquet     detail rows for Cassandra (serving subset) with trust score
  ratings_by_caption.parquet
  issues.parquet            open quality issues for Cassandra
  graph/*.parquet           node and relationship tables for Neo4j
  graph_budget.parquet      node / relationship counts, checked before loading

Trust score of a link (0..1):
  * the link was rated by humans  -> mean rating score (Good 1, Partial 0.5, Bad 0)
  * not rated, rank has ratings   -> expected score at that modality and rank:
                                     share_good + 0.5 * share_partial
  * no ratings at that rank       -> 0.5 (no evidence either way), trust_basis='prior'

    python -m pipeline.gold
"""
from __future__ import annotations

from .common import OUTPUT_DIR, Lake, copy_to_parquet, duck, log, p, pq

HOLDOUT = 10_000
GRAPH_BATCH = 5_000
ISSUES_PER_TYPE = 20_000
SHARE_COLS = """
    count(*) AS n_rated,
    count(*) FILTER (rating_class = 'Good')    AS n_good,
    count(*) FILTER (rating_class = 'Partial') AS n_partial,
    count(*) FILTER (rating_class = 'Bad')     AS n_bad,
    round(count(*) FILTER (rating_class = 'Good')    / count(*), 4) AS share_good,
    round(count(*) FILTER (rating_class = 'Partial') / count(*), 4) AS share_partial,
    round(count(*) FILTER (rating_class = 'Bad')     / count(*), 4) AS share_bad,
    round(avg(rating_score), 4) AS mean_score"""


def register(con, lake: Lake) -> None:
    con.execute(f"CREATE OR REPLACE VIEW links AS SELECT * FROM {pq('silver/tables/links')}")
    for t in ("captions", "items", "ratings"):
        con.execute(f"CREATE OR REPLACE VIEW {t} AS SELECT * FROM {pq(f'silver/tables/{t}.parquet')}")
    con.execute(f"CREATE OR REPLACE VIEW quality_log AS SELECT * FROM {pq('silver/quality/quality_log.parquet')}")


def split_holdout(con, lake: Lake) -> int:
    n = con.execute("SELECT count(*) FROM ratings WHERE rating_label IS NOT NULL").fetchone()[0]
    k = HOLDOUT if n >= 2 * HOLDOUT else n // 2
    con.execute(f"""CREATE OR REPLACE TEMP TABLE holdout_ids AS
        SELECT rating_id FROM ratings WHERE paired_modality IN ('image','points') AND annotated_modality IN ('image','points')
        ORDER BY hash(rating_id || 'holdout') LIMIT {k}""")
    copy_to_parquet(con, "SELECT r.* FROM ratings r SEMI JOIN holdout_ids h USING (rating_id) ORDER BY rating_id",
                    "gold/stream_holdout.parquet", lake)
    return copy_to_parquet(con, "SELECT r.* FROM ratings r ANTI JOIN holdout_ids h USING (rating_id)",
                           "gold/ratings_batch.parquet", lake)


def metrics_sql(ratings_view: str) -> dict[str, str]:
    """SQL for the two aggregates; reused by the streaming refresh job."""
    rated_links = f"""
        SELECT l.text_uid, l.modality, l.rank, l.item_uid, r.rating_id, r.rating_class, r.rating_score
        FROM links l JOIN {ratings_view} r
          ON r.text_uid = l.text_uid AND r.annotated_uid = l.item_uid AND r.rating_label IS NOT NULL"""
    precision = f"""
        WITH rl AS ({rated_links}),
             tot AS (SELECT modality, rank, count(*) AS n_links FROM links GROUP BY ALL)
        SELECT t.modality, CAST(t.rank AS INTEGER) AS rank, t.n_links,
               coalesce(a.n_rated, 0) AS n_rated, coalesce(a.n_good, 0) AS n_good,
               coalesce(a.n_partial, 0) AS n_partial, coalesce(a.n_bad, 0) AS n_bad,
               a.share_good, a.share_partial, a.share_bad, a.mean_score,
               now()::TIMESTAMPTZ AS updated_at
        FROM tot t LEFT JOIN (SELECT modality, rank, {SHARE_COLS} FROM rl GROUP BY ALL) a USING (modality, rank)
        ORDER BY 1, 2"""
    by_source = f"""
        WITH item_src AS (SELECT item_uid, any_value(source_dataset ORDER BY split) AS source_dataset
                          FROM items GROUP BY 1),
             cap_src AS (SELECT CASE split WHEN '100m' THEN CAST(text_id AS VARCHAR)
                                           ELSE '1m-' || CAST(text_id AS VARCHAR) END AS text_uid,
                                source_dataset FROM captions),
             rr AS (SELECT r.rating_class, r.rating_score, r.annotated_modality,
                           i.source_dataset AS item_source, c.source_dataset AS caption_source
                    FROM {ratings_view} r
                    LEFT JOIN item_src i ON i.item_uid = r.annotated_uid
                    LEFT JOIN cap_src c ON c.text_uid = r.text_uid
                    WHERE r.rating_label IS NOT NULL)
        SELECT coalesce(item_source, 'unknown') AS source_dataset, annotated_modality AS modality, {SHARE_COLS},
               now()::TIMESTAMPTZ AS updated_at
        FROM rr GROUP BY ALL
        UNION ALL
        SELECT coalesce(caption_source, 'unknown'), 'text', {SHARE_COLS}, now()::TIMESTAMPTZ
        FROM rr GROUP BY ALL
        ORDER BY 2, 1"""
    return {"rated_links": rated_links, "precision": precision, "by_source": by_source}


def build(con, lake: Lake) -> dict[str, int]:
    register(con, lake)
    c: dict[str, int] = {}
    c["ratings_batch"] = split_holdout(con, lake)
    c["stream_holdout"] = con.execute(f"SELECT count(*) FROM {pq('gold/stream_holdout.parquet')}").fetchone()[0]
    con.execute(f"CREATE OR REPLACE VIEW ratings_batch AS SELECT * FROM {pq('gold/ratings_batch.parquet')}")
    sql = metrics_sql("ratings_batch")
    c["rated_links"] = copy_to_parquet(con, sql["rated_links"], "gold/rated_links.parquet", lake)
    c["precision_by_rank"] = copy_to_parquet(con, sql["precision"], "gold/precision_by_rank.parquet", lake)
    c["trust_by_source"] = copy_to_parquet(con, sql["by_source"], "gold/trust_by_source.parquet", lake)

    # ---- serving subset: captions with ratings + captions linked to the media sample
    con.execute(f"""CREATE OR REPLACE TEMP TABLE serving_captions AS
        SELECT DISTINCT text_uid FROM ratings_batch WHERE caption_in_100m
        UNION
        SELECT DISTINCT l.text_uid FROM links l JOIN items i ON i.item_uid = l.item_uid AND i.split = '100m'
        WHERE i.object_key IS NOT NULL""")
    links_serving = f"""
        WITH pr AS (SELECT * FROM {pq('gold/precision_by_rank.parquet')}),
             hr AS (SELECT text_uid, item_uid, avg(rating_score) AS human_score,
                           string_agg(DISTINCT rating_class, ',') AS human_label, count(*) AS n_human
                    FROM {pq('gold/rated_links.parquet')} GROUP BY ALL)
        SELECT l.text_uid AS text_id, l.modality, CAST(l.rank AS INTEGER) AS rank, l.item_uid AS item_id,
               cap.caption, i.source_dataset, i.dataset_license, i.object_key, i.media_status,
               hr.human_label, hr.n_human,
               CASE WHEN hr.human_score IS NOT NULL THEN hr.human_score
                    WHEN pr.n_rated > 0 THEN round(pr.share_good + 0.5 * pr.share_partial, 4)
                    ELSE 0.5 END AS trust_score,
               CASE WHEN hr.human_score IS NOT NULL THEN 'human'
                    WHEN pr.n_rated > 0 THEN 'rank_estimate' ELSE 'prior' END AS trust_basis
        FROM links l
        SEMI JOIN serving_captions s ON s.text_uid = l.text_uid
        LEFT JOIN captions cap ON cap.split = '100m' AND cap.text_id = l.text_id
        LEFT JOIN items i ON i.split = '100m' AND i.item_uid = l.item_uid
        LEFT JOIN hr ON hr.text_uid = l.text_uid AND hr.item_uid = l.item_uid
        LEFT JOIN pr ON pr.modality = l.modality AND pr.rank = l.rank"""
    c["links_serving"] = copy_to_parquet(con, links_serving, "gold/links_serving.parquet", lake)

    c["ratings_by_caption"] = copy_to_parquet(con, """
        SELECT r.text_uid AS text_id, TIMESTAMPTZ '2025-01-01 00:00:00+00' AS rated_at, r.rating_id,
               r.annotated_uid AS item_id, r.annotated_modality AS modality, r.paired_uid AS paired_item_id,
               r.rating_code, r.rating_label, 'batch' AS via
        FROM ratings_batch r WHERE r.rating_label IS NOT NULL""", "gold/ratings_by_caption.parquet", lake)

    c["issues"] = copy_to_parquet(con, f"""
        SELECT check_name || '.' || issue_type AS issue_type, checked_at AS detected_at, item_key AS item_id,
               table_name, severity, detail
        FROM quality_log WHERE severity <> 'info'
        QUALIFY row_number() OVER (PARTITION BY issue_type ORDER BY item_key) <= {ISSUES_PER_TYPE}""",
        "gold/issues.parquet", lake)

    c.update(build_graph(con, lake))
    return c


def build_graph(con, lake: Lake) -> dict[str, int]:
    """Curated Neo4j subset: 5,000 batch ratings + the 10,000 streamed ones, the
    captions and items they mention, and the top-2 images and top-2 shapes per caption."""
    c = {}
    # half of the batch sample are ratings of machine links (so the contradiction
    # query has material), the rest are drawn at random; deterministic.
    con.execute(f"""CREATE OR REPLACE TEMP TABLE g_batch AS
        WITH linked AS (SELECT DISTINCT rating_id FROM {pq('gold/rated_links.parquet')}),
             ranked AS (SELECT r.*, (l.rating_id IS NOT NULL) AS is_linked,
                               row_number() OVER (PARTITION BY (l.rating_id IS NOT NULL) ORDER BY hash(r.rating_id || 'graph')) AS rn
                        FROM ratings_batch r LEFT JOIN linked l USING (rating_id) WHERE r.rating_label IS NOT NULL)
        SELECT * EXCLUDE (is_linked, rn), 'batch' AS via FROM ranked
        WHERE (is_linked AND rn <= {GRAPH_BATCH // 2}) OR (NOT is_linked AND rn <= {GRAPH_BATCH - GRAPH_BATCH // 2})""")
    con.execute(f"""CREATE OR REPLACE TEMP TABLE g_judg AS
        SELECT rating_id, text_uid, paired_uid, annotated_uid, rating_code, rating_label, rating_class, via,
               CASE via WHEN 'batch' THEN TIMESTAMPTZ '2025-01-01 00:00:00+00' END AS rated_at
        FROM (SELECT * FROM g_batch
              UNION ALL BY NAME SELECT *, 'stream' AS via FROM {pq('gold/stream_holdout.parquet')})""")
    con.execute("CREATE OR REPLACE TEMP TABLE g_caps AS SELECT DISTINCT text_uid FROM g_judg")
    con.execute("""CREATE OR REPLACE TEMP TABLE g_ret AS
        SELECT l.text_uid, l.item_uid, l.modality, CAST(l.rank AS INTEGER) AS rank
        FROM links l SEMI JOIN g_caps USING (text_uid) WHERE l.rank <= 2""")
    con.execute(f"""CREATE OR REPLACE TEMP TABLE g_ret2 AS
        SELECT g.*, s.trust_score FROM g_ret g
        LEFT JOIN {pq('gold/links_serving.parquet')} s ON s.text_id = g.text_uid AND s.item_id = g.item_uid""")
    con.execute("""CREATE OR REPLACE TEMP TABLE g_item_ids AS
        SELECT paired_uid AS item_uid FROM g_judg UNION SELECT annotated_uid FROM g_judg UNION SELECT item_uid FROM g_ret2""")
    # items: 100M row when the uid is a 100M id, else the 1M row
    con.execute("""CREATE OR REPLACE TEMP TABLE g_items AS
        SELECT g.item_uid, split_part(g.item_uid, ':', 1) AS modality,
               any_value(i.source_dataset ORDER BY i.split) AS source_dataset,
               any_value(i.dataset_license ORDER BY i.split) AS dataset_license,
               any_value(i.object_key ORDER BY i.object_key NULLS LAST) AS object_key,
               any_value(i.width) AS width, any_value(i.height) AS height, any_value(i.n_points) AS n_points,
               coalesce(any_value(i.media_status ORDER BY i.media_status NULLS LAST), 'not_in_sample') AS status
        FROM g_item_ids g LEFT JOIN items i ON i.item_uid = g.item_uid GROUP BY 1, 2""")
    con.execute("""CREATE OR REPLACE TEMP TABLE g_captions AS
        SELECT g.text_uid AS text_id, coalesce(h.caption, o.caption) AS text
        FROM g_caps g
        LEFT JOIN captions h ON h.split = '100m' AND CAST(h.text_id AS VARCHAR) = g.text_uid
        LEFT JOIN captions o ON o.split = '1m' AND '1m-' || CAST(o.text_id AS VARCHAR) = g.text_uid""")
    con.execute("""CREATE OR REPLACE TEMP TABLE g_sources AS
        SELECT coalesce(source_dataset, 'unknown') AS name, mode(dataset_license) AS license,
               string_agg(DISTINCT dataset_license, ' | ') AS license_spellings
        FROM g_items GROUP BY 1""")
    out = {
        "captions": "SELECT * FROM g_captions",
        "items": "SELECT * FROM g_items",
        "sources": "SELECT * FROM g_sources",
        "judgments": "SELECT * FROM g_judg",
        "retrieved": "SELECT * FROM g_ret2",
    }
    for name, sql in out.items():
        c[f"graph_{name}"] = copy_to_parquet(con, sql, f"gold/graph/{name}.parquet", lake)

    budget = """
        SELECT 'node' AS kind, 'Caption' AS label, count(*) AS n FROM g_captions
        UNION ALL SELECT 'node', 'Image', count(*) FROM g_items WHERE modality = 'image'
        UNION ALL SELECT 'node', 'Shape3D', count(*) FROM g_items WHERE modality = 'points'
        UNION ALL SELECT 'node', 'Source', count(*) FROM g_sources
        UNION ALL SELECT 'node', 'Judgment', count(*) FROM g_judg
        UNION ALL SELECT 'rel', 'RETRIEVED', count(*) FROM g_ret2
        UNION ALL SELECT 'rel', 'FOR', count(*) FROM g_judg
        UNION ALL SELECT 'rel', 'PAIRED', count(*) FROM g_judg
        UNION ALL SELECT 'rel', 'ANNOTATED', count(*) FROM g_judg
        UNION ALL SELECT 'rel', 'FROM', count(*) FROM g_items"""
    copy_to_parquet(con, budget, "gold/graph_budget.parquet", lake)
    b = con.execute(budget).df()
    tot = b.groupby("kind")["n"].sum()
    md = ["# Neo4j size budget (computed in DuckDB before loading)", "", b.to_markdown(index=False), "",
          f"Total nodes: {tot.get('node', 0):,} (AuraDB Free cap 200,000)",
          f"Total relationships: {tot.get('rel', 0):,} (cap 400,000; target ~200,000)", ""]
    (OUTPUT_DIR / "graph_budget.md").write_text("\n".join(md), encoding="utf-8")
    print("\n".join(md))
    return c


def main() -> None:
    con = duck()
    lake = Lake()
    counts = build(con, lake)
    log("Gold row counts:")
    for k, v in counts.items():
        print(f"  {k:<22} {v:>10,}")
    print(con.execute(f"SELECT * EXCLUDE (updated_at) FROM {pq('gold/precision_by_rank.parquet')}").df().to_string(index=False))
    print(con.execute(f"SELECT * EXCLUDE (updated_at) FROM {pq('gold/trust_by_source.parquet')}").df().to_string(index=False))
    for name in ("precision_by_rank", "trust_by_source"):
        df = con.execute(f"SELECT * EXCLUDE (updated_at) FROM {pq(f'gold/{name}.parquet')}").df()
        (OUTPUT_DIR / f"{name}.md").write_text(df.to_markdown(index=False) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
