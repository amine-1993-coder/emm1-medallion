"""The trust graph in Neo4j 5 (local, Docker or AuraDB).

Model
  (:Caption  {text_id, text})
  (:Image    {item_id, object_key, width, height, status})
  (:Shape3D  {item_id, object_key, n_points, status})
  (:Source   {name, license})
  (:Judgment {rating_id, label, class, code, rated_at, via})      via = 'batch' | 'stream'
  (:Caption)-[:RETRIEVED {rank, trust}]->(:Image|:Shape3D)
  (:Judgment)-[:FOR]->(:Caption)
  (:Judgment)-[:PAIRED]->(:Image|:Shape3D)
  (:Judgment)-[:ANNOTATED]->(:Image|:Shape3D)
  (:Image|:Shape3D)-[:FROM]->(:Source)

Connection (.env): NEO4J_URI (bolt://localhost:7687 for a local or Docker DBMS,
neo4j+s://<id>.databases.neo4j.io for AuraDB), NEO4J_USER, NEO4J_PASSWORD.

    python -m pipeline.neo4j_graph constraints
    python -m pipeline.neo4j_graph load [--judgments 500] [--include-stream]
    python -m pipeline.neo4j_graph queries
    python -m pipeline.neo4j_graph counts
"""
from __future__ import annotations

import argparse
from datetime import datetime

import pandas as pd

from .common import OUTPUT_DIR, duck, env, log, pq

BATCH = 2000
LABEL = {"image": "Image", "points": "Shape3D"}

CONSTRAINTS = [
    "CREATE CONSTRAINT caption_id IF NOT EXISTS FOR (n:Caption) REQUIRE n.text_id IS UNIQUE",
    "CREATE CONSTRAINT image_id IF NOT EXISTS FOR (n:Image) REQUIRE n.item_id IS UNIQUE",
    "CREATE CONSTRAINT shape_id IF NOT EXISTS FOR (n:Shape3D) REQUIRE n.item_id IS UNIQUE",
    "CREATE CONSTRAINT source_name IF NOT EXISTS FOR (n:Source) REQUIRE n.name IS UNIQUE",
    "CREATE CONSTRAINT judgment_id IF NOT EXISTS FOR (n:Judgment) REQUIRE n.rating_id IS UNIQUE",
]

MERGE_JUDGMENTS = """
UNWIND $rows AS r
MERGE (j:Judgment {rating_id: r.rating_id})
  SET j.label = r.label, j.class = r.class, j.code = r.code, j.rated_at = r.rated_at, j.via = r.via
MERGE (c:Caption {text_id: r.text_id})
MERGE (j)-[:FOR]->(c)
FOREACH (_ IN CASE WHEN r.paired_modality = 'image' THEN [1] ELSE [] END |
  MERGE (p:Image {item_id: r.paired_item_id}) MERGE (j)-[:PAIRED]->(p))
FOREACH (_ IN CASE WHEN r.paired_modality = 'points' THEN [1] ELSE [] END |
  MERGE (p:Shape3D {item_id: r.paired_item_id}) MERGE (j)-[:PAIRED]->(p))
FOREACH (_ IN CASE WHEN r.annotated_modality = 'image' THEN [1] ELSE [] END |
  MERGE (a:Image {item_id: r.annotated_item_id}) MERGE (j)-[:ANNOTATED]->(a))
FOREACH (_ IN CASE WHEN r.annotated_modality = 'points' THEN [1] ELSE [] END |
  MERGE (a:Shape3D {item_id: r.annotated_item_id}) MERGE (j)-[:ANNOTATED]->(a))
"""


def driver():
    from neo4j import GraphDatabase

    return GraphDatabase.driver(env("NEO4J_URI", "bolt://localhost:7687"),
                                auth=(env("NEO4J_USER", "neo4j"), env("NEO4J_PASSWORD")))


def _db() -> str | None:
    return env("NEO4J_DATABASE", "") or None


def run(drv, q: str, **params):
    return drv.execute_query(q, params, database_=_db())


def unwind(drv, q: str, rows: list[dict], what: str) -> None:
    for i in range(0, len(rows), BATCH):
        run(drv, q, rows=rows[i:i + BATCH])
    log(f"  {what}: {len(rows):,}")


def _records(df: pd.DataFrame) -> list[dict]:
    df = df.astype(object).where(pd.notna(df), None)
    return df.to_dict("records")


def judgment_rows(df: pd.DataFrame) -> list[dict]:
    """Gold/stream rating rows -> parameters for MERGE_JUDGMENTS."""
    out = []
    for r in _records(df):
        ra = r.get("rated_at")
        out.append({"rating_id": r["rating_id"], "label": r.get("rating_label"), "class": r.get("rating_class"),
                    "code": r.get("rating_code"), "via": r.get("via"),
                    "rated_at": ra.isoformat() if isinstance(ra, datetime) else ra,
                    "text_id": r["text_uid"], "paired_modality": r["paired_uid"].split(":")[0],
                    "paired_item_id": r["paired_uid"], "annotated_modality": r["annotated_uid"].split(":")[0],
                    "annotated_item_id": r["annotated_uid"]})
    return out


def load(judgment_limit: int | None, include_stream: bool) -> None:
    con = duck()
    drv = driver()
    for c in CONSTRAINTS:
        run(drv, c)
    g = lambda t: con.execute(f"SELECT * FROM {pq(f'gold/graph/{t}.parquet')}").df()
    unwind(drv, "UNWIND $rows AS r MERGE (s:Source {name: r.name}) SET s.license = r.license, s.license_spellings = r.license_spellings",
           _records(g("sources")), "Source")
    unwind(drv, "UNWIND $rows AS r MERGE (c:Caption {text_id: r.text_id}) SET c.text = r.text", _records(g("captions")), "Caption")
    items = g("items")
    for mod, lab in LABEL.items():
        props = "i.object_key = r.object_key, i.status = r.status, " + \
                ("i.width = r.width, i.height = r.height" if mod == "image" else "i.n_points = r.n_points")
        unwind(drv, f"""UNWIND $rows AS r MERGE (i:{lab} {{item_id: r.item_uid}}) SET {props}
                        WITH i, r MERGE (s:Source {{name: coalesce(r.source_dataset, 'unknown')}}) MERGE (i)-[:FROM]->(s)""",
               _records(items[items.modality == mod]), lab)
    ret = g("retrieved")
    for mod, lab in LABEL.items():
        unwind(drv, f"""UNWIND $rows AS r MATCH (c:Caption {{text_id: r.text_uid}}) MATCH (i:{lab} {{item_id: r.item_uid}})
                        MERGE (c)-[x:RETRIEVED]->(i) SET x.rank = r.rank, x.trust = r.trust_score""",
               _records(ret[ret.modality == mod]), f"RETRIEVED->{lab}")
    j = g("judgments")
    if not include_stream:
        j = j[j.via == "batch"]
    if judgment_limit:
        j = j.head(judgment_limit)
    unwind(drv, MERGE_JUDGMENTS, judgment_rows(j), "Judgment (+FOR, PAIRED, ANNOTATED)")
    counts(drv)
    drv.close()


def counts(drv=None) -> pd.DataFrame:
    own = drv is None
    drv = drv or driver()
    nodes = run(drv, "MATCH (n) RETURN labels(n)[0] AS label, count(*) AS n ORDER BY label").records
    rels = run(drv, "MATCH ()-[r]->() RETURN type(r) AS type, count(*) AS n ORDER BY type").records
    df = pd.DataFrame([("node", r["label"], r["n"]) for r in nodes] + [("rel", r["type"], r["n"]) for r in rels],
                      columns=["kind", "label", "n"])
    print(df.to_string(index=False))
    print("total nodes", df[df.kind == "node"].n.sum(), "| total relationships", df[df.kind == "rel"].n.sum())
    if own:
        drv.close()
    return df


QUERIES = {
    "1_contradictions": ("Links the machine ranked first that humans rated a Bad (No) Match for the same caption", """
MATCH (c:Caption)-[r:RETRIEVED {rank: 1}]->(i)<-[:ANNOTATED]-(j:Judgment {class: 'Bad'})-[:FOR]->(c)
RETURN c.text_id AS text_id, left(c.text, 70) AS caption, labels(i)[0] AS kind, i.item_id AS item_id,
       r.trust AS trust, j.rating_id AS rating_id, j.via AS via
ORDER BY text_id LIMIT 25"""),
    "1b_contradiction_rate": ("Share of rated rank-1 links that humans call Bad", """
MATCH (c:Caption)-[r:RETRIEVED]->(i)<-[:ANNOTATED]-(j:Judgment)-[:FOR]->(c)
RETURN r.rank AS rank, count(*) AS rated_links,
       sum(CASE j.class WHEN 'Bad' THEN 1 ELSE 0 END) AS bad,
       round(1.0 * sum(CASE j.class WHEN 'Bad' THEN 1 ELSE 0 END) / count(*), 4) AS bad_share
ORDER BY rank"""),
    "2_hubness": ("The 20 items retrieved for the most captions", """
MATCH (c:Caption)-[r:RETRIEVED]->(i)
WITH i, count(DISTINCT c) AS captions
ORDER BY captions DESC LIMIT 20
OPTIONAL MATCH (i)<-[:ANNOTATED]-(j:Judgment)
RETURN labels(i)[0] AS kind, i.item_id AS item_id, captions, count(j) AS judgments,
       round(avg(CASE j.class WHEN 'Good' THEN 1.0 WHEN 'Partial' THEN 0.5 WHEN 'Bad' THEN 0.0 END), 3) AS mean_score
ORDER BY captions DESC"""),
    "2b_hubs_vs_rest": None,  # filled below
    "3_cross_modal_hops": ("Caption -> 3D shape -> other captions -> their images: share with a Good rating", """
MATCH (c:Caption {text_id: $text_id})-[:RETRIEVED]->(s:Shape3D)<-[:RETRIEVED]-(c2:Caption)-[:RETRIEVED]->(img:Image)
WHERE c2 <> c
WITH DISTINCT img
OPTIONAL MATCH (img)<-[:PAIRED|ANNOTATED]-(j:Judgment)
WITH img, collect(j.class) AS classes
RETURN count(img) AS images_reached,
       sum(CASE WHEN 'Good' IN classes THEN 1 ELSE 0 END) AS with_good_rating,
       sum(CASE WHEN size(classes) > 0 THEN 1 ELSE 0 END) AS with_any_rating"""),
    "3b_cross_modal_hops_all": ("Same three hops from every caption, via judged shapes", """
MATCH (c:Caption)-[:RETRIEVED]->(s:Shape3D)<-[:RETRIEVED]-(c2:Caption)-[:RETRIEVED]->(img:Image)
WHERE c2 <> c
WITH DISTINCT img
OPTIONAL MATCH (img)<-[:PAIRED|ANNOTATED]-(j:Judgment)
WITH img, collect(j.class) AS classes
RETURN count(img) AS images_reached,
       sum(CASE WHEN 'Good' IN classes THEN 1 ELSE 0 END) AS with_good_rating,
       round(1.0 * sum(CASE WHEN 'Good' IN classes THEN 1 ELSE 0 END) / count(img), 4) AS good_share"""),
    "3c_paired_image_hops": ("Caption -> judged shape -> other captions judging it -> their paired images", """
MATCH (c:Caption)<-[:FOR]-(:Judgment)-[:ANNOTATED]->(s:Shape3D)<-[:ANNOTATED]-(j2:Judgment)-[:FOR]->(c2:Caption)
WHERE c2 <> c
MATCH (j2)-[:PAIRED]->(img:Image)
WITH DISTINCT img, j2
RETURN count(DISTINCT img) AS images_reached,
       count(DISTINCT CASE WHEN j2.class = 'Good' THEN img END) AS via_good_judgment,
       round(1.0 * count(DISTINCT CASE WHEN j2.class = 'Good' THEN img END) / count(DISTINCT img), 4) AS good_share"""),
    "4_source_trust": ("Per Source: share of its items' judgments that are Good / Partial / Bad", """
MATCH (s:Source)<-[:FROM]-(i)<-[:ANNOTATED]-(j:Judgment)
RETURN s.name AS source, labels(i)[0] AS kind, count(j) AS judgments,
       round(1.0 * sum(CASE j.class WHEN 'Good' THEN 1 ELSE 0 END) / count(j), 4) AS share_good,
       round(1.0 * sum(CASE j.class WHEN 'Partial' THEN 1 ELSE 0 END) / count(j), 4) AS share_partial,
       round(1.0 * sum(CASE j.class WHEN 'Bad' THEN 1 ELSE 0 END) / count(j), 4) AS share_bad
ORDER BY judgments DESC"""),
    "5_contested_shapes": ("Own: shapes judged Good for one caption and Bad for another, and how often the machine retrieves them", """
MATCH (c1:Caption)<-[:FOR]-(:Judgment {class: 'Good'})-[:ANNOTATED]->(s:Shape3D)<-[:ANNOTATED]-(:Judgment {class: 'Bad'})-[:FOR]->(c2:Caption)
WITH s, collect(DISTINCT c1.text_id) AS good_for, collect(DISTINCT c2.text_id) AS bad_for
OPTIONAL MATCH (s)<-[r:RETRIEVED]-(:Caption)
RETURN s.item_id AS shape, size(good_for) AS good_for_captions, size(bad_for) AS bad_for_captions,
       count(r) AS times_retrieved, good_for[0..2] AS example_good, bad_for[0..2] AS example_bad
ORDER BY good_for_captions + bad_for_captions DESC LIMIT 15"""),
}

QUERIES["2b_hubs_vs_rest"] = ("Are hubs (top 20 items by in-degree) rated worse than other items?", """
MATCH (c:Caption)-[:RETRIEVED]->(i)
WITH i, count(DISTINCT c) AS deg ORDER BY deg DESC
WITH collect(i) AS ranked
WITH ranked[0..20] AS hubs
MATCH (j:Judgment)-[:ANNOTATED]->(x)
WITH x IN hubs AS is_hub, j
RETURN is_hub, count(j) AS judgments,
       round(avg(CASE j.class WHEN 'Good' THEN 1.0 WHEN 'Partial' THEN 0.5 WHEN 'Bad' THEN 0.0 END), 4) AS mean_score
ORDER BY is_hub DESC""")


def run_queries(names: list[str] | None = None) -> None:
    drv = driver()
    rec = run(drv, """MATCH (c:Caption)-[:RETRIEVED]->(s:Shape3D)<-[:RETRIEVED]-(c2:Caption)
                      WHERE c2 <> c RETURN c.text_id AS t, count(DISTINCT c2) AS n ORDER BY n DESC, t LIMIT 1""").records
    text_id = env("DEMO_TEXT_ID", "") or (rec[0]["t"] if rec else "0")
    md = ["# Neo4j queries", "", f"Starting caption for query 3: `{text_id}`", ""]
    for name, (title, q) in QUERIES.items():
        if names and not any(name.startswith(n) for n in names):
            continue
        res = run(drv, q, text_id=text_id)
        df = pd.DataFrame([r.data() for r in res.records])
        print(f"\n=== {name}: {title}\n{df.to_string(index=False) if len(df) else '(no rows)'}")
        md += [f"## {name}: {title}", "", "```cypher", q.strip(), "```", "",
               df.head(25).to_markdown(index=False) if len(df) else "_no rows_", ""]
    # Query 4 must agree with trust_by_source: recompute it in DuckDB over the same judgments.
    con = duck()
    j = run(drv, "MATCH (j:Judgment) RETURN j.rating_id AS rating_id").records
    con.register("gj", pd.DataFrame([r.data() for r in j]) if j else pd.DataFrame({"rating_id": pd.Series(dtype=str)}))
    chk = con.execute(f"""
        WITH r AS (SELECT rating_id, rating_class, annotated_modality, annotated_id_1m FROM {pq('silver/tables/ratings.parquet')})
        SELECT coalesce(i.source_dataset, 'unknown') AS source, count(*) AS judgments,
               round(avg((rating_class = 'Good')::INT), 4) AS share_good,
               round(avg((rating_class = 'Bad')::INT), 4) AS share_bad
        FROM r SEMI JOIN gj USING (rating_id)
        LEFT JOIN {pq('silver/tables/items.parquet')} i ON i.split = '1m' AND i.modality = r.annotated_modality AND i.item_id = r.annotated_id_1m
        GROUP BY 1 ORDER BY 2 DESC""").df()
    md += ["## Check: query 4 recomputed in DuckDB over the same judgments", "", chk.to_markdown(index=False), "",
           "Cassandra `trust_by_source` covers all batch ratings, so it differs only by sampling; the table above uses",
           "exactly the judgments in the graph and must match query 4.", ""]
    print("\n=== DuckDB check for query 4\n" + chk.to_string(index=False))
    (OUTPUT_DIR / "neo4j_queries.md").write_text("\n".join(md), encoding="utf-8")
    drv.close()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("action", choices=["constraints", "load", "queries", "counts", "wipe"])
    ap.add_argument("--judgments", type=int, default=None, help="cap on batch judgments (default: all 5,000)")
    ap.add_argument("--include-stream", action="store_true", help="also load the hold-out directly, without Kafka")
    ap.add_argument("--only", default=None, help="comma list of query name prefixes, e.g. 1,2")
    a = ap.parse_args()
    if a.action == "constraints":
        drv = driver()
        for c in CONSTRAINTS:
            run(drv, c)
        log("constraints created")
    elif a.action == "load":
        load(a.judgments, a.include_stream)
    elif a.action == "queries":
        run_queries(a.only.split(",") if a.only else None)
    elif a.action == "wipe":
        drv = driver()
        with drv.session(database=_db()) as ses:
            while ses.run("MATCH (n) WITH n LIMIT 10000 DETACH DELETE n RETURN count(*) AS k").single()["k"]:
                pass
        log("graph emptied")
    else:
        counts()


if __name__ == "__main__":
    main()
