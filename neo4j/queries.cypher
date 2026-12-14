// Neo4j trust graph: constraints, loader statement and the five queries.
// Run from Python with `python -m pipeline.neo4j_graph`; copied here for the report.

// ---- constraints (created before any load)
CREATE CONSTRAINT caption_id IF NOT EXISTS FOR (n:Caption) REQUIRE n.text_id IS UNIQUE;
CREATE CONSTRAINT image_id IF NOT EXISTS FOR (n:Image) REQUIRE n.item_id IS UNIQUE;
CREATE CONSTRAINT shape_id IF NOT EXISTS FOR (n:Shape3D) REQUIRE n.item_id IS UNIQUE;
CREATE CONSTRAINT source_name IF NOT EXISTS FOR (n:Source) REQUIRE n.name IS UNIQUE;
CREATE CONSTRAINT judgment_id IF NOT EXISTS FOR (n:Judgment) REQUIRE n.rating_id IS UNIQUE;

// ---- judgment merge (batch load and stream sink; $rows from Python)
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
  MERGE (a:Shape3D {item_id: r.annotated_item_id}) MERGE (j)-[:ANNOTATED]->(a));

// ---- 1_contradictions: Links the machine ranked first that humans rated a Bad (No) Match for the same caption
MATCH (c:Caption)-[r:RETRIEVED {rank: 1}]->(i)<-[:ANNOTATED]-(j:Judgment {class: 'Bad'})-[:FOR]->(c)
RETURN c.text_id AS text_id, left(c.text, 70) AS caption, labels(i)[0] AS kind, i.item_id AS item_id,
       r.trust AS trust, j.rating_id AS rating_id, j.via AS via
ORDER BY text_id LIMIT 25;

// ---- 1b_contradiction_rate: Share of rated rank-1 links that humans call Bad
MATCH (c:Caption)-[r:RETRIEVED]->(i)<-[:ANNOTATED]-(j:Judgment)-[:FOR]->(c)
RETURN r.rank AS rank, count(*) AS rated_links,
       sum(CASE j.class WHEN 'Bad' THEN 1 ELSE 0 END) AS bad,
       round(1.0 * sum(CASE j.class WHEN 'Bad' THEN 1 ELSE 0 END) / count(*), 4) AS bad_share
ORDER BY rank;

// ---- 2_hubness: The 20 items retrieved for the most captions
MATCH (c:Caption)-[r:RETRIEVED]->(i)
WITH i, count(DISTINCT c) AS captions
ORDER BY captions DESC LIMIT 20
OPTIONAL MATCH (i)<-[:ANNOTATED]-(j:Judgment)
RETURN labels(i)[0] AS kind, i.item_id AS item_id, captions, count(j) AS judgments,
       round(avg(CASE j.class WHEN 'Good' THEN 1.0 WHEN 'Partial' THEN 0.5 WHEN 'Bad' THEN 0.0 END), 3) AS mean_score
ORDER BY captions DESC;

// ---- 2b_hubs_vs_rest: Are hubs (top 20 items by in-degree) rated worse than other items?
MATCH (c:Caption)-[:RETRIEVED]->(i)
WITH i, count(DISTINCT c) AS deg ORDER BY deg DESC
WITH collect(i) AS ranked
WITH ranked[0..20] AS hubs
MATCH (j:Judgment)-[:ANNOTATED]->(x)
WITH x IN hubs AS is_hub, j
RETURN is_hub, count(j) AS judgments,
       round(avg(CASE j.class WHEN 'Good' THEN 1.0 WHEN 'Partial' THEN 0.5 WHEN 'Bad' THEN 0.0 END), 4) AS mean_score
ORDER BY is_hub DESC;

// ---- 3_cross_modal_hops: Caption -> 3D shape -> other captions -> their images: share with a Good rating
MATCH (c:Caption {text_id: $text_id})-[:RETRIEVED]->(s:Shape3D)<-[:RETRIEVED]-(c2:Caption)-[:RETRIEVED]->(img:Image)
WHERE c2 <> c
WITH DISTINCT img
OPTIONAL MATCH (img)<-[:PAIRED|ANNOTATED]-(j:Judgment)
WITH img, collect(j.class) AS classes
RETURN count(img) AS images_reached,
       sum(CASE WHEN 'Good' IN classes THEN 1 ELSE 0 END) AS with_good_rating,
       sum(CASE WHEN size(classes) > 0 THEN 1 ELSE 0 END) AS with_any_rating;

// ---- 3b_cross_modal_hops_all: Same three hops from every caption, via judged shapes
MATCH (c:Caption)-[:RETRIEVED]->(s:Shape3D)<-[:RETRIEVED]-(c2:Caption)-[:RETRIEVED]->(img:Image)
WHERE c2 <> c
WITH DISTINCT img
OPTIONAL MATCH (img)<-[:PAIRED|ANNOTATED]-(j:Judgment)
WITH img, collect(j.class) AS classes
RETURN count(img) AS images_reached,
       sum(CASE WHEN 'Good' IN classes THEN 1 ELSE 0 END) AS with_good_rating,
       round(1.0 * sum(CASE WHEN 'Good' IN classes THEN 1 ELSE 0 END) / count(img), 4) AS good_share;

// ---- 3c_paired_image_hops: Caption -> judged shape -> other captions judging it -> their paired images
MATCH (c:Caption)<-[:FOR]-(:Judgment)-[:ANNOTATED]->(s:Shape3D)<-[:ANNOTATED]-(j2:Judgment)-[:FOR]->(c2:Caption)
WHERE c2 <> c
MATCH (j2)-[:PAIRED]->(img:Image)
WITH DISTINCT img, j2
RETURN count(DISTINCT img) AS images_reached,
       count(DISTINCT CASE WHEN j2.class = 'Good' THEN img END) AS via_good_judgment,
       round(1.0 * count(DISTINCT CASE WHEN j2.class = 'Good' THEN img END) / count(DISTINCT img), 4) AS good_share;

// ---- 4_source_trust: Per Source: share of its items' judgments that are Good / Partial / Bad
MATCH (s:Source)<-[:FROM]-(i)<-[:ANNOTATED]-(j:Judgment)
RETURN s.name AS source, labels(i)[0] AS kind, count(j) AS judgments,
       round(1.0 * sum(CASE j.class WHEN 'Good' THEN 1 ELSE 0 END) / count(j), 4) AS share_good,
       round(1.0 * sum(CASE j.class WHEN 'Partial' THEN 1 ELSE 0 END) / count(j), 4) AS share_partial,
       round(1.0 * sum(CASE j.class WHEN 'Bad' THEN 1 ELSE 0 END) / count(j), 4) AS share_bad
ORDER BY judgments DESC;

// ---- 5_contested_shapes: Own: shapes judged Good for one caption and Bad for another, and how often the machine retrieves them
MATCH (c1:Caption)<-[:FOR]-(:Judgment {class: 'Good'})-[:ANNOTATED]->(s:Shape3D)<-[:ANNOTATED]-(:Judgment {class: 'Bad'})-[:FOR]->(c2:Caption)
WITH s, collect(DISTINCT c1.text_id) AS good_for, collect(DISTINCT c2.text_id) AS bad_for
OPTIONAL MATCH (s)<-[r:RETRIEVED]-(:Caption)
RETURN s.item_id AS shape, size(good_for) AS good_for_captions, size(bad_for) AS bad_for_captions,
       count(r) AS times_retrieved, good_for[0..2] AS example_good, bad_for[0..2] AS example_bad
ORDER BY good_for_captions + bad_for_captions DESC LIMIT 15;
