# Neo4j queries

Starting caption for query 3: `216789`

## 1_contradictions: Links the machine ranked first that humans rated a Bad (No) Match for the same caption

```cypher
MATCH (c:Caption)-[r:RETRIEVED {rank: 1}]->(i)<-[:ANNOTATED]-(j:Judgment {class: 'Bad'})-[:FOR]->(c)
RETURN c.text_id AS text_id, left(c.text, 70) AS caption, labels(i)[0] AS kind, i.item_id AS item_id,
       r.trust AS trust, j.rating_id AS rating_id, j.via AS via
ORDER BY text_id LIMIT 25
```

|   text_id | caption                                                              | kind    | item_id       |    trust | rating_id   | via    |
|----------:|:---------------------------------------------------------------------|:--------|:--------------|---------:|:------------|:-------|
|    110253 | A WHITE HOSE WITH A BLUE NECKLACE ON HIS NECK                        | Shape3D | points:520153 | 0        | r0496218    | batch  |
|    110548 | Black and white photo of people reclining on various wooden surfaces | Shape3D | points:411487 | 0.9235   | r0526353    | stream |
|    111540 | A man holding a white frisbee in his right hand.                     | Shape3D | points:230305 | 0.666667 | r0557230    | batch  |
|    118567 | Two toothbrushes handing from a store display shelf.                 | Shape3D | points:225223 | 0        | r0520245    | batch  |
|    121016 | A hand is holding a remote control with a wristband.                 | Shape3D | points:493969 | 0        | r0654514    | batch  |
|    125496 | a person standing on a robotic surf board                            | Shape3D | points:102973 | 0        | r0623528    | batch  |
|    127300 | A magenta toothbrush sits next to a pair of pliers.                  | Shape3D | points:439558 | 0.9235   | r0519676    | stream |
|    130906 | there is a bed with a comforter that has the statue of liberty       | Shape3D | points:4805   | 0        | r0563747    | batch  |
|    131171 | A yellow surf board sits on a balcony overlooking the ocean.         | Shape3D | points:255517 | 0        | r0571502    | batch  |
|    134282 | A group of little girls sitting next to each other.                  | Shape3D | points:32178  | 0        | r0544673    | batch  |
|    137476 | A rice cake is topped with green garnish.                            | Shape3D | points:267171 | 0        | r0483771    | batch  |
|    144926 | A wall full of pictures in frames of various subject matters.        | Shape3D | points:462408 | 0        | r0624255    | batch  |
|    153424 | A lady swinging tennis racket near a treadmill.                      | Shape3D | points:512292 | 0        | r0609430    | batch  |
|      1562 | Some highly cultural objects on display in this well lit room.       | Shape3D | points:164395 | 0        | r0495658    | batch  |
|    161590 | A person flies a large yellow kite on a field.                       | Shape3D | points:513403 | 0        | r0667008    | batch  |
|    162766 | A street full of brick buildings and a tall clock tower.             | Shape3D | points:343300 | 0        | r0652987    | batch  |
|    169767 | A woman that is holding a green paper.                               | Shape3D | points:116767 | 0        | r0649376    | batch  |
|    182932 | Beams of light shine on the wall to the downstairs bathroom.         | Shape3D | points:291795 | 0        | r0476019    | batch  |
|     19534 | A statue standing over a traffic light next to a giant spider.       | Shape3D | points:432647 | 0        | r0562217    | batch  |
|    196960 | THERE ARE PEOPLE PLAYING IN THE BAND TOGETHER                        | Shape3D | points:38911  | 0.9235   | r0502990    | stream |
|    197254 | A work room area with a wood stove and metal pots.                   | Shape3D | points:399801 | 0.9235   | r0523683    | stream |
|     20267 | A brown plane is parked at air port                                  | Shape3D | points:153523 | 0        | r0486301    | batch  |
|    204631 | The man is laying next to a stack of books.                          | Shape3D | points:111244 | 0        | r0626130    | batch  |
|    210489 | Two airplanes in stunt flights emit red and blue exhaust.            | Shape3D | points:356758 | 0        | r0482668    | batch  |
|    214475 | A large plane dropping red liquid out of it.                         | Shape3D | points:106725 | 0        | r0524346    | batch  |

## 1b_contradiction_rate: Share of rated rank-1 links that humans call Bad

```cypher
MATCH (c:Caption)-[r:RETRIEVED]->(i)<-[:ANNOTATED]-(j:Judgment)-[:FOR]->(c)
RETURN r.rank AS rank, count(*) AS rated_links,
       sum(CASE j.class WHEN 'Bad' THEN 1 ELSE 0 END) AS bad,
       round(1.0 * sum(CASE j.class WHEN 'Bad' THEN 1 ELSE 0 END) / count(*), 4) AS bad_share
ORDER BY rank
```

|   rank |   rated_links |   bad |   bad_share |
|-------:|--------------:|------:|------------:|
|      1 |          1686 |   141 |      0.0836 |
|      2 |          1237 |    88 |      0.0711 |

## 2_hubness: The 20 items retrieved for the most captions

```cypher
MATCH (c:Caption)-[r:RETRIEVED]->(i)
WITH i, count(DISTINCT c) AS captions
ORDER BY captions DESC LIMIT 20
OPTIONAL MATCH (i)<-[:ANNOTATED]-(j:Judgment)
RETURN labels(i)[0] AS kind, i.item_id AS item_id, captions, count(j) AS judgments,
       round(avg(CASE j.class WHEN 'Good' THEN 1.0 WHEN 'Partial' THEN 0.5 WHEN 'Bad' THEN 0.0 END), 3) AS mean_score
ORDER BY captions DESC
```

| kind    | item_id       |   captions |   judgments |   mean_score |
|:--------|:--------------|-----------:|------------:|-------------:|
| Shape3D | points:486341 |         27 |           1 |            1 |
| Shape3D | points:409145 |         22 |           0 |          nan |
| Shape3D | points:371172 |         21 |           0 |          nan |
| Shape3D | points:525031 |         20 |           0 |          nan |
| Shape3D | points:53983  |         20 |           0 |          nan |
| Shape3D | points:370455 |         19 |           0 |          nan |
| Shape3D | points:374113 |         18 |           0 |          nan |
| Shape3D | points:146166 |         18 |           0 |          nan |
| Shape3D | points:147145 |         16 |           2 |            1 |
| Shape3D | points:258621 |         15 |           0 |          nan |
| Shape3D | points:152417 |         14 |           0 |          nan |
| Shape3D | points:386052 |         14 |           0 |          nan |
| Shape3D | points:385361 |         14 |           0 |          nan |
| Shape3D | points:246149 |         14 |           0 |          nan |
| Shape3D | points:375964 |         13 |           0 |          nan |
| Shape3D | points:242039 |         13 |           0 |          nan |
| Shape3D | points:42080  |         13 |           1 |            1 |
| Shape3D | points:244174 |         12 |           0 |          nan |
| Shape3D | points:217509 |         12 |           3 |            1 |
| Shape3D | points:221229 |         12 |           1 |            1 |

## 2b_hubs_vs_rest: Are hubs (top 20 items by in-degree) rated worse than other items?

```cypher
MATCH (c:Caption)-[:RETRIEVED]->(i)
WITH i, count(DISTINCT c) AS deg ORDER BY deg DESC
WITH collect(i) AS ranked
WITH ranked[0..20] AS hubs
MATCH (j:Judgment)-[:ANNOTATED]->(x)
WITH x IN hubs AS is_hub, j
RETURN is_hub, count(j) AS judgments,
       round(avg(CASE j.class WHEN 'Good' THEN 1.0 WHEN 'Partial' THEN 0.5 WHEN 'Bad' THEN 0.0 END), 4) AS mean_score
ORDER BY is_hub DESC
```

| is_hub   |   judgments |   mean_score |
|:---------|------------:|-------------:|
| True     |           8 |       1      |
| False    |       14992 |       0.8769 |

## 3_cross_modal_hops: Caption -> 3D shape -> other captions -> their images: share with a Good rating

```cypher
MATCH (c:Caption {text_id: $text_id})-[:RETRIEVED]->(s:Shape3D)<-[:RETRIEVED]-(c2:Caption)-[:RETRIEVED]->(img:Image)
WHERE c2 <> c
WITH DISTINCT img
OPTIONAL MATCH (img)<-[:PAIRED|ANNOTATED]-(j:Judgment)
WITH img, collect(j.class) AS classes
RETURN count(img) AS images_reached,
       sum(CASE WHEN 'Good' IN classes THEN 1 ELSE 0 END) AS with_good_rating,
       sum(CASE WHEN size(classes) > 0 THEN 1 ELSE 0 END) AS with_any_rating
```

|   images_reached |   with_good_rating |   with_any_rating |
|-----------------:|-------------------:|------------------:|
|               71 |                  0 |                 0 |

## 3b_cross_modal_hops_all: Same three hops from every caption, via judged shapes

```cypher
MATCH (c:Caption)-[:RETRIEVED]->(s:Shape3D)<-[:RETRIEVED]-(c2:Caption)-[:RETRIEVED]->(img:Image)
WHERE c2 <> c
WITH DISTINCT img
OPTIONAL MATCH (img)<-[:PAIRED|ANNOTATED]-(j:Judgment)
WITH img, collect(j.class) AS classes
RETURN count(img) AS images_reached,
       sum(CASE WHEN 'Good' IN classes THEN 1 ELSE 0 END) AS with_good_rating,
       round(1.0 * sum(CASE WHEN 'Good' IN classes THEN 1 ELSE 0 END) / count(img), 4) AS good_share
```

|   images_reached |   with_good_rating |   good_share |
|-----------------:|-------------------:|-------------:|
|            18404 |                  0 |            0 |

## 3c_paired_image_hops: Caption -> judged shape -> other captions judging it -> their paired images

```cypher
MATCH (c:Caption)<-[:FOR]-(:Judgment)-[:ANNOTATED]->(s:Shape3D)<-[:ANNOTATED]-(j2:Judgment)-[:FOR]->(c2:Caption)
WHERE c2 <> c
MATCH (j2)-[:PAIRED]->(img:Image)
WITH DISTINCT img, j2
RETURN count(DISTINCT img) AS images_reached,
       count(DISTINCT CASE WHEN j2.class = 'Good' THEN img END) AS via_good_judgment,
       round(1.0 * count(DISTINCT CASE WHEN j2.class = 'Good' THEN img END) / count(DISTINCT img), 4) AS good_share
```

|   images_reached |   via_good_judgment |   good_share |
|-----------------:|--------------------:|-------------:|
|             1725 |                1572 |       0.9113 |

## 4_source_trust: Per Source: share of its items' judgments that are Good / Partial / Bad

```cypher
MATCH (s:Source)<-[:FROM]-(i)<-[:ANNOTATED]-(j:Judgment)
RETURN s.name AS source, labels(i)[0] AS kind, count(j) AS judgments,
       round(1.0 * sum(CASE j.class WHEN 'Good' THEN 1 ELSE 0 END) / count(j), 4) AS share_good,
       round(1.0 * sum(CASE j.class WHEN 'Partial' THEN 1 ELSE 0 END) / count(j), 4) AS share_partial,
       round(1.0 * sum(CASE j.class WHEN 'Bad' THEN 1 ELSE 0 END) / count(j), 4) AS share_bad
ORDER BY judgments DESC
```

| source    | kind    |   judgments |   share_good |   share_partial |   share_bad |
|:----------|:--------|------------:|-------------:|----------------:|------------:|
| OpenShape | Shape3D |       15000 |        0.877 |               0 |       0.123 |

## 5_contested_shapes: Own: shapes judged Good for one caption and Bad for another, and how often the machine retrieves them

```cypher
MATCH (c1:Caption)<-[:FOR]-(:Judgment {class: 'Good'})-[:ANNOTATED]->(s:Shape3D)<-[:ANNOTATED]-(:Judgment {class: 'Bad'})-[:FOR]->(c2:Caption)
WITH s, collect(DISTINCT c1.text_id) AS good_for, collect(DISTINCT c2.text_id) AS bad_for
OPTIONAL MATCH (s)<-[r:RETRIEVED]-(:Caption)
RETURN s.item_id AS shape, size(good_for) AS good_for_captions, size(bad_for) AS bad_for_captions,
       count(r) AS times_retrieved, good_for[0..2] AS example_good, bad_for[0..2] AS example_bad
ORDER BY good_for_captions + bad_for_captions DESC LIMIT 15
```

| shape         |   good_for_captions |   bad_for_captions |   times_retrieved | example_good           | example_bad            |
|:--------------|--------------------:|-------------------:|------------------:|:-----------------------|:-----------------------|
| points:513687 |                   2 |                  1 |                 0 | ['518014', '135199']   | ['497486']             |
| points:165600 |                   2 |                  1 |                 1 | ['231727', '35742']    | ['252449']             |
| points:413435 |                   1 |                  2 |                 1 | ['3001414']            | ['3093348', '3061449'] |
| points:181428 |                   2 |                  1 |                 0 | ['3099202', '3099203'] | ['145530']             |
| points:124428 |                   2 |                  1 |                 0 | ['3073472', '3153002'] | ['3086663']            |
| points:460835 |                   1 |                  1 |                 1 | ['278510']             | ['29817']              |
| points:311130 |                   1 |                  1 |                 2 | ['276582']             | ['217852']             |
| points:31033  |                   1 |                  1 |                 2 | ['3090420']            | ['3020897']            |
| points:465043 |                   1 |                  1 |                 0 | ['65093']              | ['420607']             |
| points:330667 |                   1 |                  1 |                 0 | ['91944']              | ['350183']             |
| points:322773 |                   1 |                  1 |                 1 | ['24524']              | ['96349']              |
| points:512430 |                   1 |                  1 |                 2 | ['168291']             | ['514814']             |
| points:275596 |                   1 |                  1 |                 2 | ['373786']             | ['3029320']            |
| points:26298  |                   1 |                  1 |                 2 | ['3111971']            | ['3139900']            |
| points:491765 |                   1 |                  1 |                 0 | ['34462']              | ['236924']             |

## Check: query 4 recomputed in DuckDB over the same judgments

| source    |   judgments |   share_good |   share_bad |
|:----------|------------:|-------------:|------------:|
| OpenShape |       15000 |        0.877 |       0.123 |

Cassandra `trust_by_source` covers all batch ratings, so it differs only by sampling; the table above uses
exactly the judgments in the graph and must match query 4.
