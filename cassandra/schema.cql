-- Gold serving tables in Cassandra. On Astra DB the keyspace is created in the
-- portal (Astra refuses CREATE KEYSPACE over CQL); elsewhere the loader creates it. Each table is
-- designed from the one query it answers; data is denormalized on purpose.

-- Q1: top images and 3D shapes for caption X, best first.
--   SELECT * FROM links_by_caption WHERE text_id = ?;
-- Partition = one caption: 3 ranks x 2 modalities = 6 rows (~2 KB).
CREATE TABLE IF NOT EXISTS links_by_caption (
    text_id        text,
    modality       text,
    rank           int,
    item_id        text,
    caption        text,
    source_dataset text,
    object_key     text,
    media_status   text,
    human_label    text,
    trust_score    double,
    trust_basis    text,
    PRIMARY KEY ((text_id), modality, rank, item_id)
) WITH CLUSTERING ORDER BY (modality ASC, rank ASC, item_id ASC);

-- Q2: which captions point to 3D shape (or image) Y?
--   SELECT * FROM links_by_item WHERE item_id = 'points:123';
-- item_id carries the modality ('image:..' / 'points:..') because image and
-- shape ids overlap. Partition = one item; hubs make this skewed (see report).
CREATE TABLE IF NOT EXISTS links_by_item (
    item_id     text,
    rank        int,
    text_id     text,
    modality    text,
    caption     text,
    trust_score double,
    human_label text,
    PRIMARY KEY ((item_id), rank, text_id)
) WITH CLUSTERING ORDER BY (rank ASC, text_id ASC);

-- Q3: how reliable is each rank, per modality?
--   SELECT * FROM precision_by_rank WHERE modality = 'points';
CREATE TABLE IF NOT EXISTS precision_by_rank (
    modality      text,
    rank          int,
    n_links       bigint,
    n_rated       bigint,
    n_good        bigint,
    n_partial     bigint,
    n_bad         bigint,
    share_good    double,
    share_partial double,
    share_bad     double,
    updated_at    timestamp,
    PRIMARY KEY ((modality), rank)
) WITH CLUSTERING ORDER BY (rank ASC);

-- Q4: how trustworthy is each source dataset?
--   SELECT * FROM trust_by_source WHERE source_dataset = 'COCO';
CREATE TABLE IF NOT EXISTS trust_by_source (
    source_dataset text,
    modality       text,
    n_rated        bigint,
    n_good         bigint,
    n_partial      bigint,
    n_bad          bigint,
    share_good     double,
    share_partial  double,
    share_bad      double,
    updated_at     timestamp,
    PRIMARY KEY ((source_dataset), modality)
);

-- Q5: open quality issues of a given type, newest first.
--   SELECT * FROM issues_by_type WHERE issue_type = ? LIMIT 50;
CREATE TABLE IF NOT EXISTS issues_by_type (
    issue_type  text,
    detected_at timestamp,
    item_id     text,
    table_name  text,
    severity    text,
    detail      text,
    PRIMARY KEY ((issue_type), detected_at, item_id)
) WITH CLUSTERING ORDER BY (detected_at DESC, item_id ASC);

-- Streaming sink: newest ratings of a caption.
--   SELECT * FROM ratings_by_caption WHERE text_id = ?;
CREATE TABLE IF NOT EXISTS ratings_by_caption (
    text_id        text,
    rated_at       timestamp,
    rating_id      text,
    item_id        text,
    modality       text,
    paired_item_id text,
    rating_code    int,
    rating_label   text,
    via            text,
    PRIMARY KEY ((text_id), rated_at, rating_id)
) WITH CLUSTERING ORDER BY (rated_at DESC, rating_id ASC);
