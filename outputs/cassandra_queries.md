# Cassandra queries: results and latency

## links_by_caption

`SELECT modality, rank, item_id, trust_score, trust_basis, human_label, object_key FROM links_by_caption WHERE text_id = '100187'`

6 rows, median 40.0 ms, p95 55.2 ms over 20 runs

| modality   |   rank | item_id       |   trust_score | trust_basis   | human_label   | object_key   |
|:-----------|-------:|:--------------|--------------:|:--------------|:--------------|:-------------|
| image      |      1 | image:894028  |        0.5    | prior         | nan           |              |
| image      |      2 | image:2195450 |        0.5    | prior         | nan           |              |
| image      |      3 | image:1815367 |        0.5    | prior         | nan           |              |
| points     |      1 | points:36281  |        0.9235 | rank_estimate | nan           |              |
| points     |      2 | points:495167 |        1      | human         | Good          |              |
| points     |      3 | points:267818 |        0.9175 | rank_estimate | nan           |              |

## links_by_item

`SELECT rank, text_id, trust_score, human_label FROM links_by_item WHERE item_id = 'points:36281'`

4 rows, median 37.6 ms, p95 47.6 ms over 20 runs

|   rank |   text_id |   trust_score | human_label   |
|-------:|----------:|--------------:|:--------------|
|      1 |    100187 |        0.9235 | nan           |
|      2 |    133927 |        0.9201 | nan           |
|      3 |    140654 |        0.9175 | nan           |
|      3 |    441940 |        1      | Good          |

## precision_by_rank

`SELECT modality, rank, n_rated, share_good, share_partial, share_bad FROM precision_by_rank WHERE modality = 'points'`

3 rows, median 43.2 ms, p95 64.7 ms over 20 runs

| modality   |   rank |   n_rated |   share_good |   share_partial |   share_bad |
|:-----------|-------:|----------:|-------------:|----------------:|------------:|
| points     |      1 |     13600 |       0.9235 |               0 |      0.0765 |
| points     |      2 |      9832 |       0.9201 |               0 |      0.0799 |
| points     |      3 |      7648 |       0.9175 |               0 |      0.0825 |

## trust_by_source

`SELECT source_dataset, modality, n_rated, share_good, share_bad FROM trust_by_source WHERE source_dataset = 'OpenShape'`

2 rows, median 39.3 ms, p95 52.6 ms over 20 runs

| source_dataset   | modality   |   n_rated |   share_good |   share_bad |
|:-----------------|:-----------|----------:|-------------:|------------:|
| OpenShape        | points     |    224296 |       0.8642 |      0.1358 |
| OpenShape        | text       |         4 |       1      |      0      |

## issues_by_type

`SELECT detected_at, item_id, severity, detail FROM issues_by_type WHERE issue_type = 'conflicting_ratings.pair_rated_differently' LIMIT 10`

10 rows, median 39.7 ms, p95 59.2 ms over 20 runs

| detected_at                | item_id                 | severity   | detail                       |
|:---------------------------|:------------------------|:-----------|:-----------------------------|
| 2026-12-14 01:21:32.275000 | 107297 -> points:305867 | warning    | rated 3 times with codes 3,1 |
| 2026-12-14 01:21:32.275000 | 107297 -> points:427047 | warning    | rated 3 times with codes 1,3 |
| 2026-12-14 01:21:32.275000 | 107360 -> points:276836 | warning    | rated 2 times with codes 3,1 |
| 2026-12-14 01:21:32.275000 | 107360 -> points:342734 | warning    | rated 2 times with codes 1,3 |
| 2026-12-14 01:21:32.275000 | 107360 -> points:371156 | warning    | rated 2 times with codes 1,3 |
| 2026-12-14 01:21:32.275000 | 107419 -> points:433866 | warning    | rated 2 times with codes 1,3 |
| 2026-12-14 01:21:32.275000 | 107532 -> points:38163  | warning    | rated 2 times with codes 1,3 |
| 2026-12-14 01:21:32.275000 | 107532 -> points:381975 | warning    | rated 2 times with codes 1,3 |
| 2026-12-14 01:21:32.275000 | 107532 -> points:45270  | warning    | rated 2 times with codes 1,3 |
| 2026-12-14 01:21:32.275000 | 111540 -> points:230305 | warning    | rated 3 times with codes 3,1 |

## ratings_by_caption

`SELECT rated_at, rating_id, item_id, rating_label, via FROM ratings_by_caption WHERE text_id = '100187' LIMIT 10`

2 rows, median 45.5 ms, p95 72.6 ms over 20 runs

| rated_at            | rating_id   | item_id       | rating_label   | via   |
|:--------------------|:------------|:--------------|:---------------|:------|
| 2025-01-01 00:00:00 | r0471702    | points:134449 | Good Match     | batch |
| 2025-01-01 00:00:00 | r0649660    | points:495167 | Good Match     | batch |

## Summary

| table              | param                                      |   rows |   p50_ms |   p95_ms |
|:-------------------|:-------------------------------------------|-------:|---------:|---------:|
| links_by_caption   | 100187                                     |      6 |    40.04 |    55.16 |
| links_by_item      | points:36281                               |      4 |    37.61 |    47.62 |
| precision_by_rank  | points                                     |      3 |    43.24 |    64.68 |
| trust_by_source    | OpenShape                                  |      2 |    39.32 |    52.63 |
| issues_by_type     | conflicting_ratings.pair_rated_differently |     10 |    39.67 |    59.23 |
| ratings_by_caption | 100187                                     |      2 |    45.54 |    72.58 |
