# Design decisions

Notable decisions, each with the reason behind it.

| Decision | Reason |
|---|---|
| Keys are string uids: `text_uid`, and `item_uid` = `<modality>:<id>` | The 100M and 1M splits number captions and items separately (no id is shared), and image ids overlap shape ids. Ratings are mapped onto 100M ids through crosswalks; unmapped ones keep a `1m-` prefix instead of being dropped. |
| Items are matched across splits on `(modality, source_dataset, file_id)` | Images are stored under different file names and folders in each split, so `save_folder/file_name` matches nothing for images; `file_id` (the item's id in its source dataset) matches 86k images and all 183k shared shapes. |
| `links_by_item` partition key carries the modality (`points:123`) | Image and shape ids overlap; a bare id would merge two items into one partition. |
| Rating code 3 keeps its file label "No Match" and is classed "Bad" | `annotation_mapping.csv` labels it "No Match"; both the label and the normalized class are kept (`rating_label`, `rating_class`). |
| Batch ratings get `rated_at` = 2025-01-01 in Cassandra and Neo4j | The source has no rating time; only streamed ratings carry a real timestamp. |
| Full-volume runs use `SILVER_SAMPLE_CAPTIONS=0` and `DUCKDB_MEMORY=6GB` | The 7M-caption, 40M-link Silver build fits on one machine when DuckDB can spill to disk; the quality pass then takes about 20 minutes. |
| Quality check `retrieval_hub`: items retrieved for 10,000 or more captions | The full run shows 191 such items; three shapes serve about 742,500 captions each. Hubs distort precision and deserve review. |
| `cassandra_db partitions` measures whole-partition reads | Shows latency stays near one round trip up to about 100 rows and grows roughly linearly beyond, which motivates bucketing large partitions. |
| A forced reload of `issues_by_type` truncates the table first | `detected_at` is part of the key, so a reload would add a second copy of every issue instead of overwriting it. |
| `load_points` reads OpenShape's pickled-dict `.npy` files (xyz + rgb) | OpenShape training files are pickled dicts, not arrays; a strict array loader rejects every one as corrupt. |
| `tests/make_broken_media.py` writes planted faults to `_broken_tests/` | Real media is mostly clean; planted faults show every check firing. The folder ties to no item, so its files are also flagged `media_not_in_items`. |
| Bronze verifies media against a published `SHA256SUMS.txt` when present | Proves the landing is byte-exact and keeps any accompanying tables raw in Bronze. |
| `cassandra_db media` upserts only the rows that link to media | A full reload would double the write budget. `links_by_item` is written shuffled at 16 concurrent writes, because hub partitions (thousands of rows) stall 64 concurrent writes issued in file order. |
