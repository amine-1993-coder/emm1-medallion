# E-MM1 Multimodal Medallion Pipeline

How far can machine-made links between captions, images and 3D shapes be trusted?
This project builds a Bronze → Silver → Gold lakehouse over the
[E-MM1](https://github.com/encord-team/E-MM1) dataset, measures retrieval quality
against human ratings, streams new ratings through Kafka, serves query-first tables
from Cassandra and models trust as a graph in Neo4j.

```
E-MM1 CSVs ──► Bronze (MinIO: raw CSV + Parquet copy + load log with SHA-256)
media files ─► Bronze media ──► validate_media ──► Silver media + manifests
                     DuckDB SQL (ELT) ──► Silver tables + quality log
                                     └──► Gold metrics ──► Cassandra
                                                     └──► Neo4j
held-out ratings ─► Kafka judgments.raw ─► validator ─► judgments.clean ─► Parquet / Cassandra / Neo4j sinks
                                                    └─► judgments.dlq (with reasons)
```

## Highlights

- **ELT for tables, ETL for media.** CSVs land unchanged and are transformed with DuckDB SQL inside
  the lake; images and point clouds are validated and standardized in Python on the way to Silver.
- **Quality log, nothing silently dropped.** Referential integrity, duplicates, provenance, coverage,
  media validity, conflicting ratings and retrieval hubs, each with a severity.
- **Trust metrics.** Human precision by neighbour rank and by source, and a per-link trust score.
- **Streaming with a dead-letter queue.** A validating consumer routes every message to a clean or
  DLQ topic and commits offsets only after routing (at-least-once, idempotent sinks).
- **Query-first Cassandra tables** (one partition per query) with a logged write budget.
- **A trust graph in Neo4j** where each human judgment is a node.

## Repository layout

| Path | Purpose |
|---|---|
| `docker-compose.yml` | Kafka (single broker, KRaft) and MinIO |
| `pipeline/common.py` | settings from `.env`, MinIO and DuckDB wiring |
| `pipeline/columns.py` | source CSV column names in one place |
| `pipeline/inspect_headers.py` | records the real CSV headers in `contracts/observed_headers.md` |
| `pipeline/bronze.py` | lands CSVs and media unchanged, Parquet copies, load logs, checksum verification |
| `pipeline/silver.py` | captions, items, links, ratings and cross-split crosswalks (DuckDB SQL) |
| `pipeline/validate_media.py` | media checks, standardized media, manifests |
| `pipeline/quality.py` | quality checks → `silver/quality/quality_log.parquet` |
| `pipeline/gold.py` | stream hold-out, trust metrics, serving subset, graph subset and budget |
| `cassandra/schema.cql`, `pipeline/cassandra_db.py` | tables, loader with write budget, timed queries |
| `pipeline/kafka_stream.py` | topics, producer with fault injection, validating consumer, report |
| `pipeline/stream_sinks.py` | Parquet, Cassandra and Neo4j sinks and the periodic aggregate refresh |
| `pipeline/neo4j_graph.py`, `neo4j/queries.cypher` | constraints, `MERGE` loader, analysis queries |
| `pipeline/contracts.py` | writes `contracts/data_contracts.md` from the Parquet schemas |
| `scripts/fetch_csvs.sh`, `scripts/fetch_csvs.ps1` | clone E-MM1 and pull only the CSVs in scope |
| `tests/make_broken_media.py` | writes deliberately broken media files so every media check fires |
| `outputs/` | reports from a full-volume reference run |

## Requirements

- Linux, macOS or Windows; 16 GB RAM recommended for the full-volume run, about 20 GB free disk
- Docker with Docker Compose
- Python 3.11 (the Cassandra driver has no Windows event loop on newer versions)
- Git with Git LFS
- A Cassandra target: a [DataStax Astra DB](https://astra.datastax.com) serverless database,
  or any Cassandra 4+ cluster
- Neo4j 5: a local DBMS, the `neo4j:5` Docker image, or AuraDB

## Quick start

Commands are shown for bash; PowerShell equivalents are noted where they differ.
Run everything from the repository root.

```bash
# 1. Environment
python3.11 -m venv .venv
source .venv/bin/activate            # PowerShell: .\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
cp .env.example .env                 # PowerShell: copy .env.example .env
# edit .env: MinIO password, Cassandra and Neo4j credentials

# 2. Services
docker compose up -d                 # Kafka on 9092, MinIO on 9000 (console http://localhost:9001)

# 3. Source data (about 3 GB for ranks 1-3), cloned into ./data
scripts/fetch_csvs.sh                # PowerShell: .\scripts\fetch_csvs.ps1
python -m pipeline.inspect_headers

# 4. Bronze (re-runnable: unchanged files are skipped)
python -m pipeline.bronze

# 5. Silver, media, quality
python -m pipeline.silver
python -m pipeline.validate_media --modality image  --limit 0     # 0 = every file
python -m pipeline.validate_media --modality points --limit 0
python -m pipeline.silver            # again, so items pick up the media manifests
python -m pipeline.quality           # outputs/quality_summary.md

# 6. Gold and contracts
python -m pipeline.gold              # outputs/precision_by_rank.md, trust_by_source.md, graph_budget.md
python -m pipeline.contracts

# 7. Cassandra
python -m pipeline.cassandra_db schema
python -m pipeline.cassandra_db load         # add --limit 10000 for a quick sample run
python -m pipeline.cassandra_db queries      # outputs/cassandra_queries.md
python -m pipeline.cassandra_db partitions   # latency against partition size
python -m pipeline.cassandra_db budget

# 8. Neo4j
python -m pipeline.neo4j_graph constraints
python -m pipeline.neo4j_graph load
python -m pipeline.neo4j_graph queries       # outputs/neo4j_queries.md

# 9. Streaming (each consumer in its own terminal, or with --idle-exit for a scripted run)
python -m pipeline.kafka_stream topics
python -m pipeline.kafka_stream validate
python -m pipeline.stream_sinks parquet
python -m pipeline.stream_sinks cassandra
python -m pipeline.stream_sinks neo4j
python -m pipeline.stream_sinks refresh --every 120
python -m pipeline.kafka_stream produce --rate 50
python -m pipeline.kafka_stream report       # DLQ counts against outputs/injection_log.csv
```

Every step is idempotent: Bronze skips unchanged files, Silver and Gold rewrite their folders,
Cassandra writes are upserts (a second full load needs `--force`), and Neo4j uses `MERGE` on
constrained ids. `python -m pipeline.kafka_stream reset` clears the stream for a fresh run.

## Configuration

All settings live in `.env` (see `.env.example`). The most useful ones:

| Variable | Default | Meaning |
|---|---|---|
| `SILVER_SAMPLE_CAPTIONS` | `100000` | captions in the Silver sample; `0` processes the full dataset |
| `NN_RANKS` | `1,2,3` | neighbour ranks to process (E-MM1 ships `nn_1` to `nn_16`) |
| `DUCKDB_MEMORY` | `3GB` | DuckDB memory limit; use 6GB or more for the full dataset |
| `LAKE_URI` | `s3://lake` | set to a local folder, e.g. `./lake_local`, to run the batch steps without MinIO |
| `CASSANDRA_DETAIL_CAP` | `2000000` | cap on detail rows written to Cassandra |

## Media files (optional)

E-MM1 publishes metadata, not media. To validate media, place image and point-cloud files under
`data/media_sample/media/<save_folder>/<image|points>/<file_name>` (the layout E-MM1's `infos`
tables describe) or point `MEDIA_SAMPLE_DIR` elsewhere. If a `SHA256SUMS.txt` sits next to the
`media/` folder, Bronze verifies every file against it. To see every check fire, add planted faults
before running Bronze:

```bash
python -m tests.make_broken_media
```

After Gold, `python -m pipeline.cassandra_db media` upserts only the serving rows that link to
media, instead of reloading everything. Point clouds in OpenShape's training format (a pickled
dict per shape) are supported; unpickling can execute code, so only load media from sources you trust.

## Results

`outputs/` holds the reports of a full-volume reference run (7.0M captions, 40.2M retrieval links,
234,296 human ratings): quality summary, precision by rank, trust by source, Cassandra latencies and
write budget, partition-size latency, the Kafka fault-injection report and Neo4j query results.
`CHANGELOG.md` records the design decisions and the reasons behind them.

## Data and licence

This project uses **E-MM1** by **Encord** (<https://github.com/encord-team/E-MM1>), released under the
**Open Data Commons Attribution License (ODC-By) v1.0** (<https://opendatacommons.org/licenses/by/1-0/>).
Individual items keep their own licence, recorded in the `dataset_license` column of the Silver
`captions` and `items` tables. Source datasets are credited in E-MM1's `SOURCE_DATASETS.md`.
No dataset files or media are stored in this repository.
