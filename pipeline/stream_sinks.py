"""Sink consumers on judgments.clean, and the aggregate refresh job.

Each sink has its own consumer group, so each one sees every clean message
and keeps its own position; offsets are committed only after the batch is
written, so a restart replays at most one batch (every write is idempotent:
same Parquet file name, Cassandra upsert on the primary key, Neo4j MERGE).

    python -m pipeline.stream_sinks parquet    # micro-batches of 500 messages or 30 s
    python -m pipeline.stream_sinks cassandra  # ratings_by_caption
    python -m pipeline.stream_sinks neo4j      # MERGE (:Judgment {via:'stream'})
    python -m pipeline.stream_sinks refresh --every 120   # recompute precision/trust -> Cassandra
"""
from __future__ import annotations

import argparse
import io
import json
import time
from datetime import datetime

import pandas as pd

from .common import Lake, copy_to_parquet, duck, env, log, now_utc, p, pq
from .kafka_stream import BOOTSTRAP, CLEAN

LABELS = {1: "Good Match", 2: "Partial Match", 3: "No Match"}
CLASS = {1: "Good", 2: "Partial", 3: "Bad"}
SCORE = {1: 1.0, 2: 0.5, 3: 0.0}
STREAM_DIR = "silver/stream/ratings"


def to_row(m: dict, part: int, off: int) -> dict:
    code = m["rating_code"]
    return {"rating_id": m["rating_id"], "text_uid": m["text_id"],
            "paired_modality": m["paired_modality"], "paired_uid": m["paired_item_id"],
            "annotated_modality": m["annotated_modality"], "annotated_uid": m["annotated_item_id"],
            "rating_code": code, "rating_label": LABELS[code], "rating_class": CLASS[code], "rating_score": SCORE[code],
            "rated_at": pd.Timestamp(m["rated_at"]), "via": "stream", "kafka_partition": part, "kafka_offset": off}


def consume(group: str, handle, max_batch: int, max_wait: float, idle_exit: float) -> None:
    from confluent_kafka import Consumer

    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": group, "enable.auto.commit": False,
                  "auto.offset.reset": "earliest"})
    c.subscribe([CLEAN])
    buf, t0, last, total = [], time.time(), time.time(), 0
    try:
        while True:
            msgs = c.consume(num_messages=max_batch - len(buf) or 1, timeout=1.0)
            for m in msgs:
                if not m.error():
                    buf.append(to_row(json.loads(m.value()), m.partition(), m.offset()))
            if msgs:
                last = time.time()
            if buf and (len(buf) >= max_batch or time.time() - t0 >= max_wait):
                handle(pd.DataFrame(buf))
                c.commit(asynchronous=False)
                total += len(buf)
                log(f"{group}: wrote {len(buf)} (total {total:,})")
                buf, t0 = [], time.time()
            if not buf:
                t0 = time.time()
            if idle_exit and not buf and time.time() - last > idle_exit:
                break
    finally:
        c.close()


def parquet_sink(lake: Lake):
    import tempfile
    from pathlib import Path

    def handle(df: pd.DataFrame) -> None:
        for part, g in df.groupby("kafka_partition"):
            key = f"{STREAM_DIR}/p{part}_{g.kafka_offset.min():09d}_{g.kafka_offset.max():09d}.parquet"
            with tempfile.TemporaryDirectory() as d:
                f = Path(d) / "x.parquet"
                g.to_parquet(f, index=False)
                lake.put_file(key, f)
    return handle


def cassandra_sink():
    from .cassandra_db import record_budget, session

    s = session()
    stmt = s.prepare("INSERT INTO ratings_by_caption (text_id, rated_at, rating_id, item_id, modality, paired_item_id, "
                     "rating_code, rating_label, via) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)")

    def handle(df: pd.DataFrame) -> None:
        from cassandra.concurrent import execute_concurrent_with_args

        rows = [(r.text_uid, r.rated_at.to_pydatetime(), r.rating_id, r.annotated_uid, r.annotated_modality,
                 r.paired_uid, int(r.rating_code), r.rating_label, "stream") for r in df.itertuples()]
        execute_concurrent_with_args(s, stmt, rows, concurrency=32)
        record_budget("ratings_by_caption", len(rows), "stream sink")
    return handle


def neo4j_sink():
    from .neo4j_graph import MERGE_JUDGMENTS, driver, run

    drv = driver()

    def handle(df: pd.DataFrame) -> None:
        rows = [{"rating_id": r.rating_id, "label": r.rating_label, "class": r.rating_class, "code": int(r.rating_code),
                 "via": "stream", "rated_at": r.rated_at.isoformat(), "text_id": r.text_uid,
                 "paired_modality": r.paired_modality, "paired_item_id": r.paired_uid,
                 "annotated_modality": r.annotated_modality, "annotated_item_id": r.annotated_uid}
                for r in df.itertuples()]
        run(drv, MERGE_JUDGMENTS, rows=rows)
    return handle


def refresh_once(con, lake: Lake, s) -> pd.DataFrame:
    from .gold import metrics_sql, register
    from .cassandra_db import record_budget

    register(con, lake)
    cols = "rating_id, text_uid, paired_uid, annotated_uid, paired_modality, annotated_modality, rating_label, rating_class, rating_score"
    stream = f"UNION ALL SELECT {cols} FROM read_parquet('{p(STREAM_DIR)}/*.parquet')" \
        if any(k.endswith(".parquet") for k in lake.list(STREAM_DIR + "/")) else ""
    con.execute(f"""CREATE OR REPLACE VIEW ratings_live AS
        SELECT * FROM (SELECT {cols} FROM {pq('gold/ratings_batch.parquet')} {stream})
        QUALIFY row_number() OVER (PARTITION BY rating_id) = 1""")
    sql = metrics_sql("ratings_live")
    copy_to_parquet(con, sql["precision"], "gold/live/precision_by_rank.parquet", lake)
    copy_to_parquet(con, sql["by_source"], "gold/live/trust_by_source.parquet", lake)
    pr = con.execute(f"SELECT * FROM {pq('gold/live/precision_by_rank.parquet')}").df()
    ts = con.execute(f"SELECT * FROM {pq('gold/live/trust_by_source.parquet')}").df()
    if s is not None:
        from .cassandra_db import GOLD_TO_TABLE, write_rows

        for t, df in (("precision_by_rank", pr), ("trust_by_source", ts)):
            cols_t = [c.strip() for c in GOLD_TO_TABLE[t][1].split(",")]
            d = df[cols_t].copy()
            d["updated_at"] = d["updated_at"].dt.tz_convert("UTC").dt.tz_localize(None)
            write_rows(s, t, d, "refresh")
    n_stream = con.execute(f"SELECT count(*) FROM ratings_live ANTI JOIN {pq('gold/ratings_batch.parquet')} b USING (rating_id)").fetchone()[0]
    log(f"refreshed with {n_stream:,} streamed ratings")
    print(pr[["modality", "rank", "n_rated", "share_good", "share_bad"]].to_string(index=False))
    return pr


def refresh(every: float, once: bool, no_cassandra: bool) -> None:
    lake = Lake()
    con = duck()
    s = None
    if not no_cassandra:
        from .cassandra_db import session

        s = session()
    while True:
        refresh_once(con, lake, s)
        if once:
            return
        time.sleep(every)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("sink", choices=["parquet", "cassandra", "neo4j", "refresh"])
    ap.add_argument("--batch", type=int, default=500)
    ap.add_argument("--wait", type=float, default=30.0)
    ap.add_argument("--idle-exit", type=float, default=0)
    ap.add_argument("--every", type=float, default=120.0)
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--no-cassandra", action="store_true")
    a = ap.parse_args()
    if a.sink == "refresh":
        refresh(a.every, a.once, a.no_cassandra)
        return
    handle = {"parquet": lambda: parquet_sink(Lake()), "cassandra": cassandra_sink, "neo4j": neo4j_sink}[a.sink]()
    consume(f"sink-{a.sink}", handle, a.batch, a.wait, a.idle_exit)


if __name__ == "__main__":
    main()
