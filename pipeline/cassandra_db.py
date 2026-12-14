"""Cassandra connection, schema, Gold loader and query runner.

Connection (from .env):
  DataStax Astra DB:
      ASTRA_DB_SECURE_BUNDLE=path/to/secure-connect-<db>.zip
      ASTRA_DB_APPLICATION_TOKEN=AstraCS:...
  Any Cassandra 4+ cluster:
      CASSANDRA_HOSTS=127.0.0.1
  CASSANDRA_KEYSPACE=emm1

    python -m pipeline.cassandra_db schema          # create the six tables
    python -m pipeline.cassandra_db load            # load Gold (refuses a second load without --force)
    python -m pipeline.cassandra_db queries         # run each query, measure latency
    python -m pipeline.cassandra_db budget          # print the write budget so far

Every write is counted in outputs/write_budget.csv (table, rows, when, why),
so reloads are visible against a write quota.
"""
from __future__ import annotations

import argparse
import csv
import os
import statistics
import time
from pathlib import Path

import pandas as pd

from .common import OUTPUT_DIR, REPO_ROOT, duck, env, log, now_utc, pq

KEYSPACE = env("CASSANDRA_KEYSPACE", "emm1")
BUDGET = OUTPUT_DIR / "write_budget.csv"
SCHEMA = REPO_ROOT / "cassandra" / "schema.cql"


def session():
    from cassandra.auth import PlainTextAuthProvider
    from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
    from cassandra.policies import RoundRobinPolicy

    bundle = os.getenv("ASTRA_DB_SECURE_BUNDLE")
    profile = ExecutionProfile(request_timeout=60, load_balancing_policy=RoundRobinPolicy())
    if bundle:
        token = env("ASTRA_DB_APPLICATION_TOKEN")
        cluster = Cluster(cloud={"secure_connect_bundle": bundle},
                          auth_provider=PlainTextAuthProvider("token", token),
                          execution_profiles={EXEC_PROFILE_DEFAULT: profile}, protocol_version=4)
    else:
        hosts = env("CASSANDRA_HOSTS", "127.0.0.1").split(",")
        cluster = Cluster(hosts, port=int(env("CASSANDRA_PORT", "9042")),
                          execution_profiles={EXEC_PROFILE_DEFAULT: profile}, protocol_version=4)
    s = cluster.connect()
    if not bundle and os.getenv("CASSANDRA_CREATE_KEYSPACE", "1") == "1":
        s.execute(f"CREATE KEYSPACE IF NOT EXISTS {KEYSPACE} WITH replication = "
                  "{'class': 'SimpleStrategy', 'replication_factor': 1}")
    s.set_keyspace(KEYSPACE)
    return s


def create_schema(s) -> None:
    text = SCHEMA.read_text()
    stmts = [x.strip() for x in "\n".join(l for l in text.splitlines() if not l.strip().startswith("--")).split(";")]
    for st in stmts:
        if st:
            s.execute(st)
            log("ok: " + st.split("(")[0].strip())


def record_budget(table: str, rows: int, reason: str) -> None:
    new = not BUDGET.exists()
    with open(BUDGET, "a", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["table", "rows_written", "written_at", "reason"])
        w.writerow([table, rows, now_utc().isoformat(timespec="seconds"), reason])


def already_loaded(table: str) -> bool:
    if not BUDGET.exists():
        return False
    df = pd.read_csv(BUDGET)
    return bool(((df["table"] == table) & df["reason"].str.startswith("initial")).any())


def write_rows(s, table: str, df: pd.DataFrame, reason: str, concurrency: int = 64) -> int:
    from cassandra.concurrent import execute_concurrent_with_args

    cols = list(df.columns)
    stmt = s.prepare(f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})")
    df = df.astype(object).where(pd.notna(df), None)
    rows = [tuple(r) for r in df.itertuples(index=False, name=None)]
    done, t0 = 0, time.time()
    for i in range(0, len(rows), 5000):
        chunk = rows[i:i + 5000]
        res = execute_concurrent_with_args(s, stmt, chunk, concurrency=concurrency, raise_on_first_error=False)
        bad = [r for ok, r in res if not ok]
        if bad:
            raise RuntimeError(f"{len(bad)} failed writes to {table}, first: {bad[0]}")
        done += len(chunk)
        if done % 50000 < 5000:
            log(f"  {table}: {done:,}/{len(rows):,} ({done / (time.time() - t0):,.0f} rows/s)")
    record_budget(table, done, reason)
    return done


GOLD_TO_TABLE = {
    "links_by_caption": ("gold/links_serving.parquet",
                         "text_id, modality, rank, item_id, caption, source_dataset, object_key, media_status, human_label, trust_score, trust_basis"),
    "links_by_item": ("gold/links_serving.parquet", "item_id, rank, text_id, modality, caption, trust_score, human_label"),
    "precision_by_rank": ("gold/precision_by_rank.parquet",
                          "modality, rank, n_links, n_rated, n_good, n_partial, n_bad, share_good, share_partial, share_bad, updated_at"),
    "trust_by_source": ("gold/trust_by_source.parquet",
                        "source_dataset, modality, n_rated, n_good, n_partial, n_bad, share_good, share_partial, share_bad, updated_at"),
    "issues_by_type": ("gold/issues.parquet", "issue_type, detected_at, item_id, table_name, severity, detail"),
    "ratings_by_caption": ("gold/ratings_by_caption.parquet",
                           "text_id, rated_at, rating_id, item_id, modality, paired_item_id, rating_code, rating_label, via"),
}
DETAIL_CAP = int(env("CASSANDRA_DETAIL_CAP", "2000000"))


def load(s, tables: list[str], force: bool, limit: int | None) -> None:
    con = duck()
    detail_total = 0
    for t in tables:
        if already_loaded(t) and not force:
            log(f"{t}: already loaded once (see outputs/write_budget.csv); use --force to reload")
            continue
        src, cols = GOLD_TO_TABLE[t]
        where = ""
        if limit and t in {"links_by_caption", "links_by_item", "ratings_by_caption"}:
            # quick sample run: whole captions (about 6 links each), the same captions in every table
            where = f"WHERE text_id IN (SELECT DISTINCT text_id FROM {pq('gold/links_serving.parquet')} ORDER BY text_id LIMIT {max(1, limit // 6)})"
        lim = f"ORDER BY issue_type, item_id LIMIT {limit}" if limit and t == "issues_by_type" else ""
        df = con.execute(f"SELECT {cols} FROM {pq(src)} {where} {lim}").df()
        for c in df.columns:
            if str(df[c].dtype).startswith("datetime64"):
                df[c] = df[c].dt.tz_convert("UTC").dt.tz_localize(None) if getattr(df[c].dt, "tz", None) else df[c]
        if t in {"links_by_caption", "links_by_item", "ratings_by_caption", "issues_by_type"}:
            if detail_total + len(df) > DETAIL_CAP:
                df = df.head(max(0, DETAIL_CAP - detail_total))
                log(f"{t}: trimmed to {len(df):,} rows to stay under the {DETAIL_CAP:,}-row detail budget")
            detail_total += len(df)
        if force and t == "issues_by_type":
            # detected_at is part of the key, so a reload would add rows beside the old ones
            s.execute("TRUNCATE issues_by_type")
            log("issues_by_type: truncated before reload (detected_at is in the key)")
        log(f"loading {t}: {len(df):,} rows")
        write_rows(s, t, df, "initial load" if not force else "reload (--force)")


def load_media(s, only: list[str] | None = None) -> None:
    """Upsert only what the media sample changed, after the full load.

    links_by_caption / links_by_item: every serving row of a caption that has at least
    one link to a validated sample item (new captions, plus media_status and object_key
    on existing ones). issues_by_type: only the issue types the sample creates, which
    did not exist before (a full reload would duplicate every other issue, because
    detected_at is part of the key)."""
    con = duck()
    ls = pq("gold/links_serving.parquet")
    media_caps = f"text_id IN (SELECT DISTINCT text_id FROM {ls} WHERE media_status IS NOT NULL)"
    media_issues = "(issue_type LIKE 'media_validity.%' OR issue_type = 'duplicates.image_exact_duplicate')"
    for t, where in (("links_by_caption", media_caps), ("links_by_item", media_caps), ("issues_by_type", media_issues)):
        if only and t not in only:
            continue
        src, cols = GOLD_TO_TABLE[t]
        df = con.execute(f"SELECT {cols} FROM {pq(src)} WHERE {where}").df()
        for c in df.columns:
            if str(df[c].dtype).startswith("datetime64"):
                df[c] = df[c].dt.tz_convert("UTC").dt.tz_localize(None) if getattr(df[c].dt, "tz", None) else df[c]
        conc = 64
        if t == "links_by_item":
            # The sample's shapes are hubs (up to ~3,000 rows in one partition). Written in
            # file order, 64 concurrent writes hit the same partition and Astra throttles
            # them to a crawl; shuffled, at lower concurrency, the hot partitions spread out.
            df = df.sample(frac=1.0, random_state=0).reset_index(drop=True)
            conc = 16
        log(f"{t}: upserting {len(df):,} rows touched by the media sample")
        write_rows(s, t, df, "media sample refresh (upsert)", concurrency=conc)
    n = con.execute(f"SELECT count(*), count(DISTINCT text_id), count(*) FILTER (WHERE media_status IS NOT NULL) FROM {ls} WHERE {media_caps}").fetchone()
    log(f"media captions: {n[1]:,}; their serving rows: {n[0]:,}; rows with a media status: {n[2]:,}")


QUERIES = {
    "links_by_caption": "SELECT modality, rank, item_id, trust_score, trust_basis, human_label, object_key FROM links_by_caption WHERE text_id = %s",
    "links_by_item": "SELECT rank, text_id, trust_score, human_label FROM links_by_item WHERE item_id = %s",
    "precision_by_rank": "SELECT modality, rank, n_rated, share_good, share_partial, share_bad FROM precision_by_rank WHERE modality = %s",
    "trust_by_source": "SELECT source_dataset, modality, n_rated, share_good, share_bad FROM trust_by_source WHERE source_dataset = %s",
    "issues_by_type": "SELECT detected_at, item_id, severity, detail FROM issues_by_type WHERE issue_type = %s LIMIT 10",
    "ratings_by_caption": "SELECT rated_at, rating_id, item_id, rating_label, via FROM ratings_by_caption WHERE text_id = %s LIMIT 10",
}


def pick_params(s) -> dict[str, str]:
    """Pick realistic parameters from Gold so the example queries return rows."""
    con = duck()
    text_id = env("DEMO_TEXT_ID", "") or con.execute(
        f"SELECT text_id FROM {pq('gold/links_serving.parquet')} WHERE trust_basis = 'human' ORDER BY text_id LIMIT 1").fetchone()[0]
    item = con.execute(f"SELECT item_id FROM {pq('gold/links_serving.parquet')} WHERE text_id = ? AND modality = 'points' ORDER BY rank LIMIT 1",
                       [text_id]).fetchone()[0]
    src = con.execute(f"SELECT source_dataset FROM {pq('gold/trust_by_source.parquet')} ORDER BY n_rated DESC LIMIT 1").fetchone()[0]
    issue = con.execute(f"SELECT min(issue_type) FROM {pq('gold/issues.parquet')}").fetchone()[0]
    return {"links_by_caption": text_id, "links_by_item": item, "precision_by_rank": "points",
            "trust_by_source": src, "issues_by_type": issue, "ratings_by_caption": text_id}


def run_queries(s, repeats: int = 20) -> pd.DataFrame:
    params = pick_params(s)
    out, md = [], ["# Cassandra queries: results and latency", ""]
    for name, q in QUERIES.items():
        arg = params[name]
        rows = list(s.execute(q, [arg]))  # warm-up, also the shown result
        lat = []
        for _ in range(repeats):
            t0 = time.perf_counter()
            list(s.execute(q, [arg]))
            lat.append((time.perf_counter() - t0) * 1000)
        p50 = statistics.median(lat)
        p95 = sorted(lat)[int(0.95 * (len(lat) - 1))]
        out.append({"table": name, "param": arg, "rows": len(rows), "p50_ms": round(p50, 2), "p95_ms": round(p95, 2)})
        md += [f"## {name}", "", f"`{q.replace('%s', repr(arg))}`", "",
               f"{len(rows)} rows, median {p50:.1f} ms, p95 {p95:.1f} ms over {repeats} runs", ""]
        if rows:
            md += [pd.DataFrame(rows[:10]).to_markdown(index=False), ""]
    df = pd.DataFrame(out)
    md += ["## Summary", "", df.to_markdown(index=False), ""]
    (OUTPUT_DIR / "cassandra_queries.md").write_text("\n".join(md), encoding="utf-8")
    print(df.to_string(index=False))
    return df


def partition_latency(s, repeats: int = 20) -> pd.DataFrame:
    """How read latency grows with partition size.

    Reads whole partitions of links_by_item (1 to ~160 rows) and of issues_by_type
    (about 2 to 10,000+ rows) and times each one.
    """
    con = duck()
    sizes = con.execute(f"""
        WITH c AS (SELECT item_id, count(*) n FROM {pq('gold/links_serving.parquet')} GROUP BY 1)
        SELECT DISTINCT ON (n) item_id, n FROM c ORDER BY n, item_id""").df()
    targets = [1, 2, 5, 10, 20, 50, 100, 150, int(sizes.n.max())]
    picks = []
    for t in targets:
        row = sizes.iloc[(sizes.n - t).abs().argsort().iloc[0]]
        picks.append(("links_by_item", "SELECT * FROM links_by_item WHERE item_id = %s", row.item_id))
    for (it,) in con.execute(f"SELECT DISTINCT issue_type FROM {pq('gold/issues.parquet')} ORDER BY 1").fetchall():
        picks.append(("issues_by_type", "SELECT * FROM issues_by_type WHERE issue_type = %s", it))
    out, seen = [], set()
    for table, q, arg in picks:
        if (table, arg) in seen:
            continue
        seen.add((table, arg))
        rows = len(list(s.execute(q, [arg])))
        lat = []
        for _ in range(repeats):
            t0 = time.perf_counter()
            list(s.execute(q, [arg]))
            lat.append((time.perf_counter() - t0) * 1000)
        out.append({"table": table, "partition_key": arg, "rows": rows,
                    "p50_ms": round(statistics.median(lat), 1),
                    "p95_ms": round(sorted(lat)[int(0.95 * (len(lat) - 1))], 1)})
        log(f"  {table} {arg}: {rows:,} rows, p50 {out[-1]['p50_ms']} ms")
    df = pd.DataFrame(out).sort_values(["table", "rows"])
    (OUTPUT_DIR / "partition_latency.md").write_text(
        "# Cassandra read latency against partition size\n\n" + df.to_markdown(index=False) + "\n", encoding="utf-8")
    df.to_csv(OUTPUT_DIR / "partition_latency.csv", index=False)
    print(df.to_string(index=False))
    return df


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("action", choices=["schema", "load", "queries", "budget", "partitions", "media"])
    ap.add_argument("--tables", default=",".join(GOLD_TO_TABLE))
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--limit", type=int, default=None, help="rows per table for a quick sample run, e.g. 10000")
    a = ap.parse_args()
    if a.action == "budget":
        print(pd.read_csv(BUDGET).groupby("table")["rows_written"].sum().to_string() if BUDGET.exists() else "nothing written yet")
        return
    s = session()
    if a.action == "schema":
        create_schema(s)
    elif a.action == "load":
        load(s, a.tables.split(","), a.force, a.limit)
    elif a.action == "partitions":
        partition_latency(s)
    elif a.action == "media":
        load_media(s, a.tables.split(",") if a.tables != ",".join(GOLD_TO_TABLE) else None)
    else:
        run_queries(s)


if __name__ == "__main__":
    main()
