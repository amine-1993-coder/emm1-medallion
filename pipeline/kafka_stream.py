"""Streaming the held-out human ratings through Kafka.

Topics
  judgments.raw    every message the producer sends
  judgments.clean  messages that passed validation
  judgments.dlq    rejected messages, each with the reason it failed

Message (JSON, key = text_id):
  {"schema_version": 1, "rating_id": "r0001234", "text_id": "100187",
   "paired_modality": "image",  "paired_item_id": "image:1m-9578",
   "annotated_modality": "points", "annotated_item_id": "points:166365",
   "rating_code": 1, "rated_at": "2026-12-13T21:00:00.123+00:00", "seq": 17}

Commands
  python -m pipeline.kafka_stream topics
  python -m pipeline.kafka_stream reset                             (delete + recreate, for a clean rerun)
  python -m pipeline.kafka_stream produce  --limit 1000 --rate 50
  python -m pipeline.kafka_stream validate --idle-exit 20
  python -m pipeline.kafka_stream report                             (counts vs injection log)
"""
from __future__ import annotations

import argparse
import json
import random
import signal
import time
from collections import Counter
from datetime import datetime, timezone

import numpy as np
import pandas as pd

from .common import OUTPUT_DIR, duck, env, log, now_utc, pq

BOOTSTRAP = env("KAFKA_BOOTSTRAP", "localhost:9092")
RAW, CLEAN, DLQ = "judgments.raw", "judgments.clean", "judgments.dlq"
INJECTION_LOG = OUTPUT_DIR / "injection_log.csv"
REQUIRED = {"schema_version": int, "rating_id": str, "text_id": str, "paired_modality": str,
            "paired_item_id": str, "annotated_modality": str, "annotated_item_id": str,
            "rating_code": int, "rated_at": str}
ERROR_TYPES = ["unknown_id", "invalid_code", "missing_field", "duplicate"]


# ------------------------------------------------------------------ topics
def create_topics() -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    want = [NewTopic(t, num_partitions=3, replication_factor=1) for t in (RAW, CLEAN, DLQ)]
    existing = set(admin.list_topics(timeout=10).topics)
    todo = [t for t in want if t.topic not in existing]
    for t, f in (admin.create_topics(todo).items() if todo else []):
        f.result()
        log(f"created {t}")
    log("topics: " + ", ".join(sorted(x for x in admin.list_topics(timeout=10).topics if x.startswith("judgments"))))


def reset_topics() -> None:
    """Delete and recreate the three topics (and forget consumer positions) for a clean rerun."""
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    have = [t for t in (RAW, CLEAN, DLQ) if t in admin.list_topics(timeout=10).topics]
    for t, f in (admin.delete_topics(have).items() if have else []):
        f.result()
        log(f"deleted {t}")
    groups = [g.group_id for g in admin.list_consumer_groups().result().valid]
    groups = [g for g in groups if g == "judgments-validator" or g.startswith("sink-")]
    if groups:
        for g, f in admin.delete_consumer_groups(groups).items():
            f.result()
    time.sleep(3)
    create_topics()


# ------------------------------------------------------------------ producer
def _message(r: dict, seq: int) -> dict:
    return {"schema_version": 1, "rating_id": r["rating_id"], "text_id": r["text_uid"],
            "paired_modality": r["paired_modality"], "paired_item_id": r["paired_uid"],
            "annotated_modality": r["annotated_modality"], "annotated_item_id": r["annotated_uid"],
            "rating_code": int(r["rating_code"]), "rated_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "seq": seq}


def corrupt(msg: dict, kind: str, rng: random.Random) -> tuple[dict, str]:
    m = dict(msg)
    m["rating_id"] = msg["rating_id"] + "-bad"
    if kind == "unknown_id":
        field = rng.choice(["text_id", "annotated_item_id", "paired_item_id"])
        m[field] = (msg[field].split(":")[0] + ":" if ":" in msg[field] else "") + "999999999"
        return m, f"{field} set to {m[field]}"
    if kind == "invalid_code":
        m["rating_code"] = rng.choice([0, 4, 7, -1])
        return m, f"rating_code set to {m['rating_code']}"
    if kind == "missing_field":
        field = rng.choice(["rating_code", "text_id", "annotated_item_id", "rated_at"])
        m.pop(field)
        return m, f"{field} removed"
    raise ValueError(kind)


def produce(limit: int | None, rate: float, bad_rate: float, seed: int) -> None:
    from confluent_kafka import Producer

    con = duck()
    df = con.execute(f"SELECT * FROM {pq('gold/stream_holdout.parquet')} WHERE rating_label IS NOT NULL ORDER BY rating_id").df()
    if limit:
        df = df.head(limit)
    rng = random.Random(seed)
    prod = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "linger.ms": 20})
    inj, sent, seq = [], 0, 0
    last_good = None
    interval = 1.0 / rate if rate > 0 else 0
    t_next = time.perf_counter()
    log(f"sending {len(df):,} ratings to {RAW} at {rate}/s with ~{bad_rate:.0%} injected errors")

    def send(m: dict) -> None:
        nonlocal sent, t_next
        prod.produce(RAW, key=str(m.get("text_id", "")), value=json.dumps(m).encode())
        prod.poll(0)
        sent += 1
        if interval:
            t_next += interval
            delay = t_next - time.perf_counter()
            if delay > 0:
                time.sleep(delay)

    for r in df.to_dict("records"):
        seq += 1
        msg = _message(r, seq)
        send(msg)
        if rng.random() < bad_rate:  # an extra, deliberately bad message
            kind = rng.choice(ERROR_TYPES)
            seq += 1
            if kind == "duplicate":
                bad, detail = dict(msg), f"exact copy of seq {msg['seq']}"
            else:
                bad, detail = corrupt(msg, kind, rng)
                bad["seq"] = seq
            send(bad)
            inj.append({"seq": bad.get("seq", seq), "rating_id": bad.get("rating_id"), "error_type": kind,
                        "detail": detail, "injected_at": now_utc().isoformat()})
        last_good = msg
    prod.flush(30)
    pd.DataFrame(inj).to_csv(INJECTION_LOG, index=False)
    log(f"sent {sent:,} messages ({len(df):,} genuine + {len(inj):,} injected); injection log: {INJECTION_LOG}")
    print(pd.Series([i["error_type"] for i in inj]).value_counts().to_string())


# ------------------------------------------------------------------ validator
class KnownIds:
    """Known caption and item ids from Silver, as sorted int arrays per (kind, split)."""

    def __init__(self) -> None:
        con = duck()
        self.arr = {}
        for split in ("100m", "1m"):
            self.arr[("text", split)] = np.sort(con.execute(
                f"SELECT text_id FROM {pq('silver/tables/captions.parquet')} WHERE split = ?", [split]).fetchnumpy()["text_id"])
            for mod in ("image", "points"):
                self.arr[(mod, split)] = np.sort(con.execute(
                    f"SELECT item_id FROM {pq('silver/tables/items.parquet')} WHERE split = ? AND modality = ?",
                    [split, mod]).fetchnumpy()["item_id"])

    def _has(self, kind: str, raw: str) -> bool:
        split, s = ("1m", raw[3:]) if raw.startswith("1m-") else ("100m", raw)
        if not s.isdigit():
            return False
        a = self.arr.get((kind, split))
        v = int(s)
        i = np.searchsorted(a, v)
        return bool(i < len(a) and a[i] == v)

    def caption(self, uid: str) -> bool:
        return self._has("text", uid)

    def item(self, uid: str, modality: str) -> bool:
        mod, _, rest = uid.partition(":")
        return mod == modality and self._has(mod, rest)


def validate_message(m, known: KnownIds, seen: set[str]) -> tuple[str | None, str | None]:
    """Return (error_type, reason) or (None, None) when the message is clean."""
    if not isinstance(m, dict):
        return "schema", "message is not a JSON object"
    for f, typ in REQUIRED.items():
        if f not in m or m[f] is None:
            return "missing_field", f"missing field {f}"
        if not isinstance(m[f], typ) or (typ is int and isinstance(m[f], bool)):
            return "schema", f"{f} should be {typ.__name__}"
    if m["schema_version"] != 1:
        return "schema", f"unknown schema_version {m['schema_version']}"
    if m["rating_code"] not in (1, 2, 3):
        return "invalid_code", f"rating_code {m['rating_code']} not in annotation_mapping (1, 2, 3)"
    if m["paired_modality"] not in ("image", "points") or m["annotated_modality"] not in ("image", "points"):
        return "schema", "modality outside image/points"
    if not known.caption(m["text_id"]):
        return "unknown_id", f"text_id {m['text_id']} not in Silver captions"
    for side in ("paired", "annotated"):
        if not known.item(m[f"{side}_item_id"], m[f"{side}_modality"]):
            return "unknown_id", f"{side}_item_id {m[f'{side}_item_id']} not in Silver items"
    if m["rating_id"] in seen:
        return "duplicate", f"rating_id {m['rating_id']} already accepted"
    return None, None


def _seen_from_clean() -> set[str]:
    """Rebuild the duplicate set from judgments.clean, so a restarted validator
    still rejects messages it already routed before the restart."""
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"seen-rebuild-{time.time_ns()}",
                  "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    md = c.list_topics(CLEAN, timeout=10).topics[CLEAN]
    parts = [TopicPartition(CLEAN, p, 0) for p in md.partitions]
    ends = {p.partition: c.get_watermark_offsets(p, timeout=10)[1] for p in parts}
    c.assign(parts)
    seen, done = set(), {p for p, e in ends.items() if e == 0}
    while len(done) < len(parts):
        msg = c.poll(1.0)
        if msg is None or msg.error():
            continue
        try:
            seen.add(json.loads(msg.value())["rating_id"])
        except Exception:
            pass
        if msg.offset() + 1 >= ends[msg.partition()]:
            done.add(msg.partition())
    c.close()
    return seen


def validate(idle_exit: float, group: str) -> None:
    from confluent_kafka import Consumer, Producer

    known = KnownIds()
    seen = _seen_from_clean()
    log(f"validator ready: {len(seen):,} rating ids already in {CLEAN}")
    cons = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": group, "enable.auto.commit": False,
                     "auto.offset.reset": "earliest", "isolation.level": "read_committed"})
    prod = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "linger.ms": 20})
    cons.subscribe([RAW])
    counts = Counter()
    stop = False
    signal.signal(signal.SIGINT, lambda *a: globals().__setitem__("_STOP", True))
    last = time.time()
    while not stop and not globals().get("_STOP"):
        batch = cons.consume(num_messages=500, timeout=1.0)
        if not batch:
            if idle_exit and time.time() - last > idle_exit:
                break
            continue
        last = time.time()
        for msg in batch:
            if msg.error():
                continue
            try:
                m = json.loads(msg.value())
            except Exception:
                m = None
            err, reason = validate_message(m, known, seen) if m is not None else ("schema", "not valid JSON")
            if err is None:
                prod.produce(CLEAN, key=msg.key(), value=msg.value())
                seen.add(m["rating_id"])
                counts["accepted"] += 1
            else:
                dlq = {"error_type": err, "reason": reason, "source_topic": RAW, "source_partition": msg.partition(),
                       "source_offset": msg.offset(), "rejected_at": now_utc().isoformat(),
                       "original": m if m is not None else msg.value().decode(errors="replace")}
                prod.produce(DLQ, key=msg.key(), value=json.dumps(dlq).encode())
                counts[f"rejected.{err}"] += 1
        prod.flush(30)  # every message of the batch is routed ...
        cons.commit(asynchronous=False)  # ... before its offset is committed
    cons.close()
    log("validator counts: " + json.dumps(dict(counts)))


# ------------------------------------------------------------------ report
def _read_all(topic: str) -> list[dict]:
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"report-{time.time_ns()}",
                  "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    md = c.list_topics(topic, timeout=10).topics[topic]
    parts = [TopicPartition(topic, p, 0) for p in md.partitions]
    ends = {p.partition: c.get_watermark_offsets(p, timeout=10)[1] for p in parts}
    c.assign(parts)
    out, done = [], {p for p, e in ends.items() if e == 0}
    while len(done) < len(parts):
        msg = c.poll(1.0)
        if msg is None or msg.error():
            continue
        out.append(json.loads(msg.value()))
        if msg.offset() + 1 >= ends[msg.partition()]:
            done.add(msg.partition())
    c.close()
    return out


def report() -> None:
    raw, clean, dlq = _read_all(RAW), _read_all(CLEAN), _read_all(DLQ)
    inj = pd.read_csv(INJECTION_LOG) if INJECTION_LOG.exists() else pd.DataFrame(columns=["error_type"])
    by_reason = Counter(d["error_type"] for d in dlq)
    expected = inj["error_type"].value_counts().to_dict()
    rows = [{"error_type": k, "injected": int(expected.get(k, 0)), "in_dlq": int(by_reason.get(k, 0)),
             "match": int(expected.get(k, 0)) == int(by_reason.get(k, 0))} for k in sorted(set(expected) | set(by_reason))]
    tab = pd.DataFrame(rows)
    lines = ["# Kafka stream report", "",
             f"- sent to {RAW}: {len(raw):,}", f"- accepted ({CLEAN}): {len(clean):,}",
             f"- rejected ({DLQ}): {len(dlq):,}", f"- injected (injection log): {len(inj):,}",
             f"- genuine messages: {len(raw) - len(inj):,}", "",
             "## Rejections by reason vs the injection log", "", tab.to_markdown(index=False), "",
             "## Sample rejected messages", ""]
    for d in dlq[:5]:
        lines.append(f"- `{d['error_type']}`: {d['reason']}")
    (OUTPUT_DIR / "kafka_report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    ok = len(dlq) == len(inj) and tab["match"].all() and len(clean) == len(raw) - len(inj)
    print("\nRESULT:", "counts match the injection log" if ok else "MISMATCH, see table above")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("action", choices=["topics", "reset", "produce", "validate", "report"])
    ap.add_argument("--limit", type=int, default=None)
    ap.add_argument("--rate", type=float, default=50.0, help="messages per second (0 = as fast as possible)")
    ap.add_argument("--bad-rate", type=float, default=0.03)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--idle-exit", type=float, default=0, help="stop after N idle seconds (0 = run forever)")
    ap.add_argument("--group", default="judgments-validator")
    a = ap.parse_args()
    {"topics": create_topics, "reset": reset_topics,
     "produce": lambda: produce(a.limit, a.rate, a.bad_rate, a.seed),
     "validate": lambda: validate(a.idle_exit, a.group),
     "report": report}[a.action]()


if __name__ == "__main__":
    main()
