import os
import sys
import time
from collections import defaultdict
from contextlib import closing
from pathlib import Path
from datetime import datetime, timezone

import psycopg2
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog

ROOT = Path(os.getenv("LAKE_DIR", "./lake")).resolve()
ROOT.mkdir(parents=True, exist_ok=True)
from pgoutput import decode

TS = pa.timestamp("us", tz="UTC")
KEY = [("entity", pa.string()), ("object_id", pa.int64())]
RAW = pa.schema(KEY + [("lsn", pa.int64()), ("pos", pa.int64()), ("op", pa.string()),
                       ("value", pa.string()), ("effective_at", TS)])
HISTORY = pa.schema(KEY + [("value", pa.string()), ("valid_from", TS), ("valid_to", TS)])


def tables():
    catalog = SqlCatalog("demo", uri=f"sqlite:///{ROOT}/catalog.db", warehouse=ROOT.as_uri())
    catalog.create_namespace_if_not_exists("demo")
    return [catalog.create_table_if_not_exists("demo." + name, schema=schema)
            for name, schema in [("changes", RAW), ("history", HISTORY)]]


def versions(events):
    groups = defaultdict(dict)
    # A correction with the same effective time supersedes the earlier message.
    for e in sorted(events, key=lambda e: (e["lsn"], e["pos"])):
        groups[e["entity"], e["object_id"]][e["effective_at"]] = e
    result = []
    for (entity, obj), timeline in sorted(groups.items()):
        current = None
        for at, e in sorted(timeline.items()):
            value = None if e["op"] == "D" else e["value"]
            if current and current["value"] == value:
                continue
            if current:
                current["valid_to"] = at
                current = None
            if value is not None:
                current = dict(entity=entity, object_id=obj, value=value, valid_from=at, valid_to=None)
                result.append(current)
    return result


def consume(cur, raw, history, acknowledge=True):
    cur.execute("""SELECT data FROM pg_logical_slot_peek_binary_changes(
        'directory_slot', NULL, 500, 'proto_version','1','publication_names','directory_changes')""")
    batch, end = decode(cur.fetchall())
    if not batch:
        return
    previous = raw.scan().to_arrow().to_pylist()
    seen = {(e["lsn"], e["pos"]) for e in previous}
    fresh = [e for e in batch if (e["lsn"], e["pos"]) not in seen]
    if fresh:
        raw.append(pa.Table.from_pylist(fresh, schema=RAW))
    # Rebuild even on replay: the previous attempt may have stopped after the raw commit.
    rows = versions(previous + fresh)
    if rows:
        history.overwrite(pa.Table.from_pylist(rows, schema=HISTORY))
    else:
        history.delete()
    if acknowledge:
        cur.execute("SELECT pg_replication_slot_advance('directory_slot', %s)",
                    (f"{end >> 32:X}/{end & 0xffffffff:X}",))
    print(f"CDC={len(batch)} new={len(fresh)} SCD2={len(rows)} acknowledged={acknowledge}", flush=True)


def verify(raw, history):
    rows = history.scan().to_arrow().to_pylist()
    events = raw.scan().to_arrow().to_pylist()
    print("entity | id | value | valid_from | valid_to (UTC)")
    for r in sorted(rows, key=lambda x: (x["entity"], x["object_id"], x["valid_from"])):
        print(" | ".join(str(r[k]) for k in HISTORY.names))
    at = lambda t: datetime.fromisoformat(t).replace(tzinfo=timezone.utc)
    def value_at(entity, obj, t):
        return [r["value"] for r in rows if (r["entity"], r["object_id"]) == (entity, obj)
                and r["valid_from"] <= t and (r["valid_to"] is None or t < r["valid_to"])]
    assert len(events) == len({(e["lsn"], e["pos"]) for e in events}) == 8
    assert len(rows) == 6
    assert value_at("accounts", 101, at("2026-03-01")) == ["Анна"]
    assert value_at("accounts", 101, at("2026-03-03T12:00")) == ["Ирина"]
    order = sorted((r for r in rows if r["entity"] == "orders" and r["object_id"] == 501),
                   key=lambda r: r["valid_from"])
    assert [(r["value"], r["valid_to"]) for r in order[:-1]] == [
        ("создан", order[1]["valid_from"]), ("подтверждён", order[2]["valid_from"])]
    assert order[-1]["value"] == "отменён" and order[-1]["valid_to"] is None
    deleted_at = next(e["effective_at"] for e in events if e["op"] == "D")
    assert value_at("accounts", 102, deleted_at) == []
    print("PASS: 8 CDC events, 6 versions; owner on March 1 = Анна; status before cancellation = подтверждён")


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "once"
    raw, history = tables()
    if mode == "check":
        verify(raw, history)
    elif mode in ("watch", "once", "peek"):
        with closing(psycopg2.connect(os.environ["SOURCE_DSN"])) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                while True:
                    consume(cur, raw, history, acknowledge=mode != "peek")
                    if mode != "watch":
                        break
                    time.sleep(2)
    else:
        sys.exit("Choose watch, once, peek or check")
