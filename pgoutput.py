"""Subset of PostgreSQL pgoutput v1 for the two published demo tables."""
from io import BytesIO
from struct import unpack
from datetime import datetime, timedelta, timezone

ATTRIBUTES = {"accounts": "owner_name", "orders": "status"}
PG_EPOCH = datetime(2000, 1, 1, tzinfo=timezone.utc)


def number(stream, fmt):
    sizes = {"!H": 2, "!I": 4, "!q": 8}
    return unpack(fmt, stream.read(sizes[fmt]))[0]


def cstring(stream):
    result = bytearray()
    while (char := stream.read(1)) != b"\0":
        if not char:
            raise ValueError("Incomplete relation name")
        result.extend(char)
    return result.decode()


def row(stream, columns):
    if number(stream, "!H") != len(columns):
        raise ValueError("Unexpected column count")
    values = {}
    for name in columns:
        kind = stream.read(1)
        if kind == b"n":
            values[name] = None
        elif kind == b"t":
            values[name] = stream.read(number(stream, "!I")).decode()
        else:
            raise ValueError(f"Unsupported field encoding: {kind!r}")
    return values


def decode(messages):
    relations, events, pending = {}, [], []
    end = None
    for (payload,) in messages:
        stream = BytesIO(bytes(payload))
        op = stream.read(1)
        if op == b"B":
            pending = []
        elif op == b"R":
            oid = number(stream, "!I")
            namespace, table = cstring(stream), cstring(stream)
            stream.read(1)
            columns = []
            for _ in range(number(stream, "!H")):
                stream.read(1)
                columns.append(cstring(stream))
                stream.read(8)
            if namespace != "public" or table not in ATTRIBUTES:
                raise ValueError(f"Unexpected relation {namespace}.{table}")
            relations[oid] = table, columns
        elif op in (b"I", b"U", b"D"):
            table, columns = relations[number(stream, "!I")]
            mark = stream.read(1)
            if op == b"U" and mark in (b"K", b"O"):
                row(stream, columns)
                mark = stream.read(1)
            allowed = (b"K", b"O") if op == b"D" else (b"N",)
            if mark not in allowed:
                raise ValueError(f"Unexpected tuple {mark!r}")
            data = row(stream, columns)
            deleted = op == b"D"
            pending.append(dict(entity=table, object_id=int(data["id"]), op=op.decode(),
                                value=None if deleted else data[ATTRIBUTES[table]],
                                effective_at=None if deleted else datetime.fromisoformat(data["effective_at"])))
        elif op == b"C":
            stream.read(1)
            commit_lsn = number(stream, "!q")
            end = number(stream, "!q")
            committed = PG_EPOCH + timedelta(microseconds=number(stream, "!q"))
            for pos, event in enumerate(pending):
                event.update(lsn=commit_lsn, pos=pos)
                if event["effective_at"] is None:
                    event["effective_at"] = committed
                events.append(event)
            pending = []
        else:
            raise ValueError(f"Unsupported pgoutput message: {op!r}")
    return events, end
