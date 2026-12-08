"""Local presentation facts. These helpers issue no trading capability."""
from aq_next.contracts import digest


SOURCE_FACTS_INVALID = "SOURCE_FACTS_INVALID"


def verified_payload(raw, stored_hash, *, error=SOURCE_FACTS_INVALID):
    import json
    try:
        payload = json.loads(raw)
        if not isinstance(payload, dict) or digest(payload) != stored_hash:
            raise ValueError(error)
        return payload
    except (TypeError, ValueError):
        raise ValueError(error) from None


def ensure_record_sequence(db, table):
    """One additive metadata migration; callers supply fixed owned table names.

    Payloads, source hashes and source timestamps are never rewritten. A saved
    sequence survives VACUUM, unlike a text-primary-key table's implicit rowid.
    """
    db.execute("BEGIN IMMEDIATE")
    db.execute("CREATE TABLE IF NOT EXISTS event_record_heads (source TEXT PRIMARY KEY,seq INTEGER NOT NULL,digest TEXT)")
    columns = {row[1] for row in db.execute(f"PRAGMA table_info({table})")}
    if "event_seq" not in columns:
        db.execute(f"ALTER TABLE {table} ADD COLUMN event_seq INTEGER")
    db.execute(f"CREATE UNIQUE INDEX IF NOT EXISTS ux_{table}_event_seq ON {table}(event_seq)")
    last = db.execute(f"SELECT COALESCE(MAX(event_seq),0) FROM {table}").fetchone()[0]
    rows = db.execute(f"SELECT rowid,payload,payload_hash FROM {table} WHERE event_seq IS NULL ORDER BY rowid").fetchall()
    for row_id, raw, stored_hash in rows:
        verified_payload(raw, stored_hash)
        last += 1
        db.execute(f"UPDATE {table} SET event_seq=? WHERE rowid=?", (last, row_id))
    tail = db.execute(f"SELECT event_seq,payload_hash FROM {table} ORDER BY event_seq DESC LIMIT 1").fetchone()
    db.execute("INSERT OR IGNORE INTO event_record_heads VALUES(?,?,?)", (table, tail[0] if tail else 0, tail[1] if tail else None))
    verify_record_sequence(db, table)
    # Source-owned append constraints. Sequence assignment and the durable head
    # advance share the original record transaction; a deleted tail cannot reuse
    # its sequence. Initial migration order is an index, not a historical clock.
    db.execute(f"CREATE TRIGGER IF NOT EXISTS trg_{table}_no_update BEFORE UPDATE ON {table} BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END")
    db.execute(f"CREATE TRIGGER IF NOT EXISTS trg_{table}_no_delete BEFORE DELETE ON {table} BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END")
    db.execute(f"CREATE TRIGGER IF NOT EXISTS trg_{table}_advance AFTER INSERT ON {table} BEGIN "
        f"SELECT CASE WHEN NEW.event_seq IS NULL OR NEW.event_seq != (SELECT seq+1 FROM event_record_heads WHERE source='{table}') "
        "THEN RAISE(ABORT,'SOURCE_FACTS_INVALID') END; "
        f"UPDATE event_record_heads SET seq=NEW.event_seq,digest=NEW.payload_hash WHERE source='{table}'; END")
    db.commit()


def verify_record_sequence(db, table):
    head = db.execute("SELECT seq,digest FROM event_record_heads WHERE source=?", (table,)).fetchone()
    maximum, count, indexed = db.execute(f"SELECT COALESCE(MAX(event_seq),0),COUNT(*),COUNT(event_seq) FROM {table}").fetchone()
    tail = db.execute(f"SELECT payload_hash FROM {table} WHERE event_seq=?", (maximum,)).fetchone()
    if head is None or head[0] != maximum or maximum != count or indexed != count or head[1] != (tail[0] if tail else None):
        raise ValueError(SOURCE_FACTS_INVALID)


def next_record_sequence(db, table):
    verify_record_sequence(db, table)
    return db.execute("SELECT seq+1 FROM event_record_heads WHERE source=?", (table,)).fetchone()[0]


def source_page(db, select, *, cursor=None, limit=100, decode=None, contiguous=True, references=None):
    """Page a source owner's already-verified snapshot.

    Fixed SELECT text returns seq/digest/body; only bound cursor values are
    request data. The owner performs its existing whole-source verification
    before calling, or supplies a decoder that verifies immutable payloads.
    References select a fixed number of exact seq/digest records from that same
    verified snapshot. Unrelated tail growth cannot invalidate a saved prefix.
    """
    if references is not None:
        if (cursor is not None or type(references) not in {list, tuple}
                or not 1 <= len(references) <= 8
                or any(type(ref) is not dict or set(ref) != {"seq", "digest"}
                       or type(ref["seq"]) is not int or ref["seq"] < 1
                       or type(ref["digest"]) is not str or len(ref["digest"]) != 64
                       or any(c not in "0123456789abcdef" for c in ref["digest"]) for ref in references)
                or len({ref["seq"] for ref in references}) != len(references)):
            raise ValueError(SOURCE_FACTS_INVALID)
    cursor = {"seq": 0, "digest": None} if cursor is None else cursor
    if (type(cursor) is not dict or set(cursor) != {"seq", "digest"}
            or type(cursor["seq"]) is not int or cursor["seq"] < 0
            or type(limit) is not int or not 1 <= limit <= 200):
        raise ValueError(SOURCE_FACTS_INVALID)
    seq = cursor["seq"]
    head, count = db.execute(f"SELECT COALESCE(MAX(seq),0),COUNT(*) FROM ({select})").fetchone()
    if head < seq or (contiguous and head != count):
        raise ValueError(SOURCE_FACTS_INVALID)
    def fact(row):
        if decode is not None:
            return decode(row)
        import json
        return {"seq": row[0], "digest": row[1], "body": json.loads(row[2])}
    if seq:
        row = db.execute(f"SELECT * FROM ({select}) WHERE seq=?", (seq,)).fetchone()
        if row is None or fact(row)["digest"] != cursor["digest"]:
            raise ValueError(SOURCE_FACTS_INVALID)
    elif cursor["digest"] is not None:
        raise ValueError(SOURCE_FACTS_INVALID)
    if references is not None:
        placeholders = ",".join("?" for _ in references)
        rows = db.execute(f"SELECT * FROM ({select}) WHERE seq IN ({placeholders}) ORDER BY seq",
                          tuple(ref["seq"] for ref in references)).fetchall()
    else:
        rows = db.execute(f"SELECT * FROM ({select}) WHERE seq>? ORDER BY seq LIMIT ?", (seq, limit)).fetchall()
    facts = [fact(row) for row in rows]
    if references is not None and {row["seq"]: row["digest"] for row in facts} != {ref["seq"]: ref["digest"] for ref in references}:
        raise ValueError(SOURCE_FACTS_INVALID)
    end = {"seq": facts[-1]["seq"], "digest": facts[-1]["digest"]} if facts else cursor
    return {"rows": facts, "cursor": end, "head_seq": head, "has_more": references is None and end["seq"] < head}
