"""Read-only pages of immutable references to Ledger-owned Paper finance facts.

This module deliberately owns no persistence. It asks PaperLedgerStore for its
verified audit page and returns the exact source body beside an immutable
Ledger reference so callers can retain references without creating a second
financial fact store.
"""
from __future__ import annotations

import hashlib
from typing import Any


SCHEMA = "AQN-FINANCE-ARCHIVE-REFS/1"
SOURCE_OWNER = "Ledger"
MAX_PAGE_SIZE = 200

INPUT_INVALID = "FINANCE_ARCHIVE_INPUT_INVALID"
OWNER_INVALID = "FINANCE_ARCHIVE_OWNER_INVALID"
ACCOUNT_MISMATCH = "FINANCE_ARCHIVE_ACCOUNT_MISMATCH"
SOURCE_CHANGED = "FINANCE_ARCHIVE_SOURCE_CHANGED"


class FinanceArchiveReferenceError(ValueError):
    """A stable, machine-readable refusal from the read-only finance archive."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def _fail(code: str) -> None:
    raise FinanceArchiveReferenceError(code)


def _valid_digest(value: Any) -> bool:
    return (
        type(value) is str
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _validate_cursor(value: Any) -> dict[str, Any]:
    if value is None:
        return {"seq": 0, "digest": None}
    if (
        type(value) is not dict
        or set(value) != {"seq", "digest"}
        or type(value["seq"]) is not int
        or value["seq"] < 0
        or (value["seq"] == 0 and value["digest"] is not None)
        or (value["seq"] > 0 and not _valid_digest(value["digest"]))
    ):
        _fail(INPUT_INVALID)
    return {"seq": value["seq"], "digest": value["digest"]}


def _validate_cut(through_seq: Any, through_digest: Any) -> None:
    if (
        type(through_seq) is not int
        or through_seq < 0
        or (through_seq == 0 and through_digest is not None)
        or (through_seq > 0 and not _valid_digest(through_digest))
    ):
        _fail(INPUT_INVALID)


def _source_invalid(error: BaseException) -> bool:
    return (
        getattr(error, "code", None) == "SOURCE_FACTS_INVALID"
        or str(error) == "SOURCE_FACTS_INVALID"
    )


def _call_event_facts(owner: Any, **kwargs: Any) -> dict[str, Any]:
    try:
        result = owner.event_facts(**kwargs)
    except Exception as error:
        # A stale/missing owner cursor or exact ref means the captured source
        # changed. Preserve other Ledger refusals such as READ_REVOKED verbatim.
        if _source_invalid(error):
            _fail(SOURCE_CHANGED)
        raise
    if type(result) is not dict:
        _fail(OWNER_INVALID)
    return result


def _owner_head(page: dict[str, Any]) -> tuple[int, str | None]:
    head_seq = page.get("head_seq")
    head_digest = page.get("head_digest")
    if (
        type(head_seq) is not int
        or head_seq < 0
        or (head_seq == 0 and head_digest is not None)
        or (head_seq > 0 and not _valid_digest(head_digest))
    ):
        _fail(OWNER_INVALID)
    return head_seq, head_digest


def _owner_account_id(page: dict[str, Any]) -> str:
    account_id = page.get("account_id")
    if type(account_id) is not str or not account_id:
        _fail(OWNER_INVALID)
    return account_id


def _validate_source_page(
    page: dict[str, Any],
    *,
    cursor: dict[str, Any],
    limit: int,
) -> tuple[str, int, str | None, list[dict[str, Any]]]:
    account_id = _owner_account_id(page)
    head_seq, head_digest = _owner_head(page)
    rows = page.get("rows")
    page_cursor = _validate_cursor(page.get("cursor"))
    has_more = page.get("has_more")
    if (
        type(rows) is not list
        or len(rows) > limit
        or type(has_more) is not bool
        or head_seq < cursor["seq"]
        or page_cursor["seq"] < cursor["seq"]
        or page_cursor["seq"] > head_seq
        or (page_cursor["seq"] == cursor["seq"] and page_cursor["digest"] != cursor["digest"])
    ):
        _fail(OWNER_INVALID)

    expected_seq = cursor["seq"] + 1
    validated_rows: list[dict[str, Any]] = []
    for row in rows:
        if (
            type(row) is not dict
            or type(row.get("seq")) is not int
            or row["seq"] != expected_seq
            or not _valid_digest(row.get("digest"))
            or type(row.get("body")) is not dict
        ):
            _fail(SOURCE_CHANGED)
        validated_rows.append(row)
        expected_seq += 1

    if validated_rows:
        final_row = validated_rows[-1]
        expected_cursor = {"seq": final_row["seq"], "digest": final_row["digest"]}
        if page_cursor != expected_cursor:
            _fail(OWNER_INVALID)
    elif page_cursor != cursor:
        _fail(OWNER_INVALID)

    if (
        (page_cursor["seq"] < head_seq) != has_more
        or (cursor["seq"] < head_seq and not validated_rows)
    ):
        _fail(SOURCE_CHANGED)
    return account_id, head_seq, head_digest, validated_rows


def _verify_cut_reference(
    owner: Any,
    *,
    account_id: str,
    through_seq: int,
    through_digest: str | None,
) -> None:
    if through_seq == 0:
        return
    reference = {"seq": through_seq, "digest": through_digest}
    anchor = _call_event_facts(
        owner,
        references=[reference],
        limit=1,
    )
    if _owner_account_id(anchor) != account_id:
        _fail(ACCOUNT_MISMATCH)
    head_seq, _head_digest = _owner_head(anchor)
    rows = anchor.get("rows")
    if head_seq < through_seq or type(rows) is not list or len(rows) != 1:
        _fail(SOURCE_CHANGED)
    row = rows[0]
    if (
        type(row) is not dict
        or row.get("seq") != through_seq
        or row.get("digest") != through_digest
        or type(row.get("body")) is not dict
    ):
        _fail(SOURCE_CHANGED)


def finance_archive_page(
    ledger: Any,
    *,
    cursor: dict[str, Any] | None = None,
    through_seq: int | None = None,
    through_digest: str | None = None,
    account_id: str | None = None,
    limit: int = 100,
) -> dict[str, Any]:
    """Return one bounded page from a fixed, Ledger-owned audit cut.

    The first call captures head_seq and head_digest from the same verified
    owner read as its rows. Later calls must carry that cut and the captured
    account identity. New Ledger events may append after the cut; they are
    verified by the owner but excluded from the returned page.
    """
    if (
        not callable(getattr(ledger, "event_facts", None))
        or type(limit) is not int
        or not 1 <= limit <= MAX_PAGE_SIZE
    ):
        _fail(INPUT_INVALID)

    requested_cursor = _validate_cursor(cursor)
    cut_supplied = through_seq is not None or through_digest is not None
    if cut_supplied:
        _validate_cut(through_seq, through_digest)
        if type(account_id) is not str or not account_id:
            _fail(INPUT_INVALID)
        if requested_cursor["seq"] > through_seq:
            _fail(INPUT_INVALID)
        if (
            requested_cursor["seq"] == through_seq
            and requested_cursor["digest"] != through_digest
        ):
            _fail(INPUT_INVALID)
    elif requested_cursor != {"seq": 0, "digest": None}:
        # A mid-stream cursor without its original high-water mark can absorb
        # events that were appended after the first page.
        _fail(INPUT_INVALID)
    elif account_id is not None and (type(account_id) is not str or not account_id):
        _fail(INPUT_INVALID)

    page = _call_event_facts(
        ledger,
        cursor=requested_cursor,
        limit=limit,
    )
    (
        source_account_id,
        head_seq,
        head_digest,
        source_rows,
    ) = _validate_source_page(page, cursor=requested_cursor, limit=limit)

    if account_id is not None and source_account_id != account_id:
        _fail(ACCOUNT_MISMATCH)

    if not cut_supplied:
        through_seq = head_seq
        through_digest = head_digest
        account_id = source_account_id
        _validate_cut(through_seq, through_digest)
    else:
        assert through_seq is not None
        if head_seq < through_seq:
            _fail(SOURCE_CHANGED)
        if head_seq == through_seq and head_digest != through_digest:
            _fail(SOURCE_CHANGED)
        _verify_cut_reference(
            ledger,
            account_id=account_id,
            through_seq=through_seq,
            through_digest=through_digest,
        )

    assert through_seq is not None
    assert account_id is not None
    assert through_digest is None or type(through_digest) is str

    result_rows: list[dict[str, Any]] = []
    next_cursor = requested_cursor
    for row in source_rows:
        if row["seq"] > through_seq:
            break
        reference = {
            "owner": SOURCE_OWNER,
            "account_id": account_id,
            "seq": row["seq"],
            "digest": row["digest"],
        }
        # Keep the exact owner body. In particular, do not parse, normalize,
        # summarize, or recalculate order receipts, fills, or fee amounts.
        result_rows.append({"reference": reference, "body": row["body"]})
        next_cursor = {"seq": row["seq"], "digest": row["digest"]}

    if requested_cursor["seq"] < through_seq and not result_rows:
        _fail(SOURCE_CHANGED)

    return {
        "schema": SCHEMA,
        "execution_authority": False,
        "source_owner": SOURCE_OWNER,
        "account_id": account_id,
        "through_seq": through_seq,
        "through_digest": through_digest,
        "rows": result_rows,
        "cursor": next_cursor,
        "has_more": next_cursor["seq"] < through_seq,
    }


def resolve_finance_references(
    ledger: Any, references: list[dict[str, Any]], *, account_id: str,
) -> dict[str, Any]:
    """Resolve saved Ledger references by exact sequence and digest.

    The Ledger remains the only authority for event bytes. This function does
    not infer order state or recalculate receipts, fills, or fees.
    """
    if (not callable(getattr(ledger, "event_facts", None))
            or type(account_id) is not str or not account_id
            or type(references) not in {list, tuple} or not 1 <= len(references) <= 8):
        _fail(INPUT_INVALID)
    normalized: list[dict[str, Any]] = []
    for reference in references:
        if (type(reference) is not dict
                or set(reference) != {"owner", "account_id", "seq", "digest"}
                or reference.get("owner") != SOURCE_OWNER
                or reference.get("account_id") != account_id
                or type(reference.get("seq")) is not int or reference["seq"] < 1
                or not _valid_digest(reference.get("digest"))):
            _fail(INPUT_INVALID)
        normalized.append({"seq": reference["seq"], "digest": reference["digest"]})
    if len({reference["seq"] for reference in normalized}) != len(normalized):
        _fail(INPUT_INVALID)
    page = _call_event_facts(ledger, references=normalized, limit=len(normalized))
    if _owner_account_id(page) != account_id:
        _fail(ACCOUNT_MISMATCH)
    rows = page.get("rows")
    if type(rows) is not list or len(rows) != len(normalized):
        _fail(SOURCE_CHANGED)
    by_seq = {row.get("seq"): row for row in rows if type(row) is dict}
    resolved: list[dict[str, Any]] = []
    for reference, exact in zip(references, normalized):
        row = by_seq.get(exact["seq"])
        if (row is None or row.get("digest") != exact["digest"]
                or type(row.get("body")) is not dict):
            _fail(SOURCE_CHANGED)
        resolved.append({"reference": dict(reference), "body": row["body"]})
    return {
        "schema": SCHEMA,
        "execution_authority": False,
        "source_owner": SOURCE_OWNER,
        "account_id": account_id,
        "rows": resolved,
        "reference_result": "PASS",
    }


def resolve_finance_references_connection(
    db: Any, references: list[dict[str, Any]], *, account_id: str,
) -> dict[str, Any]:
    """Resolve exact Ledger audit rows from a cold, already-open SQLite copy."""
    if not callable(getattr(db, "execute", None)):
        _fail(INPUT_INVALID)
    from aq_next.persistence.event_facts import source_page
    from aq_next.persistence.ledger import PaperLedgerStore

    try:
        state = PaperLedgerStore._load(db)
    except Exception as error:
        _fail(OWNER_INVALID)
    if state.get("account_id") != account_id:
        _fail(ACCOUNT_MISMATCH)
    normalized: list[dict[str, Any]] = []
    for reference in references:
        if (type(reference) is not dict
                or set(reference) != {"owner", "account_id", "seq", "digest"}
                or reference.get("owner") != SOURCE_OWNER
                or reference.get("account_id") != account_id
                or type(reference.get("seq")) is not int or reference["seq"] < 1
                or not _valid_digest(reference.get("digest"))):
            _fail(INPUT_INVALID)
        normalized.append({"seq": reference["seq"], "digest": reference["digest"]})
    if len({reference["seq"] for reference in normalized}) != len(normalized):
        _fail(INPUT_INVALID)
    try:
        page = source_page(
            db, "SELECT seq,digest,body FROM audit", limit=max(1, len(normalized)),
            references=normalized,
        ) if normalized else {"rows": []}
    except Exception:
        _fail(SOURCE_CHANGED)
    rows = page.get("rows")
    if type(rows) is not list or len(rows) != len(normalized):
        _fail(SOURCE_CHANGED)
    by_seq = {row.get("seq"): row for row in rows if type(row) is dict}
    resolved = []
    for reference in references:
        row = by_seq.get(reference["seq"])
        if row is None or row.get("digest") != reference["digest"] or type(row.get("body")) is not dict:
            _fail(SOURCE_CHANGED)
        resolved.append({"reference": dict(reference), "body": row["body"]})
    return {
        "schema": SCHEMA,
        "execution_authority": False,
        "source_owner": SOURCE_OWNER,
        "account_id": account_id,
        "rows": resolved,
        "reference_result": "PASS",
    }


def finance_reference_facts_connection(db: Any, *, state: dict[str, Any] | None = None) -> dict[str, Any]:
    """Return a bounded Ledger cut plus exact first/tail audit anchors.

    The full audit chain is verified by Ledger._load. Anchors make the saved
    cut independently addressable while keeping the original event bodies in
    the Ledger database itself.
    """
    if not callable(getattr(db, "execute", None)):
        _fail(OWNER_INVALID)
    from aq_next.persistence.ledger import PaperLedgerStore, canonical

    try:
        owner_state = PaperLedgerStore._load(db) if state is None else state
        count, head_seq = db.execute("SELECT COUNT(*),COALESCE(MAX(seq),0) FROM audit").fetchone()
        tail = db.execute("SELECT digest FROM audit WHERE seq=?", (head_seq,)).fetchone() if head_seq else None
        first = db.execute("SELECT seq,digest FROM audit ORDER BY seq LIMIT 1").fetchone() if head_seq else None
    except Exception:
        _fail(OWNER_INVALID)
    if (type(owner_state) is not dict or type(count) is not int or type(head_seq) is not int
            or count != head_seq or (head_seq == 0 and (tail is not None or first is not None))
            or (head_seq > 0 and (tail is None or first is None or not _valid_digest(tail[0])
                                 or not _valid_digest(first[1])))):
        _fail(OWNER_INVALID)
    account_id = owner_state.get("account_id")
    if type(account_id) is not str or not account_id:
        _fail(OWNER_INVALID)
    references = []
    if first is not None:
        references.append({"owner": SOURCE_OWNER, "account_id": account_id,
                           "seq": first[0], "digest": first[1]})
    if tail is not None and (first is None or tail[0] != first[1] or head_seq != first[0]):
        references.append({"owner": SOURCE_OWNER, "account_id": account_id,
                           "seq": head_seq, "digest": tail[0]})
    resolved = resolve_finance_references_connection(db, references, account_id=account_id)
    return {
        "schema": SCHEMA,
        "source_owner": SOURCE_OWNER,
        "execution_authority": False,
        "account_id": account_id,
        "event_count": count,
        "through_seq": head_seq,
        "through_digest": tail[0] if tail else None,
        "references": [item["reference"] for item in resolved["rows"]],
        "reference_result": "PASS",
        "ledger_state_hash": hashlib.sha256(canonical(owner_state).encode()).hexdigest(),
    }
