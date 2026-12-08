import json

import pytest

from aq_next.persistence.finance_archive_refs import (
    ACCOUNT_MISMATCH,
    INPUT_INVALID,
    SCHEMA,
    SOURCE_CHANGED,
    FinanceArchiveReferenceError,
    finance_reference_facts_connection,
    finance_archive_page,
    resolve_finance_references,
    resolve_finance_references_connection,
)


def _row(seq, action, body=None):
    return {
        "seq": seq,
        "digest": f"{seq:064x}",
        "body": body if body is not None else {"action": action, "details": {}},
    }


class _LedgerOwner:
    def __init__(self, rows=(), *, account_id="paper-account-1"):
        self.rows = list(rows)
        self.account_id = account_id
        self.calls = []
        self.write_calls = 0

    def event_facts(self, *, cursor=None, limit=100, references=None):
        cursor = {"seq": 0, "digest": None} if cursor is None else dict(cursor)
        self.calls.append(
            {
                "cursor": cursor,
                "limit": limit,
                "references": references,
            }
        )
        head_seq = self.rows[-1]["seq"] if self.rows else 0
        head_digest = self.rows[-1]["digest"] if self.rows else None
        if references is not None:
            selected = []
            for reference in references:
                row = next((item for item in self.rows if item["seq"] == reference["seq"]), None)
                if row is None or row["digest"] != reference["digest"]:
                    raise ValueError("SOURCE_FACTS_INVALID")
                selected.append(row)
            return {
                "rows": selected,
                "cursor": cursor,
                "head_seq": head_seq,
                "head_digest": head_digest,
                "has_more": False,
                "account_id": self.account_id,
            }

        if cursor["seq"]:
            previous = next((row for row in self.rows if row["seq"] == cursor["seq"]), None)
            if previous is None or previous["digest"] != cursor["digest"]:
                raise ValueError("SOURCE_FACTS_INVALID")
        selected = [row for row in self.rows if row["seq"] > cursor["seq"]][:limit]
        end = (
            {"seq": selected[-1]["seq"], "digest": selected[-1]["digest"]}
            if selected
            else cursor
        )
        return {
            "rows": selected,
            "cursor": end,
            "head_seq": head_seq,
            "head_digest": head_digest,
            "has_more": end["seq"] < head_seq,
            "account_id": self.account_id,
        }


def _later_page(owner, first, *, limit=100):
    return finance_archive_page(
        owner,
        cursor=first["cursor"],
        through_seq=first["through_seq"],
        through_digest=first["through_digest"],
        account_id=first["account_id"],
        limit=limit,
    )


def test_first_page_binds_head_digest_from_same_bounded_owner_read():
    owner = _LedgerOwner([_row(1, "ACCEPT"), _row(2, "CONFIRM")])

    page = finance_archive_page(owner, limit=1)

    assert page["schema"] == SCHEMA
    assert page["execution_authority"] is False
    assert page["source_owner"] == "Ledger"
    assert page["account_id"] == owner.account_id
    assert page["through_seq"] == 2
    assert page["through_digest"] == owner.rows[-1]["digest"]
    assert [row["reference"]["seq"] for row in page["rows"]] == [1]
    assert page["cursor"] == {"seq": 1, "digest": owner.rows[0]["digest"]}
    assert page["has_more"] is True
    assert len(owner.calls) == 1
    assert owner.calls[0]["limit"] == 1


def test_fixed_cut_pagination_preserves_raw_receipts_and_excludes_later_events():
    accept_body = {
        "action": "ACCEPT",
        "details": {"command": {"result": '{"order_id":"order-1","status":"ACCEPTED"}'}},
    }
    receipt = {
        "order_id": "order-1",
        "fills": [{"fill_id": "fill-1", "quantity": 100, "price": "10.00"}],
        "fees": {"commission": "5.00", "stamp_duty": "1.00"},
    }
    confirm_body = {
        "action": "CONFIRM",
        "details": {
            "payload": {"action": "CONFIRM", "order_id": "order-1"},
            "command": {"result": json.dumps(receipt, sort_keys=True, separators=(",", ":"))},
        },
    }
    owner = _LedgerOwner(
        [
            _row(1, "ACCEPT", accept_body),
            _row(2, "CONFIRM", confirm_body),
        ]
    )

    first = finance_archive_page(owner, limit=1)
    owner.rows.append(_row(3, "CANCEL"))

    second = _later_page(owner, first, limit=2)

    assert [row["reference"]["seq"] for row in first["rows"]] == [1]
    assert [row["reference"]["seq"] for row in second["rows"]] == [2]
    assert second["rows"][0]["reference"] == {
        "owner": "Ledger",
        "account_id": owner.account_id,
        "seq": 2,
        "digest": owner.rows[1]["digest"],
    }
    assert second["rows"][0]["body"] is confirm_body
    assert json.loads(second["rows"][0]["body"]["details"]["command"]["result"]) == receipt
    assert second["through_seq"] == 2
    assert second["through_digest"] == owner.rows[1]["digest"]
    assert second["cursor"] == {"seq": 2, "digest": owner.rows[1]["digest"]}
    assert second["has_more"] is False
    assert any(
        call["references"] == [{"seq": first["through_seq"], "digest": first["through_digest"]}]
        for call in owner.calls
    )
    assert owner.write_calls == 0


def test_cut_digest_drift_fails_closed_after_source_appends():
    owner = _LedgerOwner([_row(1, "ACCEPT"), _row(2, "CONFIRM")])
    first = finance_archive_page(owner, limit=1)
    owner.rows[1]["digest"] = "f" * 64
    owner.rows.append(_row(3, "CANCEL"))

    with pytest.raises(FinanceArchiveReferenceError) as error:
        _later_page(owner, first, limit=2)

    assert error.value.code == SOURCE_CHANGED


def test_missing_cut_reference_fails_closed():
    owner = _LedgerOwner([_row(1, "ACCEPT"), _row(2, "CONFIRM")])
    first = finance_archive_page(owner, limit=1)
    owner.rows.pop(1)
    owner.rows.append(_row(3, "CANCEL"))

    with pytest.raises(FinanceArchiveReferenceError) as error:
        _later_page(owner, first, limit=2)

    assert error.value.code == SOURCE_CHANGED


def test_account_and_cut_are_required_to_continue_a_page():
    owner = _LedgerOwner([_row(1, "ACCEPT"), _row(2, "CONFIRM")])
    first = finance_archive_page(owner, limit=1)

    with pytest.raises(FinanceArchiveReferenceError) as missing_cut:
        finance_archive_page(owner, cursor=first["cursor"])

    assert missing_cut.value.code == INPUT_INVALID
    with pytest.raises(FinanceArchiveReferenceError) as wrong_account:
        finance_archive_page(
            owner,
            cursor=first["cursor"],
            through_seq=first["through_seq"],
            through_digest=first["through_digest"],
            account_id="other-account",
        )

    assert wrong_account.value.code == ACCOUNT_MISMATCH


def test_empty_ledger_captures_empty_cut_without_inventing_a_digest():
    owner = _LedgerOwner()

    page = finance_archive_page(owner)

    assert page["through_seq"] == 0
    assert page["through_digest"] is None
    assert page["rows"] == []
    assert page["cursor"] == {"seq": 0, "digest": None}
    assert page["has_more"] is False
    assert owner.write_calls == 0


def test_exact_finance_references_reject_missing_and_cross_account_rows():
    owner = _LedgerOwner([_row(1, "ACCEPT"), _row(2, "CONFIRM")])
    page = finance_archive_page(owner)
    references = [item["reference"] for item in page["rows"]]

    resolved = resolve_finance_references(owner, references, account_id=owner.account_id)

    assert resolved["reference_result"] == "PASS"
    assert [item["body"] for item in resolved["rows"]] == [row["body"] for row in owner.rows]
    assert owner.write_calls == 0
    with pytest.raises(FinanceArchiveReferenceError) as wrong_account:
        resolve_finance_references(owner, [{**references[0], "account_id": "other-account"}], account_id=owner.account_id)
    assert wrong_account.value.code == INPUT_INVALID
    owner.rows.pop()
    with pytest.raises(FinanceArchiveReferenceError) as missing:
        resolve_finance_references(owner, [references[-1]], account_id=owner.account_id)
    assert missing.value.code == SOURCE_CHANGED


def test_original_ledger_financial_history_round_trips_through_cold_references(
    tmp_path, isolated_profile_lease_factory,
):
    from test_finite_policy_integration import event, setup

    lease = isolated_profile_lease_factory(tmp_path)
    ledger, clock, terms = setup(tmp_path, profile_lease=lease)
    accepted = ledger.accept("finance-ref-buy", 1, terms)
    clock.value = "2026-09-15T16:01:00+08:00"
    ledger.confirm(
        "finance-ref-fill", 2, accepted["order_id"],
        event(terms, "10.00", fee_parameters={"fee": "6.00"}),
    )
    source_rows = ledger.event_facts(limit=100)["rows"]
    all_references = [
        {
            "owner": "Ledger", "account_id": ledger.snapshot()["account_id"],
            "seq": row["seq"], "digest": row["digest"],
        }
        for row in source_rows
    ]
    before = ledger.path.read_bytes()
    with ledger._read_connection() as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        facts = finance_reference_facts_connection(db)
        resolved = resolve_finance_references_connection(
            db, all_references, account_id=facts["account_id"],
        )
    after = ledger.path.read_bytes()
    assert before == after
    assert facts["reference_result"] == "PASS"
    assert facts["event_count"] > 0
    assert facts["through_seq"] > 0
    assert resolved["reference_result"] == "PASS"
    assert len(resolved["rows"]) == facts["event_count"] == len(source_rows)
    assert resolved["rows"] == [
        {"reference": reference, "body": row["body"]}
        for reference, row in zip(all_references, source_rows)
    ]
    assert ledger.snapshot()["cash"] == "994.00"
