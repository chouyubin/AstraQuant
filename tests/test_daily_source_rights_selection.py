"""Selector-only reproduction for scope-specific issued daily rights.

The candidates and issuer binding below are unit sentinels. They do not
construct or prove a production capability, ProfileLease, or source grant.
"""

from types import SimpleNamespace

import pytest

from aq_next import daily_scope_source
from aq_next.data import paper_daily_source_consumer as consumer
from aq_next.data import paper_market_data
from aq_next.data.paper_market_data import PaperMarketDataError


@pytest.mark.parametrize("read_purpose", [None, "COMMITTED_ORDER"], ids=["root", "settlement"])
def test_daily_source_rights_select_current_scope_without_falling_back(monkeypatch, read_purpose):
    owner = SimpleNamespace(
        _runtime=object(),
        _qualification_source_rights_issued={},
        _qualification_source_rights_revoked=set(),
    )
    spec = SimpleNamespace(policy=object())
    read_view = None if read_purpose is None else SimpleNamespace(spec=spec, purpose=read_purpose)
    resources = object()
    application = object()
    profile_lease = object()
    symbols = ("600000.SH",)
    purpose = "MODEL_QUALIFICATION"
    current_binding = {
        "resources": resources,
        "application": application,
        "profile_lease": profile_lease,
        "execution_policy": spec.policy,
        "configuration_digest": "configuration-A",
        "resource_binding_digest": "resources-shared",
        "qualified_scope_digest": "scope-A",
        "symbols": symbols,
        "purpose": purpose,
    }

    # Exact-type admission is isolated at this selector-only boundary. These
    # sentinels stand for already-issued table entries; they are not rights.
    monkeypatch.setattr(paper_market_data, "PaperMarketQualificationSourceRights", SimpleNamespace)
    monkeypatch.setattr(
        daily_scope_source, "current_daily_scope_source_view",
        lambda actual_owner: read_view if actual_owner is owner else None,
    )
    def read_current_binding(actual_owner, *, purpose):
        assert read_view is not None
        assert actual_owner is owner
        assert purpose == current_binding["purpose"]
        return current_binding

    monkeypatch.setattr(
        daily_scope_source, "daily_read_source_rights_binding", read_current_binding,
    )
    monkeypatch.setattr(
        consumer, "_daily_source_scope_symbols",
        lambda _owner, _spec, requested: requested,
    )
    common = {
        "_owner": owner,
        "_policy": spec.policy,
        "_runtime": owner._runtime,
        "qualification": "SOURCE",
        "provider_contract_id": consumer.DAILY_SOURCE_USE_CONTRACT,
        "purpose": purpose,
        "symbols": symbols,
        "_resources": resources,
        "_application": application,
        "_profile_lease": profile_lease,
        "configuration_digest": current_binding["configuration_digest"],
        "resource_binding_digest": current_binding["resource_binding_digest"],
    }
    def issued(read_purpose, scope_digest):
        return SimpleNamespace(
            **common, _daily_read_purpose=read_purpose, qualified_scope_digest=scope_digest,
        )

    previous = issued(read_purpose, "scope-A")
    current = issued(read_purpose, "scope-A")
    other_purpose = issued("COMMITTED_ORDER" if read_purpose is None else None, "scope-A")
    entries = [previous, current, other_purpose]
    if read_purpose is not None:
        entries.append(issued(read_purpose, "scope-B"))
    owner._qualification_source_rights_issued = {
        id(entry): (entry, "issued", None, None, None) for entry in entries
    }

    revalidated = []
    expired = False

    def issuer_revalidate(candidate, **binding):
        revalidated.append(candidate)
        assert binding == current_binding
        if expired:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT")
        return candidate

    owner.revalidate_qualification_source_rights = issuer_revalidate

    selected = consumer._current_rights_unscoped(
        owner, spec, ("CN.SH.600000",), purpose=purpose,
    )

    assert selected is current
    assert len(revalidated) == 1 and revalidated[0] is current

    revalidated.clear()
    expired = True
    with pytest.raises(PaperMarketDataError, match="^PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT$"):
        consumer._current_rights_unscoped(owner, spec, ("CN.SH.600000",), purpose=purpose)
    assert len(revalidated) == 1 and revalidated[0] is current

    revalidated.clear()
    expired = False
    owner._qualification_source_rights_revoked.add(id(current))
    with pytest.raises(PaperMarketDataError, match="^PAPER_DAILY_SOURCE_RIGHTS_NOT_READY$"):
        consumer._current_rights_unscoped(owner, spec, ("CN.SH.600000",), purpose=purpose)
    assert not revalidated
