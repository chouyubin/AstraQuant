"""Focused SOURCE guard cases for resource assembly's original profile lease."""

from __future__ import annotations

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.paper_runtime_resources import (
    PaperRuntimeResourceError,
    _configured_route_provider_type,
    build_product_runtime_resources,
)
from aq_next.providers.configured_model import ConfiguredModelError


def test_resource_assembly_requires_exact_same_root_lease_before_profile_writes(tmp_path):
    profile = tmp_path / "paper-profile"
    profile.mkdir()
    foreign_root = tmp_path / "foreign-profile"
    foreign_root.mkdir()
    lease = ProfileLease.acquire(profile)
    foreign = ProfileLease.acquire(foreign_root)
    try:
        with pytest.raises(TypeError):
            build_product_runtime_resources(profile, {})

        before = tuple(sorted(path.name for path in profile.iterdir()))
        with pytest.raises(PaperRuntimeResourceError) as error:
            build_product_runtime_resources(
                profile, {}, profile_lease=foreign,
            )
        assert error.value.code == "PAPER_PROFILE_LEASE_INVALID"
        after = tuple(sorted(path.name for path in profile.iterdir()))
        assert after == before
        assert after == (".aq-next-profile.lock",)
    finally:
        foreign.close()
        lease.close()


@pytest.mark.parametrize(
    ("protocol", "provider_id", "expected"),
    (
        ("openai-chat-completions", "USER_CONFIGURED_OPENAI_COMPATIBLE", "openai-compatible"),
        ("anthropic-messages", "USER_CONFIGURED_ANTHROPIC", "anthropic"),
        ("google-gemini-generate-content", "USER_CONFIGURED_GOOGLE_GEMINI", "google-gemini"),
    ),
)
def test_runtime_route_builder_uses_exact_configured_provider(protocol, provider_id, expected):
    assert _configured_route_provider_type({
        "protocol": protocol, "provider_id": provider_id,
    }) == expected


def test_runtime_route_builder_rejects_native_provider_protocol_mismatch():
    with pytest.raises(ConfiguredModelError, match="ROLE_ROUTE_BINDING_MISMATCH"):
        _configured_route_provider_type({
            "protocol": "google-gemini-generate-content",
            "provider_id": "USER_CONFIGURED_ANTHROPIC",
        })
