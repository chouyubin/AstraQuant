import ssl
from urllib.error import HTTPError, URLError

import pytest

from aq_next.providers.budgeted import BudgetedProviderError
from aq_next.providers.invocation_diagnostics import classify_model_exception


@pytest.mark.parametrize(("exc", "code", "status", "eligible"), [
    (HTTPError("https://example.invalid/private", 401, "private-secret", {}, None), "AUTH_INVALID", 401, False),
    (HTTPError("https://example.invalid/private", 402, "private-secret", {}, None), "QUOTA_EXHAUSTED", 402, False),
    (HTTPError("https://example.invalid/private", 429, "private-secret", {}, None), "RATE_LIMITED", 429, True),
    (HTTPError("https://example.invalid/private", 503, "private-secret", {}, None), "UPSTREAM_5XX", 503, True),
    (URLError(ssl.SSLCertVerificationError("private-secret")), "SSL_CERT_ERROR", None, False),
    (URLError(TimeoutError("private-secret")), "NETWORK_TIMEOUT", None, True),
    (BudgetedProviderError("INPUT_BYTES_LIMIT", "private-secret"), "CONTEXT_OVERFLOW", None, False),
    (BudgetedProviderError("BUDGET_EXHAUSTED", "private-secret"), "LOCAL_BUDGET_CAP", None, False),
    (BudgetedProviderError("REQUEST_INVALID", "private-secret"), "REQUEST_INVALID", None, False),
    (BudgetedProviderError("RESULT_UNKNOWN", "private-secret"), "RESULT_UNKNOWN", None, False),
])
def test_classifies_without_raw_message(exc, code, status, eligible):
    result = classify_model_exception(exc)
    assert result.error_code.value == code and result.http_status == status
    assert result.fallback_eligible is eligible
    assert "private" not in repr(result)
