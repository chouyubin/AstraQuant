"""Published service limits used when a model directory only supplies IDs."""

from functools import lru_cache
import json
from pathlib import Path
from urllib.parse import urlsplit


@lru_cache(maxsize=1)
def _catalog():
    path = Path(__file__).resolve().parents[1] / "static/assets/model-capabilities.json"
    return json.loads(path.read_text(encoding="utf-8"))["services"]


def apply_catalog_capabilities(detail, *, base_url, protocol):
    row = dict(detail)
    parsed = urlsplit(base_url)
    if parsed.scheme != "https" or parsed.query or parsed.fragment:
        return row
    endpoint = (parsed.netloc.lower() + parsed.path).rstrip("/")
    services = _catalog()
    if protocol == "anthropic-messages" and not endpoint.endswith("/v1"):
        endpoint += "/v1"
    elif protocol == "google-gemini-generate-content" and not endpoint.endswith("/v1beta"):
        endpoint += "/v1beta"
    elif endpoint == "api.deepseek.com/v1":
        endpoint = "api.deepseek.com"
    models = services.get(endpoint, {}).get(protocol, {})
    entry = models.get(row["id"])
    if entry is None:
        return row
    if not row.get("context_window") and entry.get("window"):
        row.update(context_window=entry["window"], context_source="model_catalog")
    if "supported_reasoning_efforts" not in row and "efforts" in entry:
        row.update(supported_reasoning_efforts=entry["efforts"], reasoning_effort_source="model_catalog")
        if entry.get("control"):
            row["reasoning_control"] = entry["control"]
    return row
