"""Empirically probe Xiaomi MiMo request limits without recording secrets.

The probe uses the same OpenAI-compatible Chat Completions wire contract as the
product.  It records only request sizes, HTTP status/error class, and the
provider's reported usage.  The API key is read from ``AQN_MODEL_API_KEY`` and
is never printed or written to the report.

Examples::

    $env:AQN_MODEL_API_KEY = '...'
    python scripts/probe_mimo_limits.py --output-json build/mimo-limit-probe.json
    python scripts/probe_mimo_limits.py --input-token-ceiling 65536

``max_tokens`` probing is cheap because the prompt asks for one short word; it
finds the server's accepted completion parameter ceiling.  Input probing is
bounded by ``--input-token-ceiling`` and should be raised deliberately because
large prompts consume provider quota.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


DEFAULT_BASE_URL = "https://api.xiaomimimo.com/v1"
DEFAULT_MODEL = "mimo-v2.5"
_OUTPUT_STEPS = (512, 1024, 2048, 4096, 8192, 16384, 32768, 65536, 131072, 262144)
_INPUT_STEPS = (8192, 16384, 32768, 65536)


def _url(base_url: str) -> str:
    return base_url.rstrip("/") + "/chat/completions"


def _one_request(*, endpoint: str, api_key: str, model: str, messages: list[dict[str, str]], max_tokens: int, timeout: float) -> dict[str, Any]:
    payload = {
        "model": model,
        "messages": messages,
        "max_tokens": max_tokens,
        # Structured Paper calls need visible JSON budget; this also makes the
        # measured completion ceiling independent of hidden reasoning tokens.
        "thinking": {"type": "disabled"},
    }
    encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    started = time.monotonic()
    request = Request(
        endpoint,
        data=encoded,
        headers={
            "Accept": "application/json",
            "Content-Type": "application/json",
            "Authorization": "Bearer " + api_key,
        },
        method="POST",
    )
    result: dict[str, Any] = {
        "request_bytes": len(encoded),
        "requested_max_tokens": max_tokens,
    }
    try:
        with urlopen(request, timeout=timeout) as response:
            raw = response.read()
            body = json.loads(raw.decode("utf-8"))
            usage = body.get("usage") if isinstance(body, dict) else None
            result.update({
                "http_status": int(response.status),
                "elapsed_seconds": round(time.monotonic() - started, 2),
                "prompt_tokens": usage.get("prompt_tokens") if isinstance(usage, dict) else None,
                "completion_tokens": usage.get("completion_tokens") if isinstance(usage, dict) else None,
                "reasoning_tokens": (
                    (usage.get("completion_tokens_details") or {}).get("reasoning_tokens")
                    if isinstance(usage, dict) else None
                ),
            })
    except HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        # Preserve a bounded provider diagnostic for reproducibility, but never
        # include request headers or payload content.
        result.update({
            "http_status": int(exc.code),
            "elapsed_seconds": round(time.monotonic() - started, 2),
            "error": raw[:500],
        })
    except (TimeoutError, URLError, OSError) as exc:
        result.update({
            "error_type": type(exc).__name__,
            "elapsed_seconds": round(time.monotonic() - started, 2),
        })
    return result


def _context_message(repetitions: int) -> list[dict[str, str]]:
    # The provider's prompt_tokens field is authoritative.  This stable token
    # is repeated only to create a deterministic, bounded context load.
    return [{"role": "user", "content": "Return OK after reading this context.\n" + ("context-token " * repetitions)}]


def run_probe(*, api_key: str, base_url: str, model: str, input_ceiling: int, timeout: float, combined_context: bool = False) -> dict[str, Any]:
    endpoint = _url(base_url)
    output_rows = []
    for value in _OUTPUT_STEPS:
        row = _one_request(
            endpoint=endpoint, api_key=api_key, model=model,
            messages=[{"role": "user", "content": "Reply with OK."}],
            max_tokens=value, timeout=timeout,
        )
        output_rows.append(row)
        if row.get("http_status") == 400 and value >= 131072:
            break

    input_steps = tuple(value for value in _INPUT_STEPS if value <= input_ceiling)
    if input_ceiling not in input_steps and input_ceiling > 0:
        input_steps += (input_ceiling,)
    input_rows = []
    for value in sorted(set(input_steps)):
        row = _one_request(
            endpoint=endpoint, api_key=api_key, model=model,
            messages=_context_message(value), max_tokens=1, timeout=timeout,
        )
        row["requested_context_repetitions"] = value
        input_rows.append(row)
        if row.get("http_status") == 400:
            break

    accepted_output = [row["requested_max_tokens"] for row in output_rows if row.get("http_status") == 200]
    accepted_input = [row for row in input_rows if row.get("http_status") == 200]
    combined_row = None
    if combined_context and accepted_input:
        # Test the largest accepted input together with the provider's measured
        # completion-parameter ceiling. A 200 means the endpoint accepts that
        # combined envelope; the short prompt still keeps actual output tiny.
        combined_row = _one_request(
            endpoint=endpoint, api_key=api_key, model=model,
            messages=_context_message(accepted_input[-1]["requested_context_repetitions"]),
            max_tokens=131072, timeout=timeout,
        )
        combined_row["requested_context_repetitions"] = accepted_input[-1]["requested_context_repetitions"]
    return {
        "schema": "AQN-MIMO-LIMIT-PROBE/1",
        "probed_at": datetime.now(timezone.utc).isoformat(),
        "base_url": base_url,
        "model": model,
        "thinking": "disabled",
        "probe_cap": {"input_token_repetitions": input_ceiling, "output_tokens": max(_OUTPUT_STEPS)},
        "observed": {
            "accepted_max_output_tokens_in_steps": max(accepted_output) if accepted_output else None,
            "largest_accepted_input_probe": accepted_input[-1] if accepted_input else None,
        },
        "output_parameter_probe": output_rows,
        "input_context_probe": input_rows,
        "combined_context_probe": combined_row,
        "interpretation": (
            "A 200 row means the server accepted the request. The largest accepted input row is a tested lower bound; "
            "raise --input-token-ceiling to search farther. The output ceiling is the largest accepted max_tokens step."
        ),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api-key-env", default="AQN_MODEL_API_KEY")
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL)
    parser.add_argument("--model", default=DEFAULT_MODEL)
    parser.add_argument("--input-token-ceiling", type=int, default=65536)
    parser.add_argument("--timeout", type=float, default=180.0)
    parser.add_argument("--output-json", type=Path)
    parser.add_argument(
        "--probe-combined-context", action="store_true",
        help="also send the largest accepted input with max_tokens=131072; high-cost bounded probe",
    )
    args = parser.parse_args(argv)
    api_key = os.environ.get(args.api_key_env, "").strip()
    if not api_key:
        parser.error(f"missing API key environment variable: {args.api_key_env}")
    if args.input_token_ceiling < 8192:
        parser.error("--input-token-ceiling must be at least 8192")
    report = run_probe(
        api_key=api_key, base_url=args.base_url, model=args.model,
        input_ceiling=args.input_token_ceiling, timeout=args.timeout,
        combined_context=args.probe_combined_context,
    )
    rendered = json.dumps(report, ensure_ascii=False, indent=2)
    print(rendered)
    if args.output_json:
        args.output_json.parent.mkdir(parents=True, exist_ok=True)
        args.output_json.write_text(rendered + "\n", encoding="utf-8")
        print("EVIDENCE_WRITTEN", args.output_json)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
