"""Retired unbudgeted provider gate, retained as an explicit failing entrypoint.

Historical implementation is in Git. Real verification requires the bounded
runtime with service, identity and cost evidence. No credentials are read here.
"""


def main() -> int:
    print("REAL_LLM_PROVIDER_GATE=BLOCKED_VERIFIED_SERVICE_AND_BUDGET_REQUIRED")
    print("The legacy unbudgeted gate is retired. Use the verified budgeted runtime.")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
