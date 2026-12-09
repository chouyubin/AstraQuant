"""Run the isolated Weixin long-term acceptance suite, not a live service test."""
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
TESTS = [
    "tests/test_weixin_long_term_stability.py",
    "tests/test_weixin_context_assembler.py",
    "tests/test_weixin_durable_queue_and_recovery.py",
    "tests/test_weixin_router_and_confirm_gate.py",
    "tests/test_weixin_delivery_idempotency.py",
    "tests/test_short_term_screener.py",
    "tests/test_v2_agent_policy_and_weixin.py",
]


if __name__ == "__main__":
    print("Isolated fixtures only. Does not verify live Weixin, live provider credentials, or Windows setup.", flush=True)
    raise SystemExit(subprocess.run([sys.executable, "-m", "pytest", "-q", "-s", "-o", "addopts=", *TESTS],
                                    cwd=ROOT, check=False).returncode)
