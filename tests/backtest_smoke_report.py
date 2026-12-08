"""Backtest history smoke: run one minimal backtest, print report JSON.

Controlled/replay evidence only (GRADE_SYNTHETIC_TEST).  Used by
tests/backtest_history_smoke.mjs which asserts the report contract shape.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

def main() -> int:
    from backtest_e2e_fixtures import (  # noqa: F401  (pytest fixtures via helper module)
        close_e2e_stub_budget_client_factory,
        make_e2e_workbench,
        e2e_run_payload_overrides,
        e2e_wait_for_terminal,
        make_e2e_stub_budget_client_factory,
    )
    import tempfile

    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        # Minimal monkeypatch shim (fixtures only need setattr/undo).
        class _MP:
            def __init__(self):
                self._undo = []
                self._finalizers = []
            def setattr(self, target, name, value):
                old = getattr(target, name)
                setattr(target, name, value)
                self._undo.append((target, name, old))
            def addfinalizer(self, callback):
                self._finalizers.append(callback)
            def undo(self):
                for target, name, old in reversed(self._undo):
                    setattr(target, name, old)
            def finish(self):
                first_error = None
                for callback in reversed(self._finalizers):
                    try:
                        callback()
                    except BaseException as exc:
                        if first_error is None:
                            first_error = exc
                self._finalizers.clear()
                try:
                    self.undo()
                except BaseException as exc:
                    if first_error is None:
                        first_error = exc
                if first_error is not None:
                    raise first_error

        monkeypatch = _MP()
        budget_factory = make_e2e_stub_budget_client_factory()
        try:
            bench = make_e2e_workbench(
                root,
                monkeypatch,
                request=monkeypatch,
                stub_budget=budget_factory,
                transport_mode="online",
            )
            submitted = bench.execute("backtest_run", e2e_run_payload_overrides())
            final = e2e_wait_for_terminal(bench, submitted["backtest_id"])
            report = bench.execute("backtest_report", {"backtest_id": submitted["backtest_id"]})
            payload = {
                "status": final["status"],
                "evidence_label": report.get("evidence_label") or final.get("evidence_label"),
                "report": report,
            }
            print("SMOKE_JSON_BEGIN")
            print(json.dumps(payload, ensure_ascii=False))
            print("SMOKE_JSON_END")
        finally:
            try:
                monkeypatch.finish()
            finally:
                close_e2e_stub_budget_client_factory(budget_factory)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
