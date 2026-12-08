
import json, sys, tempfile
from pathlib import Path
sys.path.insert(0, "tests")
import test_backtest_runner as t
import _lease_support

import threading
import json as _json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

transport = t.fake_transport()
import aq_next.data.backtest_history_providers as providers_mod
providers_mod._default_efinance_transport = lambda: transport

calls = {"n": 0}
class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_POST(self):
        payload = _json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        binding = _json.loads(payload["messages"][1]["content"].split("\n", 1)[0])
        calls["n"] += 1
        content = {
            "task_id": binding["task_id"], "snapshot_id": binding["snapshot_id"],
            "strategy_version": binding["strategy_version"],
            "intents": [
                {"instrument_id": iid, "action": "HOLD",
                 "rationale": "controlled synthetic stub; no market or model claim",
                 "evidence_refs": [binding["evidence_refs"][0]],
                 "counter_evidence": ["synthetic fixture only"],
                 "invalidation_conditions": ["fixture input changes"]}
                for iid in binding["instruments"]],
        }
        raw = _json.dumps({"choices": [{"message": {"content": _json.dumps(content)}}], "usage": {"completion_tokens": 12}}).encode()
        self.send_response(200); self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw))); self.end_headers(); self.wfile.write(raw)

server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
threading.Thread(target=server.serve_forever, daemon=True).start()
url = f"http://127.0.0.1:{server.server_port}/v1"

from pathlib import Path as P
from decimal import Decimal
from aq_next.providers.budgeted import (BudgetGrant, BudgetKind, BudgetStore, BudgetedModelClient, EvidenceOrigin, ModelLocation, ModelServiceEvidence)
from aq_next.providers.openai_compatible import LLMProviderConfig

def factory(profile: P, spec: dict):
    # The child backtest profile is a strict descendant of the leased runner
    # data root, so its budget store is owned by that same lease.
    store = BudgetStore(
        profile / "model-budget.sqlite3",
        profile_lease=_lease_support.at(profile.parent.parent),
    )
    store.register_grant(BudgetGrant(spec["grant_id"], spec["grant_version"], spec["account_id"], BudgetKind.MODEL, "USD", Decimal("5"), Decimal("1"), 100, 128))
    return BudgetedModelClient(store=store, grant_id=spec["grant_id"],
        provider_config=LLMProviderConfig("openai-compatible", url, spec["model_name"], spec["model_name"], 30, 2),
        api_key="controlled-test-secret",
        evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, spec["provider_id"]),
        request_worst_cost="1", max_output_tokens=128, timeout_seconds=5)

import aq_next.backtest_runner as runner_mod
orig_drive = runner_mod.BacktestRunner._drive_replay_days
captured = []
def spy_drive(self, app, run_state, clock, days, note, stop_event):
    real_tick = app.tick
    def spy_tick(bc):
        out = real_tick(bc)
        captured.append(dict(out))
        return out
    app.tick = spy_tick
    return orig_drive(self, app, run_state, clock, days, note, stop_event)
runner_mod.BacktestRunner._drive_replay_days = spy_drive

tmp = P(tempfile.mkdtemp())
runner = t.make_runner(tmp, data_root=tmp)
runner.budget_client_factory = factory
submitted = runner.submit(symbols=[t.SYMBOL], start_date=t.RANGE_START, end_date=t.RANGE_END, initial_cash="10000.00", clock_speed=7200)
bid = submitted["backtest_id"]
result = runner.run(bid)
print("STATUS", result["status"])
for out in captured:
    print("OUTCOME-KEYS", sorted(out.keys()))
    print(json.dumps(out, ensure_ascii=False, default=str)[:1200])
    print("---")
server.shutdown(); server.server_close()
