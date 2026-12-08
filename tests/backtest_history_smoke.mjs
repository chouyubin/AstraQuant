// Backtest history smoke (node side): consume the python smoke entry's
// report JSON and assert the contract shape that the front-end (F2) and
// the matrix (DOC1) rely on.  Controlled/replay evidence only.
import { spawnSync } from "node:child_process";
import assert from "node:assert/strict";

const proc = spawnSync(
  ".venv/Scripts/python.exe",
  ["tests/backtest_smoke_report.py"],
  { encoding: "utf8", timeout: 300000, maxBuffer: 8 * 1024 * 1024 }
);

assert.equal(proc.status, 0, "smoke entry exits 0");
const match = proc.stdout.match(/SMOKE_JSON_BEGIN\r?\n([\s\S]*?)\r?\nSMOKE_JSON_END/);
assert.ok(match, "smoke JSON marker present");
const payload = JSON.parse(match[1]);

assert.equal(payload.status, "COMPLETED");
assert.equal(payload.evidence_label, "CONTROLLED/REPLAY");

const report = payload.report;
assert.equal(report.status, "COMPLETED");
assert.equal(report.evidence_label, "CONTROLLED/REPLAY");
assert.equal(report.stopped, false);
assert.ok(report.backtest_id && /^bt-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8}$/.test(report.backtest_id), "backtest_id format");
assert.ok(/^btreq-[0-9a-f]{64}$/.test(report.request_key), "request_key v1 formula");
assert.ok(report.period && report.period.start_date && report.period.end_date, "period");
assert.ok(Array.isArray(report.daily_equity) && report.daily_equity.length > 0, "daily_equity");
assert.ok(Array.isArray(report.decisions), "decisions array");
assert.ok(Array.isArray(report.data_gap), "data_gap array");
assert.ok(Array.isArray(report.orders) && Array.isArray(report.fills), "orders/fills arrays");
assert.ok("fees" in report, "fees block");
assert.ok("return_pct" in report && "final_equity" in report, "returns");

console.log("backtest history smoke: report contract shape, evidence label, id formats passed");
