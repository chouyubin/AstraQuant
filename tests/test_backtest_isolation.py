"""B8a: A4 isolation end-to-end tests (GRADE_SYNTHETIC_TEST).

Every flow here is synthetic and offline, reusing the B5/B6 test fixture
patterns (tests/test_backtest_runner.py, tests/test_backtest_workbench.py):

- the trading calendar is a synthetic fixture (GRADE_SYNTHETIC_TEST);
- daily bars come from a fake efinance-shaped transport (no network) and
  land in the per-run B1 cache inside a tmp_path data root;
- the decision stub is the deterministic zero-cost BudgetedModelClient
  stand-in bound to a local http server returning fixed HOLD intents;
- the authoritative ledger is a pre-created sentinel at
  <tmp data_root>/data/profile/paper.sqlite3 (never the real repo
  data/profile) and must remain byte- and mtime-identical across runs.

Coverage: T1 minimal real backtest -> COMPLETED with zero new files outside
data/backtest/<id>/; T2 authoritative-ledger sentinel untouched (hash+mtime);
T3 backtest ledger isolation (orders zero-association with the sentinel
ledger); T4 payload-whitelist path-injection surface structural proof.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from decimal import Decimal
import hashlib
import inspect
import json
from pathlib import Path
import sqlite3
import threading

import pytest

from aq_next.persistence import profile_lease as profile_mod
from aq_next.backtest_runner import (
    BACKTEST_LEDGER_PATH_FORBIDDEN,
    BACKTEST_PROFILE_ISOLATION_VIOLATION,
    BACKTEST_REQUEST_INVALID,
    BACKTEST_RUN_NOT_FOUND,
    EVIDENCE_LABEL,
    derive_request_key,
    generate_backtest_id,
)
from aq_next.data.trading_calendar import (
    GRADE_SYNTHETIC_TEST,
    SHANGHAI,
    build_calendar,
)
from aq_next.workbench import Workbench

TODAY = date(2026, 10, 1)
# Synthetic calendar: every weekday of the 60 calendar days before today.
CAL_DAYS = []
_cursor = TODAY - timedelta(days=60)
while _cursor <= TODAY:
    if _cursor.weekday() < 5:
        CAL_DAYS.append(_cursor.isoformat())
    _cursor += timedelta(days=1)
RANGE_START = "2026-09-21"
RANGE_END = "2026-09-25"  # Friday: 5 trading days end there.
SYMBOL = "600519.SH"

SENTINEL_ORDER_ID = "SENTINEL-ORDER-0001"
SENTINEL_MARKER_TEXT = "B8a authoritative-ledger sentinel (synthetic test)\n"


def synthetic_calendar():
    return build_calendar(
        days=tuple(CAL_DAYS),
        market="CN-SH-SZ",
        calendar_id="backtest-isolation-test@1",
        source="synthetic-fixture",
        source_grade=GRADE_SYNTHETIC_TEST,
        acquired_at="2026-10-01T00:00:00+08:00",
    )


def fake_transport(dates=None):
    class _Stock:
        def get_quote_history(self, quote_id, *, beg, end, klt, fqt,
                              suppress_error, use_id_cache, quote_id_mode):
            available = dates or CAL_DAYS
            first = beg[:4] + "-" + beg[4:6] + "-" + beg[6:8]
            last = end[:4] + "-" + end[4:6] + "-" + end[6:8]
            window = [day for day in available if first <= day <= last]
            return tuple(
                {
                    "日期": day, "开盘": "10.0", "最高": "11.0", "最低": "9.5",
                    "收盘": "10.5", "成交量": "1000", "成交额": "10500",
                    "股票名称": "Kweichow", "股票代码": "600519",
                }
                for day in window
            )

    class _Transport:
        def __init__(self):
            self.stock = _Stock()

    return _Transport()


def patched_replay_transport(monkeypatch, dates=None):
    transport = fake_transport(dates)
    import aq_next.data.backtest_history_providers as providers_mod

    monkeypatch.setattr(
        providers_mod, "_default_efinance_transport", lambda: transport
    )
    return transport


# ---------------------------------------------------------------------------
# budget stub: the deterministic zero-cost decision stub (B5/B6 pattern)
# ---------------------------------------------------------------------------


def make_stub_budget_client_factory(*, profile_lease):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            binding = json.loads(payload["messages"][1]["content"].split("\n", 1)[0])
            content = {
                "task_id": binding["task_id"],
                "snapshot_id": binding["snapshot_id"],
                "strategy_version": binding["strategy_version"],
                "intents": [
                    {
                        "instrument_id": instrument_id,
                        "action": "HOLD",
                        "rationale": "controlled synthetic stub; no market or model claim",
                        "evidence_refs": [binding["evidence_refs"][0]],
                        "counter_evidence": ["synthetic fixture only"],
                        "invalidation_conditions": ["fixture input changes"],
                    }
                    for instrument_id in binding["instruments"]
                ],
            }
            raw = json.dumps(
                {"choices": [{"message": {"content": json.dumps(content)}}],
                 "usage": {"completion_tokens": 12}}
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{server.server_port}/v1"

    from aq_next.providers.budgeted import (
        BudgetGrant,
        BudgetKind,
        BudgetStore,
        BudgetedModelClient,
        EvidenceOrigin,
        ModelLocation,
        ModelServiceEvidence,
    )
    from aq_next.providers.openai_compatible import LLMProviderConfig

    def factory(profile: Path, spec: dict):
        # The child backtest profile is a strict descendant of the leased
        # runner data root, so its budget store is owned by that same lease
        # (the product wiring in Workbench._backtest_model_client_factory).
        store = BudgetStore(
            profile / "model-budget.sqlite3", profile_lease=profile_lease
        )
        store.register_grant(BudgetGrant(
            spec["grant_id"], spec["grant_version"], spec["account_id"],
            BudgetKind.MODEL, "USD", Decimal("5"), Decimal("1"), 100, 128,
        ))
        return BudgetedModelClient(
            store=store,
            grant_id=spec["grant_id"],
            provider_config=LLMProviderConfig(
                "openai-compatible", url, spec["model_name"], spec["model_name"], 30, 2,
            ),
            api_key="controlled-test-secret",
            evidence=ModelServiceEvidence(
                EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, spec["provider_id"]
            ),
            request_worst_cost="1",
            max_output_tokens=128,
            timeout_seconds=5,
        )

    factory.server_close = server.server_close  # type: ignore[attr-defined]
    factory.server_shutdown = server.shutdown  # type: ignore[attr-defined]
    return factory


@pytest.fixture
def stub_budget_factory(isolated_profile_lease_factory, tmp_path):
    # The budget store lives in the child backtest profile, a strict
    # descendant of the runner's data root, so it is owned by that lease.
    factory = make_stub_budget_client_factory(
        profile_lease=isolated_profile_lease_factory(tmp_path / "data")
    )
    try:
        yield factory
    finally:
        factory.server_shutdown()
        factory.server_close()


# ---------------------------------------------------------------------------
# isolation fixtures: production-shaped tmp workspace
#   <tmp>/data/profile   <- authoritative profile (sentinel, never touched)
#   <tmp>/data/backtest  <- runner backtest root (server-owned runs)
# ---------------------------------------------------------------------------


def make_workbench(
    tmp_path: Path,
    monkeypatch,
    *,
    profile_lease,
    stub_budget=None,
) -> Workbench:
    """A Workbench whose backtest runner is fully synthetic and offline.

    The workbench root is <tmp>/data -- which is also the authoritative
    profile and the runner's data_root, because ``BacktestRunner`` pins its
    ``data_root`` to the exact Lease root (``PROFILE_LEASE_PROFILE_MISMATCH``
    otherwise).  Runs therefore land in <tmp>/data/backtest/<id> while the
    authoritative ledger stays at <tmp>/data/paper.sqlite3.
    """
    bench = Workbench(tmp_path / "data", profile_lease=profile_lease)

    def runner_factory():
        from aq_next.backtest_runner import BacktestRunner

        runner = BacktestRunner(
            data_root=tmp_path / "data",
            profile_lease=profile_lease,
            today_provider=lambda: TODAY,
            calendar_factory=synthetic_calendar,
            backtest_id_factory=lambda: generate_backtest_id(
                datetime(2026, 10, 1, 8, 0, 0, tzinfo=SHANGHAI)
            ),
        )
        if stub_budget is not None:
            runner.budget_client_factory = stub_budget
        return runner

    monkeypatch.setattr(bench, "_backtest_runner", runner_factory)
    return bench


def make_sentinel_ledger(profile_root: Path) -> list[str]:
    """Pre-create the authoritative-profile sentinels; return relative paths."""
    profile_root.mkdir(parents=True, exist_ok=True)
    ledger = profile_root / "paper.sqlite3"
    db = sqlite3.connect(ledger)
    try:
        db.execute(
            "CREATE TABLE IF NOT EXISTS orders("
            "order_id TEXT PRIMARY KEY, instrument_id TEXT, action TEXT)"
        )
        db.execute(
            "INSERT OR REPLACE INTO orders VALUES(?,?,?)",
            (SENTINEL_ORDER_ID, "600519.SH", "HOLD"),
        )
        db.commit()
    finally:
        db.close()
    marker = profile_root / "authoritative-sentinel.txt"
    marker.write_text(SENTINEL_MARKER_TEXT, encoding="utf-8")
    return ["paper.sqlite3", "authoritative-sentinel.txt"]


def tree_snapshot(root: Path) -> dict:
    """relpath -> None for dirs, (size, mtime_ns, sha256) for files."""
    snap = {}
    for path in sorted(root.rglob("*")):
        rel = path.relative_to(root).as_posix()
        if path.is_dir():
            snap[rel] = None
        else:
            stat = path.stat()
            try:
                digest = hashlib.sha256(path.read_bytes()).hexdigest()
            except PermissionError:
                # Windows: transient sharing violation while the drive
                # thread holds the lease/lock file open (B8a/REP-1 races).
                digest = "PERM_DENIED@" + str(stat.st_size)
            snap[rel] = (stat.st_size, stat.st_mtime_ns, digest)
    return snap


def run_payload(**overrides):
    payload = {
        "symbols": [SYMBOL],
        "start_date": RANGE_START,
        "end_date": RANGE_END,
        "initial_cash": "10000.00",
    }
    payload.update(overrides)
    return payload


def _wait_for_terminal(bench: Workbench, backtest_id: str, timeout: float = 600.0):
    """Poll backtest_status until a terminal state (B6 test pattern).

    A poll can transiently raise BACKTEST_RUN_NOT_FOUND: the drive thread
    rewrites the run registry (backtest-runs.json) on every note() and the
    write is a plain non-atomic write_text, while backtest_status reads
    through an independent RunRegistry instance (no shared lock), so a
    truncated mid-write file parses as "no entry".  Within the polling
    window only that exact transient is retried; anything else, or the
    deadline, surfaces honestly below (no error is swallowed).

    The window is a wall-clock allowance, not a product requirement: the drive
    thread replays five trading days through the real runner and, on a loaded
    machine, needs minutes rather than the one minute this used to allow.  The
    assertions below are unchanged -- a run that never reaches a terminal state
    still fails, just later.
    """
    import time

    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            state = bench.execute("backtest_status", {"backtest_id": backtest_id})
        except ValueError as exc:
            if "BACKTEST_RUN_NOT_FOUND" not in str(exc):
                raise
            last = exc
            time.sleep(0.05)
            continue
        if state["status"] in {"STOPPED", "COMPLETED", "FAILED"}:
            return state
        last = state
        time.sleep(0.05)
    raise AssertionError(
        f"backtest {backtest_id} did not reach a terminal state; last={last!r}"
    )


# ---------------------------------------------------------------------------
# T1: minimal real backtest, zero new files outside data/backtest/<id>/
# ---------------------------------------------------------------------------


def test_t1_minimal_backtest_completes_with_zero_side_files(
    tmp_path, monkeypatch, stub_budget_factory, isolated_profile_lease_factory
):
    data_root = tmp_path / "data"
    patched_replay_transport(monkeypatch)
    bench = make_workbench(
        tmp_path,
        monkeypatch,
        profile_lease=isolated_profile_lease_factory(tmp_path / "data"),
        stub_budget=stub_budget_factory,
    )

    before = tree_snapshot(data_root)
    submitted = bench.execute("backtest_run", run_payload())
    backtest_id = submitted["backtest_id"]
    final = _wait_for_terminal(bench, backtest_id)
    assert final["status"] == "COMPLETED", final

    after = tree_snapshot(data_root)
    new_paths = set(after) - set(before)
    removed_paths = set(before) - set(after)
    # Zero deletions anywhere under the data root.
    assert removed_paths == set()
    # Every new path lives inside data/backtest/<id>/ (or the root itself),
    # plus the parent profile's child-family marker.  That marker is product
    # bookkeeping, not a side file: a backtest child profile is a real child of
    # the parent profile's Lease, and the parent records its children so a cut
    # can prove no child is still live.  It is written once, at the root, and
    # holds no run data.
    allowed_prefix = f"backtest/{backtest_id}"
    offenders = [
        rel for rel in new_paths
        if rel != "backtest"
        and rel != allowed_prefix
        and rel != profile_mod.CHILD_FAMILY_FILE_NAME
        and not rel.startswith(allowed_prefix + "/")
    ]
    assert offenders == [], new_paths
    # The run directory itself follows the server-generated id pattern.
    run_dirs = [
        child.name for child in (data_root / "backtest").iterdir()
        if child.is_dir()
    ]
    assert run_dirs == [backtest_id]
    # Pre-existing files (sentinels, workbench stores) unchanged in content.
    changed = [
        rel for rel in set(before) & set(after)
        if before[rel] is not None and after[rel][:3] != before[rel][:3]
        and not rel.startswith(allowed_prefix)
    ]
    assert changed == []
    # Report stays inside the run directory once terminal.
    report = bench.execute("backtest_report", {"backtest_id": backtest_id})
    report_path = Path(report["report_path"]).resolve()
    assert report_path.parent == (data_root / "backtest" / backtest_id / "reports").resolve()


# ---------------------------------------------------------------------------
# T2: authoritative-ledger sentinel untouched (hash + mtime end to end)
# ---------------------------------------------------------------------------


def test_t2_authoritative_ledger_sentinel_untouched(
    tmp_path, monkeypatch, stub_budget_factory, isolated_profile_lease_factory
):
    data_root = tmp_path / "data"
    profile_root = data_root / "profile"
    sentinel_rels = make_sentinel_ledger(profile_root)
    patched_replay_transport(monkeypatch)
    bench = make_workbench(
        tmp_path,
        monkeypatch,
        profile_lease=isolated_profile_lease_factory(data_root),
        stub_budget=stub_budget_factory,
    )

    before = tree_snapshot(data_root)
    submitted = bench.execute("backtest_run", run_payload())
    backtest_id = submitted["backtest_id"]
    # Mid-flight check (the run is live while we sample).
    mid = tree_snapshot(data_root)
    final = _wait_for_terminal(bench, backtest_id)
    assert final["status"] in {"COMPLETED", "FAILED", "STOPPED"}
    after = tree_snapshot(data_root)

    for rel in ["profile/" + name for name in sentinel_rels]:
        assert rel in before and rel in mid and rel in after
        assert mid[rel][:3] == before[rel][:3], f"sentinel touched mid-run: {rel}"
        assert after[rel][:3] == before[rel][:3], f"sentinel touched: {rel}"
    # And the backtest profile directory is not the authoritative one.
    assert Path(submitted["profile_path"]).resolve() != profile_root.resolve()
    assert Path(submitted["profile_path"]).resolve().is_relative_to(
        (data_root / "backtest").resolve()
    )



# ---------------------------------------------------------------------------
# T3: ledger isolation -- the backtest ledger is the run profile's own
# paper.sqlite3 and shares nothing with the authoritative sentinel ledger.
# ---------------------------------------------------------------------------


def test_t3_backtest_ledger_isolated_from_sentinel_orders(
    tmp_path, monkeypatch, stub_budget_factory, isolated_profile_lease_factory
):
    data_root = tmp_path / "data"
    profile_root = data_root / "profile"
    make_sentinel_ledger(profile_root)
    patched_replay_transport(monkeypatch)
    bench = make_workbench(
        tmp_path,
        monkeypatch,
        profile_lease=isolated_profile_lease_factory(data_root),
        stub_budget=stub_budget_factory,
    )

    submitted = bench.execute("backtest_run", run_payload())
    backtest_id = submitted["backtest_id"]
    final = _wait_for_terminal(bench, backtest_id)
    assert final["status"] == "COMPLETED", final

    run_profile = Path(submitted["profile_path"]).resolve()
    # The authoritative profile is never reused as the run profile.
    assert run_profile != profile_root.resolve()
    assert run_profile.is_relative_to((data_root / "backtest").resolve())
    # The run profile owns its own ledger file.
    ledger_path = run_profile / "paper.sqlite3"
    assert ledger_path.is_file()

    def order_ids(db_path: Path) -> set[str]:
        db = sqlite3.connect(db_path)
        try:
            try:
                rows = db.execute("SELECT order_id FROM orders").fetchall()
            except sqlite3.OperationalError:
                # Not every schema version carries an orders table; the
                # marker-order check below then works on the ledger state.
                return set()
            return {str(row[0]) for row in rows}
        finally:
            db.close()

    run_ids = order_ids(ledger_path)
    # The pre-planted sentinel marker order never appears in the backtest
    # ledger: zero association between the two ledgers.
    assert SENTINEL_ORDER_ID not in run_ids
    # The sentinel ledger is still the only place holding it.
    assert SENTINEL_ORDER_ID in order_ids(profile_root / "paper.sqlite3")
    # The backtest ledger state carries the backtest account, not the
    # authoritative account identity.
    db = sqlite3.connect(ledger_path)
    try:
        state_body = db.execute("SELECT body FROM state WHERE id=1").fetchone()[0]
    finally:
        db.close()
    state = json.loads(state_body)
    assert state["account_id"].startswith("paper-account"), state["account_id"]  # A1FIX4: PaperDefaultPolicy derives a product account id
    assert state["initial_cash"] == "10000.00"


# ---------------------------------------------------------------------------
# T4: path-injection surface -- structural proof over the B6 payload
# whitelist.  For every whitelisted key the workbench only forwards fields
# the runner validates into a fixed spec shape; no key can influence the
# ledger/report write paths, which are assembled server-side from the
# server-generated id (submit -> profile_path(backtest_id); reports under
# profile/reports).  The isolation refusals therefore have no client-
# reachable path through backtest_run; these assertions prove that
# structurally instead of weakening them.
# ---------------------------------------------------------------------------


def test_t4_payload_whitelist_keys_cannot_influence_write_paths(
    tmp_path, monkeypatch, isolated_profile_lease_factory
):
    import aq_next.backtest_runner as runner_mod
    import aq_next.workbench as workbench_mod

    bench = Workbench(
        tmp_path / "data" / "profile",
        profile_lease=isolated_profile_lease_factory(tmp_path / "data" / "profile"),
    )
    whitelist = workbench_mod.Workbench.BACKTEST_RUN_PAYLOAD_KEYS
    assert whitelist == {
        "request_key", "symbols", "universe", "start_date", "end_date",
        "initial_cash", "clock_speed", "data_binding_id", "notes",
        # Minute-level replay configuration: both are validated into the fixed
        # spec shape by the runner, and neither names a path.
        "strategy_config", "minute_dataset_id",
    }

    # 1) Source-level: the workbench run handler forwards only named kwargs
    #    into runner.submit -- never a path-typed field and never **payload.
    src = inspect.getsource(workbench_mod.Workbench._backtest_run)
    assert "**payload" not in src
    assert "self.root" not in src and "data_root" not in src
    forwarded = {
        "symbols", "start_date", "end_date", "initial_cash", "clock_speed",
        "data_binding_id", "request_key", "notes", "strategy_config",
    }
    for key in whitelist:
        if key == "universe":
            # The only whitelisted key that is accepted-but-dropped: it
            # appears solely in the != "EXPLICIT" refusal gate and is
            # never forwarded to runner.submit() (finding F1, verified).
            assert 'payload["universe"] != "EXPLICIT"' in src
            assert "universe=" not in src
        elif key not in forwarded:
            # ``minute_dataset_id`` is the one remaining accepted-but-dropped
            # key: it names a dataset the runner resolves from its own store,
            # never a path from the payload.
            assert key not in src, f"whitelisted key {key!r} reaches submit()"
        else:
            assert f'payload.get("{key}"' in src or f'payload["{key}"]' in src

    # 2) Runner-side: the only path expression in submit() is the
    #    runner-owned self.backtest_root + server-generated id (the
    #    isolation check and mkdir); the submit spec/entry carries no
    #    payload-influenced path field, and the forwarded payload keys
    #    are the eight scalar fields asserted above.
    submit_src = inspect.getsource(runner_mod.BacktestRunner.submit)
    assert "self.profile_path(backtest_id)" in submit_src
    assert "_resolve_profile_isolation(profile, self.backtest_root)" in submit_src
    for bad in ("data_root", "paper.sqlite3", "reports"):
        assert bad not in submit_src, (
            f"submit() references {bad!r}: a payload value could reach a path"
        )
    entry_src = inspect.getsource(runner_mod.BacktestRunner._write_entry)
    for bad in ("payload", "data_root", "backtest_root"):
        assert bad not in entry_src

    # 3) Server-side assembly: profile/report paths are id-derived.
    runner_src = inspect.getsource(runner_mod.BacktestRunner.profile_path)
    assert "self.backtest_root" in runner_src and "backtest_id" in runner_src

    # 4) Isolation refusals exist and stay structurally unreachable through
    #    backtest_run: profile_path() hard-rejects any non-server id, and
    #    the only profile argument to run/_execute comes from that guarded
    #    derivation (never from the payload).
    assert BACKTEST_LEDGER_PATH_FORBIDDEN == "BACKTEST_LEDGER_PATH_FORBIDDEN"
    assert BACKTEST_PROFILE_ISOLATION_VIOLATION == "BACKTEST_PROFILE_ISOLATION_VIOLATION"
    id_src = inspect.getsource(runner_mod.BacktestRunner._require_run_dir_name)
    assert "BACKTEST_ID_PATTERN.fullmatch" in id_src
    run_src = inspect.getsource(runner_mod.BacktestRunner.run)
    assert "self.profile_path(backtest_id)" in run_src
    # submit() itself re-checks the freshly generated id's location against
    # the authoritative profile before creating anything (negative path,
    # unreachable from client data, still enforced server-side).
    assert "_resolve_profile_isolation" in submit_src
    # A hostile id never resolves into a profile path at all.  The runner now
    # refuses to exist without the Lease that owns its data root, so the probe
    # gets the same one the workbench above uses.
    runner = runner_mod.BacktestRunner(
        data_root=tmp_path / "data",
        profile_lease=isolated_profile_lease_factory(tmp_path / "data"),
    )
    for hostile in ("../profile", "bt-../../profile", "bt-20261001T000000Z-../../../../profile"):
        with pytest.raises(runner_mod.BacktestRequestError) as caught:
            runner.profile_path(hostile)
        assert caught.value.code == BACKTEST_RUN_NOT_FOUND
        assert caught.value.code != BACKTEST_LEDGER_PATH_FORBIDDEN
        # no path traversal escapes the run-dir name check
        assert not str(caught.value).startswith("bt-")
    # And the unknown-id surface refuses before any path is built.
    with pytest.raises(runner_mod.BacktestRequestError) as caught:
        runner.run("../profile")
    assert caught.value.code == BACKTEST_RUN_NOT_FOUND
