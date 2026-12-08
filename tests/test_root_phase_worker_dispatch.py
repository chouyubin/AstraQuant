"""CONTROLLED / SELF_CHECK: original App-owner /8 phase worker dispatch."""

from test_paper_phase_typed_worker_v1 import (
    _close_worker_profile,
    _tap_confirm_phase,
    _worker_profile,
)


def test_worker_dispatches_exact_policy8_to_original_typed_phase_confirm(tmp_path, monkeypatch):
    env = _worker_profile(tmp_path, monkeypatch, source_volume=500)
    calls = _tap_confirm_phase(env["runtime"], monkeypatch)
    before = env["store"].snapshot()
    try:
        env["app"]._process_pending_fills()
        assert env["resolver_calls"] == [(env["order_id"], before["version"])], (
            "policy8 pending order did not reach the original Resources market owner"
        )
        assert len(calls) == 1
        assert calls[0]["resolution"] is env["resolution"]
        assert calls[0]["resolution"].result.code == "CONTROLLED_ONLY_AUTHORITY"
        after = env["store"].snapshot()
        assert after["version"] == before["version"] + 1
        assert after["orders"][env["order_id"]]["state"] == "PARTIALLY_FILLED"
        assert after["orders"][env["order_id"]]["fill_progress"]["remaining_quantity"] == (
            env["terms"].quantity - 50
        )
        _metadata, rows = env["session"].load()
        assert len([row for row in rows if row[1] == "CONFIRMATION"]) == 1
        assert env["rights"]["calls"] > 0
    finally:
        _close_worker_profile(env)
