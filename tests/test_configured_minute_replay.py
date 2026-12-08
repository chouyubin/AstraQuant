from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pytest

from aq_next.backtest_runner import (
    BacktestRunner,
    BacktestRequestError,
    ReplayCacheMarketProvider,
    generate_backtest_id,
    make_replay_adapter_factory,
)
from aq_next.data import configured_minute_replay as minute_replay
from aq_next.data.configured_minute_replay import (
    ConfiguredMinuteReplayDataset,
    ConfiguredMinuteReplayError,
    load_configured_minute_replay_csv,
)
from aq_next.data.free_market_data import FreeMarketDataError
from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.data.trading_calendar import SHANGHAI
from aq_next.persistence.ledger import ClockReading
from aq_next.persistence.profile_lease import ProfileLease


_FIELDS = {
    "timestamp": "time",
    "open": "o",
    "high": "h",
    "low": "l",
    "close": "c",
    "volume": "v",
    "amount": "turnover",
}
_CSV = (
    "time,o,h,l,c,v,turnover\n"
    "2026-10-19 09:30:00,10,10.2,9.9,10.1,2,2020\n"
    "2026-10-19 09:31:00,10.1,10.3,10,10.2,3,3030\n"
    "2026-10-19 09:32:00,10.2,10.4,10.1,10.3,4,4120\n"
)


def _load(tmp_path, *, timestamp_basis="START", volume_unit="LOT_100"):
    path = tmp_path / "minute-bars.csv"
    path.write_text(_CSV, encoding="utf-8", newline="")
    return load_configured_minute_replay_csv(
        path,
        source_id="USER_LOCAL_A_SHARE_CSV",
        symbol="600519",
        exchange="SSE",
        trade_date="2026-10-19",
        timezone_name="Asia/Shanghai",
        timestamp_basis=timestamp_basis,
        volume_unit=volume_unit,
        fields=_FIELDS,
    )


def _load_scoped(tmp_path, *, symbol, exchange, trade_date):
    path = tmp_path / f"{symbol}-{trade_date}.csv"
    path.write_text(
        f"time,o,h,l,c,v\n"
        f"{trade_date} 09:30:00,10,10.2,9.9,10.1,100\n"
        f"{trade_date} 09:31:00,10.1,10.3,10,10.2,101\n"
        f"{trade_date} 09:32:00,10.2,10.4,10.1,10.3,102\n",
        encoding="utf-8",
        newline="",
    )
    return load_configured_minute_replay_csv(
        path,
        source_id=f"USER_REPLAY_{symbol}_{trade_date.replace('-', '')}",
        symbol=symbol,
        exchange=exchange,
        trade_date=trade_date,
        timezone_name="Asia/Shanghai",
        timestamp_basis="START",
        volume_unit="SHARE",
        fields={key: value for key, value in _FIELDS.items() if key != "amount"},
    )


def test_csv_input_requires_scope_and_preserves_nonqualifying_source_receipt(tmp_path):
    source = _load(tmp_path)

    assert source.symbol == "600519.SH"
    assert source.instrument_id == "CN.SH.600519"
    assert source.exchange == "SSE"
    assert source.trade_date == "2026-10-19"
    assert source.timezone_name == "Asia/Shanghai"
    assert source.timestamp_basis == "START"
    assert source.volume_unit == "LOT_100"
    assert source.bars[0].bar_start.isoformat() == "2026-10-19T09:30:00+08:00"
    assert source.bars[0].bar_end.isoformat() == "2026-10-19T09:31:00+08:00"
    assert source.bars[0].volume_shares == 200
    assert len(source.source_file_sha256) == 64
    assert len(source.bars[0].raw_row_sha256) == 64

    receipt = source.receipt()
    assert receipt["evidence_class"] == "USER_CONFIGURED_LOCAL_MINUTE_REPLAY"
    assert receipt["rights_status"] == "UNKNOWN"
    assert receipt["publisher_available_at_status"] == "UNKNOWN"
    assert receipt["queue_fill_evidence"] is False
    assert receipt["executable_capacity_evidence"] is False
    assert receipt["paper_data_eligible"] is False


def test_original_replay_factory_feeds_completed_minutes_to_existing_order_consumer(tmp_path):
    source = _load(tmp_path)
    now = datetime(2026, 10, 19, 9, 32, tzinfo=SHANGHAI)
    factory = make_replay_adapter_factory(
        object(),
        symbols=(source.symbol,),
        clock=lambda: now,
        minute_replay_input=source,
    )
    provider = factory()

    assert type(provider) is ReplayCacheMarketProvider
    rows = provider.fetch_intraday((source.symbol,), minutes=1)
    assert [row["bar_end"] for row in rows] == [
        "2026-10-19T09:31:00+08:00",
        "2026-10-19T09:32:00+08:00",
    ]
    assert all(row["source_volume_unit"] == "SHARE" for row in rows)
    assert all(row["input_volume_unit"] == "LOT_100" for row in rows)
    assert all(row["replay_source_id"] == source.source_id for row in rows)
    assert all(row["replay_source_file_sha256"] == source.source_file_sha256 for row in rows)
    assert all(row["paper_data_eligible"] is False for row in rows)
    assert all(row["executable_capacity_evidence"] is False for row in rows)

    market_data = ObservedPaperMarketData(
        (source.symbol,),
        lambda: ClockReading(now, now, "REPLAY_BACKTEST_CLOCK"),
    )
    market_data.provider = provider
    event = market_data.resolve_order({
        "order_id": "local-minute-replay-order",
        "accepted_at": "2026-10-19T09:29:00+08:00",
        "freeze_at": "2026-10-19T09:34:00+08:00",
        "execution_policy_digest": "a" * 64,
        "terms": {
            "target_date": source.trade_date,
            "instrument_id": source.instrument_id,
            "quantity": 100,
            "policy_id": "REPLAY_POLICY_FIXTURE",
        },
    })

    assert event is not None
    assert event["execution_mode"] == "PAPER_SIMULATION"
    assert event["source_provider"] == "BACKTEST-HISTORY-REPLAY"
    assert event["occurred_at"] == "2026-10-19T09:32:00+08:00"
    assert event["price"] == "10.20"
    assert event["source_volume"] == 300
    assert event["liquidity_basis"] == "PAPER_SIMULATED_QUOTE"


def test_end_labeled_bars_use_the_declared_local_timestamp_and_clock_cut(tmp_path):
    path = tmp_path / "end-bars.csv"
    path.write_text(
        "time,o,h,l,c,v\n"
        "2026-10-19T01:31:00Z,10,10.2,9.9,10.1,100\n",
        encoding="utf-8",
        newline="",
    )
    source = load_configured_minute_replay_csv(
        path,
        source_id="USER_LOCAL_END_LABELLED",
        symbol="600519",
        exchange="SSE",
        trade_date="2026-10-19",
        timezone_name="Asia/Shanghai",
        timestamp_basis="END",
        volume_unit="SHARE",
        fields={key: value for key, value in _FIELDS.items() if key != "amount"},
    )

    row = source.visible_rows(
        (source.symbol,), datetime(2026, 10, 19, 9, 31, tzinfo=SHANGHAI),
    )[0]
    assert row["bar_start"] == "2026-10-19T09:30:00+08:00"
    assert row["bar_end"] == "2026-10-19T09:31:00+08:00"
    assert row["event_time"] == row["bar_end"]
    assert row["volume"] == 100
    assert row["amount"] is None


@pytest.mark.parametrize(
    ("overrides", "expected_code"),
    (
        ({"exchange": None}, "MINUTE_REPLAY_EXCHANGE_REQUIRED"),
        ({"trade_date": None}, "MINUTE_REPLAY_TRADE_DATE_REQUIRED"),
        ({"timezone_name": None}, "MINUTE_REPLAY_TIMEZONE_REQUIRED"),
        ({"timestamp_basis": None}, "MINUTE_REPLAY_TIMESTAMP_BASIS_REQUIRED"),
        ({"volume_unit": None}, "MINUTE_REPLAY_VOLUME_UNIT_REQUIRED"),
        ({"fields": {"timestamp": "time"}}, "MINUTE_REPLAY_FIELD_MAPPING_INVALID"),
    ),
)
def test_missing_minute_contract_inputs_fail_closed(tmp_path, overrides, expected_code):
    path = tmp_path / "minute-bars.csv"
    path.write_text(_CSV, encoding="utf-8", newline="")
    arguments = {
        "source_id": "USER_LOCAL_A_SHARE_CSV",
        "symbol": "600519",
        "exchange": "SSE",
        "trade_date": "2026-10-19",
        "timezone_name": "Asia/Shanghai",
        "timestamp_basis": "START",
        "volume_unit": "SHARE",
        "fields": _FIELDS,
    }
    arguments.update(overrides)

    with pytest.raises(ConfiguredMinuteReplayError) as caught:
        load_configured_minute_replay_csv(path, **arguments)

    assert caught.value.code == expected_code


def test_public_factory_refuses_cross_symbol_configuration_and_wrong_run_scope(tmp_path):
    source = _load(tmp_path)

    with pytest.raises(BacktestRequestError) as factory_error:
        make_replay_adapter_factory(
            object(),
            symbols=("000001.SZ",),
            clock=lambda: datetime(2026, 10, 19, 9, 32, tzinfo=SHANGHAI),
            minute_replay_input=source,
        )
    assert factory_error.value.code == "MINUTE_REPLAY_SYMBOL_SCOPE_MISMATCH"

    with pytest.raises(ConfiguredMinuteReplayError) as scope_error:
        source.validate_run_scope(
            symbols=(source.symbol,), trading_days=(date(2026, 10, 20),),
        )
    assert scope_error.value.code == "MINUTE_REPLAY_TRADE_DATE_OUT_OF_SCOPE"


def test_backtest_runner_keeps_configured_input_in_its_isolated_replay_profile(tmp_path):
    source = _load(tmp_path)
    data_root = tmp_path / "primary-data-root"
    lease = ProfileLease.acquire(data_root)
    try:
        runner = BacktestRunner(
            data_root=data_root,
            profile_lease=lease,
            minute_replay_input=source,
        )
        backtest_id = generate_backtest_id(
            datetime(2026, 10, 19, 8, 0, tzinfo=SHANGHAI),
        )
        replay_profile = runner.profile_path(backtest_id)
        runner._resolve_profile_isolation(replay_profile, runner.backtest_root)

        assert runner.minute_replay_input is source
        assert replay_profile == runner.backtest_root / backtest_id
        assert data_root / "profile" not in replay_profile.parents
    finally:
        lease.close()


def test_default_replay_provider_still_refuses_missing_minute_input():
    provider = make_replay_adapter_factory(
        object(),
        symbols=("600519.SH",),
        clock=lambda: datetime(2026, 10, 19, 9, 32, tzinfo=SHANGHAI),
    )()

    with pytest.raises(FreeMarketDataError) as caught:
        provider.fetch_intraday(("600519.SH",), minutes=1)

    assert caught.value.code == "FREE_DATA_INTRADAY_EMPTY"


@pytest.mark.parametrize(
    ("symbol", "exchange"),
    (("430047", "BSE"), ("920001", "BJ")),
)
def test_bse_and_bj_inputs_keep_the_beijing_instrument_identity(
    tmp_path, symbol, exchange,
):
    source = _load_scoped(
        tmp_path, symbol=symbol, exchange=exchange, trade_date="2026-10-19",
    )

    assert source.symbol == f"{symbol}.BJ"
    assert source.instrument_id == f"CN.BJ.{symbol}"
    assert source.exchange == "BSE"


@pytest.mark.parametrize(
    ("symbol", "exchange"),
    (("920001", "SSE"), ("600519", "BSE"), ("600519", "SZSE"), ("000001", "SSE")),
)
def test_symbol_prefix_must_match_the_explicit_exchange(tmp_path, symbol, exchange):
    with pytest.raises(ConfiguredMinuteReplayError) as caught:
        _load_scoped(
            tmp_path, symbol=symbol, exchange=exchange, trade_date="2026-10-19",
        )

    assert caught.value.code == "MINUTE_REPLAY_SYMBOL_EXCHANGE_MISMATCH"


def test_csv_reader_requests_only_maximum_file_size_plus_one(tmp_path, monkeypatch):
    requested_sizes = []

    class OversizeReader:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self, size):
            requested_sizes.append(size)
            return b"x" * size

    def bounded_open(_path, mode="r", *_args, **_kwargs):
        assert mode == "rb"
        return OversizeReader()

    monkeypatch.setattr(minute_replay, "_MAX_FILE_BYTES", 8)
    monkeypatch.setattr(Path, "open", bounded_open)

    with pytest.raises(ConfiguredMinuteReplayError) as caught:
        load_configured_minute_replay_csv(
            tmp_path / "oversize.csv",
            source_id="USER_BOUNDED_READ_TEST",
            symbol="600519",
            exchange="SSE",
            trade_date="2026-10-19",
            timezone_name="Asia/Shanghai",
            timestamp_basis="START",
            volume_unit="SHARE",
            fields={key: value for key, value in _FIELDS.items() if key != "amount"},
        )

    assert requested_sizes == [minute_replay._MAX_FILE_BYTES + 1]
    assert caught.value.code == "MINUTE_REPLAY_INPUT_SIZE_INVALID"


def test_dataset_replays_each_symbol_and_date_without_prior_day_or_future_rows(tmp_path):
    inputs = (
        _load_scoped(
            tmp_path, symbol="600519", exchange="SSE", trade_date="2026-10-19",
        ),
        _load_scoped(
            tmp_path, symbol="000001", exchange="SZSE", trade_date="2026-10-19",
        ),
        _load_scoped(
            tmp_path, symbol="600519", exchange="SSE", trade_date="2026-10-20",
        ),
        _load_scoped(
            tmp_path, symbol="000001", exchange="SZSE", trade_date="2026-10-20",
        ),
    )
    dataset = ConfiguredMinuteReplayDataset(inputs)
    symbols = ("000001.SZ", "600519.SH")
    days = (date(2026, 10, 19), date(2026, 10, 20))

    dataset.validate_symbols(symbols)
    dataset.validate_run_scope(symbols, days)
    before_first_bar = dataset.visible_rows(
        symbols, datetime(2026, 10, 20, 9, 30, 30, tzinfo=SHANGHAI), 1,
    )
    visible = dataset.visible_rows(
        symbols, datetime(2026, 10, 20, 9, 31, tzinfo=SHANGHAI),
    )

    assert before_first_bar == ()
    assert len(visible) == 2
    assert {row["symbol"] for row in visible} == set(symbols)
    assert {row["bar_end"] for row in visible} == {
        "2026-10-20T09:31:00+08:00",
    }
    assert all(row["paper_data_eligible"] is False for row in visible)
    receipt = dataset.receipt()
    assert receipt["input_count"] == 4
    assert receipt["bar_count"] == 12
    assert receipt["rights_status"] == "UNKNOWN"
    assert receipt["publisher_available_at_status"] == "UNKNOWN"
    assert receipt["queue_fill_evidence"] is False
    assert receipt["executable_capacity_evidence"] is False
    assert receipt["paper_data_eligible"] is False
    assert all(item["rights_status"] == "UNKNOWN" for item in receipt["inputs"])
    assert all(
        item["publisher_available_at_status"] == "UNKNOWN"
        for item in receipt["inputs"]
    )
    assert all(item["queue_fill_evidence"] is False for item in receipt["inputs"])
    assert all(
        item["executable_capacity_evidence"] is False for item in receipt["inputs"]
    )
    assert all(item["paper_data_eligible"] is False for item in receipt["inputs"])


def test_dataset_rejects_duplicate_symbol_date_and_missing_scope_pairs(tmp_path):
    first = _load_scoped(
        tmp_path, symbol="600519", exchange="SSE", trade_date="2026-10-19",
    )
    second = _load_scoped(
        tmp_path, symbol="000001", exchange="SZSE", trade_date="2026-10-19",
    )
    third = _load_scoped(
        tmp_path, symbol="600519", exchange="SSE", trade_date="2026-10-20",
    )

    with pytest.raises(ConfiguredMinuteReplayError) as duplicate:
        ConfiguredMinuteReplayDataset((first, first))
    assert duplicate.value.code == "MINUTE_REPLAY_DATASET_DUPLICATE_SYMBOL_DATE"

    complete_day = ConfiguredMinuteReplayDataset((first, second))
    with pytest.raises(ConfiguredMinuteReplayError) as missing_day:
        complete_day.validate_run_scope(
            symbols=(first.symbol, second.symbol),
            trading_days=(date(2026, 10, 19), date(2026, 10, 20)),
        )
    assert missing_day.value.code == "MINUTE_REPLAY_DATASET_TRADING_DAY_MISSING"

    partial_day = ConfiguredMinuteReplayDataset((first, second, third))
    with pytest.raises(ConfiguredMinuteReplayError) as missing_pair:
        partial_day.validate_run_scope(
            symbols=(first.symbol, second.symbol),
            trading_days=(date(2026, 10, 19), date(2026, 10, 20)),
        )
    assert missing_pair.value.code == "MINUTE_REPLAY_DATASET_SYMBOL_DATE_MISSING"
    with pytest.raises(ConfiguredMinuteReplayError) as partial_visibility:
        partial_day.visible_rows(
            (first.symbol, second.symbol),
            datetime(2026, 10, 20, 9, 31, tzinfo=SHANGHAI),
        )
    assert partial_visibility.value.code == "MINUTE_REPLAY_DATASET_SYMBOL_DATE_MISSING"

    with pytest.raises(ConfiguredMinuteReplayError) as unknown_day:
        complete_day.visible_rows(
            (first.symbol, second.symbol),
            datetime(2026, 10, 20, 9, 31, tzinfo=SHANGHAI),
        )
    assert unknown_day.value.code == "MINUTE_REPLAY_DATASET_TRADING_DAY_MISSING"


def test_dataset_requires_exact_configured_symbol_set(tmp_path):
    source = _load(tmp_path)
    dataset = ConfiguredMinuteReplayDataset((source,))

    with pytest.raises(ConfiguredMinuteReplayError) as caught:
        dataset.validate_symbols((source.symbol, "000001.SZ"))

    assert caught.value.code == "MINUTE_REPLAY_DATASET_SYMBOL_SCOPE_MISMATCH"
