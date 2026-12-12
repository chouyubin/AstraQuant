"""P0-2B deterministic calculations and factor archive contracts."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from aq_next import quant_toolkit
from aq_next.quant_toolkit import (
    compute_technical_indicators,
    evaluate_fundamentals_and_events,
    preview_readonly_factor_script, run_readonly_factor_script,
    screen_candidates,
)


WORKSPACE = Path(__file__).resolve().parents[1]


def _bars(closes):
    return [
        {"date": f"bar-{index}", "close": close, "high": close + 0.5, "low": close - 0.5, "volume": 100}
        for index, close in enumerate(closes)
    ]


class TechnicalTests(TestCase):
    def test_moving_averages_and_twenty_bar_levels(self):
        indicators = compute_technical_indicators(_bars(range(100, 160)))
        self.assertEqual(indicators["bar_count"], 60)
        self.assertEqual(indicators["latest_close"], 159)
        self.assertEqual(indicators["latest_time"], "bar-59")
        self.assertEqual(indicators["ma"], {"ma5": 157, "ma10": 154.5, "ma20": 149.5, "ma60": 129.5})
        self.assertEqual(indicators["ma_alignment"], "BULLISH")
        self.assertEqual(indicators["support_20d"], 139.5)
        self.assertEqual(indicators["resistance_20d"], 159.5)
        self.assertEqual(indicators["signals"], ["BREAKOUT_20D_HIGH"])
        falling = _bars(range(159, 99, -1))
        falling[-1]["volume"] = 60
        result = compute_technical_indicators(falling)
        self.assertEqual(result["ma_alignment"], "BEARISH")
        self.assertEqual(result["rsi14"], 0)
        self.assertIn("PULLBACK_SHRINK_VOLUME", result["signals"])

    def test_macd_cross_rsi_volume_and_gap_atr(self):
        bars = _bars([100] * 26 + [105])
        bars[-1]["volume"] = 200
        result = compute_technical_indicators(bars)
        dif = 140 / 351
        self.assertAlmostEqual(result["macd"]["dif"], dif)
        self.assertAlmostEqual(result["macd"]["dea"], 0.2 * dif)
        self.assertAlmostEqual(result["macd"]["hist"], 1.6 * dif)
        self.assertEqual(result["macd"]["cross"], "GOLDEN")
        self.assertEqual(result["rsi14"], 100)
        self.assertEqual(result["volume_ratio_5d"], 2)
        self.assertAlmostEqual(result["atr14"], 1 + 4.5 / 14)
        self.assertEqual(result["signals"], ["BREAKOUT_20D_HIGH", "VOLUME_SURGE", "MACD_GOLDEN_CROSS"])

    def test_insufficient_bars_and_zero_volume_baseline(self):
        nullable = ("macd", "rsi14", "volume_ratio_5d", "atr14", "support_20d", "resistance_20d")
        for closes in ([], [100] * 5):
            with self.subTest(count=len(closes)):
                result = compute_technical_indicators(_bars(closes))
                self.assertTrue(all(result[key] is None for key in nullable))
                self.assertIsNone(result["ma"]["ma60"])
                self.assertEqual(result["ma_alignment"], "INSUFFICIENT_BARS")
                self.assertEqual(result["signals"], [])
        bars = _bars([100] * 14)
        for bar in bars[:-1]:
            bar["volume"] = 0
        result = compute_technical_indicators(bars)
        self.assertEqual(result["atr14"], 1)
        self.assertIsNone(result["rsi14"])
        self.assertIsNone(result["volume_ratio_5d"])


class ScreeningTests(TestCase):
    def test_invalid_ma_rejected_for_all_ma_presets(self):
        from aq_next.strategy_presets import BUILTIN_STRATEGY_PRESETS

        for preset in ("short_term_sprint", "swing_ma_slope", "value_inflection"):
            with self.subTest(preset=preset), self.assertRaisesRegex(ValueError, "ma must be a mapping"):
                screen_candidates([{"ma": None}], BUILTIN_STRATEGY_PRESETS[preset]["rules"])

    def test_structured_risks_and_missing_values(self):
        result = evaluate_fundamentals_and_events({
            "name": "*ST样本", "revenue_yoy_pct": " 12.5% ", "net_profit_yoy_pct": -23,
            "pe_ttm": "NaN", "main_net_inflow": 0, "sector": "电子",
            "risk_flags": ["股东减持计划"],
            "events": [{"title": "限售股解禁和临时停牌"}, "年报业绩预告首亏"],
        })
        self.assertTrue(result["is_st"])
        self.assertEqual(result["revenue_yoy_pct"], 12.5)
        self.assertEqual(result["net_profit_yoy_pct"], -23)
        self.assertEqual(result["main_net_inflow"], 0)
        self.assertEqual(result["sector"], "电子")
        self.assertTrue({"ST", "SHAREHOLDER_REDUCTION", "SHARE_UNLOCK", "EARNINGS_LOSS_WARNING",
                         "SUSPENSION"}.issubset(result["risk_flags"]))
        self.assertEqual(result["missing_fields"], ["pe_ttm", "pb", "sector_strength"])
        self.assertTrue(all(result[field] is None for field in result["missing_fields"]))
        self.assertIsNone(evaluate_fundamentals_and_events({})["is_st"])

    def test_rule_filter_sort_and_evidence(self):
        rows = [{
            "symbol": "600002.SH", "is_st": False, "ma_alignment": "BULLISH", "volume_ratio_5d": 2,
            "rsi14": 65, "pe_ttm": 20, "main_net_inflow": 150, "market_cap": 2000,
            "sector": "电子", "signals": ["VOLUME_SURGE"], "source": "test-provider", "as_of": "2026-12-11",
        }]
        rows += [{**rows[0], "symbol": "600001.SH", "signals": ["VOLUME_SURGE", "BREAKOUT_20D_HIGH"]},
                 {**rows[0], "is_st": True}, {**rows[0], "volume_ratio_5d": None},
                 {**rows[0], "sector": "银行"}, {**rows[0], "signals": []}]
        rules = {
            "ma_alignment": "BULLISH", "min_volume_ratio": 1.5, "max_volume_ratio": 3,
            "rsi_min": 50, "rsi_max": 70, "pe_max": 25, "min_main_net_inflow": 100,
            "min_market_cap": 1500, "max_market_cap": 2500, "sector_in": ["电子"],
            "required_signals": ["VOLUME_SURGE"], "top_n": 1,
        }
        result = screen_candidates(rows, rules)
        self.assertEqual(result["total_scanned"], 6)
        self.assertEqual(result["matched_count"], 2)
        self.assertEqual(result["rejected_summary"], {
            "exclude_st": 1, "min_volume_ratio": 1, "sector_in": 1, "required_signals": 1,
        })
        candidate, = result["candidates"]
        self.assertEqual((candidate["symbol"], candidate["score"]), ("600001.SH", 2))
        self.assertEqual(candidate["matched_evidence"]["min_volume_ratio"], {
            "value": 2, "source": "test-provider", "time": "2026-12-11",
        })
        self.assertEqual(len(screen_candidates([rows[0]] * 51, {"top_n": 100})["candidates"]), 50)

    def test_raw_bars_supply_screen_values_and_origin(self):
        bars = _bars([100] * 25 + [105])
        bars[-1].update(volume=225, source="test-bars")
        row = {"name": "样本", "bars": bars, "volume_ratio_5d": 99, "source": "test-snapshot"}
        candidate, = screen_candidates([row], {"max_volume_ratio": 3})["candidates"]
        self.assertEqual(candidate["matched_evidence"]["max_volume_ratio"], {
            "value": 2.25, "source": "test-bars", "time": "bar-25",
        })


class FactorTests(TestCase):
    def test_preview_keeps_source_and_last_result_bytes(self):
        with TemporaryDirectory() as directory:
            profile = Path(directory)
            code = "def compute(data):\n    return data['value']\n"
            self.assertTrue(preview_readonly_factor_script(factor_name="example", code=code,
                                                          data_context={"value": 1})["ok"])
            self.assertEqual(list(profile.iterdir()), [])
            archived = run_readonly_factor_script(profile, factor_name="example", code=code, data_context={"value": 1})
            paths = [Path(archived[key]) for key in ("source_path", "result_path")]
            before = [(path.read_bytes(), path.stat().st_mtime_ns) for path in paths]
            preview = preview_readonly_factor_script(factor_name="example", code=code.replace("return", "return 2 *"),
                                                     data_context={"value": 4})
            self.assertEqual(preview, {"ok": True, "status": "OK", "result": 8})
            self.assertEqual([(path.read_bytes(), path.stat().st_mtime_ns) for path in paths], before)

    def test_legal_script_archives_and_input_is_readonly(self):
        data = {"rows": [{"close": 10}, {"close": 14}]}
        code = (
            "from statistics import mean\nfrom decimal import Decimal\nimport math\n"
            "from datetime import date\nimport json\n"
            "def compute(data):\n"
            "    closes = [row['close'] for row in data['rows']]\n"
            "    return json.loads(json.dumps({'mean': mean(closes), 'root': math.sqrt(16),\n"
            "        'decimal': str(Decimal('0.10') + Decimal('0.20')), 'date': date(2026, 12, 11).isoformat()}))\n"
        )
        with TemporaryDirectory(dir=WORKSPACE, prefix=".p02b-test-") as directory:
            profile = Path(directory)
            result = run_readonly_factor_script(profile, factor_name="均值-1", code=code, data_context=data)
            self.assertTrue(result["ok"], result)
            self.assertEqual(result["result"], {"mean": 12, "root": 4, "decimal": "0.30", "date": "2026-12-11"})
            factors = profile / "workspace" / "factors"
            self.assertEqual((factors / "均值-1.py").read_text(encoding="utf-8"), code)
            archived = json.loads((factors / "均值-1_result.json").read_text(encoding="utf-8"))
            self.assertEqual(archived["result"], result["result"])
            self.assertEqual(archived["source_sha256"], result["version"])
            mutation = "def compute(data):\n    data['rows'][0]['close'] = 0\n    return 1\n"
            blocked = run_readonly_factor_script(profile, factor_name="mutation", code=mutation, data_context=data)
            self.assertEqual(blocked["status"], "FACTOR_ERROR")
            self.assertEqual(data["rows"][0]["close"], 10)
            self.assertFalse((factors / "mutation.py").exists())

    def test_ast_rejects_forbidden_operations_and_names(self):
        cases = [("invalid", code) for code in (
            "import os\ndef compute(data):\n    return 0\n",
            "def compute(data):\n    return open('probe')\n",
            "def compute(data):\n    return object.__subclasses__()\n",
        )] + [(name, "def compute(data):\n    return 1\n") for name in ("CON", "COM1", "../escape")]
        with TemporaryDirectory(dir=WORKSPACE, prefix=".p02b-test-") as directory:
            profile = Path(directory)
            for name, code in cases:
                with self.subTest(name=name, code=code):
                    result = run_readonly_factor_script(profile, factor_name=name, code=code, data_context={})
                    self.assertEqual(result["status"], "FACTOR_REJECTED")
            self.assertFalse((profile / "workspace").exists())

    def test_timeout_and_archive_rejection(self):
        with TemporaryDirectory(dir=WORKSPACE, prefix=".p02b-test-") as directory:
            profile = Path(directory)
            result = run_readonly_factor_script(profile, factor_name="loop", data_context={}, timeout_seconds=0.05,
                                                code="def compute(data):\n    while True:\n        pass\n")
            self.assertEqual(result["status"], "FACTOR_TIMEOUT")
            self.assertFalse((profile / "workspace").exists())

            factors = profile / "workspace" / "factors"
            (factors / "blocked_result.json").mkdir(parents=True)
            result = run_readonly_factor_script(profile, factor_name="blocked", data_context={},
                                                code="def compute(data):\n    return 1\n")
            self.assertEqual(result["status"], "FACTOR_ARCHIVE_ERROR")
            self.assertFalse((factors / "blocked.py").exists())

    def test_timed_out_native_factor_worker_is_reaped(self):
        code = "def compute(data):\n    return sum(range(10**11))\n"
        children = []
        popen = quant_toolkit.subprocess.Popen

        def capture(*args, **kwargs):
            child = popen(*args, **kwargs)
            children.append(child)
            return child

        with patch.object(quant_toolkit.subprocess, "Popen", side_effect=capture):
            outcome = preview_readonly_factor_script(factor_name="native", code=code, data_context={},
                                                     timeout_seconds=0.5)
        self.assertEqual(outcome["status"], "FACTOR_TIMEOUT")
        self.assertEqual(len(children), 1)
        self.assertIsNotNone(children[0].poll())

    def test_factor_process_bounds_allocation_and_encoded_output(self):
        for count, error in ((300_000, "256 KiB"), (1_000_000_000, "MemoryError")):
            with self.subTest(count=count):
                result = preview_readonly_factor_script(
                    factor_name="size", code=f"def compute(data): return 'a' * {count}", data_context={},
                )
                self.assertEqual(result["status"], "FACTOR_ERROR")
                self.assertIn(error, result["error"])
