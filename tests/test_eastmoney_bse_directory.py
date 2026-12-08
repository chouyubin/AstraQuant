import hashlib
import json
import unittest
from datetime import datetime, timezone

from aq_next.data.eastmoney_bse_directory import (
    BSE_SELECTOR,
    LIST_ENDPOINT,
    META_ENDPOINT,
    EastmoneyBseDirectoryError,
    EastmoneyBseDirectoryProvider,
)


def _bytes(payload):
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _list_body(total, rows):
    return _bytes({"rc": 0, "data": {"total": total, "diff": rows}})


def _row(code, name):
    return {"f12": code, "f13": 0, "f14": name}


def _meta_body(code, name, listing):
    return _bytes(
        {
            "rc": 0,
            "data": {"f57": code, "f58": name, "f189": listing},
        }
    )


class _FixedClock:
    def __init__(self, value=None):
        self.value = value or datetime(2026, 6, 1, tzinfo=timezone.utc)
        self.calls = 0

    def __call__(self):
        self.calls += 1
        return self.value


class _SequenceMonotonic:
    def __init__(self, values):
        self.values = list(values)
        self.index = 0
        self.calls = 0

    def __call__(self):
        self.calls += 1
        if self.index < len(self.values):
            value = self.values[self.index]
            self.index += 1
            return value
        return self.values[-1]


class EastmoneyBseDirectoryTests(unittest.TestCase):
    def test_complete_two_page_collection_and_capture_hashes(self):
        rows_page_1 = [_row("920001", "样本甲"), _row("920002", "样本乙")]
        rows_page_2 = [_row("920003", "样本丙"), _row("920004", "样本丁")]
        pages = {
            1: _list_body(4, rows_page_1),
            2: _list_body(4, rows_page_2),
        }
        metadata = {
            "920001": _meta_body("920001", "样本甲", 20200101),
            "920002": _meta_body("920002", "样本乙", 20240101),
            "920003": _meta_body("920003", "样本丙", 20250101),
            "920004": _meta_body("920004", "样本丁", 20260501),
        }
        page_calls = []
        metadata_calls = []

        def page_fetcher(page, size, timeout):
            page_calls.append((page, size, timeout))
            return pages[page]

        def metadata_fetcher(code, timeout):
            metadata_calls.append((code, timeout))
            return metadata[code]

        provider = EastmoneyBseDirectoryProvider(
            page_fetcher=page_fetcher,
            metadata_fetcher=metadata_fetcher,
            clock=_FixedClock(),
            monotonic=_SequenceMonotonic([0.0]),
            page_size=2,
        )
        snapshot = provider.fetch_directory()

        self.assertEqual(
            [row.code for row in snapshot.rows],
            ["920001", "920002", "920003", "920004"],
        )
        self.assertEqual([call[0] for call in page_calls], [1, 2])
        self.assertEqual(
            [call[0] for call in metadata_calls],
            ["920001", "920002", "920003", "920004"],
        )
        for row in snapshot.rows:
            self.assertEqual(row.board, "BSE_MAIN")
            self.assertEqual(row.symbol, f"{row.code}.BJ")
            self.assertEqual(row.instrument_id, f"CN.BJ.{row.code}")
            self.assertEqual(row.product_status, "L")
            self.assertIsNone(row.last_price)
            self.assertIsNone(row.turnover)
            self.assertIsNone(row.source_as_of)
        self.assertEqual(
            [row.listing_date for row in snapshot.rows],
            ["2020-01-01", "2024-01-01", "2025-01-01", "2026-05-01"],
        )
        self.assertEqual(snapshot.partition.partition_id, "BSE_A")
        self.assertEqual(snapshot.partition.reported_total, 4)
        self.assertEqual(snapshot.partition.retrieved_count, 4)
        self.assertEqual(snapshot.partition.eligible_count, 4)
        self.assertEqual(snapshot.partition.excluded_count, 0)
        self.assertEqual(snapshot.partition.exclusion_reasons, ())
        self.assertEqual(len(snapshot.captures), 6)
        self.assertEqual(
            [capture.kind for capture in snapshot.captures].count("list_page"),
            2,
        )
        self.assertEqual(
            [capture.kind for capture in snapshot.captures].count("metadata"),
            4,
        )
        expected_raw = {
            ("list_page", "1"): pages[1],
            ("list_page", "2"): pages[2],
            **{("metadata", code): raw for code, raw in metadata.items()},
        }
        for capture in snapshot.captures:
            self.assertEqual(capture.raw_bytes, expected_raw[(capture.kind, capture.key)])
            self.assertEqual(
                capture.sha256,
                hashlib.sha256(capture.raw_bytes).hexdigest(),
            )
            self.assertTrue(capture.observed_at_start.endswith("Z"))
            self.assertTrue(capture.observed_at_end.endswith("Z"))
        self.assertEqual(len(snapshot.digest), 64)
        self.assertTrue(snapshot.observed_at_start.endswith("Z"))
        self.assertTrue(snapshot.observed_at_end.endswith("Z"))

    def test_changed_total_duplicate_and_missing_page_refuse(self):
        cases = [
            (
                "list_total_changed",
                {
                    1: _list_body(3, [_row("920001", "甲"), _row("920002", "乙")]),
                    2: _list_body(4, [_row("920003", "丙")]),
                },
            ),
            (
                "list_duplicate",
                {
                    1: _list_body(4, [_row("920001", "甲"), _row("920002", "乙")]),
                    2: _list_body(4, [_row("920002", "乙"), _row("920003", "丙")]),
                },
            ),
            (
                "list_page_size",
                {
                    1: _list_body(4, [_row("920001", "甲"), _row("920002", "乙")]),
                    2: _list_body(4, [_row("920003", "丙")]),
                },
            ),
        ]
        for expected_code, pages in cases:
            with self.subTest(expected_code=expected_code):
                def page_fetcher(page, size, timeout):
                    return pages[page]

                provider = EastmoneyBseDirectoryProvider(
                    page_fetcher=page_fetcher,
                    metadata_fetcher=lambda code, timeout: b"{}",
                    clock=_FixedClock(),
                    monotonic=_SequenceMonotonic([0.0]),
                    page_size=2,
                )
                with self.assertRaises(EastmoneyBseDirectoryError) as caught:
                    provider.fetch_directory()
                self.assertEqual(caught.exception.code, expected_code)

    def test_metadata_mismatch_missing_and_future_date_refuse(self):
        list_raw = _list_body(1, [_row("920001", "目标公司")])
        variants = [
            (
                "metadata_name_mismatch",
                _bytes(
                    {
                        "rc": 0,
                        "data": {
                            "f57": "920001",
                            "f58": "错误名称",
                            "f189": 20240101,
                        },
                    }
                ),
            ),
            (
                "metadata_listing_missing",
                _bytes(
                    {
                        "rc": 0,
                        "data": {"f57": "920001", "f58": "目标公司"},
                    }
                ),
            ),
            (
                "metadata_listing_future",
                _meta_body("920001", "目标公司", 20261231),
            ),
        ]
        for expected_code, metadata_raw in variants:
            with self.subTest(expected_code=expected_code):
                def page_fetcher(page, size, timeout):
                    return list_raw

                def metadata_fetcher(code, timeout):
                    return metadata_raw

                provider = EastmoneyBseDirectoryProvider(
                    page_fetcher=page_fetcher,
                    metadata_fetcher=metadata_fetcher,
                    clock=_FixedClock(),
                    monotonic=_SequenceMonotonic([0.0]),
                )
                with self.assertRaises(EastmoneyBseDirectoryError) as caught:
                    provider.fetch_directory()
                self.assertEqual(caught.exception.code, expected_code)

    def test_deadline_and_size_bounds_refuse(self):
        long_list = b"x" * 32
        size_pages = {1: long_list}
        provider = EastmoneyBseDirectoryProvider(
            page_fetcher=lambda page, size, timeout: size_pages[page],
            metadata_fetcher=lambda code, timeout: b"{}",
            clock=_FixedClock(),
            monotonic=_SequenceMonotonic([0.0]),
            list_read_limit=8,
        )
        with self.assertRaises(EastmoneyBseDirectoryError) as caught:
            provider.fetch_directory()
        self.assertEqual(caught.exception.code, "response_size_limit")

        deadline_pages = {1: _list_body(1, [_row("920001", "甲")])}
        deadline_metadata = []

        def deadline_page_fetcher(page, size, timeout):
            return deadline_pages[page]

        def deadline_metadata_fetcher(code, timeout):
            deadline_metadata.append(code)
            return _meta_body(code, "甲", 20240101)

        provider = EastmoneyBseDirectoryProvider(
            page_fetcher=deadline_page_fetcher,
            metadata_fetcher=deadline_metadata_fetcher,
            clock=_FixedClock(),
            monotonic=_SequenceMonotonic([0.0, 0.0, 2.0]),
            overall_deadline_seconds=1.0,
        )
        with self.assertRaises(EastmoneyBseDirectoryError) as caught:
            provider.fetch_directory()
        self.assertEqual(caught.exception.code, "deadline_exceeded")
        self.assertEqual(deadline_metadata, [])

        metadata_size_pages = {1: _list_body(1, [_row("920001", "甲")])}
        provider = EastmoneyBseDirectoryProvider(
            page_fetcher=lambda page, size, timeout: metadata_size_pages[page],
            metadata_fetcher=lambda code, timeout: b"y" * 32,
            clock=_FixedClock(),
            monotonic=_SequenceMonotonic([0.0]),
            metadata_read_limit=8,
        )
        with self.assertRaises(EastmoneyBseDirectoryError) as caught:
            provider.fetch_directory()
        self.assertEqual(caught.exception.code, "response_size_limit")

    def test_lazy_construction_and_binding_snapshot_stable(self):
        calls = {"page": 0, "metadata": 0, "clock": 0, "monotonic": 0}
        list_raw = _list_body(1, [_row("920001", "甲")])
        meta_raw = _meta_body("920001", "甲", 20240101)

        def page_fetcher(page, size, timeout):
            calls["page"] += 1
            return list_raw

        def metadata_fetcher(code, timeout):
            calls["metadata"] += 1
            return meta_raw

        def clock():
            calls["clock"] += 1
            return datetime(2026, 6, 1, tzinfo=timezone.utc)

        def monotonic():
            calls["monotonic"] += 1
            return 0.0

        provider = EastmoneyBseDirectoryProvider(
            page_fetcher=page_fetcher,
            metadata_fetcher=metadata_fetcher,
            clock=clock,
            monotonic=monotonic,
            page_size=1,
        )
        first_binding = provider.binding_snapshot()
        second_binding = provider.binding_snapshot()
        self.assertEqual(first_binding, second_binding)
        self.assertEqual(calls, {"page": 0, "metadata": 0, "clock": 0, "monotonic": 0})
        self.assertIn(("provider_class", EastmoneyBseDirectoryProvider), first_binding)
        self.assertIn(("provider_module", EastmoneyBseDirectoryProvider.__module__), first_binding)
        self.assertIn(("list_endpoint", LIST_ENDPOINT), first_binding)
        self.assertIn(("meta_endpoint", META_ENDPOINT), first_binding)
        self.assertIn(("list_selector", BSE_SELECTOR), first_binding)

        snapshot = provider.fetch_directory()
        self.assertEqual(len(snapshot.rows), 1)
        self.assertGreater(calls["page"], 0)
        self.assertGreater(calls["metadata"], 0)
        self.assertGreater(calls["clock"], 0)
        self.assertGreater(calls["monotonic"], 0)
        self.assertEqual(provider.binding_snapshot(), first_binding)


if __name__ == "__main__":
    unittest.main()