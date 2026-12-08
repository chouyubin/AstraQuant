import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from scripts import smoke_native_lifecycle as lifecycle


class NativeLifecycleTests(unittest.TestCase):
    def test_qa_uses_only_fixed_profile_root(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            local = root / "Local"
            exe = root / "payload" / "QuantVista-Simulation-x64.exe"
            exe.parent.mkdir()
            exe.with_name("build-manifest.json").write_text('{"package_flavor":"QA"}', encoding="utf-8")
            expected = local / "AstraQuant-Next-QA"
            self.assertEqual(lifecycle.resolve_data_dir(exe, expected, local), expected.resolve())
            with self.assertRaisesRegex(ValueError, "FIXED_QA_ROOT"):
                lifecycle.resolve_data_dir(exe, root / "arbitrary", local)
            with self.assertRaisesRegex(ValueError, "STANDARD_DATA_ROOT_REJECTED"):
                lifecycle.resolve_data_dir(exe, local / "AstraQuant-Next" / "profile", local)

    def test_exit_requires_product_handshake_and_natural_process_exit(self):
        cases = [
            ("HTTP_DRAINING", 0, set(), False, True),
            ("BLOCKED_PRECONDITION", 0, set(), False, False),
            ("HTTP_DRAINING", 0, {120}, False, False),
            ("HTTP_DRAINING", 0, set(), True, False),
            ("HTTP_DRAINING", None, set(), False, False),
            ("HTTP_DRAINING", 1, set(), False, False),
        ]
        for state, code, children, serving, expected in cases:
            with self.subTest(state=state, code=code, children=children, serving=serving):
                calls = []
                process = SimpleNamespace(wait=lambda **kw: calls.append(kw), poll=lambda: code)
                with (
                    patch.object(lifecycle, "request_backend_exit", return_value={"state": state}),
                    patch.object(lifecycle, "owned_executable_pids", return_value=children),
                    patch.object(lifecycle, "probe_health", return_value={} if serving else None),
                    patch.object(lifecycle, "terminate_pid") as force_stop,
                ):
                    receipt = lifecycle.prove_graceful_exit(process, Path("candidate.exe"), {"port": 1024})
                force_stop.assert_not_called()
                self.assertIs(receipt["graceful_exit"], expected)
                self.assertEqual(bool(calls), state == "HTTP_DRAINING")

    def test_exit_timeout_is_failed_without_force_cleanup(self):
        def timeout(**_kwargs):
            raise subprocess.TimeoutExpired("isolated-test", 35)

        process = SimpleNamespace(wait=timeout, poll=lambda: None)
        with (
            patch.object(lifecycle, "request_backend_exit", return_value={"state": "HTTP_DRAINING"}),
            patch.object(lifecycle, "owned_executable_pids", return_value={120}),
            patch.object(lifecycle, "probe_health", return_value={"port": 1024}),
            patch.object(lifecycle, "terminate_pid") as force_stop,
        ):
            receipt = lifecycle.prove_graceful_exit(process, Path("candidate.exe"), {"port": 1024})
        force_stop.assert_not_called()
        self.assertFalse(receipt["graceful_exit"])
        self.assertEqual(receipt["owned_executable_pids_remaining"], [120])

    def test_backend_attribution_excludes_another_executable_instance(self):
        process = SimpleNamespace(poll=lambda: None)
        with (
            patch.object(lifecycle, "owned_executable_pids", return_value={501, 502}),
            patch.object(lifecycle, "find_new_backend", return_value={"port": 1234, "owner_pid": 502}) as find,
        ):
            observed = lifecycle.wait_for_new_backend(process, Path("candidate.exe"), {901}, 1)
        self.assertEqual(observed["owner_pid"], 502)
        find.assert_called_once_with({901}, allowed_pids={501, 502})

    @unittest.skipUnless(os.name == "nt", "Windows lifecycle CLI only")
    def test_cim_empty_result_does_not_count_as_surviving_process(self):
        with (
            patch.object(lifecycle.shutil, "which", return_value="powershell"),
            patch.object(lifecycle.subprocess, "run", return_value=SimpleNamespace(stdout="[null]")),
        ):
            self.assertEqual(lifecycle.owned_executable_pids(SimpleNamespace(pid=1), Path("candidate.exe")), set())

    def test_forced_cleanup_overrides_apparently_successful_run(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            exe, result_path = root / "candidate.exe", root / "result.json"
            processes = [SimpleNamespace(pid=pid) for pid in (1, 2, 3)]
            with (
                patch.object(lifecycle, "loopback_listeners", return_value=[]),
                patch.object(lifecycle, "launch", side_effect=processes),
                patch.object(lifecycle, "wait_for_new_backend", side_effect=({"port": 10}, None, {"port": 20})),
                patch.object(lifecycle, "ledger_summary", return_value={"account_id": "qa", "orders": 0}),
                patch.object(lifecycle, "prove_graceful_exit", return_value={"graceful_exit": True}),
                patch.object(lifecycle, "cleanup", side_effect=([], [2], [])),
            ):
                with patch("builtins.print"):
                    self.assertEqual(lifecycle.run_lifecycle(
                        exe, root / "qa", result_path, timeout_seconds=1, second_instance_wait=1,
                    ), 1)
            data = json.loads(result_path.read_text(encoding="utf-8"))
        self.assertEqual(data["status"], "FAILED")
        self.assertEqual(data["failed_phase"], "CLEAN_EXIT_WITHOUT_FORCE")
        self.assertEqual(data["forced_cleanup_pids"], {"duplicate": [2]})
