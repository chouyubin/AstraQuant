import ast
import os
from pathlib import Path
import sys

import pytest


@pytest.mark.parametrize(
    ("has_stderr", "expected"), [(False, "1"), (True, "0")],
)
def test_desktop_main_configures_tqdm_before_launch(monkeypatch, has_stderr, expected):
    from aq_next import desktop

    monkeypatch.setenv("TQDM_DISABLE", "0")
    if not has_stderr:
        monkeypatch.setattr(sys, "stderr", None)
    observed = []
    monkeypatch.setattr(
        desktop, "run_desktop", lambda **kwargs: observed.append(os.environ["TQDM_DISABLE"]),
    )

    desktop.main([])

    assert observed == [expected]


def test_script_entrypoint_dispatches_through_canonical_desktop(monkeypatch):
    import multiprocessing
    from aq_next import desktop

    calls = []
    monkeypatch.setattr(multiprocessing, "freeze_support", lambda: calls.append("freeze_support"))
    monkeypatch.setattr(desktop, "main", lambda: calls.append("canonical_main"))
    tree = ast.parse(Path(desktop.__file__).read_text(encoding="utf-8"))
    guard = tree.body[-1]
    assert isinstance(guard, ast.If)

    def duplicate_main():
        raise AssertionError("entrypoint must not instantiate __main__ backend types")

    exec(compile(ast.Module(body=[guard], type_ignores=[]), desktop.__file__, "exec"),
         {"__name__": "__main__", "main": duplicate_main})
    assert calls == ["freeze_support", "canonical_main"]


def test_cli_entrypoint_routes_spawn_before_account_dispatch(monkeypatch):
    import multiprocessing
    from aq_next import desktop

    # Execute only the script guard, without importing CLI services or opening
    # a profile. A frozen worker must leave through freeze_support first.
    path = Path(desktop.__file__).with_name("cli.py")
    guard = ast.parse(path.read_text(encoding="utf-8")).body[-1]
    assert isinstance(guard, ast.If)
    code = compile(ast.Module(body=[guard], type_ignores=[]), str(path), "exec")
    calls = []
    namespace = {"__name__": "__main__", "main": lambda: calls.append("main")}
    monkeypatch.setattr(multiprocessing, "freeze_support", lambda: calls.append("freeze_support"))
    exec(code, namespace)
    assert calls == ["freeze_support", "main"]

    def divert_worker():
        calls.append("freeze_support")
        raise SystemExit(0)

    calls.clear()
    monkeypatch.setattr(multiprocessing, "freeze_support", divert_worker)
    with pytest.raises(SystemExit) as diverted:
        exec(code, namespace)
    assert diverted.value.code == 0
    assert calls == ["freeze_support"]
