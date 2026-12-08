from __future__ import annotations

import os
import sys
from pathlib import Path


def user_data_dir() -> Path:
    override = os.environ.get("AQ_NEXT_DATA_DIR")
    if override:
        return Path(override).expanduser()
    if os.name == "nt":
        root = os.environ.get("LOCALAPPDATA") or str(Path.home() / "AppData" / "Local")
        return Path(root) / "AstraQuant-Next"
    return Path.home() / ".local" / "share" / "AstraQuant-Next"


def resource_root() -> Path:
    """Directory that holds the read-only resources shipped with the code.

    A PyInstaller onefile bundle extracts its ``datas`` into ``sys._MEIPASS`` and
    reports frozen module paths as ``<_MEIPASS>/<package>/<module>.pyc``.  The
    project root is therefore *not* reachable by walking ``__file__`` upwards in
    a bundle, while it *is* in a checkout.  Resource lookups must go through this
    function rather than a hard-coded ``parents[N]``, otherwise the same code
    resolves correctly from a checkout and incorrectly from a frozen build.
    """
    bundle = getattr(sys, "_MEIPASS", None)
    if bundle:
        return Path(bundle)
    return Path(__file__).resolve().parents[2]


def profile_dir() -> Path:
    return user_data_dir() / "profile"
