"""T13 brand-integration guards: QuantVista naming and the icon pipeline.

The product ships to users as QuantVista while every internal name (the
``aq_next`` package, ledger schema, protocol fields) stays untouched.  These
tests pin the user-visible surface and the packaging wiring only:

- the native window title and the entry-point brand strings,
- the served index page brand strings,
- the release-source manifest declaring the icon asset, and
- the generated multi-size ICO being a real ICONDIR container.

They read files; they do not build anything.
"""
from __future__ import annotations

import json
from pathlib import Path
import struct


ROOT = Path(__file__).resolve().parents[1]
DESKTOP = ROOT / "src/aq_next/desktop.py"
WEB = ROOT / "src/aq_next/web.py"
INDEX = ROOT / "src/aq_next/static/index.html"
BUILD_SCRIPT = ROOT / "packaging/build_windows.ps1"
RELEASE_SOURCES = ROOT / "packaging/release-sources.json"
ICON = ROOT / "src/aq_next/static/brand/quantvista.ico"
ICON_SOURCE = ROOT / "packaging/brand/quantvista-source.png"
ICON_BUILDER = ROOT / "packaging/brand/build_icon.py"

EXPECTED_SIZES = {16, 24, 32, 48, 64, 128, 256}


def test_desktop_window_title_is_quantvista():
    source = DESKTOP.read_text(encoding="utf-8")
    assert 'WINDOW_TITLE = "QuantVista — 模拟交易"' in source
    # The window is created from the constant, so the rename reaches the GUI.
    # Both native launch paths now go through ``_create_host_window``, which
    # forwards ``title`` verbatim to ``host.create_window``; pinning the helper
    # call and the ``title=WINDOW_TITLE`` argument together proves the constant
    # still reaches the GUI even though no call site spells
    # ``host.create_window(WINDOW_TITLE, ...)`` any more.
    assert "host.create_window(title, url, **options)" in source
    assert source.count("title=WINDOW_TITLE") >= 2
    # The webview icon limitation is recorded where the window is created.
    assert "GTK/QT" in source


def test_index_page_brand_strings_are_quantvista():
    source = INDEX.read_text(encoding="utf-8")
    assert "<title>QuantVista · 首页</title>" in source
    assert "QUANTVISTA" in source
    assert "欢迎来到 QuantVista 模拟交易实验室" in source
    assert "AstraQuant" not in source and "ASTRAQUANT" not in source


def test_web_entrypoint_brand_strings_are_quantvista():
    source = WEB.read_text(encoding="utf-8")
    assert 'description="QuantVista local Paper terminal"' in source
    assert 'f"QuantVista UI: http://127.0.0.1:{server.server_port}/"' in source
    # The user-facing legacy name is gone; internal identifiers stay.
    assert "AstraQuant Next" not in source
    assert "AstraQuantNextService" in source


def test_release_sources_declare_the_icon_asset():
    manifest = json.loads(RELEASE_SOURCES.read_text(encoding="utf-8"))
    paths = manifest["paths"]
    assert "src/aq_next/static/brand/quantvista.ico" in paths
    # freeze_source.py requires the declared paths to stay sorted.
    assert paths == sorted(paths, key=lambda item: Path(item).as_posix())


def test_icon_exists_with_a_valid_icodir_header():
    data = ICON.read_bytes()
    assert data[:4] == b"\x00\x00\x01\x00"
    (entry_count,) = struct.unpack_from("<H", data, 4)
    assert entry_count == len(EXPECTED_SIZES)
    edges = set()
    offset = 6
    for _ in range(entry_count):
        width, height = data[offset], data[offset + 1]
        payload_size, payload_offset = struct.unpack_from("<II", data, offset + 8)
        edge = 256 if width == 0 else width
        edges.add(edge)
        assert edge == height or (edge == 256 and height == 0)
        payload = data[payload_offset:payload_offset + payload_size]
        is_png = payload[:8] == b"\x89PNG\r\n\x1a\n"
        is_bmp = len(payload) >= 40 and struct.unpack_from("<I", payload, 0)[0] == 40
        assert is_png or is_bmp, "entry payload is neither PNG nor BITMAPINFOHEADER"
        offset += 16
    assert edges == EXPECTED_SIZES


def test_icon_pipeline_inputs_are_in_place():
    assert ICON_SOURCE.is_file(), "brand source PNG must be copied into packaging/brand"
    builder = ICON_BUILDER.read_text(encoding="utf-8")
    assert "static/brand/quantvista.ico" in builder, "builder output must target the declared asset"
    assert "ICO_HEADER" in builder, "builder must pin the ICONDIR magic"
    script = BUILD_SCRIPT.read_text(encoding="utf-8")
    assert "--name QuantVista-Simulation-x64" in script
    assert r"'aq_next\static\brand\quantvista.ico'" in script
    assert "--icon" in script and "@aqIconArgs" in script
    # windowed executable: the GUI build must stay console-less
    assert "--noconsole" in script
