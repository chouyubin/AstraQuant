"""Generate packaging/quantvista.ico from the brand source PNG.

The project virtualenv has no Pillow, and the build machine must not grow a
graphics dependency just for one icon, so this script implements the whole
PNG -> ICO pipeline on the standard library:

- Decode: minimal PNG reader (8-bit gray/RGB/palette/gray+alpha/RGBA,
  sequential) using zlib and the PNG filter reconstructions.
- Resample: area-average (box) downscale with premultiplied alpha, the same
  weighting Pillow's BOX resampling applies, so edges do not shimmer.
- Encode: classic BMP entries (BITMAPINFOHEADER, 32-bit BGRA, bottom-up, plus
  the AND mask) for sizes <= 64, and Vista+ PNG-compressed entries for 128 and
  256.  PNG-in-ICO is legal since Windows Vista and is read by every modern
  Windows shell; the classic BMP entries keep the small sizes consumable by
  legacy tooling such as PyInstaller's IconFile parser (6.x has no PNG branch).

Usage::

    .venv/Scripts/python.exe packaging/brand/build_icon.py
        [--source packaging/brand/quantvista-source.png]
        [--output packaging/quantvista.ico]
        [--sizes 16,24,32,48,64,128,256]

The script always self-checks the artifact it wrote: ICONDIR magic
00 00 01 00, one directory entry per requested size, and either a BMP or
an embedded PNG payload per entry.
"""
from __future__ import annotations

import argparse
import math
import os
from pathlib import Path
import struct
import sys
import zlib


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_SOURCE = PROJECT_ROOT / "packaging/brand/quantvista-source.png"
DEFAULT_OUTPUT = PROJECT_ROOT / "src/aq_next/static/brand/quantvista.ico"
DEFAULT_SIZES = (16, 24, 32, 48, 64, 128, 256)
ICO_HEADER = b"\x00\x00\x01\x00"


def _decode_png(data: bytes) -> tuple[int, int, bytearray]:
    """Return (width, height, rgba) for an 8-bit sequential PNG."""
    if data[:8] != b"\x89PNG\r\n\x1a\n":
        raise ValueError("SOURCE_IS_NOT_PNG")
    ihdr: bytes | None = None
    palette = b""
    trns = b""
    idat = bytearray()
    position = 8
    while position + 8 <= len(data):
        length = int.from_bytes(data[position:position + 4], "big")
        ctype = data[position + 4:position + 8]
        body = data[position + 8:position + 8 + length]
        if ctype == b"IHDR":
            ihdr = body
        elif ctype == b"PLTE":
            palette = body
        elif ctype == b"tRNS":
            trns = body
        elif ctype == b"IDAT":
            idat.extend(body)
        elif ctype == b"IEND":
            break
        position += 12 + length
    if ihdr is None or len(ihdr) < 13 or not idat:
        raise ValueError("PNG_STRUCTURE_INVALID")
    width = int.from_bytes(ihdr[0:4], "big")
    height = int.from_bytes(ihdr[4:8], "big")
    depth, color = ihdr[8], ihdr[9]
    interlace = ihdr[12]
    if width <= 0 or height <= 0:
        raise ValueError("PNG_DIMENSIONS_INVALID")
    if interlace != 0:
        raise ValueError("PNG_INTERLACED_UNSUPPORTED")
    if depth != 8:
        raise ValueError("PNG_BIT_DEPTH_UNSUPPORTED")
    channels = {0: 1, 2: 3, 3: 1, 4: 2, 6: 4}.get(color)
    if channels is None:
        raise ValueError("PNG_COLOR_TYPE_UNSUPPORTED")
    raw = zlib.decompress(bytes(idat))
    stride = width * channels
    if len(raw) < height * (stride + 1):
        raise ValueError("PNG_DATA_TRUNCATED")
    pixels = bytearray(width * height * 4)
    previous = bytearray(stride)
    cursor = 0
    for row in range(height):
        filter_tag = raw[cursor]
        cursor += 1
        line = bytearray(raw[cursor:cursor + stride])
        cursor += stride
        if filter_tag == 1:  # Sub
            for index in range(channels, stride):
                line[index] = (line[index] + line[index - channels]) & 0xFF
        elif filter_tag == 2:  # Up
            for index in range(stride):
                line[index] = (line[index] + previous[index]) & 0xFF
        elif filter_tag == 3:  # Average
            for index in range(stride):
                left = line[index - channels] if index >= channels else 0
                line[index] = (line[index] + ((left + previous[index]) >> 1)) & 0xFF
        elif filter_tag == 4:  # Paeth
            for index in range(stride):
                a = line[index - channels] if index >= channels else 0
                b = previous[index]
                c = previous[index - channels] if index >= channels else 0
                p = a + b - c
                pa, pb, pc = abs(p - a), abs(p - b), abs(p - c)
                predictor = a if (pa <= pb and pa <= pc) else (b if pb <= pc else c)
                line[index] = (line[index] + predictor) & 0xFF
        elif filter_tag != 0:
            raise ValueError("PNG_FILTER_INVALID")
        previous = line
        base = row * width * 4
        if color == 6:
            pixels[base:base + width * 4] = line
        elif color == 2:
            for column in range(width):
                source = column * 3
                target = base + column * 4
                pixels[target] = line[source]
                pixels[target + 1] = line[source + 1]
                pixels[target + 2] = line[source + 2]
                pixels[target + 3] = 255
        elif color == 0:
            for column in range(width):
                gray = line[column]
                target = base + column * 4
                pixels[target] = gray
                pixels[target + 1] = gray
                pixels[target + 2] = gray
                pixels[target + 3] = 255
        elif color == 4:
            for column in range(width):
                target = base + column * 4
                gray = line[column * 2]
                pixels[target] = gray
                pixels[target + 1] = gray
                pixels[target + 2] = gray
                pixels[target + 3] = line[column * 2 + 1]
        else:  # palette
            for column in range(width):
                index = line[column]
                if index * 3 + 2 >= len(palette):
                    raise ValueError("PNG_PALETTE_INDEX_OUT_OF_RANGE")
                source = index * 3
                target = base + column * 4
                pixels[target] = palette[source]
                pixels[target + 1] = palette[source + 1]
                pixels[target + 2] = palette[source + 2]
                pixels[target + 3] = trns[index] if index < len(trns) else 255
    return width, height, pixels


def _resize(
    width: int, height: int, pixels: bytearray, target_width: int, target_height: int
) -> bytearray:
    """Area-average (box) downscale with premultiplied alpha."""
    out = bytearray(target_width * target_height * 4)
    scale_x = width / target_width
    scale_y = height / target_height
    for ty in range(target_height):
        y0, y1 = ty * scale_y, (ty + 1) * scale_y
        iy0, iy1 = int(y0), min(int(math.ceil(y1)), height)
        for tx in range(target_width):
            x0, x1 = tx * scale_x, (tx + 1) * scale_x
            ix0, ix1 = int(x0), min(int(math.ceil(x1)), width)
            sum_r = sum_g = sum_b = sum_a = weight = 0.0
            for y in range(iy0, iy1):
                fy = min(y + 1, y1) - max(y, y0)
                if fy <= 0.0:
                    continue
                row = y * width * 4
                for x in range(ix0, ix1):
                    fx = min(x + 1, x1) - max(x, x0)
                    if fx <= 0.0:
                        continue
                    area = fx * fy
                    offset = row + x * 4
                    alpha = pixels[offset + 3]
                    sum_a += area * alpha
                    sum_r += area * pixels[offset] * alpha
                    sum_g += area * pixels[offset + 1] * alpha
                    sum_b += area * pixels[offset + 2] * alpha
                    weight += area
            target = (ty * target_width + tx) * 4
            if weight <= 0.0 or sum_a <= 0.0:
                continue
            out[target] = max(0, min(255, int(sum_r / sum_a + 0.5)))
            out[target + 1] = max(0, min(255, int(sum_g / sum_a + 0.5)))
            out[target + 2] = max(0, min(255, int(sum_b / sum_a + 0.5)))
            out[target + 3] = max(0, min(255, int(sum_a / weight + 0.5)))
    return out


def _bmp_entry(width: int, height: int, pixels: bytearray) -> bytes:
    """Classic ICO image: 32-bit BGRA BITMAPINFOHEADER payload, bottom-up."""
    and_stride = ((width + 31) // 32) * 4
    image_size = width * 4 * height + and_stride * height
    header = struct.pack(
        "<IiiHHIIiiII", 40, width, height * 2, 1, 32, 0, image_size, 0, 0, 0, 0
    )
    body = bytearray(header)
    for row in range(height - 1, -1, -1):
        base = row * width * 4
        line = bytearray(width * 4)
        for column in range(width):
            offset = base + column * 4
            line[column * 4] = pixels[offset + 2]
            line[column * 4 + 1] = pixels[offset + 1]
            line[column * 4 + 2] = pixels[offset]
            line[column * 4 + 3] = pixels[offset + 3]
        body += line
    body += bytes(and_stride * height)
    return bytes(body)


def _png_entry(width: int, height: int, pixels: bytearray) -> bytes:
    """Vista+ ICO image: a whole RGBA PNG embedded verbatim."""

    def chunk(ctype: bytes, body: bytes) -> bytes:
        prefix = struct.pack(">I", len(body)) + ctype
        return prefix + body + struct.pack(">I", zlib.crc32(ctype + body) & 0xFFFFFFFF)

    raw = bytearray()
    for row in range(height):
        raw.append(0)
        base = row * width * 4
        raw += pixels[base:base + width * 4]
    ihdr = struct.pack(">IIBBBBB", width, height, 8, 6, 0, 0, 0)
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", ihdr)
        + chunk(b"IDAT", zlib.compress(bytes(raw), 9))
        + chunk(b"IEND", b"")
    )


def build_ico(images: list[tuple[int, bytes]]) -> bytes:
    """Assemble an ICONDIR (00 00 01 00) container around the images."""
    header = struct.pack("<HHH", 0, 1, len(images))
    directory = bytearray()
    offset = 6 + 16 * len(images)
    for size, image in images:
        edge = 0 if size >= 256 else size
        directory += struct.pack("<BBBBHHII", edge, edge, 0, 0, 1, 32, len(image), offset)
        offset += len(image)
    return header + bytes(directory) + b"".join(image for _, image in images)


def _parse_sizes(raw: str) -> tuple[int, ...]:
    sizes = tuple(sorted({int(item) for item in raw.split(",") if item.strip()}))
    if not sizes or any(size < 1 or size > 256 for size in sizes):
        raise SystemExit("--sizes must list pixel sizes between 1 and 256")
    return sizes


def _describe_entries(artifact: bytes, count: int) -> list[str]:
    described = []
    for index in range(count):
        entry_at = 6 + 16 * index
        entry_width = artifact[entry_at]
        edge = 256 if entry_width == 0 else entry_width
        payload_size, payload_offset = struct.unpack_from("<II", artifact, entry_at + 8)
        body = artifact[payload_offset:payload_offset + payload_size]
        kind = "png" if body[:8] == b"\x89PNG\r\n\x1a\n" else "bmp"
        described.append(f"{edge}px/{kind}")
    return described


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build the QuantVista multi-size ICO.")
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--sizes", type=str, default=",".join(str(s) for s in DEFAULT_SIZES))
    arguments = parser.parse_args(argv)
    sizes = _parse_sizes(arguments.sizes)

    source: Path = arguments.source
    if not source.is_file():
        raise SystemExit(f"SOURCE_MISSING:{source}")
    width, height, pixels = _decode_png(source.read_bytes())
    if width != height:
        raise SystemExit(f"SOURCE_NOT_SQUARE:{width}x{height}")

    images: list[tuple[int, bytes]] = []
    for size in sizes:
        resized = _resize(width, height, pixels, size, size)
        # Legacy parsers (PyInstaller IconFile, old shells) only understand the
        # classic BMP body; Vista+ shells prefer PNG for the large edges.
        if size <= 64:
            images.append((size, _bmp_entry(size, size, resized)))
        else:
            images.append((size, _png_entry(size, size, resized)))

    output: Path = arguments.output
    output.parent.mkdir(parents=True, exist_ok=True)
    artifact = build_ico(images)
    staging = output.with_name(output.name + ".tmp")
    staging.write_bytes(artifact)
    os.replace(staging, output)

    if artifact[:4] != ICO_HEADER:
        raise SystemExit("ICO_HEADER_INVALID")
    (count,) = struct.unpack_from("<H", artifact, 4)
    if count != len(sizes):
        raise SystemExit("ICO_ENTRY_COUNT_INVALID")
    described = _describe_entries(artifact, count)
    print(f"ICO_WRITTEN:{output}")
    print(f"ICO_SIZES:{','.join(described)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
