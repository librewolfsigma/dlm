#!/usr/bin/env python3
"""Generates the Seaway icon set (rebrand + packaging tool).

1. Toolbar / tray SVGs (currentColor geometric glyphs) for the Qt UI, plus the
   four fixed-color icons (seaway app mark, batch, scheduler, media).
2. Raster outputs from the authoritative `seaway.svg` design:
   - `apps/ui-qt/resources/seaway.ico`  (embedded into dlm-ui-qt.exe via seaway.rc)
   - `packaging/icons/seaway.ico` + PNGs + `seaway.icns` (installers/bundles)

Existing files are kept unless `--force` is passed, so a normal run is
idempotent and never clobbers hand-tuned icons.

Usage:
    python3 scripts/generate_icons.py            # create missing icons only
    python3 scripts/generate_icons.py --force    # regenerate every icon
"""

import argparse
import io
import pathlib
import struct

import cairosvg
from PIL import Image

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT = ROOT / "apps" / "ui-qt" / "resources" / "icons"
PACK_ICONS = ROOT / "packaging" / "icons"
RES = ROOT / "apps" / "ui-qt" / "resources"

SIZES = [256, 128, 64, 48, 32, 16]

SVG_TPL = (
    '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" '
    'stroke="currentColor" stroke-width="{w}" stroke-linecap="round" stroke-linejoin="round">\n'
    "{body}\n</svg>\n"
)

# Minimal geometric glyph bodies (24x24 grid, stroke-based).
ICONS: dict[str, str] = {
    "add": (2.2, '<path d="M12 4v16M4 12h16"/>'),
    "delete": (2.2, '<path d="M4 7h16M9 7V4h6v3M6 7l1 13h10l1-13M10 11v6M14 11v6"/>'),
    "delete_done": (
        2.2,
        '<path d="M4 7h16M9 7V4h6v3M6 7l1 13h10l1-13M10 10.5l1.8 1.8L15.5 9"/>',
    ),
    "resume": (2.2, '<path d="M5 4l9 8-9 8z"/><path d="M16 4v16"/>'),
    "stop": (2.2, '<rect x="6" y="6" width="12" height="12" rx="1"/>'),
    "stop_all": (
        2.2,
        '<rect x="4" y="4" width="10" height="10" rx="1"/>'
        '<rect x="10" y="10" width="10" height="10" rx="1"/>',
    ),
    "options": (
        2.0,
        '<circle cx="12" cy="12" r="3.2"/>'
        '<path d="M12 2.8v3M12 18.2v3M2.8 12h3M18.2 12h3M5.5 5.5l2.1 2.1M16.4 16.4l2.1 2.1'
        'M18.5 5.5l-2.1 2.1M7.6 16.4l-2.1 2.1"/>',
    ),
    "queue_start": (2.2, '<path d="M5 4l9 8-9 8z"/><path d="M17 4v16"/>'),
    "queue_stop": (2.2, '<rect x="5" y="5" width="6" height="6" rx="1"/><rect x="13" y="13" width="6" height="6" rx="1"/>'),
}

# Fixed-color icons authored as raw SVG documents (design spec 2026-12-25).
RAW_ICONS: dict[str, str] = {
    # App mark: bold maritime teal tile, horizon wave with sea-foam crest,
    # high-contrast downward arrow with a gap above the crest (crisp at 16px).
    "seaway": (
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64">'
        '<defs><clipPath id="tile"><rect x="4" y="4" width="56" height="56" rx="12" ry="12"/></clipPath></defs>'
        '<rect x="4" y="4" width="56" height="56" rx="12" ry="12" fill="#0F4C5C" stroke="#082D38" stroke-width="2"/>'
        '<g clip-path="url(#tile)">'
        '<path d="M4 46 C13 40 22 40 32 45 C42 50 51 50 60 44 L60 60 L4 60 Z" fill="#1D7A8A"/>'
        '<path d="M4 46 C13 40 22 40 32 45 C42 50 51 50 60 44" fill="none" stroke="#9CE0E8" stroke-width="3" stroke-linecap="round"/>'
        '</g>'
        '<path d="M27 12 H37 V27 H46 L32 41 L18 27 H27 Z" fill="#FFFFFF"/>'
        "</svg>\n"
    ),
    "batch": (
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="#1E62B0" stroke-width="2" stroke-linecap="square">'
        '<path d="M4 7l8-4 8 4-8 4-8-4z"/>'
        '<path d="M4 12l8 4 8-4"/>'
        '<path d="M4 17l8 4 8-4"/>'
        "</svg>\n"
    ),
    "scheduler": (
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="#B8860B" stroke-width="2" stroke-linecap="square">'
        '<circle cx="12" cy="12" r="9"/>'
        '<path d="M12 7v5l3.5 2"/>'
        "</svg>\n"
    ),
    "media": (
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="#1D7A8A" stroke-width="2" stroke-linecap="square">'
        '<rect x="3" y="5" width="18" height="14"/>'
        '<path d="M10 9l5 3-5 3V9z" fill="#E6F4F6"/>'
        "</svg>\n"
    ),
}


def render_svg(svg: str, size: int) -> Image.Image:
    png = cairosvg.svg2png(bytestring=svg.encode("utf-8"), output_width=size, output_height=size)
    return Image.open(io.BytesIO(png)).convert("RGBA")


def write_ico(frames: list[Image.Image], path: pathlib.Path) -> None:
    frames[0].save(
        path,
        format="ICO",
        sizes=[(f.size[0], f.size[1]) for f in frames],
        append_images=frames[1:],
    )


def write_icns(frames: list[Image.Image], path: pathlib.Path) -> None:
    """Minimal valid ICNS: modern entries carry PNG payloads."""
    # ic07=128, ic08=256, ic09=512, ic10=1024(1024 skipped: not needed here)
    by_size = {f.size[0]: f for f in frames}
    png_512 = None
    entries = []
    for code, size in ((b"ic07", 128), (b"ic08", 256)):
        img = by_size[size]
        buf = io.BytesIO()
        img.save(buf, format="PNG")
        entries.append((code, buf.getvalue()))
    # 512 entry rendered straight from the SVG for extra sharpness.
    big = render_svg(RAW_ICONS["seaway"], 512)
    buf = io.BytesIO()
    big.save(buf, format="PNG")
    entries.append((b"ic09", buf.getvalue()))
    del png_512

    payload = b"".join(code + struct.pack(">I", 8 + len(data)) + data for code, data in entries)
    path.write_bytes(b"icns" + struct.pack(">I", 8 + len(payload)) + payload)


def rasterize_app_icon(force: bool) -> None:
    """seaway.svg -> apps/ui-qt/resources/seaway.ico + packaging icon set."""
    svg = RAW_ICONS["seaway"]
    res_ico = RES / "seaway.ico"
    if not res_ico.is_file() or force:
        frames = [render_svg(svg, s) for s in SIZES]
        write_ico(frames, res_ico)
        print(f"wrote {res_ico.relative_to(ROOT)}")

    if not PACK_ICONS.is_dir() or force or not (PACK_ICONS / "seaway.ico").is_file():
        PACK_ICONS.mkdir(parents=True, exist_ok=True)
        frames = [render_svg(svg, s) for s in SIZES]
        write_ico(frames, PACK_ICONS / "seaway.ico")
        for size, frame in zip(SIZES, frames):
            frame.save(PACK_ICONS / f"seaway-{size}.png")
        write_icns(frames, PACK_ICONS / "seaway.icns")
        print(f"wrote {PACK_ICONS.relative_to(ROOT)}/seaway.ico + PNGs + seaway.icns")


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate Seaway toolbar SVG icons and raster app icons")
    parser.add_argument("--force", action="store_true", help="overwrite existing icons")
    args = parser.parse_args()

    OUT.mkdir(parents=True, exist_ok=True)
    written, kept = 0, 0
    for name, (width, body) in sorted(ICONS.items()):
        path = OUT / f"{name}.svg"
        if path.is_file() and not args.force:
            kept += 1
            continue
        path.write_text(SVG_TPL.format(w=width, body=body), encoding="utf-8")
        written += 1
        print(f"wrote apps/ui-qt/resources/icons/{name}.svg")
    for name, svg in sorted(RAW_ICONS.items()):
        path = OUT / f"{name}.svg"
        if path.is_file() and not args.force:
            kept += 1
            continue
        path.write_text(svg, encoding="utf-8")
        written += 1
        print(f"wrote apps/ui-qt/resources/icons/{name}.svg")
    print(f"svgs: {written} written, {kept} kept ({len(ICONS) + len(RAW_ICONS)} total)")

    rasterize_app_icon(args.force)


if __name__ == "__main__":
    main()
