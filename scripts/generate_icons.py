#!/usr/bin/env python3
"""Generates the Qt UI SVG icon set (Phase 6 packaging tool).

Writes simple, theme-neutral (currentColor) geometric icons for the toolbar /
tray into `apps/ui-qt/resources/icons/`. Existing files are kept unless
`--force` is passed, so a normal run is idempotent and never clobbers
hand-tuned icons.

Usage:
    python3 scripts/generate_icons.py            # create missing icons only
    python3 scripts/generate_icons.py --force    # regenerate every icon
"""

import argparse
import pathlib

OUT = pathlib.Path(__file__).resolve().parent.parent / "apps" / "ui-qt" / "resources" / "icons"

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
        '<path d="M4 7h16M9 7V4h6v3M6 7l1 13h6"/><path d="M14 15l3 3 5-6"/>',
    ),
    "resume": (2.2, '<path d="M7 4l13 8-13 8z"/>'),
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
    "app": (
        2.0,
        '<path d="M12 3l8 4.5v9L12 21l-8-4.5v-9z"/><path d="M8 10v6M12 8v8M16 12v2"/>',
    ),
}


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate DLM toolbar SVG icons")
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
        print(f"wrote {path.relative_to(OUT.parent.parent.parent)}")
    print(f"done: {written} written, {kept} kept ({len(ICONS)} total)")


if __name__ == "__main__":
    main()
