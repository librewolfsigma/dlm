#!/usr/bin/env python3
"""Generates multi-size PNG/ICO/ICNS icons from apps/ui-qt/resources/icons/app.svg."""
import pathlib
import shutil
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
SVG = ROOT / "apps/ui-qt/resources/icons/app.svg"
OUT = ROOT / "packaging/icons"
SIZES = [16, 32, 48, 64, 128, 256, 512]


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    magick = shutil.which("magick")
    rsvg = shutil.which("rsvg-convert")

    if magick:
        for sz in SIZES:
            dst = OUT / f"dlm-{sz}.png"
            subprocess.check_call([magick, "-background", "none", str(SVG), "-resize", f"{sz}x{sz}", str(dst)])
        ico_src = [str(OUT / f"dlm-{s}.png") for s in (16, 32, 48, 256)]
        subprocess.check_call([magick, *ico_src, str(OUT / "dlm.ico")])
        print(f"Generated PNGs + {OUT / 'dlm.ico'}")
    elif rsvg:
        for sz in SIZES:
            dst = OUT / f"dlm-{sz}.png"
            subprocess.check_call([rsvg, "-w", str(sz), "-h", str(sz), str(SVG), "-o", str(dst)])
        print(f"Generated PNGs in {OUT} (install ImageMagick to emit dlm.ico)")
    else:
        print("Install ImageMagick (`magick`) or librsvg (`rsvg-convert`).", file=sys.stderr)
        sys.exit(1)

    iconutil = shutil.which("iconutil")
    if iconutil:
        iconset = OUT / "dlm.iconset"
        iconset.mkdir(exist_ok=True)
        try:
            pairs = [
                (16, "16x16"), (32, "16x16@2x"), (32, "32x32"), (64, "32x32@2x"),
                (128, "128x128"), (256, "128x128@2x"), (256, "256x256"),
                (512, "256x256@2x"), (512, "512x512"),
            ]
            for sz, label in pairs:
                shutil.copyfile(OUT / f"dlm-{sz}.png", iconset / f"icon_{label}.png")
            subprocess.check_call([iconutil, "-c", "icns", str(iconset), "-o", str(OUT / "dlm.icns")])
            print(f"Generated {OUT / 'dlm.icns'}")
        finally:
            shutil.rmtree(iconset, ignore_errors=True)


if __name__ == "__main__":
    main()
