#!/usr/bin/env python3
"""Build single-file local scraper binary (PyInstaller).

Embeds .env values as defaults inside the binary (no external
files needed at runtime; real env vars still override).
Generated forum_index/_embedded_env.py is deleted after build
and gitignored -- secrets only live in .env / the binary.

  Windows:  py -m pip install pyinstaller && py build_scraper.py
            -> dist\\scratch-forum-scraper.exe
  Linux:    python3 -m pip install pyinstaller && python3 build_scraper.py
            -> dist/scratch-forum-scraper
Run:  scratch-forum-scraper            (lifecycle, 100% CPU)
      scratch-forum-scraper backfill   / latest / stats
"""
from __future__ import annotations
import os, pathlib, subprocess, sys
ROOT = pathlib.Path(__file__).resolve().parent

def main() -> int:
    env = {}
    env_file = ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, _, v = line.partition("=")
                env[k.strip()] = v.strip().strip('"').strip("'")
    # Local scraper overrides baked site-only switches.
    env.update({"SITE_ONLY": "0", "SCRAPE_MODE": "lifecycle",
                "SCRAPE_LIFECYCLE": "1", "SCRAPE_ON_START": "1",
                "SCRAPE_CPU_FRACTION": "1.0",
                "SCRAPE_CPU_FRACTION_AFTER_BACKFILL": "1.0"})
    gen = ROOT / "forum_index" / "_embedded_env.py"
    gen.write_text("EMBEDDED_ENV = " + repr(env) + "\n")
    try:
        # Optional C++ hot lib if built for this platform.
        add = []
        for name in ("forum_hot.so", "forum_hot.dll", "forum_hot.dylib"):
            lib = ROOT / "cpp" / name
            if lib.exists():
                add = ["--add-data", f"{lib}{os.pathsep}cpp"]
                break
        cmd = [sys.executable, "-m", "PyInstaller", "--onefile",
               "--name", "scratch-forum-scraper",
               "--hidden-import", "forum_index._embedded_env",
               *add, str(ROOT / "scraper.py")]
        print("+", " ".join(cmd))
        return subprocess.call(cmd, cwd=ROOT)
    finally:
        gen.unlink(missing_ok=True)

if __name__ == "__main__":
    raise SystemExit(main())
