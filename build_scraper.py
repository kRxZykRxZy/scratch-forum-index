"""Build single-file Windows/Linux binary: dist/scratch-forum-scraper(.exe)"""
import subprocess, sys
cmd = [sys.executable, "-m", "PyInstaller", "--onefile", "--clean",
       "--name", "scratch-forum-scraper", "scraper_ui.py"]
print(" ".join(cmd)); raise SystemExit(subprocess.call(cmd))
