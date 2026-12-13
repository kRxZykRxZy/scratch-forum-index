"""Build the optional C++ hot-components shared library.

Usage: python3 cpp/build.py [--quiet]

Finds a C++17 compiler (CXX env, then g++/clang++/c++/cl) and builds
cpp/forum_hot.{so,dll,dylib} next to this script. No third-party
dependencies. Exit code is non-zero when no compiler is available or
the build fails; callers (Render build command) treat that as
non-fatal because the Python implementations remain as fallback.
"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SOURCE = os.path.join(HERE, "forum_hot.cpp")


def output_path() -> str:
    if sys.platform.startswith("win"):
        name = "forum_hot.dll"
    elif sys.platform == "darwin":
        name = "forum_hot.dylib"
    else:
        name = "forum_hot.so"
    return os.path.join(HERE, name)


def find_compiler() -> str | None:
    for candidate in (os.environ.get("CXX", ""), "g++", "clang++",
                      "c++", "cl"):
        if candidate and shutil.which(candidate):
            return candidate
    return None


def build(quiet: bool = False) -> str | None:
    compiler = find_compiler()
    if compiler is None:
        if not quiet:
            print("cpp/build.py: no C++ compiler found "
                  "(g++/clang++/cl); Python fallback will be used",
                  file=sys.stderr)
        return None
    out = output_path()
    base = os.path.basename(compiler).lower()
    if base.startswith("cl"):
        cmd = [compiler, "/nologo", "/O2", "/std:c++17", "/EHsc",
               "/LD", SOURCE, f"/Fe:{out}"]
    else:
        cmd = [compiler, "-O3", "-std=c++17", "-shared", "-fPIC",
               "-Wall", "-Wextra", "-o", out, SOURCE]
        if sys.platform == "darwin":
            cmd[3:3] = ["-undefined", "dynamic_lookup"]
    if not quiet:
        print("cpp/build.py:", " ".join(cmd))
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0 or not os.path.isfile(out):
        if not quiet:
            print(result.stdout, file=sys.stderr)
            print(result.stderr, file=sys.stderr)
            print("cpp/build.py: build failed; Python fallback "
                  "will be used", file=sys.stderr)
        return None
    if not quiet:
        print(f"cpp/build.py: built {out} "
              f"({os.path.getsize(out)} bytes)")
    return out


if __name__ == "__main__":
    sys.exit(0 if build("--quiet" in sys.argv) else 1)
