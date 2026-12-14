#!/usr/bin/env python3
"""Startup launcher only: exec the C++ indexer binary. All logic is C++."""
import os
import sys

binary = os.environ.get("INDEXER_BIN", "/app/indexer")
if not os.path.exists(binary):
    binary = os.path.join(os.path.dirname(os.path.abspath(__file__)), "indexer")
os.execv(binary, [binary, *sys.argv[1:]])
