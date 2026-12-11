#!/usr/bin/env python3
"""Convenience launcher: ``python sigcom_cli.py serve`` is the same as ``python -m sigcom serve``."""
import sys

from sigcom.cli import main

if __name__ == "__main__":
    sys.exit(main())
