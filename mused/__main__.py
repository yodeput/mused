"""Module entrypoint for `python -m mused`."""

from __future__ import annotations

from mused.cli.main import main

if __name__ == "__main__":
    raise SystemExit(main())
