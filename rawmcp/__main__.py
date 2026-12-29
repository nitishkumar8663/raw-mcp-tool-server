"""Entry point: ``python -m rawmcp [--stub-only]``."""

from .server import main

if __name__ == "__main__":
    raise SystemExit(main())
