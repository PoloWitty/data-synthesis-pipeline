"""Module entrypoint for `python3 -m typedgraph2env.compiler`."""

from .cli import main

if __name__ == "__main__":
    raise SystemExit(main())
