"""Module entrypoint enabling `python -m packages.workflows.workers`."""

from packages.workflows.workers.runner import main

if __name__ == "__main__":
    raise SystemExit(main())
