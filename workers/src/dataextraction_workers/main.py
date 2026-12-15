"""CLI entrypoint for validating the common target worker runtime."""

from __future__ import annotations

import argparse
from pathlib import Path

from .bootstrap import WorkerBootstrap


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Validate DataExtraction worker configuration")
    parser.add_argument("--configuration-dir", type=Path, required=True)
    parser.add_argument("--pool-config", type=Path, required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    bootstrap = WorkerBootstrap.load(args.configuration_dir, args.pool_config)
    snapshot = bootstrap.validate_configuration()
    print(
        f"configuration_validated=true configured_pools={snapshot.configured_pools} "
        f"registered_pools={snapshot.registered_pools} worker_ready={str(snapshot.ready).lower()}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
