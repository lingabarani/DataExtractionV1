"""Temporal worker construction, multi-worker runner, and CLI entrypoint."""

from __future__ import annotations

import argparse
import asyncio
import signal
from collections.abc import AsyncIterator, Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack, asynccontextmanager
from typing import Any

from temporalio.client import Client
from temporalio.worker import Worker

from packages.core.config import PlatformSettings, get_settings
from packages.core.logging import configure_logging, get_logger
from packages.integrations.temporal import connect_temporal_client
from packages.workflows.workers.registry import WorkerSpec, resolve_worker_roles

_logger = get_logger("packages.workflows.workers")


def build_worker(
    client: Client,
    spec: WorkerSpec,
    *,
    activity_executor: ThreadPoolExecutor | None = None,
    max_concurrent_activities: int = 20,
    debug_mode: bool = False,
    activities_override: Sequence[Callable[..., Any]] | None = None,
) -> Worker:
    """Instantiate a Temporal Worker for a specific WorkerSpec."""
    acts = list(activities_override) if activities_override is not None else list(spec.activities)
    return Worker(
        client,
        task_queue=spec.task_queue,
        workflows=list(spec.workflows),
        activities=acts,
        activity_executor=activity_executor,
        max_concurrent_activities=max_concurrent_activities,
        debug_mode=debug_mode,
    )


def build_workers_for_roles(
    client: Client,
    roles: Sequence[str] | None = None,
    *,
    task_queue_prefix: str | None = None,
    settings: PlatformSettings | None = None,
    debug_mode: bool = False,
) -> list[Worker]:
    """Build Workers for one or more worker roles ('master', 'stage_1'..'stage_7', or 'all')."""
    cfg = settings or get_settings()
    prefix = task_queue_prefix or cfg.temporal_task_queue_prefix
    specs = resolve_worker_roles(list(roles) if roles is not None else None, task_queue_prefix=prefix)
    return [build_worker(client, spec, debug_mode=debug_mode) for spec in specs]


@asynccontextmanager
async def run_workers_in_background(workers: Sequence[Worker]) -> AsyncIterator[None]:
    """Run one or more Temporal Workers concurrently and cleanly shut them down on exit."""
    async with AsyncExitStack() as stack:
        for worker in workers:
            _logger.info(
                "Starting Temporal worker",
                extra={"metadata": {"task_queue": worker.task_queue}},
            )
            await stack.enter_async_context(worker)
        yield
        _logger.info(
            "Stopping Temporal workers cleanly",
            extra={"metadata": {"count": len(workers)}},
        )


async def run_workers_until_stopped(
    roles: Sequence[str] | None = None,
    *,
    settings: PlatformSettings | None = None,
) -> None:
    """Connect to Temporal, launch configured workers, and wait for termination signal."""
    cfg = settings or get_settings()
    configure_logging(
        level=cfg.log_level,
        log_format=cfg.log_format,
        service_name=f"{cfg.otel_service_name}-worker",
    )
    client = await connect_temporal_client(cfg)
    workers = build_workers_for_roles(client, roles=roles, settings=cfg)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                loop.add_signal_handler(sig, stop_event.set)
            except NotImplementedError:
                # Windows ProactorEventLoop falls back cleanly to KeyboardInterrupt
                pass

    async with run_workers_in_background(workers):
        _logger.info(
            "Temporal workers running and polling",
            extra={
                "metadata": {
                    "namespace": cfg.temporal_namespace,
                    "queues": [w.task_queue for w in workers],
                }
            },
        )
        await stop_event.wait()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run DataExtraction B2B Temporal workers")
    parser.add_argument(
        "--role",
        dest="roles",
        action="append",
        help="Worker role to run (all, master, stage_1..stage_7). Defaults to 'all'.",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)
    try:
        asyncio.run(run_workers_until_stopped(roles=args.roles or ["all"]))
    except KeyboardInterrupt:
        _logger.info("Temporal worker interrupted by user; shutdown complete")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
