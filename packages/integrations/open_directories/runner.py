"""Bounded, authenticated-environment registry subprocess execution.

This module has no Temporal dependency. The caller supplies configuration, a
heartbeat callback and cancellation event. Raw child output is never exposed
in activity results or logs.
"""
from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import threading
import time
from typing import Any, Callable, Mapping, TypedDict

from packages.core.exceptions import ConfigurationError, DataExtractionError
from packages.core.logging import get_structured_logger
from packages.database.repositories.pipeline_runs import validate_run_id
from .registry import SCRIPTS

ACTIVITY_RESULT_PREFIX = "ACTIVITY_RESULT_JSON:"
SCRAPERS_DIR = Path(__file__).resolve().parents[2] / "scrapers" / "federal"
logger = get_structured_logger("dataextraction.integrations.open_directories.runner")


class RegistryExecutionError(DataExtractionError):
    code = "REGISTRY_EXECUTION_ERROR"
    retryable = True
    public_message = "The registry scraper did not complete successfully."


class RegistryResultError(DataExtractionError):
    code = "REGISTRY_RESULT_INVALID"
    public_message = "The registry scraper did not return a valid completion receipt."


class RegistryResult(TypedDict):
    status: str
    source: str
    exit_code: int
    inserted_count: int
    error_count: int
    skipped_count: int
    reason: str | None
    stdout_tail: str
    script: str


@dataclass(frozen=True)
class RegistryProcessConfig:
    timeout_seconds: int
    heartbeat_seconds: float
    log_chunks: int

    def __post_init__(self) -> None:
        if (
            self.timeout_seconds <= 0
            or not math.isfinite(self.heartbeat_seconds)
            or self.heartbeat_seconds <= 0
            or not 1 <= self.log_chunks <= 1024
        ):
            raise ConfigurationError("Invalid registry subprocess timing or log bounds")

    @classmethod
    def from_mapping(cls, cfg: Mapping[str, Any]) -> RegistryProcessConfig:
        try:
            return cls(int(cfg["scraper_timeout_seconds"]),
                       float(cfg["heartbeat_interval_seconds"]),
                       int(cfg["subprocess_log_chunks"]))
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            raise ConfigurationError("Invalid registry subprocess configuration") from exc


def parse_scraper_output(script_name: str, stdout_text: str) -> dict[str, Any]:
    """Parse the final structured receipt; legacy count parsing is diagnostic only."""
    for line in reversed(stdout_text.splitlines()):
        stripped = line.strip()
        if stripped.startswith(ACTIVITY_RESULT_PREFIX):
            try:
                payload = json.loads(stripped[len(ACTIVITY_RESULT_PREFIX):].strip())
            except (ValueError, TypeError):
                logger.bind(source_id=script_name).warning("Malformed completion receipt")
                return {}
            return payload if isinstance(payload, dict) else {}
    for pattern in (r"Inserted\s*:\s*([\d,]+)", r"([\d,]+)\s+inserted"):
        match = re.search(pattern, stdout_text, re.IGNORECASE)
        if match:
            return {"inserted_count": int(match.group(1).replace(",", ""))}
    return {"inserted_count": 0}


def _count(receipt: Mapping[str, Any], key: str) -> int:
    value = receipt.get(key, 0)
    if type(value) is not int or value < 0:
        raise RegistryResultError(f"Invalid registry receipt field: {key}")
    return value


def validate_receipt(script: str, receipt: Mapping[str, Any]) -> RegistryResult:
    expected = script.removeprefix("fetch_").removesuffix(".py").upper()
    status = str(receipt.get("status", "")).upper()
    if status not in {"SUCCESS", "COMPLETED", "PARTIAL", "FAILED", "SKIPPED", "SKIPPED_UNCONFIGURED"}:
        raise RegistryResultError("Unknown or missing registry completion status")
    if receipt.get("source") != expected:
        raise RegistryResultError("Registry completion source does not match the invocation")
    if "inserted_count" not in receipt or "error_count" not in receipt:
        raise RegistryResultError("Registry completion receipt is missing required counts")
    inserted = _count(receipt, "inserted_count")
    errors = _count(receipt, "error_count")
    skipped = _count(receipt, "skipped_count")
    if status.startswith("SKIPPED") and inserted:
        raise RegistryResultError("Skipped registry receipt reports inserted records")
    # Do not propagate arbitrary child-supplied text into workflow histories.
    reason = "Registry source is not configured" if status == "SKIPPED_UNCONFIGURED" else (
        "Registry source skipped" if status == "SKIPPED" else None
    )
    return {
        "status": status, "source": expected, "exit_code": 0,
        "inserted_count": inserted, "error_count": errors, "skipped_count": skipped,
        "reason": reason, "stdout_tail": "", "script": script,
    }


def _drain_stream(stream, sink: deque[str]) -> None:
    try:
        for chunk in iter(lambda: stream.readline(8192), ""):
            sink.append(chunk)
    finally:
        stream.close()


def run_scraper(
    script_name: str,
    cli_args: list[str],
    *,
    config: RegistryProcessConfig,
    heartbeat: Callable[[str], None],
    scope_id: str | None = None,
    cancel_event: threading.Event | None = None,
    scraper_dir: Path = SCRAPERS_DIR,
    python_executable: str = sys.executable,
) -> RegistryResult:
    if script_name not in SCRIPTS.values():
        raise ConfigurationError("Unsupported registry executable")
    script_path = scraper_dir / script_name
    if not script_path.is_file():
        raise ConfigurationError("Registry executable is missing")
    if cancel_event is not None and cancel_event.is_set():
        raise RegistryExecutionError("Registry subprocess cancelled before starting")
    env = {
        **os.environ,
        "PYTHONIOENCODING": "utf-8",
        "PYTHONUNBUFFERED": "1",
        "PYTHONPATH": str(SCRAPERS_DIR.parent.parent.parent),
    }
    env.pop("DEX_COLLECTION_SCOPE_ID", None)
    if scope_id is not None:
        env["DEX_COLLECTION_SCOPE_ID"] = validate_run_id(scope_id)
    log = logger.bind(stage="stage_1", source_id=script_name, run_id=scope_id)
    log.info("Starting registry subprocess (timeout=%ss)", config.timeout_seconds)
    heartbeat(f"Starting {script_name}")
    try:
        proc = subprocess.Popen(
            [python_executable, "-u", str(script_path), *cli_args],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            encoding="utf-8", errors="replace", cwd=str(scraper_dir), env=env,
        )
    except OSError as exc:
        raise RegistryExecutionError("Registry subprocess could not start") from exc
    stdout = deque(maxlen=config.log_chunks)
    stderr = deque(maxlen=config.log_chunks)
    readers = [
        threading.Thread(target=_drain_stream, args=(proc.stdout, stdout), daemon=True),
        threading.Thread(target=_drain_stream, args=(proc.stderr, stderr), daemon=True),
    ]
    started = time.monotonic()
    last_hb = started
    interval = max(config.heartbeat_seconds, 0.5)
    try:
        for reader in readers:
            reader.start()
        while proc.poll() is None:
            now = time.monotonic()
            if cancel_event is not None and cancel_event.is_set():
                raise RegistryExecutionError("Registry subprocess cancelled")
            if now - started > config.timeout_seconds:
                raise TimeoutError(f"{script_name} timed out after {config.timeout_seconds}s")
            if now - last_hb >= interval:
                heartbeat(f"Running {script_name} ({int(now - started)}s)")
                last_hb = now
            time.sleep(min(0.5, interval))
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=10)
        for reader in readers:
            if reader.ident is not None:
                reader.join(timeout=5)
    if any(reader.is_alive() for reader in readers):
        raise RegistryExecutionError("Registry subprocess output did not close")
    if proc.returncode != 0:
        log.error("Registry subprocess failed (exit_code=%d)", proc.returncode)
        raise RegistryExecutionError(f"{script_name} exited with code {proc.returncode}")
    result = validate_receipt(script_name, parse_scraper_output(script_name, "".join(stdout)))
    heartbeat(f"Completed {script_name} exit_code=0")
    log.bind(outcome=result["status"]).info(
        "Registry receipt accepted (inserted=%d, errors=%d, skipped=%d)",
        result["inserted_count"], result["error_count"], result["skipped_count"],
    )
    return result


async def run_managed_scraper(
    script_name: str,
    cli_args: list[str],
    *,
    config: RegistryProcessConfig,
    heartbeat: Callable[[str], None],
    scope_id: str | None,
) -> RegistryResult:
    """Keep the event loop available and terminate the child on cancellation."""
    cancelled = threading.Event()
    task = asyncio.create_task(asyncio.to_thread(
        run_scraper, script_name, cli_args, config=config, heartbeat=heartbeat,
        scope_id=scope_id, cancel_event=cancelled,
    ))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        cancelled.set()
        try:
            await asyncio.shield(task)
        except Exception:
            pass
        raise
