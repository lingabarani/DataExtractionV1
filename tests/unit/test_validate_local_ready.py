"""Acceptance gate must never mistake Docker installation for live readiness."""

import subprocess

from scripts.validation import validate_local_ready


def test_unreachable_engine_fails_closed(monkeypatch) -> None:
    monkeypatch.setattr(validate_local_ready.shutil, "which", lambda _: "docker")
    monkeypatch.setattr(
        validate_local_ready.subprocess, "run", lambda args, **kwargs: subprocess.CompletedProcess(args, 0)
    )
    monkeypatch.setattr(
        validate_local_ready,
        "_run_docker",
        lambda args, **kwargs: subprocess.CompletedProcess(args, 1, "", "engine inaccessible"),
    )
    assert validate_local_ready.main([]) == 2


def test_both_healthy_services_pass(monkeypatch) -> None:
    monkeypatch.setattr(validate_local_ready.shutil, "which", lambda _: "docker")
    monkeypatch.setattr(
        validate_local_ready.subprocess, "run", lambda args, **kwargs: subprocess.CompletedProcess(args, 0)
    )

    def docker(args, **kwargs):
        if "ps" in args:
            output = (
                '{"Service":"postgres","State":"running","Health":"healthy"}\n'
                '{"Service":"temporal","State":"running","Health":"healthy"}\n'
            )
        elif "exec" in args:
            output = "1\n"
        else:
            output = ""
        return subprocess.CompletedProcess(args, 0, output, "")

    monkeypatch.setattr(validate_local_ready, "_run_docker", docker)
    assert validate_local_ready.main([]) == 0


def test_unhealthy_service_fails_closed(monkeypatch) -> None:
    monkeypatch.setattr(validate_local_ready.shutil, "which", lambda _: "docker")
    monkeypatch.setattr(
        validate_local_ready.subprocess, "run", lambda args, **kwargs: subprocess.CompletedProcess(args, 0)
    )

    def docker(args, **kwargs):
        output = '{"Service":"postgres","State":"running","Health":"healthy"}\n' if "ps" in args else ""
        return subprocess.CompletedProcess(args, 0, output, "")

    monkeypatch.setattr(validate_local_ready, "_run_docker", docker)
    assert validate_local_ready.main([]) == 2


def test_healthy_labels_with_failed_postgres_query_fail_closed(monkeypatch) -> None:
    monkeypatch.setattr(validate_local_ready.shutil, "which", lambda _: "docker")
    monkeypatch.setattr(
        validate_local_ready.subprocess, "run", lambda args, **kwargs: subprocess.CompletedProcess(args, 0)
    )

    def docker(args, **kwargs):
        if "ps" in args:
            output = (
                '{"Service":"postgres","State":"running","Health":"healthy"}\n'
                '{"Service":"temporal","State":"running","Health":"healthy"}\n'
            )
            return subprocess.CompletedProcess(args, 0, output, "")
        if "exec" in args:
            return subprocess.CompletedProcess(args, 1, "", "query failed")
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(validate_local_ready, "_run_docker", docker)
    assert validate_local_ready.main([]) == 2
