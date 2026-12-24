"""Comprehensive tests for Enterprise Database Controlled Reconstruction (Phases A-G)."""

from __future__ import annotations

import asyncio
import hashlib
import io
import sys
from pathlib import Path
from unittest.mock import MagicMock

_ROOT = Path(__file__).resolve().parents[2]
for _sub in (_ROOT / "packages" / "data-processing" / "src", _ROOT / "services" / "master-data" / "src"):
    if str(_sub) not in sys.path:
        sys.path.insert(0, str(_sub))

from dataextraction_data_processing.duckdb_engine import (
    DuckDBAnalyticalEngine,
)
from packages.infrastructure.config_manager import config_manager
from packages.infrastructure.storage_lakehouse import LakehouseObservationClient
from packages.pipeline.master_governance import MasterGovernanceEngine
from packages.temporal.activities.master_lifecycle_activities import (
    run_freshness_reprocessing_activity,
    run_stage4_contact_verification_activity,
    run_stage5_quality_gate_activity,
    run_stage6_controlled_publication_activity,
)
from dataextraction_master_data.lakehouse.ducklake_port import (
    DuckLakeCatalogManager,
)


def test_config_manager_and_duckdb_analytical_engine() -> None:
    dl_cfg = config_manager.get_ducklake_config()
    tax_cfg = config_manager.get_taxonomy_config()
    qg_cfg = config_manager.get_quality_gate_config()
    assert "NAICS_US" in tax_cfg["enabled_standards"]
    assert "SCIAN_MX" in tax_cfg["enabled_standards"]
    assert "100K_LOAD_BENCHMARK" in qg_cfg["exclude_synthetic_sources"]
    assert dl_cfg["threads"] >= 1

    engine = DuckDBAnalyticalEngine()
    try:
        rows = [
            {"id": "1", "name": "Acme Robotics", "domain": "acmerobotics.com", "website": "https://acmerobotics.com", "source": "GOOGLE_MAPS"},
            {"id": "2", "name": "Synthetic Corp", "domain": "synth.example", "website": "https://synth.example", "source": "100K_LOAD_BENCHMARK"},
        ]
        profile = engine.profile_records(rows)
        assert profile["row_count"] == 2
        assert profile["distinct_domains"] == 2

        candidates = engine.prepare_blocking_candidates(rows)
        assert len(candidates) == 1
        assert candidates[0]["id"] == "1"
    finally:
        engine.close()


def test_ducklake_catalog_and_parquet_snapshot(tmp_path: Path) -> None:
    mgr = DuckLakeCatalogManager()
    try:
        if mgr.ducklake_available:
            alias = mgr.attach_local_ducklake(tmp_path / "ducklake_meta.db", tmp_path / "ducklake_data")
            assert alias == "dex_ducklake"

        manifest = mgr.write_versioned_snapshot(
            [{"canonical_entity_id": "ent-1", "name": "Acme Robotics", "country_code": "US"}],
            dataset_name="master_organizations",
            publication_version="2026.12.24-v1",
            output_dir=tmp_path / "snapshots",
        )
        assert manifest["row_count"] == 1
        loaded = mgr.query_snapshot(Path(manifest["parquet_path"]))
        assert len(loaded) == 1
        assert loaded[0]["name"] == "Acme Robotics"
    finally:
        mgr.close()


def test_minio_explicit_sha256_verification_not_etag() -> None:
    payload = b"canonical-parquet-or-json-bytes"
    expected = hashlib.sha256(payload).hexdigest()

    fake_s3 = MagicMock()
    fake_s3.get_object.return_value = {"ETag": '"not-a-sha256-md5"', "Body": io.BytesIO(payload)}

    client = LakehouseObservationClient(s3_client=fake_s3, bucket_name="test-bucket")
    ok = client.verify_object_checksum("s3://test-bucket/raw/obj.parquet", expected)
    assert ok["verified"] is True
    assert ok["actual_sha256"] == expected

    fake_s3.get_object.return_value = {"ETag": '"ignored"', "Body": io.BytesIO(b"tampered")}
    bad = client.verify_object_checksum("s3://test-bucket/raw/obj.parquet", expected)
    assert bad["verified"] is False


def test_master_governance_and_stage4_to_7_activities(tmp_path: Path) -> None:
    gov = MasterGovernanceEngine()

    # Synthetic benchmark excluded
    synth = gov.evaluate_quality_gate({"name": "Bench", "country": "US", "source": "100K_LOAD_BENCHMARK"})
    assert synth.passed is False
    assert "synthetic_source_excluded" in synth.reasons

    # Valid business without official industry code is NOT rejected
    valid_no_naics = gov.evaluate_quality_gate(
        {"name": "Monterrey Precision", "country": "MX", "domain": "mtyprecision.mx", "source": "DENUE"}
    )
    assert valid_no_naics.passed is True

    # Stage 4: never marks unverified contacts as verified
    s4 = asyncio.run(
        run_stage4_contact_verification_activity(
            "run-1",
            [{"email": "info@acme.com", "mx_valid": True}, {"email": "guess@acme.com"}],
        )
    )
    assert s4["verified"] == 1
    assert s4["unverified"] == 1

    # Stage 5
    s5 = asyncio.run(
        run_stage5_quality_gate_activity(
            "run-1",
            [
                {"name": "Acme", "country": "US", "domain": "acme.com", "source": "GOOGLE_MAPS"},
                {"name": "Synth", "country": "US", "domain": "s.com", "source": "100K_LOAD_BENCHMARK"},
            ],
        )
    )
    assert s5["accepted_count"] == 1
    assert s5["quarantined_count"] == 1

    # Stage 6
    s6 = asyncio.run(
        run_stage6_controlled_publication_activity(
            "run-1",
            "v1",
            s5["accepted"],
            snapshot_dir=str(tmp_path / "pub"),
        )
    )
    assert s6["published"] == 1

    # Freshness
    fresh = asyncio.run(run_freshness_reprocessing_activity("run-1"))
    assert fresh["stale_days_threshold"] >= 1


def test_migrations_034_to_037_present() -> None:
    mig_dir = Path("packages/infrastructure/migrations")
    for prefix in ("034_", "035_", "036_", "037_"):
        matches = list(mig_dir.glob(f"{prefix}*.sql"))
        assert len(matches) == 1
        assert len(matches[0].read_text(encoding="utf-8")) > 100
