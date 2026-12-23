"""
DataExtraction — INEGI DENUE Streaming Parser & Canonical PostgreSQL Writer
============================================================================
Streams INEGI DENUE bulk CSV or ZIP archives in constant memory and persists:
  1. Canonical raw observation provenance (`kg_observation.observation_metadata`
     and `enterprise_v2.observations` when present).
  2. Normalized establishment/legal-entity records into
     `staging_dataextraction.staging_companies`.

Design guarantees:
  - Constant-memory streaming (`csv.DictReader` over `io.TextIOWrapper`)
  - Automatic encoding detection (`utf-8-sig` -> `cp1252` fallback)
  - Handles INEGI bulk CSV & API schema variations
  - Preserves CLEE, official establishment `id`, SCIAN (`codigo_act`) as optional
    source attribute, business/legal names, address, contact attributes, coords,
    `entity_kind` (legal_entity_establishment / branch / establishment), and
    `dataset_version`
  - Skips records missing both `clee` and official `id` (never fabricates IDs)
  - Batch commits with in-batch deduplication and savepoint/rollback safety
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import logging
import zipfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Generator, Iterable, List, Optional, Tuple
from urllib.parse import urlparse

import psycopg2.extras

from packages.infrastructure.bulk_downloader import safe_validate_zip
from packages.infrastructure.raw_observation import build_raw_observation

logger = logging.getLogger("dataextraction.mexico.denue_postgres_writer")

_NULL_TOKENS = {"", "na", "n/a", "null", "none", "nan", "-"}


def _clean_str(val: Any) -> Optional[str]:
    if val is None:
        return None
    text = str(val).strip()
    if text.lower() in _NULL_TOKENS:
        return None
    return text


def _clean_float(val: Any, min_val: float, max_val: float) -> Optional[float]:
    text = _clean_str(val)
    if text is None:
        return None
    try:
        num = float(text)
    except (TypeError, ValueError):
        return None
    if num < min_val or num > max_val:
        return None
    return num


def _extract_domain(website: Optional[str]) -> Optional[str]:
    if not website:
        return None
    url = website.strip()
    if not url.startswith(("http://", "https://")):
        url = "https://" + url
    try:
        host = (urlparse(url).hostname or "").lower()
        if host.startswith("www."):
            host = host[4:]
        return host or None
    except Exception:
        return None


def _detect_csv_encoding(raw_sample: bytes) -> str:
    """Detects UTF-8-SIG/UTF-8 vs Windows-1252/Latin-1 for INEGI DENUE CSVs."""
    for enc in ("utf-8-sig", "utf-8"):
        try:
            raw_sample.decode(enc)
            return enc
        except UnicodeDecodeError:
            continue
    return "cp1252"


def iter_denue_csv_rows(
    source_path: Path,
) -> Generator[Tuple[str, int, Dict[str, Any]], None, None]:
    """
    Streams rows from a DENUE `.csv` file or `.zip` archive containing CSVs.
    Yields `(member_name, row_number, raw_row_dict)` in constant memory.
    """
    source_path = Path(source_path)
    if not source_path.exists():
        raise FileNotFoundError(f"DENUE source file not found: {source_path}")

    if source_path.suffix.lower() == ".zip":
        safe_validate_zip(source_path)
        with zipfile.ZipFile(source_path, "r") as zf:
            csv_members = sorted(
                m for m in zf.namelist()
                if not m.endswith("/") and m.lower().endswith(".csv")
            )
            for member in csv_members:
                with zf.open(member, "r") as probe_fh:
                    sample = probe_fh.read(65_536)
                encoding = _detect_csv_encoding(sample)
                with zf.open(member, "r") as bin_fh:
                    text_fh = io.TextIOWrapper(bin_fh, encoding=encoding, errors="replace", newline="")
                    reader = csv.DictReader(text_fh)
                    for row_idx, row in enumerate(reader, start=1):
                        if row:
                            yield member, row_idx, row
    else:
        with open(source_path, "rb") as probe_fh:
            sample = probe_fh.read(65_536)
        encoding = _detect_csv_encoding(sample)
        with open(source_path, "r", encoding=encoding, errors="replace", newline="") as text_fh:
            reader = csv.DictReader(text_fh)
            for row_idx, row in enumerate(reader, start=1):
                if row:
                    yield source_path.name, row_idx, row


def normalize_denue_row(
    raw_row: Dict[str, Any],
    *,
    dataset_version: str = "latest",
    artifact_ref: str = "",
) -> Optional[Dict[str, Any]]:
    """
    Normalizes a single DENUE CSV/API row into a canonical staging dict.
    Returns None if both `clee` and official establishment `id` are missing,
    or if no business name (`nom_estab` / `raz_social`) is present.
    """
    ci = {
        str(k).strip().lower(): v
        for k, v in raw_row.items()
        if k is not None and str(k).strip() != ""
    }

    clee = _clean_str(ci.get("clee"))
    est_id = _clean_str(ci.get("id"))
    external_id = clee or est_id
    if not external_id:
        return None

    trade_name = _clean_str(ci.get("nom_estab") or ci.get("nombre"))
    legal_name = _clean_str(ci.get("raz_social") or ci.get("raz_soc") or ci.get("razon_social"))
    display_name = trade_name or legal_name
    if not display_name:
        return None

    scian_code = _clean_str(ci.get("codigo_act"))
    activity_name = _clean_str(ci.get("nombre_act") or ci.get("clase_actividad"))
    employee_stratum = _clean_str(ci.get("per_ocu") or ci.get("estrato") or ci.get("personal_ocupado"))

    street_type = _clean_str(ci.get("tipo_vial") or ci.get("tipo_vialidad"))
    street_name = _clean_str(ci.get("nom_vial") or ci.get("calle") or ci.get("nombre_vialidad"))
    street = f"{street_type} {street_name}".strip() if street_type and street_name else (street_name or street_type)
    num_ext = _clean_str(ci.get("numero_ext") or ci.get("num_exterior"))
    num_int = _clean_str(ci.get("numero_int") or ci.get("num_interior"))
    colony = _clean_str(ci.get("nomb_asent") or ci.get("colonia") or ci.get("nombre_asentamiento"))
    postal_code = _clean_str(ci.get("cod_postal") or ci.get("cp") or ci.get("codigo_postal"))
    state_code = _clean_str(ci.get("cve_ent"))
    state_name = _clean_str(ci.get("entidad") or ci.get("estado"))
    municipality = _clean_str(ci.get("municipio"))
    locality = _clean_str(ci.get("localidad"))

    phone = _clean_str(ci.get("telefono") or ci.get("tel"))
    email = _clean_str(ci.get("correoelec") or ci.get("correo_e") or ci.get("correo_electronico"))
    website = _clean_str(ci.get("www") or ci.get("sitio_internet") or ci.get("pagina_web"))
    domain = _extract_domain(website)

    lat = _clean_float(ci.get("latitud"), -90.0, 90.0)
    lng = _clean_float(ci.get("longitud"), -180.0, 180.0)
    unit_type = _clean_str(ci.get("tipounieco") or ci.get("tipo_uni_eco"))
    fecha_alta = _clean_str(ci.get("fecha_alta"))
    building = _clean_str(ci.get("edificio"))
    mall_name = _clean_str(ci.get("nom_cencom"))

    # Distinguish establishments, branches, and legal entities
    if legal_name and trade_name and legal_name.lower() != trade_name.lower():
        entity_kind = "branch_or_commercial_establishment"
    elif legal_name:
        entity_kind = "legal_entity_establishment"
    else:
        entity_kind = "establishment"

    # Deterministic primary key <= 100 chars for staging_companies.id
    id_basis = est_id or clee
    if len(id_basis) <= 90:
        company_id = f"denue_{id_basis}"
    else:
        digest = hashlib.sha256(id_basis.encode("utf-8")).hexdigest()[:24]
        company_id = f"denue_{digest}"

    quality_score = 50
    if clee:
        quality_score += 15
    if legal_name:
        quality_score += 10
    if scian_code:
        quality_score += 5
    if phone or email or website:
        quality_score += 10
    if lat is not None and lng is not None:
        quality_score += 10
    quality_score = min(100, quality_score)

    enriched_payload = {
        "clee": clee,
        "establishment_id": est_id,
        "trade_name": trade_name,
        "legal_name": legal_name,
        "entity_kind": entity_kind,
        "unit_type": unit_type,
        "classification_system": "SCIAN" if scian_code else None,
        "classification_code": scian_code,
        "scian_code": scian_code,
        "activity_name": activity_name,
        "employee_stratum": employee_stratum,
        "street": street,
        "num_ext": num_ext,
        "num_int": num_int,
        "colony": colony,
        "locality": locality,
        "municipality": municipality,
        "state": state_name,
        "state_code": state_code,
        "postal_code": postal_code,
        "latitude": lat,
        "longitude": lng,
        "building": building,
        "mall_name": mall_name,
        "fecha_alta": fecha_alta,
        "dataset_version": dataset_version,
        "raw_record": raw_row,
    }

    return {
        "id": company_id,
        "company_id": company_id,
        "external_id": external_id,
        "name": display_name,
        "legal_name": legal_name or display_name,
        "website": website,
        "domain": domain,
        "email": email,
        "phone": phone,
        "city": municipality or locality,
        "state": state_name,
        "state_code": state_code[:10] if state_code else None,
        "zip_code": postal_code,
        "country": "Mexico",
        "industry": activity_name,
        "naics_code": None,
        "classification_system": "SCIAN" if scian_code else None,
        "classification_code": scian_code,
        "company_quality_score": quality_score,
        "artifact_ref": artifact_ref,
        "dataset_version": dataset_version,
        "raw_payload": enriched_payload,
    }


@dataclass
class DenueIngestionStats:
    total_rows_read: int = 0
    valid_rows: int = 0
    skipped_invalid_id_or_name: int = 0
    upserted_staging: int = 0
    recorded_observations: int = 0
    failed_batches: int = 0
    dataset_version: str = "latest"


class DenuePostgresWriter:
    """
    Streaming batch writer persisting INEGI DENUE bulk records into:
      - `staging_dataextraction.staging_companies`
      - `kg_observation.observation_metadata` (if present)
      - `enterprise_v2.observations` (if present)
    """

    SOURCE_ID = "MX:denue_bulk"

    def __init__(
        self,
        conn: Any,
        *,
        batch_size: int = 500,
        tenant_id: str = "default",
        dataset_version: str = "latest",
    ):
        self.conn = conn
        self.batch_size = max(1, int(batch_size))
        self.tenant_id = tenant_id
        self.dataset_version = dataset_version

    def _table_columns(self, cur: Any, schema: str, table: str) -> set[str]:
        cur.execute(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = %s AND table_name = %s
            """,
            (schema, table),
        )
        return {row[0] for row in cur.fetchall()}

    def _flush_batch(
        self,
        batch: List[Tuple[Dict[str, Any], Dict[str, Any]]],
        staging_cols: set[str],
        has_obs_meta: bool,
        has_v2_obs: bool,
        stats: DenueIngestionStats,
    ) -> None:
        if not batch:
            return

        # Deduplicate within batch by staging PK `id` to prevent ON CONFLICT row collision
        dedup_staging: Dict[str, Tuple[Dict[str, Any], Dict[str, Any]]] = {}
        for rec, obs in batch:
            dedup_staging[rec["id"]] = (rec, obs)
        unique_items = list(dedup_staging.values())

        has_provenance_cols = {
            "tenant_id",
            "content_hash",
            "artifact_ref",
            "source_policy_version",
        }.issubset(staging_cols)

        cur = self.conn.cursor()
        try:
            if has_provenance_cols:
                staging_rows = [
                    (
                        rec["id"],
                        rec["name"],
                        rec["legal_name"],
                        rec["website"],
                        rec["domain"],
                        rec["email"],
                        rec["phone"],
                        rec["city"],
                        rec["state"],
                        rec["state_code"],
                        rec["zip_code"],
                        rec["country"],
                        rec["industry"],
                        rec["naics_code"],
                        self.SOURCE_ID,
                        rec["company_quality_score"],
                        json.dumps(rec["raw_payload"], default=str),
                        self.tenant_id,
                        obs["content_hash"],
                        obs["artifact_ref"],
                        obs["source_policy_version"],
                    )
                    for rec, obs in unique_items
                ]
                sql = """
                    INSERT INTO staging_dataextraction.staging_companies (
                        id, name, legal_name, website, domain, email, phone,
                        city, state, state_code, zip_code, country,
                        industry, naics_code, source, data_quality_score, raw_payload,
                        tenant_id, content_hash, artifact_ref, source_policy_version, updated_at
                    ) VALUES %s
                    ON CONFLICT (id) DO UPDATE SET
                        name = EXCLUDED.name,
                        legal_name = COALESCE(EXCLUDED.legal_name, staging_companies.legal_name),
                        website = COALESCE(EXCLUDED.website, staging_companies.website),
                        domain = COALESCE(EXCLUDED.domain, staging_companies.domain),
                        email = COALESCE(EXCLUDED.email, staging_companies.email),
                        phone = COALESCE(EXCLUDED.phone, staging_companies.phone),
                        city = COALESCE(EXCLUDED.city, staging_companies.city),
                        state = COALESCE(EXCLUDED.state, staging_companies.state),
                        state_code = COALESCE(EXCLUDED.state_code, staging_companies.state_code),
                        zip_code = COALESCE(EXCLUDED.zip_code, staging_companies.zip_code),
                        industry = COALESCE(EXCLUDED.industry, staging_companies.industry),
                        naics_code = COALESCE(EXCLUDED.naics_code, staging_companies.naics_code),
                        data_quality_score = GREATEST(
                            COALESCE(EXCLUDED.data_quality_score, 0),
                            COALESCE(staging_companies.data_quality_score, 0)
                        ),
                        raw_payload = COALESCE(staging_companies.raw_payload, '{}'::jsonb) || EXCLUDED.raw_payload,
                        content_hash = EXCLUDED.content_hash,
                        artifact_ref = EXCLUDED.artifact_ref,
                        source_policy_version = EXCLUDED.source_policy_version,
                        updated_at = NOW();
                """
                tmpl = "(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s,%s,%s,%s,NOW())"
            else:
                staging_rows = [
                    (
                        rec["id"],
                        rec["name"],
                        rec["legal_name"],
                        rec["website"],
                        rec["domain"],
                        rec["email"],
                        rec["phone"],
                        rec["city"],
                        rec["state"],
                        rec["state_code"],
                        rec["zip_code"],
                        rec["country"],
                        rec["industry"],
                        rec["naics_code"],
                        self.SOURCE_ID,
                        rec["company_quality_score"],
                        json.dumps(rec["raw_payload"], default=str),
                    )
                    for rec, _ in unique_items
                ]
                sql = """
                    INSERT INTO staging_dataextraction.staging_companies (
                        id, name, legal_name, website, domain, email, phone,
                        city, state, state_code, zip_code, country,
                        industry, naics_code, source, data_quality_score, raw_payload, updated_at
                    ) VALUES %s
                    ON CONFLICT (id) DO UPDATE SET
                        name = EXCLUDED.name,
                        legal_name = COALESCE(EXCLUDED.legal_name, staging_companies.legal_name),
                        website = COALESCE(EXCLUDED.website, staging_companies.website),
                        domain = COALESCE(EXCLUDED.domain, staging_companies.domain),
                        email = COALESCE(EXCLUDED.email, staging_companies.email),
                        phone = COALESCE(EXCLUDED.phone, staging_companies.phone),
                        city = COALESCE(EXCLUDED.city, staging_companies.city),
                        state = COALESCE(EXCLUDED.state, staging_companies.state),
                        state_code = COALESCE(EXCLUDED.state_code, staging_companies.state_code),
                        zip_code = COALESCE(EXCLUDED.zip_code, staging_companies.zip_code),
                        industry = COALESCE(EXCLUDED.industry, staging_companies.industry),
                        naics_code = COALESCE(EXCLUDED.naics_code, staging_companies.naics_code),
                        data_quality_score = GREATEST(
                            COALESCE(EXCLUDED.data_quality_score, 0),
                            COALESCE(staging_companies.data_quality_score, 0)
                        ),
                        raw_payload = COALESCE(staging_companies.raw_payload, '{}'::jsonb) || EXCLUDED.raw_payload,
                        updated_at = NOW();
                """
                tmpl = "(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,NOW())"

            psycopg2.extras.execute_values(cur, sql, staging_rows, template=tmpl, page_size=len(staging_rows))

            if has_obs_meta:
                obs_rows = [
                    (
                        self.SOURCE_ID,
                        obs["external_id"],
                        "company",
                        obs["content_hash"],
                        obs["artifact_ref"],
                        json.dumps(
                            {
                                "clee": rec["raw_payload"].get("clee"),
                                "establishment_id": rec["raw_payload"].get("establishment_id"),
                                "classification_system": rec.get("classification_system"),
                                "classification_code": rec.get("classification_code"),
                                "scian_code": rec["raw_payload"].get("scian_code"),
                                "state_code": rec["state_code"],
                                "dataset_version": self.dataset_version,
                            }
                        ),
                        obs["collected_at"],
                    )
                    for rec, obs in unique_items
                ]
                psycopg2.extras.execute_values(
                    cur,
                    """
                    INSERT INTO kg_observation.observation_metadata (
                        source_name, source_record_id, observed_entity_type,
                        payload_hash_sha256, lakehouse_s3_uri, extracted_summary, observed_at
                    ) VALUES %s
                    """,
                    obs_rows,
                    template="(%s, %s, %s, %s, %s, %s::jsonb, %s::timestamptz)",
                    page_size=len(obs_rows),
                )
                stats.recorded_observations += len(obs_rows)

            if has_v2_obs:
                v2_rows = [
                    (
                        self.tenant_id,
                        self.SOURCE_ID,
                        obs["external_id"],
                        obs["content_hash"],
                        obs["collected_at"],
                        rec["name"],
                        "MX",
                        rec["domain"],
                        rec["industry"],
                        json.dumps(
                            {
                                "artifact_ref": obs["artifact_ref"],
                                "clee": rec["raw_payload"].get("clee"),
                                "classification_system": rec.get("classification_system"),
                                "classification_code": rec.get("classification_code"),
                                "scian_code": rec["raw_payload"].get("scian_code"),
                                "dataset_version": self.dataset_version,
                            }
                        ),
                        True,
                        [],
                    )
                    for rec, obs in unique_items
                ]
                psycopg2.extras.execute_values(
                    cur,
                    """
                    INSERT INTO enterprise_v2.observations (
                        tenant_id, source_id, external_id, content_hash,
                        collected_at, company_name, country, domain, industry,
                        evidence, accepted, validation_reasons
                    ) VALUES %s
                    ON CONFLICT (tenant_id, source_id, external_id, content_hash) DO NOTHING
                    """,
                    v2_rows,
                    template="(%s, %s, %s, %s, %s::timestamptz, %s, %s, %s, %s, %s::jsonb, %s, %s::text[])",
                    page_size=len(v2_rows),
                )

            self.conn.commit()
            stats.upserted_staging += len(unique_items)
        except Exception:
            self.conn.rollback()
            stats.failed_batches += 1
            raise
        finally:
            cur.close()

    def ingest_file(
        self,
        source_path: Path,
        *,
        limit: Optional[int] = None,
        artifact_ref: Optional[str] = None,
        source_url: Optional[str] = None,
        progress_callback: Optional[Any] = None,
    ) -> DenueIngestionStats:
        """Streams a DENUE CSV or ZIP archive into PostgreSQL in bounded batches."""
        source_path = Path(source_path)
        eff_artifact_ref = artifact_ref or f"file://{source_path.name}"
        stats = DenueIngestionStats(dataset_version=self.dataset_version)

        with self.conn.cursor() as cur:
            staging_cols = self._table_columns(cur, "staging_dataextraction", "staging_companies")
            if not staging_cols:
                raise RuntimeError("Canonical table staging_dataextraction.staging_companies not found")
            has_obs_meta = bool(self._table_columns(cur, "kg_observation", "observation_metadata"))
            has_v2_obs = bool(self._table_columns(cur, "enterprise_v2", "observations"))

        batch: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []
        now_ts = datetime.now(timezone.utc)

        for member_name, row_idx, raw_row in iter_denue_csv_rows(source_path):
            if limit is not None and stats.valid_rows >= limit:
                break
            stats.total_rows_read += 1

            normalized = normalize_denue_row(
                raw_row,
                dataset_version=self.dataset_version,
                artifact_ref=f"{eff_artifact_ref}#{member_name}:{row_idx}",
            )
            if normalized is None:
                stats.skipped_invalid_id_or_name += 1
                continue

            obs = build_raw_observation(
                source_id=self.SOURCE_ID,
                external_id=normalized["external_id"],
                raw_payload=raw_row,
                artifact_ref=normalized["artifact_ref"],
                tenant_id=self.tenant_id,
                source_policy_version=self.dataset_version,
                entity_type="company",
                source_url=source_url,
                collected_at=now_ts,
            )
            batch.append((normalized, obs))
            stats.valid_rows += 1

            if len(batch) >= self.batch_size:
                self._flush_batch(batch, staging_cols, has_obs_meta, has_v2_obs, stats)
                batch.clear()
                if progress_callback:
                    progress_callback(stats.upserted_staging)

        if batch:
            self._flush_batch(batch, staging_cols, has_obs_meta, has_v2_obs, stats)
            batch.clear()
            if progress_callback:
                progress_callback(stats.upserted_staging)

        return stats
