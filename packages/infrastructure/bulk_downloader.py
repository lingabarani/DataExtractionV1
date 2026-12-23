"""
DataExtraction — Unified Streaming Bulk Downloader
===================================================
Enterprise-grade, memory-bounded bulk archive downloader and safe extractor
for official registries:
  - INEGI DENUE (denue_bulk)
  - CMS NPPES (cms_npi)
  - SEC EDGAR (sec_edgar)
  - GLEIF Golden Copy (gleif)
  - IRS Exempt Organizations BMF (irs_eo_bmf)

Capabilities:
  - True streaming HTTP downloads (constant memory, configurable chunk size)
  - Resumable HTTP Range downloads with ETag / Last-Modified validation
  - Idempotent skip when remote ETag / Last-Modified / size / SHA-256 matches
  - Exponential backoff + jitter retries and domain rate limiting
  - Bounded-concurrency multi-file downloads via ThreadPoolExecutor
  - Zip-slip, symlink, and zip-bomb safe archive extraction & streaming
  - Persistent checkpoints in `raw_dataextraction.bulk_download_checkpoints`
    with atomic local JSON sidecar fallback
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import random
import stat
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Generator, Iterable, List, Optional, Tuple
from urllib.parse import urlparse

import requests

from packages.infrastructure.http_client import get_http_client
from packages.infrastructure.ssrf import is_safe_url

logger = logging.getLogger("dataextraction.infrastructure.bulk_downloader")

DEFAULT_CHUNK_SIZE = 1024 * 1024  # 1 MiB
DEFAULT_MAX_ZIP_FILES = 10_000
DEFAULT_MAX_UNCOMPRESSED_BYTES = 20 * 1024 * 1024 * 1024  # 20 GiB
DEFAULT_MAX_COMPRESSION_RATIO = 120.0


class BulkDownloadError(RuntimeError):
    """Base error for bulk download failures."""


class BulkDownloadIntegrityError(BulkDownloadError):
    """Raised when downloaded file size or SHA-256 checksum fails validation."""


class BulkArchiveError(BulkDownloadError):
    """Raised when an archive is corrupted or violates zip-slip/zip-bomb rules."""


@dataclass(frozen=True)
class BulkSourceSpec:
    """Metadata descriptor for a supported official bulk dataset."""

    source_id: str
    name: str
    country: str
    default_url: str
    archive_format: str  # "zip" | "csv" | "jsonl"
    category: str = "business_discovery"  # business_discovery | enrichment | compliance
    requires_user_agent: bool = False
    rate_limit_rps: float = 2.0


BULK_SOURCE_SPECS: Dict[str, BulkSourceSpec] = {
    "denue_bulk": BulkSourceSpec(
        source_id="denue_bulk",
        name="INEGI DENUE Bulk",
        country="MX",
        default_url="https://www.inegi.org.mx/app/descarga/default.html",
        archive_format="zip",
        category="business_discovery",
        rate_limit_rps=2.0,
    ),
    "cms_npi": BulkSourceSpec(
        source_id="cms_npi",
        name="CMS NPPES Bulk",
        country="US",
        default_url="https://download.cms.gov/nppes/NPI_Files.html",
        archive_format="zip",
        category="business_discovery",
        rate_limit_rps=2.0,
    ),
    "sec_edgar": BulkSourceSpec(
        source_id="sec_edgar",
        name="SEC EDGAR Bulk Submissions",
        country="US",
        default_url="https://www.sec.gov/Archives/edgar/daily-index/bulkdata/submissions.zip",
        archive_format="zip",
        category="business_discovery",
        requires_user_agent=True,
        rate_limit_rps=5.0,
    ),
    "gleif": BulkSourceSpec(
        source_id="gleif",
        name="GLEIF Golden Copy",
        country="GLOBAL",
        default_url="https://goldencopy.gleif.org/api/v2/golden-copies/publishes/lei2/latest.csv",
        archive_format="zip",
        category="enrichment",
        rate_limit_rps=2.0,
    ),
    "irs_eo_bmf": BulkSourceSpec(
        source_id="irs_eo_bmf",
        name="IRS Exempt Organizations BMF",
        country="US",
        default_url="https://www.irs.gov/pub/irs-soi/eo1.csv",
        archive_format="csv",
        category="business_discovery",
        rate_limit_rps=2.0,
    ),
}


@dataclass
class DownloadCheckpoint:
    source_id: str
    dataset_version: str
    source_url: str
    local_path: str
    status: str = "pending"
    bytes_downloaded: int = 0
    total_bytes: Optional[int] = None
    etag: Optional[str] = None
    last_modified: Optional[str] = None
    expected_sha256: Optional[str] = None
    actual_sha256: Optional[str] = None
    supports_range: bool = False
    records_ingested: int = 0
    last_error: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)
    completed_at: Optional[str] = None


@dataclass
class DownloadResult:
    source_id: str
    dataset_version: str
    source_url: str
    local_path: Path
    bytes_downloaded: int
    total_bytes: Optional[int]
    sha256: str
    etag: Optional[str]
    last_modified: Optional[str]
    resumed: bool
    skipped_cached: bool
    duration_seconds: float


def compute_file_sha256(file_path: Path, chunk_size: int = DEFAULT_CHUNK_SIZE) -> str:
    """Computes SHA-256 hex digest by streaming file chunks."""
    digest = hashlib.sha256()
    with open(file_path, "rb") as fh:
        while True:
            chunk = fh.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


class BulkCheckpointStore:
    """
    Persists download checkpoints to `raw_dataextraction.bulk_download_checkpoints`
    when a PostgreSQL connection is supplied, plus atomic local JSON sidecar.
    """

    def __init__(self, conn: Optional[Any] = None):
        self.conn = conn

    @staticmethod
    def _sidecar_path(dest_path: Path) -> Path:
        return Path(f"{dest_path}.checkpoint.json")

    def load(
        self,
        *,
        source_id: str,
        dataset_version: str,
        source_url: str,
        dest_path: Path,
    ) -> Optional[DownloadCheckpoint]:
        if self.conn is not None:
            try:
                with self.conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT source_id, dataset_version, source_url, local_path, status,
                               bytes_downloaded, total_bytes, etag, last_modified,
                               expected_sha256, actual_sha256, supports_range,
                               records_ingested, last_error, metadata, completed_at
                        FROM raw_dataextraction.bulk_download_checkpoints
                        WHERE source_id = %s AND dataset_version = %s AND source_url = %s
                        """,
                        (source_id, dataset_version, source_url),
                    )
                    row = cur.fetchone()
                if row:
                    return DownloadCheckpoint(
                        source_id=row[0],
                        dataset_version=row[1],
                        source_url=row[2],
                        local_path=row[3],
                        status=row[4],
                        bytes_downloaded=int(row[5] or 0),
                        total_bytes=int(row[6]) if row[6] is not None else None,
                        etag=row[7],
                        last_modified=row[8],
                        expected_sha256=row[9],
                        actual_sha256=row[10],
                        supports_range=bool(row[11]),
                        records_ingested=int(row[12] or 0),
                        last_error=row[13],
                        metadata=row[14] or {},
                        completed_at=row[15].isoformat() if row[15] else None,
                    )
            except Exception as exc:
                logger.warning("Failed to load DB bulk checkpoint (%s): %s", source_id, exc)
                try:
                    self.conn.rollback()
                except Exception:
                    pass

        sidecar = self._sidecar_path(dest_path)
        if sidecar.exists():
            try:
                data = json.loads(sidecar.read_text(encoding="utf-8"))
                if (
                    data.get("source_id") == source_id
                    and data.get("dataset_version") == dataset_version
                    and data.get("source_url") == source_url
                ):
                    return DownloadCheckpoint(**data)
            except Exception as exc:
                logger.warning("Failed to read sidecar checkpoint %s: %s", sidecar, exc)
        return None

    def save(self, chk: DownloadCheckpoint, dest_path: Path) -> None:
        sidecar = self._sidecar_path(dest_path)
        sidecar.parent.mkdir(parents=True, exist_ok=True)
        tmp_sidecar = Path(f"{sidecar}.tmp")
        tmp_sidecar.write_text(json.dumps(asdict(chk), sort_keys=True), encoding="utf-8")
        os.replace(tmp_sidecar, sidecar)

        if self.conn is not None:
            try:
                with self.conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO raw_dataextraction.bulk_download_checkpoints (
                            source_id, dataset_version, source_url, local_path, status,
                            bytes_downloaded, total_bytes, etag, last_modified,
                            expected_sha256, actual_sha256, supports_range,
                            records_ingested, last_error, metadata, completed_at, updated_at
                        ) VALUES (
                            %s, %s, %s, %s, %s,
                            %s, %s, %s, %s,
                            %s, %s, %s,
                            %s, %s, %s::jsonb, %s, NOW()
                        )
                        ON CONFLICT (source_id, dataset_version, source_url) DO UPDATE SET
                            local_path = EXCLUDED.local_path,
                            status = EXCLUDED.status,
                            bytes_downloaded = EXCLUDED.bytes_downloaded,
                            total_bytes = COALESCE(EXCLUDED.total_bytes, bulk_download_checkpoints.total_bytes),
                            etag = COALESCE(EXCLUDED.etag, bulk_download_checkpoints.etag),
                            last_modified = COALESCE(EXCLUDED.last_modified, bulk_download_checkpoints.last_modified),
                            expected_sha256 = COALESCE(EXCLUDED.expected_sha256, bulk_download_checkpoints.expected_sha256),
                            actual_sha256 = COALESCE(EXCLUDED.actual_sha256, bulk_download_checkpoints.actual_sha256),
                            supports_range = EXCLUDED.supports_range,
                            records_ingested = GREATEST(EXCLUDED.records_ingested, bulk_download_checkpoints.records_ingested),
                            last_error = EXCLUDED.last_error,
                            metadata = COALESCE(bulk_download_checkpoints.metadata, '{}'::jsonb) || EXCLUDED.metadata,
                            completed_at = COALESCE(EXCLUDED.completed_at, bulk_download_checkpoints.completed_at),
                            updated_at = NOW();
                        """,
                        (
                            chk.source_id,
                            chk.dataset_version,
                            chk.source_url,
                            chk.local_path,
                            chk.status,
                            chk.bytes_downloaded,
                            chk.total_bytes,
                            chk.etag,
                            chk.last_modified,
                            chk.expected_sha256,
                            chk.actual_sha256,
                            chk.supports_range,
                            chk.records_ingested,
                            chk.last_error,
                            json.dumps(chk.metadata or {}),
                            chk.completed_at,
                        ),
                    )
                self.conn.commit()
            except Exception as exc:
                logger.warning("Failed to persist DB bulk checkpoint (%s): %s", chk.source_id, exc)
                try:
                    self.conn.rollback()
                except Exception:
                    pass


def safe_validate_zip(
    zip_path: Path,
    *,
    max_files: int = DEFAULT_MAX_ZIP_FILES,
    max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_BYTES,
    max_compression_ratio: float = DEFAULT_MAX_COMPRESSION_RATIO,
) -> List[zipfile.ZipInfo]:
    """
    Validates a ZIP archive against corruption, zip-slip path traversal,
    symlinks, and zip-bomb expansion limits without extracting to disk.
    """
    try:
        zf = zipfile.ZipFile(zip_path, "r")
    except (zipfile.BadZipFile, OSError, EOFError) as exc:
        raise BulkArchiveError(f"Corrupted or unreadable ZIP archive {zip_path}: {exc}") from exc

    with zf:
        infos = zf.infolist()
        if len(infos) > max_files:
            raise BulkArchiveError(
                f"Archive {zip_path.name} exceeds max_files ({len(infos)} > {max_files})"
            )

        total_uncompressed = 0
        for info in infos:
            # Reject symlinks stored in POSIX external_attr
            unix_mode = (info.external_attr >> 16) & 0o170000
            if unix_mode == stat.S_IFLNK:
                raise BulkArchiveError(f"Symlink entry forbidden in archive: {info.filename}")

            # Reject absolute paths, drive letters, or parent traversal
            raw_name = info.filename.replace("\\", "/")
            if (
                raw_name.startswith("/")
                or (len(raw_name) >= 2 and raw_name[1] == ":")
                or ".." in raw_name.split("/")
            ):
                raise BulkArchiveError(f"Zip-slip traversal entry rejected: {info.filename}")

            total_uncompressed += max(0, int(info.file_size))
            if total_uncompressed > max_uncompressed_bytes:
                raise BulkArchiveError(
                    f"Archive {zip_path.name} exceeds max_uncompressed_bytes ({total_uncompressed} > {max_uncompressed_bytes})"
                )

            if info.compress_size > 0:
                ratio = info.file_size / float(info.compress_size)
                if ratio > max_compression_ratio and info.file_size > 10 * 1024 * 1024:
                    raise BulkArchiveError(
                        f"Archive entry {info.filename} exceeds max compression ratio ({ratio:.1f}x > {max_compression_ratio}x)"
                    )
        return infos


def safe_extract_zip(
    zip_path: Path,
    dest_dir: Path,
    *,
    allowed_extensions: Optional[Tuple[str, ...]] = None,
    max_files: int = DEFAULT_MAX_ZIP_FILES,
    max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_BYTES,
    max_compression_ratio: float = DEFAULT_MAX_COMPRESSION_RATIO,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> List[Path]:
    """
    Safely extracts validated ZIP entries via streaming chunks into `dest_dir`.
    """
    infos = safe_validate_zip(
        zip_path,
        max_files=max_files,
        max_uncompressed_bytes=max_uncompressed_bytes,
        max_compression_ratio=max_compression_ratio,
    )
    resolved_root = dest_dir.resolve()
    resolved_root.mkdir(parents=True, exist_ok=True)
    extracted: List[Path] = []
    bytes_written = 0

    try:
        with zipfile.ZipFile(zip_path, "r") as zf:
            for info in infos:
                if info.is_dir():
                    continue
                if allowed_extensions and not info.filename.lower().endswith(allowed_extensions):
                    continue
                target = (resolved_root / info.filename).resolve()
                if not target.is_relative_to(resolved_root):
                    raise BulkArchiveError(f"Zip-slip target outside destination: {info.filename}")
                target.parent.mkdir(parents=True, exist_ok=True)

                with zf.open(info, "r") as src, open(target, "wb") as dst:
                    while True:
                        chunk = src.read(chunk_size)
                        if not chunk:
                            break
                        bytes_written += len(chunk)
                        if bytes_written > max_uncompressed_bytes:
                            raise BulkArchiveError(
                                f"Streaming extraction exceeded max_uncompressed_bytes ({max_uncompressed_bytes})"
                            )
                        dst.write(chunk)
                extracted.append(target)
    except BulkArchiveError:
        raise
    except (zipfile.BadZipFile, OSError, EOFError, Exception) as exc:
        raise BulkArchiveError(f"Failed extracting archive {zip_path}: {exc}") from exc

    return extracted


class UnifiedBulkDownloader:
    """
    Reusable streaming HTTP bulk downloader with Range resume, ETag/checksum
    validation, exponential backoff, bounded concurrency, and DB checkpoints.
    """

    def __init__(
        self,
        *,
        conn: Optional[Any] = None,
        session: Optional[requests.Session] = None,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        max_retries: int = 4,
        backoff_base_seconds: float = 1.5,
        timeout: Tuple[float, float] = (10.0, 120.0),
        enforce_ssrf: bool = True,
    ):
        self.http_client = get_http_client()
        self.session = session or self.http_client.session
        self.checkpoints = BulkCheckpointStore(conn=conn)
        self.chunk_size = chunk_size
        self.max_retries = max_retries
        self.backoff_base_seconds = backoff_base_seconds
        self.timeout = timeout
        self.enforce_ssrf = enforce_ssrf

    def _validate_url(self, url: str) -> None:
        if not self.enforce_ssrf:
            parsed = urlparse(url)
            if parsed.scheme not in ("http", "https"):
                raise BulkDownloadError(f"Unsupported URL scheme: {parsed.scheme!r}")
            return
        if not is_safe_url(url):
            raise BulkDownloadError(f"URL rejected by SSRF guard: {url!r}")

    def _probe_remote(self, url: str, headers: Dict[str, str]) -> Dict[str, Any]:
        try:
            self.http_client.rate_limiter.wait_for_slot(url)
            resp = self.session.head(url, headers=headers, timeout=self.timeout, allow_redirects=True)
            if resp.status_code < 400:
                cl = resp.headers.get("Content-Length")
                return {
                    "etag": resp.headers.get("ETag"),
                    "last_modified": resp.headers.get("Last-Modified"),
                    "total_bytes": int(cl) if cl and cl.isdigit() else None,
                    "supports_range": "bytes" in (resp.headers.get("Accept-Ranges", "").lower()),
                }
        except Exception as exc:
            logger.debug("HEAD probe skipped for %s: %s", url, exc)
        return {}

    def download(
        self,
        *,
        source_id: str,
        url: str,
        dest_path: Path,
        dataset_version: str = "latest",
        expected_sha256: Optional[str] = None,
        headers: Optional[Dict[str, str]] = None,
        force: bool = False,
        progress_callback: Optional[Callable[[int, Optional[int]], None]] = None,
    ) -> DownloadResult:
        """
        Streams `url` to `dest_path` using a `.part` staging file and persistent
        checkpointing. Resumes interrupted downloads when the server supports Range.
        """
        started = time.monotonic()
        self._validate_url(url)
        dest_path = Path(dest_path)
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        part_path = Path(f"{dest_path}.part")

        req_headers = dict(headers or {})
        spec = BULK_SOURCE_SPECS.get(source_id)
        if spec and spec.requires_user_agent and "User-Agent" not in req_headers:
            from packages.infrastructure.config_manager import config_manager
            req_headers["User-Agent"] = config_manager.get_sec_user_agent()

        chk = self.checkpoints.load(
            source_id=source_id,
            dataset_version=dataset_version,
            source_url=url,
            dest_path=dest_path,
        ) or DownloadCheckpoint(
            source_id=source_id,
            dataset_version=dataset_version,
            source_url=url,
            local_path=str(dest_path),
            expected_sha256=expected_sha256,
        )

        probe = self._probe_remote(url, req_headers)
        remote_etag = probe.get("etag")
        remote_lm = probe.get("last_modified")
        remote_total = probe.get("total_bytes")
        supports_range = bool(probe.get("supports_range", chk.supports_range))

        # Idempotent skip if completed file already exists and matches version/ETag/SHA-256
        if not force and dest_path.exists() and chk.status == "completed":
            etag_matches = (not remote_etag or not chk.etag or remote_etag == chk.etag)
            lm_matches = (not remote_lm or not chk.last_modified or remote_lm == chk.last_modified)
            size_matches = (not remote_total or dest_path.stat().st_size == remote_total)
            if etag_matches and lm_matches and size_matches:
                actual_sha = chk.actual_sha256 or compute_file_sha256(dest_path, self.chunk_size)
                if not expected_sha256 or actual_sha.lower() == expected_sha256.lower():
                    logger.info(
                        "Skipping cached bulk download source=%s version=%s path=%s",
                        source_id, dataset_version, dest_path,
                    )
                    return DownloadResult(
                        source_id=source_id,
                        dataset_version=dataset_version,
                        source_url=url,
                        local_path=dest_path,
                        bytes_downloaded=dest_path.stat().st_size,
                        total_bytes=remote_total or dest_path.stat().st_size,
                        sha256=actual_sha,
                        etag=chk.etag or remote_etag,
                        last_modified=chk.last_modified or remote_lm,
                        resumed=False,
                        skipped_cached=True,
                        duration_seconds=round(time.monotonic() - started, 3),
                    )

        # Invalidate partial file if remote ETag changed since interruption
        if part_path.exists() and remote_etag and chk.etag and remote_etag != chk.etag:
            logger.info("Remote ETag changed for %s; resetting partial file", source_id)
            part_path.unlink(missing_ok=True)
            chk.bytes_downloaded = 0

        resumed_any = False
        last_exc: Optional[Exception] = None

        for attempt in range(1, self.max_retries + 2):
            try:
                existing_bytes = part_path.stat().st_size if part_path.exists() else 0
                attempt_headers = dict(req_headers)
                use_range = existing_bytes > 0 and (supports_range or chk.supports_range or remote_etag is None)
                if use_range:
                    attempt_headers["Range"] = f"bytes={existing_bytes}-"
                    if chk.etag:
                        attempt_headers["If-Range"] = chk.etag

                self.http_client.rate_limiter.wait_for_slot(url)
                resp = self.session.get(
                    url,
                    headers=attempt_headers,
                    stream=True,
                    timeout=self.timeout,
                    allow_redirects=True,
                )

                if resp.status_code == 416 and existing_bytes > 0 and remote_total == existing_bytes:
                    # Already downloaded completely in .part
                    break

                if resp.status_code in (429, 500, 502, 503, 504):
                    raise BulkDownloadError(f"Transient HTTP {resp.status_code} for {url}")
                if resp.status_code >= 400:
                    raise BulkDownloadError(f"HTTP {resp.status_code} downloading {url}")

                is_partial = resp.status_code == 206
                if is_partial:
                    resumed_any = True
                    mode = "ab"
                    bytes_downloaded = existing_bytes
                else:
                    mode = "wb"
                    bytes_downloaded = 0

                resp_etag = resp.headers.get("ETag") or remote_etag
                resp_lm = resp.headers.get("Last-Modified") or remote_lm
                cl_hdr = resp.headers.get("Content-Length")
                resp_ce = (resp.headers.get("Content-Encoding") or "").strip().lower()
                is_encoded_stream = resp_ce in ("gzip", "deflate", "br")
                if is_partial:
                    cr_hdr = resp.headers.get("Content-Range", "")
                    if "/" in cr_hdr and cr_hdr.rsplit("/", 1)[-1].isdigit():
                        total_bytes = int(cr_hdr.rsplit("/", 1)[-1])
                    elif cl_hdr and cl_hdr.isdigit():
                        total_bytes = bytes_downloaded + int(cl_hdr)
                    else:
                        total_bytes = remote_total
                elif is_encoded_stream:
                    # Content-Length reflects compressed wire bytes, while iter_content yields decoded bytes
                    total_bytes = None
                else:
                    total_bytes = int(cl_hdr) if cl_hdr and cl_hdr.isdigit() else remote_total

                supports_range = supports_range or is_partial or (
                    "bytes" in resp.headers.get("Accept-Ranges", "").lower()
                )
                chk.status = "downloading"
                chk.etag = resp_etag
                chk.last_modified = resp_lm
                chk.total_bytes = total_bytes
                chk.supports_range = supports_range
                chk.last_error = None

                with open(part_path, mode) as fh:
                    for chunk in resp.iter_content(chunk_size=self.chunk_size):
                        if not chunk:
                            continue
                        fh.write(chunk)
                        bytes_downloaded += len(chunk)
                        chk.bytes_downloaded = bytes_downloaded
                        if progress_callback:
                            progress_callback(bytes_downloaded, total_bytes)

                chk.bytes_downloaded = bytes_downloaded
                self.checkpoints.save(chk, dest_path)
                last_exc = None
                break
            except Exception as exc:
                last_exc = exc
                chk.status = "failed"
                chk.last_error = str(exc)
                if part_path.exists():
                    chk.bytes_downloaded = part_path.stat().st_size
                self.checkpoints.save(chk, dest_path)
                if attempt > self.max_retries:
                    break
                delay = self.backoff_base_seconds * (2 ** (attempt - 1)) + random.uniform(0.05, 0.25)
                logger.warning(
                    "Bulk download retry %d/%d for %s after error: %s",
                    attempt, self.max_retries, source_id, exc,
                )
                time.sleep(delay)

        if last_exc is not None:
            raise BulkDownloadError(f"Bulk download failed for {source_id} ({url}): {last_exc}") from last_exc

        final_size = part_path.stat().st_size if part_path.exists() else 0
        if chk.total_bytes is not None and final_size != chk.total_bytes:
            chk.status = "failed"
            chk.last_error = f"Size mismatch: expected {chk.total_bytes}, got {final_size}"
            self.checkpoints.save(chk, dest_path)
            raise BulkDownloadIntegrityError(chk.last_error)

        actual_sha256 = compute_file_sha256(part_path, self.chunk_size)
        if expected_sha256 and actual_sha256.lower() != expected_sha256.lower():
            chk.status = "failed"
            chk.last_error = f"SHA-256 mismatch: expected {expected_sha256}, got {actual_sha256}"
            self.checkpoints.save(chk, dest_path)
            raise BulkDownloadIntegrityError(chk.last_error)

        os.replace(part_path, dest_path)
        chk.status = "completed"
        chk.bytes_downloaded = final_size
        chk.actual_sha256 = actual_sha256
        chk.last_error = None
        chk.completed_at = datetime.now(timezone.utc).isoformat()
        self.checkpoints.save(chk, dest_path)

        return DownloadResult(
            source_id=source_id,
            dataset_version=dataset_version,
            source_url=url,
            local_path=dest_path,
            bytes_downloaded=final_size,
            total_bytes=chk.total_bytes,
            sha256=actual_sha256,
            etag=chk.etag,
            last_modified=chk.last_modified,
            resumed=resumed_any,
            skipped_cached=False,
            duration_seconds=round(time.monotonic() - started, 3),
        )

    def download_many(
        self,
        items: Iterable[Dict[str, Any]],
        *,
        max_concurrency: int = 3,
    ) -> List[DownloadResult]:
        """Downloads multiple bulk targets with bounded concurrency."""
        bounded_workers = max(1, min(int(max_concurrency), 4))
        results: List[DownloadResult] = []
        with ThreadPoolExecutor(max_workers=bounded_workers) as pool:
            futures = [pool.submit(self.download, **item) for item in items]
            for fut in as_completed(futures):
                results.append(fut.result())
        return results
