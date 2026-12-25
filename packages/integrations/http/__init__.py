"""
OneExtraction — Unified Enterprise HTTP Client
Standardized HTTP client with:
1. Connection pooling (HTTPAdapter with pool_connections and pool_maxsize)
2. Exponential backoff with jitter and Retry-After header compliance
3. Domain-based rate limiting (e.g. SEC EDGAR 10 req/sec limit)
4. SEC Fair Access User-Agent auto-injection for *.sec.gov
5. Configurable timeouts, streaming downloads, and structured logging
"""

import logging
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, Optional, Tuple, Union
from urllib.parse import urlparse
from requests.structures import CaseInsensitiveDict

import requests
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

from packages.infrastructure.config_manager import config_manager
from packages.core.logging import get_structured_logger
from packages.core.config import HttpPolicy
from packages.core.exceptions import ConfigurationError

logger = get_structured_logger("integrations.http")

DEFAULT_CONNECT_TIMEOUT = 5.0
DEFAULT_READ_TIMEOUT = 30.0
DEFAULT_TIMEOUT = (DEFAULT_CONNECT_TIMEOUT, DEFAULT_READ_TIMEOUT)


class RateLimiter:
    """Thread-safe domain rate limiter enforcing minimum intervals between requests."""

    def __init__(self, max_rate_per_sec: Optional[float] = None, *, domain_limits: Optional[Dict[str, float]] = None):
        self._lock = threading.Lock()
        self._last_request_time: Dict[str, float] = {}
        # Maximum requests per second per domain (default is unthrottled or 20 rps)
        self._domain_rps_limits: Dict[str, float] = {
            "sec.gov": 8.0,          # SEC allows max 10 rps
            "data.sec.gov": 8.0,
            "api.sam.gov": 5.0,
            "api.usaspending.gov": 10.0,
            "projects.propublica.org": 5.0,
            "banks.data.fdic.gov": 10.0,
        }
        if domain_limits is not None:
            for domain, rate in domain_limits.items():
                self.set_rate_limit(domain, rate)
        if max_rate_per_sec is not None:
            self._default_rps: Optional[float] = max_rate_per_sec
        else:
            self._default_rps = None

    def set_rate_limit(self, domain: str, max_rps: float):
        """Set custom max requests per second for a domain."""
        if not domain or not 0 < max_rps <= 10000:
            raise ValueError("Invalid domain rate limit")
        with self._lock:
            self._domain_rps_limits[domain.lower().rstrip(".")] = max_rps

    def acquire(self, url_or_domain: str):
        """Alias for wait_for_slot."""
        self.wait_for_slot(url_or_domain)

    def wait_for_slot(self, url: str):
        """Throttle request if needed to satisfy domain rate limits."""
        raw_url = url if "://" in url else f"https://{url}"
        parsed = urlparse(raw_url)
        hostname = (parsed.hostname or url).lower()
        if not hostname:
            return

        # Reserve a slot under the lock, then sleep outside it. SEC subdomains
        # share a single budget rather than each receiving the full host budget.
        hostname = hostname.rstrip(".")
        with self._lock:
            matches = [d for d in self._domain_rps_limits
                       if hostname == d or hostname.endswith("." + d)]
            key = min(matches, key=len) if matches else hostname
            limit_rps = self._domain_rps_limits.get(key, self._default_rps)
            if not limit_rps:
                return
            now = time.monotonic()
            slot = max(now, self._last_request_time.get(key, now - 1.0 / limit_rps) + 1.0 / limit_rps)
            self._last_request_time[key] = slot
        if slot > now:
            time.sleep(slot - now)


class EnterpriseHttpClient:
    """
    Production-hardened HTTP client for all OneExtraction data ingestion pipelines.
    """

    def __init__(
        self,
        max_retries: Optional[int] = None,
        backoff_factor: Optional[float] = None,
        pool_connections: Optional[int] = None,
        pool_maxsize: Optional[int] = None,
        default_timeout: Optional[Tuple[float, float]] = None,
        *,
        config=config_manager,
        session: Optional[requests.Session] = None,
    ):
        self.config = config
        policy = HttpPolicy.load(config.get)
        self.default_timeout = default_timeout or (policy.connect_timeout, policy.read_timeout)
        self.max_download_bytes = policy.max_download_bytes
        self.rate_limiter = RateLimiter(domain_limits=policy.domain_limits)
        self.session = session if session is not None else requests.Session()
        max_retries = policy.retries if max_retries is None else max_retries
        backoff_factor = policy.backoff if backoff_factor is None else backoff_factor
        pool_connections = policy.pool_connections if pool_connections is None else pool_connections
        pool_maxsize = policy.pool_maxsize if pool_maxsize is None else pool_maxsize

        retry_strategy = Retry(
            total=max_retries,
            backoff_factor=backoff_factor,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET", "HEAD", "OPTIONS"],
            backoff_jitter=0.2,
            raise_on_status=False,
            respect_retry_after_header=True,
        )

        adapter = HTTPAdapter(
            pool_connections=pool_connections,
            pool_maxsize=pool_maxsize,
            max_retries=retry_strategy,
        )

        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)
        self.session.headers.update({
            "User-Agent": "OneExtraction-DataPipeline/2.0 (+https://oneextraction.io)",
            "Accept-Encoding": "gzip, deflate",
        })

    def _prepare_headers(self, url: str, headers: Optional[Dict[str, str]] = None) -> Dict[str, str]:
        """Inject appropriate compliance headers depending on destination host."""
        req_headers = CaseInsensitiveDict(headers or {})
        parsed = urlparse(url)
        hostname = (parsed.hostname or "").lower()

        # SEC EDGAR User-Agent compliance check
        if hostname == "sec.gov" or hostname.endswith(".sec.gov"):
            supplied = req_headers.get("User-Agent")
            if supplied and not self.config.validate_sec_user_agent(supplied):
                raise ConfigurationError("Invalid SEC User-Agent")
            if not supplied:
                req_headers["User-Agent"] = self.config.get_sec_user_agent()

        return dict(req_headers)

    def get(
        self,
        url: str,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        timeout: Optional[Union[float, Tuple[float, float]]] = None,
        stream: bool = False,
        **kwargs: Any,
    ) -> requests.Response:
        """Send a GET request with rate limiting and exponential backoff."""
        self.rate_limiter.wait_for_slot(url)
        effective_headers = self._prepare_headers(url, headers)
        effective_timeout = timeout or self.default_timeout

        t0 = time.monotonic()
        try:
            resp = self.session.get(
                url,
                params=params,
                headers=effective_headers,
                timeout=effective_timeout,
                stream=stream,
                **kwargs,
            )
            elapsed = time.monotonic() - t0
            logger.debug("GET host=%s [%s] in %.2fs", urlparse(url).hostname, resp.status_code, elapsed)
            return resp
        except Exception as e:
            elapsed = time.monotonic() - t0
            logger.error("GET host=%s failed after %.2fs: %s", urlparse(url).hostname, elapsed, type(e).__name__)
            raise

    def post(
        self,
        url: str,
        data: Optional[Any] = None,
        json: Optional[Any] = None,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        timeout: Optional[Union[float, Tuple[float, float]]] = None,
        **kwargs: Any,
    ) -> requests.Response:
        """Send a POST request without retrying status/read errors for ambiguous writes."""
        self.rate_limiter.wait_for_slot(url)
        effective_headers = self._prepare_headers(url, headers)
        effective_timeout = timeout or self.default_timeout

        t0 = time.monotonic()
        try:
            resp = self.session.post(
                url,
                data=data,
                json=json,
                params=params,
                headers=effective_headers,
                timeout=effective_timeout,
                **kwargs,
            )
            elapsed = time.monotonic() - t0
            logger.debug("POST host=%s [%s] in %.2fs", urlparse(url).hostname, resp.status_code, elapsed)
            return resp
        except Exception as e:
            elapsed = time.monotonic() - t0
            logger.error("POST host=%s failed after %.2fs: %s", urlparse(url).hostname, elapsed, type(e).__name__)
            raise

    def download_file(
        self,
        url: str,
        target_path: Union[str, Path],
        chunk_size: int = 1024 * 1024,
        progress_callback: Optional[Callable[[int, int], None]] = None,
        timeout: float = 60.0,
    ) -> Path:
        """
        Stream a large file directly to disk with chunking, temporary file write,
        and atomic replacement.
        """
        dest = Path(target_path).resolve()
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp_dest = dest.with_suffix(dest.suffix + f".tmp_{time.time_ns()}")

        self.rate_limiter.wait_for_slot(url)
        effective_headers = self._prepare_headers(url)

        logger.info("Starting download from host=%s", urlparse(url).hostname)
        downloaded = 0
        try:
            with self.session.get(url, headers=effective_headers, stream=True, timeout=timeout) as resp:
                resp.raise_for_status()
                total_size = int(resp.headers.get("content-length", 0))
                if total_size > self.max_download_bytes:
                    raise ValueError("Download exceeds configured size limit")
                with open(tmp_dest, "xb") as f:
                    for chunk in resp.iter_content(chunk_size=chunk_size):
                        if chunk:
                            downloaded += len(chunk)
                            if downloaded > self.max_download_bytes:
                                raise ValueError("Download exceeds configured size limit")
                            f.write(chunk)
                            if progress_callback:
                                progress_callback(downloaded, total_size)
            tmp_dest.replace(dest)
        finally:
            tmp_dest.unlink(missing_ok=True)
        logger.info("Completed download (%.2f MB)", downloaded / 1e6)
        return dest

    def close(self):
        """Close the underlying requests session."""
        self.session.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()


# Shared singleton client instance
http_client = EnterpriseHttpClient()


def get_http_client() -> EnterpriseHttpClient:
    """Return the shared enterprise HTTP client singleton."""
    return http_client
