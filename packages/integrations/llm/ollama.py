"""Local Ollama LLM runtime client with strict Pydantic structured-output validation."""

from __future__ import annotations

import asyncio
import json
from typing import Any, TypeVar

import httpx
from pydantic import BaseModel
from pydantic import ValidationError as PydanticValidationError

from packages.core.config import PlatformSettings, get_settings
from packages.core.exceptions import LLMIntegrationError
from packages.core.logging import get_logger, redact_text

TModel = TypeVar("TModel", bound=BaseModel)

_logger = get_logger("packages.integrations.llm.ollama")


def _extract_json_object(raw_text: str) -> str:
    """Strip optional markdown code fences or prose around a JSON object."""
    text = raw_text.strip()
    if text.startswith("```"):
        lines = text.splitlines()
        if len(lines) >= 3 and lines[-1].strip().startswith("```"):
            text = "\n".join(lines[1:-1]).strip()
    start = text.find("{")
    end = text.rfind("}")
    if start != -1 and end > start:
        return text[start : end + 1]
    return text


def _compact_json_schema(schema: dict[str, Any]) -> dict[str, Any]:
    """Strip redundant 'title' metadata from JSON schema to shrink Ollama grammar payload."""
    out: dict[str, Any] = {}
    for k, v in schema.items():
        if k == "title":
            continue
        if isinstance(v, dict):
            out[k] = _compact_json_schema(v)
        elif isinstance(v, list):
            out[k] = [_compact_json_schema(item) if isinstance(item, dict) else item for item in v]
        else:
            out[k] = v
    return out


class OllamaClient:
    """Async client for the approved local Ollama LLM runtime using JSON Schema outputs."""

    def __init__(
        self,
        settings: PlatformSettings | None = None,
        *,
        http_transport: httpx.AsyncBaseTransport | None = None,
        timeout_seconds: float | None = None,
        max_retries: int = 1,
        num_ctx: int | None = None,
        num_predict: int = 512,
    ) -> None:
        self._settings = settings or get_settings()
        self.base_url = self._settings.ollama_base_url.rstrip("/")
        self.model = self._settings.ollama_model
        self.timeout_seconds = (
            float(timeout_seconds)
            if timeout_seconds is not None
            else self._settings.ollama_timeout_seconds
        )
        self.keep_alive = self._settings.ollama_keep_alive
        self.enabled = self._settings.ollama_enabled
        self._transport = http_transport
        self._max_retries = max(0, int(max_retries))
        self._num_ctx = max(512, int(num_ctx)) if num_ctx is not None else None
        self._num_predict = max(128, int(num_predict))
        self._schema_cache: dict[type[BaseModel], dict[str, Any]] = {}
        self._client: httpx.AsyncClient | None = None

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            timeout_cfg = httpx.Timeout(self.timeout_seconds, connect=5.0)
            self._client = httpx.AsyncClient(timeout=timeout_cfg, transport=self._transport)
        return self._client

    async def aclose(self) -> None:
        if self._client is not None and not self._client.is_closed:
            await self._client.aclose()
            self._client = None

    async def warmup(self) -> bool:
        """Pre-load the configured Ollama model into memory before batch inference."""
        if not self.enabled:
            return False
        try:
            client = self._get_client()
            resp = await client.post(
                f"{self.base_url}/api/chat",
                json={"model": self.model, "messages": [], "keep_alive": self.keep_alive},
            )
            return resp.status_code < 400
        except httpx.HTTPError:
            return False

    async def health_check(self) -> dict[str, Any]:
        """Inspect local Ollama runtime health and model availability."""
        if not self.enabled:
            return {"ok": False, "enabled": False, "model": self.model, "models": []}
        try:
            async with httpx.AsyncClient(timeout=5.0, transport=self._transport) as client:
                resp = await client.get(f"{self.base_url}/api/tags")
                resp.raise_for_status()
            payload = resp.json()
            models = [str(m.get("name", "")) for m in payload.get("models", [])]
            return {
                "ok": self.model in models,
                "enabled": True,
                "model": self.model,
                "models": models,
            }
        except Exception as exc:
            return {
                "ok": False,
                "enabled": True,
                "model": self.model,
                "error": redact_text(str(exc)),
            }

    async def generate_structured(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        response_model: type[TModel],
        temperature: float = 0.0,
        use_json_schema_format: bool = True,
    ) -> tuple[TModel, dict[str, Any]]:
        """Invoke Ollama /api/chat and validate structured output against response_model."""
        if not self.enabled:
            raise LLMIntegrationError(
                "Ollama local LLM integration is disabled (OLLAMA_ENABLED=false)",
                retryable=False,
            )

        format_spec: str | dict[str, Any] = "json"
        if use_json_schema_format:
            schema = self._schema_cache.get(response_model)
            if schema is None:
                schema = _compact_json_schema(response_model.model_json_schema())
                self._schema_cache[response_model] = schema
            format_spec = schema

        options: dict[str, Any] = {
            "temperature": temperature,
            "num_predict": self._num_predict,
        }
        if self._num_ctx is not None:
            options["num_ctx"] = self._num_ctx

        request_body = {
            "model": self.model,
            "stream": False,
            "keep_alive": self.keep_alive,
            "format": format_spec,
            "options": options,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }

        client = self._get_client()
        resp: httpx.Response | None = None
        for attempt in range(self._max_retries + 1):
            try:
                resp = await client.post(f"{self.base_url}/api/chat", json=request_body)
            except httpx.HTTPError as exc:
                if attempt < self._max_retries:
                    await asyncio.sleep(0.5 * (attempt + 1))
                    continue
                err_detail = redact_text(str(exc)).strip() or f"exceeded {self.timeout_seconds}s"
                raise LLMIntegrationError(
                    f"Ollama request failed ({type(exc).__name__}): {err_detail}",
                    retryable=True,
                    details={"model": self.model, "error_type": type(exc).__name__},
                ) from exc

            if resp.status_code >= 400:
                retryable = resp.status_code >= 500 or resp.status_code == 429
                if retryable and attempt < self._max_retries:
                    await asyncio.sleep(0.5 * (attempt + 1))
                    continue
                raise LLMIntegrationError(
                    f"Ollama HTTP {resp.status_code}: {redact_text(resp.text[:300])}",
                    retryable=retryable,
                    details={"status_code": resp.status_code, "model": self.model},
                )
            break

        assert resp is not None

        try:
            raw_json = resp.json()
        except json.JSONDecodeError as exc:
            raise LLMIntegrationError(
                f"Ollama returned non-JSON envelope: {exc}",
                retryable=True,
            ) from exc

        content = str((raw_json.get("message") or {}).get("content") or raw_json.get("response") or "")
        cleaned_content = _extract_json_object(content)
        try:
            parsed = response_model.model_validate_json(cleaned_content)
        except PydanticValidationError as exc:
            raise LLMIntegrationError(
                f"Ollama output failed Pydantic schema validation: {exc.error_count()} error(s)",
                retryable=False,
                details={"model": self.model},
            ) from exc

        meta = {
            "model": raw_json.get("model", self.model),
            "done_reason": raw_json.get("done_reason"),
            "prompt_eval_count": raw_json.get("prompt_eval_count"),
            "eval_count": raw_json.get("eval_count"),
            "load_duration_ms": round(raw_json.get("load_duration", 0) / 1_000_000, 1),
            "prompt_eval_duration_ms": round(raw_json.get("prompt_eval_duration", 0) / 1_000_000, 1),
            "eval_duration_ms": round(raw_json.get("eval_duration", 0) / 1_000_000, 1),
            "total_duration_ms": round(raw_json.get("total_duration", 0) / 1_000_000, 1),
        }
        _logger.info("Ollama structured extraction succeeded", extra={"metadata": meta})
        return parsed, meta
