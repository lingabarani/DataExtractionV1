"""Local Ollama LLM runtime client with strict Pydantic structured-output validation."""

from __future__ import annotations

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


class OllamaClient:
    """Async client for the approved local Ollama LLM runtime using JSON Schema outputs."""

    def __init__(
        self,
        settings: PlatformSettings | None = None,
        *,
        http_transport: httpx.AsyncBaseTransport | None = None,
        timeout_seconds: float | None = None,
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
    ) -> tuple[TModel, dict[str, Any]]:
        """Invoke Ollama /api/chat and validate structured output against response_model."""
        if not self.enabled:
            raise LLMIntegrationError(
                "Ollama local LLM integration is disabled (OLLAMA_ENABLED=false)",
                retryable=False,
            )

        schema = response_model.model_json_schema()
        request_body = {
            "model": self.model,
            "stream": False,
            "keep_alive": self.keep_alive,
            "format": schema,
            "options": {"temperature": temperature},
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }

        try:
            timeout_cfg = httpx.Timeout(self.timeout_seconds, connect=5.0)
            async with httpx.AsyncClient(
                timeout=timeout_cfg,
                transport=self._transport,
            ) as client:
                resp = await client.post(f"{self.base_url}/api/chat", json=request_body)
        except httpx.HTTPError as exc:
            err_detail = redact_text(str(exc)).strip() or f"exceeded {self.timeout_seconds}s"
            raise LLMIntegrationError(
                f"Ollama request failed ({type(exc).__name__}): {err_detail}",
                retryable=True,
                details={"model": self.model, "error_type": type(exc).__name__},
            ) from exc

        if resp.status_code >= 400:
            raise LLMIntegrationError(
                f"Ollama HTTP {resp.status_code}: {redact_text(resp.text[:300])}",
                retryable=resp.status_code >= 500 or resp.status_code == 429,
                details={"status_code": resp.status_code, "model": self.model},
            )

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
            "eval_count": raw_json.get("eval_count"),
        }
        _logger.info("Ollama structured extraction succeeded", extra={"metadata": meta})
        return parsed, meta
