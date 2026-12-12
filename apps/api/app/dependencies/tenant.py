"""Tenant isolation and JWT authentication context dependencies for FastAPI."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Annotated

import jwt
from fastapi import Depends, Header

from apps.api.app.dependencies.database import get_app_settings
from packages.core.config import PlatformSettings
from packages.core.exceptions import ValidationError

_TENANT_RE = re.compile(r"^[A-Za-z0-9._-]{1,80}$")


@dataclass(frozen=True)
class TenantContext:
    """Authenticated or scoped tenant identity for serving isolation."""

    tenant_id: str
    actor: str
    is_admin: bool


def get_tenant_context(
    settings: Annotated[PlatformSettings, Depends(get_app_settings)],
    x_tenant_id: Annotated[str | None, Header(alias="X-Tenant-ID")] = None,
    authorization: Annotated[str | None, Header(alias="Authorization")] = None,
    x_admin_role: Annotated[str | None, Header(alias="X-Admin-Role")] = None,
) -> TenantContext:
    """Resolve strict tenant scope from Bearer JWT or X-Tenant-ID header."""
    if authorization and authorization.lower().startswith("bearer "):
        token = authorization.split(" ", 1)[1].strip()
        try:
            claims = jwt.decode(
                token,
                settings.auth_secret_key,
                algorithms=[settings.auth_algorithm],
            )
        except jwt.PyJWTError as exc:
            raise ValidationError("Invalid bearer authentication token") from exc
        claim_tenant = str(claims.get("tenant_id") or claims.get("sub") or "").strip()
        if not _TENANT_RE.match(claim_tenant):
            raise ValidationError("Bearer token missing valid tenant_id")
        role = str(claims.get("role") or "customer").lower()
        return TenantContext(
            tenant_id=claim_tenant,
            actor=f"jwt:{claims.get('sub', claim_tenant)}",
            is_admin=role == "admin",
        )

    if x_tenant_id is not None:
        cleaned = x_tenant_id.strip()
        if not _TENANT_RE.match(cleaned):
            raise ValidationError("Invalid X-Tenant-ID format")
        return TenantContext(
            tenant_id=cleaned,
            actor=f"tenant:{cleaned}",
            is_admin=(x_admin_role or "").strip().lower() == "admin",
        )

    if settings.environment in {"staging", "production"}:
        raise ValidationError("Tenant authentication is required in staging/production")

    return TenantContext(
        tenant_id="default",
        actor="local:default",
        is_admin=(x_admin_role or "").strip().lower() == "admin",
    )
