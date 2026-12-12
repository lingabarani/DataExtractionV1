"""US and Mexico business role, department, and role-based mailbox classifier."""

from __future__ import annotations

import re
from dataclasses import dataclass

from packages.agents.stage_3_identity.normalizers import fold_ascii

_ROLE_MAILBOX_PREFIXES: dict[str, tuple[str, str]] = {
    "info": ("General Information Desk", "general"),
    "informacion": ("General Information Desk", "general"),
    "contact": ("General Contact Desk", "general"),
    "contacto": ("General Contact Desk", "general"),
    "hello": ("General Contact Desk", "general"),
    "hola": ("General Contact Desk", "general"),
    "office": ("Corporate Office", "operations"),
    "oficina": ("Corporate Office", "operations"),
    "sales": ("Sales Desk", "sales"),
    "ventas": ("Sales Desk", "sales"),
    "comercial": ("Commercial Desk", "sales"),
    "bizdev": ("Business Development Desk", "sales"),
    "support": ("Customer Support Desk", "support"),
    "soporte": ("Customer Support Desk", "support"),
    "help": ("Customer Support Desk", "support"),
    "ayuda": ("Customer Support Desk", "support"),
    "service": ("Customer Service Desk", "support"),
    "servicio": ("Customer Service Desk", "support"),
    "billing": ("Billing & Accounts Desk", "finance"),
    "facturacion": ("Billing & Accounts Desk", "finance"),
    "accounts": ("Accounts Desk", "finance"),
    "cuentas": ("Accounts Desk", "finance"),
    "admin": ("Administration Desk", "operations"),
    "administracion": ("Administration Desk", "operations"),
    "hr": ("Human Resources Desk", "hr"),
    "rh": ("Human Resources Desk", "hr"),
    "rrhh": ("Human Resources Desk", "hr"),
    "careers": ("Talent & Careers Desk", "hr"),
    "legal": ("Legal & Compliance Desk", "legal"),
    "compliance": ("Legal & Compliance Desk", "legal"),
    "privacy": ("Privacy Compliance Desk", "legal"),
    "privacidad": ("Privacy Compliance Desk", "legal"),
    "press": ("Press & Communications Desk", "communications"),
    "prensa": ("Press & Communications Desk", "communications"),
    "media": ("Media Inquiries Desk", "communications"),
    "engineering": ("Engineering Inquiries Desk", "engineering"),
    "ops": ("Operations Desk", "operations"),
    "operaciones": ("Operations Desk", "operations"),
}

_SENIORITY_RULES: tuple[tuple[tuple[str, ...], str, str], ...] = (
    (("vice president", "vp ", "vp,", "vicepresidente"), "vp", "executive"),
    (
        (
            "chief executive",
            "ceo",
            "founder",
            "co-founder",
            "cofounder",
            "fundador",
            "director general",
            "presidente",
            "president",
            "managing partner",
            "socio director",
        ),
        "c_suite",
        "executive",
    ),
    (
        ("chief financial", "cfo", "director financiero", "treasurer", "tesorero"),
        "c_suite",
        "finance",
    ),
    (
        ("chief technology", "cto", "chief information", "cio", "director de tecnologia"),
        "c_suite",
        "engineering",
    ),
    (
        ("chief operating", "coo", "director de operaciones"),
        "c_suite",
        "operations",
    ),
    (
        ("chief revenue", "cro", "chief commercial", "cco", "director comercial"),
        "c_suite",
        "sales",
    ),
    (
        ("general counsel", "chief legal", "director juridico", "legal counsel"),
        "c_suite",
        "legal",
    ),
    (("director", "directora", "head of", "jefe de"), "director", "management"),
    (("manager", "gerente", "lead", "coordinador"), "manager", "operations"),
)

_DEPARTMENT_HINTS: tuple[tuple[tuple[str, ...], str], ...] = (
    (("sales", "ventas", "revenue", "commercial", "comercial", "account"), "sales"),
    (("finance", "finanzas", "financial", "contabilidad", "billing", "treasury"), "finance"),
    (("engineering", "software", "technology", "tecnologia", "sistemas", "it "), "engineering"),
    (("operations", "operaciones", "supply chain", "logistics", "logistica", "plant"), "operations"),
    (("legal", "compliance", "juridico", "regulatory", "privacy"), "legal"),
    (("human resources", "recursos humanos", "people", "talent", "hr"), "hr"),
    (("support", "soporte", "customer success", "service", "servicio"), "support"),
    (("marketing", "communications", "comunicacion", "brand"), "communications"),
)

_SPACE_RE = re.compile(r"\s+")
_LOCAL_CLEAN_RE = re.compile(r"[^a-z0-9]+")


@dataclass(frozen=True)
class RoleClassification:
    """Normalized role metadata inferred from title or mailbox local part."""

    normalized_role: str | None
    department: str
    seniority_level: str
    is_role_based: bool


def classify_role(
    role_title: str | None = None,
    *,
    email_local_part: str | None = None,
    contact_type: str = "email",
) -> RoleClassification:
    """Normalize US/Mexico corporate titles and identify role-based corporate channels."""
    clean_title = _SPACE_RE.sub(" ", fold_ascii(role_title or "")).strip()
    local_token = _LOCAL_CLEAN_RE.split((email_local_part or "").strip().lower())[0]

    if local_token and local_token in _ROLE_MAILBOX_PREFIXES:
        role_label, dept = _ROLE_MAILBOX_PREFIXES[local_token]
        return RoleClassification(
            normalized_role=role_label,
            department=dept,
            seniority_level="corporate_desk",
            is_role_based=True,
        )

    if clean_title:
        seniority = "individual"
        dept = "general"
        for tokens, matched_seniority, matched_dept in _SENIORITY_RULES:
            if any(tok in clean_title for tok in tokens):
                seniority = matched_seniority
                dept = matched_dept
                break

        for dept_tokens, dept_name in _DEPARTMENT_HINTS:
            if any(tok in clean_title for tok in dept_tokens):
                dept = dept_name
                break

        is_desk = seniority == "individual" and any(
            k in clean_title
            for k in (
                "desk",
                "general inquiry",
                "general contact",
                "general mailbox",
                "office",
                "inquiry",
                "support",
                "ventas",
                "contacto",
            )
        )
        if is_desk and seniority == "individual":
            seniority = "corporate_desk"

        normalized = " ".join(w.upper() if w in {"ceo", "cfo", "cto", "coo", "cio", "cro", "vp", "hr"} else w.capitalize() for w in clean_title.split())
        return RoleClassification(
            normalized_role=normalized,
            department=dept,
            seniority_level=seniority,
            is_role_based=is_desk,
        )

    if contact_type == "phone":
        return RoleClassification(
            normalized_role="Main Business Line",
            department="general",
            seniority_level="corporate_desk",
            is_role_based=True,
        )

    return RoleClassification(
        normalized_role=None,
        department="general",
        seniority_level="individual",
        is_role_based=False,
    )
