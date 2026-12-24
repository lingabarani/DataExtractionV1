"""
DataExtraction — Hybrid Country-Aware Taxonomy Reference Loader
================================================================
Idempotently seeds versioned hierarchical NAICS US (2022) and SCIAN México (2023)
reference datasets (sectors -> subsectors -> national codes), multilingual
canonical categories, and configurable cross-taxonomy mappings into `master_dataextraction`
(Migration 036).
"""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional, Tuple

from packages.infrastructure.config_manager import config_manager
from packages.infrastructure.structured_logger import get_structured_logger

logger = get_structured_logger("dataextraction.taxonomy_loader")

_CANONICAL_CATEGORIES: Tuple[Tuple[str, Optional[str], str, str, List[str]], ...] = (
    ("cat_ag", None, "Agriculture, Forestry & Fishing", "Agricultura, Silvicultura y Pesca", ["agriculture", "farming", "agro"]),
    ("cat_const", None, "Construction & Engineering", "Construcción e Ingeniería", ["construction", "contractors", "construccion"]),
    ("cat_mfg", None, "Manufacturing", "Manufactura e Industria", ["manufacturing", "industrial", "fabrica"]),
    ("cat_mfg_cnc", "cat_mfg", "Precision Machining & Machine Shops", "Maquinado de Precisión", ["cnc", "machine shop", "maquinado"]),
    ("cat_mfg_auto", "cat_mfg", "Automotive & Aerospace Parts", "Autopartes y Aeroespacial", ["automotive", "aerospace", "autopartes"]),
    ("cat_wholesale", None, "Wholesale Trade & Distribution", "Comercio al por Mayor", ["wholesale", "distributor", "mayorista"]),
    ("cat_retail", None, "Retail Trade & E-Commerce", "Comercio al por Menor", ["retail", "ecommerce", "minorista"]),
    ("cat_logistics", None, "Freight & Logistics", "Transporte y Logística", ["freight", "logistics", "autotransporte", "logistica"]),
    ("cat_tech", None, "Technology & Software", "Tecnología y Software", ["tech", "it", "software"]),
    ("cat_tech_sw", "cat_tech", "Software & IT Services", "Software y Servicios de TI", ["saas", "cloud", "sistemas", "custom software"]),
    ("cat_tech_pub", "cat_tech", "Software Publishers & Platforms", "Editores de Software y Plataformas", ["software publisher", "saas platform"]),
    ("cat_fin", None, "Financial, Banking & Advisory", "Servicios Financieros y Consultoría", ["consulting", "fintech", "advisory", "bank"]),
    ("cat_fin_bank", "cat_fin", "Commercial Banking & Credit", "Banca Comercial y Crédito", ["bank", "credit union", "fdic", "ncua"]),
    ("cat_prof", None, "Professional & Technical Services", "Servicios Profesionales y Técnicos", ["engineering", "legal", "accounting", "consultoria"]),
    ("cat_health", None, "Healthcare & Clinical Services", "Salud y Servicios Clínicos", ["healthcare", "salud", "medical"]),
    ("cat_health_phys", "cat_health", "Physicians & Clinics", "Médicos y Clínicas", ["clinic", "clinica", "physician", "medico"]),
    ("cat_health_dent", "cat_health", "Dental Offices", "Consultorios Dentales", ["dentist", "dental", "odontologia"]),
    ("cat_health_lab", "cat_health", "Medical & Diagnostic Laboratories", "Laboratorios Médicos", ["diagnostic lab", "laboratorio clinico"]),
    ("cat_health_hosp", "cat_health", "Hospitals & Inpatient Care", "Hospitales", ["hospital", "medical center"]),
    ("cat_hosp", None, "Hospitality & Food Services", "Hotelería y Alimentos", ["restaurant", "hotel", "restaurante"]),
)

# (standard_code, version_label, code, title_en, title_es, hierarchy_level, parent_code)
_OFFICIAL_CODES: Tuple[Tuple[str, str, str, str, str, int, Optional[str]], ...] = (
    # NAICS US 2022 Hierarchy (Level 1 Sector -> Level 2 Subsector -> Level 3 National)
    ("NAICS_US", "2022", "11", "Agriculture, Forestry, Fishing and Hunting", "Agricultura, ganadería, aprovechamiento forestal, pesca y caza", 1, None),
    ("NAICS_US", "2022", "23", "Construction", "Construcción", 1, None),
    ("NAICS_US", "2022", "31-33", "Manufacturing", "Industrias manufactureras", 1, None),
    ("NAICS_US", "2022", "332", "Fabricated Metal Product Manufacturing", "Fabricación de productos metálicos", 2, "31-33"),
    ("NAICS_US", "2022", "332710", "Machine Shops", "Talleres de maquinado", 3, "332"),
    ("NAICS_US", "2022", "336390", "Other Motor Vehicle Parts Manufacturing", "Fabricación de otras partes para vehículos automotores", 3, "31-33"),
    ("NAICS_US", "2022", "42", "Wholesale Trade", "Comercio al por mayor", 1, None),
    ("NAICS_US", "2022", "44-45", "Retail Trade", "Comercio al por menor", 1, None),
    ("NAICS_US", "2022", "48-49", "Transportation and Warehousing", "Transportes, correos y almacenamiento", 1, None),
    ("NAICS_US", "2022", "484", "Truck Transportation", "Autotransporte de carga", 2, "48-49"),
    ("NAICS_US", "2022", "484110", "General Freight Trucking, Local", "Autotransporte local de carga general", 3, "484"),
    ("NAICS_US", "2022", "51", "Information", "Información en medios masivos", 1, None),
    ("NAICS_US", "2022", "513210", "Software Publishers", "Editores de software", 3, "51"),
    ("NAICS_US", "2022", "52", "Finance and Insurance", "Servicios financieros y de seguros", 1, None),
    ("NAICS_US", "2022", "522110", "Commercial Banking", "Banca múltiple", 3, "52"),
    ("NAICS_US", "2022", "54", "Professional, Scientific, and Technical Services", "Servicios profesionales, científicos y técnicos", 1, None),
    ("NAICS_US", "2022", "5415", "Computer Systems Design and Related Services", "Servicios de diseño de sistemas de cómputo", 2, "54"),
    ("NAICS_US", "2022", "541511", "Custom Computer Programming Services", "Servicios de programación personalizada", 3, "5415"),
    ("NAICS_US", "2022", "541611", "Administrative Management Consulting", "Consultoría en administración", 3, "54"),
    ("NAICS_US", "2022", "62", "Health Care and Social Assistance", "Servicios de salud y de asistencia social", 1, None),
    ("NAICS_US", "2022", "621", "Ambulatory Health Care Services", "Servicios médicos de consulta externa", 2, "62"),
    ("NAICS_US", "2022", "621111", "Offices of Physicians", "Consultorios médicos", 3, "621"),
    ("NAICS_US", "2022", "621210", "Offices of Dentists", "Consultorios dentales", 3, "621"),
    ("NAICS_US", "2022", "621511", "Medical Laboratories", "Laboratorios médicos", 3, "621"),
    ("NAICS_US", "2022", "621610", "Home Health Care Services", "Servicios de enfermería a domicilio", 3, "621"),
    ("NAICS_US", "2022", "622110", "General Medical and Surgical Hospitals", "Hospitales generales", 3, "62"),
    ("NAICS_US", "2022", "72", "Accommodation and Food Services", "Servicios de alojamiento temporal y de preparación de alimentos", 1, None),

    # SCIAN México 2023 Hierarchy
    ("SCIAN_MX", "2023", "11", "Agriculture, forestry, fishing and hunting", "Agricultura, cría y explotación de animales, aprovechamiento forestal, pesca y caza", 1, None),
    ("SCIAN_MX", "2023", "23", "Construction", "Construcción", 1, None),
    ("SCIAN_MX", "2023", "31-33", "Manufacturing industries", "Industrias manufactureras", 1, None),
    ("SCIAN_MX", "2023", "332", "Fabricated metal product manufacturing", "Fabricación de productos metálicos", 2, "31-33"),
    ("SCIAN_MX", "2023", "332710", "Machining of metal parts", "Maquinado de piezas metálicas para maquinaria y equipo", 3, "332"),
    ("SCIAN_MX", "2023", "336390", "Other motor vehicle parts manufacturing", "Fabricación de otras partes para vehículos automotrices", 3, "31-33"),
    ("SCIAN_MX", "2023", "43", "Wholesale trade", "Comercio al por mayor", 1, None),
    ("SCIAN_MX", "2023", "46", "Retail trade", "Comercio al por menor", 1, None),
    ("SCIAN_MX", "2023", "48-49", "Transportation, postal and warehousing", "Transportes, correos y almacenamiento", 1, None),
    ("SCIAN_MX", "2023", "484", "Truck transportation", "Autotransporte de carga", 2, "48-49"),
    ("SCIAN_MX", "2023", "484111", "Local general freight trucking", "Autotransporte local de carga general", 3, "484"),
    ("SCIAN_MX", "2023", "51", "Information in mass media", "Información en medios masivos", 1, None),
    ("SCIAN_MX", "2023", "511210", "Software publishers", "Edición de software y edición de software integrada con la reproducción", 3, "51"),
    ("SCIAN_MX", "2023", "52", "Financial and insurance services", "Servicios financieros y de seguros", 1, None),
    ("SCIAN_MX", "2023", "522110", "Multiple banking", "Banca múltiple", 3, "52"),
    ("SCIAN_MX", "2023", "54", "Professional, scientific and technical services", "Servicios profesionales, científicos y técnicos", 1, None),
    ("SCIAN_MX", "2023", "541510", "Computer systems design services", "Servicios de diseño de sistemas de cómputo y relacionados", 3, "54"),
    ("SCIAN_MX", "2023", "541610", "Management consulting services", "Servicios de consultoría en administración", 3, "54"),
    ("SCIAN_MX", "2023", "62", "Health care and social assistance", "Servicios de salud y de asistencia social", 1, None),
    ("SCIAN_MX", "2023", "621", "Outpatient medical services", "Servicios médicos de consulta externa y servicios relacionados", 2, "62"),
    ("SCIAN_MX", "2023", "621111", "Offices of general physicians (private)", "Consultorios de medicina general del sector privado", 3, "621"),
    ("SCIAN_MX", "2023", "621211", "Offices of dentists (private)", "Consultorios dentales del sector privado", 3, "621"),
    ("SCIAN_MX", "2023", "621511", "Medical and diagnostic laboratories (private)", "Laboratorios médicos y de diagnóstico del sector privado", 3, "621"),
    ("SCIAN_MX", "2023", "622110", "General hospitals (private)", "Hospitales generales del sector privado", 3, "62"),
    ("SCIAN_MX", "2023", "72", "Temporary accommodation and food services", "Servicios de alojamiento temporal y de preparación de alimentos y bebidas", 1, None),
)

_CROSSWALKS: Tuple[Tuple[str, str, str, str, str, float], ...] = (
    ("cat_ag", "NAICS_US", "11", "2022", "exact", 0.99),
    ("cat_ag", "SCIAN_MX", "11", "2023", "exact", 0.99),
    ("cat_const", "NAICS_US", "23", "2022", "exact", 0.99),
    ("cat_const", "SCIAN_MX", "23", "2023", "exact", 0.99),
    ("cat_mfg_cnc", "NAICS_US", "332710", "2022", "exact", 0.97),
    ("cat_mfg_cnc", "SCIAN_MX", "332710", "2023", "exact", 0.97),
    ("cat_mfg_auto", "NAICS_US", "336390", "2022", "exact", 0.96),
    ("cat_mfg_auto", "SCIAN_MX", "336390", "2023", "exact", 0.96),
    ("cat_wholesale", "NAICS_US", "42", "2022", "exact", 0.98),
    ("cat_wholesale", "SCIAN_MX", "43", "2023", "exact", 0.98),
    ("cat_retail", "NAICS_US", "44-45", "2022", "exact", 0.98),
    ("cat_retail", "SCIAN_MX", "46", "2023", "exact", 0.98),
    ("cat_logistics", "NAICS_US", "484110", "2022", "exact", 0.95),
    ("cat_logistics", "SCIAN_MX", "484111", "2023", "exact", 0.95),
    ("cat_tech_pub", "NAICS_US", "513210", "2022", "exact", 0.96),
    ("cat_tech_pub", "SCIAN_MX", "511210", "2023", "exact", 0.95),
    ("cat_tech_sw", "NAICS_US", "541511", "2022", "exact", 0.96),
    ("cat_tech_sw", "SCIAN_MX", "541510", "2023", "exact", 0.95),
    ("cat_fin_bank", "NAICS_US", "522110", "2022", "exact", 0.97),
    ("cat_fin_bank", "SCIAN_MX", "522110", "2023", "exact", 0.97),
    ("cat_prof", "NAICS_US", "541611", "2022", "exact", 0.94),
    ("cat_prof", "SCIAN_MX", "541610", "2023", "exact", 0.94),
    ("cat_health_phys", "NAICS_US", "621111", "2022", "exact", 0.96),
    ("cat_health_phys", "SCIAN_MX", "621111", "2023", "broader", 0.92),
    ("cat_health_dent", "NAICS_US", "621210", "2022", "exact", 0.98),
    ("cat_health_dent", "SCIAN_MX", "621211", "2023", "exact", 0.98),
    ("cat_health_lab", "NAICS_US", "621511", "2022", "exact", 0.96),
    ("cat_health_lab", "SCIAN_MX", "621511", "2023", "exact", 0.96),
    ("cat_health_hosp", "NAICS_US", "622110", "2022", "exact", 0.98),
    ("cat_health_hosp", "SCIAN_MX", "622110", "2023", "exact", 0.98),
    ("cat_hosp", "NAICS_US", "72", "2022", "exact", 0.98),
    ("cat_hosp", "SCIAN_MX", "72", "2023", "exact", 0.98),
)


def seed_hybrid_taxonomy_reference(conn: Any) -> Dict[str, int]:
    """Seed versioned hierarchical NAICS US, SCIAN México, canonical categories, and crosswalks."""
    cfg = config_manager.get_taxonomy_config()
    naics_ver = cfg["default_naics_version"]
    scian_ver = cfg["default_scian_version"]

    with conn.cursor() as cur:
        version_ids: Dict[Tuple[str, str], str] = {}
        for std, ver, ref in (
            ("NAICS_US", naics_ver, "US Census Bureau NAICS-2022"),
            ("SCIAN_MX", scian_ver, "INEGI SCIAN México 2023"),
        ):
            cur.execute(
                """
                INSERT INTO master_dataextraction.taxonomy_versions (
                    standard_code, version_label, source_reference, is_current
                ) VALUES (%s, %s, %s, TRUE)
                ON CONFLICT (standard_code, version_label) DO UPDATE
                SET source_reference = EXCLUDED.source_reference
                RETURNING id::text
                """,
                (std, ver, ref),
            )
            version_ids[(std, ver)] = cur.fetchone()[0]

        for cat_id, parent_id, name_en, name_es, syns in _CANONICAL_CATEGORIES:
            cur.execute(
                """
                INSERT INTO master_dataextraction.canonical_business_categories (
                    category_id, parent_category_id, name_en, name_es, synonyms_json
                ) VALUES (%s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (category_id) DO UPDATE
                SET parent_category_id = EXCLUDED.parent_category_id,
                    name_en = EXCLUDED.name_en,
                    name_es = EXCLUDED.name_es,
                    synonyms_json = EXCLUDED.synonyms_json
                """,
                (cat_id, parent_id, name_en, name_es, json.dumps(syns)),
            )

        codes_seeded = 0
        for std, ver, code, title_en, title_es, level, parent_code in _OFFICIAL_CODES:
            vid = version_ids.get((std, ver))
            if not vid:
                continue
            cur.execute(
                """
                INSERT INTO master_dataextraction.taxonomy_official_codes (
                    version_id, standard_code, code, title_en, title_es,
                    hierarchy_level, parent_code
                ) VALUES (%s::uuid, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (version_id, code) DO UPDATE
                SET title_en = EXCLUDED.title_en,
                    title_es = EXCLUDED.title_es,
                    hierarchy_level = EXCLUDED.hierarchy_level,
                    parent_code = EXCLUDED.parent_code
                """,
                (vid, std, code, title_en, title_es, level, parent_code),
            )
            codes_seeded += 1

        maps_seeded = 0
        for cat_id, std, off_code, ver, mtype, conf in _CROSSWALKS:
            cur.execute(
                """
                INSERT INTO master_dataextraction.cross_taxonomy_mappings (
                    canonical_category_id, standard_code, official_code, version_label,
                    mapping_type, confidence
                ) VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (canonical_category_id, standard_code, official_code, version_label) DO UPDATE
                SET mapping_type = EXCLUDED.mapping_type,
                    confidence = EXCLUDED.confidence
                """,
                (cat_id, std, off_code, ver, mtype, conf),
            )
            maps_seeded += 1

    conn.commit()
    logger.bind(
        categories=len(_CANONICAL_CATEGORIES),
        codes=codes_seeded,
        crosswalks=maps_seeded,
    ).info("Seeded hierarchical hybrid taxonomy reference")
    return {
        "canonical_categories": len(_CANONICAL_CATEGORIES),
        "official_codes": codes_seeded,
        "crosswalks": maps_seeded,
    }


__all__ = ["seed_hybrid_taxonomy_reference"]
