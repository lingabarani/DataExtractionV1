"""Query template registry covering all 15 B2B intelligence categories for USA and Mexico."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from packages.agents.stage_2_enrichment.schemas import QueryCategoryLiteral


@dataclass(frozen=True)
class QueryTemplate:
    """Reusable SearXNG query template with country, language, domain, and industry guards."""

    template_key: str
    category: QueryCategoryLiteral
    country_scope: Literal["ALL", "US", "MX"]
    language: Literal["en", "es"]
    pattern: str
    base_priority: int
    requires_domain: bool = False
    is_exact_name: bool = True
    industry_tags: tuple[str, ...] = ()


QUERY_TEMPLATE_REGISTRY: tuple[QueryTemplate, ...] = (
    # 1. Company profile
    QueryTemplate(
        template_key="prof_en_domain",
        category="company_profile",
        country_scope="ALL",
        language="en",
        pattern='site:{domain} "{company_name}" (about OR "who we are" OR overview)',
        base_priority=1,
        requires_domain=True,
    ),
    QueryTemplate(
        template_key="prof_en_exact",
        category="company_profile",
        country_scope="ALL",
        language="en",
        pattern='"{company_name}" {location_en} company profile about',
        base_priority=2,
    ),
    QueryTemplate(
        template_key="prof_mx_es",
        category="company_profile",
        country_scope="MX",
        language="es",
        pattern='"{company_name}" {location_es} empresa "quienes somos" perfil',
        base_priority=1,
    ),
    # 2. Products
    QueryTemplate(
        template_key="prod_en_domain",
        category="products",
        country_scope="ALL",
        language="en",
        pattern='site:{domain} (products OR solutions OR catalog)',
        base_priority=2,
        requires_domain=True,
    ),
    QueryTemplate(
        template_key="prod_en_exact",
        category="products",
        country_scope="ALL",
        language="en",
        pattern='"{company_name}" {location_en} products catalog',
        base_priority=4,
    ),
    QueryTemplate(
        template_key="prod_mx_es",
        category="products",
        country_scope="MX",
        language="es",
        pattern='"{company_name}" {location_es} productos catalogo',
        base_priority=3,
    ),
    # 3. Services
    QueryTemplate(
        template_key="svc_en_domain",
        category="services",
        country_scope="ALL",
        language="en",
        pattern='site:{domain} (services OR capabilities OR offerings)',
        base_priority=2,
        requires_domain=True,
    ),
    QueryTemplate(
        template_key="svc_en_exact",
        category="services",
        country_scope="ALL",
        language="en",
        pattern='"{company_name}" {location_en} services',
        base_priority=4,
    ),
    QueryTemplate(
        template_key="svc_mx_es",
        category="services",
        country_scope="MX",
        language="es",
        pattern='"{company_name}" {location_es} servicios',
        base_priority=3,
    ),
    # 4. Contact details
    QueryTemplate(
        template_key="cnt_en_domain",
        category="contact_details",
        country_scope="ALL",
        language="en",
        pattern='site:{domain} (contact OR "contact us" OR email OR phone)',
        base_priority=2,
        requires_domain=True,
    ),
    QueryTemplate(
        template_key="cnt_en_exact",
        category="contact_details",
        country_scope="ALL",
        language="en",
        pattern='"{company_name}" {location_en} contact email phone',
        base_priority=3,
    ),
    QueryTemplate(
        template_key="cnt_mx_es",
        category="contact_details",
        country_scope="MX",
        language="es",
        pattern='"{company_name}" {location_es} contacto correo telefono',
        base_priority=2,
    ),
    # 5. Leadership
    QueryTemplate(
        template_key="lead_en_exact",
        category="leadership",
        country_scope="ALL",
        language="en",
        pattern='"{company_name}" (CEO OR founder OR president OR executive OR leadership)',
        base_priority=3,
    ),
    QueryTemplate(
        template_key="lead_en_domain",
        category="leadership",
        country_scope="ALL",
        language="en",
        pattern='site:{domain} (leadership OR team OR executives OR management)',
        base_priority=3,
        requires_domain=True,
    ),
    QueryTemplate(
        template_key="lead_mx_es",
        category="leadership",
        country_scope="MX",
        language="es",
        pattern='"{company_name}" {location_es} (director OR fundador OR "director general" OR directivos)',
        base_priority=3,
    ),
    # 6. Locations
    QueryTemplate(
        template_key="loc_en_exact",
        category="locations",
        country_scope="ALL",
        language="en",
        pattern='"{company_name}" {location_en} (headquarters OR offices OR branches OR locations)',
        base_priority=5,
    ),
    QueryTemplate(
        template_key="loc_mx_es",
        category="locations",
        country_scope="MX",
        language="es",
        pattern='"{company_name}" {location_es} (sucursales OR oficinas OR matriz OR ubicaciones)',
        base_priority=5,
    ),
    # 7. Industry (tailored + general)
    QueryTemplate(
        template_key="ind_health_us",
        category="industry",
        country_scope="US",
        language="en",
        pattern='"{company_name}" {location_en} (healthcare OR medical OR clinical OR patient)',
        base_priority=5,
        industry_tags=("healthcare",),
    ),
    QueryTemplate(
        template_key="ind_mfg_us",
        category="industry",
        country_scope="US",
        language="en",
        pattern='"{company_name}" {location_en} (manufacturing OR industrial OR plant OR production)',
        base_priority=5,
        industry_tags=("manufacturing",),
    ),
    QueryTemplate(
        template_key="ind_it_us",
        category="industry",
        country_scope="US",
        language="en",
        pattern='"{company_name}" {location_en} (software OR cloud OR SaaS OR IT services)',
        base_priority=5,
        industry_tags=("it",),
    ),
    QueryTemplate(
        template_key="ind_gen_en",
        category="industry",
        country_scope="ALL",
        language="en",
        pattern='"{company_name}" "{category_term}" {location_en} industry',
        base_priority=6,
    ),
    QueryTemplate(
        template_key="ind_mx_es",
        category="industry",
        country_scope="MX",
        language="es",
        pattern='"{company_name}" "{category_term}" {location_es} industria sector',
        base_priority=6,
    ),
    # 8. Technologies
    QueryTemplate(
        template_key="tech_it_domain",
        category="technologies",
        country_scope="ALL",
        language="en",
        pattern='site:{domain} (API OR cloud OR platform OR integrations OR GitHub)',
        base_priority=4,
        requires_domain=True,
        industry_tags=("it",),
    ),
    QueryTemplate(
        template_key="tech_mfg_en",
        category="technologies",
        country_scope="ALL",
        language="en",
        pattern='"{company_name}" (ERP OR CNC OR automation OR robotics OR CAD)',
        base_priority=7,
        industry_tags=("manufacturing",),
    ),
    QueryTemplate(
        template_key="tech_health_en",
        category="technologies",
        country_scope="ALL",
        language="en",
        pattern='"{company_name}" (EHR OR telehealth OR HL7 OR "medical technology")',
        base_priority=7,
        industry_tags=("healthcare",),
    ),
    QueryTemplate(
        template_key="tech_gen_en",
        category="technologies",
        country_scope="ALL",
        language="en",
        pattern='"{company_name}" (technology OR software OR platform)',
        base_priority=8,
    ),
    QueryTemplate(
        template_key="tech_mx_es",
        category="technologies",
        country_scope="MX",
        language="es",
        pattern='"{company_name}" (tecnologia OR software OR plataforma)',
        base_priority=8,
    ),
    # 9. Social media
    QueryTemplate(
        template_key="soc_en_linkedin",
        category="social_media",
        country_scope="ALL",
        language="en",
        pattern='"{company_name}" {location_en} (site:linkedin.com/company OR LinkedIn)',
        base_priority=6,
    ),
    QueryTemplate(
        template_key="soc_mx_es",
        category="social_media",
        country_scope="MX",
        language="es",
        pattern='"{company_name}" {location_es} (LinkedIn OR Facebook OR Instagram)',
        base_priority=6,
    ),
    # 10. Registration
    QueryTemplate(
        template_key="reg_us_en",
        category="registration",
        country_scope="US",
        language="en",
        pattern='"{company_name}" {state_name_or_code} ("Secretary of State" OR BBB OR EIN OR "business registration")',
        base_priority=4,
    ),
    QueryTemplate(
        template_key="reg_mx_es",
        category="registration",
        country_scope="MX",
        language="es",
        pattern='"{company_name}" {location_es} (RFC OR SIEM OR "Registro Publico" OR "razon social")',
        base_priority=4,
    ),
    # 11. Certifications
    QueryTemplate(
        template_key="cert_health_us",
        category="certifications",
        country_scope="US",
        language="en",
        pattern='"{company_name}" (HIPAA OR Joint Commission OR accredited OR CMS)',
        base_priority=5,
        industry_tags=("healthcare",),
    ),
    QueryTemplate(
        template_key="cert_mfg_en",
        category="certifications",
        country_scope="ALL",
        language="en",
        pattern='"{company_name}" ("ISO 9001" OR "ISO 14001" OR IATF OR OSHA OR certified)',
        base_priority=5,
        industry_tags=("manufacturing",),
    ),
    QueryTemplate(
        template_key="cert_it_en",
        category="certifications",
        country_scope="ALL",
        language="en",
        pattern='"{company_name}" ("SOC 2" OR "ISO 27001" OR GDPR OR compliance)',
        base_priority=5,
        industry_tags=("it",),
    ),
    QueryTemplate(
        template_key="cert_gen_en",
        category="certifications",
        country_scope="ALL",
        language="en",
        pattern='"{company_name}" (certification OR accredited OR license)',
        base_priority=9,
    ),
    QueryTemplate(
        template_key="cert_mx_es",
        category="certifications",
        country_scope="MX",
        language="es",
        pattern='"{company_name}" (certificacion OR ISO OR NOM OR COFEPRIS)',
        base_priority=7,
    ),
    # 12. Partnerships
    QueryTemplate(
        template_key="part_en_exact",
        category="partnerships",
        country_scope="ALL",
        language="en",
        pattern='"{company_name}" (partner OR partnership OR alliance OR distributor)',
        base_priority=9,
    ),
    QueryTemplate(
        template_key="part_mx_es",
        category="partnerships",
        country_scope="MX",
        language="es",
        pattern='"{company_name}" (alianza OR socio OR distribuidor OR convenio)',
        base_priority=9,
    ),
    # 13. News
    QueryTemplate(
        template_key="news_en_exact",
        category="news",
        country_scope="ALL",
        language="en",
        pattern='"{company_name}" {location_en} (news OR "press release" OR announcement)',
        base_priority=10,
    ),
    QueryTemplate(
        template_key="news_mx_es",
        category="news",
        country_scope="MX",
        language="es",
        pattern='"{company_name}" {location_es} (noticias OR comunicado OR prensa)',
        base_priority=10,
    ),
    # 14. Recruitment
    QueryTemplate(
        template_key="rec_en_exact",
        category="recruitment",
        country_scope="ALL",
        language="en",
        pattern='"{company_name}" {location_en} (careers OR jobs OR hiring)',
        base_priority=11,
    ),
    QueryTemplate(
        template_key="rec_mx_es",
        category="recruitment",
        country_scope="MX",
        language="es",
        pattern='"{company_name}" {location_es} (vacantes OR empleo OR bolsa de trabajo)',
        base_priority=11,
    ),
    # 15. Financial information
    QueryTemplate(
        template_key="fin_en_exact",
        category="financial_information",
        country_scope="ALL",
        language="en",
        pattern='"{company_name}" (revenue OR funding OR investors OR annual report)',
        base_priority=12,
    ),
    QueryTemplate(
        template_key="fin_mx_es",
        category="financial_information",
        country_scope="MX",
        language="es",
        pattern='"{company_name}" (ingresos OR financiamiento OR inversionistas OR facturacion)',
        base_priority=12,
    ),
)
