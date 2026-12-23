# Stage 2 Phase 1 — Organization Input Loader & Dynamic SearXNG Query Generator

## Overview

Stage 2 Phase 1 consumes Stage 1 Google Maps discovered business records (`raw_extraction.gmaps_discovered_businesses`) and generates prioritized, country- and industry-tailored SearXNG search queries without launching the crawler yet.

## Components

1. **Organization Input Loader** (`packages/agents/stage_2_enrichment/input_loader.py` — `Stage2OrganizationInputLoader`):
   - Reads `organization_id`, `raw_observation_id`, `company_name`, `country`, `state`, `state_name`, `city`, `business_category`, `category_id`, `phone`, `website`, and `verified_domain`.
   - Supports batch iteration (`load_batch`, `iter_batches`), country/state/category filtering, `processing_status` filtering (`pending`, `completed`, `all`), and automatic skipping of organizations already enriched in `staging_extraction.enriched_company_observations`.
   - Filters non-company social/directory domains (e.g. `facebook.com`, `linkedin.com`) via `website_discovery._NON_COMPANY_DOMAINS` before setting `verified_domain`.

2. **Query Template Registry** (`packages/agents/stage_2_enrichment/query_templates.py` — `QUERY_TEMPLATE_REGISTRY`):
   - Covers all 15 required intelligence categories: `company_profile`, `products`, `services`, `contact_details`, `leadership`, `locations`, `industry`, `technologies`, `social_media`, `registration`, `certifications`, `partnerships`, `news`, `recruitment`, `financial_information`.
   - Supports US (`en`) and Mexico (`es` + `en`) country-specific templates, domain-targeted (`site:{domain}`) templates, exact company-name templates, and industry-tagged templates (`healthcare`, `manufacturing`, `it`).

3. **Query Prioritization Service** (`packages/agents/stage_2_enrichment/query_prioritizer.py` — `QueryPrioritizationService`):
   - Deduplicates whitespace-normalized queries per organization.
   - Orders by strategic priority, category order, and domain/exact-name specificity.
   - Enforces configurable `max_queries_per_org` caps.

4. **Dynamic Query Generator** (`packages/agents/stage_2_enrichment/query_generator.py` — `DynamicSearXNGQueryGenerator`):
   - Classifies each organization's industry segment (`detect_industry_segment`) to avoid emitting irrelevant industry-specific queries.
   - Emits `GeneratedSearXNGQuery` records containing `organization_id`, deterministic `query_id`, `query_category`, `query_text`, `priority`, `country`, `language`, and `execution_status="pending"`.
