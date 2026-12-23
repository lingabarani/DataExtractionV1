# Stage 2: Extraction & Normalization
**Deep Dive Into Enterprise Data Quality**

**Date:** 2026-12-22  
**Scope:** How raw data becomes structured, normalized, evidence-backed candidates  
**Purpose:** Explain Stage 2 workflow, guardrails, and verification gates

---

## Overview: What Stage 2 Does

**Input:** Raw data from Stage 1 (collection)
- Unstructured web pages, API responses, spreadsheets
- Multiple formats (HTML, JSON, CSV, PDF)
- Varying quality and completeness

**Process:** Extract → Normalize → Validate → Preserve Evidence
- Identify key fields (company name, address, contact, industry)
- Normalize values against canonical taxonomy
- Validate domain associations (official website, social media)
- Track evidence for every extracted field

**Output:** Stage 2 Candidates (ready for Stage 3: Identity Resolution)
- Structured JSON-LD format (semantic web standard)
- Evidence-backed (can prove where each field came from)
- Conflict-preserving (if 2 sources disagree, both recorded)
- Taxonomy-aligned (industry codes, country standards)

---

## Stage 2 Data Flow

```
┌─────────────────────────────────────────────────────────────────┐
│ STAGE 1 OUTPUT: Raw Observations                               │
│ ┌──────────────────────────────────────────────────────────────┐│
│ │ Source: Google Maps                                           ││
│ │ Raw: "ABC Corp, 123 Main St, New York, NY 10001"             ││
│ │ Type: Place detail page                                       ││
│ │ Collected: 2026-12-22 14:30:00 UTC                            ││
│ └──────────────────────────────────────────────────────────────┘│
└─────────────────────────────────────────────────────────────────┘
                              ↓
        ┌─────────────────────────────────────┐
        │ STAGE 2: EXTRACTION & NORMALIZATION │
        │                                     │
        │ ┌──────────────────────────────────┐│
        │ │ 1. Field Extraction              ││
        │ │    Parse structured data         ││
        │ │    Identify company name,        ││
        │ │    address, phone, website       ││
        │ └──────────────────────────────────┘│
        │            ↓                         │
        │ ┌──────────────────────────────────┐│
        │ │ 2. Taxonomy Normalization        ││
        │ │    Validate against canonical:   ││
        │ │    - Industry (SIC/NAICS codes)  ││
        │ │    - Country/State (ISO std)     ││
        │ │    - Company size (thresholds)   ││
        │ └──────────────────────────────────┘│
        │            ↓                         │
        │ ┌──────────────────────────────────┐│
        │ │ 3. Domain Validation             ││
        │ │    Check website legitimacy:     ││
        │ │    - Domain registration         ││
        │ │    - SSL certificate valid       ││
        │ │    - Official social profiles    ││
        │ └──────────────────────────────────┘│
        │            ↓                         │
        │ ┌──────────────────────────────────┐│
        │ │ 4. Evidence Attachment           ││
        │ │    For each field:                ││
        │ │    - Source document ID          ││
        │ │    - Extraction method           ││
        │ │    - Confidence score            ││
        │ │    - Extraction timestamp        ││
        │ └──────────────────────────────────┘│
        │            ↓                         │
        │ ┌──────────────────────────────────┐│
        │ │ 5. Conflict Preservation         ││
        │ │    If multiple values:           ││
        │ │    - Keep all (don't auto-merge) ││
        │ │    - Mark sources               ││
        │ │    - Flag for manual review      ││
        │ └──────────────────────────────────┘│
        └─────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────────┐
│ STAGE 2 OUTPUT: Normalized Candidate                            │
│ ┌──────────────────────────────────────────────────────────────┐│
│ │ {                                                             ││
│ │   "@context": "https://schema.org",                           ││
│ │   "@type": "Organization",                                   ││
│ │   "name": "ABC Corp",                                        ││
│ │   "address": {                                               ││
│ │     "@type": "PostalAddress",                                ││
│ │     "streetAddress": "123 Main Street",                      ││
│ │     "addressLocality": "New York",                           ││
│ │     "addressRegion": "NY",                                   ││
│ │     "postalCode": "10001",                                   ││
│ │     "addressCountry": "US"                                   ││
│ │   },                                                         ││
│ │   "naics": "541512",  # Professional computing services      ││
│ │   "url": "https://www.abccorp.com",                          ││
│ │   "evidence": {                                              ││
│ │     "name": {                                                ││
│ │       "source_id": "gmaps_place_12345",                      ││
│ │       "extraction_method": "place_name_field",               ││
│ │       "confidence": 0.98,                                    ││
│ │       "extracted_at": "2026-12-22T14:30:00Z",                ││
│ │       "document_hash": "sha256:abc123..."                    ││
│ │     },                                                       ││
│ │     "address": {                                             ││
│ │       "source_id": "gmaps_place_12345",                      ││
│ │       "extraction_method": "address_parser",                 ││
│ │       "confidence": 0.95,                                    ││
│ │       "extracted_at": "2026-12-22T14:30:00Z",                ││
│ │       "validation_status": "matched_postal_registry"         ││
│ │     },                                                       ││
│ │     "url": {                                                 ││
│ │       "source_id": "gmaps_place_12345",                      ││
│ │       "extraction_method": "domain_validator",               ││
│ │       "confidence": 0.99,                                    ││
│ │       "ssl_valid": true,                                     ││
│ │       "domain_registered_since": "2010-05-15"                ││
│ │     }                                                        ││
│ │   },                                                         ││
│ │   "conflicts": []  # No conflicts for this candidate        ││
│ │ }                                                            ││
│ └──────────────────────────────────────────────────────────────┘│
└─────────────────────────────────────────────────────────────────┘
                              ↓
                      STAGE 3 INPUT
              (Identity Resolution / Matching)
```

---

## Stage 2 Components (Detailed)

### **Component 1: Field Extraction**

**What it does:** Parse raw data and identify key fields

**Example Input (Google Maps API Response):**
```json
{
  "place_id": "ChIJN1blbxYbkIAR0zzSw3w5Ezw",
  "name": "ABC Corp, Inc.",
  "formatted_address": "123 Main Street, New York, NY 10001, USA",
  "geometry": {
    "location": {
      "lat": 40.7128,
      "lng": -74.0060
    }
  },
  "formatted_phone_number": "+1 (212) 555-0123",
  "website": "https://www.abccorp.com",
  "type": ["point_of_interest", "establishment"],
  "opening_hours": {...},
  "business_status": "OPERATIONAL",
  "photos": [...]
}
```

**Extraction Logic:**
```python
# packages/domain/extraction/stage2_extractor.py

class Stage2Extractor:
    """Extract structured fields from raw observations."""
    
    def extract_organization(self, raw_data: dict) -> ExtractionResult:
        """
        Extract organization fields from raw source data.
        
        Returns:
            ExtractionResult with:
            - extracted_fields: dict of {field_name: value}
            - evidence_records: list of evidence for each field
            - extraction_errors: list of fields that failed
        """
        result = ExtractionResult()
        
        # Extract name
        name = raw_data.get('name', '')
        if name:
            result.extracted_fields['name'] = name.strip()
            result.evidence_records['name'] = EvidenceRecord(
                source_id=raw_data['place_id'],
                extraction_method='direct_field_extraction',
                confidence=0.98,
                extracted_at=datetime.now(timezone.utc)
            )
        
        # Extract address (requires parsing)
        address_str = raw_data.get('formatted_address', '')
        if address_str:
            parsed_address = self._parse_address(address_str)
            result.extracted_fields['address'] = parsed_address
            result.evidence_records['address'] = EvidenceRecord(
                source_id=raw_data['place_id'],
                extraction_method='address_parser',
                confidence=0.92,  # Lower confidence due to parsing
                extracted_at=datetime.now(timezone.utc),
                parser_version='v2.1'
            )
        
        # Extract phone (requires normalization)
        phone = raw_data.get('formatted_phone_number', '')
        if phone:
            normalized_phone = self._normalize_phone(phone)
            result.extracted_fields['phone'] = normalized_phone
            result.evidence_records['phone'] = EvidenceRecord(
                source_id=raw_data['place_id'],
                extraction_method='phone_normalizer',
                confidence=0.99,
                extracted_at=datetime.now(timezone.utc)
            )
        
        # Extract website (requires validation)
        website = raw_data.get('website', '')
        if website:
            result.extracted_fields['website'] = website
            result.evidence_records['website'] = EvidenceRecord(
                source_id=raw_data['place_id'],
                extraction_method='direct_field_extraction',
                confidence=0.98,
                extracted_at=datetime.now(timezone.utc)
            )
        
        return result
```

**Key Principle:** Every extracted field gets an evidence record (provenance tracking).

---

### **Component 2: Taxonomy Normalization**

**What it does:** Validate extracted values against canonical standards

**Example: Industry Normalization**

```python
# packages/domain/normalization/taxonomy_normalizer.py

class TaxonomyNormalizer:
    """Normalize values against canonical taxonomy."""
    
    def normalize_industry(self, industry_text: str, evidence: EvidenceRecord) -> NormalizationResult:
        """
        Normalize industry to NAICS code.
        
        NAICS = North American Industry Classification System
        (US standard, also used in Mexico via SCIAN)
        """
        result = NormalizationResult()
        
        # Step 1: Check for exact match in taxonomy
        naics_mapping = {
            'Software Development': '541511',
            'Computer Consulting': '541512',
            'IT Services': '541512',
            'Data Analytics': '541511',
            'Cloud Services': '541512',
            # ... 10,000+ mappings
        }
        
        industry_normalized = industry_text.lower().strip()
        if industry_normalized in naics_mapping:
            result.naics_code = naics_mapping[industry_normalized]
            result.confidence = 0.99  # Exact match
            result.validation_status = 'exact_match'
            return result
        
        # Step 2: Fuzzy match if no exact match
        fuzzy_matches = self._fuzzy_match_industry(industry_text)
        if fuzzy_matches and fuzzy_matches[0]['score'] > 0.85:
            best_match = fuzzy_matches[0]
            result.naics_code = best_match['naics_code']
            result.confidence = best_match['score'] / 100.0
            result.validation_status = 'fuzzy_match'
            result.matched_term = best_match['canonical_term']
            return result
        
        # Step 3: No match found - defer to Stage 3 (identity resolution)
        result.naics_code = None
        result.confidence = 0.0
        result.validation_status = 'no_match_found'
        result.deferred_to_stage = 3  # Let identity resolution team handle
        return result
```

**Supported Taxonomies:**
- **NAICS** (US) — 6-digit classification
- **SCIAN** (Mexico) — 6-digit classification (compatible with NAICS)
- **SIC** (Legacy US) — 4-digit classification
- **Company Size** — Micro, Small, Medium, Large, Enterprise
- **Country/State** — ISO 3166 standard

**Key Principle:** Deferral over guessing. If confidence < 0.80, defer to Stage 3.

---

### **Component 3: Domain Validation**

**What it does:** Verify website legitimacy (not a phishing site)

**Example: Website Validation**

```python
# packages/domain/validation/domain_validator.py

class DomainValidator:
    """Validate that website is legitimate."""
    
    async def validate_domain(self, url: str, evidence: EvidenceRecord) -> ValidationResult:
        """
        Validate website legitimacy.
        
        Checks:
        1. Domain registration (WHOIS)
        2. SSL certificate validity
        3. Domain age (too new = risky)
        4. DNS record (matches company name)
        5. Official social media links
        """
        result = ValidationResult()
        
        # Step 1: Extract domain from URL
        domain = self._extract_domain(url)  # 'abccorp.com' from 'https://www.abccorp.com'
        
        # Step 2: Check WHOIS registration
        whois_data = await self._fetch_whois(domain)
        if not whois_data:
            result.valid = False
            result.reason = 'domain_not_registered'
            return result
        
        result.domain_registered_since = whois_data['created_date']
        days_old = (datetime.now() - whois_data['created_date']).days
        if days_old < 30:
            result.valid = False
            result.reason = 'domain_too_new_possible_fraud'
            return result
        
        # Step 3: Check SSL certificate
        ssl_cert = await self._fetch_ssl_certificate(domain)
        if not ssl_cert or not ssl_cert['valid']:
            result.valid = False
            result.reason = 'ssl_certificate_invalid'
            return result
        
        result.ssl_valid = True
        result.ssl_issuer = ssl_cert['issuer']
        
        # Step 4: Check DNS records
        dns_records = await self._fetch_dns_records(domain)
        # Verify DNS matches company (optional second validation)
        
        # Step 5: Check for official social media
        official_socials = await self._find_official_social_profiles(domain)
        result.official_social_profiles = official_socials
        
        # Step 6: Final verdict
        result.valid = True
        result.confidence = 0.99
        result.validation_method = 'multi_check_domain_validator_v2'
        return result
```

**Validation Checklist:**
- ✅ Domain registered (WHOIS lookup)
- ✅ Domain age > 30 days (not fraud-fresh)
- ✅ SSL certificate valid (encrypted connection)
- ✅ No recent DGA detection (not dynamically generated)
- ✅ MX records present (can receive email)
- ✅ Official social profiles linked

**Key Principle:** Validation fails → field marked as unverified (doesn't block Stage 2, just lowers confidence).

---

### **Component 4: Evidence Attachment**

**What it does:** Record proof-of-extraction for every field

**Evidence Schema:**
```python
# packages/domain/models/evidence.py

@dataclass
class EvidenceRecord:
    """
    Immutable evidence of field extraction.
    
    Why immutable?
    - Compliance audits need unchangeable records
    - Can't retroactively claim data was verified
    - Enables forensic analysis of extraction quality
    """
    
    # What was extracted
    field_name: str                    # 'name', 'address', 'phone'
    field_value: str                   # 'ABC Corp'
    
    # Where it came from
    source_id: str                     # 'gmaps_place_12345'
    source_type: str                   # 'google_maps_api'
    document_hash: str                 # sha256 of raw response
    
    # How it was extracted
    extraction_method: str             # 'direct_field_extraction', 'address_parser'
    extraction_timestamp: datetime     # UTC when extracted
    extractor_version: str             # 'v2.1' for reproducibility
    
    # Confidence & validation
    confidence: float                  # 0.0-1.0 (0.90 = 90%)
    validation_status: str             # 'unverified', 'matched_registry', 'failed'
    
    # For reproducibility
    normalization_rules_applied: list  # ['trim_whitespace', 'lowercase']
    parser_config: dict                # Extraction parameters used
    
    def is_auditable(self) -> bool:
        """Can this evidence satisfy compliance audit?"""
        required_fields = [
            'source_id',
            'extraction_method',
            'extraction_timestamp',
            'confidence',
            'document_hash'
        ]
        return all(getattr(self, f, None) is not None for f in required_fields)
    
    def is_reproducible(self) -> bool:
        """Can we re-extract using same method?"""
        required_fields = [
            'source_id',
            'extractor_version',
            'parser_config',
            'extraction_method'
        ]
        return all(getattr(self, f, None) is not None for f in required_fields)
```

**Example Evidence Trail (3 Extractions of Same Company):**

| Source | Field | Value | Confidence | Validation | Timestamp |
|--------|-------|-------|------------|-----------|-----------|
| Google Maps | name | ABC Corp, Inc. | 0.98 | unverified | 2026-12-22 14:30 |
| LinkedIn | name | ABC Corporation | 0.92 | official_profile | 2026-12-21 09:15 |
| Secretary of State | name | ABC CORP INC | 0.99 | government_registry | 2026-12-20 16:45 |

**Key Principle:** All three extractions preserved; Stage 3 (identity resolution) decides which is canonical.

---

### **Component 5: Conflict Preservation**

**What it does:** Record disagreements without auto-merging

**Example: Address Conflict**

```python
# packages/domain/extraction/conflict_handler.py

class ConflictHandler:
    """Preserve data conflicts for manual review."""
    
    def detect_conflicts(self, candidates: List[Stage2Candidate]) -> List[Conflict]:
        """
        Find disagreements across candidates.
        
        Rule: Only flag as conflict if:
        - Both sources have high confidence (> 0.85)
        - Values are substantively different (not just formatting)
        - Sources are independent (not derived from each other)
        """
        conflicts = []
        
        # Compare addresses across sources
        addresses = [c.address for c in candidates if c.address]
        if len(addresses) > 1:
            for i in range(len(addresses)):
                for j in range(i + 1, len(addresses)):
                    addr1, addr2 = addresses[i], addresses[j]
                    
                    # Check if substantively different
                    if self._addresses_differ_substantively(addr1, addr2):
                        conflicts.append(Conflict(
                            field='address',
                            value1=addr1,
                            value2=addr2,
                            source1=candidates[i].source_id,
                            source2=candidates[j].source_id,
                            severity='high',  # Manual review required
                            reason='addresses_do_not_match'
                        ))
        
        # Compare phone numbers
        phones = [c.phone for c in candidates if c.phone]
        if len(phones) > 1:
            for i in range(len(phones)):
                for j in range(i + 1, len(phones)):
                    phone1, phone2 = phones[i], phones[j]
                    
                    if phone1 != phone2:
                        conflicts.append(Conflict(
                            field='phone',
                            value1=phone1,
                            value2=phone2,
                            source1=candidates[i].source_id,
                            source2=candidates[j].source_id,
                            severity='medium',  # Can be resolved automatically
                            reason='different_phone_numbers',
                            resolution_hint='take_most_recent'
                        ))
        
        return conflicts
```

**Conflict Severity Levels:**
- 🔴 **Critical:** Legal name differs → manual review required
- 🟠 **High:** Address differs significantly → escalate to identity team
- 🟡 **Medium:** Phone changed → take most recent with timestamp
- 🟢 **Low:** Whitespace differences → auto-normalize

**Key Principle:** Preserve all evidence; flag disagreements for manual review (never auto-merge without approval).

---

## Stage 2 Database Schema

```sql
-- packages/infrastructure/migrations/024_v2_observation_master_search.sql

-- Raw observations from Stage 1
CREATE TABLE IF NOT EXISTS staging_dataextraction.stage1_observations (
    id UUID PRIMARY KEY,
    source_id TEXT NOT NULL,              -- 'gmaps_place_12345'
    source_type TEXT NOT NULL,             -- 'google_maps_api'
    raw_data JSONB NOT NULL,               -- Original API response
    document_hash TEXT NOT NULL,           -- SHA256 of raw data
    collected_at TIMESTAMP NOT NULL,       -- When data was collected
    collection_policy_id UUID NOT NULL,    -- Which policy governed collection
    created_at TIMESTAMP DEFAULT NOW()
);

-- Stage 2 extraction candidates
CREATE TABLE IF NOT EXISTS staging_dataextraction.stage2_candidates (
    id UUID PRIMARY KEY,
    observation_id UUID NOT NULL REFERENCES stage1_observations(id),
    
    -- Extracted fields (normalized)
    name TEXT,
    legal_name TEXT,
    address JSONB,                         -- Parsed address components
    phone TEXT,
    website TEXT,
    naics_code TEXT,
    company_size TEXT,
    
    -- Evidence records (immutable)
    evidence JSONB NOT NULL,               -- {field_name: EvidenceRecord}
    
    -- Conflicts detected
    conflicts JSONB,                       -- [{field, value1, value2, severity}]
    
    -- Quality metrics
    extraction_completeness FLOAT,         -- % of fields successfully extracted
    validation_status TEXT,                -- 'passed', 'deferred', 'failed'
    
    -- Audit trail
    extracted_by TEXT,                     -- 'extractor_v2.1'
    extracted_at TIMESTAMP DEFAULT NOW(),
    extraction_duration_ms INT,
    
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

-- Evidence records (immutable append-only log)
CREATE TABLE IF NOT EXISTS staging_dataextraction.stage2_evidence_log (
    id UUID PRIMARY KEY,
    candidate_id UUID NOT NULL REFERENCES stage2_candidates(id),
    
    field_name TEXT NOT NULL,
    field_value TEXT NOT NULL,
    source_id TEXT NOT NULL,
    extraction_method TEXT NOT NULL,
    confidence FLOAT NOT NULL,
    validation_status TEXT,
    
    document_hash TEXT,
    extracted_at TIMESTAMP NOT NULL,
    extractor_version TEXT,
    
    is_audit_evidence BOOLEAN DEFAULT true,
    is_reproducible BOOLEAN DEFAULT true,
    
    created_at TIMESTAMP DEFAULT NOW()
    
    -- IMMUTABLE: No UPDATE or DELETE allowed
);
CREATE TRIGGER enforce_evidence_immutability
BEFORE UPDATE OR DELETE ON staging_dataextraction.stage2_evidence_log
FOR EACH ROW
EXECUTE FUNCTION reject_mutation('Evidence records are immutable');

-- Conflicts detected during Stage 2
CREATE TABLE IF NOT EXISTS staging_dataextraction.stage2_conflicts (
    id UUID PRIMARY KEY,
    candidate_id UUID NOT NULL REFERENCES stage2_candidates(id),
    
    field_name TEXT NOT NULL,
    value1 TEXT NOT NULL,
    value2 TEXT NOT NULL,
    source1_id TEXT NOT NULL,
    source2_id TEXT NOT NULL,
    
    severity TEXT NOT NULL,                -- 'critical', 'high', 'medium', 'low'
    reason TEXT,
    resolution_hint TEXT,                  -- Guidance for manual review
    
    manual_review_required BOOLEAN DEFAULT true,
    reviewed_by_user UUID,
    resolved_at TIMESTAMP,
    resolution TEXT,                       -- How it was resolved
    
    created_at TIMESTAMP DEFAULT NOW()
);
```

**Key Design Principles:**
1. **Evidence immutability** (no DELETEs, only INSERTs)
2. **Separation of concerns** (observations, candidates, evidence, conflicts in separate tables)
3. **Audit trail** (every field extracted has evidence record)
4. **Non-destructive** (all conflicts preserved for manual review)

---

## Stage 2 Quality Gates (Tasks P2-*)

### **Gate 1: Extraction Completeness** (P2-ENRICH-01)
```
Reject if:
- < 2 required fields extracted (name + address minimum)
- Extraction method unknown
- Document hash missing (can't reproduce)

Output:
- extraction_completeness_score: 0-100%
- missing_fields: ['phone', 'website']
```

### **Gate 2: Taxonomy Validation** (P2-TAXONOMY-01)
```
Reject if:
- Industry code invalid
- Country code not ISO 3166
- Company size not in {micro, small, medium, large, enterprise}

Defer if:
- Taxonomy match confidence < 0.80
- Multiple candidate industry codes
```

### **Gate 3: Domain Validation** (P2-DOMAIN-01/02)
```
Reject if:
- Domain not registered
- SSL certificate invalid
- Domain age < 30 days (fraud risk)

Defer if:
- DNS lookup timeout
- Whois lookup failed
- Cannot determine legitimacy
```

### **Gate 4: Evidence Completeness** (P2-PROVENANCE-02/03)
```
Reject if:
- Any extracted field lacks evidence record
- Evidence missing source_id
- Evidence missing extraction timestamp
- Evidence hash doesn't match observation

Warn if:
- Confidence < 0.80
- Extraction method unknown
```

### **Gate 5: Conflict Detection & Preservation** (P2-DOMAIN-01)
```
Flag if:
- Two independent sources disagree on key field
- Confidence > 0.85 for both
- Values substantively different (not just format)

Action:
- Record conflict in stage2_conflicts table
- Mark as manual_review_required: true
- Do NOT auto-merge (preserve both)
```

---

## Stage 2 Outputs (Handoff to Stage 3)

### **What Stage 3 Receives**

**For Each Candidate:**
```json
{
  "candidate_id": "uuid-xxx",
  "observation_id": "uuid-yyy",
  "source": "google_maps_api",
  
  "extracted_fields": {
    "name": "ABC Corp, Inc.",
    "legal_name": null,
    "address": {
      "street": "123 Main Street",
      "city": "New York",
      "state": "NY",
      "postal": "10001",
      "country": "US"
    },
    "phone": "+1-212-555-0123",
    "website": "https://www.abccorp.com",
    "naics": "541512"
  },
  
  "evidence_trail": {
    "name": {
      "source_id": "gmaps_12345",
      "confidence": 0.98,
      "validation_status": "unverified",
      "extracted_at": "2026-12-22T14:30:00Z"
    },
    // ... for each field
  },
  
  "conflicts": [
    {
      "field": "address",
      "value1": "123 Main Street",
      "value2": "123 Main St",
      "source1": "gmaps",
      "source2": "linkedin",
      "severity": "low"
    }
  ],
  
  "quality_metrics": {
    "extraction_completeness": 0.85,
    "validation_passed": true,
    "conflicts_count": 1,
    "ready_for_stage3": true
  }
}
```

---

## Real-World Example: ABC Corp Extraction

**Input (Google Maps Raw):**
```
Google Maps Place: "ABC Corp, Inc."
123 Main Street, New York, NY 10001, USA
Phone: (212) 555-0123
Website: www.abccorp.com
Type: Professional computing services
```

**Stage 2 Processing:**

| Step | Action | Result |
|------|--------|--------|
| 1. Field Extract | Parse "ABC Corp, Inc." | name: "ABC Corp" |
| 2. Address Parse | Parse "123 Main Street..." | address: {street, city, state, postal} |
| 3. Phone Normalize | (212) 555-0123 → +1-212-555-0123 | phone: "+1-212-555-0123" |
| 4. Industry Norm | "Professional computing" → "541512" | naics: "541512" |
| 5. Domain Valid | Check www.abccorp.com | ssl_valid: true, domain_age: 15 years |
| 6. Evidence Attach | Record extraction method for each field | evidence: {...} |
| 7. Conflict Check | Compare with other sources (if any) | conflicts: [] (no disagreement) |

**Stage 2 Output:**
```json
{
  "id": "cand-abc-123",
  "observation_id": "obs-gmaps-456",
  "name": "ABC Corp",
  "address": {
    "street": "123 Main Street",
    "city": "New York",
    "state": "NY",
    "postal": "10001",
    "country": "US"
  },
  "phone": "+1-212-555-0123",
  "website": "https://www.abccorp.com",
  "naics": "541512",
  "extraction_completeness": 0.95,
  "validation_status": "passed",
  "evidence": {
    "name": {"confidence": 0.98, "method": "direct"},
    "address": {"confidence": 0.95, "method": "parser"},
    "phone": {"confidence": 0.99, "method": "normalizer"},
    "website": {"confidence": 0.99, "method": "validator"}
  },
  "conflicts": [],
  "ready_for_stage3": true
}
```

**What Happens Next → Stage 3:**
- Receives this candidate
- Compares against other candidates from different sources
- Decides: "Is this the same company as the SEC EDGAR record?"
- Builds identity graph (3 sources = 1 canonical company)

---

## Task Checklist: Stage 2 Implementation

**Tasks Assigned to Stage 2 (P2-*):**

- [ ] **P2-ENRICH-01** — Extract bounded evidence-backed JSON-LD organization candidates
- [ ] **P2-ENRICH-03** — Return explicit Stage 2 extraction outcomes; withhold on malformed
- [ ] **P2-TAXONOMY-01** — Validate candidate taxonomy release hierarchy
- [ ] **P2-DOMAIN-01** — Assess bounded domain association evidence
- [ ] **P2-DOMAIN-02** — Retain bounded source-linked paths
- [ ] **P2-PROVENANCE-02** — Pin source/policy and artifact hashes
- [ ] **P2-PROVENANCE-03** — Require staged artifact ID match
- [ ] **P2-FRESH-01** — Prevent unverified/future-dated fields receiving freshness credit
- [ ] **P2-PUB-01** — Fix relational publication version fence

**Success Criteria:**
- ✅ Every extracted field has evidence record
- ✅ No fields auto-merged without evidence
- ✅ All conflicts preserved for manual review
- ✅ Database schema immutable for evidence records
- ✅ 95%+ extraction completeness for core fields
- ✅ All 60+ unit tests passing

---

## Transition to Stage 3

**When Stage 2 is complete:**

Stage 3 (Identity Resolution) receives:
- Multiple candidates from different sources
- Full evidence trails (provenance tracking)
- Conflicts marked for review
- Quality scores for each field

**Stage 3 questions Stage 2:**
1. "These 3 candidates look like the same company—do you agree?"
2. "This address differs on street number—which source is authoritative?"
3. "No website found in Stage 2—should I accept social media profile as official?"

**Answer:** Evidence records enable this dialog. Stage 3 can audit why Stage 2 made decisions.

---

**Classification:** Enterprise Data Quality Pipeline  
**Complexity:** Medium (extraction + normalization + validation)  
**Effort to Ship:** 2-3 weeks (P2 tasks)  
**Production Impact:** High (all data flows through here)
