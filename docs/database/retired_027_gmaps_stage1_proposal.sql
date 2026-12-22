-- Google Maps Stage 1 isolated schema; generated from pinned colleague ORM models.

-- Source commit: 055aa2da89d3a86c765088e4a399e6cf7b1bc57d

-- Live collection remains disabled until source-rights approval and policy registration.

CREATE SCHEMA IF NOT EXISTS audit_compliance;

CREATE SCHEMA IF NOT EXISTS raw_extraction;

CREATE SCHEMA IF NOT EXISTS source_registry;

CREATE SCHEMA IF NOT EXISTS staging_extraction;


CREATE TABLE IF NOT EXISTS raw_extraction.collection_checkpoints (
	id UUID NOT NULL, 
	source_key VARCHAR(100) NOT NULL, 
	source_channel VARCHAR(50) NOT NULL, 
	job_key VARCHAR(255) NOT NULL, 
	region_code VARCHAR(64), 
	cursor_token VARCHAR(500), 
	tile_id VARCHAR(120), 
	status VARCHAR(32) NOT NULL, 
	records_collected INTEGER NOT NULL, 
	attempts INTEGER NOT NULL, 
	checkpoint_state JSONB NOT NULL, 
	lease_expires_at TIMESTAMP WITH TIME ZONE, 
	last_error TEXT, 
	completed_at TIMESTAMP WITH TIME ZONE, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_collection_checkpoints PRIMARY KEY (id), 
	CONSTRAINT uq_collection_checkpoints_source_job UNIQUE (source_key, job_key)
)

;


CREATE TABLE IF NOT EXISTS raw_extraction.gmaps_geo_tiles (
	id UUID NOT NULL, 
	tile_id VARCHAR(80) NOT NULL, 
	country_code VARCHAR(8) NOT NULL, 
	state_code VARCHAR(32) NOT NULL, 
	state_name VARCHAR(120) NOT NULL, 
	row_idx INTEGER NOT NULL, 
	col_idx INTEGER NOT NULL, 
	min_lat FLOAT NOT NULL, 
	max_lat FLOAT NOT NULL, 
	min_lon FLOAT NOT NULL, 
	max_lon FLOAT NOT NULL, 
	center_lat FLOAT NOT NULL, 
	center_lon FLOAT NOT NULL, 
	radius_km FLOAT NOT NULL, 
	overlap_km FLOAT NOT NULL, 
	boundary_method VARCHAR(40) NOT NULL, 
	clipped_area_ratio FLOAT NOT NULL, 
	polygon_wkt TEXT, 
	metadata_json JSONB NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_gmaps_geo_tiles PRIMARY KEY (id), 
	CONSTRAINT uq_gm_tile_id UNIQUE (tile_id)
)

;


CREATE TABLE IF NOT EXISTS raw_extraction.gmaps_run_budgets (
	id UUID NOT NULL, 
	run_id VARCHAR(100) NOT NULL, 
	scope_key VARCHAR(120) NOT NULL, 
	max_businesses INTEGER, 
	reserved_count INTEGER NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_gmaps_run_budgets PRIMARY KEY (id), 
	CONSTRAINT uq_gm_budget_run_scope UNIQUE (run_id, scope_key)
)

;


CREATE TABLE IF NOT EXISTS source_registry.sources (
	id UUID NOT NULL, 
	source_key VARCHAR(100) NOT NULL, 
	display_name VARCHAR(200) NOT NULL, 
	channel VARCHAR(50) NOT NULL, 
	connector_class VARCHAR(200) NOT NULL, 
	country_scope JSONB NOT NULL, 
	base_url VARCHAR(500), 
	auth_mode VARCHAR(50) NOT NULL, 
	rate_limit_rps FLOAT NOT NULL, 
	license_name VARCHAR(200) NOT NULL, 
	attribution_text TEXT, 
	enabled BOOLEAN NOT NULL, 
	config_json JSONB NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_sources PRIMARY KEY (id), 
	CONSTRAINT uq_sources_source_key UNIQUE (source_key)
)

;


CREATE TABLE IF NOT EXISTS source_registry.taxonomy_versions (
	id UUID NOT NULL, 
	version_label VARCHAR(80) NOT NULL, 
	source_filename VARCHAR(255) NOT NULL, 
	file_sha256 VARCHAR(64) NOT NULL, 
	total_rows INTEGER NOT NULL, 
	main_categories_count INTEGER NOT NULL, 
	active_rows_count INTEGER NOT NULL, 
	is_active BOOLEAN NOT NULL, 
	validation_warnings_json JSONB NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_taxonomy_versions PRIMARY KEY (id), 
	CONSTRAINT uq_tax_ver_file_sha UNIQUE (file_sha256), 
	CONSTRAINT uq_tax_ver_label UNIQUE (version_label)
)

;


CREATE TABLE IF NOT EXISTS staging_extraction.dead_letter_records (
	id UUID NOT NULL, 
	stage_name VARCHAR(80) NOT NULL, 
	source_key VARCHAR(100) NOT NULL, 
	run_id VARCHAR(100), 
	external_record_id VARCHAR(255), 
	error_type VARCHAR(120) NOT NULL, 
	error_message TEXT NOT NULL, 
	payload_json JSONB NOT NULL, 
	retry_count INTEGER NOT NULL, 
	status VARCHAR(32) NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_dead_letter_records PRIMARY KEY (id)
)

;


CREATE TABLE IF NOT EXISTS raw_extraction.raw_observations (
	id UUID NOT NULL, 
	source_id UUID NOT NULL, 
	source_key VARCHAR(100) NOT NULL, 
	source_channel VARCHAR(50) NOT NULL, 
	run_id VARCHAR(100) NOT NULL, 
	external_record_id VARCHAR(255) NOT NULL, 
	country_code VARCHAR(8), 
	state_code VARCHAR(32), 
	payload_sha256 VARCHAR(64) NOT NULL, 
	payload_json JSONB NOT NULL, 
	raw_storage_uri VARCHAR(500), 
	collected_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_raw_observations PRIMARY KEY (id), 
	CONSTRAINT uq_raw_observations_source_ext_hash UNIQUE (source_key, external_record_id, payload_sha256), 
	CONSTRAINT fk_raw_observations_source_id_sources FOREIGN KEY(source_id) REFERENCES source_registry.sources (id) ON DELETE RESTRICT
)

;


CREATE TABLE IF NOT EXISTS source_registry.source_policies (
	id UUID NOT NULL, 
	source_id UUID NOT NULL, 
	policy_version VARCHAR(40) NOT NULL, 
	approved BOOLEAN NOT NULL, 
	approved_by VARCHAR(120), 
	approved_at TIMESTAMP WITH TIME ZONE, 
	allowed_countries JSONB NOT NULL, 
	retention_days INTEGER NOT NULL, 
	allow_live_collection BOOLEAN NOT NULL, 
	robots_required BOOLEAN NOT NULL, 
	notes TEXT, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_source_policies PRIMARY KEY (id), 
	CONSTRAINT uq_source_policies_source_version UNIQUE (source_id, policy_version), 
	CONSTRAINT fk_source_policies_source_id_sources FOREIGN KEY(source_id) REFERENCES source_registry.sources (id) ON DELETE CASCADE
)

;


CREATE TABLE IF NOT EXISTS source_registry.taxonomy_entries (
	id UUID NOT NULL, 
	taxonomy_version_id UUID NOT NULL, 
	category_id VARCHAR(40) NOT NULL, 
	category_name VARCHAR(200) NOT NULL, 
	subcategory_id VARCHAR(64) NOT NULL, 
	subcategory_name VARCHAR(250) NOT NULL, 
	level_3_id VARCHAR(64) NOT NULL, 
	level_3_name VARCHAR(250), 
	parent_category_id VARCHAR(64) NOT NULL, 
	is_general_search BOOLEAN NOT NULL, 
	is_active BOOLEAN NOT NULL, 
	primary_search_query VARCHAR(300) NOT NULL, 
	alternative_search_queries_json JSONB NOT NULL, 
	synonyms_json JSONB NOT NULL, 
	search_query_template VARCHAR(300), 
	search_query_es VARCHAR(300), 
	search_language VARCHAR(32) NOT NULL, 
	country_applicability_json JSONB NOT NULL, 
	google_places_type VARCHAR(120), 
	google_type_classification VARCHAR(80), 
	business_description TEXT, 
	metadata_json JSONB NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_taxonomy_entries PRIMARY KEY (id), 
	CONSTRAINT uq_tax_entry_ver_cat_sub_l3 UNIQUE (taxonomy_version_id, category_id, subcategory_id, level_3_id), 
	CONSTRAINT fk_tax_entry_version_id FOREIGN KEY(taxonomy_version_id) REFERENCES source_registry.taxonomy_versions (id) ON DELETE CASCADE
)

;


CREATE TABLE IF NOT EXISTS audit_compliance.field_provenance (
	id UUID NOT NULL, 
	entity_type VARCHAR(64) NOT NULL, 
	entity_id VARCHAR(255) NOT NULL, 
	field_name VARCHAR(120) NOT NULL, 
	source_key VARCHAR(100) NOT NULL, 
	observation_id UUID, 
	extraction_version VARCHAR(50) NOT NULL, 
	confidence FLOAT NOT NULL, 
	observed_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_field_provenance PRIMARY KEY (id), 
	CONSTRAINT fk_field_provenance_observation_id_raw_observations FOREIGN KEY(observation_id) REFERENCES raw_extraction.raw_observations (id) ON DELETE SET NULL
)

;


CREATE TABLE IF NOT EXISTS raw_extraction.gmaps_scrape_tasks (
	id UUID NOT NULL, 
	run_id VARCHAR(100) NOT NULL, 
	task_key VARCHAR(220) NOT NULL, 
	source_id UUID NOT NULL, 
	taxonomy_entry_id UUID, 
	taxonomy_version_id UUID, 
	geo_tile_uuid UUID, 
	country_code VARCHAR(8) NOT NULL, 
	state_code VARCHAR(32) NOT NULL, 
	state_name VARCHAR(120) NOT NULL, 
	category_id VARCHAR(40) NOT NULL, 
	category_name VARCHAR(200) NOT NULL, 
	subcategory_id VARCHAR(64) NOT NULL, 
	subcategory_name VARCHAR(250) NOT NULL, 
	level_3_id VARCHAR(64), 
	tile_id VARCHAR(80) NOT NULL, 
	search_query VARCHAR(350) NOT NULL, 
	search_language VARCHAR(16) NOT NULL, 
	parent_task_id UUID, 
	status VARCHAR(32) NOT NULL, 
	pagination_status VARCHAR(32) NOT NULL, 
	coverage_status VARCHAR(32) NOT NULL, 
	subdivision_reason VARCHAR(80), 
	pages_fetched INTEGER NOT NULL, 
	records_discovered INTEGER NOT NULL, 
	zero_result_flag BOOLEAN NOT NULL, 
	retry_count INTEGER NOT NULL, 
	cursor_token VARCHAR(500), 
	error_type VARCHAR(80), 
	last_error TEXT, 
	response_metadata_json JSONB NOT NULL, 
	started_at TIMESTAMP WITH TIME ZONE, 
	completed_at TIMESTAMP WITH TIME ZONE, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_gmaps_scrape_tasks PRIMARY KEY (id), 
	CONSTRAINT uq_gm_task_run_key UNIQUE (run_id, task_key), 
	CONSTRAINT fk_gm_task_source_id FOREIGN KEY(source_id) REFERENCES source_registry.sources (id) ON DELETE RESTRICT, 
	CONSTRAINT fk_gm_task_tax_entry_id FOREIGN KEY(taxonomy_entry_id) REFERENCES source_registry.taxonomy_entries (id) ON DELETE SET NULL, 
	CONSTRAINT fk_gm_task_tax_version_id FOREIGN KEY(taxonomy_version_id) REFERENCES source_registry.taxonomy_versions (id) ON DELETE SET NULL, 
	CONSTRAINT fk_gm_task_geo_tile_id FOREIGN KEY(geo_tile_uuid) REFERENCES raw_extraction.gmaps_geo_tiles (id) ON DELETE SET NULL
)

;


CREATE TABLE IF NOT EXISTS raw_extraction.gmaps_business_reservations (
	id UUID NOT NULL, 
	run_id VARCHAR(100) NOT NULL, 
	country_code VARCHAR(8) NOT NULL, 
	state_code VARCHAR(32) NOT NULL, 
	category_id VARCHAR(40) NOT NULL, 
	place_id VARCHAR(255) NOT NULL, 
	cid VARCHAR(80), 
	task_id UUID NOT NULL, 
	discovered_business_id UUID, 
	worker_id VARCHAR(120), 
	status VARCHAR(32) NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_gmaps_business_reservations PRIMARY KEY (id), 
	CONSTRAINT uq_gm_res_run_cat_place UNIQUE (run_id, category_id, place_id), 
	CONSTRAINT fk_gm_res_task_id FOREIGN KEY(task_id) REFERENCES raw_extraction.gmaps_scrape_tasks (id) ON DELETE CASCADE
)

;


CREATE TABLE IF NOT EXISTS raw_extraction.gmaps_discovered_businesses (
	id UUID NOT NULL, 
	raw_observation_id UUID NOT NULL, 
	task_id UUID NOT NULL, 
	taxonomy_entry_id UUID, 
	source_id UUID NOT NULL, 
	run_id VARCHAR(100) NOT NULL, 
	country_code VARCHAR(8) NOT NULL, 
	state_code VARCHAR(32) NOT NULL, 
	state_name VARCHAR(120) NOT NULL, 
	category_id VARCHAR(40) NOT NULL, 
	category_name VARCHAR(200) NOT NULL, 
	subcategory_id VARCHAR(64) NOT NULL, 
	subcategory_name VARCHAR(250) NOT NULL, 
	level_3_id VARCHAR(64), 
	tile_id VARCHAR(80) NOT NULL, 
	place_id VARCHAR(255) NOT NULL, 
	cid VARCHAR(120), 
	ftid VARCHAR(160), 
	business_name VARCHAR(350) NOT NULL, 
	primary_category VARCHAR(180), 
	additional_categories_json JSONB NOT NULL, 
	address VARCHAR(500), 
	city VARCHAR(150), 
	postal_code VARCHAR(32), 
	latitude FLOAT, 
	longitude FLOAT, 
	phone VARCHAR(64), 
	international_phone VARCHAR(64), 
	website VARCHAR(500), 
	listing_url VARCHAR(500), 
	rating FLOAT, 
	review_count INTEGER, 
	business_status VARCHAR(64), 
	description TEXT, 
	business_type VARCHAR(120), 
	establishment_info VARCHAR(200), 
	street_address VARCHAR(300), 
	street_number VARCHAR(64), 
	street_name VARCHAR(220), 
	county_district VARCHAR(150), 
	location_map_url VARCHAR(500), 
	plus_code VARCHAR(64), 
	branch_info VARCHAR(200), 
	additional_phones_json JSONB NOT NULL, 
	appointment_url VARCHAR(500), 
	booking_url VARCHAR(500), 
	contact_url VARCHAR(500), 
	emails_json JSONB NOT NULL, 
	opening_hours_json JSONB, 
	timezone VARCHAR(80), 
	is_open_now BOOLEAN, 
	temporarily_closed BOOLEAN, 
	permanently_closed BOOLEAN, 
	special_hours_json JSONB NOT NULL, 
	holiday_hours_json JSONB NOT NULL, 
	rating_distribution_json JSONB NOT NULL, 
	price_info VARCHAR(64), 
	services_json JSONB NOT NULL, 
	attributes_json JSONB NOT NULL, 
	popular_times_json JSONB, 
	live_busyness_json JSONB, 
	questions_answers_json JSONB NOT NULL, 
	highlights_json JSONB NOT NULL, 
	announcements_json JSONB NOT NULL, 
	related_businesses_json JSONB NOT NULL, 
	metadata_json JSONB NOT NULL, 
	detail_extraction_status VARCHAR(32) NOT NULL, 
	completeness_percent FLOAT NOT NULL, 
	section_statuses_json JSONB NOT NULL, 
	extraction_metrics_json JSONB NOT NULL, 
	detail_raw_observation_id UUID, 
	extracted_at TIMESTAMP WITH TIME ZONE, 
	csv_export_status VARCHAR(32) NOT NULL, 
	csv_exported_sections_json JSONB NOT NULL, 
	collected_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_gmaps_discovered_businesses PRIMARY KEY (id), 
	CONSTRAINT uq_gm_biz_task_place UNIQUE (task_id, place_id), 
	CONSTRAINT fk_gm_biz_raw_obs_id FOREIGN KEY(raw_observation_id) REFERENCES raw_extraction.raw_observations (id) ON DELETE CASCADE, 
	CONSTRAINT fk_gm_biz_task_id FOREIGN KEY(task_id) REFERENCES raw_extraction.gmaps_scrape_tasks (id) ON DELETE CASCADE, 
	CONSTRAINT fk_gm_biz_tax_entry_id FOREIGN KEY(taxonomy_entry_id) REFERENCES source_registry.taxonomy_entries (id) ON DELETE SET NULL, 
	CONSTRAINT fk_gm_biz_detail_raw_obs_id FOREIGN KEY(detail_raw_observation_id) REFERENCES raw_extraction.raw_observations (id) ON DELETE SET NULL
)

;


CREATE TABLE IF NOT EXISTS raw_extraction.gmaps_search_pages (
	id UUID NOT NULL, 
	search_task_id UUID NOT NULL, 
	raw_observation_id UUID, 
	run_id VARCHAR(100) NOT NULL, 
	tile_id VARCHAR(80) NOT NULL, 
	category_id VARCHAR(40) NOT NULL, 
	page_number INTEGER NOT NULL, 
	offset_or_cursor VARCHAR(255), 
	requested_count INTEGER NOT NULL, 
	returned_count INTEGER NOT NULL, 
	http_status INTEGER NOT NULL, 
	response_sha256 VARCHAR(64) NOT NULL, 
	pagination_status VARCHAR(32) NOT NULL, 
	has_more BOOLEAN NOT NULL, 
	collected_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_gmaps_search_pages PRIMARY KEY (id), 
	CONSTRAINT uq_gm_search_page_task_num UNIQUE (search_task_id, page_number), 
	CONSTRAINT fk_gm_search_page_task_id FOREIGN KEY(search_task_id) REFERENCES raw_extraction.gmaps_scrape_tasks (id) ON DELETE CASCADE, 
	CONSTRAINT fk_gm_search_page_raw_obs_id FOREIGN KEY(raw_observation_id) REFERENCES raw_extraction.raw_observations (id) ON DELETE SET NULL
)

;


CREATE TABLE IF NOT EXISTS raw_extraction.gmaps_business_attributes (
	id UUID NOT NULL, 
	discovered_business_id UUID NOT NULL, 
	raw_observation_id UUID, 
	source_id UUID NOT NULL, 
	run_id VARCHAR(100) NOT NULL, 
	task_id UUID NOT NULL, 
	taxonomy_entry_id UUID, 
	place_id VARCHAR(255) NOT NULL, 
	attribute_group VARCHAR(120) NOT NULL, 
	attribute_key VARCHAR(180) NOT NULL, 
	attribute_value TEXT NOT NULL, 
	collected_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	extracted_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_gmaps_business_attributes PRIMARY KEY (id), 
	CONSTRAINT uq_gm_attr_biz_grp_key UNIQUE (discovered_business_id, attribute_group, attribute_key), 
	CONSTRAINT fk_gm_attr_biz_id FOREIGN KEY(discovered_business_id) REFERENCES raw_extraction.gmaps_discovered_businesses (id) ON DELETE CASCADE, 
	CONSTRAINT fk_gm_attr_raw_obs_id FOREIGN KEY(raw_observation_id) REFERENCES raw_extraction.raw_observations (id) ON DELETE SET NULL
)

;


CREATE TABLE IF NOT EXISTS raw_extraction.gmaps_business_media (
	id UUID NOT NULL, 
	discovered_business_id UUID NOT NULL, 
	raw_observation_id UUID, 
	source_id UUID NOT NULL, 
	run_id VARCHAR(100) NOT NULL, 
	task_id UUID NOT NULL, 
	taxonomy_entry_id UUID, 
	place_id VARCHAR(255) NOT NULL, 
	photo_id VARCHAR(200) NOT NULL, 
	photo_url VARCHAR(800) NOT NULL, 
	photo_category VARCHAR(32) NOT NULL, 
	description TEXT, 
	source_name VARCHAR(80) NOT NULL, 
	collected_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	extracted_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_gmaps_business_media PRIMARY KEY (id), 
	CONSTRAINT uq_gm_media_biz_photo_id UNIQUE (discovered_business_id, photo_id), 
	CONSTRAINT fk_gm_media_biz_id FOREIGN KEY(discovered_business_id) REFERENCES raw_extraction.gmaps_discovered_businesses (id) ON DELETE CASCADE, 
	CONSTRAINT fk_gm_media_raw_obs_id FOREIGN KEY(raw_observation_id) REFERENCES raw_extraction.raw_observations (id) ON DELETE SET NULL
)

;


CREATE TABLE IF NOT EXISTS raw_extraction.gmaps_business_products (
	id UUID NOT NULL, 
	discovered_business_id UUID NOT NULL, 
	raw_observation_id UUID, 
	source_id UUID NOT NULL, 
	run_id VARCHAR(100) NOT NULL, 
	task_id UUID NOT NULL, 
	taxonomy_entry_id UUID, 
	place_id VARCHAR(255) NOT NULL, 
	product_name VARCHAR(250) NOT NULL, 
	product_description TEXT, 
	product_category VARCHAR(180) NOT NULL, 
	price_text VARCHAR(100), 
	currency VARCHAR(16), 
	image_url VARCHAR(500), 
	product_url VARCHAR(500), 
	is_menu_item BOOLEAN NOT NULL, 
	collected_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	extracted_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_gmaps_business_products PRIMARY KEY (id), 
	CONSTRAINT uq_gm_prod_biz_cat_name UNIQUE (discovered_business_id, product_category, product_name), 
	CONSTRAINT fk_gm_prod_biz_id FOREIGN KEY(discovered_business_id) REFERENCES raw_extraction.gmaps_discovered_businesses (id) ON DELETE CASCADE, 
	CONSTRAINT fk_gm_prod_raw_obs_id FOREIGN KEY(raw_observation_id) REFERENCES raw_extraction.raw_observations (id) ON DELETE SET NULL
)

;


CREATE TABLE IF NOT EXISTS raw_extraction.gmaps_business_reviews (
	id UUID NOT NULL, 
	discovered_business_id UUID NOT NULL, 
	raw_observation_id UUID, 
	source_id UUID NOT NULL, 
	run_id VARCHAR(100) NOT NULL, 
	task_id UUID NOT NULL, 
	taxonomy_entry_id UUID, 
	place_id VARCHAR(255) NOT NULL, 
	review_id VARCHAR(200) NOT NULL, 
	reviewer_name VARCHAR(200), 
	reviewer_profile_url VARCHAR(500), 
	reviewer_profile_id VARCHAR(120), 
	review_text TEXT, 
	star_rating FLOAT, 
	published_at TIMESTAMP WITH TIME ZONE, 
	relative_time VARCHAR(100), 
	review_language VARCHAR(24), 
	reviewer_photos_json JSONB NOT NULL, 
	likes_count INTEGER, 
	owner_response TEXT, 
	owner_response_date TIMESTAMP WITH TIME ZONE, 
	review_url VARCHAR(500), 
	page_number INTEGER NOT NULL, 
	collected_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	extracted_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_gmaps_business_reviews PRIMARY KEY (id), 
	CONSTRAINT uq_gm_rev_biz_rev_id UNIQUE (discovered_business_id, review_id), 
	CONSTRAINT fk_gm_rev_biz_id FOREIGN KEY(discovered_business_id) REFERENCES raw_extraction.gmaps_discovered_businesses (id) ON DELETE CASCADE, 
	CONSTRAINT fk_gm_rev_raw_obs_id FOREIGN KEY(raw_observation_id) REFERENCES raw_extraction.raw_observations (id) ON DELETE SET NULL
)

;


CREATE TABLE IF NOT EXISTS raw_extraction.gmaps_business_services (
	id UUID NOT NULL, 
	discovered_business_id UUID NOT NULL, 
	raw_observation_id UUID, 
	source_id UUID NOT NULL, 
	run_id VARCHAR(100) NOT NULL, 
	task_id UUID NOT NULL, 
	taxonomy_entry_id UUID, 
	place_id VARCHAR(255) NOT NULL, 
	service_name VARCHAR(250) NOT NULL, 
	service_description TEXT, 
	service_category VARCHAR(180) NOT NULL, 
	price_info VARCHAR(100), 
	service_url VARCHAR(500), 
	booking_info VARCHAR(300), 
	collected_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	extracted_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_gmaps_business_services PRIMARY KEY (id), 
	CONSTRAINT uq_gm_svc_biz_cat_name UNIQUE (discovered_business_id, service_category, service_name), 
	CONSTRAINT fk_gm_svc_biz_id FOREIGN KEY(discovered_business_id) REFERENCES raw_extraction.gmaps_discovered_businesses (id) ON DELETE CASCADE, 
	CONSTRAINT fk_gm_svc_raw_obs_id FOREIGN KEY(raw_observation_id) REFERENCES raw_extraction.raw_observations (id) ON DELETE SET NULL
)

;


CREATE TABLE IF NOT EXISTS raw_extraction.gmaps_csv_export_ledger (
	id UUID NOT NULL, 
	run_id VARCHAR(100) NOT NULL, 
	discovered_business_id UUID NOT NULL, 
	country_code VARCHAR(8) NOT NULL, 
	state_code VARCHAR(32) NOT NULL, 
	category_id VARCHAR(40) NOT NULL, 
	csv_filename VARCHAR(64) NOT NULL, 
	status VARCHAR(32) NOT NULL, 
	row_count INTEGER NOT NULL, 
	file_path VARCHAR(500), 
	last_error TEXT, 
	exported_at TIMESTAMP WITH TIME ZONE, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_gmaps_csv_export_ledger PRIMARY KEY (id), 
	CONSTRAINT uq_gm_csv_ledger_biz_file UNIQUE (discovered_business_id, csv_filename), 
	CONSTRAINT fk_gm_csv_ledger_biz_id FOREIGN KEY(discovered_business_id) REFERENCES raw_extraction.gmaps_discovered_businesses (id) ON DELETE CASCADE
)

;


CREATE TABLE IF NOT EXISTS raw_extraction.gmaps_extraction_section_checkpoints (
	id UUID NOT NULL, 
	discovered_business_id UUID NOT NULL, 
	run_id VARCHAR(100) NOT NULL, 
	task_id UUID NOT NULL, 
	place_id VARCHAR(255) NOT NULL, 
	section_name VARCHAR(64) NOT NULL, 
	status VARCHAR(32) NOT NULL, 
	partial_reason VARCHAR(64), 
	available_records INTEGER NOT NULL, 
	collected_records INTEGER NOT NULL, 
	pages_processed INTEGER NOT NULL, 
	failed_pages INTEGER NOT NULL, 
	next_cursor_token VARCHAR(500), 
	retry_count INTEGER NOT NULL, 
	last_error TEXT, 
	last_collected_at TIMESTAMP WITH TIME ZONE, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	CONSTRAINT pk_gmaps_extraction_section_checkpoints PRIMARY KEY (id), 
	CONSTRAINT uq_gm_sec_chk_biz_section UNIQUE (discovered_business_id, section_name), 
	CONSTRAINT fk_gm_sec_chk_biz_id FOREIGN KEY(discovered_business_id) REFERENCES raw_extraction.gmaps_discovered_businesses (id) ON DELETE CASCADE
)

;

CREATE INDEX IF NOT EXISTS ix_collection_checkpoints_channel_status ON raw_extraction.collection_checkpoints (source_channel, status);

CREATE INDEX IF NOT EXISTS ix_raw_extraction_collection_checkpoints_source_channel ON raw_extraction.collection_checkpoints (source_channel);

CREATE INDEX IF NOT EXISTS ix_raw_extraction_collection_checkpoints_source_key ON raw_extraction.collection_checkpoints (source_key);

CREATE INDEX IF NOT EXISTS ix_raw_extraction_collection_checkpoints_region_code ON raw_extraction.collection_checkpoints (region_code);

CREATE INDEX IF NOT EXISTS ix_gm_tile_country_state ON raw_extraction.gmaps_geo_tiles (country_code, state_code);

CREATE INDEX IF NOT EXISTS ix_source_registry_sources_channel ON source_registry.sources (channel);

CREATE INDEX IF NOT EXISTS ix_source_registry_sources_source_key ON source_registry.sources (source_key);

CREATE INDEX IF NOT EXISTS ix_tax_ver_active ON source_registry.taxonomy_versions (is_active);

CREATE INDEX IF NOT EXISTS ix_staging_extraction_dead_letter_records_source_key ON staging_extraction.dead_letter_records (source_key);

CREATE INDEX IF NOT EXISTS ix_dead_letter_stage_status ON staging_extraction.dead_letter_records (stage_name, status);

CREATE INDEX IF NOT EXISTS ix_staging_extraction_dead_letter_records_run_id ON staging_extraction.dead_letter_records (run_id);

CREATE INDEX IF NOT EXISTS ix_staging_extraction_dead_letter_records_stage_name ON staging_extraction.dead_letter_records (stage_name);

CREATE INDEX IF NOT EXISTS ix_raw_extraction_raw_observations_country_code ON raw_extraction.raw_observations (country_code);

CREATE INDEX IF NOT EXISTS ix_raw_extraction_raw_observations_source_channel ON raw_extraction.raw_observations (source_channel);

CREATE INDEX IF NOT EXISTS ix_raw_observations_channel_collected ON raw_extraction.raw_observations (source_channel, collected_at);

CREATE INDEX IF NOT EXISTS ix_raw_extraction_raw_observations_state_code ON raw_extraction.raw_observations (state_code);

CREATE INDEX IF NOT EXISTS ix_raw_extraction_raw_observations_run_id ON raw_extraction.raw_observations (run_id);

CREATE INDEX IF NOT EXISTS ix_raw_extraction_raw_observations_source_id ON raw_extraction.raw_observations (source_id);

CREATE INDEX IF NOT EXISTS ix_raw_extraction_raw_observations_source_key ON raw_extraction.raw_observations (source_key);

CREATE INDEX IF NOT EXISTS ix_source_registry_source_policies_source_id ON source_registry.source_policies (source_id);

CREATE INDEX IF NOT EXISTS ix_tax_entry_sub_id ON source_registry.taxonomy_entries (subcategory_id);

CREATE INDEX IF NOT EXISTS ix_tax_entry_parent_id ON source_registry.taxonomy_entries (parent_category_id);

CREATE INDEX IF NOT EXISTS ix_tax_entry_cat_id ON source_registry.taxonomy_entries (category_id);

CREATE INDEX IF NOT EXISTS ix_tax_entry_active ON source_registry.taxonomy_entries (is_active);

CREATE INDEX IF NOT EXISTS ix_field_provenance_entity ON audit_compliance.field_provenance (entity_type, entity_id, field_name);

CREATE INDEX IF NOT EXISTS ix_audit_compliance_field_provenance_observation_id ON audit_compliance.field_provenance (observation_id);

CREATE INDEX IF NOT EXISTS ix_audit_compliance_field_provenance_source_key ON audit_compliance.field_provenance (source_key);

CREATE INDEX IF NOT EXISTS ix_gm_task_status ON raw_extraction.gmaps_scrape_tasks (status);

CREATE INDEX IF NOT EXISTS ix_gm_task_tile ON raw_extraction.gmaps_scrape_tasks (tile_id);

CREATE INDEX IF NOT EXISTS ix_gm_task_run_state_cat ON raw_extraction.gmaps_scrape_tasks (run_id, country_code, state_code, category_id);

CREATE INDEX IF NOT EXISTS ix_gm_res_run_status ON raw_extraction.gmaps_business_reservations (run_id, status);

CREATE INDEX IF NOT EXISTS ix_gm_biz_place_id ON raw_extraction.gmaps_discovered_businesses (place_id);

CREATE INDEX IF NOT EXISTS ix_gm_biz_subcat_id ON raw_extraction.gmaps_discovered_businesses (subcategory_id);

CREATE INDEX IF NOT EXISTS ix_gm_biz_run_id ON raw_extraction.gmaps_discovered_businesses (run_id);

CREATE INDEX IF NOT EXISTS ix_gm_biz_geo_cat ON raw_extraction.gmaps_discovered_businesses (country_code, state_code, category_id);

CREATE INDEX IF NOT EXISTS ix_gm_search_page_run_tile_cat ON raw_extraction.gmaps_search_pages (run_id, tile_id, category_id);

CREATE INDEX IF NOT EXISTS ix_gm_attr_place_id ON raw_extraction.gmaps_business_attributes (place_id);

CREATE INDEX IF NOT EXISTS ix_gm_media_place_id ON raw_extraction.gmaps_business_media (place_id);

CREATE INDEX IF NOT EXISTS ix_gm_prod_place_id ON raw_extraction.gmaps_business_products (place_id);

CREATE INDEX IF NOT EXISTS ix_gm_rev_run_id ON raw_extraction.gmaps_business_reviews (run_id);

CREATE INDEX IF NOT EXISTS ix_gm_rev_place_id ON raw_extraction.gmaps_business_reviews (place_id);

CREATE INDEX IF NOT EXISTS ix_gm_svc_place_id ON raw_extraction.gmaps_business_services (place_id);

CREATE INDEX IF NOT EXISTS ix_gm_csv_ledger_run_cat ON raw_extraction.gmaps_csv_export_ledger (run_id, country_code, state_code, category_id);

CREATE INDEX IF NOT EXISTS ix_gm_sec_chk_place_id ON raw_extraction.gmaps_extraction_section_checkpoints (place_id);

CREATE INDEX IF NOT EXISTS ix_gm_sec_chk_run_section ON raw_extraction.gmaps_extraction_section_checkpoints (run_id, section_name);

CREATE EXTENSION IF NOT EXISTS postgis;

ALTER TABLE raw_extraction.gmaps_geo_tiles ADD COLUMN IF NOT EXISTS geom geometry(Polygon, 4326);

CREATE INDEX IF NOT EXISTS ix_gm_geo_tiles_geom ON raw_extraction.gmaps_geo_tiles USING GIST (geom);
-- The bundled policy authorizes offline fixtures only. Live source rights require a separate reviewed policy.
INSERT INTO source_registry.sources (
    id, source_key, display_name, channel, connector_class, country_scope,
    base_url, auth_mode, rate_limit_rps, license_name, attribution_text, enabled, config_json
) VALUES (
    gen_random_uuid(), 'google_maps_places', 'Google Maps Stage 1 fixture source', 'google_maps',
    'packages.scrapers.google_maps.roshan.connector.GoogleMapsConnector', '["US","MX"]'::jsonb,
    'https://www.google.com/search', 'none', 2.0, 'Unreviewed for live collection',
    'Offline fixture testing only', TRUE, '{"supports_modes":["fixture"]}'::jsonb
) ON CONFLICT (source_key) DO NOTHING;

INSERT INTO source_registry.source_policies (
    id, source_id, policy_version, approved, approved_by, approved_at,
    allowed_countries, retention_days, allow_live_collection, robots_required, notes
)
SELECT gen_random_uuid(), id, 'fixture-v1', TRUE, 'fixture-only-migration', NOW(),
       '["US","MX"]'::jsonb, 30, FALSE, TRUE, 'Offline fixtures only; live collection requires source-rights approval'
FROM source_registry.sources
WHERE source_key = 'google_maps_places'
ON CONFLICT (source_id, policy_version) DO NOTHING;
