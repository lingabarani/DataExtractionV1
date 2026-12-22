-- =============================================================================
-- Migration 027: Partition Lifecycle 2027-2028 + DEFAULT Safety Partitions
-- =============================================================================
-- Gap ID: S1-01 (Prevent 2027-01-01 partition exhaustion)
-- Forward-only, idempotent, schema-aware. Safe on both canonical
-- (`raw_dataextraction`) and legacy (`raw`) deployments.
-- Does NOT drop or mutate existing partitions or rows.
-- =============================================================================

DO $$
DECLARE
    target_rel TEXT;
    target_schema TEXT;
    target_table TEXT;
    part_prefix TEXT;
    default_part TEXT;
    yr INT;
    q_start TEXT;
    q_end TEXT;
    q_num INT;
    part_name TEXT;
    rel_kind CHAR;
    targets TEXT[][] := ARRAY[
        ARRAY['kg_observation',     'observation_metadata', 'obs_meta',         'obs_meta_default'],
        ARRAY['raw_dataextraction', 'scraper_payloads',     'scraper_payloads', 'scraper_payloads_default'],
        ARRAY['raw',                'scraper_payloads',     'scraper_payloads', 'scraper_payloads_default']
    ];
    i INT;
BEGIN
    FOR i IN 1..array_length(targets, 1) LOOP
        target_schema := targets[i][1];
        target_table  := targets[i][2];
        part_prefix   := targets[i][3];
        default_part  := targets[i][4];
        target_rel    := target_schema || '.' || target_table;

        SELECT c.relkind INTO rel_kind
        FROM pg_class c
        JOIN pg_namespace n ON c.relnamespace = n.oid
        WHERE n.nspname = target_schema AND c.relname = target_table;

        IF rel_kind IS DISTINCT FROM 'p' THEN
            RAISE NOTICE 'Skipping %.% (not present or not partitioned)', target_schema, target_table;
            CONTINUE;
        END IF;

        -- Pre-allocate 2027 and 2028 quarterly partitions.
        FOR yr IN 2027..2028 LOOP
            FOR q_num IN 1..4 LOOP
                q_start := format('%s-%s-01', yr, lpad(((q_num - 1) * 3 + 1)::TEXT, 2, '0'));
                IF q_num < 4 THEN
                    q_end := format('%s-%s-01', yr, lpad((q_num * 3 + 1)::TEXT, 2, '0'));
                ELSE
                    q_end := format('%s-01-01', yr + 1);
                END IF;
                part_name := format('%s_%s_q%s', part_prefix, yr, q_num);

                IF NOT EXISTS (
                    SELECT 1
                    FROM pg_class c
                    JOIN pg_namespace n ON c.relnamespace = n.oid
                    WHERE n.nspname = target_schema AND c.relname = part_name
                ) THEN
                    EXECUTE format(
                        'CREATE TABLE IF NOT EXISTS %I.%I PARTITION OF %I.%I FOR VALUES FROM (%L) TO (%L)',
                        target_schema, part_name, target_schema, target_table, q_start, q_end
                    );
                END IF;
            END LOOP;
        END LOOP;

        -- Safety DEFAULT partition prevents unexpected ingestion halts if a cron run lags.
        IF NOT EXISTS (
            SELECT 1
            FROM pg_class c
            JOIN pg_namespace n ON c.relnamespace = n.oid
            WHERE n.nspname = target_schema AND c.relname = default_part
        ) THEN
            EXECUTE format(
                'CREATE TABLE IF NOT EXISTS %I.%I PARTITION OF %I.%I DEFAULT',
                target_schema, default_part, target_schema, target_table
            );
        END IF;
    END LOOP;
END $$;
