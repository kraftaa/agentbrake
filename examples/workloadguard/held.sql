WITH staged AS (
    INSERT INTO probe_effects (effect_id) VALUES ('held') RETURNING effect_id
)
SELECT pg_advisory_xact_lock(2637, 42) FROM staged
