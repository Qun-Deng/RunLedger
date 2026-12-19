-- RunLedger V3 migration: store idle_ttl_seconds explicitly on runs so active Steps
-- can refresh idle_expires_at = min(now() + idle_ttl_seconds, deadline_at) without
-- polluting user-visible runs.metadata.
ALTER TABLE runs
    ADD COLUMN idle_ttl_seconds INT CHECK (idle_ttl_seconds IS NULL OR idle_ttl_seconds > 0);
