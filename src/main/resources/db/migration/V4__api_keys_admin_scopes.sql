-- RunLedger V4 migration: allow admin:read and admin:write scopes on non-run-scoped API keys
-- while enforcing at DB level that run-scoped keys can never hold admin scopes.
ALTER TABLE api_keys DROP CONSTRAINT api_keys_scopes_subset;

ALTER TABLE api_keys
    ADD CONSTRAINT api_keys_scopes_subset CHECK (
        scopes <@ ARRAY['runs:create', 'chat:invoke', 'runs:read', 'runs:cancel', 'admin:read', 'admin:write']::text[]
    );

ALTER TABLE api_keys
    ADD CONSTRAINT api_keys_run_scoped_no_admin CHECK (
        run_id IS NULL OR NOT (scopes && ARRAY['admin:read', 'admin:write']::text[])
    );
