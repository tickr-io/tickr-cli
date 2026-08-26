ALTER TABLE relay_accepted_effects
    ADD COLUMN settlement TEXT
    CHECK (settlement IS NULL OR settlement IN ('applied', 'tenant_expired'));
