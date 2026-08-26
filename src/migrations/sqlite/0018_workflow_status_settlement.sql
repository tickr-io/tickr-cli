ALTER TABLE workflows ADD COLUMN application_effect_id TEXT;
ALTER TABLE workflows ADD COLUMN application_result JSON CHECK (application_result IS NULL OR json_valid(application_result));

CREATE UNIQUE INDEX workflows_application_effect_id_idx
    ON workflows (application_effect_id)
    WHERE application_effect_id IS NOT NULL;

CREATE TABLE relay_recipient_fences (
    tenant_id UUID PRIMARY KEY NOT NULL,
    tenant_slug TEXT NOT NULL,
    formation_profile TEXT NOT NULL,
    expiry_operation_id UUID NOT NULL,
    drain_deadline TIMESTAMP_MICROS NOT NULL,
    generation INTEGER NOT NULL CHECK (generation > 0),
    installed_at TIMESTAMP_MICROS NOT NULL DEFAULT (CAST((julianday('now') - 2440587.5) * 86400000000 AS INTEGER))
);

CREATE TABLE relay_accepted_effects (
    effect_id TEXT PRIMARY KEY NOT NULL,
    source_adapter TEXT NOT NULL,
    effect_kind INTEGER NOT NULL,
    payload_fingerprint TEXT,
    tenant_id UUID NOT NULL,
    fence_generation INTEGER NOT NULL CHECK (fence_generation > 0),
    accepted_at TIMESTAMP_MICROS NOT NULL DEFAULT (CAST((julianday('now') - 2440587.5) * 86400000000 AS INTEGER)),
    FOREIGN KEY (tenant_id) REFERENCES relay_recipient_fences(tenant_id) ON DELETE CASCADE
);
