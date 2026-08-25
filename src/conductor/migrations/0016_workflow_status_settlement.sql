ALTER TABLE public.workflows
    ADD COLUMN application_effect_id text,
    ADD COLUMN application_result jsonb;

CREATE UNIQUE INDEX workflows_application_effect_id_idx
    ON public.workflows (application_effect_id)
    WHERE application_effect_id IS NOT NULL;

CREATE TABLE public.relay_recipient_fences (
    tenant_id uuid PRIMARY KEY,
    tenant_slug text NOT NULL,
    formation_profile text NOT NULL,
    expiry_operation_id uuid NOT NULL,
    drain_deadline timestamp with time zone NOT NULL,
    generation bigint NOT NULL CHECK (generation > 0),
    installed_at timestamp with time zone NOT NULL DEFAULT now()
);

CREATE TABLE public.relay_accepted_effects (
    effect_id text PRIMARY KEY,
    source_adapter text NOT NULL,
    effect_kind integer NOT NULL,
    payload_fingerprint text,
    tenant_id uuid NOT NULL,
    fence_generation bigint NOT NULL CHECK (fence_generation > 0),
    accepted_at timestamp with time zone NOT NULL DEFAULT now(),
    FOREIGN KEY (tenant_id) REFERENCES public.relay_recipient_fences(tenant_id) ON DELETE CASCADE
);
