ALTER TABLE public.relay_recipient_fences
    ADD COLUMN lease_deadline timestamp with time zone,
    ADD COLUMN guest_lifecycle text;

ALTER TABLE public.relay_recipient_fences
    ADD CONSTRAINT relay_recipient_fences_guest_projection
    CHECK (
        (expiry_operation_id = '00000000-0000-0000-0000-000000000000'::uuid
            AND lease_deadline IS NULL
            AND guest_lifecycle IS NULL)
        OR
        (expiry_operation_id <> '00000000-0000-0000-0000-000000000000'::uuid
            AND lease_deadline IS NOT NULL
            AND lease_deadline < drain_deadline
            AND guest_lifecycle IN ('active', 'draining', 'fenced', 'expired'))
    );
