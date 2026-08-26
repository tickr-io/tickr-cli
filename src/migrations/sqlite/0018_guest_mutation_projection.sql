ALTER TABLE relay_recipient_fences ADD COLUMN lease_deadline TIMESTAMP_MICROS;
ALTER TABLE relay_recipient_fences ADD COLUMN guest_lifecycle TEXT
    CHECK (guest_lifecycle IS NULL OR guest_lifecycle IN ('active', 'draining', 'fenced', 'expired'));
