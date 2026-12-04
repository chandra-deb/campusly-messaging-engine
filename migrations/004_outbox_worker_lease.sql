ALTER TABLE outbox
 ADD COLUMN attempt_count bigint NOT NULL DEFAULT 0,
 ADD COLUMN next_attempt_at timestamptz,
 ADD COLUMN leased_until timestamptz,
 ADD COLUMN lease_token uuid;

UPDATE outbox
 SET next_attempt_at = LEAST(created_at, statement_timestamp())
 WHERE published_at IS NULL AND next_attempt_at IS NULL;

ALTER TABLE outbox
 ALTER COLUMN next_attempt_at SET DEFAULT now(),
 ADD CONSTRAINT outbox_valid_identifiers CHECK (
  (app COLLATE "C") ~ '^[A-Za-z0-9._-]{1,128}$'
  AND (event_type COLLATE "C") = 'message.created.v1'
  AND seq > 0
 ),
 ADD CONSTRAINT outbox_finite_timestamps CHECK (
  isfinite(created_at)
  AND (published_at IS NULL OR isfinite(published_at))
  AND (leased_until IS NULL OR isfinite(leased_until))
  AND (next_attempt_at IS NULL OR isfinite(next_attempt_at))
 ),
 ADD CONSTRAINT outbox_attempt_count_nonnegative CHECK (attempt_count >= 0),
 ADD CONSTRAINT outbox_published_next_attempt CHECK (
  (published_at IS NULL) = (next_attempt_at IS NOT NULL)
 ),
 ADD CONSTRAINT outbox_lease_pair CHECK (
  (lease_token IS NULL) = (leased_until IS NULL)
 ),
 ADD CONSTRAINT outbox_leased_state CHECK (
  lease_token IS NULL
  OR (published_at IS NULL AND attempt_count > 0 AND next_attempt_at = leased_until)
 );

CREATE INDEX outbox_unpublished_claim
 ON outbox (app, next_attempt_at, created_at, id)
 WHERE published_at IS NULL;

CREATE INDEX outbox_unpublished_age
 ON outbox (app, created_at)
 WHERE published_at IS NULL;

CREATE INDEX outbox_active_leases
 ON outbox (app, leased_until)
 WHERE published_at IS NULL AND lease_token IS NOT NULL;
