-- Schema v6: durable member-scoped event consumption.
--
-- Adds members.joined_seq (backfilled to 0 for existing rows) and five tables:
-- app_event_streams, durable_events, durable_event_targets,
-- consumer_subscriptions, and consumer_deliveries.
--
-- durable_events intentionally holds no foreign keys to conversations,
-- messages, outbox, or app_event_streams so hard group deletion remains clean
-- and hot room writers never take FOR KEY SHARE locks on app_event_streams.

ALTER TABLE members
  ADD COLUMN joined_seq bigint NOT NULL DEFAULT 0
    CONSTRAINT members_joined_seq_nonnegative CHECK (joined_seq >= 0);

CREATE TABLE app_event_streams (
  app text COLLATE "C" PRIMARY KEY
    CHECK (app ~ '^[A-Za-z0-9._-]{1,128}$'),
  last_event_seq bigint NOT NULL DEFAULT 0
    CHECK (last_event_seq >= 0),
  trim_seq bigint NOT NULL DEFAULT 0
    CHECK (trim_seq >= 0 AND trim_seq <= last_event_seq),
  trimmed_at timestamptz
    CHECK (trimmed_at IS NULL OR isfinite(trimmed_at)),
  updated_at timestamptz NOT NULL DEFAULT now()
    CHECK (isfinite(updated_at))
);

INSERT INTO app_event_streams (app)
  SELECT DISTINCT app FROM conversations
  ON CONFLICT (app) DO NOTHING;

CREATE TABLE durable_events (
  insert_order bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  event_id uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),
  app text COLLATE "C" NOT NULL
    CHECK (app ~ '^[A-Za-z0-9._-]{1,128}$'),
  event_seq bigint
    CHECK (event_seq IS NULL OR event_seq > 0),
  event_type text COLLATE "C" NOT NULL
    CHECK (event_type IN (
      'message.created.v1',
      'message.redacted.v1',
      'conversation.deleted.v1',
      'member.added.v1',
      'member.removed.v1'
    )),
  conversation uuid NOT NULL,
  conversation_kind text COLLATE "C" NOT NULL
    CHECK (conversation_kind IN ('direct', 'group')),
  seq bigint NOT NULL
    CHECK (seq >= 0),
  message_id uuid,
  sender text COLLATE "C"
    CHECK (sender IS NULL OR sender ~ '^(human|agent|service):[A-Za-z0-9._-]{1,128}$'),
  reply_to_seq bigint
    CHECK (reply_to_seq IS NULL OR (reply_to_seq > 0 AND reply_to_seq < seq)),
  mentions text[] COLLATE "C" NOT NULL DEFAULT '{}'::text[]
    CHECK (
      cardinality(mentions) <= 32
      AND array_position(mentions, NULL) IS NULL
      AND (array_ndims(mentions) IS NULL OR array_ndims(mentions) = 1)
    ),
  created_at timestamptz NOT NULL DEFAULT now()
    CHECK (isfinite(created_at)),
  CONSTRAINT durable_events_shape CHECK (
    (event_type = 'message.created.v1'
      AND seq > 0 AND message_id IS NOT NULL AND sender IS NOT NULL)
    OR (event_type = 'message.redacted.v1'
      AND seq > 0 AND message_id IS NOT NULL AND sender IS NOT NULL
      AND reply_to_seq IS NULL AND cardinality(mentions) = 0)
    OR (event_type IN ('member.added.v1', 'member.removed.v1')
      AND message_id IS NULL AND sender IS NULL
      AND reply_to_seq IS NULL AND cardinality(mentions) = 0)
    OR (event_type = 'conversation.deleted.v1'
      AND conversation_kind = 'group'
      AND message_id IS NULL AND sender IS NULL
      AND reply_to_seq IS NULL AND cardinality(mentions) = 0)
  )
);

CREATE UNIQUE INDEX durable_events_app_seq
  ON durable_events (app, event_seq)
  WHERE event_seq IS NOT NULL;

CREATE INDEX durable_events_unsequenced
  ON durable_events (app, insert_order)
  WHERE event_seq IS NULL;

CREATE INDEX durable_events_room_stream
  ON durable_events (app, conversation, event_seq)
  WHERE event_seq IS NOT NULL AND event_type IN ('message.created.v1', 'message.redacted.v1');

CREATE INDEX durable_events_retention
  ON durable_events (app, created_at, event_seq)
  WHERE event_seq IS NOT NULL;

CREATE TABLE durable_event_targets (
  insert_order bigint NOT NULL
    REFERENCES durable_events(insert_order) ON DELETE CASCADE,
  app text COLLATE "C" NOT NULL
    CHECK (app ~ '^[A-Za-z0-9._-]{1,128}$'),
  principal text COLLATE "C" NOT NULL
    CHECK (principal ~ '^(human|agent|service):[A-Za-z0-9._-]{1,128}$'),
  PRIMARY KEY (insert_order, principal)
);

CREATE INDEX durable_event_targets_principal
  ON durable_event_targets (app, principal, insert_order);

CREATE TABLE consumer_subscriptions (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  app text COLLATE "C" NOT NULL
    CHECK (app ~ '^[A-Za-z0-9._-]{1,128}$'),
  name text COLLATE "C" NOT NULL
    CHECK (name ~ '^[A-Za-z0-9._-]{1,128}$'),
  principal text COLLATE "C",
  scope_kind text COLLATE "C" NOT NULL
    CHECK (scope_kind IN ('member', 'app')),
  event_types text[] COLLATE "C" NOT NULL
    CHECK (
      cardinality(event_types) BETWEEN 1 AND 16
      AND array_position(event_types, NULL) IS NULL
      AND (array_ndims(event_types) IS NULL OR array_ndims(event_types) = 1)
    ),
  start_mode text COLLATE "C" NOT NULL
    CHECK (start_mode IN ('head', 'join_floor')),
  start_seq bigint NOT NULL
    CHECK (start_seq >= 0),
  created_head_seq bigint NOT NULL
    CHECK (created_head_seq >= start_seq),
  scan_seq bigint NOT NULL
    CHECK (scan_seq >= start_seq),
  ack_seq bigint NOT NULL
    CHECK (ack_seq >= start_seq AND ack_seq <= scan_seq),
  max_attempts integer NOT NULL DEFAULT 5
    CHECK (max_attempts BETWEEN 1 AND 20),
  default_visibility_ms integer NOT NULL DEFAULT 30000
    CHECK (default_visibility_ms BETWEEN 1000 AND 300000),
  created_at timestamptz NOT NULL DEFAULT now()
    CHECK (isfinite(created_at)),
  updated_at timestamptz NOT NULL DEFAULT now()
    CHECK (isfinite(updated_at)),
  CONSTRAINT consumer_subscriptions_scope_principal CHECK (
    (scope_kind = 'member' AND principal IS NOT NULL AND principal ~ '^agent:[A-Za-z0-9._-]{1,128}$')
    OR (scope_kind = 'app' AND principal IS NULL)
  )
);

CREATE UNIQUE INDEX consumer_subscriptions_member_unique
  ON consumer_subscriptions (app, principal)
  WHERE scope_kind = 'member';

CREATE UNIQUE INDEX consumer_subscriptions_app_unique
  ON consumer_subscriptions (app, name)
  WHERE scope_kind = 'app';

CREATE TABLE consumer_deliveries (
  subscription_id uuid NOT NULL
    REFERENCES consumer_subscriptions(id) ON DELETE CASCADE,
  app text COLLATE "C" NOT NULL
    CHECK (app ~ '^[A-Za-z0-9._-]{1,128}$'),
  event_seq bigint NOT NULL
    CHECK (event_seq > 0),
  event_id uuid NOT NULL,
  event_type text COLLATE "C" NOT NULL
    CHECK (event_type IN (
      'message.created.v1',
      'message.redacted.v1',
      'conversation.deleted.v1',
      'member.added.v1',
      'member.removed.v1'
    )),
  conversation uuid NOT NULL,
  conversation_kind text COLLATE "C" NOT NULL
    CHECK (conversation_kind IN ('direct', 'group')),
  seq bigint NOT NULL
    CHECK (seq >= 0),
  message_id uuid,
  sender text COLLATE "C"
    CHECK (sender IS NULL OR sender ~ '^(human|agent|service):[A-Za-z0-9._-]{1,128}$'),
  reply_to_seq bigint
    CHECK (reply_to_seq IS NULL OR (reply_to_seq > 0 AND reply_to_seq < seq)),
  mentions text[] COLLATE "C" NOT NULL DEFAULT '{}'::text[]
    CHECK (
      cardinality(mentions) <= 32
      AND array_position(mentions, NULL) IS NULL
      AND (array_ndims(mentions) IS NULL OR array_ndims(mentions) = 1)
    ),
  event_created_at timestamptz NOT NULL
    CHECK (isfinite(event_created_at)),
  state text COLLATE "C" NOT NULL
    CHECK (state IN ('pending', 'leased', 'acked', 'quarantined', 'revoked', 'deleted')),
  attempt_count integer NOT NULL DEFAULT 0
    CHECK (attempt_count >= 0),
  requeue_count integer NOT NULL DEFAULT 0
    CHECK (requeue_count >= 0),
  requeued_from_terminal boolean NOT NULL DEFAULT false,
  next_attempt_at timestamptz
    CHECK (next_attempt_at IS NULL OR isfinite(next_attempt_at)),
  leased_until timestamptz
    CHECK (leased_until IS NULL OR isfinite(leased_until)),
  lease_token uuid,
  acked_lease_token uuid,
  last_error_code text COLLATE "C"
    CHECK (last_error_code IS NULL OR last_error_code ~ '^[a-z0-9_.-]{1,64}$'),
  created_at timestamptz NOT NULL DEFAULT now()
    CHECK (isfinite(created_at)),
  updated_at timestamptz NOT NULL DEFAULT now()
    CHECK (isfinite(updated_at)),
  terminal_at timestamptz
    CHECK (terminal_at IS NULL OR isfinite(terminal_at)),
  PRIMARY KEY (subscription_id, event_seq),
  UNIQUE (subscription_id, event_id),
  CONSTRAINT consumer_deliveries_state_machine CHECK (
    (state = 'pending'
      AND next_attempt_at IS NOT NULL
      AND lease_token IS NULL
      AND leased_until IS NULL
      AND terminal_at IS NULL
      AND acked_lease_token IS NULL)
    OR (state = 'leased'
      AND next_attempt_at IS NULL
      AND lease_token IS NOT NULL
      AND leased_until IS NOT NULL
      AND attempt_count > 0
      AND terminal_at IS NULL
      AND acked_lease_token IS NULL)
    OR (state = 'acked'
      AND next_attempt_at IS NULL
      AND lease_token IS NULL
      AND leased_until IS NULL
      AND terminal_at IS NOT NULL
      AND acked_lease_token IS NOT NULL)
    OR (state IN ('quarantined', 'revoked', 'deleted')
      AND next_attempt_at IS NULL
      AND lease_token IS NULL
      AND leased_until IS NULL
      AND terminal_at IS NOT NULL
      AND acked_lease_token IS NULL)
  )
);

CREATE UNIQUE INDEX consumer_deliveries_one_active_lease
  ON consumer_deliveries (subscription_id, conversation)
  WHERE state = 'leased';

CREATE INDEX consumer_deliveries_fifo_head
  ON consumer_deliveries (subscription_id, conversation, event_seq)
  WHERE state IN ('pending', 'leased');

CREATE INDEX consumer_deliveries_active_leases
  ON consumer_deliveries (subscription_id, leased_until)
  WHERE state = 'leased';

CREATE INDEX consumer_deliveries_quarantine_page
  ON consumer_deliveries (subscription_id, terminal_at DESC, event_seq DESC)
  WHERE state = 'quarantined';

CREATE INDEX consumer_deliveries_terminal_sweep
  ON consumer_deliveries (app, terminal_at)
  WHERE state IN ('acked', 'quarantined', 'revoked', 'deleted');

CREATE INDEX consumer_deliveries_app_stats
  ON consumer_deliveries (app, state)
  WHERE state IN ('pending', 'leased', 'quarantined');
