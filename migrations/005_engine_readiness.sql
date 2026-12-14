-- Schema v5: engine readiness.
--
-- conversations.last_activity_at and members.read_seq are deliberately left
-- unindexed so that the per-send and mark-read updates stay HOT.

ALTER TABLE conversations
 ADD COLUMN last_activity_at timestamptz;

ALTER TABLE members
 ADD COLUMN read_seq bigint NOT NULL DEFAULT 0 CONSTRAINT members_read_seq_nonnegative CHECK (read_seq >= 0),
 ADD COLUMN joined_at timestamptz;

-- Existing members start fully read so retained history does not become unread.
UPDATE members m
 SET read_seq = c.last_seq, joined_at = c.created_at
 FROM conversations c
 WHERE c.app = m.app AND c.id = m.conversation;

ALTER TABLE members
 ALTER COLUMN joined_at SET NOT NULL,
 ALTER COLUMN joined_at SET DEFAULT now(),
 ADD CONSTRAINT members_joined_at_finite CHECK (isfinite(joined_at));

CREATE INDEX members_principal_inbox ON members (app, principal, conversation);

-- Full, not partial: group deletion and foreign key checks cover every status.
CREATE INDEX invitations_conversation_lookup ON invitations (app, conversation);

ALTER TABLE messages
 ALTER COLUMN body DROP NOT NULL,
 DROP CONSTRAINT messages_body_check,
 ADD COLUMN created_at timestamptz,
 ADD COLUMN redacted_at timestamptz,
 ADD COLUMN reply_to_seq bigint,
 ADD COLUMN mentions text[] COLLATE "C" NOT NULL DEFAULT '{}'::text[],
 ADD COLUMN metadata jsonb,
 ADD COLUMN send_hash text COLLATE "C";

-- created_at comes from the event written in the same transaction as the
-- message, never from the upgrade time, which would reopen the recall window.
-- send_hash uses the messaging/send/v1 framing of a send with no reply,
-- mentions or metadata.
UPDATE messages m
SET created_at = COALESCE(
      (SELECT o.created_at FROM outbox o
       WHERE o.app = m.app AND o.conversation = m.conversation
         AND o.seq = m.seq AND o.event_type = 'message.created.v1'),
      c.created_at,
      statement_timestamp()
    ),
    send_hash = encode(
      sha256(
        convert_to('messaging/send/v1', 'UTF8')
        || '\x00'::bytea
        || uuid_send(m.id)
        || int4send(octet_length(m.body))
        || convert_to(m.body, 'UTF8')
        || '\x00'::bytea
        || int8send(0)
        || int4send(0)
        || '\x00'::bytea
        || int4send(0)
      ),
      'hex'
    )
FROM conversations c
WHERE c.app = m.app AND c.id = m.conversation;

-- The text type cannot hold a NUL byte, so the body needs no explicit NUL check
-- (and chr(0) raises an error rather than producing one to compare against).
ALTER TABLE messages
  ALTER COLUMN created_at SET NOT NULL,
  ALTER COLUMN created_at SET DEFAULT now(),
  ALTER COLUMN send_hash SET NOT NULL,
  ADD CONSTRAINT messages_finite_timestamps CHECK (
    isfinite(created_at)
    AND (redacted_at IS NULL OR (isfinite(redacted_at) AND redacted_at >= created_at))
  ),
  ADD CONSTRAINT messages_send_hash_hex CHECK (send_hash ~ '^[0-9a-f]{64}$'),
  ADD CONSTRAINT messages_reply_to_bounds CHECK (
    reply_to_seq IS NULL OR (reply_to_seq > 0 AND reply_to_seq < seq)
  ),
  ADD CONSTRAINT messages_mentions_bounds CHECK (
    cardinality(mentions) <= 32
    AND array_position(mentions, NULL) IS NULL
    AND (array_ndims(mentions) IS NULL OR array_ndims(mentions) = 1)
  ),
  ADD CONSTRAINT messages_metadata_object CHECK (
    metadata IS NULL OR (jsonb_typeof(metadata) = 'object' AND pg_column_size(metadata) <= 8192)
  ),
  ADD CONSTRAINT messages_redaction_state CHECK (
    (redacted_at IS NULL
      AND body IS NOT NULL
      AND octet_length(body) BETWEEN 1 AND 8192)
    OR
    (redacted_at IS NOT NULL
      AND body IS NULL
      AND reply_to_seq IS NULL
      AND cardinality(mentions) = 0
      AND metadata IS NULL)
  ),
  -- NO ACTION (the default), not RESTRICT: a single statement must be able to
  -- delete a whole conversation's messages, replies and targets together.
  ADD CONSTRAINT messages_reply_to_fk
    FOREIGN KEY (app, conversation, reply_to_seq)
    REFERENCES messages (app, conversation, seq);

CREATE INDEX messages_reply_to_lookup
  ON messages (app, conversation, reply_to_seq)
  WHERE reply_to_seq IS NOT NULL;

UPDATE conversations c
 SET last_activity_at = GREATEST(c.created_at, COALESCE(
   (SELECT MAX(m.created_at) FROM messages m WHERE m.app = c.app AND m.conversation = c.id),
   c.created_at));

ALTER TABLE conversations
 ALTER COLUMN last_activity_at SET NOT NULL,
 ALTER COLUMN last_activity_at SET DEFAULT now(),
 ADD CONSTRAINT conversations_last_activity_finite CHECK (isfinite(last_activity_at) AND last_activity_at >= created_at);

ALTER TABLE outbox
  DROP CONSTRAINT outbox_valid_identifiers,
  ADD CONSTRAINT outbox_valid_identifiers CHECK (
    (app COLLATE "C") ~ '^[A-Za-z0-9._-]{1,128}$'
    AND (event_type COLLATE "C") IN ('message.created.v1', 'message.redacted.v1')
    AND seq > 0
  );

-- Provision keys of deleted groups. A retired key is never provisioned again.
CREATE TABLE retired_provision_keys (
  app text NOT NULL,
  provision_creator text COLLATE "C" NOT NULL
    CHECK (provision_creator ~ '^service:[A-Za-z0-9._-]{1,128}$'),
  client_key text COLLATE "C" NOT NULL
    CHECK (client_key ~ '^[A-Za-z0-9._-]{1,128}$'),
  provision_hash text COLLATE "C" NOT NULL
    CHECK (provision_hash ~ '^[0-9a-f]{64}$'),
  retired_at timestamptz NOT NULL DEFAULT now() CHECK (isfinite(retired_at)),
  PRIMARY KEY (app, provision_creator, client_key)
);
