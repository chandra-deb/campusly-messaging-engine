ALTER TABLE conversations
 ADD COLUMN created_at timestamptz NOT NULL DEFAULT now() CHECK (isfinite(created_at)),
 ADD COLUMN provision_creator text COLLATE "C",
 ADD COLUMN client_key text COLLATE "C",
 ADD COLUMN provision_hash text COLLATE "C",
 ADD CONSTRAINT conversations_provision_fields CHECK (
  num_nonnulls(provision_creator, client_key, provision_hash) = 0
  OR (
   kind = 'group'
   AND num_nonnulls(provision_creator, client_key, provision_hash) = 3
   AND provision_creator ~ '^service:[A-Za-z0-9._-]{1,128}$'
   AND client_key ~ '^[A-Za-z0-9._-]{1,128}$'
   AND provision_hash ~ '^[0-9a-f]{64}$'
  )
 );

CREATE UNIQUE INDEX conversations_provision_key
 ON conversations (app, provision_creator, client_key)
 WHERE client_key IS NOT NULL;

CREATE INDEX conversations_public_page
 ON conversations (app, created_at DESC, id DESC)
 WHERE kind = 'group' AND visibility = 'public';

CREATE INDEX conversations_public_admission_page
 ON conversations (app, admission, created_at DESC, id DESC)
 WHERE kind = 'group' AND visibility = 'public';

CREATE TABLE invitations (
 app text NOT NULL,
 id uuid NOT NULL DEFAULT gen_random_uuid(),
 conversation uuid NOT NULL,
 invitee text COLLATE "C" NOT NULL
  CHECK (invitee ~ '^(human|agent|service):[A-Za-z0-9._-]{1,128}$'),
 inviter text COLLATE "C" NOT NULL
  CHECK (inviter ~ '^(human|agent|service):[A-Za-z0-9._-]{1,128}$'),
 status text NOT NULL DEFAULT 'pending'
  CHECK (status IN ('pending','accepted','declined','revoked','expired','superseded')),
 created_at timestamptz NOT NULL,
 expires_at timestamptz NOT NULL,
 resolved_at timestamptz,
 PRIMARY KEY (app, id),
 FOREIGN KEY (app, conversation) REFERENCES conversations (app, id),
 CHECK (isfinite(created_at) AND isfinite(expires_at) AND expires_at > created_at),
 CHECK (resolved_at IS NULL OR isfinite(resolved_at)),
 CHECK (status <> 'accepted' OR expires_at > resolved_at),
 CHECK ((status = 'pending') = (resolved_at IS NULL))
);

CREATE UNIQUE INDEX invitations_one_pending
 ON invitations (app, conversation, invitee)
 WHERE status = 'pending';

CREATE INDEX invitations_invitee_pending
 ON invitations (app, invitee, created_at DESC, id DESC)
 WHERE status = 'pending';

CREATE INDEX invitations_conversation_pending
 ON invitations (app, conversation, created_at DESC, id DESC)
 WHERE status = 'pending';
