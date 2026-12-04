CREATE TABLE conversations (
 app text NOT NULL, id uuid NOT NULL DEFAULT gen_random_uuid(),
 kind text NOT NULL CHECK (kind IN ('direct','group')),
 visibility text NOT NULL CHECK (visibility IN ('public','private')),
 admission text NOT NULL CHECK (admission IN ('open','managed')),
 direct_pair text,
 last_seq bigint NOT NULL DEFAULT 0 CHECK(last_seq >= 0),
 PRIMARY KEY(app,id), UNIQUE(app,direct_pair),
 CHECK ((kind='group' AND direct_pair IS NULL) OR
        (kind='direct' AND direct_pair IS NOT NULL AND visibility='private' AND admission='managed'))
);
CREATE TABLE members (
 app text NOT NULL, conversation uuid NOT NULL, principal text NOT NULL,
 role text NOT NULL DEFAULT 'member' CHECK(role IN ('member','manager')),
 PRIMARY KEY(app,conversation,principal),
 FOREIGN KEY(app,conversation) REFERENCES conversations(app,id)
);
CREATE TABLE messages (
 app text NOT NULL, conversation uuid NOT NULL, seq bigint NOT NULL CHECK(seq>0),
 id uuid NOT NULL DEFAULT gen_random_uuid() UNIQUE, sender text NOT NULL,
 client_key text NOT NULL, body text NOT NULL CHECK(octet_length(body) BETWEEN 1 AND 8192),
 PRIMARY KEY(app,conversation,seq), UNIQUE(app,conversation,sender,client_key),
 FOREIGN KEY(app,conversation) REFERENCES conversations(app,id)
);
-- Identity and audience references only. Body retrieval always requires membership.
CREATE TABLE outbox (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(), event_type text NOT NULL,
 app text NOT NULL, conversation uuid NOT NULL, seq bigint NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(), published_at timestamptz,
 UNIQUE(app,conversation,seq,event_type),
 FOREIGN KEY(app,conversation,seq) REFERENCES messages(app,conversation,seq)
);
