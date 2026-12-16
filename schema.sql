-- Apply once in a dedicated verifier database. Use a migration role.
BEGIN;
CREATE TABLE bindings (
    binding_id uuid PRIMARY KEY,
    version bigint NOT NULL CHECK (version > 0),
    handle text CHECK (octet_length(handle) BETWEEN 1 AND 128),
    customer_id text CHECK (customer_id ~ '^CST_[a-zA-Z0-9_-]{1,160}$'),
    state text NOT NULL DEFAULT 'pending' CHECK (state IN
      ('inactive','pending','verified','suspect','changed','unavailable','invalid_format','needs_link')),
    reason text NOT NULL DEFAULT 'new',
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts BETWEEN 0 AND 3),
    checked_at timestamptz,
    verified_at timestamptz,
    mismatch_at timestamptz,
    due_at timestamptz,
    lease_until timestamptz,
    fence bigint NOT NULL DEFAULT 0,
    revision bigint NOT NULL DEFAULT 0,
    CHECK ((handle IS NULL) = (state = 'inactive')),
    CHECK (handle IS NOT NULL OR customer_id IS NULL),
    CHECK ((due_at IS NULL) = (state IN ('inactive','needs_link','invalid_format','unavailable')))
);
CREATE INDEX bindings_due ON bindings (due_at, binding_id) WHERE due_at IS NOT NULL;
CREATE INDEX bindings_review ON bindings (state) WHERE state IN
    ('suspect','changed','unavailable','invalid_format','needs_link');

-- An upstream adapter calls this on trusted enrollment, edit or unlink.
-- Tombstones retain the version to reject late replays, without retaining PII.
CREATE FUNCTION set_binding(id uuid, v bigint, tag text, customer text) RETURNS void
LANGUAGE sql AS $$
    INSERT INTO bindings(binding_id,version,handle,customer_id,state,due_at)
    VALUES(id,v,tag,customer,CASE WHEN tag IS NULL THEN 'inactive' ELSE 'pending' END,
           CASE WHEN tag IS NOT NULL THEN now() END)
    ON CONFLICT (binding_id) DO UPDATE SET
        version=excluded.version,handle=excluded.handle,customer_id=excluded.customer_id,
        state=excluded.state,due_at=excluded.due_at,attempts=0,reason='new',
        checked_at=NULL,verified_at=NULL,mismatch_at=NULL,lease_until=NULL,fence=bindings.fence+1,revision=0
    WHERE bindings.version < excluded.version;
$$;

-- A single row serializes admission only. No transaction spans a provider call.
CREATE TABLE provider_gate (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    client_scope text,
    failures integer NOT NULL DEFAULT 0,
    next_slot timestamptz NOT NULL DEFAULT now(),
    paused_until timestamptz NOT NULL DEFAULT now()
);
INSERT INTO provider_gate DEFAULT VALUES;

CREATE TABLE outbox (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    binding_id uuid NOT NULL REFERENCES bindings,
    version bigint NOT NULL,
    revision bigint NOT NULL,
    state text NOT NULL,
    reason text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    due_at timestamptz NOT NULL DEFAULT now(),
    attempts integer NOT NULL DEFAULT 0,
    UNIQUE(binding_id,version,revision)
);
CREATE INDEX outbox_due ON outbox(due_at,event_id);
CREATE INDEX outbox_age ON outbox(created_at);
COMMIT;
