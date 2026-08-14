-- rivet queue schema. See PLAN.md §6.
--
-- There is no 'claimed' state on purpose. A claimed task is a 'pending' task
-- whose visible_at is in the future. That collapses "runnable now" and
-- "lease expired, take it back" into one indexed predicate, so recovery rides
-- on the normal claim path and needs no reaper daemon and no leader election.

CREATE TYPE task_state AS ENUM ('pending', 'done', 'dead');

CREATE TABLE tasks (
    id            BIGSERIAL PRIMARY KEY,
    queue         TEXT        NOT NULL DEFAULT 'default',
    kind          TEXT        NOT NULL,
    payload       JSONB       NOT NULL,
    -- Caller-supplied. Travels unchanged to the effect store as
    -- "{queue}:{idem_key}" (F15), which is what makes the effect exactly-once.
    idem_key      TEXT        NOT NULL,
    state         task_state  NOT NULL DEFAULT 'pending',
    attempts      INT         NOT NULL DEFAULT 0,
    max_attempts  INT         NOT NULL DEFAULT 5,
    -- Both the schedule and the lease deadline. Always written as
    -- now() + interval by the server, never by a worker clock (F5).
    visible_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Fencing token. Only a claim bumps it; a heartbeat must not (F2).
    lease_epoch   BIGINT      NOT NULL DEFAULT 0,
    lease_owner   TEXT,
    last_error    TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- F11: the same key with different work is rejected loudly at enqueue time
-- rather than silently at execution time.
CREATE UNIQUE INDEX tasks_idem_uniq ON tasks (queue, idem_key);

-- The one index the claim statement needs. Partial on state='pending' so done
-- and dead rows leave it entirely; leading (queue, visible_at) makes the claim
-- a range scan rather than a filter over every in-flight and delayed row.
CREATE INDEX tasks_claimable ON tasks (queue, visible_at) WHERE state = 'pending';
