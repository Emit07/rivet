-- The effect store. See PLAN.md §6 "Effect DB".
--
-- This schema is in a different database from the queue on purpose. A crash
-- between "write the effect" and "write the ack" cannot be removed, so one of
-- the two stores must be the truth about whether the effect happened. This one
-- is, because the effect row and the dedup row commit together.

CREATE TABLE effects (
    id         BIGSERIAL PRIMARY KEY,
    task_id    BIGINT      NOT NULL,
    payload    JSONB       NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The verifier counts effects per task (S1: one task, one effect maximum).
CREATE INDEX effects_task ON effects (task_id);

CREATE TABLE dedup (
    -- "{queue}:{idem_key}". Task keys are unique per queue, this table dedups
    -- globally, so the queue name must be part of the key (F15).
    idem_key   TEXT        PRIMARY KEY,
    effect_id  BIGINT      NOT NULL REFERENCES effects(id),
    -- The answer that delivery 1 got. Delivery 2 to delivery N get this same
    -- answer, which is what makes a replay a no-op and not an error.
    response   JSONB       NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
