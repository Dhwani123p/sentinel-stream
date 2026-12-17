CREATE TABLE IF NOT EXISTS decisions (
    trans_num            TEXT PRIMARY KEY,
    card_id              TEXT NOT NULL,
    score                DOUBLE PRECISION NOT NULL,
    challenger_score     DOUBLE PRECISION,
    action               TEXT NOT NULL CHECK (action IN ('APPROVE', 'REVIEW', 'BLOCK')),
    rules_fired          TEXT[] NOT NULL DEFAULT '{}',
    model_version        TEXT NOT NULL,
    feature_staleness_ms BIGINT NOT NULL,
    decision_time        TIMESTAMPTZ NOT NULL,
    degraded             BOOLEAN NOT NULL DEFAULT FALSE,
    inserted_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS decisions_action_time ON decisions (action, decision_time DESC);

CREATE TABLE IF NOT EXISTS labels (
    trans_num  TEXT PRIMARY KEY,
    is_fraud   BOOLEAN NOT NULL,
    label_time TIMESTAMPTZ NOT NULL,
    source     TEXT NOT NULL
);
