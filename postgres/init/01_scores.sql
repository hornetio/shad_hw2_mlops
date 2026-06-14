CREATE TABLE IF NOT EXISTS scores (
    id BIGSERIAL PRIMARY KEY,
    transaction_id TEXT NOT NULL,
    score DOUBLE PRECISION NOT NULL,
    fraud_flag SMALLINT NOT NULL,
    us_state TEXT,
    merch TEXT,
    cat_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_scores_created_at ON scores (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_scores_us_state ON scores (us_state);
CREATE INDEX IF NOT EXISTS idx_scores_merch ON scores (merch);
CREATE INDEX IF NOT EXISTS idx_scores_cat_id ON scores (cat_id);

CREATE OR REPLACE VIEW score_events AS
SELECT
    id,
    transaction_id,
    score,
    fraud_flag,
    us_state,
    merch,
    cat_id,
    created_at
FROM scores;
