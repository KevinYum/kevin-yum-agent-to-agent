CREATE TABLE model_request_metrics_1m (
    node TEXT NOT NULL,
    run_epoch TEXT NOT NULL,
    turn_id TEXT NOT NULL,
    runner TEXT NOT NULL,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    minute INTEGER NOT NULL,
    ok INTEGER NOT NULL DEFAULT 0,
    err INTEGER NOT NULL DEFAULT 0,
    fair_share INTEGER NOT NULL DEFAULT 0,
    queue INTEGER NOT NULL DEFAULT 0,
    http INTEGER NOT NULL DEFAULT 0,
    timeout INTEGER NOT NULL DEFAULT 0,
    quota INTEGER NOT NULL DEFAULT 0,
    reconnect INTEGER NOT NULL DEFAULT 0,
    other INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(node, run_epoch, turn_id, runner, provider, model, minute)
);
CREATE INDEX idx_req_metrics_minute ON model_request_metrics_1m(minute, runner, provider, model);
UPDATE meta SET value='7' WHERE key='compat_min';
