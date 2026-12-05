ALTER TABLE model_health ADD COLUMN quota INTEGER NOT NULL DEFAULT 0;
ALTER TABLE model_health ADD COLUMN affected_turns INTEGER NOT NULL DEFAULT 0;
ALTER TABLE model_health ADD COLUMN classified_turns INTEGER NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS idx_events_kind ON events(kind);
UPDATE meta SET value='5' WHERE key='compat_min';
