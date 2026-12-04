ALTER TABLE model_health RENAME TO model_health_v3;
CREATE TABLE model_health (
 hour INTEGER NOT NULL, node TEXT NOT NULL, runner TEXT NOT NULL, provider TEXT NOT NULL DEFAULT '', model TEXT NOT NULL,
 turns INTEGER NOT NULL, errors INTEGER NOT NULL, interrupted INTEGER NOT NULL,
 fair_share INTEGER NOT NULL, queue INTEGER NOT NULL, reconnect INTEGER NOT NULL,
 http INTEGER NOT NULL, timeout INTEGER NOT NULL, max_wait REAL NOT NULL, slow_wait_count INTEGER NOT NULL,
 PRIMARY KEY(hour,node,runner,provider,model)
);
INSERT INTO model_health
(hour,node,runner,provider,model,turns,errors,interrupted,fair_share,queue,reconnect,http,timeout,max_wait,slow_wait_count)
SELECT hour,node,runner,'',model,turns,errors,interrupted,fair_share,queue,reconnect,http,timeout,max_wait,slow_wait_count
FROM model_health_v3;
DROP TABLE model_health_v3;
CREATE INDEX IF NOT EXISTS idx_events_room_time ON events(room_id, created_at);
CREATE INDEX IF NOT EXISTS idx_events_turn_kind ON events(turn_id, kind);
UPDATE meta SET value='4' WHERE key='compat_min';
