CREATE TABLE workflows (
  room_id TEXT PRIMARY KEY REFERENCES rooms(room_id),
  template TEXT NOT NULL DEFAULT '',
  status TEXT NOT NULL CHECK(status IN ('draft','active','waiting_gate','done','failed')),
  spec_json TEXT NOT NULL,
  state_json TEXT NOT NULL,
  updated_at INTEGER NOT NULL
);
ALTER TABLE turns ADD COLUMN workflow_node_id TEXT NOT NULL DEFAULT '';
ALTER TABLE outbox ADD COLUMN meta_json TEXT NOT NULL DEFAULT '';
CREATE INDEX idx_turns_room_node ON turns(room_id, workflow_node_id);
UPDATE meta SET value='6' WHERE key='compat_min';
