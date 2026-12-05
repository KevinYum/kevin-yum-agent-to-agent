CREATE TABLE workflows_v8 (
  room_id TEXT NOT NULL REFERENCES rooms(room_id),
  workflow_id TEXT NOT NULL DEFAULT 'default',
  seq INTEGER NOT NULL DEFAULT 1,
  archived INTEGER NOT NULL DEFAULT 0,
  template TEXT NOT NULL DEFAULT '',
  status TEXT NOT NULL CHECK(status IN ('draft','active','waiting_gate','done','failed')),
  spec_json TEXT NOT NULL,
  state_json TEXT NOT NULL,
  updated_at INTEGER NOT NULL,
  PRIMARY KEY(room_id, workflow_id)
);
INSERT INTO workflows_v8(room_id,workflow_id,seq,archived,template,status,spec_json,state_json,updated_at)
SELECT room_id,'default',1,0,template,status,spec_json,state_json,updated_at FROM workflows;
DROP TABLE workflows;
ALTER TABLE workflows_v8 RENAME TO workflows;
CREATE UNIQUE INDEX idx_workflows_room_seq ON workflows(room_id, seq);
ALTER TABLE turns ADD COLUMN workflow_id TEXT NOT NULL DEFAULT '';
UPDATE turns SET workflow_id='default' WHERE workflow_node_id!='';
DROP INDEX IF EXISTS idx_turns_room_node;
CREATE INDEX idx_turns_room_wf_node ON turns(room_id, workflow_id, workflow_node_id);
UPDATE meta SET value='8' WHERE key='compat_min';
