CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
INSERT INTO meta VALUES ('compat_min', '1');
CREATE TABLE rooms (
 room_id TEXT PRIMARY KEY, slug TEXT NOT NULL, chat_id TEXT NOT NULL UNIQUE,
 kind TEXT NOT NULL CHECK(kind IN ('concierge','task')), persistent INTEGER NOT NULL,
 status TEXT NOT NULL CHECK(status IN ('active','paused','closed')),
 pinned_card_id TEXT NOT NULL, pinned_card_created_at INTEGER NOT NULL,
 workdirs_json TEXT NOT NULL, last_seen_create_time INTEGER NOT NULL
);
CREATE TABLE agents (
 room_id TEXT NOT NULL REFERENCES rooms(room_id), role_id TEXT NOT NULL,
 role_type TEXT NOT NULL CHECK(role_type IN ('coordinator','worker')),
 node TEXT NOT NULL CHECK(node IN ('boe-cn','mac')),
 runner TEXT NOT NULL CHECK(runner IN ('agy','codex','claude')),
 model TEXT NOT NULL, workdir TEXT NOT NULL, worktree_branch TEXT NOT NULL,
 session_id TEXT NOT NULL, session_epoch INTEGER NOT NULL, step_index INTEGER NOT NULL DEFAULT -1,
 playbook TEXT NOT NULL, readonly INTEGER NOT NULL, enabled INTEGER NOT NULL,
 PRIMARY KEY(room_id,role_id)
);
CREATE UNIQUE INDEX one_coordinator ON agents(room_id) WHERE role_type='coordinator';
CREATE TABLE turns (
 turn_id TEXT PRIMARY KEY, room_id TEXT NOT NULL, role_id TEXT NOT NULL,
 phase TEXT NOT NULL CHECK(phase IN ('Queued','Running','Succeeded','Failed','Interrupted')),
 reason TEXT NOT NULL, cause_id TEXT NOT NULL, parent_turn_id TEXT NOT NULL,
 session_epoch INTEGER NOT NULL, trigger TEXT NOT NULL CHECK(trigger IN ('human','dispatch','dispatch_result','timer')),
 preemptible INTEGER NOT NULL, input_ids_json TEXT NOT NULL, prompt TEXT NOT NULL,
 created_at INTEGER NOT NULL, request_json TEXT, result_json TEXT,
 FOREIGN KEY(room_id,role_id) REFERENCES agents(room_id,role_id)
);
CREATE INDEX turn_phase ON turns(phase);
CREATE INDEX turn_cause ON turns(cause_id);
CREATE UNIQUE INDEX one_running_role ON turns(room_id,role_id) WHERE phase='Running';
CREATE TABLE inbox_events (
 message_id TEXT PRIMARY KEY, room_id TEXT NOT NULL REFERENCES rooms(room_id),
 sender_open_id TEXT NOT NULL, source TEXT NOT NULL CHECK(source IN ('human','voice','cli','timer')),
 target_role TEXT NOT NULL, body TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('pending','committed','superseded')),
 committed_by_turn_id TEXT NOT NULL, created_at INTEGER NOT NULL
);
CREATE INDEX inbox_pending ON inbox_events(state,created_at);
CREATE TABLE outbox (
 outbox_id TEXT PRIMARY KEY, room_id TEXT NOT NULL REFERENCES rooms(room_id), turn_id TEXT NOT NULL,
 kind TEXT NOT NULL CHECK(kind IN ('reply','alert','status_card','reaction')),
 feishu_uuid TEXT NOT NULL UNIQUE, payload_json TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('pending','sent','failed')), attempts INTEGER NOT NULL, next_retry_at INTEGER NOT NULL
);
CREATE TABLE events (
 id TEXT PRIMARY KEY, room_id TEXT NOT NULL, turn_id TEXT NOT NULL,
 kind TEXT NOT NULL, payload_json TEXT NOT NULL, created_at INTEGER NOT NULL
);
CREATE INDEX event_time ON events(created_at);
CREATE TABLE timers (
 id TEXT PRIMARY KEY, room_id TEXT NOT NULL REFERENCES rooms(room_id), role_id TEXT NOT NULL,
 cause_id TEXT NOT NULL, body TEXT NOT NULL, due_at INTEGER NOT NULL,
 remaining INTEGER NOT NULL, interval INTEGER NOT NULL
);
CREATE TABLE model_health (
 hour INTEGER NOT NULL, node TEXT NOT NULL, runner TEXT NOT NULL, model TEXT NOT NULL,
 turns INTEGER NOT NULL, errors INTEGER NOT NULL, interrupted INTEGER NOT NULL,
 fair_share INTEGER NOT NULL, queue INTEGER NOT NULL, reconnect INTEGER NOT NULL,
 http INTEGER NOT NULL, timeout INTEGER NOT NULL, max_wait REAL NOT NULL, slow_wait_count INTEGER NOT NULL,
 PRIMARY KEY(hour,node,runner,model)
);
