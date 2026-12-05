package store

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	sqlite "modernc.org/sqlite"
)

//go:embed migrations/*.sql
var migrations embed.FS

const SchemaVersion = 8

type Store struct {
	WriteDB *sql.DB
	ReadDB  *sql.DB
	Changed func()
}

type Tx struct{ *sql.Tx }

func Open(ctx context.Context, path string) (*Store, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	base := (&url.URL{Scheme: "file", Path: path}).String()
	writer, err := sql.Open("sqlite", base+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)&_txlock=immediate")
	if err != nil {
		return nil, err
	}
	writer.SetMaxOpenConns(1)
	if err = Migrate(ctx, writer, migrations, SchemaVersion, path+".pre-"+strconv.FormatInt(time.Now().UnixNano(), 10)); err != nil {
		writer.Close()
		return nil, err
	}
	reader, err := sql.Open("sqlite", base+"?mode=ro&_pragma=query_only(1)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)")
	if err != nil {
		writer.Close()
		return nil, err
	}
	reader.SetMaxOpenConns(4)
	if err = reader.PingContext(ctx); err != nil {
		reader.Close()
		writer.Close()
		return nil, err
	}
	return &Store{WriteDB: writer, ReadDB: reader}, nil
}

func Migrate(ctx context.Context, database *sql.DB, files fs.FS, target int, backup string) error {
	var version int
	if err := database.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	if version > 0 {
		var compat int
		if err := database.QueryRowContext(ctx, "SELECT value FROM meta WHERE key='compat_min'").Scan(&compat); err != nil {
			return err
		}
		if compat > target {
			return fmt.Errorf("schema requires version %d; binary supports %d", compat, target)
		}
	}
	if version >= target {
		return nil
	}
	if _, err := database.ExecContext(ctx, "VACUUM INTO ?", backup); err != nil {
		return fmt.Errorf("migration backup: %w", err)
	}
	for next := version + 1; next <= target; next++ {
		script, err := fs.ReadFile(files, fmt.Sprintf("migrations/%03d.sql", next))
		if err != nil {
			return err
		}
		transaction, err := database.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		if _, err = transaction.ExecContext(ctx, string(script)); err == nil {
			_, err = transaction.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version=%d", next))
		}
		if err != nil {
			transaction.Rollback()
			return err
		}
		if err = transaction.Commit(); err != nil {
			return err
		}
	}
	return nil
}

func (store *Store) Close() error {
	return errors.Join(store.ReadDB.Close(), store.WriteDB.Close())
}

func (store *Store) Write(ctx context.Context, action func(*Tx) error) (err error) {
	defer func() {
		if err != nil && ctx.Err() != nil {
			var sqliteErr *sqlite.Error
			if errors.Is(err, sql.ErrTxDone) || (errors.As(err, &sqliteErr) && sqliteErr.Code() == 9) {
				err = ctx.Err()
			}
		}
	}()
	transaction, err := store.WriteDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer transaction.Rollback()
	if err = action(&Tx{transaction}); err != nil {
		return err
	}
	if err := transaction.Commit(); err != nil {
		return err
	}
	if store.Changed != nil {
		store.Changed()
	}
	return nil
}

// UpsertRequestMetrics merges cumulative counters, never deltas, in one transaction.
func (store *Store) UpsertRequestMetrics(ctx context.Context, snapshots []model.RequestMetricSnapshot) error {
	if len(snapshots) == 0 {
		return nil
	}
	now := time.Now().Unix()
	cutoff := now/60*60 - 48*3600
	return store.Write(ctx, func(tx *Tx) error {
		errorIncreased := false
		for _, s := range snapshots {
			if s.Node == "" || s.RunEpoch == "" || s.TurnID == "" || s.Runner == "" || s.Minute%60 != 0 ||
				s.Minute > now/60*60+60 || min(s.OK, s.Err, s.FairShare, s.Queue, s.HTTP, s.Timeout, s.Quota, s.Reconnect, s.Other) < 0 {
				return errors.New("invalid request metric snapshot")
			}
			if s.Minute < cutoff {
				continue
			}
			s.Model = model.ModelName(s.Model)
			var previous int64
			err := tx.QueryRowContext(ctx, `SELECT err FROM model_request_metrics_1m
WHERE node=? AND run_epoch=? AND turn_id=? AND runner=? AND provider=? AND model=? AND minute=?`,
				s.Node, s.RunEpoch, s.TurnID, s.Runner, s.Provider, s.Model, s.Minute).Scan(&previous)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			errorIncreased = errorIncreased || s.Err > previous
			_, err = tx.ExecContext(ctx, `INSERT INTO model_request_metrics_1m
(node,run_epoch,turn_id,runner,provider,model,minute,ok,err,fair_share,queue,http,timeout,quota,reconnect,other,updated_at)
VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(node,run_epoch,turn_id,runner,provider,model,minute) DO UPDATE SET
ok=MAX(ok,excluded.ok),err=MAX(err,excluded.err),fair_share=MAX(fair_share,excluded.fair_share),
queue=MAX(queue,excluded.queue),http=MAX(http,excluded.http),timeout=MAX(timeout,excluded.timeout),
quota=MAX(quota,excluded.quota),reconnect=MAX(reconnect,excluded.reconnect),other=MAX(other,excluded.other),
updated_at=MAX(updated_at,excluded.updated_at)`, s.Node, s.RunEpoch, s.TurnID, s.Runner, s.Provider,
				s.Model, s.Minute, s.OK, s.Err, s.FairShare, s.Queue, s.HTTP, s.Timeout, s.Quota, s.Reconnect, s.Other, now)
			if err != nil {
				return err
			}
		}
		if errorIncreased {
			if _, err := tx.ExecContext(ctx, `INSERT INTO meta(key,value) VALUES('health_error_revision','1')
ON CONFLICT(key) DO UPDATE SET value=CAST(value AS INTEGER)+1`); err != nil {
				return err
			}
		}
		_, err := tx.ExecContext(ctx, "DELETE FROM model_request_metrics_1m WHERE minute<?", cutoff)
		return err
	})
}

func encode(value any) string {
	data, _ := json.Marshal(value)
	return string(data)
}

func (transaction *Tx) PutRoom(room model.Room) error {
	_, err := transaction.Exec(`INSERT INTO rooms(room_id,slug,chat_id,kind,persistent,status,pinned_card_id,pinned_card_created_at,workdirs_json,last_seen_create_time) VALUES(?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(room_id) DO UPDATE SET slug=excluded.slug,chat_id=excluded.chat_id,kind=excluded.kind,
persistent=excluded.persistent,status=excluded.status,pinned_card_id=excluded.pinned_card_id,
pinned_card_created_at=excluded.pinned_card_created_at,workdirs_json=excluded.workdirs_json,
last_seen_create_time=MAX(rooms.last_seen_create_time,excluded.last_seen_create_time)`,
		room.RoomID, room.Slug, room.ChatID, room.Kind, room.Persistent, room.Status,
		room.PinnedCardID, room.PinnedCardCreatedAt, encode(room.Workdirs), room.LastSeenCreateTime)
	return err
}

func (transaction *Tx) Room(id string) (model.Room, error) {
	return scanRoom(transaction.QueryRow("SELECT room_id,slug,chat_id,kind,persistent,status,pinned_card_id,pinned_card_created_at,workdirs_json,last_seen_create_time FROM rooms WHERE room_id=?", id))
}

func (store *Store) Room(ctx context.Context, id string) (model.Room, error) {
	return scanRoom(store.ReadDB.QueryRowContext(ctx, "SELECT room_id,slug,chat_id,kind,persistent,status,pinned_card_id,pinned_card_created_at,workdirs_json,last_seen_create_time FROM rooms WHERE room_id=?", id))
}

func scanRoom(row *sql.Row) (model.Room, error) {
	var room model.Room
	var workdirs string
	err := row.Scan(
		&room.RoomID, &room.Slug, &room.ChatID, &room.Kind, &room.Persistent, &room.Status,
		&room.PinnedCardID, &room.PinnedCardCreatedAt, &workdirs, &room.LastSeenCreateTime)
	if err == nil {
		err = json.Unmarshal([]byte(workdirs), &room.Workdirs)
	}
	return room, err
}

func (transaction *Tx) PutAgent(agent model.Agent) error {
	_, err := transaction.Exec(`INSERT INTO agents(room_id,role_id,role_type,node,runner,model,provider,workdir,worktree_branch,session_id,session_epoch,step_index,playbook,readonly,enabled) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(room_id,role_id) DO UPDATE SET role_type=excluded.role_type,node=excluded.node,
runner=excluded.runner,model=excluded.model,provider=excluded.provider,workdir=excluded.workdir,worktree_branch=excluded.worktree_branch,
session_id=excluded.session_id,session_epoch=excluded.session_epoch,step_index=excluded.step_index,
playbook=excluded.playbook,readonly=excluded.readonly,enabled=excluded.enabled`,
		agent.RoomID, agent.RoleID, agent.RoleType, agent.Node, agent.Runner, agent.Model, agent.Provider, agent.Workdir,
		agent.WorktreeBranch, agent.SessionID, agent.SessionEpoch, agent.StepIndex, agent.Playbook, agent.Readonly, agent.Enabled)
	return err
}

func (transaction *Tx) Agent(roomID, roleID string) (model.Agent, error) {
	return scanAgent(transaction.QueryRow("SELECT room_id,role_id,role_type,node,runner,model,provider,workdir,worktree_branch,session_id,session_epoch,step_index,playbook,readonly,enabled FROM agents WHERE room_id=? AND role_id=?", roomID, roleID))
}

func (store *Store) Agent(ctx context.Context, roomID, roleID string) (model.Agent, error) {
	return scanAgent(store.ReadDB.QueryRowContext(ctx, "SELECT room_id,role_id,role_type,node,runner,model,provider,workdir,worktree_branch,session_id,session_epoch,step_index,playbook,readonly,enabled FROM agents WHERE room_id=? AND role_id=?", roomID, roleID))
}

func scanAgent(row *sql.Row) (model.Agent, error) {
	var agent model.Agent
	err := row.Scan(
		&agent.RoomID, &agent.RoleID, &agent.RoleType, &agent.Node, &agent.Runner, &agent.Model, &agent.Provider, &agent.Workdir,
		&agent.WorktreeBranch, &agent.SessionID, &agent.SessionEpoch, &agent.StepIndex, &agent.Playbook, &agent.Readonly, &agent.Enabled)
	return agent, err
}

func (transaction *Tx) InsertInbox(event model.InboxEvent) (bool, error) {
	if event.State == "" {
		event.State = "pending"
	}
	result, err := transaction.Exec(`INSERT INTO inbox_events(message_id,room_id,sender_open_id,source,target_role,body,state,committed_by_turn_id,created_at) VALUES(?,?,?,?,?,?,?,?,?)
ON CONFLICT(message_id) DO NOTHING`, event.MessageID, event.RoomID, event.SenderOpenID, event.Source,
		event.TargetRole, event.Body, event.State, event.CommittedByTurnID, event.CreatedAt)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	if err == nil && count != 0 {
		_, err = transaction.Exec("UPDATE rooms SET last_seen_create_time=MAX(last_seen_create_time,?) WHERE room_id=?", event.CreatedAt, event.RoomID)
		if err == nil {
			err = transaction.newHumanWork(event)
		}
	}
	return count != 0, err
}

func (transaction *Tx) PendingInbox() ([]model.InboxEvent, error) {
	rows, err := transaction.Query("SELECT message_id,room_id,sender_open_id,source,target_role,body,state,committed_by_turn_id,created_at FROM inbox_events WHERE state='pending' AND prepared=1 ORDER BY created_at,rowid")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var events []model.InboxEvent
	for rows.Next() {
		var event model.InboxEvent
		if err = rows.Scan(&event.MessageID, &event.RoomID, &event.SenderOpenID, &event.Source, &event.TargetRole,
			&event.Body, &event.State, &event.CommittedByTurnID, &event.CreatedAt); err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	return events, rows.Err()
}

func (transaction *Tx) InputState(ids []string, state, turnID string) error {
	for _, id := range ids {
		if _, err := transaction.Exec("UPDATE inbox_events SET state=?,committed_by_turn_id=? WHERE message_id=? AND state='pending'", state, turnID, id); err != nil {
			return err
		}
	}
	return nil
}

func (transaction *Tx) PutTurn(turn model.Turn) error {
	if turn.WorkflowNodeID != "" && turn.WorkflowID == "" {
		turn.WorkflowID = "default"
	}
	var request, result any
	if turn.Request != nil {
		request = encode(turn.Request)
	}
	if turn.Result != nil {
		result = encode(turn.Result)
	}
	_, err := transaction.Exec(`INSERT INTO turns(turn_id,room_id,role_id,phase,reason,cause_id,parent_turn_id,session_epoch,trigger,preemptible,input_ids_json,prompt,created_at,request_json,result_json,workflow_node_id,workflow_id) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(turn_id) DO UPDATE SET phase=excluded.phase,reason=excluded.reason,cause_id=excluded.cause_id,parent_turn_id=excluded.parent_turn_id,input_ids_json=excluded.input_ids_json,
prompt=excluded.prompt,preemptible=excluded.preemptible,request_json=excluded.request_json,result_json=excluded.result_json`,
		turn.TurnID, turn.RoomID, turn.RoleID, turn.Phase, turn.Reason, turn.CauseID, turn.ParentTurnID,
		turn.SessionEpoch, turn.Trigger, turn.Preemptible, encode(turn.InputIDs), turn.Prompt, turn.CreatedAt, request, result, turn.WorkflowNodeID, turn.WorkflowID)
	return err
}

func (transaction *Tx) Turns(where string, args ...any) ([]model.Turn, error) {
	return scanTurns(transaction.Query(turnQuery+where+" ORDER BY created_at,rowid", args...))
}

const turnQuery = "SELECT turn_id,room_id,role_id,phase,reason,cause_id,parent_turn_id,session_epoch,trigger,preemptible,input_ids_json,prompt,created_at,request_json,result_json,workflow_node_id,workflow_id FROM turns "

func (store *Store) Turns(ctx context.Context, where string, args ...any) ([]model.Turn, error) {
	return scanTurns(store.ReadDB.QueryContext(ctx, turnQuery+where+" ORDER BY created_at,rowid", args...))
}

func scanTurns(rows *sql.Rows, err error) ([]model.Turn, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var turns []model.Turn
	for rows.Next() {
		var turn model.Turn
		var inputs string
		var request, result sql.NullString
		if err = rows.Scan(&turn.TurnID, &turn.RoomID, &turn.RoleID, &turn.Phase, &turn.Reason, &turn.CauseID,
			&turn.ParentTurnID, &turn.SessionEpoch, &turn.Trigger, &turn.Preemptible, &inputs, &turn.Prompt,
			&turn.CreatedAt, &request, &result, &turn.WorkflowNodeID, &turn.WorkflowID); err != nil {
			return nil, err
		}
		if err = json.Unmarshal([]byte(inputs), &turn.InputIDs); err != nil {
			return nil, err
		}
		if request.Valid {
			if err = json.Unmarshal([]byte(request.String), &turn.Request); err != nil {
				return nil, err
			}
		}
		if result.Valid {
			if err = json.Unmarshal([]byte(result.String), &turn.Result); err != nil {
				return nil, err
			}
		}
		turns = append(turns, turn)
	}
	return turns, rows.Err()
}

func (transaction *Tx) Turn(id string) (model.Turn, error) {
	turns, err := transaction.Turns("WHERE turn_id=?", id)
	if err != nil {
		return model.Turn{}, err
	}
	if len(turns) == 0 {
		return model.Turn{}, sql.ErrNoRows
	}
	return turns[0], nil
}

func (transaction *Tx) Settle(result model.Result) (bool, error) {
	if !result.Phase.Terminal() {
		return false, errors.New("result must be terminal")
	}
	updated, err := transaction.Exec(`UPDATE turns SET phase=?,reason=?,result_json=?
WHERE turn_id=? AND session_epoch=? AND result_json IS NULL`,
		result.Phase, result.Reason, encode(result), result.TurnID, result.SessionEpoch)
	if err != nil {
		return false, err
	}
	count, err := updated.RowsAffected()
	return count != 0, err
}

func (transaction *Tx) AutomaticCount(causeID string) (int, error) {
	var count int
	err := transaction.QueryRow("SELECT COUNT(*) FROM turns WHERE cause_id=? AND trigger NOT IN ('human','timer')", causeID).Scan(&count)
	return count, err
}

func (transaction *Tx) WorkdirBusy(agent model.Agent) (bool, error) {
	if agent.Readonly {
		return false, nil
	}
	var count int
	err := transaction.QueryRow(`SELECT COUNT(*) FROM turns
WHERE phase='Running' AND json_extract(request_json,'$.agent.node')=?
AND json_extract(request_json,'$.agent.workdir')=? AND json_extract(request_json,'$.agent.readonly')=0`,
		agent.Node, filepath.Clean(agent.Workdir)).Scan(&count)
	return count != 0, err
}

func (transaction *Tx) PutOutbox(item model.OutboxItem) error {
	result, err := transaction.Exec(`INSERT INTO outbox(outbox_id,room_id,turn_id,kind,feishu_uuid,payload_json,state,attempts,next_retry_at,meta_json) VALUES(?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(feishu_uuid) DO NOTHING`, item.OutboxID, item.RoomID, item.TurnID, item.Kind,
		item.FeishuUUID, string(item.Payload), item.State, item.Attempts, item.NextRetryAt, string(item.Meta))
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err == nil && count > 0 {
		err = transaction.completionEnqueued(item)
	}
	return err
}

func (transaction *Tx) PendingOutbox(now int64) ([]model.OutboxItem, error) {
	return scanOutbox(transaction.Query(outboxQuery, now))
}

const outboxQuery = `SELECT outbox_id,room_id,turn_id,kind,feishu_uuid,payload_json,state,attempts,next_retry_at,meta_json
FROM outbox WHERE state IN ('pending','failed') AND next_retry_at<=? ORDER BY next_retry_at,rowid`

func (store *Store) PendingOutbox(ctx context.Context, now int64) ([]model.OutboxItem, error) {
	return scanOutbox(store.ReadDB.QueryContext(ctx, outboxQuery, now))
}

func scanOutbox(rows *sql.Rows, err error) ([]model.OutboxItem, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []model.OutboxItem
	for rows.Next() {
		var item model.OutboxItem
		var payload, meta string
		if err := rows.Scan(&item.OutboxID, &item.RoomID, &item.TurnID, &item.Kind, &item.FeishuUUID, &payload, &item.State, &item.Attempts, &item.NextRetryAt, &meta); err != nil {
			return nil, err
		}
		item.Payload = json.RawMessage(payload)
		item.Meta = json.RawMessage(meta)
		items = append(items, item)
	}
	return items, rows.Err()
}

func (transaction *Tx) OutboxAttempt(id, state string, nextRetryAt int64) error {
	_, err := transaction.Exec("UPDATE outbox SET state=?,attempts=attempts+1,next_retry_at=? WHERE outbox_id=? AND state!='sent'", state, nextRetryAt, id)
	return err
}

func (transaction *Tx) AddEvent(event model.Event) error {
	_, err := transaction.Exec("INSERT INTO events(id,room_id,turn_id,kind,payload_json,created_at) VALUES(?,?,?,?,?,?)", event.ID, event.RoomID, event.TurnID,
		event.Kind, string(event.Payload), event.CreatedAt)
	return err
}

func (transaction *Tx) CleanupEvents(now time.Time) error {
	_, err := transaction.Exec("DELETE FROM events WHERE created_at<?", now.Add(-14*24*time.Hour).Unix())
	return err
}

func (transaction *Tx) PutTimer(timer model.Timer) error {
	_, err := transaction.Exec(`INSERT INTO timers(id,room_id,role_id,cause_id,body,due_at,remaining,interval) VALUES(?,?,?,?,?,?,?,?)
ON CONFLICT(id) DO UPDATE SET body=excluded.body,due_at=excluded.due_at,remaining=excluded.remaining,interval=excluded.interval`,
		timer.ID, timer.RoomID, timer.RoleID, timer.CauseID, timer.Body, timer.DueAt, timer.Remaining, timer.Interval)
	return err
}

func (transaction *Tx) DueTimers(now int64) ([]model.Timer, error) {
	rows, err := transaction.Query(`SELECT timers.id,timers.room_id,timers.role_id,timers.cause_id,timers.body,timers.due_at,timers.remaining,timers.interval FROM timers JOIN rooms USING(room_id)
WHERE due_at<=? AND remaining>0 AND rooms.status='active' ORDER BY due_at,id`, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var timers []model.Timer
	for rows.Next() {
		var timer model.Timer
		if err = rows.Scan(&timer.ID, &timer.RoomID, &timer.RoleID, &timer.CauseID, &timer.Body,
			&timer.DueAt, &timer.Remaining, &timer.Interval); err != nil {
			return nil, err
		}
		timers = append(timers, timer)
	}
	return timers, rows.Err()
}

func (transaction *Tx) AddHealth(agent model.Agent, sample model.ModelHealthSample, now time.Time) error {
	signals := sample.Signals
	affected := sample.Error || signals.Quota > 0 || signals.FairShare > 0 || signals.Queue > 0 ||
		signals.Reconnect > 0 || signals.HTTP > 0 || signals.Timeout > 0
	for _, bucket := range []struct {
		table, column string
		at            int64
	}{{"model_health", "hour", now.Unix() / 3600 * 3600}, {"model_health_1m", "minute", now.Unix() / 60 * 60}} {
		_, err := transaction.Exec(fmt.Sprintf(`INSERT INTO %s(%s,node,runner,provider,model,turns,errors,interrupted,fair_share,queue,reconnect,http,timeout,max_wait,slow_wait_count,quota,affected_turns,classified_turns) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(%s,node,runner,provider,model) DO UPDATE SET turns=turns+excluded.turns,errors=errors+excluded.errors,
interrupted=interrupted+excluded.interrupted,fair_share=fair_share+excluded.fair_share,queue=queue+excluded.queue,
reconnect=reconnect+excluded.reconnect,http=http+excluded.http,timeout=timeout+excluded.timeout,
quota=quota+excluded.quota,affected_turns=affected_turns+excluded.affected_turns,classified_turns=classified_turns+excluded.classified_turns,
max_wait=MAX(max_wait,excluded.max_wait),slow_wait_count=slow_wait_count+excluded.slow_wait_count`, bucket.table, bucket.column, bucket.column),
			bucket.at, agent.Node, agent.Runner, agent.Provider, model.ModelName(agent.Model), boolInt(!sample.Interrupted),
			boolInt(sample.Error && !sample.Interrupted), boolInt(sample.Interrupted), sample.Signals.FairShare,
			sample.Signals.Queue, sample.Signals.Reconnect, sample.Signals.HTTP, sample.Signals.Timeout, sample.MaxWait, sample.SlowWaitCount,
			signals.Quota, boolInt(affected && !sample.Interrupted), boolInt(sample.SignalVersion >= 1 && !sample.Interrupted))
		if err != nil {
			return err
		}
	}
	_, err := transaction.Exec("DELETE FROM model_health_1m WHERE minute<?", now.Unix()/60*60-7200)
	if err == nil && affected && !sample.Interrupted {
		_, err = transaction.Exec(`INSERT INTO meta(key,value) VALUES('health_error_revision','1')
ON CONFLICT(key) DO UPDATE SET value=CAST(value AS INTEGER)+1`)
	}
	return err
}

func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

func (transaction *Tx) Meta(key string) (string, error) {
	return scanMeta(transaction.QueryRow("SELECT value FROM meta WHERE key=?", key))
}

func (store *Store) Meta(ctx context.Context, key string) (string, error) {
	return scanMeta(store.ReadDB.QueryRowContext(ctx, "SELECT value FROM meta WHERE key=?", key))
}

func scanMeta(row *sql.Row) (string, error) {
	var value string
	err := row.Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return value, err
}

func (transaction *Tx) SetMeta(key, value string) error {
	_, err := transaction.Exec("INSERT INTO meta(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", key, strings.TrimSpace(value))
	return err
}
