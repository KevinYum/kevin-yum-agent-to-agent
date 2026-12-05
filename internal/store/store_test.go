package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func TestWriteNormalizesCancelledRollbackOnly(t *testing.T) {
	database := testStore(t)
	for _, cancelled := range []bool{true, false} {
		ctx, cancel := context.WithCancel(context.Background())
		err := database.Write(ctx, func(transaction *Tx) error {
			if cancelled {
				cancel()
			}
			_ = transaction.Rollback()
			_, err := transaction.Meta("compat_min")
			return err
		})
		expected := error(sql.ErrTxDone)
		if cancelled {
			expected = context.Canceled
		}
		cancel()
		if !errors.Is(err, expected) {
			t.Fatalf("cancelled=%t: got %v, want %v", cancelled, err, expected)
		}
	}
}

func testStore(t *testing.T) *Store {
	t.Helper()
	database, err := Open(context.Background(), filepath.Join(t.TempDir(), "a2a.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.Close() })
	err = database.Write(context.Background(), func(transaction *Tx) error {
		if err := transaction.PutRoom(model.Room{RoomID: "room", Slug: "test", ChatID: "chat", Kind: "task", Status: "active"}); err != nil {
			return err
		}
		return transaction.PutAgent(model.Agent{RoomID: "room", RoleID: "coordinator", RoleType: "coordinator",
			Node: "mac", Runner: "agy", Enabled: true, Workdir: "/work", StepIndex: -1})
	})
	if err != nil {
		t.Fatal(err)
	}
	return database
}

func TestWALConcurrentDedupAndReadPool(t *testing.T) {
	database := testStore(t)
	var journal string
	if err := database.ReadDB.QueryRow("PRAGMA journal_mode").Scan(&journal); err != nil || journal != "wal" {
		t.Fatalf("%s %v", journal, err)
	}
	if database.WriteDB.Stats().MaxOpenConnections != 1 {
		t.Fatal("writer must use one connection")
	}
	if _, err := database.ReadDB.Exec("DELETE FROM rooms"); err == nil {
		t.Fatal("read pool allowed writes")
	}
	var workers sync.WaitGroup
	for index := range 40 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			err := database.Write(context.Background(), func(transaction *Tx) error {
				_, err := transaction.InsertInbox(model.InboxEvent{MessageID: "same", RoomID: "room",
					Source: "human", TargetRole: "coordinator", Body: "hello", CreatedAt: int64(index + 1)})
				return err
			})
			if err != nil {
				t.Error(err)
			}
		}()
	}
	workers.Wait()
	err := database.Write(context.Background(), func(transaction *Tx) error {
		pending, err := transaction.PendingInbox()
		if err != nil {
			return err
		}
		if len(pending) != 1 {
			t.Fatalf("pending=%v", pending)
		}
		room, err := transaction.Room("room")
		if err != nil || room.LastSeenCreateTime != pending[0].CreatedAt {
			t.Fatalf("cursor=%+v %v", room, err)
		}
		_, err = transaction.InsertInbox(model.InboxEvent{MessageID: "bad", RoomID: "missing", Source: "human"})
		if err == nil {
			t.Fatal("foreign keys disabled")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestPureReadsDoNotWaitForWriter(t *testing.T) {
	database := testStore(t)
	transaction, err := database.WriteDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer transaction.Rollback()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := database.Rooms(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Room(ctx, "room"); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Agent(ctx, "room", "coordinator"); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Turns(ctx, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := database.PendingOutbox(ctx, time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Meta(ctx, "compat_min"); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Meta(ctx, "missing"); err != nil {
		t.Fatal(err)
	}
}

func TestProviderMigrationIsAdditiveAndSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v2.db")
	database, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := Migrate(ctx, database, migrations, 2, path+".v0"); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`INSERT INTO rooms VALUES('room','room','chat','task',0,'active','',0,'[]',123);
INSERT INTO agents(room_id,role_id,role_type,node,runner,model,workdir,worktree_branch,session_id,session_epoch,step_index,playbook,readonly,enabled)
VALUES('room','coordinator','coordinator','mac','codex','model','/work','','session',3,12,'',0,1)`); err != nil {
		t.Fatal(err)
	}
	database.Close()
	upgraded, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	agent, err := upgraded.Agent(ctx, "room", "coordinator")
	if err != nil || agent.Provider != "" || agent.SessionID != "session" || agent.SessionEpoch != 3 || agent.StepIndex != 12 {
		t.Fatal(agent, err)
	}
	agent.Provider = "ferry"
	if err := upgraded.Write(ctx, func(transaction *Tx) error { return transaction.PutAgent(agent) }); err != nil {
		t.Fatal(err)
	}
	upgraded.Close()
	reopened, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	stored, err := reopened.Agent(ctx, "room", "coordinator")
	if err != nil || stored != agent {
		t.Fatal(stored, agent, err)
	}
}

func TestSettlementBudgetWorkdirOutboxAndHealth(t *testing.T) {
	database := testStore(t)
	err := database.Write(context.Background(), func(transaction *Tx) error {
		agent, err := transaction.Agent("room", "coordinator")
		if err != nil {
			return err
		}
		turn := model.Turn{TurnID: "turn", RoomID: "room", RoleID: agent.RoleID, Phase: model.Running,
			Trigger: "dispatch", CauseID: "cause", Request: &model.Start{Agent: agent}}
		if err := transaction.PutTurn(turn); err != nil {
			return err
		}
		if busy, err := transaction.WorkdirBusy(agent); err != nil || !busy {
			t.Fatalf("writer conflict=%t %v", busy, err)
		}
		agent.Readonly = true
		if busy, err := transaction.WorkdirBusy(agent); err != nil || busy {
			t.Fatalf("readonly conflict=%t %v", busy, err)
		}
		if count, err := transaction.AutomaticCount("cause"); err != nil || count != 1 {
			t.Fatalf("count=%d %v", count, err)
		}
		if err := transaction.PutTurn(model.Turn{TurnID: "timer-turn", RoomID: "room", RoleID: agent.RoleID, Phase: model.Queued,
			Trigger: "timer", CauseID: "cause"}); err != nil {
			return err
		}
		if count, err := transaction.AutomaticCount("cause"); err != nil || count != 1 {
			t.Fatalf("timer turn must not consume automatic budget: count=%d %v", count, err)
		}
		for attempt := range 2 {
			changed, err := transaction.Settle(model.Result{TurnID: "turn", Phase: model.Succeeded})
			if err != nil || changed != (attempt == 0) {
				t.Fatalf("settlement=%t %v", changed, err)
			}
			if err := transaction.PutOutbox(model.OutboxItem{OutboxID: "out", RoomID: "room", TurnID: "turn",
				Kind: "reply", FeishuUUID: "stable", Payload: []byte(`{}`), State: "pending"}); err != nil {
				return err
			}
		}
		items, err := transaction.PendingOutbox(0)
		if err != nil || len(items) != 1 {
			t.Fatal(items, err)
		}
		if err := transaction.OutboxAttempt("out", "failed", 10); err != nil {
			return err
		}
		items, err = transaction.PendingOutbox(9)
		if err != nil || len(items) != 0 {
			t.Fatal(items, err)
		}
		items, err = transaction.PendingOutbox(10)
		if err != nil || len(items) != 1 || items[0].Attempts != 1 {
			t.Fatal(items, err)
		}
		if err := transaction.OutboxAttempt("out", "sent", 0); err != nil {
			return err
		}
		items, err = transaction.PendingOutbox(100)
		if err != nil || len(items) != 0 {
			t.Fatal(items, err)
		}
		sample := model.ModelHealthSample{MaxWait: 60, SlowWaitCount: 1}
		if err := transaction.AddHealth(agent, sample, time.Now()); err != nil {
			return err
		}
		sample.Error, sample.Interrupted = true, true
		return transaction.AddHealth(agent, sample, time.Now())
	})
	if err != nil {
		t.Fatal(err)
	}
	var turns, failures, interrupted int
	if err := database.ReadDB.QueryRow("SELECT turns,errors,interrupted FROM model_health").Scan(&turns, &failures, &interrupted); err != nil || turns != 1 || failures != 0 || interrupted != 1 {
		t.Fatalf("%d %d %d %v", turns, failures, interrupted, err)
	}
}

func TestMigrationBackupCompatibilityRollback(t *testing.T) {
	database := testStore(t)
	backup := filepath.Join(t.TempDir(), "pre-v2.db")
	files := fstest.MapFS{fmt.Sprintf("migrations/%03d.sql", SchemaVersion+1): &fstest.MapFile{Data: []byte("ALTER TABLE rooms ADD COLUMN extra TEXT;")}}
	if err := Migrate(context.Background(), database.WriteDB, files, SchemaVersion+1, backup); err != nil {
		t.Fatal(err)
	}
	snapshot, err := sql.Open("sqlite", backup)
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	var version int
	if err := snapshot.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != SchemaVersion {
		t.Fatalf("backup version=%d %v", version, err)
	}
	var count int
	if err := snapshot.QueryRow("SELECT COUNT(*) FROM rooms").Scan(&count); err != nil || count != 1 {
		t.Fatalf("backup contents=%d %v", count, err)
	}
	if err := Migrate(context.Background(), database.WriteDB, files, SchemaVersion, "unused"); err != nil {
		t.Fatal("adjacent compatible rollback rejected", err)
	}
	if err := database.Write(context.Background(), func(transaction *Tx) error {
		room, err := transaction.Room("room")
		if err != nil {
			return err
		}
		room.Slug = "older-binary-write"
		return transaction.PutRoom(room)
	}); err != nil {
		t.Fatal("additive schema broke older CRUD", err)
	}
	if _, err := database.WriteDB.Exec("UPDATE meta SET value=? WHERE key='compat_min'", SchemaVersion+1); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(context.Background(), database.WriteDB, files, SchemaVersion, "unused"); err == nil {
		t.Fatal("incompatible binary accepted")
	}
	broken := fstest.MapFS{fmt.Sprintf("migrations/%03d.sql", SchemaVersion+2): &fstest.MapFile{Data: []byte("CREATE TABLE rollback_me(id); INVALID SQL;")}}
	if err := Migrate(context.Background(), database.WriteDB, broken, SchemaVersion+2, filepath.Join(t.TempDir(), "pre-next")); err == nil {
		t.Fatal("invalid migration accepted")
	}
	if err := database.ReadDB.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != SchemaVersion+1 {
		t.Fatalf("failed migration changed version: %d %v", version, err)
	}
	if _, err := database.ReadDB.Query("SELECT * FROM rollback_me"); err == nil {
		t.Fatal("failed migration did not roll back DDL")
	}
}

func TestHealthProviderMigrationPreservesLegacyAndSeparatesProviders(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "old.db")
	database, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := Migrate(ctx, database, migrations, 3, path+".empty"); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`INSERT INTO model_health VALUES(0,'mac','codex','shared',2,1,0,3,4,5,6,7,80,2)`); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, database, migrations, SchemaVersion, path+".v3"); err != nil {
		t.Fatal(err)
	}
	var provider string
	var turns, failures int
	if err := database.QueryRow("SELECT provider,turns,errors FROM model_health").Scan(&provider, &turns, &failures); err != nil || provider != "" || turns != 2 || failures != 1 {
		t.Fatal(provider, turns, failures, err)
	}
	var classified, affected, quota int
	if err := database.QueryRow("SELECT classified_turns,affected_turns,quota FROM model_health").Scan(&classified, &affected, &quota); err != nil || classified != 0 || affected != 0 || quota != 0 {
		t.Fatal("migration fabricated unavailable historical diagnostics", classified, affected, quota, err)
	}
	if err := Migrate(ctx, database, migrations, 3, "unused"); err == nil {
		t.Fatal("old writer accepted incompatible health primary key")
	}
	current := testStore(t)
	err = current.Write(ctx, func(transaction *Tx) error {
		for _, provider := range []string{"model_hub", "other", "model_hub"} {
			if err := transaction.AddHealth(model.Agent{Node: "mac", Runner: "codex", Provider: provider, Model: "shared"},
				model.ModelHealthSample{}, time.Now()); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for provider, expected := range map[string]int{"model_hub": 2, "other": 1} {
		if err := current.ReadDB.QueryRow("SELECT turns FROM model_health WHERE provider=?", provider).Scan(&turns); err != nil || turns != expected {
			t.Fatal(provider, turns, err)
		}
	}
}

func TestTimersAndEventRetention(t *testing.T) {
	database := testStore(t)
	now := time.Now().Truncate(time.Second)
	err := database.Write(context.Background(), func(transaction *Tx) error {
		for _, event := range []model.Event{
			{ID: "old", CreatedAt: now.Add(-14*24*time.Hour - time.Second).Unix()},
			{ID: "boundary", CreatedAt: now.Add(-14 * 24 * time.Hour).Unix()},
		} {
			if err := transaction.AddEvent(event); err != nil {
				return err
			}
		}
		if err := transaction.CleanupEvents(now); err != nil {
			return err
		}
		if err := transaction.PutTimer(model.Timer{ID: "timer", RoomID: "room", RoleID: "coordinator", Remaining: 1, DueAt: now.Unix()}); err != nil {
			return err
		}
		due, err := transaction.DueTimers(now.Unix())
		if err != nil || len(due) != 1 {
			t.Fatalf("due=%v %v", due, err)
		}
		if _, err := transaction.Exec("UPDATE rooms SET status='paused'"); err != nil {
			return err
		}
		due, err = transaction.DueTimers(now.Unix())
		if len(due) != 0 {
			t.Fatal(due)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	var count int
	if err := database.ReadDB.QueryRow("SELECT COUNT(*) FROM events").Scan(&count); err != nil || count != 1 {
		t.Fatalf("retained=%d %v", count, err)
	}
}

func TestBackupFailureDoesNotMigrate(t *testing.T) {
	database := testStore(t)
	backup := filepath.Join(t.TempDir(), "existing")
	if err := os.WriteFile(backup, []byte("preserve"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(context.Background(), database.WriteDB, fstest.MapFS{}, SchemaVersion+1, backup); err == nil {
		t.Fatal("overwrote backup")
	}
}

func TestSchemaFourUpgradeAddsEmptyMinuteBuckets(t *testing.T) {
	path := filepath.Join(t.TempDir(), "schema4.db")
	database, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	ctx := context.Background()
	if err := Migrate(ctx, database, migrations, 4, path+".empty"); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`INSERT INTO model_health VALUES(0,'mac','codex','model_hub','shared',2,1,0,0,0,0,0,0,0,0)`); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, database, migrations, 5, path+".v4"); err != nil {
		t.Fatal(err)
	}
	var count, turns int
	if err := database.QueryRow("SELECT COUNT(*) FROM model_health_1m").Scan(&count); err != nil || count != 0 {
		t.Fatal("fabricated minute history", count, err)
	}
	if err := database.QueryRow("SELECT turns FROM model_health").Scan(&turns); err != nil || turns != 2 {
		t.Fatal("lost hourly history", turns, err)
	}
}

func TestConcurrentSettlementAndTransactionRollback(t *testing.T) {
	database := testStore(t)
	if err := database.Write(context.Background(), func(transaction *Tx) error {
		return transaction.PutTurn(model.Turn{TurnID: "result", RoomID: "room", RoleID: "coordinator", Phase: model.Running, Trigger: "human", SessionEpoch: 4})
	}); err != nil {
		t.Fatal(err)
	}
	var workers sync.WaitGroup
	for range 30 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			if err := database.Write(context.Background(), func(transaction *Tx) error {
				changed, err := transaction.Settle(model.Result{TurnID: "result", SessionEpoch: 4, Phase: model.Succeeded})
				if err != nil || !changed {
					return err
				}
				return transaction.AddEvent(model.Event{ID: "single-callback", Kind: "callback"})
			}); err != nil {
				t.Error(err)
			}
		}()
	}
	workers.Wait()
	var count int
	if err := database.ReadDB.QueryRow("SELECT COUNT(*) FROM events").Scan(&count); err != nil || count != 1 {
		t.Fatal(count, err)
	}
	err := database.Write(context.Background(), func(transaction *Tx) error {
		if _, err := transaction.InsertInbox(model.InboxEvent{MessageID: "rollback", RoomID: "room", Source: "human"}); err != nil {
			return err
		}
		return context.Canceled
	})
	if err != context.Canceled {
		t.Fatal(err)
	}
	if err := database.ReadDB.QueryRow("SELECT COUNT(*) FROM inbox_events WHERE message_id='rollback'").Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}
}
