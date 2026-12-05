package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
)

func TestWorkflowMigrationV5RoundtripAndCompatibility(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "upgrade.db")
	legacy, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, legacy, migrations, 5, path+".v0"); err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.Exec(`INSERT INTO rooms VALUES('room','room','chat','task',0,'active','',0,'[]',0)`); err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.Exec(`INSERT INTO model_health
(hour,node,runner,provider,model,turns,errors,interrupted,fair_share,queue,reconnect,http,timeout,max_wait,slow_wait_count,quota,affected_turns,classified_turns)
VALUES(3600,'mac','codex','model_hub','model',7,1,0,1,0,0,0,0,51,1,2,3,7);
INSERT INTO model_health_1m(minute,node,runner,provider,model,turns,quota,affected_turns,classified_turns)
VALUES(3600,'mac','codex','model_hub','model',7,2,3,7)`); err != nil {
		t.Fatal(err)
	}
	legacy.Close()
	database, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	spec, _ := workflow.Template("dev-ship")
	wf, _ := workflow.New("room", spec)
	err = database.Write(ctx, func(transaction *Tx) error {
		if err := transaction.PutAgent(model.Agent{RoomID: "room", RoleID: "coordinator", RoleType: "coordinator", Node: "mac", Runner: "codex", Enabled: true}); err != nil {
			return err
		}
		if err := transaction.PutWorkflow(wf); err != nil {
			return err
		}
		if err := transaction.PutTurn(model.Turn{TurnID: "turn", RoomID: "room", RoleID: "coordinator", Phase: model.Queued, WorkflowNodeID: "design", Trigger: "dispatch"}); err != nil {
			return err
		}
		if err := transaction.PutOutbox(model.OutboxItem{OutboxID: "box", RoomID: "room", Kind: "reply", FeishuUUID: "box", Payload: json.RawMessage(`"body"`), Meta: json.RawMessage(`{"card_kind":"gate"}`), State: "pending"}); err != nil {
			return err
		}
		stored, err := transaction.Workflow("room")
		if err != nil || stored.Status != model.WorkflowDraft {
			t.Fatal(stored, err)
		}
		stored.State.Activated = true
		stored.State.Nodes["design"].Status = model.NodeWaitingGate
		return transaction.PutWorkflow(stored)
	})
	if err != nil {
		t.Fatal(err)
	}
	if compat, err := database.Meta(ctx, "compat_min"); err != nil || compat != "7" {
		t.Fatal(compat, err)
	}
	var version int
	if err := database.ReadDB.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != SchemaVersion {
		t.Fatal("schema 5 did not migrate to current schema", version, err)
	}
	for _, table := range []string{"model_health", "model_health_1m"} {
		var turns, quota, affected, classified int
		if err := database.ReadDB.QueryRow("SELECT turns,quota,affected_turns,classified_turns FROM "+table).
			Scan(&turns, &quota, &affected, &classified); err != nil || turns != 7 || quota != 2 || affected != 3 || classified != 7 {
			t.Fatal("schema 6 lost schema 5 health data", table, turns, quota, affected, classified, err)
		}
	}
	if err := Migrate(ctx, database.WriteDB, migrations, 5, path+".unused"); err == nil || !strings.Contains(err.Error(), "requires version 7") {
		t.Fatal("v5 binary accepted current state", err)
	}
	database.Close()
	database, err = Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	workflows, err := database.Workflows(ctx)
	if err != nil || len(workflows) != 1 || workflows[0].Status != model.WorkflowWaitingGate {
		t.Fatal(workflows, err)
	}
	turns, err := database.Turns(ctx, "")
	if err != nil || len(turns) != 1 || turns[0].WorkflowNodeID != "design" {
		t.Fatal(turns, err)
	}
	items, err := database.PendingOutbox(ctx, 1)
	if err != nil || len(items) != 1 || string(items[0].Meta) != `{"card_kind":"gate"}` || string(items[0].Payload) != `"body"` {
		t.Fatal(items, err)
	}
}
