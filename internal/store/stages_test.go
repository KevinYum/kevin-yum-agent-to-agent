package store

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func TestMigrationV8StagesAndTurnBackfill(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "v7.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, db, migrations, 7, path+".initial"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`
INSERT INTO rooms VALUES('room','room','chat','task',0,'active','',0,'[]',0);
INSERT INTO workflows VALUES('room','custom','active','{"nodes":[{"id":"step","role":"coordinator"}]}','{"activated":true,"nodes":{"step":{"status":"running","active_turn_id":"turn"}}}',123);`); err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := (&Tx{tx}).PutAgent(model.Agent{RoomID: "room", RoleID: "coordinator", RoleType: "coordinator", Node: "mac", Runner: "codex", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO turns(turn_id,room_id,role_id,phase,reason,cause_id,parent_turn_id,session_epoch,trigger,preemptible,input_ids_json,prompt,created_at,workflow_node_id)
VALUES('turn','room','coordinator','Running','','','',0,'dispatch',0,'[]','',0,'step'),
('adhoc','room','coordinator','Queued','','','',0,'human',0,'[]','',0,'')`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	db.Close()
	database, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	wf, err := database.Workflow(ctx, "room")
	if err != nil || wf.WorkflowID != "default" || wf.Seq != 1 || wf.Archived || wf.UpdatedAt != 123 ||
		wf.State.Nodes["step"].ActiveTurnID != "turn" {
		t.Fatal(wf, err)
	}
	turns, err := database.Turns(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, turn := range turns {
		want := ""
		if turn.WorkflowNodeID != "" {
			want = "default"
		}
		if turn.WorkflowID != want {
			t.Fatal(turn)
		}
	}
	if err := database.Write(ctx, func(tx *Tx) error {
		wf.Archived = true
		if err := tx.PutWorkflow(wf); err != nil {
			return err
		}
		next := wf
		next.WorkflowID, next.Seq, next.Archived = "stage-2", 2, false
		if err := tx.PutWorkflow(next); err != nil {
			return err
		}
		next.WorkflowID = "duplicate"
		if err := tx.PutWorkflow(next); err == nil {
			t.Fatal("duplicate room sequence accepted")
		}
		next.Seq = 3
		if err := tx.PutWorkflow(next); err != nil {
			return err
		}
		current, err := tx.Workflow("room")
		if err != nil || current.WorkflowID != "duplicate" {
			t.Fatal(current, err)
		}
		stages, err := tx.RoomWorkflows("room")
		if err != nil || len(stages) != 3 || stages[0].Seq != 1 || stages[2].Seq != 3 {
			t.Fatal(stages, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	first, err := database.WorkflowByID(ctx, "room", "default")
	if err != nil || !first.Archived {
		t.Fatal(first, err)
	}
	stages, err := database.RoomWorkflows(ctx, "room")
	if err != nil || len(stages) != 3 {
		t.Fatal(stages, err)
	}
	all, err := database.Workflows(ctx)
	if err != nil || len(all) != 3 {
		t.Fatal(all, err)
	}
	var integrity, compat string
	if err := database.ReadDB.QueryRow("PRAGMA integrity_check").Scan(&integrity); err != nil || integrity != "ok" {
		t.Fatal(integrity, err)
	}
	rows, err := database.ReadDB.Query("PRAGMA foreign_key_check")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if rows.Next() {
		t.Fatal("foreign key violation")
	}
	if compat, err = database.Meta(ctx, "compat_min"); err != nil || compat != "8" {
		t.Fatal(compat, err)
	}
	if err := Migrate(ctx, database.WriteDB, migrations, 7, path+".unused"); err == nil {
		t.Fatal("old writer accepted schema 8")
	}
}

func TestMigrationV8ProductionCopy(t *testing.T) {
	path := os.Getenv("A2A_TEST_MIGRATION_008_COPY")
	if path == "" {
		t.Skip("requires an authorized read-only backup at /tmp/a2a-008-dryrun.db")
	}
	if path != "/tmp/a2a-008-dryrun.db" {
		t.Fatal("migration dry-run only accepts the isolated /tmp copy")
	}
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		t.Fatal("expected a regular copied database", err)
	}
	db, err := sql.Open("sqlite", path+"?_pragma=foreign_keys(1)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var version, workflows, workflowTurns, adhocTurns int
	if err := db.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != 7 {
		t.Fatal(version, err)
	}
	for query, destination := range map[string]*int{
		"SELECT COUNT(*) FROM workflows":                        &workflows,
		"SELECT COUNT(*) FROM turns WHERE workflow_node_id!=''": &workflowTurns,
		"SELECT COUNT(*) FROM turns WHERE workflow_node_id=''":  &adhocTurns,
	} {
		if err := db.QueryRow(query).Scan(destination); err != nil {
			t.Fatal(err)
		}
	}
	before := tableDigests(t, db)
	delete(before, "turns")
	delete(before, "workflows")
	var originalSpec, originalState, originalStatus string
	if err := db.QueryRow("SELECT spec_json,state_json,status FROM workflows WHERE room_id='t_lite80_rehard'").
		Scan(&originalSpec, &originalState, &originalStatus); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(context.Background(), db, migrations, 8, filepath.Join(t.TempDir(), "pre-v8.db")); err != nil {
		t.Fatal(err)
	}
	after := tableDigests(t, db)
	delete(after, "turns")
	delete(after, "workflows")
	if !reflect.DeepEqual(before, after) {
		t.Fatal("unrelated business tables changed")
	}
	for query, want := range map[string]int{
		"SELECT COUNT(*) FROM workflows WHERE workflow_id='default' AND seq=1 AND archived=0": workflows,
		"SELECT COUNT(*) FROM turns WHERE workflow_node_id!='' AND workflow_id='default'":     workflowTurns,
		"SELECT COUNT(*) FROM turns WHERE workflow_node_id='' AND workflow_id=''":             adhocTurns,
	} {
		var got int
		if err := db.QueryRow(query).Scan(&got); err != nil || got != want {
			t.Fatal(query, got, want, err)
		}
	}
	var spec, state, status, integrity, compat string
	if err := db.QueryRow("SELECT spec_json,state_json,status FROM workflows WHERE room_id='t_lite80_rehard' AND workflow_id='default' AND seq=1 AND archived=0").
		Scan(&spec, &state, &status); err != nil || spec != originalSpec || state != originalState || status != originalStatus {
		t.Fatal("critical workflow changed", err)
	}
	if err := db.QueryRow("PRAGMA integrity_check").Scan(&integrity); err != nil || integrity != "ok" {
		t.Fatal(integrity, err)
	}
	rows, err := db.Query("PRAGMA foreign_key_check")
	if err != nil {
		t.Fatal(err)
	}
	if rows.Next() {
		t.Fatal("foreign key violation")
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if err := db.QueryRow("SELECT value FROM meta WHERE key='compat_min'").Scan(&compat); err != nil || compat != "8" {
		t.Fatal(compat, err)
	}
	t.Log(fmt.Sprintf("schema 7 -> 8; integrity_check=ok; foreign_key_check=empty; compat_min=8; %d workflows, %d DAG turns, %d ad-hoc turns; t_lite80_rehard default/seq=1/archived=0 spec+state+status unchanged; %d unrelated business table digests unchanged", workflows, workflowTurns, adhocTurns, len(before)))
}
