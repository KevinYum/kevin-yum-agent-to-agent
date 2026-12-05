package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
)

const workflowQuery = "SELECT room_id,workflow_id,seq,archived,template,status,spec_json,state_json,updated_at FROM workflows"

func (transaction *Tx) PutWorkflow(wf model.Workflow) error {
	if wf.WorkflowID == "" {
		wf.WorkflowID = "default"
	}
	wf.Seq = max(1, wf.Seq)
	wf.Status = workflow.DeriveStatus(wf.Spec, wf.State)
	_, err := transaction.Exec(`INSERT INTO workflows(room_id,workflow_id,seq,archived,template,status,spec_json,state_json,updated_at) VALUES(?,?,?,?,?,?,?,?,?)
ON CONFLICT(room_id,workflow_id) DO UPDATE SET seq=excluded.seq,archived=excluded.archived,template=excluded.template,status=excluded.status,
spec_json=excluded.spec_json,state_json=excluded.state_json,updated_at=excluded.updated_at`,
		wf.RoomID, wf.WorkflowID, wf.Seq, wf.Archived, wf.Spec.Template, wf.Status, encode(wf.Spec), encode(wf.State), time.Now().UnixMilli())
	return err
}

func (transaction *Tx) Workflow(roomID string) (model.Workflow, error) {
	return scanWorkflow(transaction.QueryRow(workflowQuery+" WHERE room_id=? ORDER BY seq DESC LIMIT 1", roomID))
}

func (store *Store) Workflow(ctx context.Context, roomID string) (model.Workflow, error) {
	return scanWorkflow(store.ReadDB.QueryRowContext(ctx, workflowQuery+" WHERE room_id=? ORDER BY seq DESC LIMIT 1", roomID))
}

func (transaction *Tx) WorkflowByID(roomID, workflowID string) (model.Workflow, error) {
	return scanWorkflow(transaction.QueryRow(workflowQuery+" WHERE room_id=? AND workflow_id=?", roomID, workflowID))
}

func (store *Store) WorkflowByID(ctx context.Context, roomID, workflowID string) (model.Workflow, error) {
	return scanWorkflow(store.ReadDB.QueryRowContext(ctx, workflowQuery+" WHERE room_id=? AND workflow_id=?", roomID, workflowID))
}

func (transaction *Tx) RoomWorkflows(roomID string) ([]model.Workflow, error) {
	return scanWorkflows(transaction.Query(workflowQuery+" WHERE room_id=? ORDER BY seq", roomID))
}

func (store *Store) RoomWorkflows(ctx context.Context, roomID string) ([]model.Workflow, error) {
	return scanWorkflows(store.ReadDB.QueryContext(ctx, workflowQuery+" WHERE room_id=? ORDER BY seq", roomID))
}

func (store *Store) Workflows(ctx context.Context) ([]model.Workflow, error) {
	return scanWorkflows(store.ReadDB.QueryContext(ctx, workflowQuery+" ORDER BY room_id,seq"))
}

func (transaction *Tx) Workflows() ([]model.Workflow, error) {
	return scanWorkflows(transaction.Query(workflowQuery + " ORDER BY room_id,seq"))
}

func scanWorkflow(row interface{ Scan(...any) error }) (model.Workflow, error) {
	var wf model.Workflow
	var spec, state string
	if err := row.Scan(&wf.RoomID, &wf.WorkflowID, &wf.Seq, &wf.Archived, &wf.Template, &wf.Status, &spec, &state, &wf.UpdatedAt); err != nil {
		return wf, err
	}
	if err := json.Unmarshal([]byte(spec), &wf.Spec); err != nil {
		return wf, err
	}
	return wf, json.Unmarshal([]byte(state), &wf.State)
}

func scanWorkflows(rows *sql.Rows, err error) ([]model.Workflow, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	workflows := []model.Workflow{}
	for rows.Next() {
		wf, err := scanWorkflow(rows)
		if err != nil {
			return nil, err
		}
		workflows = append(workflows, wf)
	}
	return workflows, rows.Err()
}
