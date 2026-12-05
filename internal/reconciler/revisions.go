package reconciler

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
	"github.com/google/uuid"
)

func ReviseWorkflow(transaction *store.Tx, wf model.Workflow, spec model.WorkflowSpec, expectRev int, approveGate, summary string, discard bool) error {
	if wf.Archived {
		return errors.New("archived workflows are read-only; use workflow next")
	}
	if discard {
		if wf.State.PendingRevision == nil {
			return nil
		}
		wf.State.PendingRevision = nil
		return finishRevision(transaction, wf, false)
	}
	if expectRev >= 0 && wf.State.Revision != expectRev {
		return fmt.Errorf("stale revision: expected %d, current %d", expectRev, wf.State.Revision)
	}
	switch workflow.DeriveStatus(wf.Spec, wf.State) {
	case model.WorkflowDraft:
		return errors.New("draft workflow: use workflow set")
	case model.WorkflowDone:
		return errors.New("completed workflow: use workflow next")
	}
	changes, err := workflow.ValidateRevision(wf, &spec, approveGate)
	if err != nil {
		return err
	}
	pending := model.PendingRevision{BaseRevision: wf.State.Revision, Spec: spec, HeldNodes: changes.HeldNodes,
		ApproveGate: approveGate, Summary: summary, ProposedAt: time.Now().UnixMilli()}
	if previous := wf.State.PendingRevision; previous != nil {
		pending.ProposedAt = previous.ProposedAt
		before, _ := json.Marshal(previous)
		after, _ := json.Marshal(pending)
		if string(before) == string(after) {
			return nil
		}
		pending.ProposedAt = time.Now().UnixMilli()
	}
	wf.State.PendingRevision = &pending
	if err := transaction.PutWorkflow(wf); err != nil {
		return err
	}
	data, _ := json.Marshal(pending)
	if err := transaction.SetMeta("workflow_rev:"+wf.RoomID+":"+wf.WorkflowID, string(data)); err != nil {
		return err
	}
	preview, err := workflow.New(wf.RoomID, spec)
	if err != nil {
		return err
	}
	preview.WorkflowID, preview.Seq = wf.WorkflowID, wf.Seq
	body := changes.Summary()
	if summary != "" {
		body = summary + "\n" + body
	}
	if approveGate != "" {
		body += "\n确认时一并放行：" + approveGate
	}
	body += "\n回复 /approve 应用；取消用 a2a ctl workflow revise --room " + wf.RoomID + " --discard"
	return workflowPreview(transaction, preview, fmt.Sprintf("修订 v%d 待确认", wf.State.Revision+1), body)
}

func approveRevision(transaction *store.Tx, wf model.Workflow) (string, error) {
	pending := wf.State.PendingRevision
	if wf.State.Revision != pending.BaseRevision {
		return "", errors.New("stale pending revision; discard and propose again")
	}
	if _, err := workflow.ValidateRevision(wf, &pending.Spec, pending.ApproveGate); err != nil {
		return "", fmt.Errorf("revision no longer applies: %w", err)
	}
	if err := transaction.InvalidateSolved(wf.RoomID); err != nil {
		return "", err
	}
	nodes := make(map[string]*model.WorkflowNodeState, len(pending.Spec.Nodes))
	for _, node := range pending.Spec.Nodes {
		nodes[node.ID] = wf.State.Nodes[node.ID]
		if nodes[node.ID] == nil {
			nodes[node.ID] = &model.WorkflowNodeState{Status: model.NodePending, UpdatedAt: time.Now().UnixMilli()}
		}
	}
	wf.Spec, wf.Template, wf.State.Nodes = pending.Spec, pending.Spec.Template, nodes
	wf.State.Revision++
	wf.State.PendingRevision = nil
	if pending.ApproveGate != "" {
		state := wf.State.Nodes[pending.ApproveGate]
		state.Status, state.UpdatedAt = model.NodeDone, time.Now().UnixMilli()
	}
	key := "workflow_rev_history:" + wf.RoomID + ":" + wf.WorkflowID
	raw, err := transaction.Meta(key)
	if err != nil {
		return "", err
	}
	var history []model.PendingRevision
	if raw != "" {
		if err := json.Unmarshal([]byte(raw), &history); err != nil {
			return "", err
		}
	}
	history = append(history, *pending)
	if len(history) > 20 {
		history = history[len(history)-20:]
	}
	data, _ := json.Marshal(history)
	if err := transaction.SetMeta(key, string(data)); err != nil {
		return "", err
	}
	if err := addEvent(transaction, wf.RoomID, "", "WorkflowRevised", map[string]any{
		"workflow_id": wf.WorkflowID, "revision": wf.State.Revision, "proposal": pending,
	}); err != nil {
		return "", err
	}
	if err := finishRevision(transaction, wf, pending.ApproveGate != ""); err != nil {
		return "", err
	}
	return fmt.Sprintf("Workflow %s revised to v%d", wf.WorkflowID, wf.State.Revision), nil
}

func finishRevision(transaction *store.Tx, wf model.Workflow, approvedGate bool) error {
	if _, err := transaction.Exec("DELETE FROM meta WHERE key=?", "workflow_rev:"+wf.RoomID+":"+wf.WorkflowID); err != nil {
		return err
	}
	done := workflow.DeriveStatus(wf.Spec, wf.State) == model.WorkflowDone
	if done && (!approvedGate || wf.Spec.Checkpoint) {
		if err := completeWorkflow(transaction, &wf, model.Turn{RoomID: wf.RoomID, TurnID: uuid.NewString()}); err != nil {
			return err
		}
	}
	if err := transaction.PutWorkflow(wf); err != nil {
		return err
	}
	if !done {
		return ensureFinalGateCompletionReceipt(transaction, wf, model.Turn{RoomID: wf.RoomID, TurnID: uuid.NewString()})
	}
	if done && approvedGate && !wf.Spec.Checkpoint {
		return acceptSolved(transaction, wf.RoomID, "", "approve")
	}
	return nil
}

func workflowPreview(transaction *store.Tx, wf model.Workflow, title, body string) error {
	room, err := transaction.Room(wf.RoomID)
	if err != nil {
		return err
	}
	return workflowImageCard(transaction, model.Turn{RoomID: wf.RoomID, TurnID: uuid.NewString()}, "gate", title, body,
		workflow.RenderSVG(wf, false, nil, time.Now()), workflow.RenderBoard(room, wf, nil))
}

func DraftNotice(transaction *store.Tx, wf model.Workflow, reminder bool) error {
	if wf.Archived || wf.State.Activated {
		return nil
	}
	prefix := "workflow_draft_notice:"
	if reminder {
		prefix = "workflow_draft_reminder:"
	}
	key := fmt.Sprintf("%s%s:%s:%d", prefix, wf.RoomID, wf.WorkflowID, wf.State.Revision)
	previous, err := transaction.Meta(key)
	if err != nil || previous != "" {
		return err
	}
	body := wf.WorkflowID + " 草稿待确认 · 回复 /approve 激活"
	if err := workflowPreview(transaction, wf, "草稿待确认", body); err != nil {
		return err
	}
	return transaction.SetMeta(key, "sent")
}
