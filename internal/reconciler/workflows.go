package reconciler

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
	"github.com/google/uuid"
)

func workflowNode(wf model.Workflow, id string) (model.WorkflowNode, error) {
	for _, node := range wf.Spec.Nodes {
		if node.ID == id {
			return node, nil
		}
	}
	return model.WorkflowNode{}, fmt.Errorf("unknown workflow step %q", id)
}

func saveWorkflow(transaction *store.Tx, wf model.Workflow) error {
	return transaction.PutWorkflow(wf)
}

func affectedBusy(transaction *store.Tx, wf model.Workflow, affected map[string]bool, except string) (bool, error) {
	for id := range affected {
		if wf.State.Nodes[id] != nil && wf.State.Nodes[id].Status == model.NodeRunning {
			return true, nil
		}
	}
	turns, err := transaction.Turns("WHERE room_id=? AND workflow_id=? AND phase IN ('Queued','Running')", wf.RoomID, wf.WorkflowID)
	for _, turn := range turns {
		if affected[turn.WorkflowNodeID] && turn.TurnID != except {
			return true, err
		}
	}
	return false, err
}

func resetSubtree(wf *model.Workflow, target string) {
	affected := workflow.Descendants(wf.Spec, target)
	affected[target] = true
	for id := range affected {
		state := wf.State.Nodes[id]
		if id != target && state.Status == model.NodeSkipped {
			continue
		}
		state.Status, state.Attempts, state.ActiveTurnID = model.NodePending, 0, ""
		state.LastError, state.RetryFeedback = "", ""
		state.UpdatedAt = time.Now().UnixMilli()
	}
}

func WorkflowControl(transaction *store.Tx, roomID, action, step, reason string) (string, error) {
	return WorkflowStageControl(transaction, roomID, "", action, step, reason)
}

func WorkflowStageControl(transaction *store.Tx, roomID, workflowID, action, step, reason string) (string, error) {
	room, err := transaction.Room(roomID)
	if err != nil {
		return "", err
	}
	if room.Status == "closed" || room.Kind == "concierge" {
		return "", errors.New("workflow commands require a non-closed task room")
	}
	wf, err := transaction.Workflow(roomID)
	if err != nil {
		return "", fmt.Errorf("workflow unavailable: %w", err)
	}
	currentID := wf.WorkflowID
	if workflowID != "" {
		wf, err = transaction.WorkflowByID(roomID, workflowID)
		if err != nil {
			return "", err
		}
	}
	if action == "show" {
		turns, err := transaction.Turns("WHERE room_id=? AND phase IN ('Queued','Running')", roomID)
		return workflow.RenderBoard(room, wf, turns), err
	}
	if wf.Archived || wf.WorkflowID != currentID {
		return "", errors.New("archived workflows are read-only")
	}
	if action == "approve" && wf.State.PendingRevision != nil {
		if step != "" && step != wf.State.PendingRevision.ApproveGate {
			return "", errors.New("step does not match the pending revision's approve_gate")
		}
		return approveRevision(transaction, wf)
	}
	previousStatus := workflow.DeriveStatus(wf.Spec, wf.State)
	approvedGate := false
	if action == "activate" || (action == "approve" && !wf.State.Activated) {
		if wf.State.Activated {
			return "", errors.New("workflow already activated")
		}
		if step != "" {
			node, err := workflowNode(wf, step)
			if err != nil {
				return "", err
			}
			if len(node.DependsOn) != 0 || !node.HumanGate {
				return "", errors.New("atomic approval requires an initial root gate")
			}
			wf.State.Nodes[step].Status = model.NodeDone
		}
		wf.State.Activated, wf.State.CauseID = true, uuid.NewString()
		if err := transaction.SetMeta("room_state:"+roomID, "RESUME"); err != nil {
			return "", err
		}
	} else {
		if action == "approve" && step == "" {
			for _, node := range wf.Spec.Nodes {
				if wf.State.Nodes[node.ID].Status == model.NodeWaitingGate {
					if step != "" {
						return "", errors.New("multiple gates waiting; use /approve <step>")
					}
					step = node.ID
				}
			}
		}
		node, err := workflowNode(wf, step)
		if err != nil {
			return "", err
		}
		state := wf.State.Nodes[step]
		switch action {
		case "approve":
			if state.Status != model.NodeWaitingGate {
				return "", errors.New("step is not waiting for approval")
			}
			state.Status = model.NodeDone
			approvedGate = true
		case "retry", "skip":
			affected := workflow.Descendants(wf.Spec, step)
			affected[step] = true
			busy, err := affectedBusy(transaction, wf, affected, "")
			if err != nil {
				return "", err
			}
			if busy {
				return "", errors.New("step or descendants still running; /pause first and wait for settlement")
			}
			if err := transaction.InvalidateSolved(roomID); err != nil {
				return "", err
			}
			if action == "skip" {
				state.Status = model.NodeSkipped
				break
			}
			agent, err := transaction.Agent(roomID, node.Role)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return "", err
			}
			if err == nil {
				blocked, err := transaction.Turns(`WHERE room_id=? AND role_id=? AND session_epoch=? AND phase='Interrupted'
AND reason NOT IN ('cancelled','operator_cancelled') AND reason NOT GLOB 'operator_cancelled: *'
AND (reason='Unknown' OR json_extract(result_json,'$.input_evidence')='Unknown')`, roomID, node.Role, agent.SessionEpoch)
				if err != nil {
					return "", err
				}
				if len(blocked) > 0 {
					return "", errors.New("unknown execution in current epoch; run /new then /retry " + step)
				}
			}
			if state.Status == model.NodeFailed {
				state.ExtraRetries++
			}
			resetSubtree(&wf, step)
			wf.State.CheckpointTurnID = ""
			state.RetryFeedback = reason
			if err := transaction.SetMeta("room_state:"+roomID, "RESUME"); err != nil {
				return "", err
			}
		default:
			return "", fmt.Errorf("unknown workflow action %q", action)
		}
		state.UpdatedAt = time.Now().UnixMilli()
	}
	if previousStatus != model.WorkflowDone && workflow.DeriveStatus(wf.Spec, wf.State) == model.WorkflowDone &&
		(!approvedGate || wf.Spec.Checkpoint) {
		if err := completeWorkflow(transaction, &wf, model.Turn{TurnID: uuid.NewString(), RoomID: roomID}); err != nil {
			return "", err
		}
	}
	if err := saveWorkflow(transaction, wf); err != nil {
		return "", err
	}
	if (action == "skip" || action == "approve") && workflow.DeriveStatus(wf.Spec, wf.State) != model.WorkflowDone {
		return "Workflow " + action + " " + step, ensureFinalGateCompletionReceipt(transaction, wf, model.Turn{RoomID: roomID, TurnID: uuid.NewString()})
	}
	if approvedGate && !wf.Spec.Checkpoint && workflow.DeriveStatus(wf.Spec, wf.State) == model.WorkflowDone {
		if err := acceptSolved(transaction, roomID, "", "approve"); err != nil {
			return "", err
		}
	}
	return "Workflow " + action + " " + step, nil
}

func (reconciler *Reconciler) reconcileWorkflows(transaction *store.Tx, jobs *[]job) error {
	workflows, err := transaction.Workflows()
	if err != nil {
		return err
	}
	for _, wf := range workflows {
		current, err := transaction.Workflow(wf.RoomID)
		if err != nil {
			return err
		}
		if wf.Archived || wf.WorkflowID != current.WorkflowID {
			continue
		}
		if !wf.State.Activated && time.Since(time.UnixMilli(wf.UpdatedAt)) >= 10*time.Minute {
			if err := DraftNotice(transaction, wf, true); err != nil {
				return err
			}
		}
		for _, node := range wf.Spec.Nodes {
			state := wf.State.Nodes[node.ID]
			if state.Status != model.NodeRunning {
				continue
			}
			if state.ActiveTurnID == "" {
				state.Status = model.NodePending
				if err := saveWorkflow(transaction, wf); err != nil {
					return err
				}
				continue
			}
			turn, err := transaction.Turn(state.ActiveTurnID)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if errors.Is(err, sql.ErrNoRows) {
				turn = model.Turn{TurnID: state.ActiveTurnID, RoomID: wf.RoomID, RoleID: node.Role,
					WorkflowID: wf.WorkflowID, WorkflowNodeID: node.ID, Phase: model.Interrupted, Reason: "missing_turn",
					Result: &model.Result{Phase: model.Interrupted, Reason: "missing_turn", InputEvidence: "Unknown"}}
			}
			if turn.RoomID != wf.RoomID || turn.WorkflowID != wf.WorkflowID || turn.WorkflowNodeID != node.ID {
				state.Status, state.ActiveTurnID, state.LastError = model.NodeFailed, "", "workflow turn identity mismatch"
				if err := saveWorkflow(transaction, wf); err != nil {
					return err
				}
				continue
			}
			if turn.Phase.Terminal() {
				if err := reconciler.settleWorkflowTurn(transaction, turn); err != nil {
					return err
				}
				wf, err = transaction.WorkflowByID(wf.RoomID, wf.WorkflowID)
				if err != nil {
					return err
				}
			}
		}
		room, err := transaction.Room(wf.RoomID)
		if err != nil {
			return err
		}
		status := workflow.DeriveStatus(wf.Spec, wf.State)
		if status == model.WorkflowDone && wf.Spec.Checkpoint && room.Status == "active" && wf.State.CheckpointTurnID != "" {
			wake, err := transaction.Turn(wf.State.CheckpointTurnID)
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return err
			}
			queuedInterruption := wake.Request == nil && (wake.Reason == "/pause" || wake.Reason == "/new" || wake.Reason == "superseded")
			unknownExecution := wake.Reason == "Unknown" || (wake.Result != nil && wake.Result.InputEvidence == "Unknown")
			if wake.Phase == model.Interrupted && queuedInterruption && !operatorCancelled(wake.Reason) && !unknownExecution {
				wf.State.CheckpointTurnID = ""
				if err := enqueueWorkflowCheckpoint(transaction, &wf); err != nil {
					return err
				}
				if err := saveWorkflow(transaction, wf); err != nil {
					return err
				}
			}
		}
		if !wf.State.Activated || (status != model.WorkflowActive && status != model.WorkflowWaitingGate && status != model.WorkflowFailed) || room.Status != "active" {
			continue
		}
		order, err := workflow.TopoOrder(wf.Spec)
		if err != nil {
			return err
		}
		dirty := false
		for _, node := range order {
			state := wf.State.Nodes[node.ID]
			if pending := wf.State.PendingRevision; pending != nil && slices.Contains(pending.HeldNodes, node.ID) {
				continue
			}
			ready := state.Status == model.NodePending
			for _, parent := range node.DependsOn {
				ready = ready && workflow.Complete(wf.State.Nodes[parent])
			}
			if !ready {
				continue
			}
			turns, err := transaction.Turns("WHERE room_id=? AND workflow_id=? AND workflow_node_id=? AND phase IN ('Queued','Running')", wf.RoomID, wf.WorkflowID, node.ID)
			if err != nil {
				return err
			}
			if len(turns) > 0 {
				continue
			}
			agent, err := transaction.Agent(wf.RoomID, node.Role)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if err != nil || !agent.Enabled {
				hint := "waiting_role: " + node.Role
				if state.LastError != hint {
					state.LastError, state.UpdatedAt, dirty = hint, time.Now().UnixMilli(), true
					if err := addEvent(transaction, wf.RoomID, "", "WorkflowWaitingRole", hint); err != nil {
						return err
					}
				}
				continue
			}
			count, err := transaction.AutomaticCount(wf.State.CauseID)
			if err != nil {
				return err
			}
			if count >= workflowSafetyBudget(len(wf.Spec.Nodes)) {
				state.Status, state.LastError, dirty = model.NodeFailed, "workflow safety budget exceeded", true
				if err := notice(transaction, wf.RoomID, wf.State.CauseID, "alert", "workflow_budget", map[string]string{
					"tag": "ROLE_ERROR", "role_id": node.Role, "reason": state.LastError, "to_role": "user"}); err != nil {
					return err
				}
				break
			}
			turn := model.Turn{TurnID: uuid.NewString(), RoomID: wf.RoomID, RoleID: node.Role, WorkflowID: wf.WorkflowID, WorkflowNodeID: node.ID,
				Phase: model.Queued, CauseID: wf.State.CauseID, SessionEpoch: agent.SessionEpoch, Trigger: "dispatch",
				Prompt: workflowPrompt(wf, node), CreatedAt: time.Now().UnixMilli()}
			if err := transaction.PutTurn(turn); err != nil {
				return err
			}
			state.Status, state.ActiveTurnID = model.NodeRunning, turn.TurnID
			state.LastError, state.RetryFeedback, state.UpdatedAt = "", "", time.Now().UnixMilli()
			dirty = true
		}
		if dirty {
			if err := saveWorkflow(transaction, wf); err != nil {
				return err
			}
		}
	}
	return nil
}

func workflowCard(transaction *store.Tx, turn model.Turn, kind, title, body string) error {
	return workflowImageCard(transaction, turn, kind, title, body, "", "")
}

func workflowImageCard(transaction *store.Tx, turn model.Turn, kind, title, body, svg, fallback string) error {
	payload, _ := json.Marshal(body)
	metadata := map[string]any{"card_kind": kind, "title": workflow.Truncate(title, 24), "solve_on_ack": kind == "done", "image_svg": svg, "image_fallback": fallback}
	meta, _ := json.Marshal(metadata)
	return transaction.PutOutbox(model.OutboxItem{OutboxID: uuid.NewString(), RoomID: turn.RoomID, TurnID: turn.TurnID,
		Kind: "reply", FeishuUUID: uuid.NewSHA1(uuid.NameSpaceOID, []byte(turn.TurnID+":reply")).String(),
		Payload: payload, Meta: meta, State: "pending"})
}

func (reconciler *Reconciler) settleWorkflowTurn(transaction *store.Tx, turn model.Turn) error {
	if turn.WorkflowNodeID == "" {
		return nil
	}
	if turn.WorkflowID == "" {
		turn.WorkflowID = "default"
	}
	wf, err := transaction.WorkflowByID(turn.RoomID, turn.WorkflowID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	current, err := transaction.Workflow(turn.RoomID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if wf.Archived || current.WorkflowID != wf.WorkflowID {
		return nil
	}
	node, err := workflowNode(wf, turn.WorkflowNodeID)
	if err != nil {
		return err
	}
	state := wf.State.Nodes[node.ID]
	if state.ActiveTurnID != turn.TurnID {
		return nil
	}
	result := model.Result{Phase: turn.Phase, Reason: turn.Reason, InputEvidence: "Exact"}
	if turn.Result != nil {
		result = *turn.Result
	}
	state.ActiveTurnID, state.LastTurnID, state.Status = "", turn.TurnID, model.NodePending
	state.UpdatedAt = time.Now().UnixMilli()
	switch result.Phase {
	case model.Succeeded:
		state.Attempts++
		state.TotalAttempts++
		meta, body := ParseReplyMeta(result.Reply)
		state.LastSummary = workflow.Truncate(body, 1000)
		if meta.HasNextTarget {
			if err := notice(transaction, turn.RoomID, turn.TurnID, "status_card", "next_target", "工作流轮次忽略 NEXT_TARGET，由 DAG 调度下游。"); err != nil {
				return err
			}
		}
		if meta.RetryNode != "" {
			state.Status = model.NodeWaitingGate
			target := meta.RetryNode
			if !workflow.StrictAncestors(wf.Spec, node.ID)[target] {
				if err := notice(transaction, turn.RoomID, turn.TurnID, "status_card", "bounce",
					fmt.Sprintf("无效打回目标 %s（必须是上游节点）；可手动 /retry <step> 或 /approve 继续。", target)); err != nil {
					return err
				}
				break
			}
			affected := workflow.Descendants(wf.Spec, target)
			affected[target] = true
			busy, err := affectedBusy(transaction, wf, affected, turn.TurnID)
			if err != nil {
				return err
			}
			if busy {
				if err := notice(transaction, turn.RoomID, turn.TurnID, "status_card", "bounce",
					"下游分支仍在运行，暂无法打回：可等待分支完成后 /retry "+target+"，或发送 /approve 跳过打回。"); err != nil {
					return err
				}
			} else if state.Bounces >= bounceLimit(node) {
				if err := workflowCard(transaction, turn, "gate", node.Title,
					fmt.Sprintf("已达打回上限 %d 轮，请人工拍板：`/retry %s` 继续打回 或 `/approve %s` 放行", bounceLimit(node), target, node.ID)); err != nil {
					return err
				}
			} else {
				state.Bounces++
				resetSubtree(&wf, target)
				feedback := meta.RetryReason
				if feedback == "" {
					feedback = body
				}
				wf.State.Nodes[target].RetryFeedback = feedback
				if err := transaction.SetMeta("room_state:"+wf.RoomID, "RESUME"); err != nil {
					return err
				}
			}
			break
		}
		terminal := true
		for _, other := range wf.Spec.Nodes {
			if other.ID != node.ID && !workflow.Complete(wf.State.Nodes[other.ID]) {
				terminal = false
			}
		}
		title := meta.CardTitle
		if title == "" {
			title = node.Title
		}
		cardKind := ""
		if node.HumanGate || meta.State == "NEED_INPUT" {
			state.Status, cardKind = model.NodeWaitingGate, "gate"
			if terminal && meta.State != "NEED_INPUT" && !wf.Spec.Checkpoint && wf.State.PendingRevision == nil {
				cardKind = "done"
			}
		} else {
			state.Status = model.NodeDone
			if workflow.DeriveStatus(wf.Spec, wf.State) == model.WorkflowDone {
				if err := completeWorkflow(transaction, &wf, turn); err != nil {
					return err
				}
			} else if node.Notify == model.NotifyMilestone {
				cardKind = "milestone"
			}
		}
		if cardKind == "done" {
			if err := transaction.SetMeta("room_state:"+wf.RoomID, "DONE_PAUSED"); err != nil {
				return err
			}
		}
		if cardKind != "" {
			if err := workflowCard(transaction, turn, cardKind, title, body); err != nil {
				return err
			}
		}
	case model.Failed:
		state.Attempts++
		state.TotalAttempts++
		state.LastError = result.Reason
		limit := 1 + node.MaxRetries + state.ExtraRetries
		disposition := "已耗尽重试，可发送 /retry " + node.ID + " 或 /skip " + node.ID
		if result.Reason != "claude_safeguard_refusal" && state.Attempts < limit {
			state.Status = model.NodePending
			state.RetryFeedback = "Previous attempt failed: " + result.Reason
			disposition = "自动重试中"
		} else {
			state.Status = model.NodeFailed
		}
		if err := notice(transaction, turn.RoomID, turn.TurnID, "alert", "error", map[string]any{
			"tag": "ROLE_ERROR", "role_id": turn.RoleID, "phase": string(result.Phase), "turn_id": turn.TurnID, "to_role": "user",
			"node_id": node.ID, "attempt": state.Attempts, "limit": limit, "disposition": disposition,
			"reason": workflow.Truncate(result.Reason, 500), "input_evidence": result.InputEvidence}); err != nil {
			return err
		}
	default:
		if operatorCancelled(result.Reason) {
			state.Status = model.NodeFailed
			state.LastError = result.Reason + "; cancelled by operator/auditor; use /retry " + node.ID + " or /skip " + node.ID
		} else if result.InputEvidence == "Unknown" {
			state.Status = model.NodeFailed
			state.LastError = result.Reason + " (unknown execution; run /new then /retry " + node.ID + ")"
			if err := notice(transaction, turn.RoomID, turn.TurnID, "alert", "error", map[string]string{
				"tag": "ROLE_ERROR", "role_id": turn.RoleID, "phase": string(result.Phase), "reason": state.LastError, "to_role": "user"}); err != nil {
				return err
			}
		}
	}
	if err := saveWorkflow(transaction, wf); err != nil {
		return err
	}
	if state.Status == model.NodeDone {
		return ensureFinalGateCompletionReceipt(transaction, wf, turn)
	}
	return nil
}

func soleWaitingFinalGate(wf model.Workflow) (model.WorkflowNode, bool) {
	if wf.Archived || wf.Spec.Checkpoint || wf.State.PendingRevision != nil ||
		workflow.DeriveStatus(wf.Spec, wf.State) != model.WorkflowWaitingGate {
		return model.WorkflowNode{}, false
	}
	var gate model.WorkflowNode
	for _, node := range wf.Spec.Nodes {
		state := wf.State.Nodes[node.ID]
		if workflow.Complete(state) {
			continue
		}
		if gate.ID != "" || state.Status != model.NodeWaitingGate || !node.HumanGate {
			return model.WorkflowNode{}, false
		}
		gate = node
	}
	return gate, gate.ID != ""
}

func ensureFinalGateCompletionReceipt(transaction *store.Tx, wf model.Workflow, turn model.Turn) error {
	gate, ok := soleWaitingFinalGate(wf)
	if !ok {
		return nil
	}
	solve, err := transaction.SolveState(wf.RoomID)
	// PutOutbox records SolveState atomically, so this also deduplicates unsent cards.
	if err != nil || solve.Solved || solve.OutboxID != "" {
		return err
	}
	// The finishing branch may already have its own milestone reply.
	turn.TurnID += ":final_gate"
	return workflowCard(transaction, turn, "done", gate.Title, wf.State.Nodes[gate.ID].LastSummary)
}

func workflowCompletionSummary(wf model.Workflow) string {
	var summary string
	for _, node := range wf.Spec.Nodes {
		if len(workflow.Descendants(wf.Spec, node.ID)) == 0 {
			summary += node.ID + ": " + wf.State.Nodes[node.ID].LastSummary + "\n"
		}
	}
	return workflow.Truncate(summary, 4000)
}

func enqueueWorkflowCheckpoint(transaction *store.Tx, wf *model.Workflow) error {
	agent, err := transaction.Agent(wf.RoomID, "coordinator")
	if err != nil {
		return err
	}
	wake := model.Turn{
		TurnID: uuid.NewString(), RoomID: wf.RoomID, RoleID: "coordinator",
		Phase: model.Queued, Trigger: "dispatch_result", SessionEpoch: agent.SessionEpoch,
		CauseID: "checkpoint:" + wf.RoomID + ":" + wf.WorkflowID, CreatedAt: time.Now().UnixMilli(),
		Prompt: "[WORKFLOW_CHECKPOINT] workflow_id=" + wf.WorkflowID + "\n" + workflowCompletionSummary(*wf) +
			"\nReview this finished stage. Advance with a2a ctl workflow next --room " + wf.RoomID +
			" --wf <new_id> --file <spec.json> --activate. This exact checkpoint turn may activate the next stage; never self-approve gates.",
	}
	if err := transaction.PutTurn(wake); err != nil {
		return err
	}
	wf.State.CheckpointTurnID = wake.TurnID
	return nil
}

func completeWorkflow(transaction *store.Tx, wf *model.Workflow, turn model.Turn) error {
	if wf.State.PendingRevision != nil {
		return nil
	}
	room, err := transaction.Room(wf.RoomID)
	if err != nil {
		return err
	}
	kind, title := "done", "阶段 "+wf.WorkflowID+" 已完成"
	if wf.Spec.Checkpoint {
		if wf.State.CheckpointTurnID != "" {
			return nil
		}
		kind = "milestone"
		if err := enqueueWorkflowCheckpoint(transaction, wf); err != nil {
			return err
		}
	} else if err := transaction.SetMeta("room_state:"+wf.RoomID, "DONE_PAUSED"); err != nil {
		return err
	}
	return workflowImageCard(transaction, turn, kind, title,
		workflow.LiveSummary(room, *wf, nil)+"\n"+workflowCompletionSummary(*wf),
		workflow.RenderSVG(*wf, true, nil, time.Now()), workflow.RenderBoard(room, *wf, nil))
}

func bounceLimit(node model.WorkflowNode) int {
	if node.MaxBounces > 0 {
		return node.MaxBounces
	}
	return 3
}
