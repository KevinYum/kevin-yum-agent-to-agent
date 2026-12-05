package reconciler

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func (h *workflowHarness) revise(spec model.WorkflowSpec, expect int, gate string, discard bool) error {
	return h.database.Write(context.Background(), func(tx *store.Tx) error {
		wf, err := tx.Workflow("room")
		if err != nil {
			return err
		}
		return ReviseWorkflow(tx, wf, spec, expect, gate, "调整后续安排", discard)
	})
}

func TestRevisionHoldsCommitAndRunningSettlement(t *testing.T) {
	h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{
		{ID: "gate", Role: "coordinator", HumanGate: true},
		{ID: "edit", Role: "worker-coder"},
		{ID: "down", Role: "worker-2", DependsOn: []string{"edit"}},
		{ID: "remove", Role: "worker-coder", DependsOn: []string{"gate"}},
		{ID: "lane", Role: "worker-1"},
	}})
	if err := h.command("activate", ""); err != nil {
		t.Fatal(err)
	}
	h.write(func(tx *store.Tx) error {
		wf, _ := tx.Workflow("room")
		wf.State.Nodes["gate"].Status = model.NodeWaitingGate
		wf.State.Nodes["gate"].LastSummary = "human decision"
		return tx.PutWorkflow(wf)
	})
	spec := h.workflow().Spec
	spec.Nodes[1].Prompt = "updated task"
	spec.Nodes = append(spec.Nodes[:3], spec.Nodes[4], model.WorkflowNode{ID: "new", Role: "worker-2", DependsOn: []string{"gate"}})
	if err := h.revise(spec, 2, "gate", false); err == nil || !strings.Contains(err.Error(), "stale") {
		t.Fatal(err)
	}
	if err := h.revise(spec, 0, "gate", false); err != nil {
		t.Fatal(err)
	}
	if err := h.revise(spec, 0, "gate", false); err != nil {
		t.Fatal(err)
	}
	if len(h.outbox("reply")) != 1 || !strings.Contains(string(h.outbox("reply")[0].Meta), "image_svg") {
		t.Fatal("preview must be deduplicated and contain candidate SVG")
	}
	h.tick()
	before := h.workflow()
	if before.State.Nodes["edit"].Status != model.NodePending || before.State.Nodes["down"].Status != model.NodePending ||
		before.State.Nodes["lane"].Status != model.NodeRunning || len(before.State.PendingRevision.HeldNodes) != 3 {
		t.Fatal("affected frontier was not held selectively", before.State)
	}
	if err := h.command("approve", ""); err != nil {
		t.Fatal(err)
	}
	after := h.workflow()
	if after.State.Revision != 1 || after.State.PendingRevision != nil || after.State.Nodes["remove"] != nil ||
		after.State.Nodes["new"].Status != model.NodePending || after.State.Nodes["gate"].Status != model.NodeDone ||
		after.State.Nodes["gate"].LastSummary != "human decision" ||
		!reflect.DeepEqual(before.State.Nodes["lane"], after.State.Nodes["lane"]) {
		t.Fatal(after.State)
	}
	h.finish("lane", model.Succeeded, "Exact", "", "lane complete after revision")
	if h.workflow().State.Nodes["lane"].Status != model.NodeDone {
		t.Fatal("revision rejected an unchanged running result")
	}
	h.tick()
	if h.workflow().State.Nodes["edit"].Status != model.NodeRunning {
		t.Fatal("committed frontier did not resume")
	}
	for _, key := range []string{"workflow_rev:room:default", "workflow_rev_history:room:default"} {
		data, err := h.database.Meta(context.Background(), key)
		if err != nil || !strings.Contains(data, "updated task") {
			t.Fatal("missing durable audit", data, err)
		}
	}
	var events int
	if err := h.database.ReadDB.QueryRow("SELECT COUNT(*) FROM events WHERE kind='WorkflowRevised'").Scan(&events); err != nil || events != 1 {
		t.Fatal(events, err)
	}
}

func TestRevisionApprovalRevalidatesLiveState(t *testing.T) {
	for _, status := range []model.WorkflowNodeStatus{model.NodeRunning, model.NodeDone, model.NodeFailed, model.NodeSkipped, model.NodeWaitingGate, model.NodePending} {
		for _, remove := range []bool{false, true} {
			t.Run(string(status)+"/remove="+map[bool]string{true: "yes", false: "no"}[remove], func(t *testing.T) {
				h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{
					{ID: "edit", Role: "worker-coder"}, {ID: "keep", Role: "coordinator", HumanGate: true},
				}})
				if err := h.command("activate", ""); err != nil {
					t.Fatal(err)
				}
				spec := h.workflow().Spec
				spec.Nodes[0].Title = "changed"
				if remove {
					spec.Nodes = spec.Nodes[1:]
				}
				if err := h.revise(spec, 0, "", false); err != nil {
					t.Fatal(err)
				}
				h.write(func(tx *store.Tx) error {
					wf, _ := tx.Workflow("room")
					wf.State.Nodes["edit"].Status = status
					if status == model.NodePending {
						wf.State.Nodes["edit"].ActiveTurnID = "live"
					}
					return tx.PutWorkflow(wf)
				})
				before, _ := json.Marshal(h.workflow())
				if err := h.command("approve", ""); err == nil || !strings.Contains(err.Error(), "no longer applies") {
					t.Fatal(err)
				}
				after, _ := json.Marshal(h.workflow())
				if string(before) != string(after) {
					t.Fatal("failed approval changed state")
				}
			})
		}
	}
}

func TestRevisionDiscardAndCompletionDeferral(t *testing.T) {
	for _, discard := range []bool{false, true} {
		t.Run(map[bool]string{false: "commit", true: "discard"}[discard], func(t *testing.T) {
			h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
			spec := h.workflow().Spec
			if err := h.revise(spec, -1, "", false); err == nil || !strings.Contains(err.Error(), "workflow set") {
				t.Fatal("draft revision accepted", err)
			}
			if err := h.command("activate", ""); err != nil {
				t.Fatal(err)
			}
			spec.Nodes[0].Prompt = "hold me"
			if err := h.revise(spec, -1, "", false); err != nil {
				t.Fatal(err)
			}
			h.tick()
			if h.workflow().State.Nodes["step"].Status != model.NodePending {
				t.Fatal("hold ignored")
			}
			if err := h.revise(model.WorkflowSpec{}, -1, "", true); err != nil {
				t.Fatal(err)
			}
			h.tick()
			spec = h.workflow().Spec
			spec.Title = "new stage description"
			if err := h.revise(spec, -1, "", false); err != nil {
				t.Fatal(err)
			}
			h.finish("step", model.Succeeded, "Exact", "", "finished while awaiting revision")
			if h.workflow().Status == model.WorkflowDone {
				t.Fatal("pending revision completed")
			}
			h.write(func(tx *store.Tx) error {
				wf, _ := tx.Workflow("room")
				if err := acceptSolved(tx, "room", "", "approve"); err == nil {
					t.Fatal("pending revision solved")
				}
				return completeWorkflow(tx, &wf, model.Turn{RoomID: "room", TurnID: "blocked-completion"})
			})
			if len(h.outbox("reply")) != 2 {
				t.Fatal("completion card emitted during proposal")
			}
			if discard {
				if err := h.revise(model.WorkflowSpec{}, -1, "", true); err != nil {
					t.Fatal(err)
				}
			} else if err := h.command("approve", ""); err != nil {
				t.Fatal(err)
			}
			if h.workflow().Status != model.WorkflowDone || len(h.outbox("reply")) != 3 {
				t.Fatal("completion not released")
			}
			if err := h.revise(spec, -1, "", false); err == nil || !strings.Contains(err.Error(), "workflow next") {
				t.Fatal("done revision accepted", err)
			}
		})
	}
}

func TestDraftReminderAfterTenMinutes(t *testing.T) {
	h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "coordinator"}}})
	h.tick()
	if len(h.outbox("reply")) != 0 {
		t.Fatal("early reminder")
	}
	h.write(func(tx *store.Tx) error {
		_, err := tx.Exec("UPDATE workflows SET updated_at=?", time.Now().Add(-10*time.Minute).UnixMilli())
		return err
	})
	h.tick()
	h.tick()
	if len(h.outbox("reply")) != 1 || !strings.Contains(string(h.outbox("reply")[0].Payload), "草稿待确认") {
		t.Fatal("reminder missing or repeated")
	}
}
