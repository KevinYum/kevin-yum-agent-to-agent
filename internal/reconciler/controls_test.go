package reconciler

import (
	"fmt"
	"strings"
	"testing"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

// Feishu worker aliases must enforce the same workflow fence as explicit dispatch.
func TestWorkerAliasWorkflowFence(t *testing.T) {
	for _, status := range []string{"draft", "active", "waiting_gate", "done", "archived"} {
		t.Run(status, func(t *testing.T) {
			h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "coordinator"}}})
			h.write(func(tx *store.Tx) error {
				if err := tx.PutAgent(model.Agent{RoomID: "room", RoleID: "worker", RoleType: "worker",
					Node: "mac", Runner: "codex", Enabled: true}); err != nil {
					return err
				}
				if err := setWorkflowTestStatus(tx, status); err != nil {
					return err
				}
				for index, body := range []string{"/worker work", "/worker-coder /approve"} {
					if _, err := tx.InsertInbox(model.InboxEvent{MessageID: fmt.Sprint(index), RoomID: "room", TargetRole: "coordinator",
						Source: "human", SenderOpenID: "owner", Body: body}); err != nil {
						return err
					}
				}
				var jobs []job
				for range 2 {
					if err := h.control.controls(tx, &jobs); err != nil {
						return err
					}
				}
				turns, err := tx.Turns("WHERE trigger='dispatch'")
				if err != nil || len(turns) != 0 {
					t.Fatal("alias bypassed writable fence", turns, err)
				}
				pending, err := tx.PendingInbox()
				if err != nil || len(pending) != 0 {
					t.Fatal("worker body left for command reparsing", pending, err)
				}
				return nil
			})
			hint := "workflow revise"
			switch status {
			case "draft":
				hint = "await /approve"
			case "done", "archived":
				hint = "workflow next"
			}
			cards := h.outbox("status_card")
			if len(cards) != 2 {
				t.Fatal("missing rejection notices", cards)
			}
			for _, card := range cards {
				if !strings.Contains(string(card.Payload), hint) {
					t.Fatal("missing lifecycle hint", string(card.Payload))
				}
			}
			if status == "draft" && (h.workflow().State.Activated || len(h.outbox("reply")) != 1) {
				t.Fatal("draft approved or reminder not deduplicated")
			}
		})
	}
}

// An allowed readonly alias containing /approve is worker text, never a Hub command.
func TestReadonlyWorkerAliasDoesNotReparseApproval(t *testing.T) {
	h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "coordinator"}}})
	h.write(func(tx *store.Tx) error {
		agent, _ := tx.Agent("room", "worker-coder")
		agent.Readonly = true
		if err := tx.PutAgent(agent); err != nil {
			return err
		}
		_, err := tx.InsertInbox(model.InboxEvent{MessageID: "alias", RoomID: "room", TargetRole: "coordinator",
			Source: "human", SenderOpenID: "owner", Body: "/worker-coder /approve"})
		return err
	})
	h.tick()
	h.tick()
	if h.workflow().State.Activated {
		t.Fatal("worker-targeted text activated draft")
	}
	h.write(func(tx *store.Tx) error {
		turns, err := tx.Turns("WHERE role_id='worker-coder'")
		if err != nil || len(turns) != 1 || turns[0].Prompt != "/approve" || turns[0].Trigger != "dispatch" {
			t.Fatal("readonly alias not dispatched as plain text", turns, err)
		}
		return nil
	})
}
