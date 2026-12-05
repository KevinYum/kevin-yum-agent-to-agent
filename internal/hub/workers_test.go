package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
)

func TestAdminTurnCancelAndWorkflowRecovery(t *testing.T) {
	for _, phase := range []model.Phase{model.Queued, model.Running} {
		for _, selector := range []string{"turn", "role"} {
			t.Run(fmt.Sprint(phase, "/", selector), func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				control, err := Open(ctx, faultConfig(t))
				if err != nil {
					cancel()
					t.Fatal(err)
				}
				done := make(chan error, 1)
				defer control.Close()
				err = control.Store.Write(ctx, func(transaction *store.Tx) error {
					if err := transaction.PutRoom(model.Room{RoomID: "room", Slug: "trial", Status: "active", Kind: "task"}); err != nil {
						return err
					}
					agent := model.Agent{RoomID: "room", RoleID: "worker", RoleType: "worker", Node: "mac", Runner: "codex", Enabled: true}
					if err := transaction.PutAgent(agent); err != nil {
						return err
					}
					wf, err := workflow.New("room", model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "build", Role: "worker", MaxRetries: 2}}})
					if err != nil {
						return err
					}
					wf.State.Activated, wf.State.CauseID = true, "trial"
					wf.State.Nodes["build"].Status, wf.State.Nodes["build"].ActiveTurnID = model.NodeRunning, "target"
					if err := transaction.PutWorkflow(wf); err != nil {
						return err
					}
					return transaction.PutTurn(model.Turn{TurnID: "target", RoomID: "room", RoleID: "worker", WorkflowNodeID: "build",
						Phase: phase, Trigger: "dispatch", Request: &model.Start{TurnID: "target", Agent: agent}})
				})
				if err != nil {
					cancel()
					t.Fatal(err)
				}
				go func() { done <- control.Reconciler.Run(ctx) }()
				defer func() { cancel(); <-done }()
				server := httptest.NewServer(http.HandlerFunc(control.admin))
				defer server.Close()
				command := Command{Operation: "turn cancel", Room: model.Room{RoomID: "room"}, Text: "auditor found a hang"}
				if selector == "turn" {
					command.TurnID = "target"
				} else {
					command.Agent.RoleID = "worker"
				}
				data, _ := json.Marshal(command)
				response, err := http.Post(server.URL, "application/json", bytes.NewReader(data))
				if err != nil {
					t.Fatal(err)
				}
				body, _ := io.ReadAll(response.Body)
				response.Body.Close()
				if response.StatusCode != http.StatusOK {
					t.Fatal(string(body))
				}
				if phase == model.Running {
					result := model.Result{TurnID: "target", Phase: model.Interrupted, InputEvidence: "Unknown", Reason: "cancelled"}
					if err := control.Reconciler.Handle(ctx, "mac", model.Wrap(model.TurnResult, "target", 0, result)); err != nil {
						t.Fatal(err)
					}
				}
				wf, err := control.Store.Workflow(ctx, "room")
				if err != nil || wf.State.Nodes["build"].Status != model.NodeFailed || wf.State.Nodes["build"].ActiveTurnID != "" {
					t.Fatal(wf, err)
				}
				if _, err := control.Execute(ctx, Command{Operation: "workflow retry", Room: model.Room{RoomID: "room"}, Step: "build"}); err != nil {
					t.Fatal(err)
				}
				if err := control.Reconciler.Tick(ctx); err != nil {
					t.Fatal(err)
				}
				turns, err := control.Store.Turns(ctx, "WHERE room_id='room' AND phase='Queued'")
				if err != nil || len(turns) != 1 || turns[0].TurnID == "target" {
					t.Fatal(turns, err)
				}
			})
		}
	}
}
