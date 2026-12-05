package reconciler

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/runner"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func sessionDispatch(harness *workflowHarness, turnID string, routed bool) model.Start {
	harness.test.Helper()
	var capabilities []string
	if routed {
		capabilities = []string{model.GPTRouterV1, model.CodexSessionPoolV1}
	}
	return sessionDispatchCaps(harness, turnID, capabilities)
}

func sessionDispatchCaps(harness *workflowHarness, turnID string, capabilities []string) model.Start {
	harness.test.Helper()
	var start model.Start
	harness.write(func(transaction *store.Tx) error {
		agent, err := transaction.Agent("room", "worker-coder")
		if err != nil {
			return err
		}
		if err := transaction.PutTurn(model.Turn{TurnID: turnID, RoomID: "room", RoleID: agent.RoleID,
			SessionEpoch: agent.SessionEpoch, Phase: model.Queued, Trigger: "timer", Prompt: "continue"}); err != nil {
			return err
		}
		status := model.NodeStatus{State: model.Ready, Caps: capabilities}
		var jobs []job
		if err := harness.control.reconcile(transaction, map[string]model.NodeStatus{"mac": status}, &jobs); err != nil {
			return err
		}
		turn, err := transaction.Turn(turnID)
		if err != nil {
			return err
		}
		if turn.Request == nil {
			harness.test.Fatal("turn was not dispatched", turn)
		}
		start = *turn.Request
		return nil
	})
	return start
}

func TestCodexAutoSessionPoolMigrationDispatchAndIdempotentSettlement(t *testing.T) {
	for _, provider := range []string{"", "auto"} {
		t.Run(provider, func(t *testing.T) {
			harness := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
			harness.write(func(transaction *store.Tx) error {
				agent, _ := transaction.Agent("room", "worker-coder")
				agent.Provider, agent.SessionID = provider, "mixed-legacy"
				return transaction.PutAgent(agent)
			})
			start := sessionDispatch(harness, "first", true)
			if start.Agent.SessionID != "" || start.SessionPool == nil || start.SessionPool.Slots["legacy"].ID != "mixed-legacy" ||
				start.SessionPool.LastSeq != 1 || start.SessionPool.LastSlot != "legacy" || start.SessionPool.Slots["legacy"].Node != "mac" ||
				start.Guide != codexGuardrail || start.GuideHash == "" || strings.Contains(start.Prompt, codexGuardrail) {
				t.Fatal(start)
			}
			result := model.Result{TurnID: "first", Phase: model.Succeeded, InputEvidence: "Exact", SessionID: "ferry-id",
				SessionUpdates: []model.SessionUpdate{
					{Slot: "model_hub:gpt-6-astra", ID: "primary-id", Path: "/primary.jsonl", Node: "mac", MadeProgress: true,
						HandoffFromID: "mixed-legacy", HandoffFromSeq: 1, GuideHash: start.GuideHash},
					{Slot: "ferry:ferry-gpt-6-astra-ap", ID: "ferry-id", Path: "/ferry.jsonl", Node: "mac", MadeProgress: true,
						HandoffFromID: "primary-id", HandoffFromSeq: 2, GuideHash: start.GuideHash},
				}}
			harness.write(func(transaction *store.Tx) error {
				for range 2 {
					if err := harness.control.result(transaction, "mac", result); err != nil {
						return err
					}
				}
				agent, _ := transaction.Agent("room", "worker-coder")
				pool, err := loadSessionPool(transaction, "room", agent.RoleID, agent)
				if err != nil {
					return err
				}
				if agent.SessionID != "ferry-id" || pool.LastSeq != 3 || pool.LastSlot != result.SessionUpdates[1].Slot ||
					pool.Slots[result.SessionUpdates[0].Slot].ProgressSeq != 2 || pool.Slots[result.SessionUpdates[1].Slot].HandoffFromID != "primary-id" {
					t.Fatal(agent, pool)
				}
				return nil
			})
			next := sessionDispatch(harness, "second", true)
			if next.Agent.SessionID != "" || next.SessionPool.LastSeq != 3 || next.SessionPool.Slots["model_hub:gpt-6-astra"].ID != "primary-id" ||
				next.SessionPool.Slots["ferry:ferry-gpt-6-astra-ap"].ID != "ferry-id" || next.GuideHash != start.GuideHash || next.Prompt != "continue" {
				t.Fatal(next)
			}
			var version int
			if err := harness.database.ReadDB.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != 8 || store.SchemaVersion != 8 {
				t.Fatal("schema changed", version, err)
			}
		})
	}
}

func TestCodexClearSessionOnlyRemovesFailedSlot(t *testing.T) {
	for _, display := range []string{"primary", "ferry"} {
		t.Run(display, func(t *testing.T) {
			harness := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
			primary := model.SessionRef{ID: "primary", Node: "mac", Path: "/primary.jsonl", ProgressSeq: 1, GuideHash: "guide"}
			harness.write(func(transaction *store.Tx) error {
				agent, _ := transaction.Agent("room", "worker-coder")
				agent.SessionID = display
				if err := transaction.PutAgent(agent); err != nil {
					return err
				}
				return saveSessionPool(transaction, "room", agent.RoleID, &model.SessionPool{LastSeq: 2, LastSlot: "ferry:ferry-gpt-6-astra-ap",
					Slots: map[string]model.SessionRef{"model_hub:gpt-6-astra": primary, "ferry:ferry-gpt-6-astra-ap": {ID: "ferry", ProgressSeq: 2}}})
			})
			sessionDispatch(harness, "clear", true)
			harness.write(func(transaction *store.Tx) error {
				if err := harness.control.result(transaction, "mac", model.Result{TurnID: "clear", Phase: model.Failed, InputEvidence: "Exact",
					ClearSession: true, SessionUpdates: []model.SessionUpdate{{Slot: "ferry:ferry-gpt-6-astra-ap", Clear: true}}}); err != nil {
					return err
				}
				agent, _ := transaction.Agent("room", "worker-coder")
				pool, err := loadSessionPool(transaction, "room", agent.RoleID, agent)
				if err != nil {
					return err
				}
				wantDisplay := ""
				if display == "primary" {
					wantDisplay = display
				}
				if len(pool.Slots) != 2 || pool.Slots["ferry:ferry-gpt-6-astra-ap"].ID != "" || pool.Slots["model_hub:gpt-6-astra"] != primary || agent.SessionID != wantDisplay {
					t.Fatal(agent, pool)
				}
				return nil
			})
		})
	}
}

func TestCodexUnroutedNodeKeepsLegacySession(t *testing.T) {
	harness := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
	harness.write(func(transaction *store.Tx) error {
		agent, _ := transaction.Agent("room", "worker-coder")
		agent.SessionID = "unknown-provider"
		return transaction.PutAgent(agent)
	})
	first := sessionDispatch(harness, "old-node-first", false)
	if first.Agent.SessionID != "unknown-provider" || first.Agent.Provider != "ferry" || first.Agent.Model != "ferry-gpt-6-astra-ap" ||
		first.SessionPool != nil || !strings.Contains(first.Prompt, codexGuardrail) {
		t.Fatal(first)
	}
	harness.write(func(transaction *store.Tx) error {
		return harness.control.result(transaction, "mac", model.Result{TurnID: first.TurnID, Phase: model.Succeeded,
			InputEvidence: "Exact", SessionID: "ferry-only"})
	})
	second := sessionDispatch(harness, "old-node-second", false)
	if second.Agent.SessionID != "ferry-only" || second.Prompt != "continue" || second.GuideHash != "" {
		t.Fatal(second)
	}
}

func TestCodexNewDeletesExactRoomPrefixAndFencesLateResults(t *testing.T) {
	harness := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
	harness.write(func(transaction *store.Tx) error {
		for _, roomID := range []string{"t_a", "t_ab", "tXa"} {
			if err := transaction.PutRoom(model.Room{RoomID: roomID, Slug: roomID, ChatID: roomID, Kind: "task", Status: "active"}); err != nil {
				return err
			}
			for _, role := range []string{"coordinator", "worker"} {
				agent := model.Agent{RoomID: roomID, RoleID: role, RoleType: role, Node: "mac", Runner: "codex", Enabled: true, SessionID: "old"}
				if err := transaction.PutAgent(agent); err != nil {
					return err
				}
				if err := saveSessionPool(transaction, roomID, role, &model.SessionPool{Slots: map[string]model.SessionRef{"model_hub:gpt-6-astra": {ID: "old"}}}); err != nil {
					return err
				}
			}
		}
		agent, _ := transaction.Agent("t_a", "worker")
		if err := transaction.PutTurn(model.Turn{TurnID: "late", RoomID: "t_a", RoleID: "worker", Phase: model.Running, Trigger: "timer",
			Request: &model.Start{TurnID: "late", Agent: agent}}); err != nil {
			return err
		}
		event := model.InboxEvent{MessageID: "new-command", RoomID: "t_a", SenderOpenID: "owner", Source: "human", Body: "/new"}
		if _, err := transaction.InsertInbox(event); err != nil {
			return err
		}
		var jobs []job
		if err := harness.control.control(transaction, event, &jobs); err != nil {
			return err
		}
		if err := harness.control.result(transaction, "mac", model.Result{TurnID: "late", Phase: model.Succeeded, InputEvidence: "Exact",
			SessionID: "late-session", SessionUpdates: []model.SessionUpdate{{Slot: "ferry:ferry-gpt-6-astra-ap", ID: "late-session", MadeProgress: true}}}); err != nil {
			return err
		}
		for _, roomID := range []string{"t_a", "t_ab", "tXa"} {
			for _, role := range []string{"coordinator", "worker"} {
				value, err := transaction.Meta("codex_sessions:" + roomID + ":" + role)
				if err != nil || (value == "") != (roomID == "t_a") {
					t.Fatal(roomID, role, value, err)
				}
			}
		}
		agent, _ = transaction.Agent("t_a", "worker")
		if agent.SessionEpoch != 1 || agent.SessionID != "" {
			t.Fatal("late result resurrected session", agent)
		}
		return nil
	})
}

func TestSessionPoolEpochAndProviderModelIsolation(t *testing.T) {
	harness := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
	harness.write(func(transaction *store.Tx) error {
		agent, _ := transaction.Agent("room", "worker-coder")
		agent.SessionEpoch = 2
		old := &model.SessionPool{Epoch: 1, Slots: map[string]model.SessionRef{"ferry:old-model": {ID: "obsolete"}}}
		if err := saveSessionPool(transaction, "room", agent.RoleID, old); err != nil {
			return err
		}
		pool, err := loadSessionPool(transaction, "room", agent.RoleID, agent)
		if err != nil || pool.Epoch != 2 || len(pool.Slots) != 0 {
			t.Fatal(pool, err)
		}
		for index, slot := range []string{"model_hub:first", "model_hub:second", "ferry:first"} {
			pool.Apply(model.SessionUpdate{Slot: slot, ID: fmt.Sprint(index), MadeProgress: true})
		}
		if err := saveSessionPool(transaction, "room", agent.RoleID, pool); err != nil {
			return err
		}
		loaded, err := loadSessionPool(transaction, "room", agent.RoleID, agent)
		if err != nil || !reflect.DeepEqual(pool, loaded) || len(loaded.Slots) != 3 {
			t.Fatal(loaded, err)
		}
		return nil
	})
}

func TestCodexLegacyRouterNodeKeepsSessionAndEmbeddedGuide(t *testing.T) {
	harness := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
	directory := t.TempDir()
	program := filepath.Join(directory, "codex")
	if err := os.WriteFile(program, []byte(`#!/bin/sh
printf '%s\n' "$@" > args.txt
printf '%s\n' '{"type":"thread.started","thread_id":"legacy-session"}' '{"type":"turn.completed"}'
`), 0700); err != nil {
		t.Fatal(err)
	}
	harness.write(func(transaction *store.Tx) error {
		agent, _ := transaction.Agent("room", "worker-coder")
		agent.Provider, agent.SessionID, agent.Workdir = "auto", "legacy-session", directory
		return transaction.PutAgent(agent)
	})
	for index := range 3 {
		start := sessionDispatchCaps(harness, fmt.Sprintf("legacy-node-%d", index), []string{model.GPTRouterV1})
		if start.SessionPool != nil || start.Guide != "" || start.Agent.SessionID != "legacy-session" || start.Agent.Provider != "auto" ||
			strings.Contains(start.Prompt, codexGuardrail) != (index == 0) {
			t.Fatal("new Hub broke old router protocol", start)
		}
		var legacy struct {
			TurnID       string      `json:"turn_id"`
			SessionEpoch int64       `json:"session_epoch"`
			Agent        model.Agent `json:"agent"`
			Prompt       string      `json:"prompt"`
		}
		wire, _ := json.Marshal(start)
		if err := json.Unmarshal(wire, &legacy); err != nil {
			t.Fatal(err)
		}
		executor := runner.Runner{Executables: map[string]string{"codex": program}}
		result := executor.Run(context.Background(), model.Start{TurnID: legacy.TurnID, SessionEpoch: legacy.SessionEpoch,
			Agent: legacy.Agent, Prompt: legacy.Prompt, RouterBaseURL: "http://127.0.0.1:1/legacy", RouterToken: "fixture"}, nil)
		data, err := os.ReadFile(filepath.Join(directory, "args.txt"))
		if err != nil || result.Phase != model.Succeeded || result.SessionID != "legacy-session" || !strings.Contains(string(data), "exec\nresume\n") ||
			!strings.Contains(string(data), "legacy-session\n") || strings.Contains(string(data), codexGuardrail) != (index == 0) {
			t.Fatal("legacy CLI lost resumed session or guide", string(data), result, err)
		}
		harness.write(func(transaction *store.Tx) error {
			if err := harness.control.result(transaction, "mac", result); err != nil {
				return err
			}
			pool, err := transaction.Meta("codex_sessions:room:worker-coder")
			if err != nil || pool != "" {
				t.Fatal("legacy result unexpectedly created a session pool", pool, err)
			}
			return nil
		})
	}
}

func TestCodexUnroutedNodePreservesCustomModel(t *testing.T) {
	for _, modelName := range []string{"", "gpt-6-astra", "custom-ferry-model"} {
		t.Run(modelName, func(t *testing.T) {
			harness := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
			harness.write(func(transaction *store.Tx) error {
				agent, _ := transaction.Agent("room", "worker-coder")
				agent.Model, agent.Provider, agent.SessionID = modelName, "auto", "existing"
				return transaction.PutAgent(agent)
			})
			start := sessionDispatch(harness, "fallback", false)
			want := modelName
			if want == "" || want == "gpt-6-astra" {
				want = "ferry-gpt-6-astra-ap"
			}
			if start.Agent.Model != want || start.Agent.Provider != "ferry" || start.Agent.SessionID != "existing" || start.SessionPool != nil || start.Guide != "" {
				t.Fatal(start)
			}
		})
	}
}

func TestCorruptCodexPoolDoesNotBlockDispatchOrSettlement(t *testing.T) {
	harness := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
	corrupt := func(transaction *store.Tx) error {
		return transaction.SetMeta("codex_sessions:room:worker-coder", `{"last_seq":90,"slots":`)
	}
	harness.write(corrupt)
	start := sessionDispatch(harness, "corrupt-pool", true)
	if start.SessionPool == nil || len(start.SessionPool.Slots) != 0 || start.SessionPool.LastSeq != 0 || start.Agent.SessionID != "" {
		t.Fatal(start)
	}
	harness.write(corrupt)
	harness.write(func(transaction *store.Tx) error {
		if err := harness.control.result(transaction, "mac", model.Result{TurnID: start.TurnID, Phase: model.Succeeded, InputEvidence: "Exact",
			SessionID: "fresh", SessionUpdates: []model.SessionUpdate{{Slot: "model_hub:gpt-6-astra", ID: "fresh", MadeProgress: true}}}); err != nil {
			return err
		}
		agent, _ := transaction.Agent("room", "worker-coder")
		pool, err := loadSessionPool(transaction, "room", agent.RoleID, agent)
		if err != nil || pool.LastSeq != 1 || pool.Slots["model_hub:gpt-6-astra"].ID != "fresh" {
			t.Fatal(pool, err)
		}
		return nil
	})
}

func TestNewClearsUnicodeRoomWithoutPrefixCollisions(t *testing.T) {
	harness := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
	harness.write(func(transaction *store.Tx) error {
		for _, roomID := range []string{"任务_甲", "任务_甲b", "任务X甲"} {
			if err := transaction.PutRoom(model.Room{RoomID: roomID, Slug: roomID, ChatID: roomID, Kind: "task", Status: "active"}); err != nil {
				return err
			}
			if err := transaction.SetMeta("codex_sessions:"+roomID+":worker", `{"epoch":0}`); err != nil {
				return err
			}
		}
		event := model.InboxEvent{MessageID: "unicode-new", RoomID: "任务_甲", SenderOpenID: "owner", Source: "human", Body: "/new"}
		if _, err := transaction.InsertInbox(event); err != nil {
			return err
		}
		var jobs []job
		if err := harness.control.control(transaction, event, &jobs); err != nil {
			return err
		}
		for _, roomID := range []string{"任务_甲", "任务_甲b", "任务X甲"} {
			value, err := transaction.Meta("codex_sessions:" + roomID + ":worker")
			if err != nil || (value == "") != (roomID == "任务_甲") {
				t.Fatal(roomID, value, err)
			}
		}
		return nil
	})
}
