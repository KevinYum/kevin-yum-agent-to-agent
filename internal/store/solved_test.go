package store

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func TestSolveReceiptInputOrderingAndCallerOrigin(t *testing.T) {
	database, err := Open(context.Background(), filepath.Join(t.TempDir(), "solved.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	err = database.Write(context.Background(), func(transaction *Tx) error {
		if err := transaction.PutRoom(model.Room{RoomID: "room", Status: "active", Kind: "task"}); err != nil {
			return err
		}
		if err := transaction.PutAgent(model.Agent{RoomID: "room", RoleID: "coordinator", RoleType: "coordinator", Node: "mac", Runner: "agy"}); err != nil {
			return err
		}
		for _, trigger := range []string{"human", "timer", "dispatch"} {
			if err := transaction.PutTurn(model.Turn{TurnID: trigger, RoomID: "room", RoleID: "coordinator", Phase: model.Succeeded, Trigger: trigger}); err != nil {
				return err
			}
		}
		for _, test := range []struct {
			name, source, caller, state string
			created                     int64
			invalidates                 bool
		}{
			{"old", "human", "", "pending", 9, false},
			{"same", "human", "", "pending", 10, false},
			{"non-owner", "human", "", "superseded", 11, false},
			{"timer", "cli", "timer", "pending", 11, false},
			{"agent", "cli", "dispatch", "pending", 11, false},
			{"unknown-caller", "cli", "unknown", "pending", 11, false},
			{"human-cli", "cli", "human", "pending", 11, true},
			{"terminal", "cli", "", "pending", 11, true},
			{"human", "human", "", "pending", 11, true},
			{"voice", "voice", "", "pending", 11, true},
		} {
			initial := SolveState{OutboxID: "done", MessageID: "card", Solved: true, DoneAt: 10}
			if err := transaction.PutSolveState("room", initial); err != nil {
				return err
			}
			if _, err := transaction.InsertInbox(model.InboxEvent{MessageID: test.name, RoomID: "room", Source: test.source,
				CallerTurnID: test.caller, State: test.state, Body: "new work", CreatedAt: test.created}); err != nil {
				return err
			}
			state, err := transaction.SolveState("room")
			if err != nil || state.Solved == test.invalidates {
				t.Fatal(test, state, err)
			}
			if test.invalidates && (state.OutboxID != "" || state.MessageID != "") {
				t.Fatal("receipt not invalidated", state)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
