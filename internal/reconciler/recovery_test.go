package reconciler

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/broker"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/node"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func TestHubReplacementReconcilesIndependentNode(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, "a2a.db")
	database, err := store.Open(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	if err := database.Write(context.Background(), func(transaction *store.Tx) error {
		if err := transaction.PutRoom(model.Room{RoomID: "room", Slug: "recover", ChatID: "chat", Kind: "task", Status: "active"}); err != nil {
			return err
		}
		for _, agent := range []model.Agent{
			{RoomID: "room", RoleID: "coordinator", RoleType: "coordinator", Node: "boe-cn", Runner: "agy", Enabled: true},
			{RoomID: "room", RoleID: "worker", RoleType: "worker", Node: "mac", Runner: "agy", Enabled: true, Workdir: directory, StepIndex: -1},
		} {
			if err := transaction.PutAgent(agent); err != nil {
				return err
			}
		}
		return transaction.SetMeta("pending_restart", "ready")
	}); err != nil {
		t.Fatal(err)
	}
	configs := []model.NodeConfig{{Name: "mac", Token: "mac"}, {Name: "boe-cn", Token: "boe"}}
	firstBroker, _ := broker.New(configs)
	var active atomic.Pointer[broker.Broker]
	active.Store(firstBroker)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) { active.Load().ServeHTTP(writer, request) }))
	defer server.Close()
	first := New(database, firstBroker, "owner")
	firstContext, stopFirst := context.WithCancel(context.Background())
	firstDone := make(chan error, 1)
	go func() { firstDone <- first.Run(firstContext) }()
	firstStopped := false
	defer func() {
		if !firstStopped {
			stopFirst()
			firstBroker.Close()
			<-firstDone
			database.Close()
		}
	}()
	executor, err := node.Open("mac", filepath.Join(directory, "node"))
	if err != nil {
		t.Fatal(err)
	}
	counter, release := filepath.Join(directory, "count"), filepath.Join(directory, "release")
	executable := filepath.Join(directory, "cli")
	body := "#!/bin/sh\necho once >> '" + counter + "'\nwhile [ ! -f '" + release + "' ]; do sleep 0.02; done\nprintf '%s\\n' '{\"event\":\"result\",\"result\":{\"response\":\"finished while hub restarted\"}}'\n"
	if err := os.WriteFile(executable, []byte(body), 0700); err != nil {
		t.Fatal(err)
	}
	executor.Runner.Executables = map[string]string{"agy": executable}
	executor.HubURL = "ws" + strings.TrimPrefix(server.URL, "http")
	executor.Token = "mac"
	executor.Reconnect = 30 * time.Millisecond
	executor.PingEvery = 30 * time.Millisecond
	nodeContext, stopNode := context.WithCancel(context.Background())
	nodeDone := make(chan error, 1)
	go func() { nodeDone <- executor.Run(nodeContext) }()
	defer func() { stopNode(); <-nodeDone }()
	await(t, func() bool { return firstBroker.Status("mac").State == model.Ready })
	if err := first.Dispatch(firstContext, model.Turn{TurnID: "survivor", RoomID: "room", RoleID: "worker", CauseID: "human", Trigger: "dispatch", Prompt: "work"}); err != nil {
		t.Fatal(err)
	}
	await(t, func() bool { data, _ := os.ReadFile(counter); return string(data) == "once\n" })
	stopFirst()
	firstBroker.Close()
	<-firstDone
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	firstStopped = true
	if len(executor.Inventory().RunningTurns) != 1 {
		t.Fatal("Hub shutdown killed node CLI")
	}
	reopened, err := store.Open(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	secondBroker, _ := broker.New(configs)
	second := New(reopened, secondBroker, "owner")
	secondContext, stopSecond := context.WithCancel(context.Background())
	secondDone := make(chan error, 1)
	go func() { secondDone <- second.Run(secondContext) }()
	defer func() { stopSecond(); secondBroker.Close(); <-secondDone }()
	active.Store(secondBroker)
	firstBroker.Close()
	await(t, func() bool { return secondBroker.Status("mac").State == model.Ready })
	if err := os.WriteFile(release, []byte("go"), 0600); err != nil {
		t.Fatal(err)
	}
	await(t, func() bool {
		var count int
		err := reopened.ReadDB.QueryRow("SELECT COUNT(*) FROM turns WHERE turn_id='survivor' AND phase='Succeeded'").Scan(&count)
		return err == nil && count == 1 && len(executor.Inventory().Results) == 0
	})
	var callbacks int
	if err := reopened.ReadDB.QueryRow("SELECT COUNT(*) FROM turns WHERE parent_turn_id='survivor'").Scan(&callbacks); err != nil || callbacks != 1 {
		t.Fatal(callbacks, err)
	}
	data, _ := os.ReadFile(counter)
	if string(data) != "once\n" {
		t.Fatal("Hub replacement reran worker", string(data))
	}
}

func TestStoppedReconcilerReleasesProtocolWaiters(t *testing.T) {
	database, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "a2a.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	transport, _ := broker.New([]model.NodeConfig{{Name: "mac", Token: "mac"}})
	reconciler := New(database, transport, "owner")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := reconciler.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	callContext, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	if err := reconciler.Tick(callContext); !errors.Is(err, context.Canceled) {
		t.Fatal("waiter stuck after shutdown", err)
	}
}
