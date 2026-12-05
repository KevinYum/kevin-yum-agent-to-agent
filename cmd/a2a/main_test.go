package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/hub"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func TestCLIAdminCommandsUseOnlyUnixSocket(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "a2a-cli-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	socket := filepath.Join(root, "admin.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	received := make(chan hub.Command, 1)
	server := &http.Server{Handler: http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var command hub.Command
		if err := json.NewDecoder(request.Body).Decode(&command); err != nil {
			t.Error(err)
		}
		received <- command
		writer.Write([]byte(`{"ok":true}`))
	})}
	go server.Serve(listener)
	defer server.Close()
	for _, test := range []struct {
		args      []string
		operation string
	}{
		{[]string{"hub", "status"}, "hub status"},
		{[]string{"hub", "restart", "--turn-id", "calling"}, "hub restart"},
		{[]string{"room", "list"}, "room list"},
		{[]string{"room", "create", "--room", "room", "--slug", "slug", "--chat-id", "chat", "--persistent"}, "room create"},
		{[]string{"room", "pause", "--room", "room"}, "room pause"},
		{[]string{"room", "resume", "--room", "room"}, "room resume"},
		{[]string{"room", "close", "--room", "room"}, "room close"},
		{[]string{"role", "attach", "--room", "room", "--role", "worker-dev", "--node", "mac", "--runner", "codex"}, "role attach"},
		{[]string{"role", "detach", "--room", "room", "--role", "worker-dev"}, "role detach"},
		{[]string{"role", "move", "--room", "room", "--role", "worker-dev", "--node", "mac"}, "role move"},
		{[]string{"say", "--room", "room", "--message-id", "stable", "--text", "hello"}, "say"},
		{[]string{"timer", "set", "--room", "room", "--at", "2026-12-05T12:00:00Z", "--text", "scheduled"}, "timer set"},
		{[]string{"artifact", "publish", "--path", "report.md"}, "artifact publish"},
		{[]string{"migrate-v1", "--path", "fixture"}, "migrate-v1"},
	} {
		t.Run(test.operation, func(t *testing.T) {
			if err := runCtl(context.Background(), append([]string{"--socket", socket}, test.args...)); err != nil {
				t.Fatal(err)
			}
			command := <-received
			if command.Operation != test.operation {
				t.Fatal(command)
			}
			if command.Operation == "hub restart" && command.TurnID != "calling" {
				t.Fatal(command)
			}
			if command.Operation == "timer set" && (command.Timer.Body != "scheduled" || command.Timer.Remaining != 1 || command.Timer.DueAt == 0) {
				t.Fatal(command)
			}
		})
	}
	t.Setenv("A2A_ADMIN_SOCKET", socket)
	t.Setenv("A2A_ROOM_ID", "env-room")
	t.Setenv("A2A_TURN_ID", "env-turn")
	for _, test := range []struct {
		args                    []string
		runner, model, provider string
	}{
		{[]string{"room", "create", "--room-id", "child-room", "--slug", "child"}, "", "", ""},
		{[]string{"role", "attach", "--role", "coordinator"}, "", "", ""},
		{[]string{"role", "attach", "--role", "worker-one"}, "", "", ""},
		{[]string{"role", "attach", "--role", "worker-one", "--runner", "agy"}, "agy", "", ""},
		{[]string{"role", "attach", "--role", "worker-one", "--runner", "claude", "--node", "mac"}, "claude", "", ""},
		{[]string{"role", "attach", "--role", "worker-one", "--model", "custom", "--provider", "custom-provider"}, "", "custom", "custom-provider"},
		{[]string{"role", "attach", "--role", "worker-one", "--runner", "agy", "--provider", "explicit"}, "agy", "", "explicit"},
	} {
		if err := runCtl(context.Background(), test.args); err != nil {
			t.Fatal(err)
		}
		command := <-received
		if command.Agent.Runner != test.runner || command.Agent.Model != test.model || command.Agent.Provider != test.provider {
			t.Fatal(command)
		}
		if command.Agent.RoleType != "" || (command.Agent.Node != "" && command.Agent.Node != "mac") {
			t.Fatal("CLI filled server defaults", command)
		}
		if command.Operation == "room create" {
			if command.Room.RoomID != "child-room" {
				t.Fatal(command)
			}
		} else if command.Room.RoomID != "env-room" {
			t.Fatal(command)
		}
	}
	for _, operation := range []string{"say", "dispatch"} {
		if err := runCtl(context.Background(), []string{operation, "--role", "worker-one", "--text", "work"}); err != nil {
			t.Fatal(err)
		}
		command := <-received
		if command.Operation != operation || command.Room.RoomID != "env-room" || command.TurnID != "env-turn" ||
			command.Agent.RoleID != "worker-one" || command.Text != "work" {
			t.Fatal(command)
		}
	}
	t.Setenv("A2A_TURN_ID", "")
	if err := runCtl(context.Background(), []string{"dispatch", "--role", "worker-one", "--text", "external"}); err != nil {
		t.Fatal(err)
	}
	if command := <-received; command.TurnID != "" {
		t.Fatal(command)
	}
	if err := runCtl(context.Background(), []string{"artifact", "publish", "--file", "report.md"}); err != nil {
		t.Fatal(err)
	}
	if command := <-received; !filepath.IsAbs(command.Path) || filepath.Base(command.Path) != "report.md" {
		t.Fatal(command)
	}
}

func TestAgentDefaults(t *testing.T) {
	for _, role := range []string{"coordinator", "worker", "worker-test"} {
		agent := hub.DefaultAgent(model.Agent{RoleID: role})
		if agent.Node != "boe-cn" {
			t.Fatal(agent)
		}
		if role == "coordinator" {
			if agent.Runner != "agy" || agent.Model != "gemini-4-neon-high" || agent.Provider != "" {
				t.Fatal(agent)
			}
		} else if agent.Runner != "codex" || agent.Model != "ferry-gpt-6-astra-ap" || agent.Provider != "ferry" {
			t.Fatal(agent)
		}
	}
}

func TestProbeRequiresCredentialsAndHonorsHubLock(t *testing.T) {
	secret := filepath.Join(t.TempDir(), "secret")
	os.WriteFile(secret, []byte("fake-test-secret"), 0600)
	if err := probe(context.Background(), []string{"--secret-file", secret}); err == nil {
		t.Fatal("empty app accepted")
	}
	root := t.TempDir()
	lock, err := os.OpenFile(filepath.Join(root, ".hub.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	if err := probe(context.Background(), []string{"--root", root, "--app-id", "cli_production", "--secret-file", secret}); err == nil || !strings.Contains(err.Error(), "another Hub") {
		t.Fatal("probe ignored active Hub lock", err)
	}
}
