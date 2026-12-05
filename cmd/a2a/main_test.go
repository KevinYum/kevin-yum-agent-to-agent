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
	specPath := filepath.Join(root, "spec.json")
	if err := os.WriteFile(specPath, []byte(`{"nodes":[{"id":"build","role":"worker"}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		args      []string
		operation string
	}{
		{[]string{"hub", "status"}, "hub status"},
		{[]string{"fleet", "status"}, "fleet status"},
		{[]string{"fleet", "upgrade", "--version", "v2", "--nodes", "mac", "--hub", "--force", "--bin-dir", "/tmp/test-bin"}, "fleet upgrade"},
		{[]string{"hub", "restart", "--turn-id", "calling"}, "hub restart"},
		{[]string{"room", "list"}, "room list"},
		{[]string{"room", "create", "--room", "room", "--slug", "slug", "--chat-id", "chat", "--persistent"}, "room create"},
		{[]string{"room", "create", "--room", "room", "--template", "quick-fix"}, "room create"},
		{[]string{"workflow", "show", "--room", "room"}, "workflow show"},
		{[]string{"workflow", "show", "--room", "room", "--wf", "stage-1"}, "workflow show"},
		{[]string{"workflow", "list", "--room", "room"}, "workflow list"},
		{[]string{"workflow", "archive", "--room", "room"}, "workflow archive"},
		{[]string{"workflow", "next", "--room", "room", "--wf", "stage-2", "--file", specPath, "--activate"}, "workflow next"},
		{[]string{"workflow", "next", "--room", "room", "--wf", "stage-2", "--spec", `{"nodes":[{"id":"build","role":"worker"}]}`, "--activate"}, "workflow next"},
		{[]string{"workflow", "set", "--room", "room", "--template", "dev-ship"}, "workflow set"},
		{[]string{"workflow", "set", "--room", "room", "--file", specPath}, "workflow set"},
		{[]string{"workflow", "set", "--room", "room", "--spec", `{"nodes":[{"id":"build","role":"worker"}]}`}, "workflow set"},
		{[]string{"workflow", "activate", "--room", "room", "--approve", "design"}, "workflow activate"},
		{[]string{"workflow", "approve", "--room", "room", "--step", "design"}, "workflow approve"},
		{[]string{"workflow", "retry", "--room", "room", "--step", "build", "--text", "fix"}, "workflow retry"},
		{[]string{"workflow", "skip", "--room", "room", "--step", "build"}, "workflow skip"},
		{[]string{"workflow", "revise", "--room", "room", "--wf", "stage-1", "--file", specPath, "--expect-rev", "2", "--approve-gate", "design", "--summary", "change"}, "workflow revise"},
		{[]string{"workflow", "revise", "--room", "room", "--discard"}, "workflow revise"},
		{[]string{"workflow", "revise", "--room", "room", "--template", "quick-fix"}, "workflow revise"},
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
			if command.Operation == "fleet upgrade" && (command.Version != "v2" || command.Nodes != "mac" || !command.Hub || !command.Force || command.BinDir != "/tmp/test-bin") {
				t.Fatal(command)
			}
			if strings.HasPrefix(command.Operation, "workflow ") {
				if command.Operation == "workflow revise" {
					if command.Discard || command.Template != "" {
						if command.ExpectRev != -1 || len(command.Spec) != 0 {
							t.Fatal(command)
						}
					} else if command.ExpectRev != 2 || command.ApproveGate != "design" || command.Summary != "change" ||
						command.WorkflowID != "stage-1" || !json.Valid(command.Spec) || command.Path != "" {
						t.Fatal(command)
					}
				}
				if command.Operation == "workflow next" && (command.WorkflowID != "stage-2" || !command.Activate || !json.Valid(command.Spec) || command.Path != "") {
					t.Fatal(command)
				}
				if command.Agent.Node != "" {
					t.Fatal("workflow step collided with host node", command)
				}
				if command.Operation == "workflow activate" && command.Approve != "design" {
					t.Fatal(command)
				}
				if command.Operation == "workflow retry" && (command.Step != "build" || command.Text != "fix") {
					t.Fatal(command)
				}
				if command.Operation == "workflow set" && command.Template == "" && (!json.Valid(command.Spec) || command.Path != "") {
					t.Fatal("file not transferred as JSON spec", command)
				}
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
	for _, selector := range [][]string{{"--turn-id", "target-turn"}, {"--role", "worker-coder"}} {
		args := append([]string{"turn", "cancel", "--text", "hung"}, selector...)
		if err := runCtl(context.Background(), args); err != nil {
			t.Fatal(err)
		}
		command := <-received
		if command.Operation != "turn cancel" || command.Room.RoomID != "env-room" || command.Text != "hung" ||
			(selector[0] == "--role" && (command.TurnID != "" || command.Agent.RoleID != "worker-coder")) ||
			(selector[0] == "--turn-id" && (command.TurnID != "target-turn" || command.Agent.RoleID != "")) {
			t.Fatal("caller environment became cancellation target", command)
		}
	}
	for _, args := range [][]string{{"turn", "cancel"}, {"turn", "cancel", "--turn-id", "target", "--role", "worker"},
		{"turn", "cancel", "--room", "", "--turn-id", "target"}} {
		if err := runCtl(context.Background(), args); err == nil {
			t.Fatal("invalid cancellation selectors accepted", args)
		}
	}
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
		} else if agent.Runner != "codex" || agent.Model != "gpt-6-astra" || agent.Provider != "auto" {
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
