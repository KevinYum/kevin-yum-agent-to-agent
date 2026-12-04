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
