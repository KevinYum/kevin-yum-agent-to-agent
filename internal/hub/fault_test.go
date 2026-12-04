package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/node"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func faultConfig(t *testing.T) Config {
	t.Helper()
	root, err := os.MkdirTemp("/tmp", "a2a-fault-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	port := func() string {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		address := listener.Addr().String()
		listener.Close()
		return address
	}
	config := Config{Root: root, OwnerOpenID: "ou_owner", Offline: true, Listen: port(), HealthListen: port()}
	config.AdminSocket, config.GuardianSocket = filepath.Join(root, "admin.sock"), filepath.Join(root, "guardian.sock")
	config.Nodes = append(config.Nodes, struct {
		Name  string `json:"name"`
		Token string `json:"token"`
	}{Name: "mac", Token: "test-mac"})
	return config
}

func seed(t *testing.T, config Config) {
	t.Helper()
	control, err := Open(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	if _, err := control.Execute(context.Background(), Command{Operation: "room create",
		Room:  model.Room{RoomID: "room", Slug: "room", ChatID: "chat"},
		Agent: model.Agent{Node: "boe-cn", Runner: "agy", Workdir: config.Root}}); err != nil {
		t.Fatal(err)
	}
	if _, err := control.Execute(context.Background(), Command{Operation: "role attach", Room: model.Room{RoomID: "room"},
		Agent: model.Agent{RoleID: "worker", RoleType: "worker", Node: "mac", Runner: "agy", Workdir: config.Root}}); err != nil {
		t.Fatal(err)
	}
}

func await(t *testing.T, predicate func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if predicate() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("fault test condition timed out")
}

func TestFaultHelperProcess(t *testing.T) {
	mode := os.Getenv("A2A_FAULT_HELPER")
	if mode == "" {
		return
	}
	var config Config
	if err := json.Unmarshal([]byte(os.Getenv("A2A_FAULT_CONFIG")), &config); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer cancel()
	if mode == "hub" {
		control, err := Open(ctx, config)
		if err != nil {
			t.Fatal(err)
		}
		defer control.Close()
		handle := control.Broker.Handle
		var dropped atomic.Bool
		control.Broker.Handle = func(ctx context.Context, name string, envelope model.Envelope) error {
			if envelope.Type == model.Accepted && dropped.CompareAndSwap(false, true) {
				return errors.New("injected StartTurn ACK loss")
			}
			return handle(ctx, name, envelope)
		}
		if err := control.Run(ctx); err != nil && ctx.Err() == nil {
			t.Fatal(err)
		}
		return
	}
	executor, err := node.Open("mac", filepath.Join(config.Root, "node"))
	if err != nil {
		t.Fatal(err)
	}
	executor.Runner.Executables = map[string]string{"agy": filepath.Join(config.Root, "worker")}
	executor.HubURL, executor.Token = "ws://"+config.Listen+"/node", "test-mac"
	executor.Reconnect, executor.PingEvery = 30*time.Millisecond, 50*time.Millisecond
	if err := executor.Run(ctx); err != nil && ctx.Err() == nil {
		t.Fatal(err)
	}
}

func helper(t *testing.T, config Config, mode string) *exec.Cmd {
	t.Helper()
	data, _ := json.Marshal(config)
	command := exec.Command(os.Args[0], "-test.run=^TestFaultHelperProcess$")
	command.Env = append(os.Environ(), "A2A_FAULT_HELPER="+mode, "A2A_FAULT_CONFIG="+string(data))
	log, err := os.OpenFile(filepath.Join(config.Root, mode+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	command.Stdout, command.Stderr = log, log
	if err := command.Start(); err != nil {
		log.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { log.Close() })
	return command
}

func adminCall(config Config, command Command, result any) error {
	body, _ := json.Marshal(command)
	client := UnixClient(config.AdminSocket)
	client.Timeout = time.Second
	defer client.CloseIdleConnections()
	response, err := client.Post("http://hub/ctl", "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return fmt.Errorf("admin HTTP %d", response.StatusCode)
	}
	if result != nil {
		return json.NewDecoder(response.Body).Decode(result)
	}
	return nil
}

func TestSIGKILLHubPreservesIndependentNodeAndLostStartACK(t *testing.T) {
	config := faultConfig(t)
	seed(t, config)
	body := "#!/bin/sh\necho once >> '" + config.Root + "/starts'\necho $$ > '" + config.Root + "/worker.pid'\nwhile [ ! -f '" + config.Root + "/release' ]; do sleep 0.02; done\nprintf '%s\\n' '{\"event\":\"result\",\"result\":{\"response\":\"completed\"}}'\n"
	if err := os.WriteFile(filepath.Join(config.Root, "worker"), []byte(body), 0700); err != nil {
		t.Fatal(err)
	}
	first := helper(t, config, "hub")
	firstWaited := false
	t.Cleanup(func() {
		if !firstWaited {
			first.Process.Kill()
			first.Wait()
		}
	})
	await(t, func() bool { return adminCall(config, Command{Operation: "hub status"}, nil) == nil })
	executor := helper(t, config, "node")
	t.Cleanup(func() { executor.Process.Signal(syscall.SIGTERM); executor.Wait() })
	input := Command{Operation: "say", Room: model.Room{RoomID: "room"}, Agent: model.Agent{RoleID: "worker"}, MessageID: "same-message", Text: "run worker"}
	if err := adminCall(config, input, nil); err != nil {
		t.Fatal(err)
	}
	if err := adminCall(config, input, nil); err != nil {
		t.Fatal(err)
	}
	await(t, func() bool {
		data, _ := os.ReadFile(filepath.Join(config.Root, "starts"))
		return string(data) == "once\n"
	})
	var before struct {
		Turns []model.Turn `json:"turns"`
	}
	await(t, func() bool {
		if adminCall(config, Command{Operation: "hub status"}, &before) != nil {
			return false
		}
		for _, turn := range before.Turns {
			if turn.RoleID == "worker" && turn.Phase == model.Running && turn.Reason == "" {
				return true
			}
		}
		return false
	})
	first.Process.Kill()
	first.Wait()
	firstWaited = true
	pidBytes, _ := os.ReadFile(filepath.Join(config.Root, "worker.pid"))
	var pid int
	fmt.Sscan(string(pidBytes), &pid)
	if err := syscall.Kill(pid, 0); err != nil || executor.Process.Signal(syscall.Signal(0)) != nil {
		t.Fatal("Hub SIGKILL killed independent worker", err)
	}
	second := helper(t, config, "hub")
	t.Cleanup(func() { second.Process.Signal(syscall.SIGTERM); second.Wait() })
	await(t, func() bool { return adminCall(config, Command{Operation: "hub status"}, nil) == nil })
	if err := os.WriteFile(filepath.Join(config.Root, "release"), []byte("done"), 0600); err != nil {
		t.Fatal(err)
	}
	var after struct {
		Turns     []model.Turn `json:"turns"`
		Readiness struct {
			WS bool `json:"ws_connected"`
		} `json:"readiness"`
	}
	await(t, func() bool {
		if adminCall(config, Command{Operation: "hub status"}, &after) != nil {
			return false
		}
		for _, turn := range after.Turns {
			if turn.RoleID == "worker" && turn.Phase == model.Succeeded {
				return true
			}
		}
		return false
	})
	callbacks := 0
	for _, turn := range after.Turns {
		if turn.Trigger == "dispatch_result" {
			callbacks++
		}
	}
	starts, _ := os.ReadFile(filepath.Join(config.Root, "starts"))
	if callbacks != 1 || string(starts) != "once\n" || after.Readiness.WS {
		t.Fatal(callbacks, string(starts), after.Readiness.WS)
	}
	await(t, func() bool {
		matches, _ := filepath.Glob(filepath.Join(config.Root, "node", "outbox", "*.json"))
		return len(matches) == 0
	})
}

func TestControlContractsBudgetAndMigration(t *testing.T) {
	config := faultConfig(t)
	seed(t, config)
	control, err := Open(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- control.Reconciler.Run(ctx) }()
	defer func() { cancel(); <-done }()
	control.Reconciler.Budget = 2
	for index := range 3 {
		err := control.Reconciler.Dispatch(ctx, model.Turn{TurnID: fmt.Sprint("dispatch-", index), RoomID: "room", RoleID: "worker", Trigger: "dispatch", CauseID: "cause"})
		if err != nil {
			t.Fatal(err)
		}
	}
	var status string
	control.Store.ReadDB.QueryRow("SELECT status FROM rooms").Scan(&status)
	if status != "paused" {
		t.Fatal("callback budget did not pause room", status)
	}
	for _, operation := range []string{"room resume", "room pause"} {
		if _, err := control.Execute(ctx, Command{Operation: operation, Room: model.Room{RoomID: "room"}}); err != nil {
			t.Fatal(err)
		}
	}
	migration := filepath.Join(config.Root, "v1", "task")
	os.MkdirAll(migration, 0700)
	manifest := fmt.Sprintf(`{"task_id":"legacy","initial_slug":"legacy","status":"paused","persistent":true,
"feishu":{"chat_id":"legacy-chat","bot_app_id":%q},"roles":{"coordinator":{"enabled":true,"agent":"antigravity","host":"BOE-CN","cli_session_id":"kept"},"auditor":{"enabled":true,"agent":"claude-code","host":"mac"}}}`, "cli_production")
	os.WriteFile(filepath.Join(migration, "manifest.json"), []byte(manifest), 0600)
	for attempt := range 2 {
		ids, err := control.MigrateV1(ctx, filepath.Dir(migration))
		if err != nil || len(ids) != 1-attempt {
			t.Fatal(ids, err)
		}
	}
	err = control.Store.Write(ctx, func(transaction *store.Tx) error {
		agent, err := transaction.Agent("legacy", "worker-reviewer")
		if err != nil || agent.RoleType != "worker" || agent.Playbook != "auditor" {
			t.Fatal(agent, err)
		}
		coordinator, err := transaction.Agent("legacy", "coordinator")
		if err != nil || coordinator.SessionID != "kept" {
			t.Fatal(coordinator, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := control.Execute(ctx, Command{Operation: "room close", Room: model.Room{RoomID: "legacy"}}); err == nil {
		t.Fatal("persistent room closed")
	}
	if _, err := control.Execute(ctx, Command{Operation: "role attach", Room: model.Room{RoomID: "legacy"},
		Agent: model.Agent{RoleID: "worker-bad", RoleType: "worker", Node: "boe-cn", Runner: "claude"}}); err == nil {
		t.Fatal("Claude allowed on BOE-CN")
	}
	request, _ := http.NewRequest("GET", "/healthz", nil)
	writer := httptest.NewRecorder()
	control.Health(writer, request)
	ready := strings.Contains(writer.Body.String(), `"liveness":"ok"`) && strings.Contains(writer.Body.String(), `"ws_connected":false`)
	if !ready {
		t.Fatal(writer.Body.String())
	}
}

func TestCancelACKLossLateInputACKAndNewEpoch(t *testing.T) {
	config := faultConfig(t)
	seed(t, config)
	control, err := Open(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	if _, err := control.Store.WriteDB.Exec("UPDATE agents SET node='mac' WHERE role_id='coordinator'"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- control.Reconciler.Run(ctx) }()
	defer func() { cancel(); <-done }()
	handle := control.Broker.Handle
	var dropped atomic.Bool
	control.Broker.Handle = func(ctx context.Context, name string, envelope model.Envelope) error {
		if envelope.Type == model.TurnResult && dropped.CompareAndSwap(false, true) {
			return errors.New("injected cancellation terminal ACK loss")
		}
		return handle(ctx, name, envelope)
	}
	server := httptest.NewServer(control.Broker)
	defer server.Close()
	path := filepath.Join(config.Root, "late-ack")
	body := `#!/bin/sh
trap 'printf "%s\n" '\''{"event":"step_update","step_update":{"step_type":"user_input","state":"DONE","step_index":12,"conversation_id":"old-session"}}'\''; exit 0' INT
printf '%s\n' '{"event":"init","conversation_id":"old-session"}'
echo ready >> '` + path + `.ready'
while :; do sleep 0.02; done
`
	os.WriteFile(path, []byte(body), 0700)
	executor, err := node.Open("mac", filepath.Join(config.Root, "node"))
	if err != nil {
		t.Fatal(err)
	}
	executor.Runner.Executables = map[string]string{"agy": path}
	executor.Runner.Grace = time.Second
	executor.HubURL = "ws" + strings.TrimPrefix(server.URL, "http")
	executor.Token = "test-mac"
	executor.Reconnect, executor.PingEvery = 20*time.Millisecond, 30*time.Millisecond
	nodeCtx, stopNode := context.WithCancel(context.Background())
	nodeDone := make(chan error, 1)
	go func() { nodeDone <- executor.Run(nodeCtx) }()
	defer func() { stopNode(); <-nodeDone }()
	input := func(id, body string) {
		t.Helper()
		if err := control.Reconciler.Ingest(ctx, model.InboxEvent{MessageID: id, RoomID: "room", SenderOpenID: "ou_owner", Source: "human", Body: body}); err != nil {
			t.Fatal(err)
		}
	}
	input("first", "first")
	await(t, func() bool { data, _ := os.ReadFile(path + ".ready"); return strings.Count(string(data), "ready") == 1 })
	control.Feishu.ConnectionChanged(false)
	if len(executor.Inventory().RunningTurns) != 1 {
		t.Fatal("Feishu disconnect affected worker")
	}
	first := executor.Inventory().RunningTurns[0]
	input("second", "second")
	await(t, func() bool {
		var count int
		control.Store.ReadDB.QueryRow("SELECT COUNT(*) FROM turns WHERE turn_id=? AND phase='Interrupted'", first.TurnID).Scan(&count)
		return count == 1 && dropped.Load()
	})
	await(t, func() bool { data, _ := os.ReadFile(path + ".ready"); return strings.Count(string(data), "ready") == 2 })
	var cursor string
	control.Store.ReadDB.QueryRow("SELECT state FROM inbox_events WHERE message_id='first'").Scan(&cursor)
	if cursor != "committed" {
		t.Fatal("late ACK was ignored", cursor)
	}
	input("new", "/new")
	await(t, func() bool { return len(executor.Inventory().RunningTurns) == 0 })
	await(t, func() bool {
		var session string
		var epoch int
		control.Store.ReadDB.QueryRow("SELECT session_id,session_epoch FROM agents WHERE role_id='coordinator'").Scan(&session, &epoch)
		return session == "" && epoch == 1
	})
	await(t, func() bool {
		var stale int
		control.Store.ReadDB.QueryRow("SELECT COUNT(*) FROM turns WHERE reason='stale_epoch'").Scan(&stale)
		return stale == 1
	})
}
