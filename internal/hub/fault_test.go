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

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/feishu"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/node"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	lark "github.com/larksuite/oapi-sdk-go/v3"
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
		Template: "none",
		Room:     model.Room{RoomID: "room", Slug: "room", ChatID: "chat"},
		Agent:    model.Agent{Node: "boe-cn", Runner: "agy", Workdir: config.Root}}); err != nil {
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

func TestCoordinatorWorkerRoundTrip(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "a2a")
	build := exec.Command("go", "build", "-o", binary, "./cmd/a2a")
	build.Dir = filepath.Join("..", "..")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatal(err, string(output))
	}
	for _, dispatch := range []string{"NEXT_TARGET", "ctl"} {
		for _, outcome := range []string{"success", "failure"} {
			t.Run(dispatch+"/"+outcome, func(t *testing.T) {
				config := faultConfig(t)
				control, err := Open(context.Background(), config)
				if err != nil {
					t.Fatal(err)
				}
				defer control.Close()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				for _, command := range []Command{
					{Operation: "room create", Room: model.Room{RoomID: "room", Slug: "roundtrip", ChatID: "chat"},
						Template: "none", Agent: model.Agent{Node: "mac", Workdir: config.Root}},
					{Operation: "role attach", Room: model.Room{RoomID: "room"},
						Agent: model.Agent{RoleID: "worker-1", Node: "mac", Runner: "agy", Workdir: config.Root, Readonly: true}},
				} {
					if _, err := control.Execute(ctx, command); err != nil {
						t.Fatal(err)
					}
				}
				sent := make(chan string, 10)
				api := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
					writer.Header().Set("Content-Type", "application/json")
					if strings.Contains(request.URL.Path, "tenant_access_token") {
						fmt.Fprint(writer, `{"code":0,"tenant_access_token":"test-token","expire":7200}`)
						return
					}
					var message struct {
						Content string `json:"content"`
					}
					if err := json.NewDecoder(request.Body).Decode(&message); err != nil {
						t.Error(err)
					}
					sent <- message.Content
					fmt.Fprint(writer, `{"code":0,"data":{"message_id":"reply-card"}}`)
				}))
				defer api.Close()
				control.Feishu.Bot, err = feishu.NewBot("cli_roundtrip", "test-secret", lark.WithOpenBaseUrl(api.URL))
				if err != nil {
					t.Fatal(err)
				}
				initial := `printf '%s\n' '{"event":"result","result":{"response":"收到，交给 worker-1 执行。\nNEXT_TARGET: @worker-1"}}'`
				if dispatch == "ctl" {
					initial = `'` + binary + `' ctl dispatch --role worker-1 --text "do the work" >/dev/null || exit 2
printf '%s\n' '{"event":"result","result":{"response":"收到，已派发给 worker-1。"}}'`
				}
				worker := `printf '%s\n' '{"event":"result","result":{"response":"worker complete"}}'`
				if outcome == "failure" {
					worker = "printf 'worker diagnostic\\n' >&2\nexit 1"
				}
				script := `#!/bin/sh
printf '%s\n' '{"event":"init","conversation_id":"live-session"}'
if [ "$A2A_ROLE_ID" = "coordinator" ]; then
  case "$*" in
    *"[WORKER_RESULT] role="*)
      printf '%s\n' "$*" > '` + config.Root + `/callback'
      printf '%s\n' '{"event":"result","result":{"response":"FEISHU_POST: SEND\n汇总：已收到 Worker 结果。"}}'
      ;;
    *) ` + initial + ` ;;
  esac
else
  echo ready > '` + config.Root + `/worker-ready'
  while [ ! -f '` + config.Root + `/release' ]; do sleep 0.02; done
  ` + worker + `
fi
`
				path := filepath.Join(config.Root, "fake-cli")
				if err := os.WriteFile(path, []byte(script), 0700); err != nil {
					t.Fatal(err)
				}
				hubDone := make(chan error, 1)
				go func() { hubDone <- control.Run(ctx) }()
				defer func() { cancel(); <-hubDone }()
				await(t, func() bool { return adminCall(config, Command{Operation: "hub status"}, nil) == nil })
				executor, err := node.Open("mac", filepath.Join(config.Root, "node"))
				if err != nil {
					t.Fatal(err)
				}
				executor.Runner.Executables = map[string]string{"agy": path}
				executor.Runner.Grace = 20 * time.Millisecond
				executor.HubURL, executor.Token = "ws://"+config.Listen+"/node", "test-mac"
				executor.Reconnect, executor.PingEvery = 20*time.Millisecond, 30*time.Millisecond
				nodeContext, stopNode := context.WithCancel(ctx)
				nodeDone := make(chan error, 1)
				go func() { nodeDone <- executor.Run(nodeContext) }()
				defer func() { stopNode(); <-nodeDone }()
				await(t, func() bool { return control.Broker.Status("mac").State == model.Ready })
				if err := control.Reconciler.Ingest(ctx, model.InboxEvent{MessageID: "human", RoomID: "room",
					SenderOpenID: config.OwnerOpenID, Source: "human", Body: "请派 Worker 完成任务并汇总"}); err != nil {
					t.Fatal(err)
				}
				await(t, func() bool {
					var count int
					err := control.Store.ReadDB.QueryRow("SELECT COUNT(*) FROM outbox WHERE kind='reply'").Scan(&count)
					_, ready := os.Stat(filepath.Join(config.Root, "worker-ready"))
					return err == nil && count == 1 && ready == nil
				})
				if err := control.Feishu.FlushMessages(ctx); err != nil {
					t.Fatal(err)
				}
				initialCard := <-sent
				if !strings.Contains(initialCard, "收到") || strings.Contains(initialCard, "NEXT_TARGET:") {
					t.Fatal(initialCard)
				}
				if err := os.WriteFile(filepath.Join(config.Root, "release"), []byte("go"), 0600); err != nil {
					t.Fatal(err)
				}
				await(t, func() bool {
					var count int
					return control.Store.ReadDB.QueryRow("SELECT COUNT(*) FROM turns WHERE trigger='dispatch_result' AND phase='Succeeded'").Scan(&count) == nil && count == 1
				})
				turns, err := control.Store.Turns(ctx, "")
				if err != nil || len(turns) != 3 {
					t.Fatal(turns, err)
				}
				byTrigger := make(map[string]model.Turn)
				for _, turn := range turns {
					byTrigger[turn.Trigger] = turn
					timeout := 900
					socket := config.AdminSocket
					if turn.RoleID == "worker-1" {
						timeout = 0
						socket = ""
					}
					if turn.CauseID != "human" || turn.Request.AdminSocket != socket || turn.Request.TimeoutSeconds != timeout {
						t.Fatal(turn.Request)
					}
				}
				child, callback := byTrigger["dispatch"], byTrigger["dispatch_result"]
				phase, reason, reply := model.Succeeded, "", "worker complete"
				if outcome == "failure" {
					phase, reason, reply = model.Failed, "exit status 1: worker diagnostic", ""
				}
				expected := fmt.Sprintf("[WORKER_RESULT] role=worker-1 phase=%s reason=%s\n%s", phase, reason, reply)
				if child.Phase != phase || child.ParentTurnID != byTrigger["human"].TurnID ||
					callback.ParentTurnID != child.TurnID || callback.Prompt != expected || callback.Request.Prompt != expected {
					t.Fatal(child, callback)
				}
				if err := control.Feishu.FlushMessages(ctx); err != nil {
					t.Fatal(err)
				}
				summary, alert := false, false
				for len(sent) > 0 {
					card := <-sent
					summary = summary || strings.Contains(card, "汇总")
					alert = alert || (strings.Contains(card, "🚨 异常告警 · worker-1 (Failed)") && strings.Contains(card, reason))
				}
				if !summary || alert != (outcome == "failure") {
					t.Fatal("missing summary or role alert", summary, alert)
				}
			})
		}
	}
}

func TestDispatchValidationAndExternalCause(t *testing.T) {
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
	command := Command{Operation: "dispatch", Room: model.Room{RoomID: "room"}, Agent: model.Agent{RoleID: "worker"}, Text: "external work"}
	id, err := control.Execute(ctx, command)
	if err != nil {
		t.Fatal(err)
	}
	turns, err := control.Store.Turns(ctx, "WHERE turn_id=?", id)
	if err != nil || len(turns) != 1 || turns[0].ParentTurnID != "" || turns[0].CauseID != turns[0].TurnID || turns[0].Trigger != "dispatch" {
		t.Fatal(turns, err)
	}
	if err := control.Reconciler.Ingest(ctx, model.InboxEvent{MessageID: "parent", RoomID: "room", Source: "human", SenderOpenID: config.OwnerOpenID, Body: "hello"}); err != nil {
		t.Fatal(err)
	}
	parents, err := control.Store.Turns(ctx, "WHERE trigger='human'")
	if err != nil || len(parents) != 1 {
		t.Fatal(parents, err)
	}
	command.TurnID, command.Agent.RoleID = parents[0].TurnID, "coordinator"
	if _, err := control.Execute(ctx, command); err == nil || !strings.Contains(err.Error(), "itself") {
		t.Fatal("self-dispatch accepted", err)
	}
	command.Agent.RoleID = "worker-missing"
	if _, err := control.Execute(ctx, command); err == nil || !strings.Contains(err.Error(), "worker-missing") {
		t.Fatal("missing target accepted", err)
	}
	command.Agent.RoleID = "worker"
	if _, err := control.Store.WriteDB.Exec("UPDATE agents SET enabled=0 WHERE role_id='worker'"); err != nil {
		t.Fatal(err)
	}
	if _, err := control.Execute(ctx, command); err == nil || !strings.Contains(err.Error(), "disabled") {
		t.Fatal("disabled target accepted", err)
	}
	if _, err := control.Store.WriteDB.Exec("UPDATE rooms SET status='paused'"); err != nil {
		t.Fatal(err)
	}
	if _, err := control.Execute(ctx, command); err == nil || !strings.Contains(err.Error(), "paused") {
		t.Fatal("paused room accepted dispatch", err)
	}
	if _, err := control.Store.WriteDB.Exec("UPDATE rooms SET status='closed'"); err != nil {
		t.Fatal(err)
	}
	if _, err := control.Execute(ctx, command); err == nil || !strings.Contains(err.Error(), "closed") {
		t.Fatal("closed room accepted dispatch", err)
	}
}

func TestSayToCoordinatorIgnoresInheritedCallingTurn(t *testing.T) {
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
	if _, err := control.Execute(ctx, Command{Operation: "room create",
		Room: model.Room{RoomID: "other", Slug: "other", ChatID: "other-chat"}}); err != nil {
		t.Fatal(err)
	}
	if err := control.Reconciler.Ingest(ctx, model.InboxEvent{MessageID: "parent", RoomID: "room",
		Source: "human", SenderOpenID: config.OwnerOpenID, Body: "hello"}); err != nil {
		t.Fatal(err)
	}
	parents, err := control.Store.Turns(ctx, "WHERE trigger='human'")
	if err != nil || len(parents) != 1 {
		t.Fatal(parents, err)
	}
	for _, room := range []string{"room", "other"} {
		for _, role := range []string{"", "coordinator"} {
			command := Command{Operation: "say", Room: model.Room{RoomID: room}, Agent: model.Agent{RoleID: role},
				TurnID: parents[0].TurnID, Text: "followup"}
			id, err := control.Execute(ctx, command)
			if err != nil {
				t.Fatal(room, role, err)
			}
			var target, source string
			if err := control.Store.ReadDB.QueryRow("SELECT target_role,source FROM inbox_events WHERE message_id=?", id).
				Scan(&target, &source); err != nil || target != "coordinator" || source != "cli" {
				t.Fatal("say bypassed normal ingest", target, source, err)
			}
			var relays int
			if err := control.Store.ReadDB.QueryRow("SELECT COUNT(*) FROM outbox WHERE room_id=? AND kind='status_card' AND meta_json LIKE '%\"card_kind\":\"relay\"%'", room).Scan(&relays); err != nil {
				t.Fatal(err)
			}
			if room == "other" && relays == 0 || room == "room" && relays != 0 {
				t.Fatal("cross-room relay notice changed", room, relays)
			}
		}
	}
	relays, err := control.Store.Turns(ctx, "WHERE room_id='other' AND trigger='human'")
	if err != nil || len(relays) != 1 {
		t.Fatal(relays, err)
	}
	if _, err := control.Execute(ctx, Command{Operation: "workflow activate", Room: model.Room{RoomID: "other"},
		TurnID: relays[0].TurnID}); err == nil || !strings.Contains(err.Error(), "CLI relays cannot approve") {
		t.Fatal("cross-room say acquired human approval authority", err)
	}
	id, err := control.Execute(ctx, Command{Operation: "say", Room: model.Room{RoomID: "room"},
		Agent: model.Agent{RoleID: "worker"}, TurnID: parents[0].TurnID, Text: "explicit worker"})
	if err != nil {
		t.Fatal(err)
	}
	children, err := control.Store.Turns(ctx, "WHERE turn_id=?", id)
	if err != nil || len(children) != 1 || children[0].ParentTurnID != parents[0].TurnID || children[0].Trigger != "dispatch" {
		t.Fatal("explicit worker say lost dispatch semantics", children, err)
	}
}

// Worker say previously bypassed dispatch guards and created a second coordinator turn.
func TestWorkerSayRejectedWhileExternalSayStillWorks(t *testing.T) {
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
	if err := control.Store.Write(ctx, func(tx *store.Tx) error {
		return tx.PutTurn(model.Turn{TurnID: "worker-parent", RoomID: "room", RoleID: "worker", Phase: model.Running, Trigger: "dispatch"})
	}); err != nil {
		t.Fatal(err)
	}
	for _, role := range []string{"", "coordinator", "worker"} {
		command := Command{Operation: "say", Room: model.Room{RoomID: "room"}, Agent: model.Agent{RoleID: role},
			TurnID: "worker-parent", MessageID: "worker-say-" + role, Text: "duplicate report"}
		if _, err := control.Execute(ctx, command); err == nil ||
			err.Error() != "workers cannot call say; finish your turn and Hub will automatically deliver [WORKER_RESULT] to coordinator" {
			t.Fatal("worker say accepted", role, err)
		}
		for _, table := range []string{"inbox_events", "outbox", "turns"} {
			var count int
			column := "turn_id"
			if table == "inbox_events" {
				column = "message_id"
			}
			if err := control.Store.ReadDB.QueryRow("SELECT COUNT(*) FROM "+table+" WHERE "+column+"=?", command.MessageID).Scan(&count); err != nil || count != 0 {
				t.Fatal("rejected say left side effects", table, count, err)
			}
		}
		command.TurnID, command.MessageID = "", "external-say-"+role
		if _, err := control.Execute(ctx, command); err != nil {
			t.Fatal("external say rejected", role, err)
		}
		if role == "worker" {
			var target string
			if err := control.Store.ReadDB.QueryRow("SELECT role_id FROM turns WHERE turn_id=?", command.MessageID).Scan(&target); err != nil || target != "worker" {
				t.Fatal("external worker say lost dispatch turn", target, err)
			}
			continue
		}
		var target string
		if err := control.Store.ReadDB.QueryRow("SELECT target_role FROM inbox_events WHERE message_id=?", command.MessageID).Scan(&target); err != nil || target != "coordinator" {
			t.Fatal("external say lost normal ingest", target, err)
		}
	}
}

func TestHubRestartRestrictedToConciergeAndForwardsTaskRequest(t *testing.T) {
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
	if err := control.Store.Write(ctx, func(transaction *store.Tx) error {
		if err := transaction.PutRoom(model.Room{RoomID: "concierge", Slug: "A2A 总控台", ChatID: "chat-concierge", Kind: "concierge", Persistent: true, Status: "active"}); err != nil {
			return err
		}
		if err := transaction.PutAgent(model.Agent{RoomID: "concierge", RoleID: "coordinator", RoleType: "coordinator", Node: "boe-cn", Runner: "agy", Model: "m", Workdir: "/tmp", Enabled: true}); err != nil {
			return err
		}
		if err := transaction.PutTurn(model.Turn{TurnID: "task-turn", RoomID: "room", RoleID: "coordinator", Phase: model.Running, Trigger: "human", CauseID: "c1"}); err != nil {
			return err
		}
		return transaction.PutTurn(model.Turn{TurnID: "concierge-turn", RoomID: "concierge", RoleID: "coordinator", Phase: model.Running, Trigger: "human", CauseID: "c2"})
	}); err != nil {
		t.Fatal(err)
	}
	// Task room restart must NOT set pending_restart, and must forward to concierge.
	forwarded, err := control.Execute(ctx, Command{
		Operation: "hub restart",
		Room:      model.Room{RoomID: "concierge"}, // spoofed room must be overridden by task-turn's RoomID
		TurnID:    "task-turn",
		Text:      "upgrade hub binary",
	})
	if err != nil {
		t.Fatal(err)
	}
	info, ok := forwarded.(map[string]any)
	if !ok || info["status"] != "forwarded_to_concierge" || info["concierge_room_id"] != "concierge" || info["from_room_id"] != "room" {
		t.Fatalf("unexpected forward result: %#v", forwarded)
	}
	pending, err := control.Store.Meta(ctx, "pending_restart")
	if err != nil || pending != "" {
		t.Fatalf("task room must not schedule pending_restart directly: %q %v", pending, err)
	}
	var body string
	if err := control.Store.ReadDB.QueryRow("SELECT body FROM inbox_events WHERE room_id='concierge' ORDER BY created_at DESC LIMIT 1").Scan(&body); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(body, "[HUB_RESTART_REQUEST]") || !strings.Contains(body, "upgrade hub binary") {
		t.Fatalf("concierge missing restart request body: %q", body)
	}
	// Concierge room restart must succeed directly.
	direct, err := control.Execute(ctx, Command{
		Operation: "hub restart",
		Room:      model.Room{RoomID: "concierge"},
		TurnID:    "concierge-turn",
	})
	if err != nil || direct != "pending_restart" {
		t.Fatalf("concierge restart failed: %#v %v", direct, err)
	}
	pending, err = control.Store.Meta(ctx, "pending_restart")
	if err != nil || pending != "waiting:concierge-turn" {
		t.Fatalf("expected waiting:concierge-turn, got %q %v", pending, err)
	}
}
