package feishu

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/broker"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/reconciler"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	"golang.org/x/time/rate"
)

func TestProbeRejectsDeliveredMessagesWithoutACK(t *testing.T) {
	var event larkim.P2MessageReceiveV1
	if err := json.Unmarshal([]byte(`{"event":{"sender":{"sender_type":"user","sender_id":{"open_id":"ou_owner"}},"message":{"message_id":"probe-message","chat_id":"chat","message_type":"text","content":"{\"text\":\"hello\"}","create_time":"1700000000000"}}}`), &event); err != nil {
		t.Fatal(err)
	}
	adapter := New(nil, nil, "", func() {})
	for _, incoming := range []*larkim.P2MessageReceiveV1{&event, nil, {}} {
		if err := adapter.Handle(context.Background(), incoming); err == nil {
			t.Fatal("probe acknowledged an event")
		}
	}
}

func TestArbitraryAppCredentials(t *testing.T) {
	adapter := New(nil, nil, "", func() {})
	for _, app := range []string{"cli_production", "cli_test_other"} {
		bot, err := NewBot(app, "secret")
		if err != nil || bot.AppID != app {
			t.Fatal(bot, err)
		}
		first, err := adapter.WS(app, "secret")
		if err != nil {
			t.Fatal(err)
		}
		second, err := adapter.WS(app, "secret")
		if err != nil || first == second {
			t.Fatal("WS client was reused", err)
		}
	}
	for _, pair := range [][2]string{{"", "secret"}, {"cli", ""}, {" ", "secret"}} {
		if _, err := NewBot(pair[0], pair[1]); err == nil {
			t.Fatal("invalid bot credentials accepted")
		}
		if _, err := adapter.WS(pair[0], pair[1]); err == nil {
			t.Fatal("invalid WS credentials accepted")
		}
	}
}

func TestCatchupIsolatesEachRoomFailure(t *testing.T) {
	for _, failure := range []string{"http", "message", "pagination"} {
		t.Run(failure, func(t *testing.T) {
			adapter, control := setup(t, func(writer http.ResponseWriter, request *http.Request) {
				if request.URL.Query().Get("container_id") == "bad-chat" {
					switch failure {
					case "http":
						fmt.Fprint(writer, `{"code":99991400,"msg":"try later"}`)
					case "message":
						fmt.Fprint(writer, `{"code":0,"data":{"items":[{"message_id":"bad","msg_type":"text","create_time":"invalid","sender":{"id":"ou_owner","sender_type":"user"},"body":{"content":"{\"text\":\"bad\"}"}}]}}`)
					case "pagination":
						fmt.Fprint(writer, `{"code":0,"data":{"has_more":true,"page_token":""}}`)
					}
					return
				}
				fmt.Fprint(writer, `{"code":0,"data":{"items":[{"message_id":"good","msg_type":"text","create_time":"1700000000000","sender":{"id":"ou_owner","sender_type":"user"},"body":{"content":"{\"text\":\"hello\"}"}}]}}`)
			})
			if err := adapter.Store.Write(context.Background(), func(transaction *store.Tx) error {
				return transaction.PutRoom(model.Room{RoomID: "bad-room", Slug: "bad", ChatID: "bad-chat", Kind: "task", Status: "active"})
			}); err != nil {
				t.Fatal(err)
			}
			if err := adapter.CatchupActiveRooms(context.Background()); err == nil {
				t.Fatal("room error not retained for retry")
			}
			if err := control.Tick(context.Background()); err != nil {
				t.Fatal(err)
			}
			var count int
			if err := adapter.Store.ReadDB.QueryRow("SELECT COUNT(*) FROM inbox_events WHERE message_id='good'").Scan(&count); err != nil || count != 1 {
				t.Fatal("healthy room catchup was blocked", count, err)
			}
		})
	}
}

func TestReactionMatchesConfiguredApp(t *testing.T) {
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		if strings.HasSuffix(request.URL.Path, "/bot/v3/info") {
			fmt.Fprint(writer, `{"code":0,"bot":{"open_id":"ou_bot"}}`)
			return
		}
		fmt.Fprint(writer, `{"code":0,"data":{"items":[
{"reaction_id":"other","operator":{"operator_type":"app","operator_id":"cli_other"}},
{"reaction_id":"ours","operator":{"operator_type":"app","operator_id":"cli_production"}}]}}`)
	})
	id, err := adapter.findReaction(context.Background(), "input")
	if err != nil || id != "ours" {
		t.Fatal(id, err)
	}
}

func TestIdleFeishuReadsDoNotAcquireWriteLock(t *testing.T) {
	adapter, control := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		if strings.HasSuffix(request.URL.Path, "/messages") {
			fmt.Fprint(writer, `{"code":0,"data":{"message_id":"card"}}`)
			return
		}
		fmt.Fprint(writer, `{"code":0}`)
	})
	cards := NewCards(adapter.Store, adapter.Bot)
	cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	now := time.Now()
	if err := control.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := cards.Update(context.Background(), "room", "title", "body", now); err != nil {
		t.Fatal(err)
	}
	lock, err := adapter.Store.WriteDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for _, read := range []func(context.Context) error{adapter.FlushMessages, adapter.SyncNames, adapter.SyncReactions} {
		if err := read(ctx); err != nil {
			t.Fatal("idle reader acquired writer", err)
		}
	}
	if err := cards.Update(ctx, "room", "title", "body", now.Add(time.Hour)); err != nil {
		t.Fatal("unchanged card acquired writer", err)
	}
}

func TestOutboxWakesForNewMessages(t *testing.T) {
	sent := make(chan struct{}, 2)
	adapter, control := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != "POST" || !strings.HasSuffix(request.URL.Path, "/messages") {
			t.Errorf("unexpected API request: %s %s", request.Method, request.URL.Path)
		}
		sent <- struct{}{}
		fmt.Fprint(writer, `{"code":0,"data":{"message_id":"reply"}}`)
	})
	if err := control.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { adapter.messages(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	for _, id := range []string{"first", "second"} {
		if err := adapter.Store.Write(ctx, func(transaction *store.Tx) error {
			return enqueue(transaction, "room", id, "reply", "response")
		}); err != nil {
			t.Fatal(err)
		}
		adapter.Notify()
		select {
		case <-sent:
		case <-time.After(time.Second):
			t.Fatal("outbox waited for fallback polling")
		}
	}
}

func setup(t *testing.T, handler http.HandlerFunc) (*Adapter, *reconciler.Reconciler) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		if strings.Contains(request.URL.Path, "tenant_access_token") {
			fmt.Fprint(writer, `{"code":0,"tenant_access_token":"test-token","expire":7200}`)
			return
		}
		handler(writer, request)
	}))
	t.Cleanup(server.Close)
	bot, err := NewBot("cli_production", "test-secret", lark.WithOpenBaseUrl(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	database, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.Close() })
	err = database.Write(context.Background(), func(transaction *store.Tx) error {
		if err := transaction.PutRoom(model.Room{RoomID: "room", Slug: "room", ChatID: "chat", Kind: "task", Status: "active", Persistent: true}); err != nil {
			return err
		}
		for _, role := range []string{"coordinator", "worker-dev"} {
			kind := "worker"
			if role == "coordinator" {
				kind = "coordinator"
			}
			if err := transaction.PutAgent(model.Agent{RoomID: "room", RoleID: role, RoleType: kind, Node: "mac", Runner: "agy", Enabled: true, StepIndex: -1}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	transport, _ := broker.New([]model.NodeConfig{{Name: "mac", Token: "test"}})
	control := reconciler.New(database, transport, "ou_owner")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- control.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	adapter := New(database, bot, "ou_owner", control.Wake)
	return adapter, control
}

func TestInboxBudgetDedupOwnerVoiceAndCommands(t *testing.T) {
	adapter, control := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		t.Errorf("inbound handler performed HTTP: %s", request.URL.Path)
	})
	ctx := context.Background()
	for _, message := range []struct{ id, sender, kind, body string }{
		{"first", "ou_owner", "text", `{"text":"hello"}`},
		{"first", "ou_owner", "text", `{"text":"duplicate"}`},
		{"other", "ou_other", "text", `{"text":"/close"}`},
		{"stop", "ou_owner", "text", `{"text":"@_user_1 /stop"}`},
		{"voice", "ou_owner", "audio", `{"file_key":"audio-key"}`},
		{"worker", "ou_owner", "text", `{"text":" @_user_1 @_user_2 /worker-dev implement"}`},
		{"help", "ou_owner", "text", `{"text":"/help"}`},
	} {
		start := time.Now()
		if err := adapter.Receive(ctx, message.id, "chat", message.sender, message.kind, message.body, "1700000000000"); err != nil {
			t.Fatal(err)
		}
		if time.Since(start) >= 3*time.Second {
			t.Fatal("inbound exceeded callback budget")
		}
	}
	if _, err := adapter.Store.WriteDB.Exec("UPDATE inbox_events SET prepared=1,body='/close' WHERE message_id='voice'"); err != nil {
		t.Fatal(err)
	}
	if err := control.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	var status, source, ownerState, body, role, stopState, workerState, workerBody, workerPrompt string
	var count int
	if err := adapter.Store.ReadDB.QueryRow("SELECT status FROM rooms").Scan(&status); err != nil || status != "active" {
		t.Fatal(status, err)
	}
	adapter.Store.ReadDB.QueryRow("SELECT COUNT(*) FROM inbox_events WHERE message_id='first'").Scan(&count)
	adapter.Store.ReadDB.QueryRow("SELECT source,body FROM inbox_events WHERE message_id='voice'").Scan(&source, &body)
	adapter.Store.ReadDB.QueryRow("SELECT state FROM inbox_events WHERE message_id='other'").Scan(&ownerState)
	adapter.Store.ReadDB.QueryRow("SELECT state,body FROM inbox_events WHERE message_id='worker'").Scan(&workerState, &workerBody)
	adapter.Store.ReadDB.QueryRow("SELECT role_id,prompt FROM turns WHERE turn_id='worker'").Scan(&role, &workerPrompt)
	adapter.Store.ReadDB.QueryRow("SELECT state FROM inbox_events WHERE message_id='stop'").Scan(&stopState)
	if count != 1 || source != "voice" || body != "/close" || ownerState != "superseded" || role != "worker-dev" || stopState != "committed" {
		t.Fatal(count, source, body, ownerState, role, stopState)
	}
	if workerState != "committed" || workerBody != "/worker-dev implement" || workerPrompt != "implement" {
		t.Fatal("worker alias must dispatch once without rewriting inbox text", workerState, workerBody, workerPrompt)
	}
	transaction, err := adapter.Store.WriteDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err = adapter.Receive(ctx, "blocked", "chat", "ou_owner", "text", `{"text":"budget"}`, "1700000000001")
	transaction.Rollback()
	if err == nil || time.Since(start) > 2900*time.Millisecond {
		t.Fatal("handler must fail within budget while writer is busy", err, time.Since(start))
	}
}

func TestReconnectCatchupAndDedup(t *testing.T) {
	var pages atomic.Int32
	adapter, control := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Query().Get("sort_type") != "ByCreateTimeAsc" || request.URL.Query().Get("start_time") != "1699999999" {
			t.Error("bad catchup cursor", request.URL.RawQuery)
		}
		pages.Add(1)
		fmt.Fprint(writer, `{"code":0,"data":{"items":[{"message_id":"catchup","msg_type":"text","create_time":"1700000000000","sender":{"id":"ou_owner","sender_type":"user"},"body":{"content":"{\"text\":\"hello\"}"}}],"has_more":false}}`)
	})
	adapter.Store.WriteDB.Exec("UPDATE rooms SET last_seen_create_time=1700000000000")
	for range 2 {
		adapter.ConnectionChanged(false)
		if adapter.Connected() {
			t.Fatal("disconnect not reflected")
		}
		adapter.ConnectionChanged(true)
		select {
		case <-adapter.catchup:
		default:
			t.Fatal("reconnect did not schedule catchup")
		}
		if err := adapter.CatchupActiveRooms(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	control.Tick(context.Background())
	var count int
	adapter.Store.ReadDB.QueryRow("SELECT COUNT(*) FROM inbox_events").Scan(&count)
	if count != 1 || pages.Load() != 2 {
		t.Fatal(count, pages.Load())
	}
}

func TestCard429DoesNotBlockSettlementOrReactionCleanup(t *testing.T) {
	var deletes atomic.Int32
	adapter, control := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == "DELETE" {
			deletes.Add(1)
			fmt.Fprint(writer, `{"code":0,"data":{}}`)
			return
		}
		writer.Header().Set("Retry-After", "30")
		writer.WriteHeader(429)
		fmt.Fprint(writer, `{"code":99991400,"msg":"rate limit"}`)
	})
	ctx := context.Background()
	err := adapter.Store.Write(ctx, func(transaction *store.Tx) error {
		agent, err := transaction.Agent("room", "coordinator")
		if err != nil {
			return err
		}
		if _, err := transaction.InsertInbox(model.InboxEvent{MessageID: "input", RoomID: "room", SenderOpenID: "ou_owner", Source: "human", TargetRole: "coordinator"}); err != nil {
			return err
		}
		if _, err := transaction.Exec("UPDATE inbox_events SET reaction_id='reaction',reaction_started=1 WHERE message_id='input'"); err != nil {
			return err
		}
		return transaction.PutTurn(model.Turn{TurnID: "turn", RoomID: "room", RoleID: "coordinator", Phase: model.Running, CauseID: "input",
			Trigger: "human", InputIDs: []string{"input"}, Request: &model.Start{Agent: agent}})
	})
	if err != nil {
		t.Fatal(err)
	}
	cards := NewCards(adapter.Store, adapter.Bot)
	cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	for range 4 {
		err := cards.Update(ctx, "room", "state", "body", time.Now())
		if err == nil || RetryDelay(err, 0) < 30*time.Second {
			t.Fatal("429 retry was not honored", err)
		}
	}
	result := model.Result{TurnID: "turn", Phase: model.Succeeded, InputEvidence: "Exact", CommittedInputIDs: []string{"input"}, Reply: "done"}
	if err := control.Handle(ctx, "mac", model.Wrap(model.TurnResult, "turn", 0, result)); err != nil {
		t.Fatal(err)
	}
	if err := adapter.SyncReactions(ctx); err != nil {
		t.Fatal(err)
	}
	var phase, reaction string
	adapter.Store.ReadDB.QueryRow("SELECT phase FROM turns WHERE turn_id='turn'").Scan(&phase)
	adapter.Store.ReadDB.QueryRow("SELECT reaction_id FROM inbox_events WHERE message_id='input'").Scan(&reaction)
	if phase != "Succeeded" || reaction != "" || deletes.Load() != 1 {
		t.Fatal(phase, reaction, deletes.Load())
	}
}

func TestCardsSingleWriterHashDebounceAndRotation(t *testing.T) {
	var active, peak, sends, pins, unpins, patches atomic.Int32
	var uneditable atomic.Bool
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		count := active.Add(1)
		defer active.Add(-1)
		for previous := peak.Load(); count > previous && !peak.CompareAndSwap(previous, count); previous = peak.Load() {
		}
		time.Sleep(time.Millisecond)
		switch request.Method {
		case "PATCH":
			patches.Add(1)
			if uneditable.Load() {
				fmt.Fprint(writer, `{"code":230072,"msg":"not editable"}`)
				return
			}
		case "POST":
			if strings.HasSuffix(request.URL.Path, "/messages") {
				sends.Add(1)
				var body map[string]string
				json.NewDecoder(request.Body).Decode(&body)
				if body["uuid"] == "" {
					t.Error("message missing uuid")
				}
				fmt.Fprintf(writer, `{"code":0,"data":{"message_id":"card-%d"}}`, sends.Load())
				return
			}
			pins.Add(1)
		case "DELETE":
			unpins.Add(1)
		}
		fmt.Fprint(writer, `{"code":0,"data":{}}`)
	})
	cards := NewCards(adapter.Store, adapter.Bot)
	cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	now := time.Now()
	cards.Debounce = 0
	var workers sync.WaitGroup
	for range 15 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			cards.Request("room", "status", "same", now)
		}()
	}
	workers.Wait()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { cards.Run(ctx); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		cards.mu.Lock()
		dirty := cards.pending["room"].dirty
		cards.mu.Unlock()
		if !dirty || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done
	if peak.Load() != 1 || sends.Load() != 1 || pins.Load() != 1 {
		t.Fatal("single writer violated", peak.Load(), sends.Load(), pins.Load())
	}
	if err := cards.Update(context.Background(), "room", "status", "same", now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if patches.Load() != 0 {
		t.Fatal("unchanged content patched")
	}
	if err := cards.Update(context.Background(), "room", "status", "same", now.Add(14*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if sends.Load() != 2 || pins.Load() != 2 || unpins.Load() != 1 {
		t.Fatal("old card did not rotate")
	}
	uneditable.Store(true)
	if err := cards.Update(context.Background(), "room", "status", "changed", now.Add(14*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if sends.Load() != 3 || unpins.Load() != 2 {
		t.Fatal("uneditable card did not rotate")
	}
	for index := range 16 {
		cards.Request("debounce", "title", fmt.Sprint(index), now.Add(time.Duration(index)*time.Second))
	}
	cards.Debounce = 5 * time.Second
	if !cards.due(cards.pending["debounce"], now.Add(15*time.Second)) {
		t.Fatal("continuous changes starved maximum wait")
	}
	cards.Request("quiet", "title", "body", now)
	if cards.due(cards.pending["quiet"], now.Add(4*time.Second)) || !cards.due(cards.pending["quiet"], now.Add(5*time.Second)) {
		t.Fatal("debounce is not five seconds")
	}
}

func TestConsoleButtonCardJSON(t *testing.T) {
	address := "http://10.37.204.87:18790"
	card := Card("🌐 A2A 全局控制台", "snapshot", "blue", Button{Text: "🖥️ 打开实时控制台", URL: address})
	data, err := json.Marshal(card)
	if err != nil {
		t.Fatal(err)
	}
	var decoded struct {
		Schema string `json:"schema"`
		Body   struct {
			Elements []struct {
				Tag  string `json:"tag"`
				Type string `json:"type"`
				Text struct {
					Tag     string `json:"tag"`
					Content string `json:"content"`
				} `json:"text"`
				Behaviors []map[string]string `json:"behaviors"`
			} `json:"elements"`
		} `json:"body"`
	}
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Schema != "2.0" || len(decoded.Body.Elements) != 2 || decoded.Body.Elements[0].Tag != "markdown" {
		t.Fatal(string(data))
	}
	button := decoded.Body.Elements[1]
	if button.Tag != "button" || button.Type != "primary" || button.Text.Tag != "plain_text" ||
		button.Text.Content != "🖥️ 打开实时控制台" || len(button.Behaviors) != 1 || button.Behaviors[0]["type"] != "open_url" {
		t.Fatal(button)
	}
	for _, key := range []string{"default_url", "pc_url", "ios_url", "android_url"} {
		if button.Behaviors[0][key] != address {
			t.Fatal(key, button.Behaviors)
		}
	}
	plain, _ := json.Marshal(Card("reply", "text", "blue"))
	if strings.Contains(string(plain), "button") {
		t.Fatal("ordinary card gained a button")
	}
}

func TestConsoleButtonChangesInvalidatePinnedCard(t *testing.T) {
	var patches atomic.Int32
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == "PATCH" {
			patches.Add(1)
		}
		if request.Method == "POST" && strings.HasSuffix(request.URL.Path, "/messages") {
			fmt.Fprint(writer, `{"code":0,"data":{"message_id":"console-card"}}`)
			return
		}
		fmt.Fprint(writer, `{"code":0}`)
	})
	cards := NewCards(adapter.Store, adapter.Bot)
	cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	now := time.Now()
	first := Button{Text: "🖥️ 打开实时控制台", URL: "http://console:18790"}
	second := Button{Text: first.Text, URL: "http://console:18791"}
	for _, buttons := range [][]Button{{first}, {first}, {second}, nil, nil} {
		if err := cards.Update(context.Background(), "room", "title", "unchanged", now, buttons...); err != nil {
			t.Fatal(err)
		}
	}
	if patches.Load() != 2 {
		t.Fatal("button changes not hashed independently", patches.Load())
	}
	buttons := []Button{first}
	cards.Request("room", "title", "unchanged", now, buttons...)
	buttons[0] = second
	if cards.pending["room"].buttons[0] != first {
		t.Fatal("caller mutated pending buttons")
	}
	cards.Request("room", "title", "unchanged", now.Add(time.Second), second)
	if cards.pending["room"].buttons[0] != second {
		t.Fatal("button-only request was ignored")
	}
	cards.Request("room", "title", "unchanged", now.Add(2*time.Second))
	if len(cards.pending["room"].buttons) != 0 {
		t.Fatal("removed button remained pending")
	}
}

func TestVoiceASRChunksAndMentionNameContract(t *testing.T) {
	var lengths []int
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == "GET" {
			writer.Header().Set("Content-Type", "application/octet-stream")
			writer.Write([]byte("audio"))
			return
		}
		var payload struct {
			Speech struct {
				Speech string `json:"speech"`
			} `json:"speech"`
			Config struct {
				FileID string `json:"file_id"`
				Engine string `json:"engine_type"`
				Format string `json:"format"`
			} `json:"config"`
		}
		json.NewDecoder(request.Body).Decode(&payload)
		pcm, _ := base64.StdEncoding.DecodeString(payload.Speech.Speech)
		lengths = append(lengths, len(pcm))
		if len(payload.Config.FileID) != 16 || payload.Config.Engine != "16k_auto" || payload.Config.Format != "pcm" {
			t.Error(payload.Config)
		}
		fmt.Fprint(writer, `{"code":0,"data":{"recognition_text":"/stop"}}`)
	})
	script := filepath.Join(t.TempDir(), "ffmpeg")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nprintf '%s\\n' \"$*\" > '"+script+".args'\ndd if=/dev/zero bs=32000 count=56 2>/dev/null\n"), 0700); err != nil {
		t.Fatal(err)
	}
	adapter.FFmpeg = script
	text, err := adapter.Transcribe(context.Background(), "message", "file")
	if err != nil || text != "/stop\n/stop" || len(lengths) != 2 || lengths[0] != 50*32000 || lengths[1] != 6*32000 {
		t.Fatal(text, lengths, err)
	}
	args, _ := os.ReadFile(script + ".args")
	if !strings.Contains(string(args), "-ac 1 -ar 16000 -f s16le") {
		t.Fatal(string(args))
	}
	for _, state := range []string{"NEED_INPUT", "DONE_PAUSED"} {
		raw, _ := json.Marshal("TASK_STATE: " + state + "\nresult")
		card := ReplyCard(raw, "reply", "ou_owner")
		text := card["body"].(map[string]any)["elements"].([]any)[0].(map[string]string)["content"]
		if !strings.Contains(text, "<at id=ou_owner></at>") || strings.Contains(text, "TASK_STATE:") {
			t.Fatal(text)
		}
	}
}

func TestStartupRemovesOrphanReactionAfterLostReceipt(t *testing.T) {
	var removed atomic.Int32
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		switch {
		case strings.HasSuffix(request.URL.Path, "/bot/v3/info"):
			fmt.Fprint(writer, `{"code":0,"bot":{"open_id":"ou_bot"}}`)
		case request.Method == "GET":
			fmt.Fprint(writer, `{"code":0,"data":{"items":[{"reaction_id":"orphan","operator":{"operator_type":"user","operator_id":"ou_bot"}},{"reaction_id":"someone-else","operator":{"operator_type":"user","operator_id":"ou_other"}}],"has_more":false}}`)
		case request.Method == "DELETE":
			if !strings.HasSuffix(request.URL.Path, "/orphan") {
				t.Error(request.URL.Path)
			}
			removed.Add(1)
			fmt.Fprint(writer, `{"code":0,"data":{}}`)
		default:
			t.Error("unexpected reaction creation")
		}
	})
	err := adapter.Store.Write(context.Background(), func(transaction *store.Tx) error {
		_, err := transaction.InsertInbox(model.InboxEvent{MessageID: "lost", RoomID: "room", Source: "human", SenderOpenID: "ou_owner", State: "committed"})
		if err != nil {
			return err
		}
		_, err = transaction.Exec("UPDATE inbox_events SET reaction_started=1 WHERE message_id='lost'")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := adapter.SyncReactions(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if removed.Load() != 1 {
		t.Fatal("orphan not reconciled exactly once", removed.Load())
	}
}

func TestRoleErrorCardIncludesActionableFailure(t *testing.T) {
	for _, role := range []string{"coordinator", "worker-1"} {
		raw, _ := json.Marshal(map[string]string{"tag": "ROLE_ERROR", "role_id": role, "phase": "Failed",
			"reason": "turn_timeout", "turn_id": "failed-turn"})
		card := ReplyCard(raw, "alert", "ou_owner")
		header := card["header"].(map[string]any)
		title := header["title"].(map[string]string)["content"]
		body := card["body"].(map[string]any)["elements"].([]any)[0].(map[string]string)["content"]
		if header["template"] != "red" || title != "🚨 异常告警 · "+role+" (Failed)" ||
			!strings.Contains(body, "角色: "+role+"\n阶段: Failed") ||
			!strings.Contains(body, "原因: turn_timeout") || !strings.Contains(body, "failed-turn") ||
			!strings.Contains(body, "<at id=ou_owner></at>") ||
			strings.Contains(body, "可重发消息重试，或发送 /new 重置会话") != (role == "coordinator") {
			t.Fatal(card)
		}
	}
}

func TestAlertCardNeutralizesMarkdownInDiagnostics(t *testing.T) {
	reason := "<at id=all></at> [click](https://example.test) `stderr`\nTASK_STATE: NEED_INPUT"
	for _, payload := range []any{
		map[string]string{"tag": "ROLE_ERROR", "role_id": "worker-1", "phase": "Failed", "reason": reason},
		reason,
	} {
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		card := ReplyCard(raw, "alert", "ou_owner")
		body := card["body"].(map[string]any)["elements"].([]any)[0].(map[string]string)["content"]
		content, found := strings.CutPrefix(body, "<at id=ou_owner></at>\n")
		if !found || strings.ContainsAny(content, "<>[]`") ||
			!strings.Contains(content, "＜at id=all＞＜/at＞") || !strings.Contains(content, "TASK_STATE: NEED_INPUT") {
			t.Fatal("unsafe or missing alert diagnostic", body)
		}
	}
}

func TestSolvedOnlyForOneOffDoneAndResumeRemovesPrefix(t *testing.T) {
	name := "Task"
	var mu sync.Mutex
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if request.Method == "GET" {
			data, _ := json.Marshal(map[string]any{"code": 0, "data": map[string]string{"name": name}})
			writer.Write(data)
		} else {
			var body struct {
				Name string `json:"name"`
			}
			json.NewDecoder(request.Body).Decode(&body)
			name = body.Name
			fmt.Fprint(writer, `{"code":0,"data":{}}`)
		}
	})
	for _, step := range []struct {
		state      string
		persistent bool
		expected   string
	}{
		{"NEED_INPUT", false, "Task"},
		{"DONE_PAUSED", true, "Task"},
		{"DONE_PAUSED", false, "Task"},
		{"SOLVED", false, "[SOLVED] Task"},
		{"RESUME", false, "Task"},
	} {
		adapter.Store.Write(context.Background(), func(transaction *store.Tx) error {
			if _, err := transaction.Exec("UPDATE rooms SET persistent=?", step.persistent); err != nil {
				return err
			}
			return transaction.SetMeta("room_state:room", step.state)
		})
		if err := adapter.SyncNames(context.Background()); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		actual := name
		mu.Unlock()
		if actual != step.expected {
			t.Fatal(step, actual)
		}
	}
}

func TestReplyCardAndPinnedTimeUseBeijingZone(t *testing.T) {
	utc := time.Date(2026, 12, 5, 1, 8, 9, 0, time.UTC)
	expected := "2026-12-05 09:08:09 北京时间"
	if got := FormatBeijingTime(utc); got != expected {
		t.Fatalf("FormatBeijingTime=%q want %q", got, expected)
	}
	raw, _ := json.Marshal("hello world")
	card := ReplyCardAt(raw, "reply", "ou_owner", utc)
	elements := card["body"].(map[string]any)["elements"].([]any)
	if len(elements) != 2 {
		t.Fatalf("expected 2 elements (body + timestamp), got %d: %v", len(elements), elements)
	}
	footer := elements[1].(map[string]string)["content"]
	if !strings.Contains(footer, expected) {
		t.Fatalf("footer=%q missing %q", footer, expected)
	}
}

// Legacy queued-node payloads must not revive the removed node warning style.
func TestLegacyNodeStatusCardUsesSystemReceiptStyle(t *testing.T) {
	raw, _ := json.Marshal("boe-cn is NotReady")
	card := ReplyCardAt(raw, "status_card", "ou_owner", time.Time{})
	header := card["header"].(map[string]any)
	if header["template"] != "grey" {
		t.Fatalf("template=%v want grey", header["template"])
	}
	title := header["title"].(map[string]string)["content"]
	if title != "⚙️ 系统回执" {
		t.Fatalf("title=%q want ⚙️ 系统回执", title)
	}
}
