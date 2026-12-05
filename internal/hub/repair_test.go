package hub

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/feishu"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	lark "github.com/larksuite/oapi-sdk-go/v3"
	"golang.org/x/time/rate"
)

func TestRoomCreationDefaultsCursorAndPreservesExplicitCursor(t *testing.T) {
	control, err := Open(context.Background(), faultConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	var creations atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		if strings.Contains(request.URL.Path, "tenant_access_token") {
			fmt.Fprint(writer, `{"code":0,"tenant_access_token":"test-token","expire":7200}`)
			return
		}
		if request.Method == "POST" {
			creations.Add(1)
			fmt.Fprint(writer, `{"code":0,"data":{"chat_id":"created-chat"}}`)
		} else {
			fmt.Fprint(writer, `{"code":0,"data":{"name":"Bound chat name"}}`)
		}
	}))
	defer server.Close()
	control.Feishu.Bot, err = feishu.NewBot("cli_create", "test-secret", lark.WithOpenBaseUrl(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	control.Config.Offline = false
	for index, chat := range []string{"", "bound-chat", "cursor-chat"} {
		room := model.Room{RoomID: fmt.Sprint(index), Slug: fmt.Sprint(index), ChatID: chat}
		if index == 2 {
			room.LastSeenCreateTime = 1700000000000
		}
		before := time.Now().UnixMilli()
		_, err := control.Execute(context.Background(), Command{Operation: "room create", Room: room,
			Agent: model.Agent{Node: "mac", Runner: "codex", Workdir: control.Config.Root}})
		if err != nil {
			t.Fatal(err)
		}
		stored, err := control.Store.Room(context.Background(), room.RoomID)
		if err != nil {
			t.Fatal(err)
		}
		name, err := control.Store.Meta(context.Background(), "chat_name:"+room.RoomID)
		expectedName := "Bound chat name"
		if index == 0 {
			expectedName = room.Slug
		}
		if err != nil || name != expectedName {
			t.Fatal("created or bound chat name not cached", name, err)
		}
		if index == 2 {
			if stored.LastSeenCreateTime != room.LastSeenCreateTime {
				t.Fatal(stored)
			}
		} else if stored.LastSeenCreateTime < before || stored.LastSeenCreateTime > time.Now().UnixMilli() {
			t.Fatal("unsafe default cursor", stored)
		}
	}
	if creations.Load() != 1 {
		t.Fatal("bound chat was recreated")
	}
}

func TestMigrationAppCursorAndCodexProvider(t *testing.T) {
	for _, test := range []struct {
		app, configured string
		card            string
		cursor          int64
		rejected        bool
	}{
		{"cli_production", "cli_production", "legacy-card", 0, false},
		{"", "cli_production", "", 0, false},
		{"cli_production", "", "other-card", 1700000000000, false},
		{"cli_other", "cli_production", "", 0, true},
	} {
		t.Run(test.app+"/"+test.configured, func(t *testing.T) {
			config := faultConfig(t)
			config.AppID = test.configured
			control, err := Open(context.Background(), config)
			if err != nil {
				t.Fatal(err)
			}
			defer control.Close()
			root := t.TempDir()
			directory := filepath.Join(root, "task")
			if err := os.Mkdir(directory, 0700); err != nil {
				t.Fatal(err)
			}
			manifest := fmt.Sprintf(`{"task_id":"legacy","last_seen_create_time":%d,
"feishu":{"chat_id":"chat","bot_app_id":%q,"status_card_message_id":%q},
"roles":{"coordinator":{"enabled":true,"agent":"codex","host":"mac","codex_provider":"ferry","codex_model":"model","cli_session_id":"kept"}}}`, test.cursor, test.app, test.card)
			if err := os.WriteFile(filepath.Join(directory, "manifest.json"), []byte(manifest), 0600); err != nil {
				t.Fatal(err)
			}
			before := time.Now().UnixMilli()
			imported, err := control.MigrateV1(context.Background(), root)
			if test.rejected {
				if err == nil || len(imported) != 0 {
					t.Fatal("cross-app migration accepted", imported, err)
				}
				return
			}
			if err != nil || len(imported) != 1 {
				t.Fatal(imported, err)
			}
			room, err := control.Store.Room(context.Background(), "legacy")
			if err != nil {
				t.Fatal(err)
			}
			if room.PinnedCardID != test.card || (test.card == "" && room.PinnedCardCreatedAt != 0) ||
				(test.card != "" && (room.PinnedCardCreatedAt < before/1000 || room.PinnedCardCreatedAt > time.Now().Unix())) {
				t.Fatal("migration lost pinned card", room)
			}
			if test.cursor != 0 {
				if room.LastSeenCreateTime != test.cursor {
					t.Fatal(room)
				}
			} else if room.LastSeenCreateTime < before || room.LastSeenCreateTime > time.Now().UnixMilli() {
				t.Fatal(room)
			}
			agent, err := control.Store.Agent(context.Background(), "legacy", "coordinator")
			if err != nil || agent.Provider != "ferry" || agent.Model != "model" || agent.SessionID != "kept" {
				t.Fatal(agent, err)
			}
			imported, err = control.MigrateV1(context.Background(), root)
			if err != nil || len(imported) != 0 {
				t.Fatal("migration not idempotent", imported, err)
			}
		})
	}
}

func TestWSFailureRetriesWithBackoffWithoutKillingHub(t *testing.T) {
	control, err := Open(context.Background(), faultConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	attempts := make(chan time.Time, 3)
	done := make(chan error, 1)
	go func() {
		done <- control.reconnectWS(ctx, func(ctx context.Context) error {
			attempts <- time.Now()
			control.Feishu.ConnectionChanged(true)
			return errors.New("terminal SDK connection error")
		})
	}()
	first := <-attempts
	await(t, func() bool { return !control.Feishu.Connected() })
	select {
	case err := <-done:
		t.Fatal("WS error killed loop", err)
	case second := <-attempts:
		if second.Sub(first) < 900*time.Millisecond {
			t.Fatal("retry has no backoff")
		}
		select {
		case third := <-attempts:
			if third.Sub(second) < 1900*time.Millisecond {
				t.Fatal("retry is not exponential")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("WS did not retry")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("WS did not reconnect")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation did not interrupt backoff")
	}
}

func TestSnapshotReadFailuresDoNotStopLoop(t *testing.T) {
	for _, table := range []string{"rooms", "turns", "model_health"} {
		t.Run(table, func(t *testing.T) {
			control, err := Open(context.Background(), faultConfig(t))
			if err != nil {
				t.Fatal(err)
			}
			defer control.Close()
			if _, err := control.Store.WriteDB.Exec("ALTER TABLE " + table + " RENAME TO temporarily_unavailable"); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- control.snapshots(ctx) }()
			select {
			case err := <-done:
				cancel()
				t.Fatal("snapshot read error stopped loop", err)
			case <-time.After(100 * time.Millisecond):
			}
			if _, err := control.Store.WriteDB.Exec("ALTER TABLE temporarily_unavailable RENAME TO " + table); err != nil {
				cancel()
				<-done
				t.Fatal(err)
			}
			control.wakeSnapshots()
			cancel()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestIdleSnapshotsDoNotPatchOnNodeHeartbeats(t *testing.T) {
	config := faultConfig(t)
	seed(t, config)
	control, err := Open(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	if _, err := control.Store.WriteDB.Exec("UPDATE rooms SET kind='concierge'"); err != nil {
		t.Fatal(err)
	}
	var sends, patches, pins atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(request.URL.Path, "tenant_access_token"):
			fmt.Fprint(writer, `{"code":0,"tenant_access_token":"test-token","expire":7200}`)
		case request.Method == "PATCH":
			patches.Add(1)
			fmt.Fprint(writer, `{"code":0}`)
		case strings.HasSuffix(request.URL.Path, "/messages"):
			sends.Add(1)
			fmt.Fprint(writer, `{"code":0,"data":{"message_id":"card"}}`)
		default:
			pins.Add(1)
			fmt.Fprint(writer, `{"code":0}`)
		}
	}))
	defer api.Close()
	bot, err := feishu.NewBot("cli_snapshot", "test-secret", lark.WithOpenBaseUrl(api.URL))
	if err != nil {
		t.Fatal(err)
	}
	control.Cards.Bot, control.Cards.Debounce = bot, 0
	control.Cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	ctx, cancel := context.WithCancel(context.Background())
	reconciled := make(chan error, 1)
	go func() { reconciled <- control.Reconciler.Run(ctx) }()
	server := httptest.NewServer(control.Broker)
	defer server.Close()
	connection, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"?node=mac",
		&websocket.DialOptions{HTTPHeader: http.Header{"Authorization": {"Bearer test-mac"}}})
	if err != nil {
		cancel()
		<-reconciled
		t.Fatal(err)
	}
	defer connection.CloseNow()
	if err := wsjson.Write(ctx, connection, model.Wrap(model.Hello, "", 0, model.NodeHello{})); err != nil {
		t.Fatal(err)
	}
	await(t, func() bool { return control.Broker.Status("mac").State == model.Ready })
	snapshots, cards := make(chan error, 1), make(chan struct{})
	go func() { snapshots <- control.snapshots(ctx) }()
	go func() { control.Cards.Run(ctx); close(cards) }()
	defer func() { cancel(); <-reconciled; <-snapshots; <-cards }()
	await(t, func() bool { return pins.Load() > 0 })
	state := control.Broker.Status("mac")
	for range 3 {
		time.Sleep(1100 * time.Millisecond)
		if err := wsjson.Write(ctx, connection, model.Wrap(model.Ping, "", 0, nil)); err != nil {
			t.Fatal(err)
		}
		var pong model.Envelope
		if err := wsjson.Read(ctx, connection, &pong); err != nil || pong.Type != model.Pong {
			t.Fatal(pong, err)
		}
		current := control.Broker.Status("mac")
		if !current.LastLeaseMono.After(state.LastLeaseMono) || current.StateChangedAt != state.StateChangedAt {
			t.Fatal("heartbeat changed state timestamp", state, current)
		}
		control.wakeSnapshots()
	}
	time.Sleep(100 * time.Millisecond)
	if sends.Load() != 1 || patches.Load() != 0 || pins.Load() != 1 {
		t.Fatal("idle status card churn", sends.Load(), patches.Load(), pins.Load())
	}
}
