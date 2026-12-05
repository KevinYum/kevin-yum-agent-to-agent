package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/console"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/feishu"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	lark "github.com/larksuite/oapi-sdk-go/v3"
	"golang.org/x/time/rate"
)

func TestConsoleLifecycleAndNonfatalBindError(t *testing.T) {
	for _, mode := range []string{"enabled", "bind-error", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			config := faultConfig(t)
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			address := listener.Addr().String()
			if mode != "disabled" {
				config.ConsoleListen = address
			}
			if mode != "bind-error" {
				listener.Close()
			}
			control, err := Open(context.Background(), config)
			if err != nil {
				t.Fatal(err)
			}
			defer control.Close()
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- control.Run(ctx) }()
			defer func() {
				cancel()
				select {
				case err := <-done:
					if err != nil && !errors.Is(err, context.Canceled) {
						t.Error(err)
					}
				case <-time.After(3 * time.Second):
					t.Error("Hub shutdown blocked on console")
				}
			}()
			client := &http.Client{Timeout: 200 * time.Millisecond}
			ready := func(address, path string) bool {
				response, err := client.Get("http://" + address + path)
				if err != nil {
					return false
				}
				defer response.Body.Close()
				return response.StatusCode == http.StatusOK
			}
			await(t, func() bool { return ready(config.HealthListen, "/healthz") })
			if mode == "enabled" {
				await(t, func() bool { return ready(address, "/api/state") })
			}
			if mode == "disabled" && ready(address, "/api/state") {
				t.Fatal("disabled console was started")
			}
			if _, err := control.Execute(ctx, Command{Operation: "room create",
				Room:  model.Room{RoomID: "console-test", Slug: "console-test", ChatID: "chat"},
				Agent: model.Agent{Node: "mac", Runner: "codex", Workdir: config.Root}}); err != nil {
				t.Fatal("console failure stopped Hub operations", err)
			}
		})
	}
}

func TestPinnedConsoleButtonOnlyForConcierge(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprint(enabled), func(t *testing.T) {
			config := faultConfig(t)
			config.ConsoleSecret = "never-include-this-in-card"
			if enabled {
				config.ConsoleURL = "http://10.37.204.87:18790"
			}
			control, err := Open(context.Background(), config)
			if err != nil {
				t.Fatal(err)
			}
			defer control.Close()
			if err := control.Store.Write(context.Background(), func(transaction *store.Tx) error {
				for _, kind := range []string{"concierge", "task"} {
					if err := transaction.PutRoom(model.Room{RoomID: kind, Slug: kind, ChatID: kind, Kind: kind, Status: "active"}); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			sent := make(chan map[string]string, 2)
			api := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				writer.Header().Set("Content-Type", "application/json")
				if strings.Contains(request.URL.Path, "tenant_access_token") {
					fmt.Fprint(writer, `{"code":0,"tenant_access_token":"test-token","expire":7200}`)
					return
				}
				if request.Method == "POST" && strings.HasSuffix(request.URL.Path, "/messages") {
					var payload map[string]string
					if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
						t.Error(err)
					}
					sent <- payload
					fmt.Fprintf(writer, `{"code":0,"data":{"message_id":%q}}`, "card-"+payload["receive_id"])
					return
				}
				fmt.Fprint(writer, `{"code":0}`)
			}))
			defer api.Close()
			control.Cards.Bot, err = feishu.NewBot("cli_console_test", "test-secret", lark.WithOpenBaseUrl(api.URL))
			if err != nil {
				t.Fatal(err)
			}
			control.Cards.Debounce = 0
			control.Cards.Limiter = rate.NewLimiter(rate.Inf, 1)
			ctx, cancel := context.WithCancel(context.Background())
			snapshots, cards := make(chan error, 1), make(chan struct{})
			go func() { snapshots <- control.snapshots(ctx) }()
			go func() { control.Cards.Run(ctx); close(cards) }()
			defer func() { cancel(); <-snapshots; <-cards }()
			for range 2 {
				select {
				case payload := <-sent:
					content := payload["content"]
					wantButton := enabled && payload["receive_id"] == "concierge"
					if strings.Contains(content, `"open_url"`) != wantButton ||
						strings.Contains(content, config.ConsoleSecret) ||
						(wantButton && (!strings.Contains(content, config.ConsoleURL) || !strings.Contains(content, "🖥️ 打开 Web 控制台（内网）"))) {
						t.Fatal("incorrect pinned button", payload)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("pinned cards not sent")
				}
			}
		})
	}
}

func TestMigratedPinnedCardUpdatesOrRotatesWithoutDuplicatePin(t *testing.T) {
	for _, editable := range []bool{true, false} {
		t.Run(fmt.Sprint(editable), func(t *testing.T) {
			control, err := Open(context.Background(), faultConfig(t))
			if err != nil {
				t.Fatal(err)
			}
			defer control.Close()
			root := t.TempDir()
			if err := os.Mkdir(filepath.Join(root, "legacy"), 0700); err != nil {
				t.Fatal(err)
			}
			manifest := `{"task_id":"legacy","persistent":true,"status":"active",
"feishu":{"chat_id":"legacy-chat","status_card_message_id":"legacy-card"},
"roles":{"coordinator":{"enabled":true,"agent":"antigravity","host":"BOE-CN"}}}`
			if err := os.WriteFile(filepath.Join(root, "legacy", "manifest.json"), []byte(manifest), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := control.MigrateV1(context.Background(), root); err != nil {
				t.Fatal(err)
			}
			calls := make(chan string, 10)
			api := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				writer.Header().Set("Content-Type", "application/json")
				if strings.Contains(request.URL.Path, "tenant_access_token") {
					fmt.Fprint(writer, `{"code":0,"tenant_access_token":"test-token","expire":7200}`)
					return
				}
				calls <- request.Method + " " + request.URL.Path
				if request.Method == "PATCH" || strings.HasSuffix(request.URL.Path, "/messages") {
					var payload map[string]string
					if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
						t.Error(err)
					}
					for _, text := range []string{`"schema":"2.0"`, "🌐 A2A 全局控制台", "🖥️ 打开 Web 控制台（内网）", "http://console.test", "console_refresh", "console_bucket"} {
						if !strings.Contains(payload["content"], text) {
							t.Error("upgraded card missing content", text)
						}
					}
				}
				if request.Method == "PATCH" && !editable {
					fmt.Fprint(writer, `{"code":230072,"msg":"not editable"}`)
				} else if request.Method == "POST" && strings.HasSuffix(request.URL.Path, "/messages") {
					fmt.Fprint(writer, `{"code":0,"data":{"message_id":"new-card"}}`)
				} else {
					fmt.Fprint(writer, `{"code":0}`)
				}
			}))
			defer api.Close()
			control.Cards.Bot, err = feishu.NewBot("cli_migration_test", "test-secret", lark.WithOpenBaseUrl(api.URL))
			if err != nil {
				t.Fatal(err)
			}
			control.Cards.Limiter = rate.NewLimiter(rate.Inf, 1)
			for range 2 {
				state, err := control.consoleRead(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				err = control.Cards.UpdateCard(context.Background(), "legacy", console.RenderCard(state, "legacy", "http://console.test"), time.Now())
				if err != nil {
					t.Fatal(err)
				}
			}
			expected := []string{"PATCH /open-apis/im/v1/messages/legacy-card"}
			cardID := "legacy-card"
			if !editable {
				expected = append(expected, "POST /open-apis/im/v1/messages", "POST /open-apis/im/v1/pins", "DELETE /open-apis/im/v1/pins/legacy-card")
				cardID = "new-card"
			}
			if len(calls) != len(expected) {
				t.Fatal("unexpected card operations", len(calls), expected)
			}
			for _, want := range expected {
				if call := <-calls; call != want {
					t.Fatal(call, want)
				}
			}
			room, err := control.Store.Room(context.Background(), "legacy")
			if err != nil || room.PinnedCardID != cardID {
				t.Fatal(room, err)
			}
		})
	}
}
