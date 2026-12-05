package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/console"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/feishu"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	lark "github.com/larksuite/oapi-sdk-go/v3"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
	"golang.org/x/time/rate"
)

type consolePatch struct{ path, content string }

func consoleActionSetup(t *testing.T) (*Hub, chan consolePatch) {
	t.Helper()
	control, err := Open(context.Background(), faultConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	patches := make(chan consolePatch, 20)
	api := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if strings.Contains(request.URL.Path, "tenant_access_token") {
			fmt.Fprint(writer, `{"code":0,"tenant_access_token":"test-token","expire":7200}`)
			return
		}
		if request.Method != "PATCH" {
			t.Errorf("unexpected live-card operation: %s %s", request.Method, request.URL.Path)
		}
		var payload map[string]string
		if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
			t.Error(err)
		}
		patches <- consolePatch{request.URL.Path, payload["content"]}
		fmt.Fprint(writer, `{"code":0}`)
	}))
	t.Cleanup(func() { control.Close(); api.Close() })
	control.Cards.Bot, err = feishu.NewBot("cli_console_actions", "test-secret", lark.WithOpenBaseUrl(api.URL))
	if err != nil {
		t.Fatal(err)
	}
	control.Cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	control.Cards.Debounce = 0
	if err := control.Store.Write(context.Background(), func(transaction *store.Tx) error {
		return transaction.PutRoom(model.Room{RoomID: "room", Slug: "真实任务群", ChatID: "chat", Kind: "concierge", Status: "active",
			PinnedCardID: "pinned", PinnedCardCreatedAt: time.Now().Unix()})
	}); err != nil {
		t.Fatal(err)
	}
	state, err := control.consoleRead(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	control.consoleState = &state
	return control, patches
}

func consoleAction(control *Hub, command, bucket, message string) *callback.CardActionTriggerEvent {
	return &callback.CardActionTriggerEvent{Event: &callback.CardActionTriggerRequest{
		Operator: &callback.Operator{OpenID: control.Config.OwnerOpenID},
		Action:   &callback.CallBackAction{Tag: "button", Value: map[string]any{"action": command, "room_id": "room", "bucket": bucket}},
		Context:  &callback.Context{OpenChatID: "chat", OpenMessageID: message}}}
}

func consoleIdle(t *testing.T, control *Hub) {
	t.Helper()
	await(t, func() bool {
		control.consoleMu.Lock()
		defer control.consoleMu.Unlock()
		return !control.consoleView("room").Refreshing
	})
}

func TestConsoleRefreshLoadingForcePatchAndReentry(t *testing.T) {
	for _, target := range []string{"pinned", "sample", ""} {
		t.Run(target, func(t *testing.T) {
			control, patches := consoleActionSetup(t)
			state := *control.consoleState
			state.At = state.At.Add(time.Minute)
			started, release := make(chan struct{}), make(chan struct{})
			var reads atomic.Int32
			control.consoleRead = func(ctx context.Context) (console.Snapshot, error) {
				reads.Add(1)
				close(started)
				select {
				case <-release:
					return state, nil
				case <-ctx.Done():
					return console.Snapshot{}, ctx.Err()
				}
			}
			request := consoleAction(control, "console_refresh", "", target)
			response, err := control.Feishu.HandleCardAction(context.Background(), request)
			if err != nil || response.Card == nil || response.Card.Type != "raw" {
				t.Fatal(response, err)
			}
			raw, _ := json.Marshal(response)
			for _, required := range []string{"正在刷新控制台状态…", "⏳ 正在刷新全部状态…", "⏳ 刷新中…", `"disabled":true`} {
				if !strings.Contains(string(raw), required) {
					t.Fatal("loading response missing", required, string(raw))
				}
			}
			<-started
			if len(patches) != 0 {
				t.Fatal("PATCH ran before fresh snapshot")
			}
			for _, command := range []string{"console_refresh", "console_bucket"} {
				busy, err := control.Feishu.HandleCardAction(context.Background(), consoleAction(control, command, "24h", target))
				if err != nil || busy.Card != nil || busy.Toast.Content != "刷新进行中，请稍候…" {
					t.Fatal(busy, err)
				}
			}
			if reads.Load() != 1 {
				t.Fatal("reentrant snapshot")
			}
			control.Cards.Request("room", "stale", "must not replace loading", time.Now())
			close(release)
			var patch consolePatch
			select {
			case patch = <-patches:
			case <-time.After(3 * time.Second):
				t.Fatal("manual refresh did not PATCH")
			}
			expected := target
			if expected == "" {
				expected = "pinned"
			}
			if !strings.HasSuffix(patch.path, "/"+expected) || !strings.Contains(patch.content, "最近刷新："+feishu.FormatBeijingTime(state.At)) ||
				strings.Contains(patch.content, "刷新中") || strings.Contains(patch.content, `"disabled":true`) {
				t.Fatal(patch)
			}
			consoleIdle(t, control)
			if target != "sample" {
				if err := control.Cards.UpdateCard(context.Background(), "room", console.RenderCard(state, "room", ""), state.At.Add(time.Minute)); err != nil {
					t.Fatal(err)
				}
				if len(patches) != 0 {
					t.Fatal("pinned receipt not synchronized")
				}
			}
		})
	}
}

func TestConsoleBucketSwitchPersistsIntoAutomaticUpdates(t *testing.T) {
	control, patches := consoleActionSetup(t)
	state := *control.consoleState
	state.Models10m = []console.ModelHealth{{Model: "ten-minute-model"}}
	state.Models24h = []console.ModelHealth{{Model: "daily-model"}}
	control.consoleRead = func(context.Context) (console.Snapshot, error) { return state, nil }
	for _, bucket := range []string{"24h", "10m", "24h"} {
		response, err := control.Feishu.HandleCardAction(context.Background(), consoleAction(control, "console_bucket", bucket, "pinned"))
		if err != nil || response.Card == nil {
			t.Fatal(response, err)
		}
		raw, _ := json.Marshal(response.Card.Data)
		required := "daily-model"
		if bucket == "10m" {
			required = "ten-minute-model"
		}
		if !strings.Contains(string(raw), required) {
			t.Fatal("wrong bucket", string(raw))
		}
		if err := control.Cards.UpdateCard(context.Background(), "room", console.RenderCardView(state, "room", "", bucket, false), time.Now()); err != nil {
			t.Fatal(err)
		}
		if len(patches) != 0 {
			t.Fatal("callback hash not synchronized")
		}
	}
	state.At = state.At.Add(time.Minute)
	state.Models24h[0].Model = "updated-daily-model"
	ctx, cancel := context.WithCancel(context.Background())
	snapshots, cards := make(chan error, 1), make(chan struct{})
	go func() { snapshots <- control.snapshots(ctx) }()
	go func() { control.Cards.Run(ctx); close(cards) }()
	defer func() { cancel(); <-snapshots; <-cards }()
	select {
	case patch := <-patches:
		if !strings.Contains(patch.content, "updated-daily-model") || !strings.Contains(patch.content, "模型 · 最近 24h（小时桶）") {
			t.Fatal("automatic refresh forgot selection", patch)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("automatic refresh missing")
	}
}

func TestConsoleActionsRejectUnauthorizedAndInvalidTargets(t *testing.T) {
	control, patches := consoleActionSetup(t)
	for _, mutate := range []func(*callback.CardActionTriggerEvent){
		func(event *callback.CardActionTriggerEvent) { event.Event.Operator.OpenID = "stranger" },
		func(event *callback.CardActionTriggerEvent) { event.Event.Context.OpenChatID = "other" },
		func(event *callback.CardActionTriggerEvent) { event.Event.Action.Value["room_id"] = "missing" },
		func(event *callback.CardActionTriggerEvent) { event.Event.Action.Value["bucket"] = "1h" },
		func(event *callback.CardActionTriggerEvent) { event.Event.Action.Value["action"] = "unknown" },
	} {
		event := consoleAction(control, "console_bucket", "24h", "pinned")
		mutate(event)
		response, err := control.Feishu.HandleCardAction(context.Background(), event)
		if err != nil || response.Card != nil || response.Toast.Type != "warning" {
			t.Fatal(response, err)
		}
	}
	if len(patches) != 0 {
		t.Fatal("invalid action reached API")
	}
}

func TestConsoleRefreshFailureRestoresEnabledCard(t *testing.T) {
	control, patches := consoleActionSetup(t)
	control.consoleRead = func(context.Context) (console.Snapshot, error) {
		return console.Snapshot{}, errors.New("snapshot failure")
	}
	response, err := control.Feishu.HandleCardAction(context.Background(), consoleAction(control, "console_refresh", "", "pinned"))
	if err != nil || response.Card == nil {
		t.Fatal(response, err)
	}
	select {
	case patch := <-patches:
		if !strings.Contains(patch.content, "刷新失败") || strings.Contains(patch.content, `"disabled":true`) {
			t.Fatal(patch)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("failure left loading card stuck")
	}
	consoleIdle(t, control)
}

func TestBucketWithoutMessageIDPatchesPinAndShutdownCancelsRefresh(t *testing.T) {
	control, patches := consoleActionSetup(t)
	response, err := control.Feishu.HandleCardAction(context.Background(), consoleAction(control, "console_bucket", "24h", ""))
	if err != nil || response.Card == nil {
		t.Fatal(response, err)
	}
	select {
	case patch := <-patches:
		if !strings.HasSuffix(patch.path, "/pinned") || !strings.Contains(patch.content, "最近 24h") {
			t.Fatal(patch)
		}
	case <-time.After(time.Second):
		t.Fatal("missing message ID did not fall back to pin")
	}
	started := make(chan struct{})
	control.consoleRead = func(ctx context.Context) (console.Snapshot, error) {
		close(started)
		<-ctx.Done()
		return console.Snapshot{}, ctx.Err()
	}
	response, err = control.Feishu.HandleCardAction(context.Background(), consoleAction(control, "console_refresh", "", "pinned"))
	if err != nil || response.Card == nil {
		t.Fatal(response, err)
	}
	<-started
	stopped := make(chan struct{})
	go func() { control.stopConsole(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("refresh goroutine outlived shutdown")
	}
	if len(patches) != 0 {
		t.Fatal("shutdown sent a refresh")
	}
	consoleIdle(t, control)
}

func TestRefreshDoesNotLoseEventsObservedWhileLoading(t *testing.T) {
	control, patches := consoleActionSetup(t)
	older := *control.consoleState
	older.Hub.PID = 111
	older.Rooms = append(append([]console.Room{}, older.Rooms...), console.Room{ID: "task-1", Name: "任务-111", Kind: "task", Status: "active"})
	newer := older
	newer.Hub.PID = 222
	newer.Rooms = append(append([]console.Room{}, control.consoleState.Rooms...), console.Room{ID: "task-1", Name: "任务-222", Kind: "task", Status: "active"})
	newer.At = newer.At.Add(time.Minute)
	started, release := make(chan struct{}), make(chan struct{})
	var reads atomic.Int32
	control.consoleRead = func(ctx context.Context) (console.Snapshot, error) {
		if reads.Add(1) == 1 {
			close(started)
			select {
			case <-release:
				return older, nil
			case <-ctx.Done():
				return console.Snapshot{}, ctx.Err()
			}
		}
		return newer, nil
	}
	if _, err := control.Feishu.HandleCardAction(context.Background(), consoleAction(control, "console_refresh", "", "pinned")); err != nil {
		t.Fatal(err)
	}
	<-started
	ctx, cancel := context.WithCancel(context.Background())
	snapshots, cards := make(chan error, 1), make(chan struct{})
	go func() { snapshots <- control.snapshots(ctx) }()
	go func() { control.Cards.Run(ctx); close(cards) }()
	defer func() { cancel(); <-snapshots; <-cards }()
	await(t, func() bool {
		control.consoleMu.Lock()
		defer control.consoleMu.Unlock()
		return control.consoleState.Hub.PID == 222
	})
	close(release)
	for _, expected := range []string{"任务-111", "任务-222"} {
		select {
		case patch := <-patches:
			if !strings.Contains(patch.content, expected) {
				t.Fatal(expected, patch)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("loading swallowed a newer event", expected)
		}
	}
}
