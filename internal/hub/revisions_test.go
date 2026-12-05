package hub

import (
	"context"
	"encoding/json"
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
	"golang.org/x/time/rate"
)

// A CLI relay has trigger=human too, but must not acquire owner approval rights.
func TestHumanApprovalRequiresFeishuInputProvenance(t *testing.T) {
	ctx := context.Background()
	hub, err := Open(ctx, faultConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	room := model.Room{RoomID: "room", Slug: "room", ChatID: "chat"}
	if _, err := hub.Execute(ctx, Command{Operation: "room create", Room: room}); err != nil {
		t.Fatal(err)
	}
	for _, source := range []string{"human", "voice", "cli", "missing"} {
		t.Run(source, func(t *testing.T) {
			if err := hub.Store.Write(ctx, func(tx *store.Tx) error {
				if source != "missing" {
					if _, err := tx.InsertInbox(model.InboxEvent{MessageID: source, RoomID: "room", Source: source, State: "committed"}); err != nil {
						return err
					}
				}
				return tx.PutTurn(model.Turn{TurnID: source, RoomID: "room", RoleID: "coordinator",
					Trigger: "human", Phase: model.Succeeded, InputIDs: []string{source}})
			}); err != nil {
				t.Fatal(err)
			}
			err := hub.Store.Write(ctx, func(tx *store.Tx) error { return requireHumanApprovalOrigin(tx, source) })
			if (err == nil) != (source == "human" || source == "voice") {
				t.Fatal(source, err)
			}
		})
	}
	for _, inputs := range [][]string{nil, {"human", "cli"}, {"cli", "voice"}, {"human", "missing"}, {"human", "voice"}} {
		t.Run(fmt.Sprint(inputs), func(t *testing.T) {
			if err := hub.Store.Write(ctx, func(tx *store.Tx) error {
				return tx.PutTurn(model.Turn{TurnID: "mixed", RoomID: "room", RoleID: "coordinator",
					Trigger: "human", Phase: model.Succeeded, InputIDs: inputs})
			}); err != nil {
				t.Fatal(err)
			}
			err := hub.Store.Write(ctx, func(tx *store.Tx) error { return requireHumanApprovalOrigin(tx, "mixed") })
			want := len(inputs) == 2 && inputs[0] == "human" && inputs[1] == "voice"
			if (err == nil) != want {
				t.Fatal("approval did not check every input", inputs, err)
			}
		})
	}
	if err := hub.Store.Write(ctx, func(tx *store.Tx) error { return requireHumanApprovalOrigin(tx, "") }); err != nil {
		t.Fatal("terminal operator rejected", err)
	}
	for _, action := range []string{"workflow approve", "workflow activate", "say"} {
		if _, err := hub.Execute(ctx, Command{Operation: action, Room: room, TurnID: "cli", Text: "/approve"}); err == nil {
			t.Fatal("relay approved via", action)
		}
	}
}

func TestRevisionReplacesBothPinnedDiagrams(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hub, err := Open(ctx, faultConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	room := model.Room{RoomID: "room", Slug: "room", ChatID: "chat"}
	for _, command := range []Command{
		{Operation: "room create", Room: room},
		{Operation: "workflow activate", Room: room, Approve: "design"},
	} {
		if _, err := hub.Execute(ctx, command); err != nil {
			t.Fatal(err)
		}
	}
	if err := hub.Store.Write(ctx, func(tx *store.Tx) error {
		if _, err := tx.Exec("UPDATE rooms SET pinned_card_id='live',pinned_card_created_at=?", time.Now().Unix()); err != nil {
			return err
		}
		return tx.SetMeta("card_slot:room:brief", fmt.Sprintf(`{"pinned_card_id":"brief","pinned_card_created_at":%d}`, time.Now().Unix()))
	}); err != nil {
		t.Fatal(err)
	}
	room, _ = hub.Store.Room(ctx, "room")
	type update struct{ id, content string }
	updates := make(chan update, 8)
	svgs := make(chan string, 8)
	var newCards atomic.Int32
	var images atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "tenant_access_token"):
			fmt.Fprint(w, `{"code":0,"tenant_access_token":"test-token","expire":7200}`)
		case strings.HasSuffix(r.URL.Path, "/images"):
			fmt.Fprintf(w, `{"code":0,"data":{"image_key":"dag-%d"}}`, images.Add(1))
		case r.Method == "PATCH":
			var payload struct {
				Content string `json:"content"`
			}
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				t.Error(err)
			}
			updates <- update{strings.TrimPrefix(r.URL.Path, "/open-apis/im/v1/messages/"), payload.Content}
			fmt.Fprint(w, `{"code":0}`)
		default:
			if r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/messages") {
				newCards.Add(1)
			}
			fmt.Fprint(w, `{"code":0,"data":{"message_id":"unexpected"}}`)
		}
	}))
	defer api.Close()
	hub.Cards.Bot, err = feishu.NewBot("revision-pins", "test-secret", lark.WithOpenBaseUrl(api.URL))
	if err != nil {
		t.Fatal(err)
	}
	hub.Cards.Rasterizer = func(_ context.Context, svg string) ([]byte, error) {
		svgs <- svg
		return []byte("png"), nil
	}
	hub.Cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	hub.Cards.Debounce, hub.Cards.MaxWait = 0, 0
	done := make(chan struct{})
	go func() { defer close(done); hub.Cards.Run(ctx) }()
	defer func() { cancel(); <-done }()
	for revision := 0; revision < 2; revision++ {
		wf, _ := hub.Store.Workflow(ctx, "room")
		if revision == 1 {
			wf.Spec.Nodes[1].ID = "replacement"
			wf.Spec.Nodes[1].Title = "更新后的实现"
			wf.Spec.Nodes[2].DependsOn = []string{"replacement"}
			spec, _ := json.Marshal(wf.Spec)
			if _, err := hub.Execute(ctx, Command{Operation: "workflow revise", Room: room, Spec: spec}); err != nil {
				t.Fatal(err)
			}
			items, err := hub.Store.PendingOutbox(ctx, time.Now().UnixMilli())
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, item := range items {
				if !strings.Contains(string(item.Payload), "新增：replacement") {
					continue
				}
				found = true
				card := feishu.ReplyCardWithContext(item.Payload, item.Kind, feishu.CardContext{Owner: "owner", Meta: item.Meta})
				body := card["body"].(map[string]any)["elements"].([]any)[0].(map[string]string)["content"]
				if !strings.Contains(body, "<at id=owner>") || card["header"].(map[string]any)["template"] != "purple" {
					t.Fatal(card)
				}
				var meta struct {
					SVG string `json:"image_svg"`
				}
				if err := json.Unmarshal(item.Meta, &meta); err != nil || !strings.Contains(meta.SVG, `id="replacement"`) || strings.Contains(meta.SVG, `id="implement"`) {
					t.Fatal("preview has wrong candidate diagram", err)
				}
			}
			if !found {
				t.Fatal("missing owner-facing revision preview")
			}
			if _, err := hub.Execute(ctx, Command{Operation: "workflow approve", Room: room}); err != nil {
				t.Fatal(err)
			}
			wf, _ = hub.Store.Workflow(ctx, "room")
		}
		if err := hub.workflowCards(ctx, console.Room{ID: room.RoomID, Slug: room.Slug, Status: room.Status}, wf, false); err != nil {
			t.Fatal(err)
		}
		seen := make(map[string]bool)
		for range 2 {
			select {
			case got := <-updates:
				if got.id != "brief" && got.id != "live" {
					t.Fatal("changed pinned slot", got)
				}
				seen[got.id] = true
			case <-time.After(5 * time.Second):
				t.Fatal("missing pinned update", revision, seen)
			}
		}
		if len(seen) != 2 {
			t.Fatal("did not replace both slots")
		}
		if len(svgs) == 0 {
			t.Fatal("diagram was not rendered")
		}
		for len(svgs) > 0 {
			svg := <-svgs
			if strings.Contains(svg, `id="replacement"`) != (revision == 1) || strings.Contains(svg, `id="implement"`) != (revision == 0) {
				t.Fatal("old and new diagrams stacked")
			}
		}
	}
	if newCards.Load() != 0 {
		t.Fatal("revision created extra pinned cards")
	}
}

func TestAdminRevisionLifecycleAndNextDraftPreview(t *testing.T) {
	ctx := context.Background()
	hub, err := Open(ctx, faultConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	room := model.Room{RoomID: "room", Slug: "room", ChatID: "chat"}
	for _, cmd := range []Command{
		{Operation: "room create", Room: room},
		{Operation: "workflow activate", Room: room, Approve: "design"},
	} {
		if _, err := hub.Execute(ctx, cmd); err != nil {
			t.Fatal(err)
		}
	}
	wf, _ := hub.Store.Workflow(ctx, "room")
	wf.Spec.Nodes[1].Prompt = "new implementation"
	data, _ := json.Marshal(wf.Spec)
	cmd := Command{Operation: "workflow revise", Room: room, Spec: data, ExpectRev: 0, Summary: "调整实现"}
	if _, err := hub.Execute(ctx, cmd); err != nil {
		t.Fatal(err)
	}
	if _, err := hub.Execute(ctx, Command{Operation: "workflow next", Room: room, WorkflowID: "stage-2", Template: "quick-fix"}); err == nil ||
		!strings.Contains(err.Error(), "pending workflow revision") {
		t.Fatal("pending proposal advanced", err)
	}
	if _, err := hub.Execute(ctx, Command{Operation: "workflow revise", Room: room, Discard: true}); err != nil {
		t.Fatal(err)
	}
	wf, _ = hub.Store.Workflow(ctx, "room")
	if wf.State.PendingRevision != nil || wf.State.Revision != 0 {
		t.Fatal(wf)
	}
	if _, err := hub.Execute(ctx, cmd); err != nil {
		t.Fatal(err)
	}
	if _, err := hub.Execute(ctx, Command{Operation: "workflow approve", Room: room}); err != nil {
		t.Fatal(err)
	}
	wf, _ = hub.Store.Workflow(ctx, "room")
	if wf.State.Revision != 1 || wf.Spec.Nodes[1].Prompt != "new implementation" {
		t.Fatal(wf)
	}
	if _, err := hub.Execute(ctx, cmd); err == nil || !strings.Contains(err.Error(), "stale") {
		t.Fatal("stale expectation accepted", err)
	}
	if err := hub.Store.Write(ctx, func(tx *store.Tx) error {
		for _, node := range wf.State.Nodes {
			node.Status = model.NodeDone
		}
		return tx.PutWorkflow(wf)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := hub.Execute(ctx, Command{Operation: "workflow next", Room: room, WorkflowID: "stage-2", Template: "quick-fix"}); err != nil {
		t.Fatal(err)
	}
	var previews int
	if err := hub.Store.ReadDB.QueryRow(`SELECT COUNT(*) FROM outbox WHERE payload_json LIKE '%stage-2 草稿待确认%'`).Scan(&previews); err != nil || previews != 1 {
		t.Fatal("new draft preview missing or duplicated", previews, err)
	}
	if marker, err := hub.Store.Meta(ctx, "workflow_draft_notice:room:stage-2:0"); err != nil || marker == "" {
		t.Fatal(marker, err)
	}
}

func TestWorkflowRoomDispatchFenceAdminPaths(t *testing.T) {
	for _, status := range []string{"draft", "active", "waiting_gate", "done", "archived"} {
		t.Run(status, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			hub, err := Open(ctx, faultConfig(t))
			if err != nil {
				t.Fatal(err)
			}
			defer hub.Close()
			room := model.Room{RoomID: "room", Slug: "room", ChatID: "chat"}
			if _, err := hub.Execute(ctx, Command{Operation: "room create", Room: room, Template: "quick-fix"}); err != nil {
				t.Fatal(err)
			}
			if _, err := hub.Execute(ctx, Command{Operation: "role attach", Room: room, Agent: model.Agent{RoleID: "worker-test"}}); err != nil {
				t.Fatal(err)
			}
			if _, err := hub.Execute(ctx, Command{Operation: "role attach", Room: room, Agent: model.Agent{RoleID: "worker"}}); err != nil {
				t.Fatal(err)
			}
			if err := hub.Store.Write(ctx, func(tx *store.Tx) error {
				wf, _ := tx.Workflow("room")
				wf.State.Activated = status != "draft"
				wf.Archived = status == "archived"
				if status == "waiting_gate" {
					wf.State.Nodes["execute"].Status = model.NodeWaitingGate
				}
				if status == "done" || status == "archived" {
					wf.State.Nodes["execute"].Status = model.NodeDone
				}
				return tx.PutWorkflow(wf)
			}); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- hub.Reconciler.Run(ctx) }()
			defer func() { cancel(); <-done }()
			for _, cmd := range []Command{
				{Operation: "dispatch", Room: room, Agent: model.Agent{RoleID: "worker-test"}, Text: "work"},
				{Operation: "say", Room: room, Agent: model.Agent{RoleID: "worker-test"}, Text: "work"},
				{Operation: "say", Room: room, Text: "/worker-test work"},
				{Operation: "say", Room: room, Text: "/worker-test /approve"},
				{Operation: "say", Room: room, Text: "/worker work"},
			} {
				if _, err := hub.Execute(ctx, cmd); err == nil || !strings.Contains(err.Error(), "workflow dispatch blocked") {
					t.Fatal("writable worker escaped via", cmd, err)
				}
			}
			if status == "draft" {
				var count int
				if err := hub.Store.ReadDB.QueryRow(`SELECT COUNT(*) FROM meta WHERE key='workflow_draft_reminder:room:default:0'`).Scan(&count); err != nil || count != 1 {
					t.Fatal("rejection rolled back reminder", count, err)
				}
				if err := hub.Store.ReadDB.QueryRow(`SELECT COUNT(*) FROM outbox WHERE payload_json LIKE '%default 草稿待确认%'`).Scan(&count); err != nil || count != 2 {
					t.Fatal("expected one preview and one reminder", count, err)
				}
			}
			if err := hub.Store.Write(ctx, func(tx *store.Tx) error {
				_, err := tx.Exec("UPDATE agents SET readonly=1 WHERE role_id='worker-test'")
				return err
			}); err != nil {
				t.Fatal(err)
			}
			for _, cmd := range []Command{
				{Operation: "dispatch", Room: room, Agent: model.Agent{RoleID: "worker-test"}, Text: "review"},
				{Operation: "say", Room: room, Agent: model.Agent{RoleID: "worker-test"}, Text: "review"},
				{Operation: "say", Room: room, Text: "/worker-test /approve"},
			} {
				if _, err := hub.Execute(ctx, cmd); err != nil {
					t.Fatal("readonly rejected", status, cmd, err)
				}
			}
			if err := hub.Reconciler.Tick(ctx); err != nil {
				t.Fatal(err)
			}
			wf, _ := hub.Store.Workflow(ctx, "room")
			if status == "draft" && wf.State.Activated {
				t.Fatal("worker-targeted approval activated draft")
			}
			if err := hub.Store.Write(ctx, func(tx *store.Tx) error {
				return tx.PutTurn(model.Turn{TurnID: "node-parent", RoomID: "room", RoleID: "coordinator",
					WorkflowID: "default", WorkflowNodeID: "execute", Trigger: "dispatch", Phase: model.Succeeded})
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := hub.Execute(ctx, Command{Operation: "say", Room: room, TurnID: "node-parent", Text: "/worker-test review"}); err == nil ||
				!strings.Contains(err.Error(), "workflow node turns cannot dispatch") {
				t.Fatal("alias bypassed node dispatch ban", err)
			}
		})
	}
}
