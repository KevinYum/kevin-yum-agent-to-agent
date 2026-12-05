package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
	"github.com/google/uuid"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	"golang.org/x/time/rate"
)

func TestOwnerReactionCompletesDevShipFinalGate(t *testing.T) {
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		fmt.Fprint(writer, `{"code":0,"data":{"message_id":"completion","items":[]}}`)
	})
	ctx := context.Background()
	if err := adapter.Store.Write(ctx, func(transaction *store.Tx) error {
		spec, _ := workflow.Template("dev-ship")
		current, err := workflow.New("room", spec)
		if err != nil {
			return err
		}
		current.State.Activated = true
		for _, state := range current.State.Nodes {
			state.Status = model.NodeDone
		}
		current.State.Nodes["verify"].Status = model.NodeWaitingGate
		if err := transaction.PutWorkflow(current); err != nil {
			return err
		}
		return transaction.PutOutbox(model.OutboxItem{OutboxID: "done", RoomID: "room", Kind: "reply", FeishuUUID: "done", State: "pending",
			Payload: json.RawMessage(`"verification complete"`), Meta: json.RawMessage(`{"card_kind":"done","solve_on_ack":true}`)})
	}); err != nil {
		t.Fatal(err)
	}
	if err := adapter.FlushMessages(ctx); err != nil {
		t.Fatal(err)
	}
	for _, owner := range []string{"stranger", adapter.Owner} {
		var event larkim.P2MessageReactionCreatedV1
		raw := fmt.Sprintf(`{"event":{"operator_type":"user","user_id":{"open_id":%q},"reaction_type":{"emoji_type":"THUMBSUP"},"message_id":"completion"}}`, owner)
		if err := json.Unmarshal([]byte(raw), &event); err != nil {
			t.Fatal(err)
		}
		if err := adapter.HandleReaction(ctx, &event); err != nil {
			t.Fatal(err)
		}
		current, err := adapter.Store.Workflow(ctx, "room")
		if err != nil {
			t.Fatal(err)
		}
		state, err := adapter.Store.Meta(ctx, "room_state:room")
		if err != nil {
			t.Fatal(err)
		}
		if owner == adapter.Owner {
			if current.Status != model.WorkflowDone || current.State.Nodes["verify"].Status != model.NodeDone || state != "SOLVED" {
				t.Fatal("owner reaction did not accept the terminal gate", current, state)
			}
		} else if current.Status != model.WorkflowWaitingGate || state == "SOLVED" {
			t.Fatal("non-owner reaction accepted the terminal gate", current, state)
		}
	}
}

func TestFlushCompletionBindingPreservesAlreadySolvedState(t *testing.T) {
	reactionChecks := 0
	adapter, control := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		if strings.HasSuffix(request.URL.Path, "/reactions") {
			reactionChecks++
		}
		fmt.Fprint(writer, `{"code":0,"data":{"message_id":"completion","items":[]}}`)
	})
	ctx := context.Background()
	if err := adapter.Store.Write(ctx, func(transaction *store.Tx) error {
		return transaction.PutOutbox(model.OutboxItem{OutboxID: "done", RoomID: "room", Kind: "reply", FeishuUUID: "done", State: "pending",
			Payload: json.RawMessage(`"ready"`), Meta: json.RawMessage(`{"card_kind":"done","solve_on_ack":true}`)})
	}); err != nil {
		t.Fatal(err)
	}
	if err := control.AcceptSolved(ctx, "room", "", "approve"); err != nil {
		t.Fatal(err)
	}
	if err := adapter.FlushMessages(ctx); err != nil {
		t.Fatal(err)
	}
	if err := adapter.Store.Write(ctx, func(transaction *store.Tx) error {
		state, err := transaction.SolveState("room")
		if err != nil || !state.Solved || state.MessageID != "completion" || state.OutboxID != "done" {
			t.Fatal("message binding overwrote human acceptance", state, err)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if state, err := adapter.Store.Meta(ctx, "room_state:room"); err != nil || state != "SOLVED" || reactionChecks != 0 {
		t.Fatal(state, err, reactionChecks)
	}
}

func TestSemanticCardsAndPreview(t *testing.T) {
	for _, test := range []struct {
		name, kind, room, text, metadata, title, color string
		mention                                        bool
	}{
		{"alert", "alert", "task", `{"tag":"ROLE_ERROR","role_id":"worker-1","phase":"Failed","reason":"exit","node_id":"build","attempt":1,"limit":3,"disposition":"自动重试中"}`, "", "🚨 异常告警 · worker-1 (Failed)", "red", true},
		{"receipt", "status_card", "task", `"TASK_STATE: NEED_INPUT\nreceipt"`, "", "⚙️ 系统回执", "grey", false},
		{"node-warning", "status_card", "task", `{"tag":"waiting_node","reason":"boe-cn is NotReady"}`, "", "⚠️ 节点状态告警", "orange", false},
		{"gate", "reply", "task", `"CARD_TITLE: 方案\nbody"`, `{"card_kind":"gate"}`, "🙋 待你拍板 · 方案", "purple", true},
		{"done", "reply", "task", `"body"`, `{"card_kind":"done","title":"验收"}`, "✅ 已完成 · 待验收 · 验收", "green", true},
		{"milestone", "reply", "task", `"TASK_STATE: ACTIVE\nbody"`, "", "📊 进展同步", "turquoise", false},
		{"concierge", "reply", "concierge", `"body"`, "", "🧭 总控台", "blue", false},
		{"task-default", "reply", "task", `"body"`, "", "💬 任务回复", "blue", false},
		{"patrol", "reply", "task", `"body"`, `{"card_kind":"patrol","title":"worker-qa"}`, "⏱️ 定时巡检 · worker-qa", "turquoise", false},
		{"worker-report", "reply", "task", `"body"`, `{"card_kind":"worker_report","title":"worker-exec-4"}`, "📦 Worker 上报 · worker-exec-4", "blue", false},
		{"relay", "status_card", "concierge", `"body"`, `{"card_kind":"relay","title":"来自 研发任务"}`, "📨 跨群消息 · 来自 研发任务", "wathet", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			card := ReplyCardWithContext(json.RawMessage(test.text), test.kind, CardContext{RoomKind: test.room, Owner: "owner", Meta: json.RawMessage(test.metadata)})
			header := card["header"].(map[string]any)
			body := card["body"].(map[string]any)["elements"].([]any)[0].(map[string]string)["content"]
			if header["template"] != test.color || header["title"].(map[string]string)["content"] != test.title ||
				strings.Contains(body, "<at") != test.mention || strings.Contains(body, "TASK_STATE:") || strings.Contains(body, "CARD_TITLE:") {
				t.Fatal(card)
			}
			config := card["config"].(map[string]any)
			if config["update_multi"] != true || strings.Contains(config["summary"].(map[string]string)["content"], "<at") {
				t.Fatal(config)
			}
		})
	}
	if got := ReplyCardWithContext(json.RawMessage(`"body"`), "reply", CardContext{RoomKind: "task", RoomSlug: "[A2A] Lite>0.8根因排查与再加难"})["header"].(map[string]any)["title"].(map[string]string)["content"]; got != "💬 Lite>0.8根因排查与再加难" {
		t.Fatal("unexpected task slug title", got)
	}
	summary := CardSummary("**标题**", "<at id=owner></at>\n# `代码` [链接](https://example.test)\t"+strings.Repeat("界", 70))
	if !utf8.ValidString(summary) || len([]rune(summary)) != 60 || !strings.HasSuffix(summary, "…") || !strings.HasPrefix(summary, "标题：代码 链接 界") ||
		strings.ContainsAny(summary, "<>`#*") {
		t.Fatal(summary)
	}
	board := pinnedCard("board", "任务看板 · **build** <at id=owner></at> (1/3)\nbody", "blue")
	if preview := board["config"].(map[string]any)["summary"].(map[string]string)["content"]; preview != "任务看板 · build (1/3)" {
		t.Fatal(preview)
	}
}

// Card 2.0 mention chips do not create IM mentions; only selected cards need a text reply.
func TestFlushMessagesMentionReplies(t *testing.T) {
	for _, test := range []struct {
		name, kind, payload, metadata, owner string
		mention                              bool
	}{
		{"alert", "alert", `{"tag":"ROLE_ERROR","role_id":"worker-1","phase":"Failed","reason":"exit"}`, "", "owner", true},
		{"gate", "reply", `"CARD_TITLE: Plan\nbody"`, `{"card_kind":"gate"}`, "owner", true},
		{"need-input", "reply", `"TASK_STATE: NEED_INPUT\nbody"`, "", "owner", true},
		{"done", "reply", `"body"`, `{"card_kind":"done","title":"Review"}`, "owner", true},
		{"done-paused", "reply", `"TASK_STATE: DONE_PAUSED\nbody"`, "", "owner", true},
		{"metadata-state", "reply", `"body"`, `{"state":"NEED_INPUT"}`, "owner", true},
		{"normal", "reply", `"body"`, "", "owner", false},
		{"active", "reply", `"TASK_STATE: ACTIVE\nbody"`, "", "owner", false},
		{"milestone", "reply", `"body"`, `{"card_kind":"milestone"}`, "owner", false},
		{"patrol", "reply", `"body"`, `{"card_kind":"patrol"}`, "owner", false},
		{"worker-report", "reply", `"body"`, `{"card_kind":"worker_report"}`, "owner", false},
		{"relay", "reply", `"body"`, `{"card_kind":"relay"}`, "owner", false},
		{"status", "status_card", `"body"`, "", "owner", false},
		{"status-gate", "status_card", `"TASK_STATE: NEED_INPUT\nbody"`, `{"card_kind":"gate"}`, "owner", false},
		{"system", "reply", `"TASK_STATE: DONE_PAUSED\nbody"`, `{"card_kind":"system"}`, "owner", false},
		{"milestone-state", "reply", `"TASK_STATE: DONE_PAUSED\nbody"`, `{"card_kind":"milestone"}`, "owner", false},
		{"patrol-state", "reply", `"TASK_STATE: NEED_INPUT\nbody"`, `{"card_kind":"patrol"}`, "owner", false},
		{"worker-report-state", "reply", `"TASK_STATE: NEED_INPUT\nbody"`, `{"card_kind":"worker_report"}`, "owner", false},
		{"relay-state", "reply", `"TASK_STATE: NEED_INPUT\nbody"`, `{"card_kind":"relay"}`, "owner", false},
		{"no-owner-alert", "alert", `"failure"`, "", "", false},
		{"no-owner-gate", "reply", `"body"`, `{"card_kind":"gate"}`, "", false},
		{"no-owner-done", "reply", `"body"`, `{"card_kind":"done"}`, "", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			const cardID = "card/id?value=1"
			type message struct {
				MsgType string `json:"msg_type"`
				Content string `json:"content"`
				UUID    string `json:"uuid"`
				path    string
			}
			received := make(chan message, 10)
			adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
				if request.Method != http.MethodPost {
					t.Errorf("unexpected request method: %s", request.Method)
				}
				var body message
				if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				body.path = request.URL.EscapedPath()
				received <- body
				id := cardID
				if strings.HasSuffix(body.path, "/reply") {
					id = "mention-reply"
				}
				fmt.Fprintf(writer, `{"code":0,"data":{"message_id":%q}}`, id)
			})
			adapter.Owner = test.owner
			ctx := context.Background()
			item := model.OutboxItem{OutboxID: test.name, RoomID: "room", Kind: test.kind,
				FeishuUUID: uuid.NewSHA1(uuid.NameSpaceOID, []byte(test.name)).String(), State: "pending",
				Payload: json.RawMessage(test.payload), Meta: json.RawMessage(test.metadata)}
			if err := adapter.Store.Write(ctx, func(transaction *store.Tx) error {
				return transaction.PutOutbox(item)
			}); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if err := adapter.FlushMessages(ctx); err != nil {
					t.Fatal(err)
				}
			}
			want := 1
			if test.mention {
				want++
			}
			if len(received) != want {
				t.Fatalf("got %d requests, want %d (one card and at most one mention reply)", len(received), want)
			}
			cardMessage := <-received
			if cardMessage.path != "/open-apis/im/v1/messages" || cardMessage.MsgType != "interactive" || cardMessage.UUID != item.FeishuUUID {
				t.Fatal("unexpected card request", cardMessage)
			}
			var card struct {
				Schema string `json:"schema"`
				Header struct {
					Title struct {
						Content string `json:"content"`
					} `json:"title"`
				} `json:"header"`
				Body struct {
					Elements []struct {
						Content string `json:"content"`
					} `json:"elements"`
				} `json:"body"`
			}
			if err := json.Unmarshal([]byte(cardMessage.Content), &card); err != nil {
				t.Fatal(err)
			}
			if card.Schema != "2.0" || len(card.Body.Elements) == 0 ||
				strings.Contains(card.Body.Elements[0].Content, "<at id=owner></at>") != test.mention {
				t.Fatal("unexpected card mention chip", cardMessage.Content)
			}
			if test.mention {
				reply := <-received
				var content struct {
					Text string `json:"text"`
				}
				if err := json.Unmarshal([]byte(reply.Content), &content); err != nil {
					t.Fatal(err)
				}
				wantUUID := uuid.NewSHA1(uuid.NameSpaceOID, []byte(item.FeishuUUID+":mention")).String()
				if reply.path != "/open-apis/im/v1/messages/"+url.PathEscape(cardID)+"/reply" || reply.MsgType != "text" ||
					reply.UUID != wantUUID || content.Text != fmt.Sprintf("<at user_id=%q></at> %s", test.owner, card.Header.Title.Content) ||
					strings.ContainsAny(content.Text, "\r\n") {
					t.Fatal("unexpected IM mention reply", reply, content)
				}
			}
			var state, messageID string
			if err := adapter.Store.ReadDB.QueryRowContext(ctx, "SELECT state,message_id FROM outbox WHERE outbox_id=?", item.OutboxID).
				Scan(&state, &messageID); err != nil || state != "sent" || messageID != cardID {
				t.Fatal("card delivery was not retained", state, messageID, err)
			}
		})
	}
}

// A failed mention reply must not fail or resend the already-delivered card.
func TestFlushMessagesMentionReplyFailure(t *testing.T) {
	for _, test := range []struct {
		name, state string
		cardStatus  int
		replyStatus int
		wantReplies int32
	}{
		{"reply-failure", "sent", http.StatusOK, http.StatusInternalServerError, 1},
		{"card-failure", "failed", http.StatusInternalServerError, http.StatusOK, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			var cards, replies atomic.Int32
			adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
				switch request.URL.Path {
				case "/open-apis/im/v1/messages":
					cards.Add(1)
					writer.WriteHeader(test.cardStatus)
					fmt.Fprint(writer, `{"code":0,"data":{"message_id":"card"}}`)
				case "/open-apis/im/v1/messages/card/reply":
					replies.Add(1)
					writer.WriteHeader(test.replyStatus)
					fmt.Fprint(writer, `{"code":0,"data":{"message_id":"mention-reply"}}`)
				default:
					t.Errorf("unexpected API request: %s", request.URL.Path)
				}
			})
			ctx := context.Background()
			if err := adapter.Store.Write(ctx, func(transaction *store.Tx) error {
				return enqueue(transaction, "room", test.name, "alert", "failure")
			}); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if err := adapter.FlushMessages(ctx); err != nil {
					t.Fatal(err)
				}
			}
			var state string
			var attempts int
			var retry int64
			if err := adapter.Store.ReadDB.QueryRowContext(ctx, "SELECT state,attempts,next_retry_at FROM outbox WHERE turn_id=?", test.name).
				Scan(&state, &attempts, &retry); err != nil {
				t.Fatal(err)
			}
			if state != test.state || attempts != 1 || cards.Load() != 1 || replies.Load() != test.wantReplies ||
				(test.state == "sent" && retry != 0) {
				t.Fatal("incorrect delivery state after failure", state, attempts, retry, cards.Load(), replies.Load())
			}
		})
	}
}

func TestWorkflowOutboxAndPinnedColorSizeThroughTransport(t *testing.T) {
	received := make(chan string, 10)
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == "PATCH" || strings.HasSuffix(request.URL.Path, "/messages") {
			var payload struct {
				Content string `json:"content"`
			}
			if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
				t.Error(err)
			}
			received <- payload.Content
		}
		fmt.Fprint(writer, `{"code":0,"data":{"message_id":"card"}}`)
	})
	ctx := context.Background()
	if err := adapter.Store.Write(ctx, func(transaction *store.Tx) error {
		if _, err := transaction.Exec("UPDATE rooms SET kind='task'"); err != nil {
			return err
		}
		return transaction.PutOutbox(model.OutboxItem{OutboxID: "workflow", RoomID: "room", Kind: "reply", FeishuUUID: "workflow",
			Payload: json.RawMessage(`"done"`), Meta: json.RawMessage(`{"card_kind":"done","title":"交付"}`), State: "pending"})
	}); err != nil {
		t.Fatal(err)
	}
	if err := adapter.FlushMessages(ctx); err != nil {
		t.Fatal(err)
	}
	raw := <-received
	if !strings.Contains(raw, "✅ 已完成 · 待验收 · 交付") || !strings.Contains(raw, `"template":"green"`) {
		t.Fatal(raw)
	}
	cards := NewCards(adapter.Store, adapter.Bot)
	cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	now := time.Now()
	for _, color := range []string{"blue", "purple", "purple"} {
		if err := cards.UpdateWithColor(ctx, "room", "📋 任务看板 · test", "same", color, now); err != nil {
			t.Fatal(err)
		}
	}
	if len(received) != 2 {
		t.Fatal("color-only update suppressed or unchanged update repeated", len(received))
	}
	<-received
	if raw = <-received; !strings.Contains(raw, `"template":"purple"`) {
		t.Fatal(raw)
	}
	cards.RequestWithColor("room", "title", "body", "blue", now)
	cards.mu.Lock()
	update := cards.pending["room"]
	update.dirty = false
	cards.pending["room"] = update
	cards.mu.Unlock()
	cards.RequestWithColor("room", "title", "body", "red", now.Add(time.Second))
	if !cards.pending["room"].dirty || cards.pending["room"].content.Color != "red" {
		t.Fatal("color equality ignored")
	}
	large := "任务看板 · active (1/32)\n**状态**：active\n✅ 1 已完成\n🔄 build\n🙋 review\n❌ failed\n" + strings.Repeat("<&字", 20000)
	if err := cards.UpdateWithColor(ctx, "room", "📋 任务看板 · test", large, "red", now); err != nil {
		t.Fatal(err)
	}
	raw = <-received
	if len(raw) > 24*1024 || !strings.Contains(raw, "紧凑看板") || !strings.Contains(raw, "🔄 build") || !strings.Contains(raw, "❌ failed") {
		t.Fatal("invalid compact card", len(raw))
	}
	first, _ := json.Marshal(pinnedCard(strings.Repeat("大", 20000), large, "red", Button{Text: strings.Repeat("x", 30000)}))
	second, _ := json.Marshal(pinnedCard(strings.Repeat("大", 20000), large, "red", Button{Text: strings.Repeat("x", 30000)}))
	if len(first) > 24*1024 || string(first) != string(second) {
		t.Fatal("fallback not deterministic or bounded")
	}
}
