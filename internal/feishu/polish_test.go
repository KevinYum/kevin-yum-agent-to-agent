package feishu

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	"golang.org/x/time/rate"
)

func TestDualPinnedImagesCacheSlotsAndFallback(t *testing.T) {
	var uploads, sends, patches, pins atomic.Int32
	cardsReceived := make(chan string, 20)
	png, _ := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+j2ioAAAAASUVORK5CYII=")
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		switch {
		case strings.HasSuffix(request.URL.Path, "/images"):
			if err := request.ParseMultipartForm(1024 * 1024); err != nil {
				t.Error(err)
			}
			file, header, err := request.FormFile("image")
			if err != nil {
				t.Error(err)
				return
			}
			data, _ := io.ReadAll(file)
			file.Close()
			if request.FormValue("image_type") != "message" || header.Filename != "dag.png" || string(data) != string(png) {
				t.Error("bad multipart image")
			}
			fmt.Fprintf(writer, `{"code":0,"data":{"image_key":"img-%d"}}`, uploads.Add(1))
		case request.Method == "PATCH" || strings.HasSuffix(request.URL.Path, "/messages"):
			var payload struct {
				Content string `json:"content"`
			}
			if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
				t.Error(err)
			}
			cardsReceived <- payload.Content
			if request.Method == "PATCH" {
				patches.Add(1)
			}
			fmt.Fprintf(writer, `{"code":0,"data":{"message_id":"card-%d"}}`, sends.Add(1))
		case strings.HasSuffix(request.URL.Path, "/pins"):
			pins.Add(1)
			fmt.Fprint(writer, `{"code":0}`)
		default:
			fmt.Fprint(writer, `{"code":0}`)
		}
	})
	ctx := context.Background()
	cards := NewCards(adapter.Store, adapter.Bot)
	cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	cards.Rasterizer = func(ctx context.Context, svg string) ([]byte, error) {
		if !strings.Contains(svg, "<svg") {
			t.Error(svg)
		}
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 10*time.Second {
			t.Error("rasterization not bounded")
		}
		return png, nil
	}
	spec, _ := workflow.Template("quick-fix")
	wf, _ := workflow.New("room", spec)
	room := model.Room{RoomID: "room"}
	now := time.Now()
	brief := PinnedContent{Title: "📌 任务档案 · room", Text: "模板：quick-fix · 1 节点 · 最大并发 1\n角色：coordinator(agy)",
		Color: "blue", ImageSVG: workflow.RenderSVG(wf, false, nil, now), ImageAfterText: true}
	live := PinnedContent{Title: "📋 实时进度 · room", Text: workflow.LiveSummary(room, wf, nil), Color: "purple",
		ImageSVG: workflow.RenderSVG(wf, true, nil, now), Fallback: workflow.RenderBoard(room, wf, nil)}
	for range 2 {
		if err := cards.UpdateSlot(ctx, "room", "brief", brief, now); err != nil {
			t.Fatal(err)
		}
		if err := cards.UpdateSlot(ctx, "room", "", live, now); err != nil {
			t.Fatal(err)
		}
	}
	if uploads.Load() != 2 || sends.Load() != 2 || pins.Load() != 2 || patches.Load() != 0 {
		t.Fatal(uploads.Load(), sends.Load(), pins.Load(), patches.Load())
	}
	for _, want := range []string{"brief", "live"} {
		raw := <-cardsReceived
		var card struct {
			Body struct {
				Elements []struct {
					Tag     string `json:"tag"`
					Content string `json:"content"`
				} `json:"elements"`
			} `json:"body"`
		}
		if err := json.Unmarshal([]byte(raw), &card); err != nil {
			t.Fatal(err)
		}
		if len(card.Body.Elements) != 2 || strings.Contains(raw, "快照于") {
			t.Fatal(raw)
		}
		imageIndex := 0
		if want == "brief" {
			imageIndex = 1
		} else if strings.Contains(raw, "execute") || !strings.Contains(raw, "进度 0/1") || !strings.Contains(raw, "/solved") {
			t.Fatal("live image duplicated node list", raw)
		}
		if card.Body.Elements[imageIndex].Tag != "img" {
			t.Fatal(raw)
		}
	}
	storedRoom, _ := adapter.Store.Room(ctx, "room")
	storedBrief, _ := adapter.Store.Meta(ctx, "card_slot:room:brief")
	if storedRoom.PinnedCardID != "card-2" || !strings.Contains(storedBrief, `"pinned_card_id":"card-1"`) {
		t.Fatal(storedRoom, storedBrief)
	}
	restarted := NewCards(adapter.Store, adapter.Bot)
	restarted.Limiter = rate.NewLimiter(rate.Inf, 1)
	restarted.Rasterizer = func(context.Context, string) ([]byte, error) {
		t.Error("cached SVG rerasterized")
		return nil, errors.New("unexpected")
	}
	if err := restarted.UpdateSlot(ctx, "room", "", live, now); err != nil || uploads.Load() != 2 {
		t.Fatal(err, uploads.Load())
	}
	live.ImageSVG += "\n"
	restarted.Rasterizer = func(context.Context, string) ([]byte, error) { return nil, errors.New("no renderer") }
	if err := restarted.UpdateSlot(ctx, "room", "", live, now); err != nil {
		t.Fatal(err)
	}
	if raw := <-cardsReceived; strings.Contains(raw, `"tag":"img"`) || !strings.Contains(raw, "execute") {
		t.Fatal("missing text fallback", raw)
	}
}

func TestCompletionReactionFilteringAndCatchup(t *testing.T) {
	for _, mode := range []string{"ws", "after-send", "reconnect", "stale-send"} {
		t.Run(mode, func(t *testing.T) {
			var reactionChecks atomic.Int32
			var database *store.Store
			adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
				switch {
				case strings.HasSuffix(request.URL.Path, "/reactions"):
					reactionChecks.Add(1)
					emoji := "SMILE"
					if mode != "ws" {
						emoji = "THUMBSUP"
					}
					fmt.Fprintf(writer, `{"code":0,"data":{"items":[{"operator":{"operator_type":"user","operator_id":"ou_owner"},"reaction_type":{"emoji_type":%q}}]}}`, emoji)
				case request.Method == "POST" && strings.HasSuffix(request.URL.Path, "/messages"):
					var payload struct {
						Content string `json:"content"`
					}
					_ = json.NewDecoder(request.Body).Decode(&payload)
					if strings.Contains(payload.Content, "待验收") && (!strings.Contains(payload.Content, "at id=ou_owner") || !strings.Contains(payload.Content, `"template":"green"`)) {
						t.Error(payload.Content)
					}
					if mode == "stale-send" {
						if err := database.Write(request.Context(), func(transaction *store.Tx) error { return transaction.InvalidateSolved("room") }); err != nil {
							t.Error(err)
						}
					}
					fmt.Fprint(writer, `{"code":0,"data":{"message_id":"completion"}}`)
				default:
					fmt.Fprint(writer, `{"code":0,"data":{"items":[],"has_more":false}}`)
				}
			})
			database = adapter.Store
			ctx := context.Background()
			if err := database.Write(ctx, func(transaction *store.Tx) error {
				return transaction.PutOutbox(model.OutboxItem{OutboxID: "done", RoomID: "room", Kind: "reply", FeishuUUID: "done", State: "pending",
					Payload: json.RawMessage(`"ready"`), Meta: json.RawMessage(`{"card_kind":"done","solve_on_ack":true}`)})
			}); err != nil {
				t.Fatal(err)
			}
			if mode == "reconnect" {
				if err := database.Write(ctx, func(transaction *store.Tx) error {
					_, err := transaction.BindSolveMessage("room", "done", "completion")
					return err
				}); err != nil {
					t.Fatal(err)
				}
				if err := adapter.CatchupActiveRooms(ctx); err != nil {
					t.Fatal(err)
				}
			} else if err := adapter.FlushMessages(ctx); err != nil {
				t.Fatal(err)
			}
			if mode == "ws" {
				for _, test := range []struct{ operator, owner, emoji, message string }{
					{"app", "ou_owner", "THUMBSUP", "completion"}, {"user", "other", "THUMBSUP", "completion"},
					{"user", "ou_owner", "SMILE", "completion"}, {"user", "ou_owner", "THUMBSUP", "stale"},
					{"user", "ou_owner", "THUMBSUP", "completion"},
				} {
					var event larkim.P2MessageReactionCreatedV1
					raw := fmt.Sprintf(`{"event":{"operator_type":%q,"user_id":{"open_id":%q},"reaction_type":{"emoji_type":%q},"message_id":%q}}`, test.operator, test.owner, test.emoji, test.message)
					if err := json.Unmarshal([]byte(raw), &event); err != nil {
						t.Fatal(err)
					}
					if err := adapter.HandleReaction(ctx, &event); err != nil {
						t.Fatal(err)
					}
					state, _ := database.Meta(ctx, "room_state:room")
					wantSolved := test.operator == "user" && test.owner == "ou_owner" && test.emoji == "THUMBSUP" && test.message == "completion"
					if (state == "SOLVED") != wantSolved {
						t.Fatal(raw, state)
					}
				}
			}
			state, _ := database.Meta(ctx, "room_state:room")
			if mode == "stale-send" {
				if state != "ACTIVE" || reactionChecks.Load() != 0 {
					t.Fatal("stale completion revived", state, reactionChecks.Load())
				}
			} else if state != "SOLVED" || reactionChecks.Load() != 1 {
				t.Fatal(state, reactionChecks.Load())
			}
			if err := adapter.CatchupSolved(ctx); err != nil {
				t.Fatal(err)
			}
			if reactionChecks.Load() > 1 {
				t.Fatal("solved receipts polled again")
			}
		})
	}
	for _, emoji := range []string{"THUMBSUP", "OK", "DONE"} {
		if !completionEmoji(emoji) {
			t.Fatal(emoji)
		}
	}
}
