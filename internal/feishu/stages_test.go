package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"golang.org/x/time/rate"
)

func TestStageHistoryImagesSharePinnedCacheAndFallback(t *testing.T) {
	uploads := 0
	var failUpload atomic.Bool
	var sent []string
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		if strings.HasSuffix(request.URL.Path, "/images") {
			if failUpload.Load() {
				fmt.Fprint(writer, `{"code":999999,"msg":"upload failed"}`)
				return
			}
			uploads++
			fmt.Fprint(writer, `{"code":0,"data":{"image_key":"stage-image"}}`)
			return
		}
		if strings.HasSuffix(request.URL.Path, "/messages") || request.Method == "PATCH" {
			var payload struct {
				Content string `json:"content"`
			}
			if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
				t.Error(err)
			}
			sent = append(sent, payload.Content)
		}
		fmt.Fprint(writer, `{"code":0,"data":{"message_id":"stage-card"}}`)
	})
	ctx := context.Background()
	cards := adapter.Images
	cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	renders := 0
	cards.Rasterizer = func(ctx context.Context, svg string) ([]byte, error) {
		renders++
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > 10*time.Second || time.Until(deadline) < 9*time.Second {
			t.Error("incorrect outer timeout")
		}
		return []byte("tiny-png"), nil
	}
	svg := `<svg width="1800" height="100"></svg>`
	if err := cards.UpdateSlot(ctx, "room", "", PinnedContent{Title: "live", Text: "progress", Color: "blue", ImageSVG: svg}, time.Now()); err != nil {
		t.Fatal(err)
	}
	enqueueImage := func(id, image string) {
		t.Helper()
		meta, _ := json.Marshal(map[string]any{"card_kind": "milestone", "title": "阶段 stage-1 已完成", "image_svg": image, "image_fallback": "DAG text fallback"})
		if err := adapter.Store.Write(ctx, func(tx *store.Tx) error {
			return tx.PutOutbox(model.OutboxItem{OutboxID: id, RoomID: "room", Kind: "reply", FeishuUUID: id,
				Payload: json.RawMessage(`"进度 79/79"`), Meta: meta, State: "pending"})
		}); err != nil {
			t.Fatal(err)
		}
		if err := adapter.FlushMessages(ctx); err != nil {
			t.Fatal(err)
		}
	}
	enqueueImage("history", svg)
	if renders != 1 || uploads != 1 || !strings.Contains(sent[len(sent)-1], `"img_key":"stage-image"`) ||
		!strings.Contains(sent[len(sent)-1], `"template":"turquoise"`) {
		t.Fatal(renders, uploads, sent)
	}
	cards.Rasterizer = func(context.Context, string) ([]byte, error) { return nil, errors.New("offline") }
	enqueueImage("fallback", svg+" ")
	if strings.Contains(sent[len(sent)-1], `"tag":"img"`) || !strings.Contains(sent[len(sent)-1], "进度 79/79") ||
		!strings.Contains(sent[len(sent)-1], "DAG text fallback") {
		t.Fatal(sent)
	}
	cards.Rasterizer = func(context.Context, string) ([]byte, error) { return []byte("png"), nil }
	failUpload.Store(true)
	enqueueImage("upload-fallback", svg+"   ")
	if strings.Contains(sent[len(sent)-1], `"tag":"img"`) || !strings.Contains(sent[len(sent)-1], "进度 79/79") ||
		!strings.Contains(sent[len(sent)-1], "DAG text fallback") {
		t.Fatal("image upload failure discarded completion text", sent)
	}
	cards.Rasterizer = func(context.Context, string) ([]byte, error) { return make([]byte, maxPNGBytes+1), nil }
	if key := cards.imageKey(ctx, svg+"  "); key != "" || uploads != 1 {
		t.Fatal("oversized PNG uploaded", key, uploads)
	}
	for _, test := range []struct {
		dimension int
		zoom      float64
	}{{1800, 2}, {1801, 1.5}, {2800, 1.5}, {2801, 1}, {4096, 1}, {8192, 0.5}} {
		if got := svgZoom(fmt.Sprintf(`<svg width="100" height="%d"/>`, test.dimension)); got != test.zoom {
			t.Fatal(test, got)
		}
	}
	if imageRenderTimeout != 10*time.Second {
		t.Fatal(imageRenderTimeout)
	}
}
