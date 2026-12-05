package feishu

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
	"github.com/google/uuid"
	"golang.org/x/time/rate"
)

type cardUpdate struct {
	roomID, slot                string
	content                     PinnedContent
	buttons                     []Button
	first, last, retry, checked time.Time
	dirty                       bool
	attempts                    int
}

type Cards struct {
	Rasterizer        func(context.Context, string) ([]byte, error)
	imageMu           sync.Mutex
	Store             *store.Store
	Bot               *Bot
	Limiter           *rate.Limiter
	Debounce, MaxWait time.Duration
	mu                sync.Mutex
	pending           map[string]cardUpdate
	wake              chan struct{}
}

type cardReceipt struct {
	PinnedCardID        string `json:"pinned_card_id,omitempty"`
	PinnedCardCreatedAt int64  `json:"pinned_card_created_at,omitempty"`
	Hash                string `json:"hash"`
	Candidate           string `json:"candidate"`
	CandidateHash       string `json:"candidate_hash"`
	Previous            string `json:"previous"`
	CreatedAt           int64  `json:"created_at"`
}

func NewCards(database *store.Store, bot *Bot) *Cards {
	return &Cards{Store: database, Bot: bot, Limiter: rate.NewLimiter(2, 1),
		Rasterizer: RasterizeSVG,
		Debounce:   3 * time.Second, MaxWait: 10 * time.Second, pending: make(map[string]cardUpdate), wake: make(chan struct{}, 1)}
}

func (cards *Cards) Request(roomID, title, body string, now time.Time, buttons ...Button) {
	cards.RequestWithColor(roomID, title, body, "blue", now, buttons...)
}

func (cards *Cards) RequestWithColor(roomID, title, body, color string, now time.Time, buttons ...Button) {
	cards.RequestSlot(roomID, "", PinnedContent{Title: title, Text: body, Color: color}, now, buttons...)
}

type PinnedContent struct {
	Title, Text, Color string
	ImageSVG           string
	Fallback           string
	ImageAfterText     bool
}

func (cards *Cards) RequestSlot(roomID, slot string, content PinnedContent, now time.Time, buttons ...Button) {
	key := roomID
	if slot != "" {
		key += "\x00" + slot
	}
	cards.mu.Lock()
	defer cards.mu.Unlock()
	update := cards.pending[key]
	if update.content == content && slices.Equal(update.buttons, buttons) && now.Sub(update.checked) < time.Hour {
		return
	}
	if !update.dirty {
		update.first = now
	}
	update.roomID, update.slot, update.content = roomID, slot, content
	update.last, update.checked, update.dirty = now, now, true
	update.buttons = slices.Clone(buttons)
	cards.pending[key] = update
	select {
	case cards.wake <- struct{}{}:
	default:
	}
}

func (cards *Cards) due(update cardUpdate, now time.Time) bool {
	deadline := minTime(update.last.Add(cards.Debounce), update.first.Add(cards.MaxWait))
	return update.dirty && !now.Before(deadline) && !now.Before(update.retry)
}

func minTime(first, second time.Time) time.Time {
	if first.Before(second) {
		return first
	}
	return second
}

func (cards *Cards) Run(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-cards.wake:
		case <-ticker.C:
		}
		cards.mu.Lock()
		batch := make(map[string]cardUpdate)
		for id, update := range cards.pending {
			if cards.due(update, time.Now()) {
				batch[id] = update
			}
		}
		cards.mu.Unlock()
		for id, update := range batch {
			err := cards.UpdateSlot(ctx, update.roomID, update.slot, update.content, time.Now(), update.buttons...)
			cards.mu.Lock()
			current := cards.pending[id]
			if err != nil {
				current.attempts++
				current.retry = time.Now().Add(RetryDelay(err, current.attempts))
				slog.Warn("Pinned card update failed", "room", id, "error", err)
			} else if current.content == update.content && slices.Equal(current.buttons, update.buttons) {
				current.dirty, current.attempts, current.retry = false, 0, time.Time{}
			}
			cards.pending[id] = current
			cards.mu.Unlock()
		}
	}
}

func (cards *Cards) save(ctx context.Context, room model.Room, slot string, receipt cardReceipt) error {
	return cards.Store.Write(ctx, func(transaction *store.Tx) error {
		if slot != "" {
			receipt.PinnedCardID, receipt.PinnedCardCreatedAt = room.PinnedCardID, room.PinnedCardCreatedAt
			data, _ := json.Marshal(receipt)
			return transaction.SetMeta(cardMetaKey(room.RoomID, slot), string(data))
		}
		if _, err := transaction.Exec("UPDATE rooms SET pinned_card_id=?,pinned_card_created_at=? WHERE room_id=?",
			room.PinnedCardID, room.PinnedCardCreatedAt, room.RoomID); err != nil {
			return err
		}
		data, _ := json.Marshal(receipt)
		return transaction.SetMeta("card:"+room.RoomID, string(data))
	})
}

func (cards *Cards) call(ctx context.Context, method, path string, body any) error {
	if err := cards.Limiter.Wait(ctx); err != nil {
		return err
	}
	_, err := cards.Bot.request(ctx, method, path, nil, body, nil)
	return err
}

func (cards *Cards) Update(ctx context.Context, roomID, title, body string, now time.Time, buttons ...Button) error {
	return cards.UpdateWithColor(ctx, roomID, title, body, "blue", now, buttons...)
}

func (cards *Cards) UpdateWithColor(ctx context.Context, roomID, title, body, color string, now time.Time, buttons ...Button) error {
	return cards.UpdateSlot(ctx, roomID, "", PinnedContent{Title: title, Text: body, Color: color}, now, buttons...)
}

func cardMetaKey(roomID, slot string) string {
	if slot == "" {
		return "card:" + roomID
	}
	return "card_slot:" + roomID + ":" + slot
}

func (cards *Cards) UpdateSlot(ctx context.Context, roomID, slot string, content PinnedContent, now time.Time, buttons ...Button) error {
	if slot != "" && slot != "brief" {
		return errors.New("unknown pinned card slot")
	}
	var receipt cardReceipt
	room, err := cards.Store.Room(ctx, roomID)
	if err != nil {
		return err
	}
	saved, err := cards.Store.Meta(ctx, cardMetaKey(roomID, slot))
	if err != nil {
		return err
	}
	if saved != "" {
		if err := json.Unmarshal([]byte(saved), &receipt); err != nil {
			return err
		}
	}
	if slot != "" {
		room.PinnedCardID, room.PinnedCardCreatedAt = receipt.PinnedCardID, receipt.PinnedCardCreatedAt
	}
	title, body, color := content.Title, content.Text, content.Color
	imgKey := cards.imageKey(ctx, content.ImageSVG)
	if imgKey == "" && content.Fallback != "" {
		body = content.Fallback
	}
	render := func(text string) map[string]any {
		card := pinnedCard(title, text, color, buttons...)
		if imgKey != "" {
			elements := card["body"].(map[string]any)["elements"].([]any)
			image := map[string]any{"tag": "img", "img_key": imgKey, "mode": "fit_horizontal", "preview": true}
			if content.ImageAfterText {
				elements = append(elements, image)
			} else {
				elements = append([]any{image}, elements...)
			}
			card["body"].(map[string]any)["elements"] = elements
			encoded, _ := json.Marshal(card)
			if len(encoded) > 24*1024 {
				return pinnedCard(title, workflow.Truncate(text, 2000), color)
			}
		}
		return card
	}
	fingerprint, _ := json.Marshal(render(body))
	digest := sha256.Sum256(fingerprint)
	hash := hex.EncodeToString(digest[:])
	card := render(body)
	if content.ImageSVG == "" {
		card = render(body + "\n\n快照于 " + FormatBeijingTime(now))
	}
	expired := now.Sub(time.Unix(room.PinnedCardCreatedAt, 0)) > 13*24*time.Hour
	rotate := room.PinnedCardID == "" || expired || receipt.Candidate != ""
	if !rotate && receipt.Hash != hash {
		content, _ := json.Marshal(card)
		err := cards.call(ctx, "PATCH", "/im/v1/messages/"+url.PathEscape(room.PinnedCardID), map[string]string{"content": string(content)})
		var failure *APIError
		if errors.As(err, &failure) && failure.Uneditable() {
			rotate = true
		} else if err != nil {
			return err
		} else {
			receipt.Hash = hash
			if err := cards.save(ctx, room, slot, receipt); err != nil {
				return err
			}
		}
	}
	if rotate {
		if receipt.Candidate == "" {
			identity := roomID
			if slot != "" {
				identity += ":" + slot
			}
			dedup := uuid.NewSHA1(uuid.NameSpaceOID, []byte("pin:"+identity+":"+room.PinnedCardID)).String()
			payload, _ := json.Marshal(map[string]any{"pinned": true, "card": card, "hash": hash, "created_at": now.Unix()})
			var messageID string
			var stored string
			if err := cards.Store.Write(ctx, func(transaction *store.Tx) error {
				if err := transaction.PutOutbox(model.OutboxItem{OutboxID: dedup, RoomID: roomID, Kind: "status_card",
					FeishuUUID: dedup, Payload: payload, State: "pending"}); err != nil {
					return err
				}
				return transaction.QueryRow("SELECT message_id,payload_json FROM outbox WHERE outbox_id=?", dedup).Scan(&messageID, &stored)
			}); err != nil {
				return err
			}
			var original struct {
				Card      json.RawMessage `json:"card"`
				Hash      string          `json:"hash"`
				CreatedAt int64           `json:"created_at"`
			}
			if err := json.Unmarshal([]byte(stored), &original); err != nil {
				return err
			}
			if messageID == "" {
				if err := cards.Limiter.Wait(ctx); err != nil {
					return err
				}
				var err error
				messageID, err = cards.Bot.send(ctx, room.ChatID, dedup, original.Card)
				if err != nil {
					return err
				}
				if err := cards.Store.Write(ctx, func(transaction *store.Tx) error {
					_, err := transaction.Exec("UPDATE outbox SET message_id=?,state='sent' WHERE outbox_id=?", messageID, dedup)
					return err
				}); err != nil {
					return err
				}
			}
			receipt.Candidate, receipt.CreatedAt, receipt.CandidateHash = messageID, original.CreatedAt, original.Hash
			if err := cards.save(ctx, room, slot, receipt); err != nil {
				return err
			}
		}
		if err := cards.call(ctx, "POST", "/im/v1/pins", map[string]string{"message_id": receipt.Candidate}); err != nil {
			return err
		}
		receipt.Previous, room.PinnedCardID = room.PinnedCardID, receipt.Candidate
		room.PinnedCardCreatedAt = receipt.CreatedAt
		receipt.Candidate, receipt.Hash = "", receipt.CandidateHash
		if err := cards.save(ctx, room, slot, receipt); err != nil {
			return err
		}
	}
	if receipt.Previous != "" {
		if err := cards.call(ctx, "DELETE", "/im/v1/pins/"+url.PathEscape(receipt.Previous), nil); err != nil {
			var failure *APIError
			if !errors.As(err, &failure) || failure.Status != 404 {
				return err
			}
		}
		receipt.Previous = ""
		if err := cards.save(ctx, room, slot, receipt); err != nil {
			return err
		}
	}
	if receipt.Hash != hash {
		return cards.UpdateSlot(ctx, roomID, slot, content, now, buttons...)
	}
	return nil
}

func pinnedCard(title, body, color string, buttons ...Button) map[string]any {
	summary := CardSummary(title, body)
	if strings.HasPrefix(body, "任务看板 · ") {
		summary = workflow.Truncate(summaryText(strings.SplitN(body, "\n", 2)[0]), 60)
	}
	makeCard := func(text string, actions ...Button) map[string]any {
		card := Card(title, text, color, actions...)
		card["config"].(map[string]any)["summary"] = map[string]string{"content": summary}
		return card
	}
	card := makeCard(body, buttons...)
	serialized, _ := json.Marshal(card)
	if len(serialized) <= 24*1024 {
		return card
	}
	title = workflow.Truncate(title, 120)
	color = workflow.Truncate(color, 20)
	lines := []string{summary, "紧凑看板 · 完整状态请用 /workflow 或控制台查看"}
	for _, line := range strings.Split(body, "\n") {
		if strings.Contains(line, "**状态**") || strings.Contains(line, "已完成") ||
			strings.Contains(line, "🔄") || strings.Contains(line, "🙋") ||
			strings.Contains(line, "❌") || strings.Contains(line, "手动暂停") || strings.Contains(line, "排队中") {
			lines = append(lines, workflow.Truncate(line, 180))
		}
	}
	compact := workflow.Truncate(strings.Join(lines, "\n"), 6000)
	for {
		card = makeCard(compact)
		serialized, _ = json.Marshal(card)
		if len(serialized) <= 24*1024 {
			return card
		}
		compact = workflow.Truncate(compact, len([]rune(compact))/2)
	}
}
