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
	business                    string
	roomID, slot                string
	content                     PinnedContent
	buttons                     []Button
	first, last, retry, checked time.Time
	dirty                       bool
	resurface                   bool
	attempts                    int
	revision                    uint64
}

type Cards struct {
	Rasterizer        func(context.Context, string) ([]byte, error)
	imageMu           sync.Mutex
	Store             *store.Store
	Bot               *Bot
	Limiter           *rate.Limiter
	Debounce, MaxWait time.Duration
	mu                sync.Mutex
	writing           map[string]chan struct{}
	imgCache          map[string]string
	revision          uint64
	held              map[string]bool
	pending           map[string]cardUpdate
	wake              chan struct{}
}

type cardReceipt struct {
	RetirePrevious      bool   `json:"retire_previous,omitempty"`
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
		Debounce:   5 * time.Second, MaxWait: 15 * time.Second, pending: make(map[string]cardUpdate), held: make(map[string]bool),
		writing: make(map[string]chan struct{}), imgCache: make(map[string]string), wake: make(chan struct{}, 1)}
}

func (cards *Cards) lockWrite(ctx context.Context, roomID string) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		cards.mu.Lock()
		writing := cards.writing[roomID]
		if writing == nil {
			cards.writing[roomID] = make(chan struct{})
			cards.mu.Unlock()
			return nil
		}
		cards.mu.Unlock()
		select {
		case <-writing:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (cards *Cards) unlockWrite(roomID string) {
	cards.mu.Lock()
	close(cards.writing[roomID])
	delete(cards.writing, roomID)
	cards.mu.Unlock()
}

func (cards *Cards) Request(roomID, title, body string, now time.Time, buttons ...Button) {
	cards.RequestWithColor(roomID, title, body, "blue", now, buttons...)
}

func (cards *Cards) RequestCard(roomID string, card map[string]any, now time.Time) error {
	data, err := json.Marshal(card)
	if err != nil {
		return err
	}
	cards.request(roomID, "", PinnedContent{}, string(data), now, false)
	return nil
}

func (cards *Cards) RequestResurfaceCard(roomID string, card map[string]any, now time.Time) error {
	data, err := json.Marshal(card)
	if err != nil {
		return err
	}
	cards.request(roomID, "", PinnedContent{}, string(data), now, true)
	return nil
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
	cards.request(roomID, slot, content, "", now, false, buttons...)
}

func (cards *Cards) RequestResurfaceSlot(roomID, slot string, content PinnedContent, now time.Time, buttons ...Button) {
	cards.request(roomID, slot, content, "", now, true, buttons...)
}

func (cards *Cards) request(roomID, slot string, content PinnedContent, business string, now time.Time, resurface bool, buttons ...Button) {
	key := roomID
	if slot != "" {
		key += "\x00" + slot
	}
	cards.mu.Lock()
	defer cards.mu.Unlock()
	if cards.held[roomID] {
		return
	}
	update := cards.pending[key]
	if !resurface && update.content == content && update.business == business && slices.Equal(update.buttons, buttons) && now.Sub(update.checked) < time.Hour {
		return
	}
	if !update.dirty {
		update.first = now
	}
	update.business = business
	update.resurface = update.resurface || resurface
	cards.revision++
	update.revision = cards.revision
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
	for {
		if ctx.Err() != nil {
			return
		}
		cards.mu.Lock()
		batch := make(map[string]cardUpdate)
		delay := time.Hour
		now := time.Now()
		for id, update := range cards.pending {
			if cards.due(update, now) {
				batch[id] = update
			} else if update.dirty {
				deadline := minTime(update.last.Add(cards.Debounce), update.first.Add(cards.MaxWait))
				if update.retry.After(deadline) {
					deadline = update.retry
				}
				delay = min(delay, max(0, deadline.Sub(now)))
			}
		}
		cards.mu.Unlock()
		if len(batch) == 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-cards.wake:
			case <-timer.C:
			}
			timer.Stop()
			continue
		}
		for id, update := range batch {
			imgKey := cards.imageKey(ctx, update.content.ImageSVG)
			if cards.lockWrite(ctx, update.roomID) != nil {
				return
			}
			cards.mu.Lock()
			current, exists := cards.pending[id]
			valid := exists && current.revision == update.revision && !cards.held[update.roomID]
			if valid {
				current.resurface = false
				cards.pending[id] = current
			}
			cards.mu.Unlock()
			if !valid {
				cards.unlockWrite(update.roomID)
				continue
			}
			var err error
			if update.business != "" {
				err = cards.updateCard(ctx, update.roomID, update.business, time.Now(), false, update.resurface)
			} else {
				err = cards.updateSlot(ctx, update.roomID, update.slot, update.content, imgKey, time.Now(), update.resurface, update.buttons...)
			}
			cards.mu.Lock()
			current = cards.pending[id]
			if err != nil {
				current.resurface = current.resurface || update.resurface
				current.attempts++
				current.retry = time.Now().Add(RetryDelay(err, current.attempts))
				slog.Warn("Pinned card update failed", "room", id, "error", err)
			} else if current.revision == update.revision {
				current.dirty, current.attempts, current.retry = false, 0, time.Time{}
			}
			cards.pending[id] = current
			cards.mu.Unlock()
			cards.unlockWrite(update.roomID)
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

func (cards *Cards) UpdateCard(ctx context.Context, roomID string, card map[string]any, now time.Time) error {
	data, err := json.Marshal(card)
	if err != nil {
		return err
	}
	if err := cards.lockWrite(ctx, roomID); err != nil {
		return err
	}
	defer cards.unlockWrite(roomID)
	return cards.updateCard(ctx, roomID, string(data), now, false, false)
}

func (cards *Cards) ResurfaceCard(ctx context.Context, roomID string, card map[string]any, now time.Time) error {
	data, err := json.Marshal(card)
	if err != nil {
		return err
	}
	if err := cards.lockWrite(ctx, roomID); err != nil {
		return err
	}
	defer cards.unlockWrite(roomID)
	cards.mu.Lock()
	delete(cards.pending, roomID)
	cards.mu.Unlock()
	return cards.updateCard(ctx, roomID, string(data), now, false, true)
}

func (cards *Cards) Hold(ctx context.Context, roomID string, held bool) error {
	if held {
		if err := cards.lockWrite(ctx, roomID); err != nil {
			return err
		}
		defer cards.unlockWrite(roomID)
	}
	cards.mu.Lock()
	defer cards.mu.Unlock()
	cards.held[roomID] = held
	if held {
		delete(cards.pending, roomID)
	}
	return nil
}

func (cards *Cards) ForceUpdateCard(ctx context.Context, roomID, messageID string, card map[string]any, now time.Time) error {
	data, err := json.Marshal(card)
	if err != nil {
		return err
	}
	if err := cards.lockWrite(ctx, roomID); err != nil {
		return err
	}
	defer cards.unlockWrite(roomID)
	cards.mu.Lock()
	delete(cards.pending, roomID)
	cards.mu.Unlock()
	room, err := cards.Store.Room(ctx, roomID)
	if err != nil {
		return err
	}
	if messageID == "" || messageID == room.PinnedCardID {
		return cards.updateCard(ctx, roomID, string(data), now, true, false)
	}
	stamped, err := TimestampedCard(string(data), now)
	if err != nil {
		return err
	}
	content, err := json.Marshal(stamped)
	if err != nil {
		return err
	}
	return cards.call(ctx, "PATCH", "/im/v1/messages/"+url.PathEscape(messageID), map[string]string{"content": string(content)})
}

func (cards *Cards) AcceptCallbackCard(ctx context.Context, roomID, messageID string, card map[string]any) error {
	data, err := json.Marshal(card)
	if err != nil {
		return err
	}
	if err := cards.lockWrite(ctx, roomID); err != nil {
		return err
	}
	defer cards.unlockWrite(roomID)
	room, err := cards.Store.Room(ctx, roomID)
	if err != nil {
		return err
	}
	if messageID == "" || messageID != room.PinnedCardID {
		return nil
	}
	saved, err := cards.Store.Meta(ctx, "card:"+roomID)
	if err != nil {
		return err
	}
	var receipt cardReceipt
	if saved != "" {
		if err := json.Unmarshal([]byte(saved), &receipt); err != nil {
			return err
		}
	}
	digest := sha256.Sum256(data)
	receipt.Hash = hex.EncodeToString(digest[:])
	return cards.save(ctx, room, "", receipt)
}

func archivedStubCard() map[string]any {
	return map[string]any{
		"schema": "2.0",
		"body": map[string]any{
			"elements": []any{map[string]string{
				"tag":     "markdown",
				"content": "<font color='grey'>↪ 控制台已移至会话底部最新消息</font>",
			}},
		},
	}
}

func (cards *Cards) retirePrevious(ctx context.Context, messageID string) error {
	err := cards.call(ctx, "DELETE", "/im/v1/messages/"+url.PathEscape(messageID), nil)
	if err == nil {
		return nil
	}
	var failure *APIError
	if !errors.As(err, &failure) || failure.Status == 429 || failure.Status >= 500 {
		return err
	}
	if failure.Status == 404 || failure.Code == 230011 {
		return nil
	}
	slog.Warn("Old console card withdraw declined; collapsing to stub", "message_id", messageID, "error", err)
	stub, _ := json.Marshal(archivedStubCard())
	patchErr := cards.call(ctx, "PATCH", "/im/v1/messages/"+url.PathEscape(messageID), map[string]string{"content": string(stub)})
	if patchErr == nil {
		return nil
	}
	var patchFailure *APIError
	if !errors.As(patchErr, &patchFailure) || patchFailure.Status == 429 || patchFailure.Status >= 500 {
		return patchErr
	}
	slog.Warn("Old console card stub collapse skipped", "message_id", messageID, "error", patchErr)
	return nil
}

func (cards *Cards) updateCard(ctx context.Context, roomID, business string, now time.Time, force, resurface bool) error {
	card, err := TimestampedCard(business, now)
	if err != nil {
		return err
	}
	return cards.updatePinnedCard(ctx, roomID, "", business, card, now, force, resurface)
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
	imgKey := cards.imageKey(ctx, content.ImageSVG)
	if err := cards.lockWrite(ctx, roomID); err != nil {
		return err
	}
	defer cards.unlockWrite(roomID)
	return cards.updateSlot(ctx, roomID, slot, content, imgKey, now, false, buttons...)
}

func (cards *Cards) updateSlot(ctx context.Context, roomID, slot string, content PinnedContent, imgKey string, now time.Time, resurface bool, buttons ...Button) error {
	if slot != "" && slot != "brief" {
		return errors.New("unknown pinned card slot")
	}
	title, body, color := content.Title, content.Text, content.Color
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
	card := render(body)
	if content.ImageSVG == "" {
		card = render(body + "\n\n快照于 " + FormatBeijingTime(now))
	}
	return cards.updatePinnedCard(ctx, roomID, slot, string(fingerprint), card, now, false, resurface)
}

func (cards *Cards) updatePinnedCard(ctx context.Context, roomID, slot, business string, card map[string]any, now time.Time, force, resurface bool) error {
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
	digest := sha256.Sum256([]byte(business))
	hash := hex.EncodeToString(digest[:])
	expired := !force && now.Sub(time.Unix(room.PinnedCardCreatedAt, 0)) > 13*24*time.Hour
	rotate := room.PinnedCardID == "" || expired || receipt.Candidate != "" || resurface
	if !rotate && (force || receipt.Hash != hash) {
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
			if resurface && room.PinnedCardID != "" {
				receipt.RetirePrevious = true
			}
			if err := cards.save(ctx, room, slot, receipt); err != nil {
				return err
			}
		}
		if err := cards.call(ctx, "POST", "/im/v1/pins", map[string]string{"message_id": receipt.Candidate}); err != nil {
			return err
		}
		receipt.Previous, room.PinnedCardID = room.PinnedCardID, receipt.Candidate
		room.PinnedCardCreatedAt = receipt.CreatedAt
		if resurface && receipt.Previous != "" {
			receipt.RetirePrevious = true
		}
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
		if receipt.RetirePrevious {
			if err := cards.retirePrevious(ctx, receipt.Previous); err != nil {
				return err
			}
		}
		receipt.Previous, receipt.RetirePrevious = "", false
		if err := cards.save(ctx, room, slot, receipt); err != nil {
			return err
		}
	}
	if receipt.Hash != hash {
		return cards.updatePinnedCard(ctx, roomID, slot, business, card, now, false, false)
	}
	return nil
}

func TimestampedCard(business string, now time.Time) (map[string]any, error) {
	var card map[string]any
	if err := json.Unmarshal([]byte(business), &card); err != nil {
		return nil, err
	}
	body, ok := card["body"].(map[string]any)
	if !ok {
		return nil, errors.New("missing card body")
	}
	elements, ok := body["elements"].([]any)
	if !ok {
		return nil, errors.New("missing card elements")
	}
	filtered := make([]any, 0, len(elements)+1)
	for _, element := range elements {
		if value, ok := element.(map[string]any); ok && value["element_id"] == "console_refresh_time" {
			continue
		}
		filtered = append(filtered, element)
	}
	label := FormatBeijingTime(now)
	if now.IsZero() {
		label = "尚无成功快照"
	}
	body["elements"] = append(filtered, map[string]string{"tag": "markdown", "element_id": "console_refresh_time",
		"content": "**最近刷新：" + label + "**"})
	return card, nil
}

func pinnedCard(title, body, color string, buttons ...Button) map[string]any {
	summary := CardSummary(title, body)
	if strings.HasPrefix(body, "任务看板 · ") {
		summary = workflow.Truncate(summaryText(strings.SplitN(body, "\n", 2)[0]), 60)
	}
	makeCard := func(text string, actions ...Button) map[string]any {
		card := plainCard(title, text, color, actions...)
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
