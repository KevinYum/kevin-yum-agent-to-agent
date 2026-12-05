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
	"sync"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/google/uuid"
	"golang.org/x/time/rate"
)

type cardUpdate struct {
	title, body                 string
	business                    string
	buttons                     []Button
	first, last, retry, checked time.Time
	dirty                       bool
	resurface                   bool
	attempts                    int
	revision                    uint64
}

type Cards struct {
	Store             *store.Store
	Bot               *Bot
	Limiter           *rate.Limiter
	Debounce, MaxWait time.Duration
	mu                sync.Mutex
	writeGate         chan struct{}
	revision          uint64
	held              map[string]bool
	pending           map[string]cardUpdate
	wake              chan struct{}
}

type cardReceipt struct {
	Hash           string `json:"hash"`
	Candidate      string `json:"candidate"`
	CandidateHash  string `json:"candidate_hash"`
	Previous       string `json:"previous"`
	RetirePrevious bool   `json:"retire_previous,omitempty"`
	CreatedAt      int64  `json:"created_at"`
}

func NewCards(database *store.Store, bot *Bot) *Cards {
	return &Cards{Store: database, Bot: bot, Limiter: rate.NewLimiter(2, 1),
		Debounce: 5 * time.Second, MaxWait: 15 * time.Second, pending: make(map[string]cardUpdate), held: make(map[string]bool),
		writeGate: make(chan struct{}, 1), wake: make(chan struct{}, 1)}
}

func (cards *Cards) lockWrite(ctx context.Context) error {
	select {
	case cards.writeGate <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (cards *Cards) unlockWrite() { <-cards.writeGate }

func (cards *Cards) Request(roomID, title, body string, now time.Time, buttons ...Button) {
	cards.request(roomID, title, body, "", now, false, buttons...)
}

func (cards *Cards) RequestCard(roomID string, card map[string]any, now time.Time) error {
	data, err := json.Marshal(card)
	if err != nil {
		return err
	}
	cards.request(roomID, "", "", string(data), now, false)
	return nil
}

func (cards *Cards) RequestResurfaceCard(roomID string, card map[string]any, now time.Time) error {
	data, err := json.Marshal(card)
	if err != nil {
		return err
	}
	cards.request(roomID, "", "", string(data), now, true)
	return nil
}

func (cards *Cards) request(roomID, title, body, business string, now time.Time, resurface bool, buttons ...Button) {
	cards.mu.Lock()
	defer cards.mu.Unlock()
	if cards.held[roomID] {
		return
	}
	update := cards.pending[roomID]
	if !resurface && update.title == title && update.body == body && update.business == business && slices.Equal(update.buttons, buttons) && now.Sub(update.checked) < time.Hour {
		return
	}
	if !update.dirty {
		update.first = now
	}
	update.title, update.body, update.last, update.checked, update.dirty = title, body, now, now, true
	update.business = business
	update.resurface = update.resurface || resurface
	cards.revision++
	update.revision = cards.revision
	update.buttons = slices.Clone(buttons)
	cards.pending[roomID] = update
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
			if cards.lockWrite(ctx) != nil {
				return
			}
			cards.mu.Lock()
			current, exists := cards.pending[id]
			valid := exists && current.revision == update.revision && !cards.held[id]
			cards.mu.Unlock()
			if !valid {
				cards.unlockWrite()
				continue
			}
			var err error
			if update.business != "" {
				err = cards.updateCard(ctx, id, update.business, time.Now(), false, update.resurface)
			} else {
				data, _ := json.Marshal(Card(update.title, update.body, "blue", update.buttons...))
				err = cards.updateCard(ctx, id, string(data), time.Now(), false, update.resurface)
			}
			cards.mu.Lock()
			current = cards.pending[id]
			if err != nil {
				current.attempts++
				current.retry = time.Now().Add(RetryDelay(err, current.attempts))
				slog.Warn("Pinned card update failed", "room", id, "error", err)
			} else if current.revision == update.revision {
				current.dirty, current.resurface, current.attempts, current.retry = false, false, 0, time.Time{}
			}
			cards.pending[id] = current
			cards.mu.Unlock()
			cards.unlockWrite()
		}
	}
}

func (cards *Cards) save(ctx context.Context, room model.Room, receipt cardReceipt) error {
	return cards.Store.Write(ctx, func(transaction *store.Tx) error {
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
	return cards.UpdateCard(ctx, roomID, Card(title, body, "blue", buttons...), now)
}

func (cards *Cards) UpdateCard(ctx context.Context, roomID string, card map[string]any, now time.Time) error {
	data, err := json.Marshal(card)
	if err != nil {
		return err
	}
	if err := cards.lockWrite(ctx); err != nil {
		return err
	}
	defer cards.unlockWrite()
	return cards.updateCard(ctx, roomID, string(data), now, false, false)
}

func (cards *Cards) ResurfaceCard(ctx context.Context, roomID string, card map[string]any, now time.Time) error {
	data, err := json.Marshal(card)
	if err != nil {
		return err
	}
	if err := cards.lockWrite(ctx); err != nil {
		return err
	}
	defer cards.unlockWrite()
	cards.mu.Lock()
	delete(cards.pending, roomID)
	cards.mu.Unlock()
	return cards.updateCard(ctx, roomID, string(data), now, false, true)
}

func (cards *Cards) Hold(ctx context.Context, roomID string, held bool) error {
	if held {
		if err := cards.lockWrite(ctx); err != nil {
			return err
		}
		defer cards.unlockWrite()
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
	if err := cards.lockWrite(ctx); err != nil {
		return err
	}
	defer cards.unlockWrite()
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
	if err := cards.lockWrite(ctx); err != nil {
		return err
	}
	defer cards.unlockWrite()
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
	return cards.save(ctx, room, receipt)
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
	var receipt cardReceipt
	room, err := cards.Store.Room(ctx, roomID)
	if err != nil {
		return err
	}
	saved, err := cards.Store.Meta(ctx, "card:"+roomID)
	if err != nil {
		return err
	}
	if saved != "" {
		if err := json.Unmarshal([]byte(saved), &receipt); err != nil {
			return err
		}
	}
	digest := sha256.Sum256([]byte(business))
	hash := hex.EncodeToString(digest[:])
	card, err := TimestampedCard(business, now)
	if err != nil {
		return err
	}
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
			if err := cards.save(ctx, room, receipt); err != nil {
				return err
			}
		}
	}
	if rotate {
		if receipt.Candidate == "" {
			dedup := uuid.NewSHA1(uuid.NameSpaceOID, []byte("pin:"+roomID+":"+room.PinnedCardID)).String()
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
			if err := cards.save(ctx, room, receipt); err != nil {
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
		if err := cards.save(ctx, room, receipt); err != nil {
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
		if err := cards.save(ctx, room, receipt); err != nil {
			return err
		}
	}
	if receipt.Hash != hash {
		return cards.updateCard(ctx, roomID, business, now, false, false)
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
