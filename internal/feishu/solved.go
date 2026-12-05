package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strings"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

func completionEmoji(emoji string) bool {
	return emoji == "THUMBSUP" || emoji == "OK" || emoji == "DONE"
}

func (adapter *Adapter) HandleReaction(ctx context.Context, event *larkim.P2MessageReactionCreatedV1) error {
	if adapter.Store == nil || adapter.Owner == "" || event == nil || event.Event == nil {
		return nil
	}
	reaction := event.Event
	if value(reaction.OperatorType) != "user" || reaction.UserId == nil || value(reaction.UserId.OpenId) != adapter.Owner ||
		reaction.ReactionType == nil || !completionEmoji(value(reaction.ReactionType.EmojiType)) || value(reaction.MessageId) == "" {
		return nil
	}
	receipts, err := adapter.unsolvedReceipts(ctx)
	if err != nil {
		return err
	}
	for roomID, receipt := range receipts {
		if receipt.MessageID == value(reaction.MessageId) {
			return adapter.AcceptSolved(ctx, roomID, receipt.MessageID, "reaction")
		}
	}
	return nil
}

func (adapter *Adapter) unsolvedReceipts(ctx context.Context) (map[string]store.SolveState, error) {
	rows, err := adapter.Store.ReadDB.QueryContext(ctx, `SELECT meta.key,meta.value FROM meta
JOIN rooms ON meta.key='solve_state:'||rooms.room_id WHERE rooms.status!='closed' AND rooms.kind='task'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	receipts := make(map[string]store.SolveState)
	for rows.Next() {
		var key, raw string
		if err := rows.Scan(&key, &raw); err != nil {
			return nil, err
		}
		var state store.SolveState
		if err := json.Unmarshal([]byte(raw), &state); err != nil {
			return nil, err
		}
		if !state.Solved && state.OutboxID != "" && state.MessageID != "" {
			receipts[strings.TrimPrefix(key, "solve_state:")] = state
		}
	}
	return receipts, rows.Err()
}

func (adapter *Adapter) checkCompletionReaction(ctx context.Context, roomID, messageID string) error {
	if adapter.Owner == "" {
		return nil
	}
	page := ""
	for {
		var result struct {
			Items []struct {
				Operator struct {
					ID   string `json:"operator_id"`
					Type string `json:"operator_type"`
				} `json:"operator"`
				ReactionType struct {
					Emoji string `json:"emoji_type"`
				} `json:"reaction_type"`
			} `json:"items"`
			HasMore   bool   `json:"has_more"`
			PageToken string `json:"page_token"`
		}
		_, err := adapter.Bot.request(ctx, "GET", "/im/v1/messages/"+url.PathEscape(messageID)+"/reactions",
			url.Values{"user_id_type": {"open_id"}, "page_size": {"100"}, "page_token": {page}}, nil, &result)
		if err != nil {
			return err
		}
		for _, item := range result.Items {
			if item.Operator.Type == "user" && item.Operator.ID == adapter.Owner && completionEmoji(item.ReactionType.Emoji) {
				return adapter.AcceptSolved(ctx, roomID, messageID, "reaction")
			}
		}
		if !result.HasMore {
			return nil
		}
		if result.PageToken == "" || result.PageToken == page {
			return errors.New("completion reaction pagination did not advance")
		}
		page = result.PageToken
	}
}

func (adapter *Adapter) CatchupSolved(ctx context.Context) error {
	receipts, err := adapter.unsolvedReceipts(ctx)
	if err != nil {
		return err
	}
	var failures []error
	for roomID, receipt := range receipts {
		if err := adapter.checkCompletionReaction(ctx, roomID, receipt.MessageID); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}
