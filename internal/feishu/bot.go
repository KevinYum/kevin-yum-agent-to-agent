package feishu

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"

	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
)

type Bot struct {
	AppID      string
	Client     *lark.Client
	identityMu sync.Mutex
	openID     string
}

type APIError struct {
	Code       int
	Status     int
	Message    string
	RetryAfter time.Duration
}

func (failure *APIError) Error() string {
	return fmt.Sprintf("Feishu HTTP %d code %d: %s", failure.Status, failure.Code, failure.Message)
}

func (failure *APIError) Uneditable() bool {
	return failure.Code == 230011 || failure.Code == 230072 ||
		strings.Contains(strings.ToLower(failure.Message), "not editable") ||
		strings.Contains(strings.ToLower(failure.Message), "14 days")
}

func RetryDelay(err error, attempts int) time.Duration {
	delay := min(time.Second*time.Duration(1<<min(attempts+1, 8)), 5*time.Minute)
	var failure *APIError
	if errors.As(err, &failure) {
		delay = max(delay, failure.RetryAfter)
	}
	return delay
}

func NewBot(appID, secret string, options ...lark.ClientOptionFunc) (*Bot, error) {
	if strings.TrimSpace(appID) == "" || strings.TrimSpace(secret) == "" {
		return nil, errors.New("app ID and secret are required")
	}
	options = append([]lark.ClientOptionFunc{lark.WithHttpClient(&http.Client{Timeout: 15 * time.Second})}, options...)
	return &Bot{AppID: appID, Client: lark.NewClient(appID, secret, options...)}, nil
}

func (bot *Bot) request(ctx context.Context, method, path string, query url.Values, body, result any) ([]byte, error) {
	response, err := bot.Client.Do(ctx, &larkcore.ApiReq{
		HttpMethod: method, ApiPath: "/open-apis" + path, QueryParams: larkcore.QueryParams(query),
		Body: body, SupportedAccessTokenTypes: []larkcore.AccessTokenType{larkcore.AccessTokenTypeTenant},
	})
	if err != nil {
		return nil, err
	}
	var envelope struct {
		Code int             `json:"code"`
		Msg  string          `json:"msg"`
		Data json.RawMessage `json:"data"`
	}
	isJSON := strings.Contains(response.Header.Get("Content-Type"), "json")
	if isJSON {
		if err := json.Unmarshal(response.RawBody, &envelope); err != nil {
			return nil, err
		}
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 || envelope.Code != 0 {
		seconds, _ := strconv.Atoi(response.Header.Get("Retry-After"))
		delay := time.Duration(seconds) * time.Second
		if when, err := http.ParseTime(response.Header.Get("Retry-After")); err == nil {
			delay = max(delay, time.Until(when))
		}
		return nil, &APIError{Status: response.StatusCode, Code: envelope.Code, Message: envelope.Msg, RetryAfter: delay}
	}
	if result != nil {
		if len(envelope.Data) == 0 {
			return nil, errors.New("missing Feishu response data")
		}
		if err := json.Unmarshal(envelope.Data, result); err != nil {
			return nil, err
		}
	}
	return response.RawBody, nil
}

func (bot *Bot) send(ctx context.Context, chatID, dedup string, card any) (string, error) {
	content, err := json.Marshal(card)
	if err != nil {
		return "", err
	}
	var result struct {
		MessageID string `json:"message_id"`
	}
	_, err = bot.request(ctx, "POST", "/im/v1/messages", url.Values{"receive_id_type": {"chat_id"}},
		map[string]any{"receive_id": chatID, "msg_type": "interactive", "content": string(content), "uuid": dedup}, &result)
	if err == nil && result.MessageID == "" {
		err = errors.New("missing sent message ID")
	}
	return result.MessageID, err
}

func (bot *Bot) replyText(ctx context.Context, messageID, dedup, text string) (string, error) {
	content, err := json.Marshal(map[string]string{"text": text})
	if err != nil {
		return "", err
	}
	var result struct {
		MessageID string `json:"message_id"`
	}
	_, err = bot.request(ctx, "POST", "/im/v1/messages/"+url.PathEscape(messageID)+"/reply", nil,
		map[string]any{"msg_type": "text", "content": string(content), "uuid": dedup}, &result)
	if err == nil && result.MessageID == "" {
		err = errors.New("missing reply message ID")
	}
	return result.MessageID, err
}

func (bot *Bot) UploadImage(ctx context.Context, pngBytes []byte) (string, error) {
	var result struct {
		ImageKey string `json:"image_key"`
	}
	body := larkcore.NewFormdata().AddField("image_type", "message").AddFileWithName("image", "dag.png", bytes.NewReader(pngBytes))
	_, err := bot.request(ctx, "POST", "/im/v1/images", nil, body, &result)
	if err == nil && result.ImageKey == "" {
		err = errors.New("missing image key")
	}
	return result.ImageKey, err
}

func (bot *Bot) identity(ctx context.Context) (string, error) {
	bot.identityMu.Lock()
	defer bot.identityMu.Unlock()
	if bot.openID != "" {
		return bot.openID, nil
	}
	data, err := bot.request(ctx, "GET", "/bot/v3/info", nil, nil, nil)
	if err != nil {
		return "", err
	}
	var response struct {
		Bot struct {
			OpenID string `json:"open_id"`
		} `json:"bot"`
	}
	if err := json.Unmarshal(data, &response); err != nil {
		return "", err
	}
	if response.Bot.OpenID == "" {
		return "", errors.New("missing bot open_id")
	}
	bot.openID = response.Bot.OpenID
	return bot.openID, nil
}

func (bot *Bot) CreateChat(ctx context.Context, name, owner, dedup string) (string, error) {
	var result struct {
		ChatID string `json:"chat_id"`
	}
	_, err := bot.request(ctx, "POST", "/im/v1/chats",
		url.Values{"user_id_type": {"open_id"}, "set_bot_manager": {"true"}, "uuid": {dedup}},
		map[string]any{"name": name, "owner_id": owner, "user_id_list": []string{owner}, "chat_type": "private"}, &result)
	if err == nil && result.ChatID == "" {
		err = errors.New("missing created chat ID")
	}
	return result.ChatID, err
}

type Button struct {
	Text string `json:"text"`
	URL  string `json:"url"`
}

var beijingZone = time.FixedZone("CST", 8*3600)

// FormatBeijingTime formats a timestamp in Beijing Time (UTC+8).
func FormatBeijingTime(at time.Time) string {
	return at.In(beijingZone).Format("2006-01-02 15:04:05") + " 北京时间"
}

func Card(title, text, color string, buttons ...Button) map[string]any {
	return CardWithImage(title, text, color, "", buttons...)
}

func CardWithImage(title, text, color, imgKey string, buttons ...Button) map[string]any {
	return replyTableCard(title, text, color, imgKey, buttons...)
}

// plainCard preserves the pinned board's independent rendering and size policy.
func plainCard(title, text, color string, buttons ...Button) map[string]any {
	return cardWithElements(title, text, color, "", []any{markdownElement(text)}, buttons...)
}

func cardWithElements(title, text, color, imgKey string, elements []any, buttons ...Button) map[string]any {
	if imgKey != "" {
		elements = append([]any{map[string]any{"tag": "img", "img_key": imgKey, "mode": "fit_horizontal", "preview": true}}, elements...)
	}
	for _, button := range buttons {
		elements = append(elements, map[string]any{
			"tag": "button", "type": "primary",
			"text": map[string]string{"tag": "plain_text", "content": button.Text},
			"behaviors": []any{map[string]string{"type": "open_url", "default_url": button.URL,
				"pc_url": button.URL, "ios_url": button.URL, "android_url": button.URL}},
		})
	}
	return map[string]any{
		"schema": "2.0",
		"config": map[string]any{"update_multi": true, "summary": map[string]string{"content": CardSummary(title, text)}},
		"header": map[string]any{"title": map[string]string{"tag": "plain_text", "content": title}, "template": color},
		"body":   map[string]any{"elements": elements},
	}
}

var mentions = regexp.MustCompile(`(?s)<at\b[^>]*>.*?</at>`)
var markdownLinks = regexp.MustCompile(`!?\[([^\]]*)\]\([^)]*\)`)
var markdownSyntax = strings.NewReplacer("**", "", "*", "", "`", "", "#", "", "_", "", "~~", "", ">", "")

func summaryText(value string) string {
	value = mentions.ReplaceAllString(value, "")
	value = markdownLinks.ReplaceAllString(value, "$1")
	return strings.Join(strings.Fields(markdownSyntax.Replace(value)), " ")
}

func CardSummary(title, text string) string {
	summary := summaryText(title) + "：" + summaryText(text)
	if len([]rune(summary)) > 60 {
		return workflow.Truncate(summary, 59) + "…"
	}
	return summary
}
