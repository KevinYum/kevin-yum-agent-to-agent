package gptrouter

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const maxRequestBytes = 32 * 1024 * 1024

var errFirstByteTimeout = errors.New("GPT upstream first byte timeout")

type Server struct {
	config    Config
	control   *controller
	client    *http.Client
	transport *http.Transport
	server    *http.Server
	baseURL   string
	token     string
	cancel    context.CancelFunc
	closeOnce sync.Once
}

func New(config Config) (*Server, error) {
	config, err := config.normalized()
	if err != nil {
		return nil, err
	}
	var secret [32]byte
	if _, err := rand.Read(secret[:]); err != nil {
		return nil, errors.New("cannot create GPT router credential")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DisableCompression = true
	server := &Server{
		config: config, control: newController(config), token: hex.EncodeToString(secret[:]),
		transport: transport,
		client: &http.Client{Transport: transport, CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		}},
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		transport.CloseIdleConnections()
		return nil, errors.New("cannot bind GPT router loopback listener")
	}
	ctx, cancel := context.WithCancel(context.Background())
	server.cancel = cancel
	server.baseURL = "http://" + listener.Addr().String()
	server.server = &http.Server{Handler: server, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 64 * 1024,
		BaseContext: func(net.Listener) context.Context { return ctx }}
	go func() { _ = server.server.Serve(listener) }()
	return server, nil
}

func (server *Server) BaseURL(turnID string) string {
	return server.baseURL + "/t/" + url.PathEscape(turnID) + "/v1"
}

func (server *Server) Token() string {
	return server.token
}

func (server *Server) Status() RouterStatus {
	return server.control.snapshot()
}

func (server *Server) AssignTurn(turnID, roomID, roleID string, forceFerry bool, onFailover func()) TurnBinding {
	return server.control.assignTurn(turnID, roomID, roleID, forceFerry, onFailover)
}

func (server *Server) TakeFailover(turnID string) (bool, string) {
	return server.control.takeFailover(turnID)
}

func (server *Server) RoomCeilings() map[string]int {
	return server.control.roomCeilings()
}

func (server *Server) RestoreRoomCeiling(roomID string, ceiling int) {
	server.control.restoreRoomCeiling(roomID, ceiling)
}

func (server *Server) ReleaseTurn(turnID string) {
	server.control.releaseTurn(turnID)
}

func (server *Server) Close() error {
	var err error
	server.closeOnce.Do(func() {
		server.cancel()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err = server.server.Shutdown(ctx)
		if err != nil {
			_ = server.server.Close()
		}
		server.transport.CloseIdleConnections()
	})
	return err
}

func (server *Server) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if subtle.ConstantTimeCompare([]byte(request.Header.Get("Authorization")), []byte("Bearer "+server.token)) != 1 {
		http.Error(writer, "unauthorized", http.StatusUnauthorized)
		return
	}
	parts := strings.SplitN(strings.TrimPrefix(request.URL.EscapedPath(), "/"), "/", 4)
	if len(parts) != 4 || parts[0] != "t" || parts[1] == "" || parts[2] != "v1" || parts[3] == "" {
		http.NotFound(writer, request)
		return
	}
	turnID, err := url.PathUnescape(parts[1])
	if err != nil || strings.ContainsAny(turnID, "/\\\x00\r\n") {
		http.Error(writer, "invalid turn", http.StatusBadRequest)
		return
	}
	if request.Method != http.MethodPost {
		writer.Header().Set("Allow", http.MethodPost)
		http.Error(writer, "POST required", http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, maxRequestBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		status := http.StatusBadRequest
		if errors.As(err, &tooLarge) {
			status = http.StatusRequestEntityTooLarge
		}
		http.Error(writer, "invalid request body", status)
		return
	}
	var payload map[string]json.RawMessage
	if json.Unmarshal(body, &payload) != nil || payload == nil {
		http.Error(writer, "JSON object required", http.StatusBadRequest)
		return
	}
	if request.Context().Err() != nil {
		return
	}
	ticket := server.control.admitTurn(turnID, strings.HasSuffix(parts[3], "/compact"))
	if ticket.unknown {
		http.Error(writer, "GPT route is no longer active", http.StatusGone)
		return
	}
	if ticket.abortFailover {
		server.control.triggerFailover(turnID, ticket.reason)
		http.Error(writer, "GPT session handoff required", http.StatusServiceUnavailable)
		return
	}
	retry := server.attempt(writer, request, turnID, parts[3], payload, ticket)
	if retry && request.Context().Err() == nil {
		server.control.triggerFailover(turnID, "congestion")
		http.Error(writer, "GPT session handoff required", http.StatusServiceUnavailable)
	}
}

func (server *Server) attempt(writer http.ResponseWriter, incoming *http.Request, turnID, path string, payload map[string]json.RawMessage, ticket admission) (retry bool) {
	upstream := server.config.Fallback
	if ticket.primary {
		upstream = server.config.Primary
	}
	ok := false
	started := server.config.Now()
	var prelude time.Duration
	tags := MetricTags{Reason: ticket.reason}
	defer func() {
		now := server.config.Now()
		if total := now.Sub(started); ok && total > 300*time.Second {
			ok = false
			tags.Timeout = true
			slog.Warn("GPT upstream request exceeded slow limit threshold", "provider", upstream.Provider, "status", tags.StatusCode,
				"prelude_ms", prelude.Milliseconds(), "total_ms", total.Milliseconds())
		}
		server.control.finish(ticket, ok, tags)
		if server.config.OnMetric != nil {
			server.config.OnMetric(turnID, upstream.Provider, upstream.Model, ok, tags, now)
		}
	}()
	payload["model"], _ = json.Marshal(upstream.Model)
	body, _ := json.Marshal(payload)
	address := upstream.BaseURL + "/" + path
	if incoming.URL.RawQuery != "" {
		address += "?" + incoming.URL.RawQuery
	}
	ctx, cancel := context.WithCancelCause(incoming.Context())
	defer cancel(nil)
	expired := make(chan struct{})
	timer := time.AfterFunc(server.config.FirstByteTimeout, func() {
		cancel(errFirstByteTimeout)
		close(expired)
	})
	defer timer.Stop()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, address, bytes.NewReader(body))
	if err != nil {
		tags.Other = true
		return server.preStreamError(writer, incoming, ticket, http.StatusBadGateway)
	}
	for _, name := range []string{"Accept", "Content-Type", "User-Agent", "OpenAI-Beta", "Session_id", "Conversation_id", "Originator", "X-Codex-Turn-Metadata", "X-Codex-Beta-Features"} {
		if value := incoming.Header.Get(name); value != "" {
			request.Header.Set(name, value)
		}
	}
	for name, values := range upstream.Headers {
		request.Header[name] = append([]string(nil), values...)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept-Encoding", "identity")
	response, err := server.client.Do(request)
	if err != nil {
		tags.Cancelled = incoming.Context().Err() != nil
		tags.FirstByteTimeout = !tags.Cancelled && errors.Is(context.Cause(ctx), errFirstByteTimeout)
		tags.Timeout, tags.Other = tags.FirstByteTimeout, !tags.Cancelled && !tags.FirstByteTimeout
		return server.preStreamError(writer, incoming, ticket, http.StatusBadGateway)
	}
	defer response.Body.Close()
	tags.StatusCode = response.StatusCode
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		errorBody, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		tags.HTTP = true
		mergeTags(&tags, classifyErrorText(response.StatusCode, errorBody))
		slog.Warn("GPT upstream rejected request", "provider", upstream.Provider, "status", response.StatusCode,
			"retry_after", response.Header.Get("Retry-After"), "request_id", response.Header.Get("X-Request-Id"),
			"body_snippet", string(errorBody[:min(len(errorBody), 256)]))
		if ticket.primary && (response.StatusCode == 429 || response.StatusCode >= 500 || tags.FairShare) {
			return incoming.Context().Err() == nil
		}
		if value := response.Header.Get("Retry-After"); value != "" {
			writer.Header().Set("Retry-After", value)
		}
		summary := strings.TrimSpace(string(errorBody[:min(len(errorBody), 512)]))
		if summary == "" {
			summary = "GPT upstream rejected request"
		}
		http.Error(writer, summary, response.StatusCode)
		return false
	}
	isSSE := strings.Contains(strings.ToLower(response.Header.Get("Content-Type")), "text/event-stream")
	prefix, readErr := readPrelude(response.Body, isSSE)
	prelude = server.config.Now().Sub(started)
	if !timer.Stop() {
		<-expired
	}
	if ctx.Err() != nil || (readErr != nil && !errors.Is(readErr, io.EOF)) {
		tags.Cancelled = incoming.Context().Err() != nil
		tags.FirstByteTimeout = !tags.Cancelled && errors.Is(context.Cause(ctx), errFirstByteTimeout)
		tags.Timeout, tags.Other = tags.FirstByteTimeout, !tags.Cancelled && !tags.FirstByteTimeout
		return server.preStreamError(writer, incoming, ticket, http.StatusBadGateway)
	}
	stream := &streamDiagnostics{}
	if isSSE {
		stream.observe(prefix)
		mergeTags(&tags, stream.tags)
	} else if len(prefix) <= diagnosticLimit {
		detected, failed := diagnostic(prefix)
		mergeTags(&tags, detected)
		stream.failed = failed
	}
	if stream.failed {
		return server.preStreamError(writer, incoming, ticket, http.StatusBadGateway)
	}
	if len(prefix) == 0 && response.StatusCode != http.StatusNoContent {
		tags.Other = true
		return server.preStreamError(writer, incoming, ticket, http.StatusBadGateway)
	}
	copyResponseHeaders(writer.Header(), response.Header)
	writer.WriteHeader(response.StatusCode)
	flusher, _ := writer.(http.Flusher)
	terminalFlushed := false
	write := func(chunk []byte) bool {
		if len(chunk) == 0 {
			return true
		}
		if _, err := writer.Write(chunk); err != nil {
			ok = terminalFlushed && !stream.failed
			tags.Cancelled = !ok
			return false
		}
		if flusher != nil {
			flusher.Flush()
		}
		if isSSE && stream.terminal && !stream.failed {
			terminalFlushed = true
		}
		return true
	}
	if !write(prefix) {
		return false
	}
	buffer := make([]byte, 32*1024)
	for readErr == nil {
		var count int
		count, readErr = response.Body.Read(buffer)
		if isSSE {
			stream.observe(buffer[:count])
		}
		if !write(buffer[:count]) {
			return false
		}
	}
	if isSSE {
		stream.finish()
		mergeTags(&tags, stream.tags)
	}
	if incoming.Context().Err() != nil {
		ok = (terminalFlushed || (isSSE && stream.terminal)) && !stream.failed
		tags.Cancelled = !ok
		return false
	}
	if !errors.Is(readErr, io.EOF) || (isSSE && !stream.terminal && !stream.failed) {
		tags.Other = true
		panic(http.ErrAbortHandler)
	}
	ok = !stream.failed
	return false
}

func (server *Server) preStreamError(writer http.ResponseWriter, request *http.Request, ticket admission, status int) bool {
	if request.Context().Err() != nil {
		return false
	}
	if ticket.primary {
		return true
	}
	http.Error(writer, "GPT upstream unavailable", status)
	return false
}

func readPrelude(reader io.Reader, sse bool) ([]byte, error) {
	var prefix []byte
	buffer := make([]byte, 4096)
	for len(prefix) <= diagnosticLimit {
		count, err := reader.Read(buffer[:min(len(buffer), diagnosticLimit+1-len(prefix))])
		prefix = append(prefix, buffer[:count]...)
		if err != nil {
			return prefix, err
		}
		if sse && (bytes.Contains(prefix, []byte("\n\n")) || bytes.Contains(prefix, []byte("\r\n\r\n"))) {
			return prefix, nil
		}
	}
	return prefix, nil
}

func hopHeader(name string) bool {
	switch strings.ToLower(name) {
	case "connection", "proxy-connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
		"te", "trailer", "transfer-encoding", "upgrade":
		return true
	}
	return false
}

func copyResponseHeaders(target, source http.Header) {
	for _, name := range []string{"Content-Type", "Cache-Control", "Retry-After", "X-Request-Id", "OpenAI-Processing-Ms"} {
		if value := source.Get(name); value != "" {
			target.Set(name, value)
		}
	}
}
