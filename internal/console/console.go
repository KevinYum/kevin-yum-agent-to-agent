package console

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

//go:embed index.html
var indexHTML string

const cookieName = "a2a_console"

const loginHTML = `<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>A2A · 只读控制台</title>
<style>body{color:#e2e8f0;background:#0b1220;font:16px system-ui;margin:15vh auto;padding:24px;max-width:360px}input,button{box-sizing:border-box;width:100%;padding:14px;margin:10px 0;border:1px solid #334155;border-radius:10px;font:inherit}input{background:#111c2e;color:#fff}button{background:#67e8c1;cursor:pointer}p{color:#94a3b8}</style>
<h1>A2A 控制台</h1><p>只读访问 · 请输入控制台口令</p><form action="/enter" method="get"><label for="code">访问口令</label><input id="code" type="password" name="code" autocomplete="current-password" required><button type="submit">打开实时控制台</button></form></html>`

type Config struct {
	Now          func() time.Time
	DisplayLimit int
	ReadDB       *sql.DB
	States       func() map[string]model.NodeStatus
	Connected    func() bool
	Started      time.Time
	Secret       string
}

type Console struct {
	config       Config
	cookie       string
	interval     time.Duration
	writeTimeout time.Duration
}

func New(config Config) *Console {
	if config.Now == nil {
		config.Now = time.Now
	}
	if config.DisplayLimit <= 0 {
		config.DisplayLimit = DefaultDisplayLimit
	}
	mac := hmac.New(sha256.New, []byte(config.Secret))
	mac.Write([]byte("a2a-console-cookie-v1"))
	return &Console{config: config, cookie: hex.EncodeToString(mac.Sum(nil)),
		interval: 2 * time.Second, writeTimeout: 5 * time.Second}
}

func equalSecret(provided, expected string) bool {
	providedHash, expectedHash := sha256.Sum256([]byte(provided)), sha256.Sum256([]byte(expected))
	return subtle.ConstantTimeCompare(providedHash[:], expectedHash[:]) == 1
}

func (console *Console) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	writer.Header().Set("Cache-Control", "no-store")
	writer.Header().Set("Referrer-Policy", "no-referrer")
	writer.Header().Set("X-Content-Type-Options", "nosniff")
	if request.Method != http.MethodGet {
		writer.Header().Set("Allow", http.MethodGet)
		http.Error(writer, "GET only", http.StatusMethodNotAllowed)
		return
	}
	if request.URL.Path == "/enter" {
		if console.config.Secret != "" {
			if !equalSecret(request.URL.Query().Get("code"), console.config.Secret) {
				http.Error(writer, "Invalid access code", http.StatusUnauthorized)
				return
			}
			http.SetCookie(writer, &http.Cookie{Name: cookieName, Value: console.cookie,
				Path: "/", HttpOnly: true, SameSite: http.SameSiteStrictMode, Secure: request.TLS != nil})
		}
		http.Redirect(writer, request, "/", http.StatusFound)
		return
	}
	if console.config.Secret != "" {
		cookie, err := request.Cookie(cookieName)
		if err != nil || !equalSecret(cookie.Value, console.cookie) {
			if request.URL.Path == "/" {
				writer.Header().Set("Content-Type", "text/html; charset=utf-8")
				fmt.Fprint(writer, loginHTML)
			} else {
				http.Error(writer, "Authentication required", http.StatusUnauthorized)
			}
			return
		}
	}
	switch request.URL.Path {
	case "/":
		writer.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(writer, indexHTML)
	case "/api/state":
		data, err := console.stateJSON(request.Context())
		if err != nil {
			http.Error(writer, "Snapshot unavailable", http.StatusServiceUnavailable)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		writer.Write(data)
	case "/events":
		console.events(writer, request)
	default:
		http.NotFound(writer, request)
	}
}

func (console *Console) stateJSON(ctx context.Context) ([]byte, error) {
	state, err := console.snapshot(ctx)
	if err != nil {
		return nil, err
	}
	return json.Marshal(state)
}

func (console *Console) events(writer http.ResponseWriter, request *http.Request) {
	controller := http.NewResponseController(writer)
	writer.Header().Set("Content-Type", "text/event-stream")
	writer.Header().Set("X-Accel-Buffering", "no")
	ctx := request.Context()
	ticker := time.NewTicker(console.interval)
	defer ticker.Stop()
	for {
		data, err := console.stateJSON(ctx)
		if err != nil || ctx.Err() != nil {
			return
		}
		if err := controller.SetWriteDeadline(time.Now().Add(console.writeTimeout)); err != nil {
			return
		}
		if _, err := fmt.Fprintf(writer, "retry: 2000\nevent: state\ndata: %s\n\n", data); err != nil {
			return
		}
		if err := controller.Flush(); err != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (console *Console) Run(ctx context.Context, address string) error {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: console, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 5 * time.Second, WriteTimeout: console.writeTimeout, IdleTimeout: time.Minute,
		BaseContext: func(net.Listener) context.Context { return ctx }}
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			server.Close()
		case <-done:
		}
	}()
	err = server.Serve(listener)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
