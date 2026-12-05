package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/artifact"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/broker"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/console"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/feishu"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/reconciler"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
	"golang.org/x/sync/errgroup"
)

type Config struct {
	Root           string `json:"root"`
	AdminSocket    string `json:"admin_socket"`
	GuardianSocket string `json:"guardian_socket"`
	Listen         string `json:"listen"`
	HealthListen   string `json:"health_listen"`
	ConsoleListen  string `json:"console_listen"`
	ConsoleURL     string `json:"console_url"`
	ConsoleSecret  string `json:"console_secret"`
	CertFile       string `json:"cert_file"`
	KeyFile        string `json:"key_file"`
	AppID          string `json:"app_id"`
	AppSecret      string `json:"app_secret"`
	OwnerOpenID    string `json:"owner_open_id"`
	Offline        bool   `json:"offline"`
	Nodes          []struct {
		Name  string `json:"name"`
		Token string `json:"token"`
	} `json:"nodes"`
}

type Hub struct {
	Config       Config
	Store        *store.Store
	Broker       *broker.Broker
	Reconciler   *reconciler.Reconciler
	Feishu       *feishu.Adapter
	Cards        *feishu.Cards
	Artifacts    *artifact.ArtifactPublisher
	Started      time.Time
	lock         *os.File
	snapshotWake chan struct{}
}

func Open(ctx context.Context, config Config) (*Hub, error) {
	if config.Root == "" || config.OwnerOpenID == "" {
		return nil, errors.New("root and owner_open_id are required")
	}
	var bot *feishu.Bot
	var err error
	if !config.Offline {
		bot, err = feishu.NewBot(config.AppID, config.AppSecret)
		if err != nil {
			return nil, err
		}
	}
	if config.Listen == "" {
		config.Listen = "127.0.0.1:8787"
	}
	if config.HealthListen == "" {
		config.HealthListen = "127.0.0.1:8788"
	}
	if !loopback(config.HealthListen) || (!loopback(config.Listen) && (config.CertFile == "" || config.KeyFile == "")) {
		return nil, errors.New("health must be loopback; non-loopback broker requires TLS")
	}
	if config.AdminSocket == "" {
		config.AdminSocket = filepath.Join(config.Root, "admin.sock")
	}
	config.AdminSocket, err = filepath.Abs(config.AdminSocket)
	if err != nil {
		return nil, err
	}
	if config.GuardianSocket == "" {
		config.GuardianSocket = filepath.Join(config.Root, "guardian.sock")
	}
	if err := os.MkdirAll(config.Root, 0700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(config.Root, ".hub.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, errors.New("another Hub owns this database")
	}
	var configs []model.NodeConfig
	for _, node := range config.Nodes {
		configs = append(configs, model.NodeConfig{Name: node.Name, Token: node.Token})
	}
	transport, err := broker.New(configs)
	if err != nil {
		lock.Close()
		return nil, err
	}
	database, err := store.Open(ctx, filepath.Join(config.Root, "a2a.db"))
	if err != nil {
		lock.Close()
		return nil, err
	}
	control := reconciler.New(database, transport, config.OwnerOpenID)
	control.AdminSocket = config.AdminSocket
	adapter := feishu.New(database, bot, config.OwnerOpenID, control.Wake)
	hub := &Hub{Config: config, Store: database, Broker: transport, Reconciler: control,
		Feishu: adapter, Cards: feishu.NewCards(database, bot), Artifacts: &artifact.ArtifactPublisher{Root: config.Root},
		Started: time.Now(), lock: lock, snapshotWake: make(chan struct{}, 1)}
	database.Changed = func() { adapter.Notify(); hub.wakeSnapshots() }
	transport.Changed = func() { control.Wake(); hub.wakeSnapshots() }
	adapter.StateChanged = hub.wakeSnapshots
	return hub, nil
}

func (hub *Hub) wakeSnapshots() {
	select {
	case hub.snapshotWake <- struct{}{}:
	default:
	}
}

func loopback(address string) bool {
	host, _, err := net.SplitHostPort(address)
	return err == nil && net.ParseIP(host).IsLoopback()
}

func (hub *Hub) Close() error {
	hub.Broker.Close()
	return errors.Join(hub.Store.Close(), hub.lock.Close())
}

func (hub *Hub) Health(writer http.ResponseWriter, request *http.Request) {
	writer.Header().Set("Content-Type", "application/json")
	if err := hub.Store.ReadDB.PingContext(request.Context()); err != nil {
		writer.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(writer).Encode(map[string]string{"liveness": "failed"})
		return
	}
	_ = json.NewEncoder(writer).Encode(map[string]any{
		"liveness":  "ok",
		"readiness": map[string]any{"ws_connected": hub.Feishu.Connected(), "nodes": hub.Broker.States()},
		"pid":       os.Getpid(), "started_at": hub.Started.Format(time.RFC3339),
	})
}

func UnixClient(socket string) *http.Client {
	return &http.Client{Transport: &http.Transport{
		Proxy: nil, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socket)
		},
	}, Timeout: 4 * time.Minute}
}

func (hub *Hub) restart(ctx context.Context) error {
	request, err := http.NewRequestWithContext(ctx, "POST", "http://guardian/restart", nil)
	if err != nil {
		return err
	}
	client := UnixClient(hub.Config.GuardianSocket)
	request.Header.Set("X-A2A-Hub-PID", fmt.Sprint(os.Getpid()))
	defer client.CloseIdleConnections()
	client.Timeout = 3 * time.Second
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusAccepted {
		return fmt.Errorf("Guardian restart returned %d", response.StatusCode)
	}
	return nil
}

func (hub *Hub) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error { return hub.Reconciler.Run(ctx) })
	group.Go(func() error {
		defer hub.Broker.Close()
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-hub.Reconciler.RestartReady:
				if err := hub.restart(ctx); err != nil {
					slog.Warn("Guardian restart delivery failed", "error", err)
					timer := time.NewTimer(time.Second)
					select {
					case <-ctx.Done():
						timer.Stop()
						return nil
					case <-timer.C:
						hub.Reconciler.Wake()
					}
				}
			}
		}
	})
	brokerMux := http.NewServeMux()
	brokerMux.Handle("/node", hub.Broker)
	healthMux := http.NewServeMux()
	healthMux.HandleFunc("GET /healthz", hub.Health)
	adminMux := http.NewServeMux()
	adminMux.HandleFunc("GET /healthz", hub.Health)
	adminMux.HandleFunc("POST /ctl", hub.admin)
	if err := os.Remove(hub.Config.AdminSocket); err != nil && !errors.Is(err, os.ErrNotExist) {
		cancel()
		_ = group.Wait()
		return err
	}
	listeners := []struct {
		network, address string
		handler          http.Handler
		tls              bool
	}{
		{"unix", hub.Config.AdminSocket, adminMux, false},
		{"tcp", hub.Config.Listen, brokerMux, hub.Config.CertFile != ""},
		{"tcp", hub.Config.HealthListen, healthMux, false},
	}
	for _, spec := range listeners {
		listener, err := net.Listen(spec.network, spec.address)
		if err != nil {
			cancel()
			_ = group.Wait()
			return err
		}
		if spec.network == "unix" {
			if err := os.Chmod(spec.address, 0600); err != nil {
				listener.Close()
				cancel()
				_ = group.Wait()
				return err
			}
		}
		server := &http.Server{Handler: spec.handler, ReadHeaderTimeout: 5 * time.Second,
			BaseContext: func(net.Listener) context.Context { return ctx }}
		group.Go(func() error {
			go func() { <-ctx.Done(); _ = server.Close() }()
			var err error
			if spec.tls {
				err = server.ServeTLS(listener, hub.Config.CertFile, hub.Config.KeyFile)
			} else {
				err = server.Serve(listener)
			}
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return err
		})
	}
	if hub.Config.ConsoleListen != "" {
		view := console.New(console.Config{ReadDB: hub.Store.ReadDB, States: hub.Broker.States,
			Connected: hub.Feishu.Connected, Started: hub.Started, Secret: hub.Config.ConsoleSecret})
		group.Go(func() error {
			if err := view.Run(ctx, hub.Config.ConsoleListen); err != nil {
				slog.Warn("Console HTTP server stopped", "error", err)
			}
			return nil
		})
	}
	if !hub.Config.Offline {
		group.Go(func() error {
			return hub.reconnectWS(ctx, func(ctx context.Context) error {
				socket, err := hub.Feishu.WS(hub.Config.AppID, hub.Config.AppSecret)
				if err != nil {
					return err
				}
				return socket.Start(ctx)
			})
		})
		group.Go(func() error { hub.Feishu.Run(ctx); return nil })
		group.Go(func() error { hub.Cards.Run(ctx); return nil })
		group.Go(func() error { return hub.snapshots(ctx) })
	}
	return group.Wait()
}

func (hub *Hub) reconnectWS(ctx context.Context, connect func(context.Context) error) error {
	delay := time.Second
	for ctx.Err() == nil {
		started := time.Now()
		err := connect(ctx)
		hub.Feishu.ConnectionChanged(false)
		if ctx.Err() != nil || errors.Is(err, context.Canceled) {
			return nil
		}
		slog.Warn("Feishu WebSocket stopped; reconnecting", "error", err)
		if time.Since(started) >= time.Minute {
			delay = time.Second
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
		delay = min(delay*2, 30*time.Second)
	}
	return nil
}

func (hub *Hub) snapshots(ctx context.Context) error {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	hub.wakeSnapshots()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		case <-hub.snapshotWake:
		}
		rooms, err := hub.Store.Rooms(ctx)
		if err != nil {
			slog.Warn("Snapshot rooms read failed", "error", err)
			continue
		}
		turns, err := hub.Store.Turns(ctx, "WHERE phase IN ('Queued','Running')")
		if err != nil {
			slog.Warn("Snapshot turns read failed", "error", err)
			continue
		}
		nodes := hub.Broker.States()
		global := fmt.Sprintf("Hub PID %d | started %s | WS %t\n", os.Getpid(), feishu.FormatBeijingTime(hub.Started), hub.Feishu.Connected())
		for _, name := range []string{"boe-cn", "mac"} {
			if state, exists := nodes[name]; exists {
				global += fmt.Sprintf("%s: %s | since %s\n", name, state.State, feishu.FormatBeijingTime(state.StateChangedAt))
			}
		}
		var count, failures, fair, queue, reconnect, slow, httpErrors, timeouts int
		var peak float64
		err = hub.Store.ReadDB.QueryRowContext(ctx, `SELECT COALESCE(SUM(turns),0),COALESCE(SUM(errors),0),
COALESCE(SUM(fair_share),0),COALESCE(SUM(queue),0),COALESCE(SUM(reconnect),0),COALESCE(SUM(slow_wait_count),0),COALESCE(MAX(max_wait),0),
COALESCE(SUM(http),0),COALESCE(SUM(timeout),0)
FROM model_health WHERE hour>=?`, time.Now().Add(-24*time.Hour).Unix()/3600*3600).Scan(&count, &failures, &fair, &queue, &reconnect, &slow, &peak, &httpErrors, &timeouts)
		if err != nil {
			slog.Warn("Snapshot health read failed", "error", err)
			continue
		}
		health := "Model health: N/A\n"
		if count > 0 {
			health = fmt.Sprintf("Model health: turns %d | errors %d | HTTP errors %d | timeouts %d | fair-share %d | queue %d | reconnect %d | peak %.1fs | slow steps %d\n",
				count, failures, httpErrors, timeouts, fair, queue, reconnect, peak, slow)
		}
		for _, room := range rooms {
			if room.Status == "closed" {
				continue
			}
			title, body, color := "📋 任务看板 · "+room.Slug, room.Slug+": "+room.Status+"\n", "blue"
			hasWorkflow := false
			var buttons []feishu.Button
			if room.Kind == "concierge" {
				title, body = "🌐 A2A 全局控制台", global+health
				if hub.Config.ConsoleURL != "" {
					buttons = append(buttons, feishu.Button{Text: "🖥️ 打开实时控制台", URL: hub.Config.ConsoleURL})
				}
				for _, item := range rooms {
					if item.Status != "closed" {
						body += item.Slug + ": " + item.Status + "\n"
					}
				}
			} else {
				wf, err := hub.Store.Workflow(ctx, room.RoomID)
				if err != nil && !errors.Is(err, sql.ErrNoRows) {
					slog.Warn("Snapshot workflow read failed", "error", err)
					continue
				}
				if err == nil {
					hasWorkflow = true
					body = workflow.BoardSummary(wf) + "\n" + workflow.RenderBoard(room, wf, turns)
					color = workflow.BoardColor(room, wf)
				} else if room.Status == "paused" {
					color = "grey"
				}
			}
			for _, turn := range turns {
				if room.Kind == "concierge" || (!hasWorkflow && turn.RoomID == room.RoomID) {
					body += fmt.Sprintf("%s/%s: %s (%s) | %s\n", turn.RoomID, turn.RoleID, turn.Phase,
						turn.Reason, feishu.FormatBeijingTime(time.UnixMilli(turn.CreatedAt)))
				}
			}
			hub.Cards.RequestWithColor(room.RoomID, title, strings.TrimSpace(body), color, time.Now(), buttons...)
		}
	}
}
