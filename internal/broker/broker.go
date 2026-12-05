package broker

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

var ErrNotReady = errors.New("node is NotReady")

const (
	PingInterval = 10 * time.Second
	LeaseTimeout = 30 * time.Second
)

type peer struct {
	connection *websocket.Conn
	status     model.NodeStatus
}

func (current *peer) setState(state model.Readiness) {
	if current.status.State != state {
		current.status.State = state
		current.status.StateChangedAt = time.Now()
	}
}

type Broker struct {
	mu      sync.Mutex
	configs map[string]model.NodeConfig
	peers   map[string]*peer
	Handle  func(context.Context, string, model.Envelope) error
	Changed func()
	Timeout time.Duration
}

func New(configs []model.NodeConfig) (*Broker, error) {
	broker := &Broker{configs: make(map[string]model.NodeConfig), peers: make(map[string]*peer), Timeout: LeaseTimeout}
	tokens := make(map[string]bool)
	for _, config := range configs {
		if (config.Name != "mac" && config.Name != "boe-cn") || config.Token == "" || tokens[config.Token] {
			return nil, errors.New("nodes require distinct nonempty bearer tokens and names mac or boe-cn")
		}
		if _, exists := broker.configs[config.Name]; exists {
			return nil, errors.New("duplicate node")
		}
		tokens[config.Token] = true
		broker.configs[config.Name] = config
	}
	return broker, nil
}

func (broker *Broker) notify() {
	if broker.Changed != nil {
		broker.Changed()
	}
}

func (broker *Broker) Status(name string) model.NodeStatus {
	broker.mu.Lock()
	defer broker.mu.Unlock()
	if current := broker.peers[name]; current != nil {
		if time.Since(current.status.LastLeaseMono) >= broker.Timeout {
			current.setState(model.NotReady)
		}
		status := current.status
		status.Caps = slices.Clone(status.Caps)
		return status
	}
	return model.NodeStatus{State: model.NotReady}
}

func (broker *Broker) States() map[string]model.NodeStatus {
	states := make(map[string]model.NodeStatus)
	for name := range broker.configs {
		states[name] = broker.Status(name)
	}
	return states
}

func (broker *Broker) Send(ctx context.Context, name string, envelope model.Envelope) error {
	broker.mu.Lock()
	current := broker.peers[name]
	ready := current != nil && current.status.State == model.Ready && time.Since(current.status.LastLeaseMono) < broker.Timeout
	broker.mu.Unlock()
	if !ready {
		return fmt.Errorf("%s: %w", name, ErrNotReady)
	}
	return broker.write(ctx, current, envelope)
}

func (broker *Broker) write(ctx context.Context, current *peer, envelope model.Envelope) error {
	ctx, cancel := context.WithTimeout(ctx, broker.Timeout)
	defer cancel()
	return wsjson.Write(ctx, current.connection, envelope)
}

func (broker *Broker) Start(ctx context.Context, start model.Start) error {
	return broker.Send(ctx, start.Agent.Node, model.Wrap(model.StartTurn, start.TurnID, start.SessionEpoch, start))
}

func (broker *Broker) Cancel(ctx context.Context, node, turnID string, epoch int64) error {
	return broker.Send(ctx, node, model.Wrap(model.CancelTurn, turnID, epoch, nil))
}

func (broker *Broker) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	name := request.URL.Query().Get("node")
	config, exists := broker.configs[name]
	if !exists || subtle.ConstantTimeCompare([]byte(request.Header.Get("Authorization")), []byte("Bearer "+config.Token)) != 1 {
		http.Error(writer, "unauthorized", http.StatusUnauthorized)
		return
	}
	connection, err := websocket.Accept(writer, request, nil)
	if err != nil {
		return
	}
	connection.SetReadLimit(16 * 1024 * 1024)
	defer connection.CloseNow()
	current := &peer{connection: connection, status: model.NodeStatus{State: model.NotReady}}
	read := func() (model.Envelope, error) {
		ctx, cancel := context.WithTimeout(request.Context(), broker.Timeout)
		defer cancel()
		var envelope model.Envelope
		err := wsjson.Read(ctx, connection, &envelope)
		return envelope, err
	}
	hello, err := read()
	if err != nil || hello.Type != model.Hello {
		return
	}
	var inventory model.NodeHello
	if json.Unmarshal(hello.Payload, &inventory) != nil {
		return
	}
	broker.mu.Lock()
	old := broker.peers[name]
	if old != nil {
		current.status = old.status
		current.setState(model.NotReady)
	}
	current.status.Caps = slices.Clone(inventory.Caps)
	current.status.RunEpoch = inventory.RunEpoch
	broker.peers[name] = current
	broker.mu.Unlock()
	if old != nil {
		old.connection.CloseNow()
	}
	defer func() {
		broker.mu.Lock()
		if broker.peers[name] == current {
			current.setState(model.NotReady)
		}
		broker.mu.Unlock()
		broker.notify()
	}()
	if broker.Handle == nil || broker.Handle(request.Context(), name, hello) != nil {
		return
	}
	broker.mu.Lock()
	current.status.LastLeaseMono = time.Now()
	current.setState(model.Ready)
	broker.mu.Unlock()
	broker.notify()
	for _, result := range inventory.Results {
		if err := broker.write(request.Context(), current, model.Wrap(model.ResultAck, result.TurnID, result.SessionEpoch, nil)); err != nil {
			return
		}
	}
	if slices.Contains(inventory.Caps, model.HealthRequestV1) {
		if err := broker.write(request.Context(), current, model.Wrap(model.Pong, "", 0,
			model.NodeHello{Caps: []string{model.HealthRequestV1}})); err != nil {
			return
		}
	}
	for {
		envelope, err := read()
		if err != nil {
			return
		}
		broker.mu.Lock()
		if broker.peers[name] != current {
			broker.mu.Unlock()
			return
		}
		current.status.LastLeaseMono = time.Now()
		broker.mu.Unlock()
		switch envelope.Type {
		case model.Ping:
			err = broker.write(request.Context(), current, model.Wrap(model.Pong, "", 0, nil))
		case model.Accepted:
			err = broker.Handle(request.Context(), name, envelope)
		case model.TurnResult:
			err = broker.Handle(request.Context(), name, envelope)
			if err == nil {
				err = broker.write(request.Context(), current, model.Wrap(model.ResultAck, envelope.TurnID, envelope.SessionEpoch, nil))
			}
		case model.HealthReport:
			var snapshots []model.RequestMetricSnapshot
			err = json.Unmarshal(envelope.Payload, &snapshots)
			if err == nil && (len(snapshots) > 256 || inventory.RunEpoch == "" || !slices.Contains(inventory.Caps, model.HealthRequestV1)) {
				err = errors.New("invalid health report capability or batch size")
			}
			if err == nil {
				for _, snapshot := range snapshots {
					if snapshot.Node != name || snapshot.RunEpoch != inventory.RunEpoch {
						err = errors.New("health report identity mismatch")
						break
					}
				}
			}
			if err == nil {
				err = broker.Handle(request.Context(), name, envelope)
			}
			if err == nil {
				err = broker.write(request.Context(), current, model.Wrap(model.HealthAck, "", 0, envelope.ID))
			}
		default:
			err = errors.New("unexpected node message")
		}
		if err != nil {
			return
		}
	}
}

func (broker *Broker) Disconnect(name string) {
	broker.mu.Lock()
	current := broker.peers[name]
	if current != nil {
		current.setState(model.NotReady)
	}
	broker.mu.Unlock()
	if current != nil {
		current.connection.CloseNow()
	}
	broker.notify()
}

func (broker *Broker) Close() {
	for name := range broker.configs {
		broker.Disconnect(name)
	}
}
