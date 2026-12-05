package node

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/broker"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/gptrouter"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/runner"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/version"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/google/uuid"
)

type RunRecord struct {
	SessionUpdates []model.SessionUpdate `json:"session_updates,omitempty"`
	TurnID         string                `json:"turn_id"`
	SessionEpoch   int64                 `json:"session_epoch"`
	PID            int                   `json:"pid"`
	PGID           int                   `json:"pgid"`
	StartTime      string                `json:"start_time"`
	State          string                `json:"state"`
}

type Node struct {
	CodexConfigPath string
	routerMu        sync.Mutex
	routerChecked   bool
	routerClosed    bool
	router          *gptrouter.Server
	roomCeilings    map[string]int
	BinDir          string
	GuardianSocket  string
	ReadyFile       string
	upgrade         upgradeState
	upgradeBusy     bool
	connected       bool
	upgradeWorkers  sync.WaitGroup
	Name            string
	RunEpoch        string
	HubURL          string
	Token           string
	Directory       string
	Client          *http.Client
	Runner          runner.Runner
	Reconnect       time.Duration
	PingEvery       time.Duration
	ReadTimeout     time.Duration
	mu              sync.Mutex
	records         map[string]RunRecord
	results         map[string]model.Result
	running         map[string]context.CancelFunc
	notify          chan struct{}
	failures        chan error
	workers         sync.WaitGroup
	health          healthBuffer
	reconnectLog    reconnectLog
}

func Open(name, directory string) (*Node, error) {
	if name != "mac" && name != "boe-cn" {
		return nil, errors.New("invalid node name")
	}
	if err := os.MkdirAll(filepath.Join(directory, "outbox"), 0700); err != nil {
		return nil, err
	}
	client, _ := HTTPClient("")
	node := &Node{Name: name, RunEpoch: uuid.NewString(), Directory: directory, Client: client, Reconnect: time.Second,
		PingEvery: broker.PingInterval, ReadTimeout: broker.LeaseTimeout,
		records: make(map[string]RunRecord), results: make(map[string]model.Result),
		running: make(map[string]context.CancelFunc), notify: make(chan struct{}, 1), failures: make(chan error, 1)}
	if err := node.recover(); err != nil {
		return nil, err
	}
	if err := node.recoverUpgrade(); err != nil {
		return nil, err
	}
	return node, nil
}

func (node *Node) appendRecord(record RunRecord) error {
	file, err := os.OpenFile(filepath.Join(node.Directory, "runs.jsonl"), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0600)
	if err != nil {
		return err
	}
	defer file.Close()
	if err = json.NewEncoder(file).Encode(record); err == nil {
		err = file.Sync()
	}
	if err == nil {
		err = syncDir(node.Directory)
	}
	if err == nil {
		node.records[record.TurnID] = record
	}
	return err
}

func (node *Node) resultPath(turnID string) string {
	digest := sha256.Sum256([]byte(turnID))
	return filepath.Join(node.Directory, "outbox", hex.EncodeToString(digest[:])+".json")
}

func syncDir(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

func (node *Node) saveResult(result model.Result) error {
	path := node.resultPath(result.TurnID)
	file, err := os.CreateTemp(filepath.Dir(path), ".result-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if err = json.NewEncoder(file).Encode(result); err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(file.Name(), path); err != nil {
		return err
	}
	if err = syncDir(filepath.Dir(path)); err != nil {
		return err
	}
	node.results[result.TurnID] = result
	record := node.records[result.TurnID]
	record.TurnID, record.SessionEpoch, record.State = result.TurnID, result.SessionEpoch, "completed"
	return node.appendRecord(record)
}

func CleanupOrphan(record RunRecord) bool {
	if record.PID <= 1 || record.PGID != record.PID || record.StartTime == "" {
		return false
	}
	pgid, started, err := ProcessIdentity(record.PID)
	if err != nil || pgid != record.PGID || started != record.StartTime {
		return false
	}
	runner.StopGroup(pgid, 50*time.Millisecond)
	return true
}

func (node *Node) recover() error {
	file, err := os.OpenFile(filepath.Join(node.Directory, "runs.jsonl"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	reader := bufio.NewReader(file)
	var validBytes int64
	for {
		line, readErr := reader.ReadBytes('\n')
		if errors.Is(readErr, io.EOF) {
			if len(line) > 0 {
				if err = file.Truncate(validBytes); err == nil {
					err = file.Sync()
				}
			}
			break
		}
		if readErr != nil {
			err = readErr
			break
		}
		var record RunRecord
		if err = json.Unmarshal(line, &record); err != nil {
			file.Close()
			return fmt.Errorf("corrupt runs journal: %w", err)
		}
		node.records[record.TurnID] = record
		validBytes += int64(len(line))
	}
	file.Close()
	if err != nil {
		return err
	}
	entries, err := os.ReadDir(filepath.Join(node.Directory, "outbox"))
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(node.Directory, "outbox", entry.Name()))
		if err != nil {
			return err
		}
		var result model.Result
		if err = json.Unmarshal(data, &result); err != nil {
			return err
		}
		node.results[result.TurnID] = result
	}
	for turnID, record := range node.records {
		if record.State == "acked" {
			if err := os.Remove(node.resultPath(turnID)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			delete(node.results, turnID)
			continue
		}
		if _, completed := node.results[turnID]; completed {
			continue
		}
		CleanupOrphan(record)
		result := model.Result{TurnID: turnID, SessionEpoch: record.SessionEpoch, Phase: model.Interrupted,
			Reason: "node_crashed", InputEvidence: "Unknown", StepIndex: -1, SessionUpdates: record.SessionUpdates}
		for _, update := range record.SessionUpdates {
			if update.ID != "" && !update.Clear {
				result.SessionID = update.ID
			}
		}
		result.Health.Interrupted = true
		if err := node.saveResult(result); err != nil {
			return err
		}
	}
	return nil
}

func (node *Node) wake() {
	select {
	case node.notify <- struct{}{}:
	default:
	}
}

func (node *Node) fail(err error) {
	select {
	case node.failures <- err:
	default:
	}
}

func (node *Node) Inventory() model.NodeHello {
	routerAvailable := node.gptRouter() != nil
	node.mu.Lock()
	defer node.mu.Unlock()
	inventory := model.NodeHello{RunEpoch: node.RunEpoch, Caps: []string{model.HealthRequestV1},
		RunningTurns: []model.RunningTurn{}, Results: []model.Result{}}
	identity := version.Info()
	inventory.Version, inventory.Commit, inventory.OS, inventory.Arch = identity.Version, identity.Commit, identity.OS, identity.Arch
	inventory.Draining = node.drainingLocked()
	inventory.TargetVersion, inventory.LastUpgradeErr = node.upgrade.Request.Version, node.upgrade.Error
	if node.upgrade.Phase == "candidate" {
		inventory.TargetVersion = ""
	}
	inventory.UpgradeOperationID = node.upgrade.Request.OperationID
	if routerAvailable {
		inventory.Caps = append(inventory.Caps, model.GPTRouterV1, model.CodexSessionPoolV1)
	}
	if node.BinDir != "" {
		inventory.Caps = append(inventory.Caps, model.UpgradeV1)
	}
	for turnID := range node.running {
		inventory.RunningTurns = append(inventory.RunningTurns, model.RunningTurn{TurnID: turnID, SessionEpoch: node.records[turnID].SessionEpoch})
	}
	for _, result := range node.results {
		inventory.Results = append(inventory.Results, result)
	}
	return inventory
}

func (node *Node) Start(ctx context.Context, start model.Start) error {
	start.RouterBaseURL, start.RouterToken = "", ""
	node.mu.Lock()
	defer node.mu.Unlock()
	if start.Agent.Node != node.Name || start.TurnID == "" || start.SessionEpoch != start.Agent.SessionEpoch {
		return errors.New("invalid turn assignment")
	}
	if record, exists := node.records[start.TurnID]; exists {
		if record.SessionEpoch != start.SessionEpoch {
			return errors.New("turn epoch mismatch")
		}
		node.wake()
		return nil
	}
	if node.drainingLocked() {
		return ErrDraining
	}
	record := RunRecord{TurnID: start.TurnID, SessionEpoch: start.SessionEpoch, State: "accepted"}
	if err := node.appendRecord(record); err != nil {
		return err
	}
	runContext, cancel := context.WithCancel(ctx)
	node.running[start.TurnID] = cancel
	node.workers.Add(1)
	go func() {
		defer node.workers.Done()
		defer cancel()
		executor := node.Runner
		onHealth := executor.OnHealth
		executor.OnHealth = func(snapshots []model.RequestMetricSnapshot) {
			node.health.add(snapshots, node.Name, node.RunEpoch)
			node.wake()
			if onHealth != nil {
				onHealth(snapshots)
			}
		}
		onPID := func(pid, pgid int) error {
			actualGroup, started, err := ProcessIdentity(pid)
			if err != nil {
				return err
			}
			if actualGroup != pgid {
				return errors.New("process group mismatch")
			}
			node.mu.Lock()
			defer node.mu.Unlock()
			record := node.records[start.TurnID]
			record.PID, record.PGID, record.StartTime, record.State = pid, pgid, started, "running"
			return node.appendRecord(record)
		}
		var router *gptrouter.Server
		if start.Agent.Runner == "codex" && (start.Agent.Provider == "" || start.Agent.Provider == "auto") {
			router = node.gptRouter()
		}
		var result model.Result
		if router != nil {
			result = node.runRoutedCodex(runContext, start, executor, router, onPID)
		} else {
			if start.Guide != "" {
				start.Prompt = start.Guide + "\n\n" + start.Prompt
			}
			result = executor.Run(runContext, start, onPID)
		}
		node.mu.Lock()
		err := node.saveResult(result)
		delete(node.running, start.TurnID)
		node.mu.Unlock()
		if err != nil {
			node.fail(err)
		}
		node.wake()
	}()
	return nil
}

func (node *Node) Cancel(turnID string, epoch int64) error {
	node.mu.Lock()
	defer node.mu.Unlock()
	if record, exists := node.records[turnID]; exists && record.SessionEpoch != epoch {
		return errors.New("cancel epoch mismatch")
	}
	if cancel := node.running[turnID]; cancel != nil {
		cancel()
	} else if _, exists := node.records[turnID]; !exists {
		result := model.Result{TurnID: turnID, SessionEpoch: epoch, Phase: model.Interrupted,
			Reason: "cancelled_before_start", InputEvidence: "Exact", StepIndex: -1}
		result.Health.Interrupted = true
		if err := node.saveResult(result); err != nil {
			return err
		}
	}
	node.wake()
	return nil
}

func (node *Node) Ack(turnID string, epoch int64) error {
	node.mu.Lock()
	defer node.mu.Unlock()
	result, exists := node.results[turnID]
	if !exists {
		return nil
	}
	if result.SessionEpoch != epoch {
		return errors.New("result ack epoch mismatch")
	}
	record := node.records[turnID]
	record.State = "acked"
	if err := node.appendRecord(record); err != nil {
		return err
	}
	if err := os.Remove(node.resultPath(turnID)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := syncDir(filepath.Dir(node.resultPath(turnID))); err != nil {
		return err
	}
	delete(node.results, turnID)
	return nil
}

func (node *Node) Shutdown() {
	node.mu.Lock()
	for _, cancel := range node.running {
		cancel()
	}
	node.mu.Unlock()
	node.workers.Wait()
	node.closeRouter()
}

func (node *Node) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer func() { cancel(); node.Shutdown(); node.upgradeWorkers.Wait() }()
	address, err := url.Parse(node.HubURL)
	if err != nil || (address.Scheme != "ws" && address.Scheme != "wss") || address.Host == "" || node.Token == "" {
		return errors.New("hub URL and bearer token are required")
	}
	query := address.Query()
	query.Set("node", node.Name)
	address.RawQuery = query.Encode()
	node.resumeUpgrade(ctx)
	for {
		select {
		case err := <-node.failures:
			return err
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if err := node.connect(ctx, address.String()); err != nil && ctx.Err() == nil {
			node.reconnectLog.failed(time.Now(), node.Name, err)
		}
		timer := time.NewTimer(node.Reconnect)
		select {
		case err := <-node.failures:
			timer.Stop()
			return err
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (node *Node) connect(root context.Context, address string) error {
	dialContext, cancelDial := context.WithTimeout(root, node.ReadTimeout)
	connection, response, err := websocket.Dial(dialContext, address, &websocket.DialOptions{
		HTTPClient: node.Client, HTTPHeader: http.Header{"Authorization": []string{"Bearer " + node.Token}},
	})
	cancelDial()
	if err != nil {
		if response != nil && response.Body != nil {
			response.Body.Close()
		}
		return err
	}
	defer connection.CloseNow()
	defer func() {
		if err := node.setConnected(false); err != nil {
			node.fail(err)
		}
	}()
	connection.SetReadLimit(16 * 1024 * 1024)
	ctx, cancel := context.WithCancel(root)
	defer cancel()
	write := func(envelope model.Envelope) error {
		writeContext, done := context.WithTimeout(ctx, node.ReadTimeout)
		defer done()
		return wsjson.Write(writeContext, connection, envelope)
	}
	if err := write(model.Wrap(model.Hello, "", 0, node.Inventory())); err != nil {
		return err
	}
	messages := make(chan model.Envelope)
	readErrors := make(chan error, 1)
	go func() {
		for {
			readContext, done := context.WithTimeout(ctx, node.ReadTimeout)
			var envelope model.Envelope
			err := wsjson.Read(readContext, connection, &envelope)
			done()
			if err != nil {
				readErrors <- err
				return
			}
			select {
			case messages <- envelope:
			case <-ctx.Done():
				return
			}
		}
	}()
	ticker := time.NewTicker(node.PingEvery)
	defer ticker.Stop()
	node.health.pending(time.Now(), true)
	healthSupported := false
	upgradeSupported := false
	lastUpgradeReport := ""
	var inflight model.Envelope
	var batch []model.RequestMetricSnapshot
	var sentAt time.Time
	sendHealth := func() error {
		if !healthSupported {
			return nil
		}
		if inflight.ID == "" {
			batch = node.health.pending(time.Now(), false)
			if len(batch) == 0 {
				return nil
			}
			inflight = model.Wrap(model.HealthReport, "", 0, batch)
		} else if time.Since(sentAt) < node.ReadTimeout {
			return nil
		}
		sentAt = time.Now()
		return write(inflight)
	}
	node.wake()
	sendUpgrade := func() error {
		if !upgradeSupported {
			return nil
		}
		report := node.upgradeReport()
		if report.OperationID == "" || report.Phase == "" {
			return nil
		}
		data, _ := json.Marshal(report)
		if string(data) != lastUpgradeReport {
			if err := write(model.Wrap(model.UpgradeStatus, "", 0, report)); err != nil {
				return err
			}
			lastUpgradeReport = string(data)
		}
		if report.Phase == "restarting" {
			return node.restart(ctx)
		}
		return nil
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-node.failures:
			node.fail(err)
			return err
		case err := <-readErrors:
			return err
		case <-ticker.C:
			if err := sendUpgrade(); err != nil {
				return err
			}
			if err := write(model.Wrap(model.Ping, "", 0, nil)); err != nil {
				return err
			}
			if err := sendHealth(); err != nil {
				return err
			}
		case <-node.notify:
			if err := sendUpgrade(); err != nil {
				return err
			}
			if err := sendHealth(); err != nil {
				return err
			}
			for _, result := range node.Inventory().Results {
				if err := write(model.Wrap(model.TurnResult, result.TurnID, result.SessionEpoch, result)); err != nil {
					return err
				}
			}
		case envelope := <-messages:
			switch envelope.Type {
			case model.UpgradeNode:
				if !upgradeSupported {
					continue
				}
				var request model.UpgradeRequest
				if err := json.Unmarshal(envelope.Payload, &request); err != nil {
					return err
				}
				node.beginUpgrade(root, request)
			case model.StartTurn:
				var start model.Start
				if err := json.Unmarshal(envelope.Payload, &start); err != nil {
					return err
				}
				if start.TurnID != envelope.TurnID || start.SessionEpoch != envelope.SessionEpoch {
					return errors.New("start envelope mismatch")
				}
				if err := node.Start(root, start); err != nil {
					if errors.Is(err, ErrDraining) {
						if err := write(model.Wrap(model.Accepted, start.TurnID, start.SessionEpoch, map[string]bool{"deferred": true})); err != nil {
							return err
						}
						continue
					}
					return err
				}
				if err := write(model.Wrap(model.Accepted, start.TurnID, start.SessionEpoch, nil)); err != nil {
					return err
				}
			case model.CancelTurn:
				if err := node.Cancel(envelope.TurnID, envelope.SessionEpoch); err != nil {
					return err
				}
			case model.ResultAck:
				if err := node.Ack(envelope.TurnID, envelope.SessionEpoch); err != nil {
					return err
				}
			case model.HealthAck:
				var id string
				if json.Unmarshal(envelope.Payload, &id) == nil && id == inflight.ID && id != "" {
					node.health.ack(batch)
					inflight = model.Envelope{}
					if err := sendHealth(); err != nil {
						return err
					}
				}
			case model.Pong:
				if err := node.setConnected(true); err != nil {
					node.fail(err)
					return err
				}
				node.reconnectLog.recovered(node.Name)
				var capabilities model.NodeHello
				if json.Unmarshal(envelope.Payload, &capabilities) == nil {
					upgradeSupported = upgradeSupported || (node.BinDir != "" && slices.Contains(capabilities.Caps, model.UpgradeV1))
					healthSupported = healthSupported || slices.Contains(capabilities.Caps, model.HealthRequestV1)
					if err := sendUpgrade(); err != nil {
						return err
					}
					if err := sendHealth(); err != nil {
						return err
					}
				}
			default:
				// Optional messages from a newer Hub must not break older peers.
			}
		}
	}
}
