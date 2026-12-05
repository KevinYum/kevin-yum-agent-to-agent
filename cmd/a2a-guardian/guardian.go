package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type monitor struct {
	probation                     time.Duration
	started, healthySince, wsDown time.Time
	failures                      int
	unhealthy                     int
	passed, promoted, wsAlerted   bool
}

type decision struct {
	restart, rollback, promote, alert bool
}

func (monitor *monitor) observe(now time.Time, alive, live, connected, candidate bool) decision {
	if !live {
		monitor.healthySince = time.Time{}
		monitor.unhealthy++
	} else {
		monitor.unhealthy = 0
	}
	if !alive || (!live && !monitor.passed && now.Sub(monitor.started) >= 30*time.Second) || (monitor.passed && monitor.unhealthy >= 3) {
		monitor.failures++
		monitor.healthySince = time.Time{}
		return decision{restart: true, rollback: candidate && !monitor.promoted,
			alert: monitor.failures >= 3 || (candidate && !monitor.promoted)}
	}
	if !live {
		return decision{}
	}
	monitor.passed = true
	if monitor.healthySince.IsZero() {
		monitor.healthySince = now
	}
	result := decision{}
	if now.Sub(monitor.healthySince) >= time.Minute {
		monitor.failures = 0
	}
	probation := monitor.probation
	if probation <= 0 {
		probation = 10 * time.Minute
	}
	if !monitor.promoted && now.Sub(monitor.healthySince) >= probation {
		monitor.promoted = true
		result.promote = true
	}
	if connected {
		monitor.wsDown, monitor.wsAlerted = time.Time{}, false
	} else {
		if monitor.wsDown.IsZero() {
			monitor.wsDown = now
		}
		if !monitor.wsAlerted && now.Sub(monitor.wsDown) > 10*time.Minute {
			monitor.wsAlerted, result.alert = true, true
		}
	}
	return result
}

func backoff(failures int) time.Duration {
	return []time.Duration{5 * time.Second, 15 * time.Second, 60 * time.Second, 300 * time.Second}[min(max(failures-1, 0), 3)]
}

type tailBuffer struct {
	mu      sync.Mutex
	lines   []string
	partial string
}

func (buffer *tailBuffer) Write(data []byte) (int, error) {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()
	lines := strings.Split(buffer.partial+string(data), "\n")
	buffer.partial = lines[len(lines)-1]
	if len(buffer.partial) > 4096 {
		buffer.partial = buffer.partial[len(buffer.partial)-4096:]
	}
	for _, line := range lines[:len(lines)-1] {
		if len(line) > 4096 {
			line = line[len(line)-4096:]
		}
		buffer.lines = append(buffer.lines, line)
	}
	if len(buffer.lines) > 30 {
		buffer.lines = buffer.lines[len(buffer.lines)-30:]
	}
	return len(data), nil
}

func (buffer *tailBuffer) String() string {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()
	lines := append([]string(nil), buffer.lines...)
	if buffer.partial != "" {
		lines = append(lines, buffer.partial)
	}
	return strings.Join(lines[max(0, len(lines)-30):], "\n")
}

type guardian struct {
	readyFile                             string
	probation                             time.Duration
	directory, socket, healthURL, webhook string
	args                                  []string
	client                                *http.Client
	tail                                  tailBuffer
	pid                                   atomic.Int64
	restarts                              chan struct{}
}

func (guard *guardian) probe(ctx context.Context, passed bool) (bool, bool) {
	if guard.readyFile == "" {
		return guard.health(ctx)
	}
	data, err := os.ReadFile(guard.readyFile)
	var ready struct {
		PID       int64  `json:"pid"`
		Version   string `json:"version"`
		Connected bool   `json:"connected"`
		UpdatedAt int64  `json:"updated_at"`
	}
	if err != nil || json.Unmarshal(data, &ready) != nil || ready.PID <= 0 || ready.PID != guard.pid.Load() {
		return false, false
	}
	return passed || ready.Connected, ready.Connected
}

func upgradeHandoff(err error) bool {
	var exit *exec.ExitError
	return errors.As(err, &exit) && exit.ExitCode() == 75
}

func replaceLink(path, target string) error {
	temporary, err := os.CreateTemp(filepath.Dir(path), ".link-")
	if err != nil {
		return err
	}
	name := temporary.Name()
	temporary.Close()
	os.Remove(name)
	defer os.Remove(name)
	if err := os.Symlink(target, name); err != nil {
		return err
	}
	return os.Rename(name, path)
}

func (guard *guardian) health(ctx context.Context) (bool, bool) {
	request, err := http.NewRequestWithContext(ctx, "GET", guard.healthURL, nil)
	if err != nil {
		return false, false
	}
	response, err := guard.client.Do(request)
	if err != nil {
		return false, false
	}
	defer response.Body.Close()
	var status struct {
		Liveness  string `json:"liveness"`
		PID       int64  `json:"pid"`
		Readiness struct {
			Connected bool `json:"ws_connected"`
		} `json:"readiness"`
	}
	if json.NewDecoder(io.LimitReader(response.Body, 64*1024)).Decode(&status) != nil {
		return false, false
	}
	return response.StatusCode == 200 && status.Liveness == "ok" && status.PID == guard.pid.Load(), status.Readiness.Connected
}

func (guard *guardian) alert(ctx context.Context, message string) error {
	if guard.webhook == "" {
		return nil
	}
	data, _ := json.Marshal(map[string]any{"msg_type": "interactive", "card": map[string]any{
		"header":   map[string]any{"template": "red", "title": map[string]string{"tag": "plain_text", "content": "A2A Guardian"}},
		"elements": []any{map[string]string{"tag": "markdown", "content": message + "\n```\n" + guard.tail.String() + "\n```"}},
	}})
	request, err := http.NewRequestWithContext(ctx, "POST", guard.webhook, bytes.NewReader(data))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := guard.client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fmt.Errorf("webhook HTTP %d", response.StatusCode)
	}
	var result struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 64*1024)).Decode(&result); err != nil {
		return err
	}
	if result.Code != 0 {
		return fmt.Errorf("webhook code %d: %s", result.Code, result.Msg)
	}
	return nil
}

func (guard *guardian) serve(ctx context.Context) (func(), error) {
	if err := os.Remove(guard.socket); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	listener, err := net.Listen("unix", guard.socket)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(guard.socket, 0600); err != nil {
		listener.Close()
		return nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /restart", func(writer http.ResponseWriter, request *http.Request) {
		caller := request.Header.Get("X-A2A-Hub-PID")
		if caller == "" || caller == strconv.FormatInt(guard.pid.Load(), 10) {
			select {
			case guard.restarts <- struct{}{}:
			default:
			}
		}
		writer.WriteHeader(http.StatusAccepted)
	})
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 3 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx }}
	go func() { _ = server.Serve(listener) }()
	return func() { _ = server.Close() }, nil
}

func stop(command *exec.Cmd, done <-chan error) {
	if command.Process == nil {
		return
	}
	_ = command.Process.Signal(syscall.SIGTERM)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		_ = command.Process.Kill()
		<-done
	}
}

func (guard *guardian) run(ctx context.Context) error {
	log, err := os.OpenFile(filepath.Join(guard.directory, "hub.stderr.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer log.Close()
	closeSocket, err := guard.serve(ctx)
	if err != nil {
		return err
	}
	defer closeSocket()
	failures := 0
	for ctx.Err() == nil {
		current, err := filepath.EvalSymlinks(filepath.Join(guard.directory, "current"))
		if err != nil {
			failures++
			guard.tail.Write([]byte(err.Error() + "\n"))
			if failures >= 3 {
				_ = guard.alert(ctx, "Hub binary unavailable")
			}
			if !sleep(ctx, backoff(failures)) {
				break
			}
			continue
		}
		lastGood, _ := filepath.EvalSymlinks(filepath.Join(guard.directory, "last_good"))
		candidate := current != lastGood && lastGood != ""
		command := exec.Command(current, guard.args...)
		command.Stdout, command.Stderr = os.Stdout, io.MultiWriter(log, &guard.tail)
		command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		monitor := monitor{started: time.Now(), failures: failures, probation: guard.probation}
		done := make(chan error, 1)
		if err := command.Start(); err != nil {
			done <- err
		} else {
			guard.pid.Store(int64(command.Process.Pid))
			go func() { done <- command.Wait() }()
		}
		ticker := time.NewTicker(time.Second)
		manual, dead := false, false
		var action decision
		for {
			select {
			case <-ctx.Done():
				stop(command, done)
				ticker.Stop()
				return ctx.Err()
			case <-guard.restarts:
				manual = true
			case err := <-done:
				dead = true
				if upgradeHandoff(err) {
					manual = true
				}
				if err != nil {
					guard.tail.Write([]byte(err.Error() + "\n"))
				}
			case <-ticker.C:
			}
			if manual {
				break
			}
			live, connected := false, false
			if !dead {
				live, connected = guard.probe(ctx, monitor.passed)
			}
			action = monitor.observe(time.Now(), !dead, live, connected, candidate)
			if action.promote {
				if err := replaceLink(filepath.Join(guard.directory, "last_good"), current); err != nil {
					monitor.promoted = false
					guard.tail.Write([]byte(err.Error() + "\n"))
				}
			}
			if action.alert {
				message := "Hub liveness failed"
				if !action.restart {
					message = "Feishu WS disconnected for over 10 minutes; Hub and workers retained"
				}
				if action.rollback {
					message = "Hub candidate failed liveness; rolling back to last_good"
				}
				_ = guard.alert(ctx, message)
			}
			if action.restart {
				break
			}
		}
		ticker.Stop()
		if !dead {
			stop(command, done)
		}
		guard.pid.Store(0)
		for len(guard.restarts) > 0 {
			<-guard.restarts
		}
		if action.rollback {
			if err := replaceLink(filepath.Join(guard.directory, "current"), lastGood); err != nil {
				guard.tail.Write([]byte(err.Error() + "\n"))
			}
		}
		failures = monitor.failures
		if !manual && !sleep(ctx, backoff(failures)) {
			break
		}
	}
	return ctx.Err()
}

func sleep(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
