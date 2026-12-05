package runner

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

type Runner struct {
	Executables map[string]string
	Grace       time.Duration
	OnHealth    func([]model.RequestMetricSnapshot)
	OnSession   func(sessionID string)
	OnProgress  func()
	HealthEvery time.Duration
}

func StopGroup(pgid int, grace time.Duration) {
	if pgid <= 1 {
		return
	}
	for _, signal := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM, syscall.SIGKILL} {
		if err := syscall.Kill(-pgid, signal); errors.Is(err, syscall.ESRCH) {
			return
		}
		if signal != syscall.SIGKILL {
			time.Sleep(grace)
		}
	}
}

func (runner *Runner) command(start model.Start) (*exec.Cmd, string, error) {
	agent := start.Agent
	var args []string
	program := agent.Runner
	output := ""
	switch agent.Runner {
	case "agy":
		args = []string{"-p", start.Prompt, "--output-format", "stream-json", "--dangerously-skip-permissions"}
		if agent.SessionID != "" {
			args = append(args, "--resume", agent.SessionID)
		}
	case "codex":
		file, err := os.CreateTemp("", "a2a-codex-*.txt")
		if err != nil {
			return nil, "", err
		}
		file.Close()
		output = file.Name()
		args = []string{"exec"}
		if agent.SessionID != "" {
			args = append(args, "resume")
		}
		args = append(args, "--json", "--dangerously-bypass-approvals-and-sandbox", "--skip-git-repo-check", "-o", output)
		if start.RouterBaseURL != "" {
			if start.RouterToken == "" {
				return nil, output, errors.New("GPT router credential required")
			}
			args = append(args,
				"-c", "model_provider=a2a_gpt",
				"-c", `model_providers.a2a_gpt.name="a2a_gpt"`,
				"-c", "model_providers.a2a_gpt.base_url="+strconv.Quote(start.RouterBaseURL),
				"-c", `model_providers.a2a_gpt.wire_api="responses"`,
				"-c", `model_providers.a2a_gpt.env_key="A2A_GPT_ROUTER_KEY"`,
			)
			if agent.Model == "" {
				agent.Model = "gpt-6-astra"
			}
		} else if agent.Provider != "" && agent.Provider != "auto" {
			args = append(args, "-c", "model_provider="+agent.Provider)
		}
	case "claude":
		if agent.Node != "mac" {
			return nil, "", errors.New("claude is only allowed on node mac")
		}
		home, err := os.UserHomeDir()
		if err != nil {
			return nil, "", err
		}
		program = filepath.Join(home, ".local/bin/claude-proxy")
		args = []string{"-p", "--output-format", "json", "--dangerously-skip-permissions"}
		if agent.SessionID != "" {
			args = append(args, "--resume", agent.SessionID)
		}
	default:
		return nil, "", fmt.Errorf("unknown runner %q", agent.Runner)
	}
	if agent.Model != "" {
		args = append(args, "--model", agent.Model)
	}
	if agent.Runner != "agy" {
		if agent.Runner == "codex" && agent.SessionID != "" {
			args = append(args, agent.SessionID)
		}
		args = append(args, start.Prompt)
	}
	if override := runner.Executables[agent.Runner]; override != "" {
		program = override
	}
	command := exec.Command(program, args...)
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if key != "A2A_NODE_TOKEN" && key != "A2A_FEISHU_APP_SECRET" && key != "A2A_TURN_ID" && key != "A2A_ROOM_ID" && key != "A2A_ROLE_ID" && key != "A2A_ADMIN_SOCKET" && key != "A2A_GPT_ROUTER_KEY" {
			command.Env = append(command.Env, entry)
		}
	}
	command.Env = append(command.Env, "A2A_TURN_ID="+start.TurnID, "A2A_ROOM_ID="+agent.RoomID, "A2A_ROLE_ID="+agent.RoleID)
	if start.AdminSocket != "" {
		command.Env = append(command.Env, "A2A_ADMIN_SOCKET="+start.AdminSocket)
	}
	if agent.Runner == "codex" && start.RouterBaseURL != "" {
		command.Env = append(command.Env, "A2A_GPT_ROUTER_KEY="+start.RouterToken)
	}
	command.Dir = agent.Workdir
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	return command, output, nil
}

func (runner *Runner) Run(ctx context.Context, start model.Start, started func(pid, pgid int) error) (result model.Result) {
	if start.TimeoutSeconds > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(start.TimeoutSeconds)*time.Second)
		defer cancel()
	}
	if start.Agent.SessionID == "" {
		start.Agent.StepIndex = -1
	}
	result = model.Result{TurnID: start.TurnID, SessionEpoch: start.SessionEpoch, Phase: model.Failed,
		SessionID: start.Agent.SessionID, StepIndex: start.Agent.StepIndex, InputEvidence: "Unknown"}
	markProgress := func() {
		if start.Agent.Runner == "codex" && !result.MadeProgress {
			result.MadeProgress = true
			if runner.OnProgress != nil {
				runner.OnProgress()
			}
		}
	}
	health := NewHealth(time.Now())
	requests := NewRequestHealth(start)
	report := func() {
		if runner.OnHealth != nil {
			if snapshots := requests.Snapshots(); len(snapshots) > 0 {
				runner.OnHealth(snapshots)
			}
		}
	}
	stopReports, reportsDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(reportsDone)
		every := runner.HealthEvery
		if every <= 0 {
			every = 10 * time.Second
		}
		ticker := time.NewTicker(every)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				report()
			case <-stopReports:
				return
			}
		}
	}()
	defer func() {
		close(stopReports)
		<-reportsDone
		requests.Finish(time.Now(), result.Phase, result.Reason)
		report()
	}()
	command, lastFile, err := runner.command(start)
	if lastFile != "" {
		defer os.Remove(lastFile)
	}
	if err != nil {
		result.Reason = err.Error()
		result.Health = health.Finish(time.Now())
		result.Health.Error = true
		return result
	}
	stdout, outWrite, err := os.Pipe()
	if err != nil {
		result.Reason = err.Error()
		return result
	}
	defer stdout.Close()
	defer outWrite.Close()
	stderr, errWrite, err := os.Pipe()
	if err != nil {
		result.Reason = err.Error()
		return result
	}
	defer stderr.Close()
	defer errWrite.Close()
	command.Stdout, command.Stderr = outWrite, errWrite
	if err = ctx.Err(); err == nil {
		err = command.Start()
	}
	if err != nil {
		result.Reason = err.Error()
		result.Health = health.Finish(time.Now())
		result.Health.Error = true
		if ctx.Err() != nil {
			result.Phase = model.Interrupted
			result.Reason = "cancelled"
			result.Health.Error, result.Health.Interrupted = false, true
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				result.Phase, result.Reason = model.Failed, "turn_timeout"
				result.Health.Error, result.Health.Interrupted = true, false
				result.Health.Signals.Timeout++
			}
		}
		return result
	}
	outWrite.Close()
	errWrite.Close()
	grace := runner.Grace
	if grace <= 0 {
		grace = time.Second
	}
	var startErr error
	if started != nil {
		startErr = started(command.Process.Pid, command.Process.Pid)
	}
	done, cancelled := make(chan struct{}), make(chan bool, 1)
	go func() {
		select {
		case <-ctx.Done():
			StopGroup(command.Process.Pid, grace)
			cancelled <- true
		case <-done:
			cancelled <- false
		}
	}()
	tracker := NewACKTracker(start.Agent.StepIndex)
	var readers sync.WaitGroup
	var stderrText string
	var parseErr error
	var expiredSession, stderrExpired, stderrRefusal bool
	readers.Add(2)
	go func() {
		defer readers.Done()
		if start.Agent.Runner == "claude" {
			decoder := json.NewDecoder(stdout)
			decoder.UseNumber()
			valid := false
			for {
				var payload map[string]any
				decodeErr := decoder.Decode(&payload)
				if errors.Is(decodeErr, io.EOF) || errors.Is(decodeErr, os.ErrClosed) {
					break
				}
				if decodeErr != nil || payload == nil {
					parseErr = errors.New("invalid claude JSON")
					_, _ = io.Copy(io.Discard, stdout)
					break
				}
				valid = true
				if !errors.Is(ctx.Err(), context.Canceled) {
					requests.Observe(payload, time.Now())
				}
				health.Observe(payload, time.Now())
				if session := text(payload["session_id"]); session != "" {
					result.SessionID = session
				}
				if eventType(payload) == "assistant" {
					content, _ := object(payload["message"])["content"].([]any)
					for _, part := range content {
						if object(part)["type"] == "text" {
							result.Reply += text(object(part)["text"])
						}
					}
				}
				if eventType(payload) == "" || eventType(payload) == "result" {
					if reply := text(payload["result"]); reply != "" {
						result.Reply = reply
					} else if reply := text(payload["text"]); reply != "" {
						result.Reply = reply
					}
					if payload["is_error"] == true {
						result.Reason = "runner_error"
						if eventType(payload) == "" {
							health.Signal(fmt.Sprint(payload["result"], payload["error"]))
						}
						expiredSession = expiredSession || invalidSession(fmt.Sprint(payload["result"], payload["error"]))
					}
				}
			}
			if !valid {
				parseErr = errors.New("no valid claude JSON")
			}
			return
		}
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 4096), 16*1024*1024)
		validEvents := 0
		fallbackSession := ""
		threadStarted := false
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}
			var event map[string]any
			decoder := json.NewDecoder(strings.NewReader(line))
			decoder.UseNumber()
			if decodeErr := decoder.Decode(&event); decodeErr != nil || event == nil {
				if start.Agent.Runner != "agy" {
					parseErr = errors.New("invalid stream event")
				}
				continue
			}
			validEvents++
			health.Observe(event, time.Now())
			if !errors.Is(ctx.Err(), context.Canceled) {
				requests.Observe(event, time.Now())
			}
			tracker.Observe(event)
			step, final := object(event["step_update"]), object(event["result"])
			kind := eventType(event)
			if start.Agent.Runner == "codex" {
				if session := strings.TrimSpace(text(event["thread_id"])); session != "" {
					if kind == "thread.started" && !threadStarted {
						result.SessionID, threadStarted = session, true
						if runner.OnSession != nil {
							runner.OnSession(session)
						}
					} else if kind == "" && fallbackSession == "" {
						fallbackSession = session
					}
				}
				itemType := text(object(event["item"])["type"])
				if ((kind == "item.started" || kind == "item.completed") && itemType != "" && itemType != "user_message") || kind == "turn.completed" {
					markProgress()
				}
			} else {
				for _, value := range []any{event["conversation_id"], event["conversationId"], event["session_id"],
					event["thread_id"], step["conversation_id"], final["conversation_id"]} {
					if session := strings.TrimSpace(text(value)); session != "" {
						result.SessionID = session
						break
					}
				}
			}
			if kind == "error" || kind == "turn.failed" || final["error"] != nil {
				result.Reason = "runner_error"
				expiredSession = expiredSession || invalidSession(line)
			}
			if kind == "step_update" && text(step["step_type"]) == "agent_response" {
				result.Reply += text(step["text_delta"])
			}
			if kind == "item.completed" && text(object(event["item"])["type"]) == "agent_message" {
				result.Reply = text(object(event["item"])["text"])
			}
			for _, field := range []string{"response", "result", "text"} {
				if reply := text(final[field]); reply != "" {
					result.Reply = reply
					break
				}
			}
			if result.Reply != "" {
				markProgress()
			}
		}
		if result.SessionID == "" && fallbackSession != "" {
			result.SessionID = fallbackSession
			if runner.OnSession != nil {
				runner.OnSession(fallbackSession)
			}
		}
		if validEvents == 0 {
			parseErr = errors.New("no valid stream events")
		}
		if err := scanner.Err(); err != nil && !errors.Is(err, os.ErrClosed) {
			parseErr = err
			_, _ = io.Copy(io.Discard, stdout)
		}
	}()
	go func() {
		defer readers.Done()
		reader := bufio.NewReader(stderr)
		for {
			line, readErr := reader.ReadString('\n')
			if line != "" {
				health.Signal(line)
				if !errors.Is(ctx.Err(), context.Canceled) {
					requests.Stderr(line, time.Now())
				}
				stderrExpired = stderrExpired || invalidSession(line)
				stderrRefusal = stderrRefusal || ClaudeRefusal(line)
				if trimmed := strings.TrimSpace(line); trimmed != "" {
					// Retain a bounded tail, including the last nonempty line.
					stderrText = trimmed[max(0, len(trimmed)-16*1024):]
				}
			}
			if readErr != nil {
				break
			}
		}
	}()
	if startErr != nil {
		StopGroup(command.Process.Pid, grace)
	}
	waitErr := command.Wait()
	close(done)
	interrupted := <-cancelled
	readersDone := make(chan struct{})
	go func() {
		readers.Wait()
		close(readersDone)
	}()
	drainTimeout := time.NewTimer(200 * time.Millisecond)
	select {
	case <-readersDone:
	case <-drainTimeout.C:
		StopGroup(command.Process.Pid, grace)
		stdout.Close()
		stderr.Close()
		<-readersDone
	}
	drainTimeout.Stop()
	result.ExitCode = command.ProcessState.ExitCode()
	if start.Agent.Runner == "agy" && (parseErr == nil || tracker.Committed) {
		result.InputEvidence = "Exact"
		result.StepIndex = tracker.StepIndex
		if tracker.Committed {
			result.CommittedInputIDs = append([]string{}, start.InputIDs...)
		}
	}
	expiredSession = expiredSession || stderrExpired
	if lastFile != "" {
		if reply, readErr := os.ReadFile(lastFile); readErr == nil && len(reply) > 0 {
			result.Reply = strings.TrimSpace(string(reply))
		}
	}
	if start.Agent.Runner == "codex" && result.Reply != "" {
		markProgress()
	}
	switch {
	case interrupted && errors.Is(ctx.Err(), context.DeadlineExceeded):
		result.Phase, result.Reason = model.Failed, "turn_timeout"
	case start.Agent.Runner == "claude" && (ClaudeRefusal(result.Reply) || stderrRefusal):
		result.Phase, result.Reason = model.Failed, "claude_safeguard_refusal"
		result.ClearSession, result.SessionID = true, ""
	case interrupted:
		result.Phase, result.Reason = model.Interrupted, "cancelled"
	case startErr != nil:
		result.Reason = "run_journal: " + startErr.Error()
	case parseErr != nil:
		result.Reason = "invalid_json: " + parseErr.Error()
	case waitErr != nil:
		result.Reason = waitErr.Error()
	case result.Reason == "":
		result.Phase = model.Succeeded
	}
	if result.Phase == model.Failed {
		if result.Reason != "turn_timeout" && (waitErr != nil || result.Reason == "runner_error") {
			lines := strings.Split(strings.TrimSpace(stderrText), "\n")
			summary := []rune(strings.TrimSpace(lines[len(lines)-1]))
			if len(summary) > 0 {
				result.Reason += ": " + string(summary[:min(len(summary), 240)])
			}
		}
		if expiredSession && (start.Agent.SessionID != "" || (start.Agent.Runner == "codex" && result.SessionID != "")) {
			result.ClearSession, result.SessionID = true, ""
		}
	}
	result.Health = health.Finish(time.Now())
	if result.Reason == "turn_timeout" {
		result.Health.Signals.Timeout++
	}
	result.Health.Error = result.Phase == model.Failed
	result.Health.Interrupted = result.Phase == model.Interrupted
	return result
}

func invalidSession(output string) bool {
	output = strings.ToLower(output)
	for _, marker := range []string{"session not found", "conversation not found", "thread not found", "invalid session", "unknown session", "could not be decrypted", "item with id 'rs_"} {
		if strings.Contains(output, marker) {
			return true
		}
	}
	return false
}
