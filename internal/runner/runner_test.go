package runner

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func fixture(t *testing.T, name string, target any) {
	t.Helper()
	file, err := os.Open(filepath.Join("..", "..", "testdata", "golden", name+".json"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	decoder.UseNumber()
	if err := decoder.Decode(target); err != nil {
		t.Fatal(err)
	}
}

func TestACKGolden(t *testing.T) {
	var golden struct {
		Cases []struct {
			Name      string
			Last      int64
			Events    []map[string]any
			Committed bool
			Step      int64
		}
	}
	fixture(t, "agy_stream_ack", &golden)
	for _, test := range golden.Cases {
		t.Run(test.Name, func(t *testing.T) {
			tracker := NewACKTracker(test.Last)
			for _, event := range test.Events {
				tracker.Observe(event)
			}
			if tracker.Committed != test.Committed || tracker.StepIndex != test.Step {
				t.Fatalf("%+v", tracker)
			}
		})
	}
}

func TestRefusalGolden(t *testing.T) {
	var golden struct{ Notices, Controls []string }
	fixture(t, "claude_refusal", &golden)
	for _, notice := range golden.Notices {
		if !ClaudeRefusal(notice) {
			t.Error(notice)
		}
	}
	for _, control := range golden.Controls {
		if ClaudeRefusal(control) {
			t.Error(control)
		}
	}
}

func TestHealthGolden(t *testing.T) {
	var golden struct {
		Ignored, Signals []map[string]any
		Stderr           []string
		Counts           model.HealthSignals
		Timelines        [][]struct {
			At    int
			Event map[string]any
		}
		Duration  int
		MaxWait   int `json:"max_wait"`
		SlowCount int `json:"slow_count"`
	}
	fixture(t, "model_health", &golden)
	start := time.Now()
	health := NewHealth(start)
	for _, event := range golden.Ignored {
		health.Observe(event, start)
	}
	if health.sample.Signals.Total != 0 {
		t.Fatal(health.sample.Signals)
	}
	for _, event := range golden.Signals {
		health.Observe(event, start)
	}
	for _, signal := range golden.Stderr {
		health.Signal(signal)
	}
	actual := health.Finish(start).Signals
	if len(actual.Samples) != 5 {
		t.Fatal(actual)
	}
	actual.Samples = nil
	if !reflect.DeepEqual(actual, golden.Counts) {
		t.Fatalf("%+v != %+v", actual, golden.Counts)
	}
	for _, timeline := range golden.Timelines {
		health = NewHealth(start)
		for _, point := range timeline {
			health.Observe(point.Event, start.Add(time.Duration(point.At)*time.Second))
		}
		sample := health.Finish(start.Add(time.Duration(golden.Duration) * time.Second))
		if sample.Duration != float64(golden.Duration) || sample.MaxWait != float64(golden.MaxWait) || sample.SlowWaitCount != golden.SlowCount {
			t.Fatal(sample)
		}
	}
	health = NewHealth(start)
	health.Observe(map[string]any{"type": "item.started", "item": map[string]any{"type": "command_execution", "id": "tool"}}, start.Add(45*time.Second))
	sample := health.Finish(start.Add(400 * time.Second))
	if sample.MaxWait != 45 || sample.SlowWaitCount != 0 {
		t.Fatal(sample)
	}
}

func TestVoiceGolden(t *testing.T) {
	var golden struct {
		Cases []struct {
			Bytes   int
			Lengths []int
		}
		FileIDs []struct {
			Seed     string
			Index    int
			Expected string
		} `json:"file_ids"`
	}
	fixture(t, "voice_chunking", &golden)
	for _, test := range golden.Cases {
		chunks := VoiceChunks(test.Bytes, "a2a_voice")
		lengths := []int{}
		offset := 0
		for _, chunk := range chunks {
			if chunk.Offset != offset || len(chunk.FileID) != 16 {
				t.Fatal(chunk)
			}
			lengths = append(lengths, chunk.Length)
			offset += chunk.Length
		}
		if !reflect.DeepEqual(lengths, test.Lengths) {
			t.Fatalf("%v != %v", lengths, test.Lengths)
		}
	}
	for _, test := range golden.FileIDs {
		if FileID(test.Seed, test.Index) != test.Expected {
			t.Fatal(test)
		}
	}
}

func script(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "cli")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body+"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestRunnerDrainsLateACKAndSignalsGroup(t *testing.T) {
	ready := filepath.Join(t.TempDir(), "ready")
	executable := script(t, `trap 'printf "%s\n" '\''{"event":"step_update","step_update":{"step_type":"user_input","state":"DONE","step_index":12,"conversation_id":"live"}}'\''; exit 0' INT
printf '%s\n' '{"event":"init","conversation_id":"live"}'
echo ready > '`+ready+`'
while :; do sleep 0.02; done`)
	executor := Runner{Executables: map[string]string{"agy": executable}, Grace: 50 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan int, 1)
	finished := make(chan model.Result, 1)
	go func() {
		finished <- executor.Run(ctx, model.Start{TurnID: "late", InputIDs: []string{"one", "two"},
			Agent: model.Agent{Runner: "agy", Node: "mac", StepIndex: -1, Workdir: t.TempDir()}},
			func(pid, pgid int) error { started <- pgid; return nil })
	}()
	pgid := <-started
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(ready); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("CLI did not become ready")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case result := <-finished:
		if result.Phase != model.Interrupted || result.InputEvidence != "Exact" || result.StepIndex != 12 || len(result.CommittedInputIDs) != 2 {
			t.Fatalf("%+v", result)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancellation hung")
	}
	if err := syscall.Kill(-pgid, 0); err == nil {
		t.Fatal("process group survived")
	}
}

func TestRunnerRefusalMacOnlyAndNoRetry(t *testing.T) {
	counter := filepath.Join(t.TempDir(), "calls")
	executable := script(t, "echo run >> '"+counter+"'\nprintf '%s\\n' '{\"session_id\":\"poison\",\"result\":\"Our safeguards flagged this session.\",\"is_error\":false}'")
	executor := Runner{Executables: map[string]string{"claude": executable}}
	start := model.Start{TurnID: "refusal", Agent: model.Agent{Runner: "claude", Node: "boe-cn"}}
	result := executor.Run(context.Background(), start, func(int, int) error { return nil })
	if result.Phase != model.Failed || !strings.Contains(result.Reason, "only allowed") {
		t.Fatal(result)
	}
	if _, err := os.Stat(counter); !os.IsNotExist(err) {
		t.Fatal("claude executed outside mac")
	}
	start.Agent.Node = "mac"
	result = executor.Run(context.Background(), start, func(int, int) error { return nil })
	if result.Phase != model.Failed || !result.ClearSession || result.SessionID != "" || result.Reason != "claude_safeguard_refusal" || result.InputEvidence != "Unknown" {
		t.Fatal(result)
	}
	calls, _ := os.ReadFile(counter)
	if string(calls) != "run\n" {
		t.Fatalf("retried: %q", calls)
	}
}

func TestRunnerEscalationJSONErrorAndCodex(t *testing.T) {
	executable := script(t, "trap '' INT TERM\nwhile :; do sleep 0.02; done")
	executor := Runner{Executables: map[string]string{"agy": executable}, Grace: 20 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	result := executor.Run(ctx, model.Start{Agent: model.Agent{Runner: "agy"}}, func(int, int) error {
		time.AfterFunc(50*time.Millisecond, cancel)
		return nil
	})
	cancel()
	if result.Phase != model.Interrupted || result.ExitCode == 0 {
		t.Fatal(result)
	}
	for _, test := range []struct {
		body, runner string
		phase        model.Phase
	}{
		{"printf 'not-json\\n'", "agy", model.Failed},
		{"printf '%s\\n' '{\"event\":\"result\",\"result\":{\"error\":\"HTTP 429\"}}'", "agy", model.Failed},
		{"printf '%s\\n' '{\"type\":\"thread.started\",\"thread_id\":\"thread\"}' '{\"type\":\"item.completed\",\"item\":{\"type\":\"agent_message\",\"text\":\"done\"}}'", "codex", model.Succeeded},
		{"printf '%s\\n' '{\"result\":\"HTTP 503 queued\",\"is_error\":false}'", "claude", model.Succeeded},
		{"printf '%s\\n' '{\"result\":\"HTTP 503 queued\",\"is_error\":true}'", "claude", model.Failed},
	} {
		executor.Executables[test.runner] = script(t, test.body)
		result := executor.Run(context.Background(), model.Start{Agent: model.Agent{Runner: test.runner, Node: "mac"}}, func(int, int) error { return nil })
		if result.Phase != test.phase {
			t.Fatal(result)
		}
		if test.runner == "codex" && (result.SessionID != "thread" || result.Reply != "done" || result.InputEvidence != "Unknown") {
			t.Fatal(result)
		}
		if test.runner == "claude" && result.Health.Signals.HTTP != boolCount(test.phase == model.Failed) {
			t.Fatal(result)
		}
	}
}

func boolCount(value bool) int {
	if value {
		return 1
	}
	return 0
}

func TestFreshSessionZeroStepAndObservedACKSurvivesMalformedTail(t *testing.T) {
	executor := Runner{Executables: map[string]string{"agy": script(t, `printf '%s\n' '{"event":"step_update","step_update":{"step_type":"user_input","state":"DONE","step_index":0,"conversation_id":"fresh"}}'
printf 'malformed tail\n'`)}}
	result := executor.Run(context.Background(), model.Start{InputIDs: []string{"message"}, Agent: model.Agent{Runner: "agy"}}, nil)
	if result.Phase != model.Succeeded || result.InputEvidence != "Exact" || result.StepIndex != 0 || len(result.CommittedInputIDs) != 1 {
		t.Fatal(result)
	}
}

func TestAgyBannerAndEmptyStreams(t *testing.T) {
	for _, test := range []struct {
		body  string
		phase model.Phase
	}{
		{`printf '%s\n' 'WARNING: credentials refreshed' '{"event":"result","result":{"response":"done"}}' 'banner'`, model.Succeeded},
		{`printf '%s\n' 'warning only'`, model.Failed},
		{`printf ''`, model.Failed},
		{`printf '%s\n' 'null'`, model.Failed},
	} {
		executor := Runner{Executables: map[string]string{"agy": script(t, test.body)}}
		result := executor.Run(context.Background(), model.Start{Agent: model.Agent{Runner: "agy"}}, nil)
		if result.Phase != test.phase || (test.phase == model.Failed && !strings.HasPrefix(result.Reason, "invalid_json:")) {
			t.Fatal(result)
		}
	}
}

func TestCodexResumeArgumentOrderProviderAndChildEnvironment(t *testing.T) {
	t.Setenv("A2A_NODE_TOKEN", "private-node")
	t.Setenv("A2A_FEISHU_APP_SECRET", "private-app")
	t.Setenv("A2A_ROOM_ID", "old-room")
	t.Setenv("A2A_TURN_ID", "old-turn")
	t.Setenv("A2A_ROLE_ID", "old-role")
	t.Setenv("A2A_ADMIN_SOCKET", "/old/socket")
	executor := Runner{}
	for _, session := range []string{"", "session-123"} {
		start := model.Start{TurnID: "new-turn", Prompt: "continue task", Agent: model.Agent{
			Runner: "codex", Model: "model-name", Provider: "provider-name", SessionID: session, RoomID: "new-room"}}
		command, output, err := executor.command(start)
		if err != nil {
			t.Fatal(err)
		}
		os.Remove(output)
		expected := []string{"exec"}
		if session != "" {
			expected = append(expected, "resume")
		}
		expected = append(expected, "--json", "--dangerously-bypass-approvals-and-sandbox", "--skip-git-repo-check",
			"-o", output, "-c", "model_provider=provider-name", "--model", "model-name")
		if session != "" {
			expected = append(expected, session)
		}
		expected = append(expected, start.Prompt)
		if !reflect.DeepEqual(command.Args[1:], expected) {
			t.Fatal(command.Args)
		}
	}
	for _, name := range []string{"agy", "codex", "claude"} {
		command, output, err := executor.command(model.Start{TurnID: "new-turn", AdminSocket: "/hub/admin.sock",
			Agent: model.Agent{Runner: name, Node: "mac", RoomID: "new-room", RoleID: "coordinator"}})
		if err != nil {
			t.Fatal(err)
		}
		if output != "" {
			os.Remove(output)
		}
		env := strings.Join(command.Env, "\n")
		if strings.Contains(env, "A2A_NODE_TOKEN=") || strings.Contains(env, "A2A_FEISHU_APP_SECRET=") ||
			strings.Contains(env, "old-room") || strings.Contains(env, "old-turn") || strings.Contains(env, "old-role") || strings.Contains(env, "/old/socket") {
			t.Fatal("child inherited node credentials or stale turn identity")
		}
		if !strings.Contains(env, "A2A_TURN_ID=new-turn") || !strings.Contains(env, "A2A_ROOM_ID=new-room") ||
			!strings.Contains(env, "A2A_ROLE_ID=coordinator") || !strings.Contains(env, "A2A_ADMIN_SOCKET=/hub/admin.sock") {
			t.Fatal("missing child turn identity")
		}
		if strings.Contains(strings.Join(command.Args, " "), "model_provider=") {
			t.Fatal("provider override without configured provider")
		}
	}
}

func TestTurnTimeoutKillsProcessGroup(t *testing.T) {
	executor := Runner{Grace: 20 * time.Millisecond, Executables: map[string]string{"agy": script(t,
		`trap '' INT TERM
printf '%s\n' '{"event":"init"}'
sleep 60 &
wait`)}}
	var group int
	started := time.Now()
	result := executor.Run(context.Background(), model.Start{TimeoutSeconds: 1, Agent: model.Agent{Runner: "agy"}},
		func(pid, pgid int) error { group = pgid; return nil })
	if result.Phase != model.Failed || result.Reason != "turn_timeout" || !result.Health.Error ||
		result.Health.Interrupted || result.Health.Signals.Timeout != 1 || time.Since(started) > 5*time.Second {
		t.Fatal(result, time.Since(started))
	}
	deadline := time.Now().Add(time.Second)
	for syscall.Kill(-group, 0) == nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if syscall.Kill(-group, 0) == nil {
		t.Fatal("timeout left a live process group")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	result = executor.Run(ctx, model.Start{TimeoutSeconds: 1, Agent: model.Agent{Runner: "agy"}}, nil)
	if result.Phase != model.Interrupted || result.Reason != "cancelled" || result.Health.Signals.Timeout != 0 || result.Health.Error {
		t.Fatal("active cancellation counted as timeout", result)
	}
}

func TestFailureIncludesLastStderrLine(t *testing.T) {
	for _, failure := range []string{"exit", "stream"} {
		t.Run(failure, func(t *testing.T) {
			body := `printf '%s\n' '{"event":"result","result":{"error":"failure"}}'
printf '%s\n' 'earlier diagnostic' '` + strings.Repeat("错", 260) + `' '' '  ' >&2`
			if failure == "exit" {
				body += "\nexit 1"
			}
			executor := Runner{Executables: map[string]string{"agy": script(t, body)}}
			result := executor.Run(context.Background(), model.Start{Agent: model.Agent{Runner: "agy"}}, nil)
			prefix := "runner_error: "
			if failure == "exit" {
				prefix = "exit status 1: "
			}
			if result.Phase != model.Failed || result.Reason != prefix+strings.Repeat("错", 240) {
				t.Fatal(result)
			}
		})
	}
}

func TestExpiredResumeClearsSessionWithoutRetry(t *testing.T) {
	for _, marker := range []string{"SESSION NOT FOUND", "Conversation Not Found", "thread not found", "Invalid Session", "unknown session", "Encrypted content could not be decrypted"} {
		for _, output := range []string{"stdout", "stderr"} {
			t.Run(marker+"/"+output, func(t *testing.T) {
				body := `printf '%s\n' '{"type":"error","message":"` + marker + `"}'`
				if output == "stderr" {
					body += " >&2"
				}
				body += "\nexit 1"
				executor := Runner{Executables: map[string]string{"codex": script(t, body)}}
				for _, session := range []string{"expired", ""} {
					result := executor.Run(context.Background(), model.Start{Agent: model.Agent{Runner: "codex", SessionID: session}}, nil)
					if result.Phase != model.Failed || result.ClearSession != (session != "") || result.SessionID != "" {
						t.Fatal(result)
					}
				}
			})
		}
	}
}

func TestCodexMainThreadSessionAndProgress(t *testing.T) {
	for _, session := range []string{"", "resumed"} {
		var observed []string
		progressCalls := 0
		executor := Runner{Executables: map[string]string{"codex": script(t, `
printf '%s\n' '{"thread_id":"fallback"}'
printf '%s\n' '{"type":"thread.started","thread_id":"main"}'
printf '%s\n' '{"type":"item.started","thread_id":"nested","item":{"type":"command_execution"}}'
printf '%s\n' '{"type":"thread.started","thread_id":"nested","parent_thread_id":"main"}'
printf '%s\n' '{"type":"item.completed","thread_id":"nested","item":{"type":"agent_message","text":"done"}}'
printf '%s\n' '{"type":"turn.completed","thread_id":"nested"}'
`)}, OnSession: func(id string) { observed = append(observed, id) }, OnProgress: func() { progressCalls++ }}
		result := executor.Run(context.Background(), model.Start{Agent: model.Agent{Runner: "codex", SessionID: session}}, nil)
		if result.SessionID != "main" || len(observed) != 1 || observed[0] != "main" || !result.MadeProgress || progressCalls != 1 {
			t.Fatal(result, observed)
		}
	}
	for _, test := range []struct {
		event, session string
		progress       bool
	}{
		{`{"thread_id":"fallback"}`, "fallback", false},
		{`{"type":"item.started","thread_id":"child","item":{"type":"user_message"}}`, "", false},
		{`{"type":"item.started"}`, "", false},
		{`{"type":"item.completed","item":{}}`, "", false},
		{`{"type":"item.completed","item":{"type":"command_execution"}}`, "", true},
		{`{"type":"turn.completed"}`, "", true},
		{`{"type":"result","result":{"text":"output"}}`, "", true},
	} {
		progressCalls := 0
		executor := Runner{Executables: map[string]string{"codex": script(t, "printf '%s\\n' '"+test.event+"'")},
			OnProgress: func() { progressCalls++ }}
		result := executor.Run(context.Background(), model.Start{Agent: model.Agent{Runner: "codex"}}, nil)
		if result.SessionID != test.session || result.MadeProgress != test.progress || (progressCalls == 1) != test.progress {
			t.Fatal(test, result)
		}
	}
}

func TestCodexCallbacksFinishAfterReaderDrainTimeout(t *testing.T) {
	var sessions []string
	progressCalls := 0
	executor := Runner{Grace: time.Millisecond, Executables: map[string]string{"codex": script(t, `
printf '%s\n' '{"type":"thread.started","thread_id":"main"}'
printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","text":"done"}}'
`)}, OnSession: func(sessionID string) {
		time.Sleep(300 * time.Millisecond)
		sessions = append(sessions, sessionID)
	}, OnProgress: func() { progressCalls++ }}
	result := executor.Run(context.Background(), model.Start{Agent: model.Agent{Runner: "codex"}}, nil)
	if result.Phase != model.Succeeded || result.SessionID != "main" || !result.MadeProgress || result.Reply != "done" ||
		len(sessions) != 1 || progressCalls != 1 {
		t.Fatal("reader callbacks outlived result snapshot", result, sessions, progressCalls)
	}
}

func TestCodexEncryptedItemClearsOnlyFailedResume(t *testing.T) {
	if !invalidSession("Item with id 'rs_123' not found") || !invalidSession("Encrypted content could not be decrypted") {
		t.Fatal("encrypted session markers not recognized")
	}
	executor := Runner{Executables: map[string]string{"codex": script(t, `
printf '%s\n' '{"type":"thread.started","thread_id":"old"}'
echo "Item with id 'rs_123' not found" >&2
exit 1
`)}}
	for _, session := range []string{"old", ""} {
		result := executor.Run(context.Background(), model.Start{Agent: model.Agent{Runner: "codex", SessionID: session}}, nil)
		if !result.ClearSession || result.SessionID != "" || result.Phase != model.Failed {
			t.Fatal(result)
		}
	}
}

func TestChildReceivesAdminEnvironment(t *testing.T) {
	t.Setenv("A2A_NODE_TOKEN", "private-node")
	t.Setenv("A2A_FEISHU_APP_SECRET", "private-app")
	t.Setenv("A2A_ADMIN_SOCKET", "/parent/admin.sock")
	executor := Runner{Executables: map[string]string{"agy": script(t, `test -z "$A2A_NODE_TOKEN$A2A_FEISHU_APP_SECRET" || exit 2
printf '{"event":"result","result":{"response":"%s|%s|%s|%s"}}\n' "$A2A_ADMIN_SOCKET" "$A2A_ROLE_ID" "$A2A_ROOM_ID" "$A2A_TURN_ID"`)}}
	for role, socket := range map[string]string{"coordinator": "/hub/admin.sock", "worker-1": ""} {
		result := executor.Run(context.Background(), model.Start{TurnID: "turn", AdminSocket: socket,
			Agent: model.Agent{Runner: "agy", RoleID: role, RoomID: "room"}}, nil)
		if result.Phase != model.Succeeded || result.Reply != socket+"|"+role+"|room|turn" {
			t.Fatal(result)
		}
	}
}

func TestSuccessfulParentDoesNotWaitForDescendantsHoldingOutput(t *testing.T) {
	executor := Runner{Grace: 20 * time.Millisecond, Executables: map[string]string{"agy": script(t,
		`printf '%s\n' '{"event":"result","result":{"response":"done"}}'
sleep 60 &
exit 0`)}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var group int
	started := time.Now()
	result := executor.Run(ctx, model.Start{TimeoutSeconds: 1, Agent: model.Agent{Runner: "agy"}},
		func(pid, pgid int) error { group = pgid; return nil })
	defer StopGroup(group, time.Millisecond)
	if result.Phase != model.Succeeded || result.Reply != "done" || result.Reason != "" ||
		result.Health.Error || result.Health.Signals.Timeout != 0 || ctx.Err() != nil || time.Since(started) > time.Second {
		t.Fatal("successful parent blocked by inherited output pipe", result, time.Since(started))
	}
	deadline := time.Now().Add(time.Second)
	for syscall.Kill(-group, 0) == nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if syscall.Kill(-group, 0) == nil {
		t.Fatal("descendant process group survived")
	}
}

func TestSessionIsKeptForUnrelatedFailuresAndSuccessfulOutput(t *testing.T) {
	for _, body := range []string{
		`printf '%s\n' '{"event":"result","result":{"response":"session not found is a test fixture"}}'`,
		`printf '%s\n' '{"event":"result","result":{"response":"session not found is a test fixture"}}'; exit 1`,
		`printf '%s\n' '{"event":"result","result":{"response":"session not found is a test fixture"}}' '{"event":"error","message":"HTTP 503"}'`,
		`printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","text":"invalid session is a test fixture"}}'; exit 1`,
		`printf '%s\n' 'session not found banner' '{"event":"init"}'; exit 1`,
		`printf '%s\n' '{"event":"result","result":{"error":"HTTP 503"}}'; exit 1`,
	} {
		executor := Runner{Executables: map[string]string{"agy": script(t, body)}}
		result := executor.Run(context.Background(), model.Start{Agent: model.Agent{Runner: "agy", SessionID: "valid"}}, nil)
		if result.ClearSession || result.SessionID != "valid" {
			t.Fatal("cleared unrelated session", result)
		}
	}
}

func TestSessionExpiryOnlyUsesErrorEventsAndStderr(t *testing.T) {
	for _, test := range []struct {
		name, runner, output string
		expired              bool
	}{
		{"stream-error", "agy", `{"type":"error","message":"session not found"}`, true},
		{"turn-failed", "codex", `{"type":"turn.failed","error":{"message":"thread not found"}}`, true},
		{"final-error", "agy", `{"event":"result","result":{"error":"conversation not found"}}`, true},
		{"claude-error", "claude", `{"is_error":true,"result":"unknown session"}`, true},
		{"claude-error-field", "claude", `{"is_error":true,"error":"invalid session"}`, true},
		{"claude-response", "claude", `{"is_error":false,"result":"unknown session is a test fixture"}`, false},
		{"claude-malformed", "claude", `unknown session is a test fixture`, false},
		{"normal-tool-output", "codex", `{"type":"item.completed","item":{"type":"command_execution","aggregated_output":"session not found"}}`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			executor := Runner{Executables: map[string]string{test.runner: script(t, "printf '%s\\n' '"+test.output+"'\nexit 1")}}
			result := executor.Run(context.Background(), model.Start{Agent: model.Agent{Runner: test.runner, Node: "mac", SessionID: "resumed"}}, nil)
			expected := "resumed"
			if test.expired {
				expected = ""
			}
			if result.Phase != model.Failed || result.ClearSession != test.expired || result.SessionID != expected {
				t.Fatal(result)
			}
		})
	}
}
