package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func requestEvent(t *testing.T, health *RequestHealth, at time.Time, raw string) {
	t.Helper()
	var event map[string]any
	if err := json.Unmarshal([]byte(raw), &event); err != nil {
		t.Fatal(err)
	}
	health.Observe(event, at)
}

func requestTotals(health *RequestHealth) model.RequestMetricSnapshot {
	health.mu.Lock()
	defer health.mu.Unlock()
	var sum model.RequestMetricSnapshot
	for _, bucket := range health.buckets {
		sum.OK += bucket.OK
		sum.Err += bucket.Err
		sum.FairShare += bucket.FairShare
		sum.Queue += bucket.Queue
		sum.HTTP += bucket.HTTP
		sum.Timeout += bucket.Timeout
		sum.Quota += bucket.Quota
		sum.Reconnect += bucket.Reconnect
		sum.Other += bucket.Other
	}
	return sum
}

func TestRequestCountsByRunner(t *testing.T) {
	for _, test := range []struct {
		name, runner string
		events       []string
		ok, failures int64
	}{
		{"codex-segments", "codex", []string{
			`{"type":"turn.started"}`,
			`{"type":"item.updated","item":{"id":"r1","type":"reasoning"}}`,
			`{"type":"item.completed","item":{"id":"a1","type":"agent_message","text":"quota 429 timeout"}}`,
			`{"type":"item.started","item":{"id":"t1","type":"command_execution"}}`,
			`{"type":"item.started","item":{"id":"t2","type":"mcp_tool_call"}}`,
			`{"type":"item.completed","item":{"id":"t1","type":"command_execution","aggregated_output":"503 timeout"}}`,
			`{"type":"item.completed","item":{"id":"t2","type":"mcp_tool_call"}}`,
			`{"type":"item.updated","item":{"id":"r2","type":"reasoning"}}`,
			`{"type":"item.completed","item":{"id":"t2","type":"mcp_tool_call"}}`,
			`{"type":"item.completed","item":{"id":"a2","type":"agent_message"}}`,
			`{"type":"turn.completed"}`,
			`{"type":"turn.completed"}`,
		}, 2, 0},
		{"codex-fallback", "codex", []string{`{"type":"turn.completed"}`, `{"type":"turn.completed"}`}, 1, 0},
		{"codex-retry", "codex", []string{
			`{"type":"error","message":"HTTP 429 retry 1/5"}`,
			`{"type":"reconnecting","message":"HTTP 429 retry 1/5"}`,
			`{"type":"stream_error","message":"HTTP 503 retry 2/5"}`,
			`{"type":"turn.failed","error":{"message":"HTTP 503"}}`,
		}, 0, 2},
		{"agy-steps", "agy", []string{
			`{"event":"step_update","step_update":{"step_index":0,"step_type":"user_input","state":"DONE"}}`,
			`{"event":"step_update","step_update":{"step_index":1,"step_type":"agent_response","text_delta":"429 timeout"}}`,
			`{"event":"step_update","step_update":{"step_index":1,"step_type":"agent_response","state":"DONE"}}`,
			`{"event":"step_update","step_update":{"step_index":2,"step_type":"run_command","state":"RUNNING"}}`,
			`{"event":"step_update","step_update":{"step_index":2,"step_type":"run_command","state":"ERROR","error":"quota HTTP 503 timeout"}}`,
			`{"event":"step_update","step_update":{"step_index":3,"step_type":"agent_response","state":"ERROR","error":"HTTP 503 timeout"}}`,
		}, 2, 1},
		{"agy-result-error", "agy", []string{`{"event":"result","result":{"error":"quota exceeded"}}`}, 0, 1},
		{"claude-json", "claude", []string{`{"result":"done","num_turns":4,"is_error":false}`}, 4, 0},
		{"claude-minimum", "claude", []string{`{"result":"done","num_turns":0}`}, 1, 0},
		{"claude-error", "claude", []string{`{"result":"quota exceeded","num_turns":2,"is_error":true}`}, 2, 1},
		{"claude-stream", "claude", []string{
			`{"type":"assistant","message":{"id":"one"}}`,
			`{"type":"assistant","message":{"id":"one"}}`,
			`{"type":"api_retry","attempt":1,"error_status":503}`,
			`{"type":"system","subtype":"api_retry","attempt":2,"error_status":429}`,
			`{"type":"assistant","message":{"id":"two"}}`,
			`{"type":"result","num_turns":2,"is_error":false}`,
		}, 2, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			health := NewRequestHealth(model.Start{Agent: model.Agent{Runner: test.runner}})
			now := time.Now()
			for _, raw := range test.events {
				requestEvent(t, health, now, raw)
			}
			health.Finish(now, model.Succeeded, "")
			sum := requestTotals(health)
			if sum.OK != test.ok || sum.Err != test.failures {
				t.Fatalf("got %+v, want ok=%d err=%d", sum, test.ok, test.failures)
			}
			if total := sum.OK + sum.Err; total > 0 {
				rate := 100 * float64(sum.Err) / float64(total)
				if rate < 0 || rate > 100 {
					t.Fatal("unbounded rate", rate)
				}
			}
		})
	}
}

func TestRequestGoldenDiagnosticsNeverScanToolOrReplyText(t *testing.T) {
	var golden struct {
		Ignored, Signals []map[string]any
	}
	fixture(t, "model_health", &golden)
	for _, runner := range []string{"codex", "agy", "claude"} {
		health := NewRequestHealth(model.Start{Agent: model.Agent{Runner: runner}})
		now := time.Now()
		for _, event := range golden.Ignored {
			health.Observe(event, now)
		}
		if sum := requestTotals(health); sum.Err+sum.FairShare+sum.HTTP+sum.Queue+sum.Timeout+sum.Reconnect != 0 {
			t.Fatal("normal output became diagnostic", runner, sum)
		}
		for _, event := range golden.Signals {
			now = now.Add(3 * time.Second)
			health.Observe(event, now)
		}
		if runner != "claude" && requestTotals(health).Err != int64(len(golden.Signals)) {
			t.Fatal("lost golden diagnostics", runner, requestTotals(health))
		}
	}
}

func TestRequestStderrBurstDedupBothPipeOrdersAndMinuteBoundary(t *testing.T) {
	for _, stderrFirst := range []bool{true, false} {
		t.Run(fmt.Sprint(stderrFirst), func(t *testing.T) {
			h := NewRequestHealth(model.Start{Agent: model.Agent{Runner: "codex"}})
			now := time.Now().Truncate(time.Minute).Add(59 * time.Second)
			if stderrFirst {
				h.Stderr("HTTP 503 quota", now)
			}
			requestEvent(t, h, now.Add(time.Second), `{"type":"error","message":"HTTP 503 fair_share"}`)
			if !stderrFirst {
				h.Stderr("HTTP 503 quota", now.Add(1500*time.Millisecond))
			}
			h.Stderr("stack: timeout", now.Add(1800*time.Millisecond))
			h.Stderr("at function.go:12", now.Add(2*time.Second))
			h.Finish(now.Add(2500*time.Millisecond), model.Failed, "exit")
			sum := requestTotals(h)
			if sum.Err != 1 || sum.HTTP != 1 || sum.FairShare != 1 || sum.Timeout != 1 || sum.Quota != 1 {
				t.Fatal("duplicate pipes or lost tags", sum)
			}
			h.Stderr("HTTP 429 queued", now.Add(5*time.Second))
			h.Stderr("at frame", now.Add(6*time.Second))
			h.Stderr("timeout", now.Add(7*time.Second))
			h.Finish(now.Add(8*time.Second), model.Failed, "exit")
			if sum := requestTotals(h); sum.Err != 2 || sum.Timeout != 2 || sum.HTTP != 2 {
				t.Fatal("stack was not folded into one burst", sum)
			}
			if snapshots := h.Snapshots(); len(snapshots) == 0 {
				t.Fatal("missing changed buckets")
			}
			if snapshots := h.Snapshots(); len(snapshots) != 0 {
				t.Fatal("unchanged buckets emitted twice", snapshots)
			}
		})
	}
}

func TestRequestRetryOrdinalScopesAndExitFallback(t *testing.T) {
	h := NewRequestHealth(model.Start{Agent: model.Agent{Runner: "codex"}})
	now := time.Now()
	requestEvent(t, h, now, `{"type":"error","attempt":1,"message":"HTTP 503"}`)
	requestEvent(t, h, now.Add(4*time.Second), `{"type":"reconnecting","attempt":1,"message":"HTTP 503"}`)
	requestEvent(t, h, now.Add(5*time.Second), `{"type":"item.completed","item":{"id":"a","type":"agent_message"}}`)
	requestEvent(t, h, now.Add(5*time.Second), `{"type":"error","attempt":1,"message":"HTTP 503"}`)
	if sum := requestTotals(h); sum.Err != 2 || sum.OK != 1 {
		t.Fatal("retry ordinal was not scoped to response", sum)
	}
	for _, phase := range []model.Phase{model.Failed, model.Interrupted, model.Succeeded} {
		h := NewRequestHealth(model.Start{Agent: model.Agent{Runner: "agy"}})
		h.Finish(now, phase, "turn_timeout")
		if sum := requestTotals(h); sum.Err != int64(boolCount(phase == model.Failed)) || sum.Timeout != sum.Err {
			t.Fatal("incorrect exit fallback", phase, sum)
		}
	}
	h = NewRequestHealth(model.Start{Agent: model.Agent{Runner: "claude"}})
	requestEvent(t, h, now, `{"is_error":true,"result":"cancelled"}`)
	h.Finish(now, model.Interrupted, "cancelled")
	if requestTotals(h).Err != 0 {
		t.Fatal("interrupted Claude counted as failure")
	}
}

func TestRequestStderrAfterSuccessfulResponseStillDeduplicates(t *testing.T) {
	// A successful response used to erase the last stdout error before the
	// independent stderr reader could attach its delayed diagnostic.
	h := NewRequestHealth(model.Start{Agent: model.Agent{Runner: "codex"}})
	now := time.Now()
	requestEvent(t, h, now, `{"type":"error","message":"HTTP 429"}`)
	requestEvent(t, h, now.Add(time.Millisecond), `{"type":"item.completed","item":{"id":"a","type":"agent_message"}}`)
	h.Stderr("HTTP 429 timeout", now.Add(2*time.Millisecond))
	h.Finish(now.Add(3*time.Millisecond), model.Succeeded, "")
	if sum := requestTotals(h); sum.Err != 1 || sum.OK != 1 || sum.Timeout != 1 {
		t.Fatal("delayed stderr counted twice", sum)
	}
	requestEvent(t, h, now.Add(4*time.Millisecond), `{"type":"error","message":"HTTP 503"}`)
	if requestTotals(h).Err != 2 {
		t.Fatal("new request error incorrectly folded into previous response")
	}
}

func TestRequestSnapshotsConcurrentAndNonblocking(t *testing.T) {
	h := NewRequestHealth(model.Start{Agent: model.Agent{Runner: "agy"}})
	h.mu.Lock()
	if snapshots := h.Snapshots(); snapshots != nil {
		t.Fatal(snapshots)
	}
	h.mu.Unlock()
	var writers sync.WaitGroup
	for worker := 0; worker < 4; worker++ {
		writers.Add(1)
		go func(worker int) {
			defer writers.Done()
			for step := 0; step < 200; step++ {
				h.Observe(map[string]any{"event": "step_update", "step_update": map[string]any{
					"step_type": "agent_response", "step_index": worker*200 + step}}, time.Now())
				h.Stderr("unclassified stack frame", time.Now())
				h.Snapshots()
			}
		}(worker)
	}
	writers.Wait()
	if requestTotals(h).OK != 800 {
		t.Fatal("lost concurrent updates", requestTotals(h))
	}
}

func TestRunnerReportsBeforeCompletionAndDrainsLongStderr(t *testing.T) {
	updates := make(chan []model.RequestMetricSnapshot, 32)
	executor := Runner{HealthEvery: 20 * time.Millisecond, Grace: 10 * time.Millisecond,
		OnHealth: func(s []model.RequestMetricSnapshot) { updates <- s },
		Executables: map[string]string{"codex": script(t, `printf '%s\n' '{"type":"error","message":"HTTP 503"}'
printf '%100000s\n' 'quota timeout' >&2
sleep 30`)}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan model.Result, 1)
	go func() {
		done <- executor.Run(ctx, model.Start{TurnID: "live", Agent: model.Agent{Runner: "codex"}}, nil)
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("runner did not stop")
		}
	}()
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for {
		select {
		case snapshots := <-updates:
			if len(snapshots) != 1 || snapshots[0].Err != 1 {
				t.Fatal(snapshots)
			}
			if snapshots[0].Quota == 1 && snapshots[0].Timeout == 1 {
				return
			}
		case <-timeout.C:
			t.Fatal("no complete report during running turn")
		}
	}
}

func TestRunnerFinalHealthFlushAndClaudeStreamCompatibility(t *testing.T) {
	for _, agent := range []string{"agy", "claude"} {
		var snapshots []model.RequestMetricSnapshot
		body := `printf '%s\n' '{"event":"step_update","step_update":{"step_index":1,"step_type":"agent_response","text_delta":"done"}}'`
		if agent == "claude" {
			body = `printf '%s\n' '{"type":"assistant","message":{"id":"one","content":[{"type":"text","text":"done"}]}}' '{"type":"result","session_id":"stream-session","result":"done","num_turns":1,"is_error":false}'`
		}
		executor := Runner{Executables: map[string]string{agent: script(t, body)}, HealthEvery: time.Hour,
			OnHealth: func(s []model.RequestMetricSnapshot) { snapshots = append(snapshots, s...) }}
		result := executor.Run(context.Background(), model.Start{Agent: model.Agent{Runner: agent, Node: "mac"}}, nil)
		if result.Phase != model.Succeeded || result.Reply != "done" || len(snapshots) != 1 || snapshots[0].OK != 1 || snapshots[0].Err != 0 {
			t.Fatal("final callback missing or stream parser changed result", result, snapshots)
		}
	}
}
