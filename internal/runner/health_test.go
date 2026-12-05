package runner

import (
	"testing"
	"time"
)

func TestQuotaAndUnavailableSignalsAreCapturedOnlyFromDiagnostics(t *testing.T) {
	for _, message := range []string{"quota exceeded", "quota_exceeded", "insufficient_quota", "insufficient credits", "rate limit", "rate_limit_exceeded", "429", "503", "fair_share", "queued", "reconnecting", "HTTP 401", "timeout"} {
		t.Run(message, func(t *testing.T) {
			now := time.Now()
			health := NewHealth(now)
			for _, event := range []map[string]any{
				{"type": "item.completed", "item": map[string]any{"type": "command_execution", "id": "tool", "aggregated_output": message}},
				{"type": "item.completed", "item": map[string]any{"type": "agent_message", "text": message}},
				{"type": "result", "result": map[string]any{"text": message}},
			} {
				health.Observe(event, now)
			}
			if health.Finish(now).Signals.Total != 0 {
				t.Fatal("tool output or normal reply counted as a signal")
			}
			health.Observe(map[string]any{"type": "status", "message": message}, now)
			sample := health.Finish(now)
			if sample.SignalVersion != 1 || sample.Signals.Total != 1 {
				t.Fatal("diagnostic missing", sample)
			}
		})
	}
}

func TestQuotaResultAndStderrSignals(t *testing.T) {
	now := time.Now()
	health := NewHealth(now)
	health.Observe(map[string]any{"type": "result", "is_error": true, "result": "insufficient quota"}, now)
	health.Observe(map[string]any{"type": "turn.failed", "error": map[string]any{"code": "insufficient_quota"}}, now)
	health.Signal("503 rate limit queue fair_share reconnect quota")
	sample := health.Finish(now)
	if sample.Signals.Quota != 3 || sample.Signals.HTTP != 1 || sample.Signals.Queue != 1 ||
		sample.Signals.FairShare != 1 || sample.Signals.Reconnect != 1 || sample.Signals.Total != 3 {
		t.Fatal(sample)
	}
}
