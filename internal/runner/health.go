package runner

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

var signalPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)\bfair[ _-]share\b`),
	regexp.MustCompile(`(?i)\b(?:queue|queued|rate[ _-]limit(?:ed|ing)?|too many requests|overloaded)(?:\b|_)`),
	regexp.MustCompile(`(?i)\b(?:reconnecting|reconnect|stream_error)\b`),
	regexp.MustCompile(`\b(?:4[0-9]{2}|5[0-9]{2})\b`),
	regexp.MustCompile(`(?i)\b(?:timed out|timeout)\b`),
	regexp.MustCompile(`(?i)\b(?:quota|insufficient(?:[ _-](?:quota|credits|balance))?|credit[ _-]balance)(?:\b|_)`),
}

type Health struct {
	mu      sync.Mutex
	started time.Time
	wait    time.Time
	waiting bool
	tools   map[string]bool
	sample  model.ModelHealthSample
}

func NewHealth(now time.Time) *Health {
	return &Health{started: now, wait: now, waiting: true, tools: make(map[string]bool),
		sample: model.ModelHealthSample{SignalVersion: 1, SlowThreshold: 45, Signals: model.HealthSignals{Samples: []string{}}}}
}

func (health *Health) Signal(text string) {
	health.mu.Lock()
	defer health.mu.Unlock()
	health.signal(text)
}

func (health *Health) signal(text string) {
	counts := []*int{&health.sample.Signals.FairShare, &health.sample.Signals.Queue,
		&health.sample.Signals.Reconnect, &health.sample.Signals.HTTP, &health.sample.Signals.Timeout, &health.sample.Signals.Quota}
	matched := false
	for index, pattern := range signalPatterns {
		if pattern.MatchString(text) {
			*counts[index]++
			matched = true
		}
	}
	if matched {
		health.sample.Signals.Total++
		if len(health.sample.Signals.Samples) < 5 {
			text = strings.Join(strings.Fields(text), " ")
			chars := []rune(text)
			if len(chars) > 300 {
				text = string(chars[:300])
			}
			health.sample.Signals.Samples = append(health.sample.Signals.Samples, text)
		}
	}
}

func (health *Health) endWait(now time.Time) {
	if health.waiting {
		elapsed := now.Sub(health.wait).Seconds()
		health.sample.MaxWait = max(health.sample.MaxWait, elapsed)
		if elapsed > 45 {
			health.sample.SlowWaitCount++
		}
		health.waiting = false
	}
}

func object(value any) map[string]any {
	result, _ := value.(map[string]any)
	return result
}

func text(value any) string {
	result, _ := value.(string)
	return result
}

func eventType(event map[string]any) string {
	if kind := text(event["type"]); kind != "" {
		return strings.ToLower(kind)
	}
	return strings.ToLower(text(event["event"]))
}

func (health *Health) Observe(event map[string]any, now time.Time) {
	health.mu.Lock()
	defer health.mu.Unlock()
	kind := eventType(event)
	item, step := object(event["item"]), object(event["step_update"])
	toolID, done := "", false
	if kind == "item.started" || kind == "item.updated" || kind == "item.completed" {
		switch text(item["type"]) {
		case "command_execution", "mcp_tool_call", "dynamic_tool_call", "web_search", "file_change":
			toolID = text(item["id"])
			if toolID == "" {
				toolID = text(item["type"])
			}
			done = kind == "item.completed"
		}
	} else if kind == "step_update" {
		if stepType := text(step["step_type"]); stepType != "" && stepType != "user_input" && stepType != "agent_response" {
			toolID = fmt.Sprint(step["step_index"])
			if step["step_index"] == nil {
				toolID = stepType
			}
			switch strings.ToUpper(text(step["state"])) {
			case "DONE", "ERROR", "FAILED", "CANCELLED":
				done = true
			}
		}
	}
	if toolID != "" {
		if done {
			if health.tools[toolID] {
				delete(health.tools, toolID)
				if len(health.tools) == 0 {
					health.wait, health.waiting = now, true
				}
			}
		} else {
			health.endWait(now)
			health.tools[toolID] = true
		}
		return
	}
	if kind == "turn.completed" || kind == "turn.failed" || kind == "result" {
		health.endWait(now)
	} else if kind == "step_update" && text(step["step_type"]) == "agent_response" && text(step["state"]) == "DONE" {
		health.endWait(now)
		if len(health.tools) == 0 {
			health.wait, health.waiting = now, true
		}
	}
	switch kind {
	case "error", "stream_error", "status", "warning", "reconnect", "reconnecting", "turn.failed":
		fields := make(map[string]any)
		for _, key := range []string{"message", "error", "status", "code", "status_code", "reason"} {
			if value, ok := event[key]; ok {
				fields[key] = value
			}
		}
		data, _ := json.Marshal(fields)
		health.signal(kind + " " + string(data))
	case "result":
		if failure := object(event["result"])["error"]; failure != nil {
			health.signal(fmt.Sprint(failure))
		}
		if event["is_error"] == true {
			health.signal(fmt.Sprint(event["result"], event["error"]))
		}
	case "step_update":
		if failure := step["error"]; failure != nil {
			health.signal(fmt.Sprint(failure))
		}
	}
}

func (health *Health) Finish(now time.Time) model.ModelHealthSample {
	health.mu.Lock()
	defer health.mu.Unlock()
	health.endWait(now)
	health.sample.Duration = now.Sub(health.started).Seconds()
	return health.sample
}
