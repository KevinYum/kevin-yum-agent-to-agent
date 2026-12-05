package runner

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

const diagnosticWindow = 2 * time.Second

var retryNumber = regexp.MustCompile(`(?i)\b(?:reconnect(?:ing)?|retry(?:ing)?|attempt)[ .:#\t]*([0-9]+)(?:/[0-9]+)?`)

type requestFault struct {
	minute     int64
	tags       uint8
	structured bool
}

// RequestHealth does only bounded in-memory work on the pipe reader goroutines.
// Pending stderr bursts allow stdout to win regardless of pipe scheduling order.
type RequestHealth struct {
	exact            bool
	mu               sync.Mutex
	base             model.RequestMetricSnapshot
	buckets          map[int64]model.RequestMetricSnapshot
	sent             map[int64]model.RequestMetricSnapshot
	seen             map[string]bool
	tools            map[string]bool
	retries          map[string]*requestFault
	segment          bool
	turnOK           bool
	generation       int
	codexTurn        int
	errors           int64
	stdoutAt         time.Time
	stdoutFault      *requestFault
	stdoutGeneration int
	stderrAt         time.Time
	stderrMinute     int64
	stderrTags       uint8
	stderrFault      *requestFault
	claudeError      string
	claudeResult     bool
	assistants       int64
}

func NewRequestHealth(start model.Start) *RequestHealth {
	return &RequestHealth{
		exact: start.Agent.Runner == "codex" && start.RouterBaseURL != "",
		base: model.RequestMetricSnapshot{Node: start.Agent.Node, TurnID: start.TurnID,
			Runner: start.Agent.Runner, Provider: start.Agent.Provider, Model: model.ModelName(start.Agent.Model)},
		buckets: make(map[int64]model.RequestMetricSnapshot), sent: make(map[int64]model.RequestMetricSnapshot),
		seen: make(map[string]bool), tools: make(map[string]bool), retries: make(map[string]*requestFault),
	}
}

func diagnosticTags(message string) uint8 {
	var tags uint8
	for i, pattern := range signalPatterns {
		if pattern.MatchString(message) {
			tags |= 1 << i
		}
	}
	return tags
}

func (h *RequestHealth) bucket(minute int64) model.RequestMetricSnapshot {
	if bucket, ok := h.buckets[minute]; ok {
		return bucket
	}
	bucket := h.base
	bucket.Minute = minute
	return bucket
}

func (h *RequestHealth) ok(now time.Time, count int64) {
	minute := now.Unix() / 60 * 60
	bucket := h.bucket(minute)
	bucket.OK += count
	h.buckets[minute] = bucket
	h.turnOK = true
	h.generation++
}

func (h *RequestHealth) tag(fault *requestFault, tags uint8) {
	added := tags &^ fault.tags
	bucket := h.bucket(fault.minute)
	counts := []*int64{&bucket.FairShare, &bucket.Queue, &bucket.Reconnect, &bucket.HTTP, &bucket.Timeout, &bucket.Quota, &bucket.Other}
	for i, count := range counts {
		if added&(1<<i) != 0 {
			*count++
		}
	}
	fault.tags |= tags
	h.buckets[fault.minute] = bucket
}

func (h *RequestHealth) fault(minute int64, tags uint8) *requestFault {
	bucket := h.bucket(minute)
	bucket.Err++
	h.errors++
	h.buckets[minute] = bucket
	fault := &requestFault{minute: minute}
	if tags == 0 {
		tags = 1 << 6
	}
	h.tag(fault, tags)
	return fault
}

func (h *RequestHealth) flushStderr(now time.Time, force bool) {
	if h.stderrTags != 0 && (force || now.Sub(h.stderrAt) >= diagnosticWindow) {
		if h.stderrFault == nil {
			h.stderrFault = h.fault(h.stderrMinute, h.stderrTags)
		} else {
			h.tag(h.stderrFault, h.stderrTags)
		}
		h.stderrTags = 0
	}
}

func (h *RequestHealth) Stderr(line string, now time.Time) {
	if h.exact {
		return
	}
	tags := diagnosticTags(line)
	h.mu.Lock()
	defer h.mu.Unlock()
	if now.Sub(h.stderrAt) >= diagnosticWindow {
		h.flushStderr(now, true)
		h.stderrFault = nil
		h.stderrMinute = now.Unix() / 60 * 60
	}
	// Every line extends the quiet window, including unclassified stack frames.
	h.stderrAt = now
	if tags == 0 {
		return
	}
	if h.stderrFault == nil && h.stderrTags == 0 {
		h.stderrMinute = now.Unix() / 60 * 60
	}
	if h.stdoutFault != nil && now.Sub(h.stdoutAt) < diagnosticWindow {
		h.stderrFault = h.stdoutFault
	}
	if h.stderrFault != nil {
		h.tag(h.stderrFault, tags)
	} else {
		h.stderrTags |= tags
	}
}

func diagnostic(event map[string]any) (string, bool) {
	kind := eventType(event)
	switch kind {
	case "error", "stream_error", "turn.failed", "reconnecting", "reconnect", "status", "warning", "api_retry":
		fields := make(map[string]any)
		for _, key := range []string{"message", "error", "status", "code", "status_code", "reason", "error_status"} {
			if value, ok := event[key]; ok {
				fields[key] = value
			}
		}
		data, _ := json.Marshal(fields)
		return kind + " " + string(data), kind != "status" && kind != "warning"
	case "step_update":
		step := object(event["step_update"])
		switch text(step["step_type"]) {
		case "agent_response", "system", "status", "":
			if failure := step["error"]; failure != nil {
				return fmt.Sprint(failure), false
			}
		}
	case "result":
		if failure := object(event["result"])["error"]; failure != nil {
			return fmt.Sprint(failure), false
		}
	}
	return "", false
}

func retryKey(event map[string]any, message string) string {
	for _, source := range []map[string]any{event, object(event["error"])} {
		for _, key := range []string{"retry_attempt", "attempt", "retry_count", "attempt_number"} {
			if value := source[key]; value != nil {
				return fmt.Sprint(value)
			}
		}
	}
	if match := retryNumber.FindStringSubmatch(message); len(match) > 1 {
		return match[1]
	}
	return ""
}

func (h *RequestHealth) observeFault(event map[string]any, message string, now time.Time) {
	tags := diagnosticTags(message)
	key := retryKey(event, message)
	var fault *requestFault
	if key != "" {
		key = fmt.Sprintf("%d:%s", h.generation, key)
		fault = h.retries[key]
	} else if now.Sub(h.stdoutAt) < diagnosticWindow && h.stdoutGeneration == h.generation {
		fault = h.stdoutFault
	}
	if fault == nil && h.stderrFault != nil && now.Sub(h.stderrAt) < diagnosticWindow && !h.stderrFault.structured {
		fault = h.stderrFault
	}
	if fault == nil {
		fault = h.fault(now.Unix()/60*60, tags)
	} else {
		h.tag(fault, tags)
	}
	if key != "" {
		h.retries[key] = fault
	}
	fault.structured = true
	h.stdoutFault, h.stdoutAt = fault, now
	h.stdoutGeneration = h.generation
	if now.Sub(h.stderrAt) < diagnosticWindow {
		h.tag(fault, h.stderrTags)
		h.stderrTags, h.stderrFault = 0, fault
	}
}

func (h *RequestHealth) Observe(event map[string]any, now time.Time) {
	if h.exact {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.flushStderr(now, false)
	kind := eventType(event)
	if kind == "system" && text(event["subtype"]) == "api_retry" {
		copy := make(map[string]any, len(event))
		for key, value := range event {
			copy[key] = value
		}
		copy["type"] = "api_retry"
		event = copy
	}
	if h.base.Runner != "claude" || kind != "result" {
		if message, forced := diagnostic(event); forced || diagnosticTags(message) != 0 {
			h.observeFault(event, message, now)
		}
	}
	switch h.base.Runner {
	case "codex":
		if kind == "turn.started" {
			h.segment, h.turnOK = false, false
			h.generation++
			h.codexTurn++
		}
		if kind == "turn.completed" && !h.turnOK {
			h.ok(now, 1)
		}
		if kind != "item.started" && kind != "item.updated" && kind != "item.completed" {
			return
		}
		item := object(event["item"])
		itemType, id := text(item["type"]), text(item["id"])
		tool := false
		switch itemType {
		case "command_execution", "mcp_tool_call", "dynamic_tool_call", "web_search", "file_change":
			tool = true
		case "reasoning", "agent_message":
		default:
			return
		}
		if id == "" {
			id = itemType
		}
		key := fmt.Sprintf("%d:%s:%s", h.codexTurn, itemType, id)
		if tool && h.seen["done:"+key] {
			return
		}
		if !h.seen[key] {
			h.seen[key] = true
			if !h.segment {
				h.ok(now, 1)
				h.segment = true
			}
		}
		if tool {
			if kind == "item.completed" {
				h.seen["done:"+key] = true
				delete(h.tools, key)
				if len(h.tools) == 0 {
					h.segment = false
				}
			} else {
				h.tools[key] = true
			}
		}
	case "agy":
		if kind != "step_update" {
			return
		}
		step := object(event["step_update"])
		stepType := text(step["step_type"])
		if stepType == "" || stepType == "user_input" || stepType == "system" || stepType == "status" || step["step_index"] == nil {
			return
		}
		if stepType == "agent_response" && (step["error"] != nil || strings.EqualFold(text(step["state"]), "ERROR") || strings.EqualFold(text(step["state"]), "FAILED")) {
			return
		}
		key := fmt.Sprint(step["step_index"])
		if !h.seen[key] {
			h.seen[key] = true
			h.ok(now, 1)
		}
	case "claude":
		if kind == "assistant" {
			id := text(object(event["message"])["id"])
			if id != "" && !h.seen[id] {
				h.seen[id] = true
				h.assistants++
				h.ok(now, 1)
			}
		}
		if (kind == "result" || kind == "") && !h.claudeResult {
			h.claudeResult = true
			if h.assistants == 0 {
				turns, _ := strconv.ParseInt(fmt.Sprint(event["num_turns"]), 10, 64)
				h.ok(now, max(1, turns))
			}
			if event["is_error"] == true {
				h.claudeError = fmt.Sprint(event["result"], event["error"])
			}
		}
	}
}

func (h *RequestHealth) Finish(now time.Time, phase model.Phase, reason string) {
	if h.exact {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if phase != model.Interrupted && h.claudeError != "" {
		h.observeFault(nil, h.claudeError, now)
	}
	h.flushStderr(now, true)
	if phase == model.Failed && h.errors == 0 {
		tags := uint8(0)
		if reason == "turn_timeout" {
			tags = 1 << 4
		}
		h.fault(now.Unix()/60*60, tags)
	}
}

// Snapshots returns only changed cumulative buckets. A busy reader never waits
// for a report consumer; the next tick (or the final drain) retries the snapshot.
func (h *RequestHealth) Snapshots() []model.RequestMetricSnapshot {
	if !h.mu.TryLock() {
		return nil
	}
	defer h.mu.Unlock()
	h.flushStderr(time.Now(), false)
	var snapshots []model.RequestMetricSnapshot
	for minute, bucket := range h.buckets {
		if h.sent[minute] != bucket {
			snapshots = append(snapshots, bucket)
			h.sent[minute] = bucket
		}
	}
	return snapshots
}
