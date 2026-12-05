package gptrouter

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
)

const diagnosticLimit = 64 * 1024

func mergeTags(target *MetricTags, source MetricTags) {
	target.FairShare = target.FairShare || source.FairShare
	target.Queue = target.Queue || source.Queue
	target.HTTP = target.HTTP || source.HTTP
	target.Timeout = target.Timeout || source.Timeout
	target.Quota = target.Quota || source.Quota
	target.Other = target.Other || source.Other
}

func isCrossProviderHistoryMismatch(statusCode int, body []byte) bool {
	if statusCode != http.StatusBadRequest {
		return false
	}
	message := strings.ToLower(string(body))
	return strings.Contains(message, "encrypted content") ||
		(strings.Contains(message, "item with id 'rs_") && strings.Contains(message, "not found"))
}

func classifyErrorText(statusCode int, body []byte) MetricTags {
	message := strings.ToLower(string(body))
	return MetricTags{
		FairShare: strings.Contains(message, "fair-share") || strings.Contains(message, "fair_share") || strings.Contains(message, "fair share"),
		Queue:     strings.Contains(message, "queue"),
		Quota: statusCode == http.StatusTooManyRequests || strings.Contains(message, "rate_limit") ||
			strings.Contains(message, "rate-limit") || strings.Contains(message, "rate limit") || strings.Contains(message, "quota"),
		Timeout: strings.Contains(message, "timeout") || strings.Contains(message, "timed out"),
	}
}

func diagnostic(data []byte) (MetricTags, bool) {
	var event map[string]json.RawMessage
	if json.Unmarshal(data, &event) != nil || event == nil {
		return MetricTags{}, false
	}
	var kind, status string
	_ = json.Unmarshal(event["type"], &kind)
	_ = json.Unmarshal(event["status"], &status)
	failure := len(event["error"]) > 0 && string(event["error"]) != "null"
	switch kind {
	case "error", "response.failed", "response.incomplete":
		failure = true
	case "status", "warning", "response.queued":
	default:
		if !failure && status != "queued" && status != "failed" {
			return MetricTags{}, false
		}
	}
	fields := make(map[string]json.RawMessage)
	for _, key := range []string{"error", "message", "code", "status", "reason", "status_code", "error_status"} {
		fields[key] = event[key]
	}
	var response map[string]json.RawMessage
	if json.Unmarshal(event["response"], &response) == nil {
		fields["response_error"] = response["error"]
		fields["incomplete_details"] = response["incomplete_details"]
	}
	encoded, _ := json.Marshal(fields)
	tags := classifyErrorText(0, encoded)
	tags.Queue = tags.Queue || kind == "response.queued"
	failure = failure || status == "failed" || tags.FairShare || tags.Queue || tags.Quota || tags.Timeout
	if failure && !tags.FairShare && !tags.Queue && !tags.Quota && !tags.Timeout {
		tags.Other = true
	}
	return tags, failure
}

type streamDiagnostics struct {
	pending  []byte
	dropping bool
	data     []byte
	event    string
	oversize bool
	tags     MetricTags
	failed   bool
	terminal bool
}

func (stream *streamDiagnostics) observe(chunk []byte) {
	for len(chunk) > 0 {
		index := bytes.IndexByte(chunk, '\n')
		count := len(chunk)
		if index >= 0 {
			count = index + 1
		}
		if !stream.dropping {
			if len(stream.pending)+count > diagnosticLimit {
				stream.pending = nil
				stream.dropping = true
			} else {
				stream.pending = append(stream.pending, chunk[:count]...)
			}
		}
		chunk = chunk[count:]
		if index < 0 {
			continue
		}
		if !stream.dropping {
			line := bytes.TrimSpace(stream.pending)
			switch {
			case len(line) == 0:
				stream.dispatch()
			case bytes.HasPrefix(line, []byte("data:")):
				if len(stream.data)+len(line)+1 <= diagnosticLimit && !stream.oversize {
					stream.data = append(stream.data, bytes.TrimSpace(line[5:])...)
					stream.data = append(stream.data, '\n')
				} else {
					stream.oversize = true
				}
			case bytes.HasPrefix(line, []byte("event:")) && len(line) < 128:
				stream.event = string(bytes.TrimSpace(line[6:]))
			}
		} else {
			stream.oversize = true
		}
		stream.pending = stream.pending[:0]
		stream.dropping = false
	}
}

func (stream *streamDiagnostics) finish() {
	stream.observe([]byte("\n\n"))
}

func (stream *streamDiagnostics) dispatch() {
	defer func() {
		stream.data = stream.data[:0]
		stream.event, stream.oversize = "", false
	}()
	if stream.oversize {
		if stream.event == "response.completed" {
			stream.terminal = true
		}
		return
	}
	data := bytes.TrimSpace(stream.data)
	var envelope map[string]json.RawMessage
	_ = json.Unmarshal(data, &envelope)
	var kind string
	_ = json.Unmarshal(envelope["type"], &kind)
	if kind == "" && stream.event != "" && envelope != nil {
		kind = stream.event
		envelope["type"], _ = json.Marshal(kind)
		data, _ = json.Marshal(envelope)
	}
	if bytes.Equal(data, []byte("[DONE]")) || kind == "response.completed" {
		stream.terminal = true
	}
	tags, failed := diagnostic(data)
	mergeTags(&stream.tags, tags)
	stream.failed = stream.failed || failed
}
