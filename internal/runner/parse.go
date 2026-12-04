package runner

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

type ACKTracker struct {
	Baseline  int64
	StepIndex int64
	Committed bool
}

func NewACKTracker(last int64) ACKTracker {
	return ACKTracker{Baseline: last, StepIndex: last}
}

func (tracker *ACKTracker) Observe(event map[string]any) {
	if strings.ToLower(strings.TrimSpace(text(event["event"]))) != "step_update" {
		return
	}
	step := object(event["step_update"])
	if !strings.EqualFold(strings.TrimSpace(text(step["step_type"])), "user_input") ||
		!strings.EqualFold(strings.TrimSpace(text(step["state"])), "DONE") {
		return
	}
	index := tracker.StepIndex + 1
	if number, ok := step["step_index"].(json.Number); ok {
		if parsed, err := number.Int64(); err == nil {
			index = parsed
		}
	}
	if index > tracker.Baseline {
		tracker.Committed = true
		tracker.StepIndex = max(tracker.StepIndex, index)
	}
}

func ClaudeRefusal(reply string) bool {
	reply = strings.Join(strings.Fields(strings.ReplaceAll(strings.ToLower(reply), "\u2019", "'")), " ")
	for _, marker := range []string{
		"safeguards flagged this session", "[frontier_llm]", "can't respond to your last message",
		"try rephrasing the request in a new session", "anthropic.com/legal/aup", "support.claude.com/en/articles/8106465",
	} {
		if strings.Contains(reply, marker) {
			return true
		}
	}
	return false
}

type Chunk struct {
	Offset int
	Length int
	FileID string
}

func FileID(seed string, index int) string {
	digest := sha256.Sum256(fmt.Appendf(nil, "%s:%d", seed, index))
	return hex.EncodeToString(digest[:8])
}

func VoiceChunks(bytes int, seed string) []Chunk {
	chunks := []Chunk{}
	if bytes <= 0 {
		return chunks
	}
	size := bytes
	if bytes > 55*32000 {
		size = 50 * 32000
	}
	for offset := 0; offset < bytes; offset += size {
		chunks = append(chunks, Chunk{Offset: offset, Length: min(size, bytes-offset), FileID: FileID(seed, len(chunks))})
	}
	return chunks
}
