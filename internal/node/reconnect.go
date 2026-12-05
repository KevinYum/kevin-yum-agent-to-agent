package node

import (
	"log/slog"
	"time"
)

// Only the Run/connect goroutine updates the outage counters.
type reconnectLog struct {
	logger   *slog.Logger
	failures int
	lastWarn time.Time
}

func (state *reconnectLog) log() *slog.Logger {
	if state.logger != nil {
		return state.logger
	}
	return slog.Default()
}

func (state *reconnectLog) failed(now time.Time, node string, err error) {
	state.failures++
	if state.failures == 1 || now.Sub(state.lastWarn) >= time.Minute {
		state.log().Warn("Node Hub connection failed", "node", node, "consecutive_failures", state.failures, "error", err)
		state.lastWarn = now
	}
}

func (state *reconnectLog) recovered(node string) {
	if state.failures == 0 {
		return
	}
	state.log().Info("Node Hub connection recovered", "node", node, "consecutive_failures", state.failures)
	state.failures, state.lastWarn = 0, time.Time{}
}
