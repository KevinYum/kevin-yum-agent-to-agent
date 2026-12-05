package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/gptrouter"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/release"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/runner"
)

func (node *Node) gptRouter() *gptrouter.Server {
	node.routerMu.Lock()
	defer node.routerMu.Unlock()
	if node.routerClosed {
		return nil
	}
	if node.routerChecked {
		return node.router
	}
	node.routerChecked = true
	path := node.CodexConfigPath
	if path == "" {
		path = filepath.Join(codexHome(), "config.toml")
	}
	config, err := gptrouter.LoadFromCodexConfig(path)
	if err != nil {
		return nil
	}
	config.OnMetric = node.routerMetric
	node.router, _ = gptrouter.New(config)
	if node.router != nil {
		data, err := os.ReadFile(filepath.Join(node.Directory, "room-ceilings.json"))
		if err == nil {
			err = json.Unmarshal(data, &node.roomCeilings)
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			slog.Warn("Cannot restore ModelHub room ceilings", "error", err)
			node.roomCeilings = nil
		}
		for roomID, ceiling := range node.roomCeilings {
			node.router.RestoreRoomCeiling(roomID, ceiling)
		}
	}
	return node.router
}

func (node *Node) RouterStatus() (gptrouter.RouterStatus, bool) {
	node.routerMu.Lock()
	defer node.routerMu.Unlock()
	if node.router == nil || node.routerClosed {
		return gptrouter.RouterStatus{}, false
	}
	return node.router.Status(), true
}

func (node *Node) closeRouter() {
	node.routerMu.Lock()
	node.routerClosed = true
	router := node.router
	node.routerMu.Unlock()
	if router != nil {
		_ = router.Close()
	}
}

func (node *Node) routerMetric(turnID, provider, modelName string, ok bool, tags gptrouter.MetricTags, at time.Time) {
	if err := node.persistRoomCeilings(); err != nil {
		slog.Warn("Cannot persist ModelHub room ceilings; will retry", "error", err)
	}
	if tags.Cancelled {
		return
	}
	if separator := strings.LastIndex(turnID, "#"); separator >= 0 && (turnID[separator+1:] == "0" || turnID[separator+1:] == "1") {
		turnID = turnID[:separator]
	}
	snapshot := model.RequestMetricSnapshot{Node: node.Name, RunEpoch: node.RunEpoch, TurnID: turnID,
		Runner: "codex", Provider: provider, Model: modelName, Minute: at.Unix() / 60 * 60}
	if ok {
		snapshot.OK = 1
	} else {
		snapshot.Err = 1
	}
	for _, tag := range []struct {
		set   bool
		count *int64
	}{
		{tags.FairShare, &snapshot.FairShare}, {tags.Queue, &snapshot.Queue},
		{tags.HTTP, &snapshot.HTTP}, {tags.Timeout, &snapshot.Timeout}, {tags.Quota, &snapshot.Quota},
		{tags.Other, &snapshot.Other},
	} {
		if tag.set {
			*tag.count = 1
		}
	}
	node.health.addRequest(snapshot)
	node.wake()
}

func (node *Node) persistRoomCeilings() error {
	node.routerMu.Lock()
	defer node.routerMu.Unlock()
	if node.router == nil {
		return nil
	}
	ceilings := node.router.RoomCeilings()
	if maps.Equal(ceilings, node.roomCeilings) {
		return nil
	}
	data, err := json.Marshal(ceilings)
	if err != nil {
		return err
	}
	if err := release.WriteAtomic(filepath.Join(node.Directory, "room-ceilings.json"), data, 0600); err != nil {
		return err
	}
	node.roomCeilings = ceilings
	return nil
}

func codexHome() string {
	if directory := os.Getenv("CODEX_HOME"); directory != "" {
		return directory
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".codex")
}

func findCodexRolloutPath(sessionID string) string {
	if sessionID == "" {
		return ""
	}
	paths, _ := filepath.Glob(filepath.Join(codexHome(), "sessions", "*", "*", "*", "rollout-*-"+sessionID+".jsonl"))
	var newest time.Time
	path := ""
	for _, candidate := range paths {
		if info, err := os.Stat(candidate); err == nil && (path == "" || info.ModTime().After(newest)) {
			path, newest = candidate, info.ModTime()
		}
	}
	return path
}

func resolveSlotPath(ref model.SessionRef) string {
	if ref.Path != "" {
		if _, err := os.Stat(ref.Path); err == nil {
			return ref.Path
		}
	}
	return findCodexRolloutPath(ref.ID)
}

func cloneSessionPool(pool *model.SessionPool) model.SessionPool {
	if pool == nil {
		return model.SessionPool{Slots: make(map[string]model.SessionRef)}
	}
	copy := *pool
	copy.Slots = maps.Clone(pool.Slots)
	return copy
}

func (node *Node) journalSessions(turnID string, updates []model.SessionUpdate) error {
	node.mu.Lock()
	defer node.mu.Unlock()
	record := node.records[turnID]
	record.SessionUpdates = append([]model.SessionUpdate(nil), updates...)
	return node.appendRecord(record)
}

func (node *Node) runRoutedCodex(ctx context.Context, start model.Start, executor runner.Runner, router *gptrouter.Server, onPID func(int, int) error) model.Result {
	pool := cloneSessionPool(start.SessionPool)
	var updates []model.SessionUpdate
	var result model.Result
	compactSlot := ""
	for attempt := range 2 {
		routeKey := fmt.Sprintf("%s#%d", start.TurnID, attempt)
		var update model.SessionUpdate
		var failover bool
		var reason string
		result, update, failover, reason = node.runCodexAttempt(ctx, start, executor, router, routeKey, attempt > 0, pool, updates, onPID)
		updates = append(updates, update)
		pool.Apply(update)
		if attempt == 1 && compactSlot != "" {
			cleared := model.SessionUpdate{Slot: compactSlot, Clear: true}
			updates = append(updates, cleared)
			pool.Apply(cleared)
		}
		if err := node.journalSessions(start.TurnID, updates); err != nil {
			node.fail(err)
			break
		}
		if attempt == 0 && result.Phase != model.Succeeded && ctx.Err() == nil && failover {
			if reason == "compact" {
				compactSlot = update.Slot
			}
			continue
		}
		break
	}
	result.SessionUpdates = updates
	return result
}

func (node *Node) runCodexAttempt(ctx context.Context, start model.Start, executor runner.Runner, router *gptrouter.Server,
	routeKey string, forceFerry bool, pool model.SessionPool, priorUpdates []model.SessionUpdate, onPID func(int, int) error) (model.Result, model.SessionUpdate, bool, string) {
	attemptCtx, attemptCancel := context.WithCancel(ctx)
	defer attemptCancel()
	binding := router.AssignTurn(routeKey, start.Agent.RoomID, start.Agent.RoleID, forceFerry, attemptCancel)
	defer router.ReleaseTurn(routeKey)
	slot := binding.Provider + ":" + binding.Model
	target := pool.Slots[slot]
	if start.SessionPool == nil && !forceFerry {
		target.ID = start.Agent.SessionID
	}
	attemptStart := start
	attemptStart.Agent.SessionID, attemptStart.Agent.Model = target.ID, binding.Model
	attemptStart.RouterBaseURL, attemptStart.RouterToken = router.BaseURL(routeKey), router.Token()
	if start.Guide != "" && (target.ID == "" || target.GuideHash != start.GuideHash) {
		attemptStart.Prompt = start.Guide + "\n\n" + attemptStart.Prompt
	}
	var source model.SessionRef
	for sourceSlot, ref := range pool.Slots {
		if sourceSlot != slot && (ref.ID != "" || ref.Path != "") && ref.ProgressSeq > source.ProgressSeq {
			source = ref
		}
	}
	sourceID := source.ID
	if sourceID == "" {
		sourceID = source.Path
	}
	handoffID := ""
	var handoffSeq int64
	if source.ProgressSeq > 0 && (target.ID == "" || source.ProgressSeq > target.ProgressSeq) && (source.Node == "" || source.Node == node.Name) &&
		(target.ID == "" || target.HandoffFromID != sourceID || target.HandoffFromSeq < source.ProgressSeq) {
		if path := resolveSlotPath(source); path != "" {
			attemptStart.Prompt = fmt.Sprintf("[会话交接] 你之前在另一模型通道的会话中推进过任务（加密上下文不互通）。请先只读本机记录 %s 末尾的近期内容（关注 message / function_call / function_call_output），接着未完成的工作继续，勿重复已完成的操作。\n\n%s", path, attemptStart.Prompt)
			handoffID, handoffSeq = sourceID, source.ProgressSeq
		}
	}
	priorUpdates = append([]model.SessionUpdate(nil), priorUpdates...)
	active := true
	captured := model.SessionUpdate{Slot: slot, ID: target.ID, Path: target.Path, Node: node.Name}
	journal := func(sessionID string, progress bool) bool {
		node.mu.Lock()
		if !active {
			node.mu.Unlock()
			return false
		}
		if sessionID != "" {
			captured.ID, captured.Path = sessionID, findCodexRolloutPath(sessionID)
		}
		if progress {
			captured.MadeProgress = true
			captured.HandoffFromID, captured.HandoffFromSeq = handoffID, handoffSeq
			captured.GuideHash = start.GuideHash
		}
		record := node.records[start.TurnID]
		record.SessionUpdates = append(append([]model.SessionUpdate(nil), priorUpdates...), captured)
		err := node.appendRecord(record)
		node.mu.Unlock()
		if err != nil {
			node.fail(err)
			attemptCancel()
		}
		return true
	}
	onSession, onProgress := executor.OnSession, executor.OnProgress
	executor.OnSession = func(sessionID string) {
		if journal(sessionID, false) && onSession != nil {
			onSession(sessionID)
		}
	}
	executor.OnProgress = func() {
		if journal("", true) && onProgress != nil {
			onProgress()
		}
	}
	result := executor.Run(attemptCtx, attemptStart, onPID)
	node.mu.Lock()
	active = false
	capturedPath := captured.Path
	node.mu.Unlock()
	if result.SessionID == "" && !result.ClearSession {
		result.SessionID = target.ID
	}
	path := target.Path
	if result.ClearSession {
		path = capturedPath
	}
	if result.SessionID != "" && (path == "" || result.SessionID != target.ID) {
		path = findCodexRolloutPath(result.SessionID)
	}
	update := model.SessionUpdate{Slot: slot, ID: result.SessionID, Path: path, Node: node.Name,
		MadeProgress: result.MadeProgress, Clear: result.ClearSession}
	if result.Phase == model.Succeeded || result.MadeProgress {
		update.HandoffFromID, update.HandoffFromSeq = handoffID, handoffSeq
		update.GuideHash = start.GuideHash
	}
	failover, reason := router.TakeFailover(routeKey)
	return result, update, failover, reason
}
