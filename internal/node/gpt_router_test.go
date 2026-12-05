package node

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/gptrouter"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

const sessionCLI = `
python3 - "$@" <<'PY'
import json, os, pathlib, sys, time, urllib.error, urllib.request
args = sys.argv[1:]
model = args[args.index('--model') + 1]
provider = 'model_hub' if model == 'gpt-6-astra' else 'ferry'
resume = args[-2] if args[1] == 'resume' else ''
session = resume or provider + '-session'
home = pathlib.Path(os.environ['CODEX_HOME'])
with (home / 'attempts.jsonl').open('a') as out:
    out.write(json.dumps({'model': model, 'resume': resume, 'prompt': args[-1], 'pid': os.getpid()}) + '\n')
rollout = home / 'sessions/2026/12/05' / ('rollout-test-' + session + '.jsonl')
rollout.parent.mkdir(parents=True, exist_ok=True)
with rollout.open('a') as out:
    out.write('{"type":"message","text":"recent context"}\n')
print(json.dumps({'type': 'thread.started', 'thread_id': session}), flush=True)
if 'WAIT_FOR_CANCEL' in args[-1]:
    time.sleep(30)
if provider == 'ferry' and 'NO_PROGRESS' in args[-1]:
    print('{"type":"error","message":"upstream unavailable"}', flush=True)
    sys.exit(1)
print('{"type":"item.started","item":{"type":"command_execution"}}', flush=True)
if 'WAIT_AFTER_PROGRESS' in args[-1]:
    time.sleep(30)
endpoint = os.environ.get('SESSION_TEST_ENDPOINT')
if endpoint:
    base = next(json.loads(arg.split('=', 1)[1]) for arg in args if arg.startswith('model_providers.a2a_gpt.base_url='))
    request = urllib.request.Request(base + '/' + endpoint, data=b'{}', headers={'Authorization': 'Bearer ' + os.environ['A2A_GPT_ROUTER_KEY']})
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            response.read()
    except urllib.error.HTTPError:
        time.sleep(10)
print('{"type":"item.completed","item":{"type":"agent_message","text":"done"}}', flush=True)
print('{"type":"turn.completed"}', flush=True)
PY
`

func sessionNode(t *testing.T, primary http.HandlerFunc) *Node {
	t.Helper()
	t.Setenv("CODEX_HOME", t.TempDir())
	success := func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(writer, "data: {\"type\":\"response.completed\"}\n\n")
	}
	if primary == nil {
		primary = success
	}
	primaryServer, ferryServer := httptest.NewServer(primary), httptest.NewServer(http.HandlerFunc(success))
	t.Cleanup(primaryServer.Close)
	t.Cleanup(ferryServer.Close)
	executor, err := Open("mac", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(executor.Shutdown)
	executor.CodexConfigPath = filepath.Join(t.TempDir(), "config.toml")
	config := fmt.Sprintf(`[model_providers.model_hub]
base_url = %q
http_headers = { Authorization = "Bearer fixture" }
[model_providers.ferry]
base_url = %q
http_headers = { Authorization = "Bearer fixture" }
[a2a_gpt_router]
max_inflight = 1
`, primaryServer.URL, ferryServer.URL)
	if err := os.WriteFile(executor.CodexConfigPath, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	executor.Runner.Executables = map[string]string{"codex": testScript(t, sessionCLI)}
	executor.Runner.Grace = time.Millisecond
	return executor
}

type sessionAttempt struct {
	Model  string `json:"model"`
	Resume string `json:"resume"`
	Prompt string `json:"prompt"`
	PID    int    `json:"pid"`
}

func sessionAttempts(t *testing.T) []sessionAttempt {
	t.Helper()
	file, err := os.Open(filepath.Join(codexHome(), "attempts.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var attempts []sessionAttempt
	decoder := json.NewDecoder(file)
	for {
		var attempt sessionAttempt
		if err := decoder.Decode(&attempt); err == io.EOF {
			return attempts
		} else if err != nil {
			t.Fatal(err)
		}
		attempts = append(attempts, attempt)
	}
}

func runSessionTurn(t *testing.T, executor *Node, turnID, prompt string, pool *model.SessionPool) model.Result {
	t.Helper()
	start := model.Start{TurnID: turnID, Prompt: prompt, SessionPool: pool, Guide: "PER-SLOT GUIDE", GuideHash: "guide-v1",
		Agent: model.Agent{Node: executor.Name, RoomID: "room", RoleID: "worker", Runner: "codex", Provider: "auto"}}
	if err := executor.Start(context.Background(), start); err != nil {
		t.Fatal(err)
	}
	var result model.Result
	eventually(t, func() bool {
		for _, candidate := range executor.Inventory().Results {
			if candidate.TurnID == turnID {
				result = candidate
				return true
			}
		}
		return false
	})
	if err := executor.Ack(turnID, 0); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestCodexFailoverKeepsBothSessionsAndHandsOffJSONL(t *testing.T) {
	for _, endpoint := range []string{"responses", "responses/compact"} {
		for _, ferryID := range []string{"", "ferry-existing"} {
			t.Run(endpoint+"/"+ferryID, func(t *testing.T) {
				executor := sessionNode(t, func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(503) })
				t.Setenv("SESSION_TEST_ENDPOINT", endpoint)
				pool := &model.SessionPool{Slots: map[string]model.SessionRef{
					"model_hub:gpt-6-astra":      {ID: "primary-existing", GuideHash: "guide-v1"},
					"ferry:ferry-gpt-6-astra-ap": {ID: ferryID},
				}}
				result := runSessionTurn(t, executor, "failover", "continue", pool)
				wantUpdates := 2
				if endpoint == "responses/compact" {
					wantUpdates = 3
				}
				if result.Phase != model.Succeeded || len(result.SessionUpdates) != wantUpdates {
					t.Fatal(result)
				}
				primary, ferry := result.SessionUpdates[0], result.SessionUpdates[1]
				if primary.Slot != "model_hub:gpt-6-astra" || primary.ID != "primary-existing" || primary.Path == "" || !primary.MadeProgress ||
					ferry.Slot != "ferry:ferry-gpt-6-astra-ap" || ferry.HandoffFromID != primary.ID || ferry.HandoffFromSeq != 1 || ferry.GuideHash != "guide-v1" {
					t.Fatal(primary, ferry)
				}
				attempts := sessionAttempts(t)
				if len(attempts) != 2 || attempts[0].PID == attempts[1].PID || attempts[0].Resume != "primary-existing" || attempts[1].Resume != ferryID ||
					attempts[1].Model != "ferry-gpt-6-astra-ap" || !strings.Contains(attempts[1].Prompt, "[会话交接]") ||
					!strings.Contains(attempts[1].Prompt, primary.Path) || !strings.Contains(attempts[1].Prompt, "PER-SLOT GUIDE") ||
					strings.Contains(attempts[0].Prompt, "PER-SLOT GUIDE") {
					t.Fatal(attempts)
				}
				if pool.LastSeq != 0 || pool.Slots[primary.Slot].Path != "" {
					t.Fatal("Node mutated the dispatched pool")
				}
				if router := executor.gptRouter(); router.Status().TotalFailover != 1 || len(router.RoomCeilings()) != 0 {
					t.Fatal(router.Status(), router.RoomCeilings())
				}
				if endpoint == "responses/compact" {
					if clear := result.SessionUpdates[2]; !clear.Clear || clear.Slot != primary.Slot {
						t.Fatal("compact did not clear the oversized primary session", clear)
					}
					for _, update := range result.SessionUpdates {
						pool.Apply(update)
					}
					ref := pool.Slots[primary.Slot]
					if ref.ID != "" || ref.GuideHash != "" || ref.Path != primary.Path || ref.ProgressSeq != 1 {
						t.Fatal("compact discarded the handoff source", ref)
					}
					t.Setenv("SESSION_TEST_ENDPOINT", "")
					if next := runSessionTurn(t, executor, "after-compact", "continue", pool); next.Phase != model.Succeeded {
						t.Fatal(next)
					}
					if next := sessionAttempts(t)[2]; next.Resume != "" || next.Model != "gpt-6-astra" || !strings.Contains(next.Prompt, ferry.Path) || !strings.Contains(next.Prompt, "PER-SLOT GUIDE") {
						t.Fatal("oversized session was resumed after compact", next)
					}
				}
			})
		}
	}
}

func TestCodexSameProviderResumeAndProgressBasedReturnHandoff(t *testing.T) {
	for _, ferryProgress := range []bool{false, true} {
		t.Run(fmt.Sprint(ferryProgress), func(t *testing.T) {
			executor := sessionNode(t, nil)
			pool := &model.SessionPool{}
			apply := func(result model.Result) {
				for _, update := range result.SessionUpdates {
					pool.Apply(update)
				}
			}
			apply(runSessionTurn(t, executor, "first", "continue", pool))
			apply(runSessionTurn(t, executor, "same", "continue", pool))
			attempts := sessionAttempts(t)
			if attempts[1].Resume != "model_hub-session" || attempts[1].Prompt != "continue" {
				t.Fatal("same-provider session was reset or reinjected", attempts)
			}
			router := executor.gptRouter()
			router.AssignTurn("blocker", "other", "worker", false, nil)
			prompt := "continue"
			if !ferryProgress {
				prompt = "NO_PROGRESS"
			}
			apply(runSessionTurn(t, executor, "ferry", prompt, pool))
			if ferryProgress {
				apply(runSessionTurn(t, executor, "ferry-same", "continue", pool))
				if same := sessionAttempts(t)[3]; same.Resume != "ferry-session" || same.Prompt != "continue" {
					t.Fatal("same-provider Ferry turn repeated handoff", same)
				}
			}
			router.ReleaseTurn("blocker")
			apply(runSessionTurn(t, executor, "return", "continue", pool))
			attempts = sessionAttempts(t)
			back := attempts[len(attempts)-1]
			if back.Resume != "model_hub-session" || strings.Contains(back.Prompt, "[会话交接]") != ferryProgress || strings.Contains(back.Prompt, "PER-SLOT GUIDE") {
				t.Fatal("return handoff did not follow actual progress", back)
			}
			if ferryProgress && !strings.Contains(back.Prompt, pool.Slots["ferry:ferry-gpt-6-astra-ap"].Path) {
				t.Fatal(back)
			}
			apply(runSessionTurn(t, executor, "same-again", "continue", pool))
			attempts = sessionAttempts(t)
			if last := attempts[len(attempts)-1]; last.Resume != "model_hub-session" || last.Prompt != "continue" {
				t.Fatal("handoff repeated on same-provider continuation", last)
			}
		})
	}
}

func TestCodexHandoffSkipsMissingRemoteOrAlreadyConsumedSource(t *testing.T) {
	for _, scenario := range []string{"missing", "remote", "already-consumed"} {
		t.Run(scenario, func(t *testing.T) {
			executor := sessionNode(t, nil)
			source := model.SessionRef{ID: "other", Node: executor.Name, ProgressSeq: 2, Path: filepath.Join(t.TempDir(), "source.jsonl")}
			target := model.SessionRef{ID: "primary", ProgressSeq: 1, GuideHash: "guide-v1"}
			if scenario != "missing" {
				if err := os.WriteFile(source.Path, []byte("{}\n"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if scenario == "remote" {
				source.Node = "boe-cn"
			}
			if scenario == "already-consumed" {
				target.HandoffFromID, target.HandoffFromSeq = source.ID, source.ProgressSeq
			}
			pool := &model.SessionPool{LastSeq: 2, Slots: map[string]model.SessionRef{"legacy": source, "model_hub:gpt-6-astra": target}}
			if result := runSessionTurn(t, executor, "skip", "continue", pool); result.Phase != model.Succeeded || result.SessionUpdates[0].HandoffFromID != "" {
				t.Fatal(result)
			}
			if attempt := sessionAttempts(t)[0]; attempt.Prompt != "continue" || attempt.Resume != "primary" {
				t.Fatal(attempt)
			}
		})
	}
}

func TestCodexDuplicateStartAndCrashSessionJournal(t *testing.T) {
	executor := sessionNode(t, nil)
	seen := make(chan RunRecord, 1)
	executor.Runner.OnSession = func(_ string) {
		executor.mu.Lock()
		seen <- executor.records["waiting"]
		executor.mu.Unlock()
	}
	start := model.Start{TurnID: "waiting", Prompt: "WAIT_FOR_CANCEL", Agent: model.Agent{
		Node: "mac", RoomID: "room", RoleID: "worker", Runner: "codex", Provider: "auto"}}
	if err := executor.Start(context.Background(), start); err != nil {
		t.Fatal(err)
	}
	var captured RunRecord
	select {
	case captured = <-seen:
	case <-time.After(5 * time.Second):
		t.Fatal("thread.started was not journaled immediately")
	}
	if len(captured.SessionUpdates) != 1 || captured.SessionUpdates[0].ID != "model_hub-session" || captured.SessionUpdates[0].Path == "" {
		t.Fatal(captured)
	}
	for range 3 {
		if err := executor.Start(context.Background(), start); err != nil {
			t.Fatal(err)
		}
	}
	if len(sessionAttempts(t)) != 1 || executor.gptRouter().Status().TotalOverflow != 0 {
		t.Fatal("duplicate Start assigned an extra router slot or process")
	}
	if err := executor.Cancel(start.TurnID, 0); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return len(executor.Inventory().Results) == 1 })
	if result := executor.Inventory().Results[0]; result.Phase != model.Interrupted || len(result.SessionUpdates) != 1 {
		t.Fatal("user cancellation incorrectly retried", result)
	}
	crashDirectory := t.TempDir()
	captured.PID, captured.PGID = 0, 0
	data, err := json.Marshal(captured)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(crashDirectory, "runs.jsonl"), append(data, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	recovered, err := Open("mac", crashDirectory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(recovered.Shutdown)
	result := recovered.Inventory().Results[0]
	if result.Reason != "node_crashed" || result.SessionID != "model_hub-session" || len(result.SessionUpdates) != 1 || result.SessionUpdates[0] != captured.SessionUpdates[0] {
		t.Fatal(result)
	}
}

func TestCodexFailoverRetriesOnlyOnceAndJournalsBothSegments(t *testing.T) {
	executor := sessionNode(t, func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(503) })
	t.Setenv("SESSION_TEST_ENDPOINT", "responses")
	var journals []RunRecord
	executor.Runner.OnSession = func(_ string) {
		executor.mu.Lock()
		journals = append(journals, executor.records["fail-both"])
		executor.mu.Unlock()
	}
	result := runSessionTurn(t, executor, "fail-both", "NO_PROGRESS", nil)
	if result.Phase != model.Failed || len(result.SessionUpdates) != 2 || len(sessionAttempts(t)) != 2 || len(journals) != 2 {
		t.Fatal(result, journals)
	}
	if updates := journals[1].SessionUpdates; len(updates) != 2 || updates[0].ID != "model_hub-session" || !updates[0].MadeProgress || updates[1].ID != "ferry-session" {
		t.Fatal("second thread.started lost the first segment", updates)
	}
}

func TestCodexRolloutLookupUsesCodexHomeAndNewestFile(t *testing.T) {
	t.Setenv("CODEX_HOME", t.TempDir())
	directory := filepath.Join(codexHome(), "sessions", "2026", "12", "05")
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	for index := range 2 {
		path := filepath.Join(directory, fmt.Sprintf("rollout-%d-session.jsonl", index))
		if err := os.WriteFile(path, []byte("{}\n"), 0600); err != nil {
			t.Fatal(err)
		}
		at := time.Unix(int64(index+1), 0)
		if err := os.Chtimes(path, at, at); err != nil {
			t.Fatal(err)
		}
	}
	want := filepath.Join(directory, "rollout-1-session.jsonl")
	if got := resolveSlotPath(model.SessionRef{ID: "session", Path: "/missing.jsonl"}); got != want || findCodexRolloutPath("") != "" {
		t.Fatal(got)
	}
	older := filepath.Join(directory, "rollout-0-session.jsonl")
	if got := resolveSlotPath(model.SessionRef{ID: "session", Path: older}); got != older {
		t.Fatal(got)
	}
}

func TestCodexLegacyHandoffAndChangedGuide(t *testing.T) {
	executor := sessionNode(t, nil)
	path := filepath.Join(codexHome(), "legacy.jsonl")
	if err := os.WriteFile(path, []byte("{}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	pool := &model.SessionPool{LastSeq: 1, LastSlot: "legacy", Slots: map[string]model.SessionRef{
		"legacy":                {ID: "mixed-old", Path: path, ProgressSeq: 1, Node: "mac"},
		"model_hub:gpt-6-astra": {ID: "primary", GuideHash: "old-guide"},
	}}
	result := runSessionTurn(t, executor, "legacy-handoff", "continue", pool)
	if result.Phase != model.Succeeded || result.SessionUpdates[0].HandoffFromID != "mixed-old" || result.SessionUpdates[0].GuideHash != "guide-v1" {
		t.Fatal(result)
	}
	attempt := sessionAttempts(t)[0]
	if attempt.Resume != "primary" || !strings.Contains(attempt.Prompt, path) || !strings.Contains(attempt.Prompt, "PER-SLOT GUIDE") {
		t.Fatal(attempt)
	}
}

func TestCodexInvalidOrDrainingStartNeverInitializesRouter(t *testing.T) {
	executor := sessionNode(t, nil)
	start := model.Start{Agent: model.Agent{Node: "mac", Runner: "codex", Provider: "auto"}}
	if err := executor.Start(context.Background(), start); err == nil || executor.routerChecked {
		t.Fatal("invalid Start initialized router", err)
	}
	start.TurnID = "wrong-node"
	start.Agent.Node = "boe-cn"
	if err := executor.Start(context.Background(), start); err == nil || executor.routerChecked {
		t.Fatal("wrong-node Start initialized router", err)
	}
	start.Agent.Node = "mac"
	executor.upgrade.Phase = "draining"
	if err := executor.Start(context.Background(), start); err != ErrDraining || executor.routerChecked {
		t.Fatal("draining Start initialized router", err)
	}
}

func TestCodexOldHubWithoutPoolResumesAcrossTurns(t *testing.T) {
	executor := sessionNode(t, nil)
	for index := range 3 {
		start := model.Start{TurnID: fmt.Sprintf("old-hub-%d", index), Prompt: "continue", Agent: model.Agent{
			Node: "mac", RoomID: "room", RoleID: "worker", Runner: "codex", Provider: "auto", SessionID: "original-session"}}
		if err := executor.Start(context.Background(), start); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() bool { return len(executor.Inventory().Results) == 1 })
		result := executor.Inventory().Results[0]
		if result.SessionID != "original-session" || result.Phase != model.Succeeded {
			t.Fatal(result)
		}
		if err := executor.Ack(start.TurnID, 0); err != nil {
			t.Fatal(err)
		}
	}
	for _, attempt := range sessionAttempts(t) {
		if attempt.Resume != "original-session" || attempt.Prompt != "continue" {
			t.Fatal("old Hub session was reset or handed off again", attempt)
		}
	}
}

func TestNodeAdvertisesSessionPoolOnlyWithUsableRouter(t *testing.T) {
	for _, scenario := range []string{"ready", "missing", "invalid", "auth-failure"} {
		t.Run(scenario, func(t *testing.T) {
			executor := sessionNode(t, nil)
			switch scenario {
			case "missing":
				if err := os.Remove(executor.CodexConfigPath); err != nil {
					t.Fatal(err)
				}
			case "invalid", "auth-failure":
				data := "not valid TOML = ["
				if scenario == "auth-failure" {
					data = `[model_providers.model_hub]
base_url = "http://127.0.0.1:1"
auth = { command = "false" }
[model_providers.ferry]
base_url = "http://127.0.0.1:1"
http_headers = { Authorization = "Bearer fixture" }
`
				}
				if err := os.WriteFile(executor.CodexConfigPath, []byte(data), 0600); err != nil {
					t.Fatal(err)
				}
			}
			inventory := executor.Inventory()
			for _, capability := range []string{model.GPTRouterV1, model.CodexSessionPoolV1} {
				if slices.Contains(inventory.Caps, capability) != (scenario == "ready") {
					t.Fatal(scenario, inventory.Caps)
				}
			}
		})
	}
}

func TestRoomCeilingIOFailureDoesNotFailNodeAndWriteRetries(t *testing.T) {
	executor := sessionNode(t, nil)
	path := filepath.Join(executor.Directory, "room-ceilings.json")
	if err := os.WriteFile(path, []byte(`{"room":2,"broken":`), 0600); err != nil {
		t.Fatal(err)
	}
	if inventory := executor.Inventory(); !slices.Contains(inventory.Caps, model.CodexSessionPoolV1) || len(executor.gptRouter().RoomCeilings()) != 0 {
		t.Fatal("corrupt ceilings disabled the router", inventory)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	executor.gptRouter().RestoreRoomCeiling("room", 2)
	executor.routerMetric("original#part#0", "model_hub", "gpt-6-astra", false, gptrouter.MetricTags{HTTP: true}, time.Now())
	if executor.gptRouter().RoomCeilings()["room"] != 2 || len(executor.roomCeilings) != 0 {
		t.Fatal("failed write discarded memory state or consumed retry")
	}
	select {
	case err := <-executor.failures:
		t.Fatal("ceiling IO failure crashed Node", err)
	default:
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	executor.routerMetric("original#part#1", "ferry", "ferry-gpt-6-astra-ap", true, gptrouter.MetricTags{}, time.Now())
	data, err := os.ReadFile(path)
	if err != nil || string(data) != `{"room":2}` {
		t.Fatal("ceiling persistence did not retry", string(data), err)
	}
	for _, snapshot := range executor.health.pending(time.Now(), false) {
		if snapshot.TurnID != "original#part" {
			t.Fatal("attempt route key leaked into metrics", snapshot)
		}
	}
}

func TestCodexProgressIsJournaledBeforeCrash(t *testing.T) {
	executor := sessionNode(t, nil)
	progress := make(chan RunRecord, 1)
	executor.Runner.OnProgress = func() {
		executor.mu.Lock()
		progress <- executor.records["progress-crash"]
		executor.mu.Unlock()
	}
	start := model.Start{TurnID: "progress-crash", Prompt: "WAIT_AFTER_PROGRESS", SessionPool: &model.SessionPool{},
		Agent: model.Agent{Node: "mac", RoomID: "room", RoleID: "worker", Runner: "codex", Provider: "auto"}}
	if err := executor.Start(context.Background(), start); err != nil {
		t.Fatal(err)
	}
	var record RunRecord
	select {
	case record = <-progress:
	case <-time.After(5 * time.Second):
		t.Fatal("first progress was not journaled")
	}
	if len(record.SessionUpdates) != 1 || !record.SessionUpdates[0].MadeProgress || record.SessionUpdates[0].ID != "model_hub-session" {
		t.Fatal(record)
	}
	if err := executor.Cancel(start.TurnID, 0); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return len(executor.Inventory().Results) == 1 })
	directory := t.TempDir()
	record.PID, record.PGID = 0, 0
	data, _ := json.Marshal(record)
	if err := os.WriteFile(filepath.Join(directory, "runs.jsonl"), append(data, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	recovered, err := Open("mac", directory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(recovered.Shutdown)
	recovered.CodexConfigPath = filepath.Join(t.TempDir(), "missing")
	result := recovered.Inventory().Results[0]
	if result.Reason != "node_crashed" || len(result.SessionUpdates) != 1 || !result.SessionUpdates[0].MadeProgress {
		t.Fatal("crash recovery lost captured progress", result)
	}
}

func TestCodexSuccessfulAttemptDoesNotRetryLateFailover(t *testing.T) {
	executor := sessionNode(t, nil)
	router := executor.gptRouter()
	router.AssignTurn("success#0", "room", "worker", false, nil)
	executor.Runner.OnProgress = func() {
		request, _ := http.NewRequest(http.MethodPost, router.BaseURL("success#0")+"/responses/compact", strings.NewReader(`{}`))
		request.Header.Set("Authorization", "Bearer "+router.Token())
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Error(err)
			return
		}
		_, _ = io.Copy(io.Discard, response.Body)
		response.Body.Close()
		if response.StatusCode != 503 {
			t.Error(response.StatusCode)
		}
	}
	result := runSessionTurn(t, executor, "success", "continue", &model.SessionPool{})
	if result.Phase != model.Succeeded || len(result.SessionUpdates) != 1 || len(sessionAttempts(t)) != 1 || router.Status().TotalFailover != 1 {
		t.Fatal("successful work was retried", result, router.Status())
	}
}

func TestCodexClearedSlotRemainsReadableForHandoff(t *testing.T) {
	executor := sessionNode(t, nil)
	path := filepath.Join(codexHome(), "cleared.jsonl")
	if err := os.WriteFile(path, []byte("{}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	pool := &model.SessionPool{LastSeq: 2, Slots: map[string]model.SessionRef{
		"ferry:ferry-gpt-6-astra-ap": {ID: "oversized", Path: path, Node: "mac", ProgressSeq: 2, GuideHash: "old"},
	}}
	pool.Apply(model.SessionUpdate{Slot: "ferry:ferry-gpt-6-astra-ap", Clear: true})
	result := runSessionTurn(t, executor, "read-cleared", "continue", pool)
	if result.Phase != model.Succeeded || result.SessionUpdates[0].HandoffFromID != path || result.SessionUpdates[0].HandoffFromSeq != 2 {
		t.Fatal(result)
	}
	if attempt := sessionAttempts(t)[0]; !strings.Contains(attempt.Prompt, path) || !strings.Contains(attempt.Prompt, "[会话交接]") {
		t.Fatal("cleared slot lost its readable history", attempt)
	}
}

func TestRoomCeilingPersistsAcrossNodeRestart(t *testing.T) {
	executor := sessionNode(t, func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(503) })
	data, err := os.ReadFile(executor.CodexConfigPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(executor.CodexConfigPath, []byte(strings.ReplaceAll(string(data), "max_inflight = 1", "max_inflight = 5")), 0600); err != nil {
		t.Fatal(err)
	}
	router := executor.gptRouter()
	for index := range 4 {
		id := fmt.Sprint(index)
		if !router.AssignTurn(id, "room", id, false, nil).Primary {
			t.Fatal("primary assignment failed")
		}
	}
	for index := range 2 {
		request, _ := http.NewRequest(http.MethodPost, router.BaseURL(fmt.Sprint(index))+"/responses", strings.NewReader(`{}`))
		request.Header.Set("Authorization", "Bearer "+router.Token())
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, response.Body)
		response.Body.Close()
		if response.StatusCode != 503 {
			t.Fatal(response.StatusCode)
		}
	}
	if router.RoomCeilings()["room"] != 3 {
		t.Fatal(router.RoomCeilings())
	}
	executor.Shutdown()
	restarted, err := Open("mac", executor.Directory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restarted.Shutdown)
	restarted.CodexConfigPath = executor.CodexConfigPath
	router = restarted.gptRouter()
	router.RestoreRoomCeiling("room", 4)
	if router.RoomCeilings()["room"] != 3 {
		t.Fatal("restart increased room ceiling", router.RoomCeilings())
	}
	for index := range 4 {
		binding := router.AssignTurn(fmt.Sprint(index), "room", fmt.Sprint(index), false, nil)
		if binding.Primary != (index < 3) {
			t.Fatal(index, binding)
		}
	}
	for _, ceiling := range []int{2, 1, 0} {
		router.RestoreRoomCeiling("room", ceiling)
		if err := restarted.persistRoomCeilings(); err != nil {
			t.Fatal(err)
		}
		restarted.Shutdown()
		restarted, err = Open("mac", executor.Directory)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(restarted.Shutdown)
		restarted.CodexConfigPath = executor.CodexConfigPath
		router = restarted.gptRouter()
		router.RestoreRoomCeiling("room", 4)
		if got := router.RoomCeilings()["room"]; got != ceiling {
			t.Fatal("restart raised persisted ceiling", ceiling, got)
		}
	}
}

func TestNodeRouterEndToEndAndRuntimeSecrecy(t *testing.T) {
	var calls atomic.Int32
	primary := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if calls.Add(1) == 1 {
			writer.WriteHeader(503)
			return
		}
		writer.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(writer, "data: {\"type\":\"response.completed\"}\n\n")
	}))
	defer primary.Close()
	fallback := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(writer, "data: {\"type\":\"response.completed\"}\n\n")
	}))
	defer fallback.Close()
	directory := t.TempDir()
	config := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(config, []byte(fmt.Sprintf(`
[model_providers.model_hub]
base_url = %q
http_headers = { Authorization = "Bearer fixture-primary" }
[model_providers.ferry]
base_url = %q
http_headers = { Authorization = "Bearer fixture-fallback" }
`, primary.URL, fallback.URL)), 0600); err != nil {
		t.Fatal(err)
	}
	executor, err := Open("boe-cn", directory)
	if err != nil {
		t.Fatal(err)
	}
	defer executor.Shutdown()
	executor.CodexConfigPath = config
	executor.Runner.Executables = map[string]string{"codex": testScript(t, `
python3 - "$@" <<'PY'
import json, os, subprocess, sys, urllib.request
base = next(json.loads(arg.split("=", 1)[1]) for arg in sys.argv if arg.startswith("model_providers.a2a_gpt.base_url="))
child = '''
import os, sys, urllib.request
request = urllib.request.Request(sys.argv[1]+"/responses", data=b'{"model":"original","store":false,"previous_response_id":null}', headers={"Authorization":"Bearer "+os.environ["A2A_GPT_ROUTER_KEY"]})
with urllib.request.urlopen(request, timeout=5) as response:
    assert b"response.completed" in response.read()
'''
for index in range(3):
    subprocess.run([sys.executable, "-c", child, base], check=True)
print('{"type":"item.completed","item":{"id":"one","type":"agent_message","text":"done"}}')
print('{"type":"turn.completed"}')
PY
`)}
	start := model.Start{TurnID: "exact-turn", Agent: model.Agent{Node: "boe-cn", Runner: "codex", Provider: "auto"}}
	if err := executor.Start(context.Background(), start); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return len(executor.Inventory().Results) == 1 })
	if result := executor.Inventory().Results[0]; result.Phase != model.Succeeded {
		t.Fatal(result)
	}
	snapshots := executor.health.pending(time.Now(), false)
	var primaryOK, primaryErr, ferryOK int64
	for _, snapshot := range snapshots {
		if snapshot.TurnID != start.TurnID || snapshot.Node != executor.Name || snapshot.RunEpoch != executor.RunEpoch {
			t.Fatal(snapshot)
		}
		switch snapshot.Provider {
		case "model_hub":
			primaryOK += snapshot.OK
			primaryErr += snapshot.Err
			if snapshot.Model != "gpt-6-astra" || snapshot.HTTP != 1 {
				t.Fatal(snapshot)
			}
		case "ferry":
			ferryOK += snapshot.OK
			if snapshot.Model != "ferry-gpt-6-astra-ap" {
				t.Fatal(snapshot)
			}
		default:
			t.Fatal("estimated provider in exact metrics", snapshot)
		}
	}
	if primaryOK != 0 || primaryErr != 1 || ferryOK != 3 {
		t.Fatal("expected the replacement process to stay on Ferry", snapshots)
	}
	database, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "metrics.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	for range 2 {
		if err := database.UpsertRequestMetrics(context.Background(), snapshots); err != nil {
			t.Fatal(err)
		}
	}
	var storedOK, storedErr int64
	if err := database.ReadDB.QueryRow("SELECT SUM(ok),SUM(err) FROM model_request_metrics_1m").Scan(&storedOK, &storedErr); err != nil ||
		storedOK != 3 || storedErr != 1 {
		t.Fatal("exact metrics lost or duplicated in SQLite", storedOK, storedErr, err)
	}
	status, enabled := executor.RouterStatus()
	if !enabled || status.TotalPrimary != 1 || status.TotalFailover != 1 {
		t.Fatal(status, enabled)
	}
	secret := executor.router.Token()
	if err := filepath.WalkDir(directory, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if strings.Contains(string(data), secret) || strings.Contains(string(data), executor.router.BaseURL(start.TurnID)) {
			t.Error("runtime router credential or endpoint persisted")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	executor.Shutdown()
	if _, enabled := executor.RouterStatus(); enabled {
		t.Fatal("router survived shutdown")
	}
}

func TestNodeRouterMissingConfigAndExplicitProvider(t *testing.T) {
	for _, provider := range []string{"auto", "", "ferry", "model_hub"} {
		t.Run(provider, func(t *testing.T) {
			executor, err := Open("mac", t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer executor.Shutdown()
			executor.CodexConfigPath = filepath.Join(t.TempDir(), "missing-config")
			executor.Runner.Executables = map[string]string{"codex": testScript(t, `printf '%s\n' '{"type":"turn.completed"}'`)}
			if err := executor.Start(context.Background(), model.Start{TurnID: "turn",
				Agent: model.Agent{Node: "mac", Runner: "codex", Provider: provider}}); err != nil {
				t.Fatal(err)
			}
			eventually(t, func() bool { return len(executor.Inventory().Results) == 1 })
			if result := executor.Inventory().Results[0]; result.Phase != model.Succeeded {
				t.Fatal(result)
			}
			if _, enabled := executor.RouterStatus(); enabled {
				t.Fatal("explicit provider started router or missing config failed open")
			}
		})
	}
}

func TestRouterMetricCumulativeBucketsAndReplay(t *testing.T) {
	executor := &Node{Name: "boe-cn", RunEpoch: "epoch", notify: make(chan struct{}, 1)}
	now := time.Now()
	var workers sync.WaitGroup
	for range 100 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			executor.routerMetric("turn", "model_hub", "gpt-6-astra", true, gptrouter.MetricTags{}, now)
		}()
	}
	workers.Wait()
	initial := executor.health.pending(now, false)
	if len(initial) != 1 || initial[0].OK != 100 {
		t.Fatal(initial)
	}
	executor.routerMetric("turn", "model_hub", "gpt-6-astra", false, gptrouter.MetricTags{Queue: true}, now)
	executor.health.ack(initial)
	updated := executor.health.pending(now, false)
	if len(updated) != 1 || updated[0].OK != 100 || updated[0].Err != 1 || updated[0].Queue != 1 {
		t.Fatal(updated)
	}
	executor.health.ack(updated)
	if len(executor.health.pending(now, false)) != 0 || len(executor.health.pending(now, true)) != 1 {
		t.Fatal("ACK/replay failed")
	}
	executor.routerMetric("cancelled", "ferry", "fallback", false, gptrouter.MetricTags{Cancelled: true}, now)
	if len(executor.health.pending(now, true)) != 1 {
		t.Fatal("cancellation counted as model error")
	}
}
