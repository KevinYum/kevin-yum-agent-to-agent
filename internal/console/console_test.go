package console

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func TestWebSlowWaitDisplayKeepsErrorsAndRouteAttributionSeparate(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is unavailable for the embedded JavaScript test")
	}
	start := strings.Index(indexHTML, "  const models = modelBucket")
	if start < 0 {
		t.Fatal("model renderer missing")
	}
	end := strings.Index(indexHTML[start:], "  const signature = JSON.stringify(state.events);")
	if end < 0 {
		t.Fatal("model renderer missing")
	}
	script := `
const assert = require('node:assert/strict');
const modelBucket = '10m';
const nodes = new Map();
const byID = id => { if (!nodes.has(id)) nodes.set(id, {}); return nodes.get(id); };
const element = (tag, className, text = '') => ({tag, className, text, children: [], append(...items) { this.children.push(...items); }});
const pill = text => element('span', '', text);
let rendered;
const list = (id, values, render) => { rendered = values.map(render); };
const sample = {runner:'codex', provider:'model_hub', model:'gpt-6-astra', status:'healthy', requests:100, errors:0, error_rate:0, peak_wait_seconds:275, slow_wait_count:38};
let state = {models_10m:[sample]};
function renderModels() {
` + indexHTML[start:start+end] + `
}
renderModels();
assert(JSON.stringify(rendered).includes('0.0%'));
assert(JSON.stringify(rendered).includes('偏慢(峰值 275s · >45s×38)'));
assert.equal(byID('codex-slow-wait').hidden, true);
state.models_10m = [{...sample, peak_wait_seconds:0, slow_wait_count:0}, {...sample, provider:'auto', model:'auto', requests:0, error_rate:null}];
renderModels();
assert.equal(rendered.length, 1);
assert(JSON.stringify(rendered).includes('0.0%'));
assert(!JSON.stringify(rendered).includes('偏慢'));
assert.equal(byID('codex-slow-wait').hidden, false);
assert.equal(byID('codex-slow-wait').textContent, 'Codex 慢步：偏慢(峰值 275s · >45s×38)（跨来源回合，不归因单一上游）');
state.models_10m = [{...sample, peak_wait_seconds:89, slow_wait_count:0}];
renderModels();
assert(!JSON.stringify(rendered).includes('偏慢'));
assert.equal(byID('codex-slow-wait').hidden, true);
state.models_10m[0].peak_wait_seconds = 90;
renderModels();
assert(JSON.stringify(rendered).includes('偏慢(峰值 90s · >45s×0)'));
`
	if output, err := exec.Command(node, "-e", script).CombinedOutput(); err != nil {
		t.Fatalf("embedded model renderer: %v\n%s", err, output)
	}
}

func setup(t *testing.T, secret string) (*Console, *store.Store) {
	t.Helper()
	database, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "console.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.Close() })
	now := time.Now().Truncate(time.Second)
	err = database.Write(context.Background(), func(transaction *store.Tx) error {
		for _, status := range []string{"active", "paused", "closed"} {
			if err := transaction.PutRoom(model.Room{RoomID: status, Slug: "room-" + status,
				ChatID: "chat-" + status, Kind: "task", Status: status}); err != nil {
				return err
			}
		}
		if _, err := transaction.Exec("UPDATE rooms SET kind='concierge',persistent=1 WHERE room_id='active'"); err != nil {
			return err
		}
		for _, role := range []string{"coordinator", "worker-test"} {
			roleType := "worker"
			if role == "coordinator" {
				roleType = role
			}
			if err := transaction.PutAgent(model.Agent{RoomID: "active", RoleID: role, RoleType: roleType,
				Node: "mac", Runner: "codex", Model: "test-model", Provider: "test-provider",
				SessionID: "session-prefix-private-tail", Enabled: true}); err != nil {
				return err
			}
		}
		for index, phase := range []model.Phase{model.Running, model.Queued, model.Succeeded} {
			if err := transaction.PutTurn(model.Turn{TurnID: fmt.Sprint(index), RoomID: "active", RoleID: "coordinator",
				Phase: phase, Reason: "test-reason", Trigger: "human", Prompt: "private-prompt", CreatedAt: now.Add(-time.Minute).UnixMilli()}); err != nil {
				return err
			}
		}
		if err := transaction.AddEvent(model.Event{ID: "start", RoomID: "active", TurnID: "0", Kind: "TurnStarted",
			Payload: json.RawMessage(`"mac"`), CreatedAt: now.Add(-30 * time.Second).Unix()}); err != nil {
			return err
		}
		for index := range 60 {
			if err := transaction.AddEvent(model.Event{ID: fmt.Sprint(index), RoomID: "active", Kind: "NodeReady",
				Payload: json.RawMessage(`{"node":"mac"}`), CreatedAt: now.Unix() + int64(index)}); err != nil {
				return err
			}
		}
		for index, age := range []time.Duration{0, time.Hour, 25 * time.Hour} {
			if _, err := transaction.Exec(`INSERT INTO model_health
(hour,node,runner,model,turns,errors,interrupted,fair_share,queue,reconnect,http,timeout,max_wait,slow_wait_count)
VALUES(?,?,?,?,10,1,0,2,3,4,5,6,?,7)`, now.Add(-age).Unix()/3600*3600, "mac", "codex", "test-model", 46+index); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	view := New(Config{ReadDB: database.ReadDB, Started: now.Add(-time.Hour), Secret: secret,
		Connected: func() bool { return true },
		States: func() map[string]model.NodeStatus {
			return map[string]model.NodeStatus{"mac": {State: model.Ready, LastLeaseMono: now, StateChangedAt: now.Add(-time.Minute)}}
		}})
	return view, database
}

func TestStateIsReadOnlyJSON(t *testing.T) {
	view, database := setup(t, "")
	var writes atomic.Int32
	database.Changed = func() { writes.Add(1) }
	lock, err := database.WriteDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	request := httptest.NewRequest("GET", "/api/state", nil).WithContext(ctx)
	writer := httptest.NewRecorder()
	view.ServeHTTP(writer, request)
	if writer.Code != http.StatusOK || writer.Header().Get("Content-Type") != "application/json" {
		t.Fatal(writer.Code, writer.Body.String())
	}
	var state Snapshot
	if err := json.Unmarshal(writer.Body.Bytes(), &state); err != nil {
		t.Fatal(err)
	}
	if writes.Load() != 0 || state.Hub.PID <= 0 || !state.Hub.WSConnected || state.Hub.Uptime < 3600 {
		t.Fatal("invalid hub state or writer accessed", state.Hub, writes.Load())
	}
	if len(state.Nodes) != 2 || state.Nodes[0].State != model.NotReady || state.Nodes[0].LastHeartbeat != nil ||
		state.Nodes[1].State != model.Ready || state.Nodes[1].ActiveTurns != 1 ||
		state.Nodes[1].LastHeartbeat == nil || state.Nodes[1].StateChangedAt == nil {
		t.Fatal(state.Nodes)
	}
	if len(state.Rooms) != 3 || state.Rooms[0].Kind != "concierge" || len(state.Rooms[0].Roles) != 2 {
		t.Fatal(state.Rooms)
	}
	role := state.Rooms[0].Roles[0]
	if role.ID != "coordinator" || role.Model != "test-model" || role.Provider != "test-provider" ||
		role.SessionPrefix != "session-pref" || len(role.Turns) != 2 || role.Turns[0].StartedAt == 0 ||
		role.Turns[0].Phase != "Running" || role.Turns[1].Phase != "Queued" || role.Turns[1].StartedAt != 0 {
		t.Fatal(role)
	}
	if state.Health24h.Turns != 0 || state.Health24h.Errors != 0 || state.Health.Turns != 0 {
		t.Fatal(state.Health24h, state.Health)
	}
	for _, health := range state.Models24h {
		if health.Provider == "" && (health.Legacy == nil || health.Legacy.Turns != 20 || health.Legacy.Errors != 2 ||
			health.Legacy.HTTP != 10 || health.Legacy.Timeouts != 12 || health.Legacy.FairShare != 4 ||
			health.Legacy.Queue != 6 || health.Legacy.Reconnect != 8 || health.Legacy.PeakWait != 47 || health.Legacy.SlowWaitCount != 14) {
			t.Fatal("legacy history lost", health)
		}
	}
	if len(state.Events) != 50 || state.Events[0].ID != "59" || state.Events[49].ID != "10" {
		t.Fatal(state.Events)
	}
	for _, private := range []string{"private-prompt", "private-tail", "app_secret", "console_secret", "request_json"} {
		if strings.Contains(writer.Body.String(), private) {
			t.Fatal("private data in snapshot", private)
		}
	}
}

func TestEmptyStateAndReadFailure(t *testing.T) {
	view, database := setup(t, "")
	for _, table := range []string{"turns", "agents", "rooms", "events", "model_health"} {
		if _, err := database.WriteDB.Exec("DELETE FROM " + table); err != nil {
			t.Fatal(err)
		}
	}
	state, err := view.snapshot(context.Background())
	if err != nil || state.Rooms == nil || state.Events == nil || state.Health.Turns != 0 ||
		state.Tasks == nil || state.Coordinators == nil || state.Workers == nil || state.Models == nil {
		t.Fatal(state, err)
	}
	database.ReadDB.Close()
	writer := httptest.NewRecorder()
	view.ServeHTTP(writer, httptest.NewRequest("GET", "/api/state", nil))
	if writer.Code != http.StatusServiceUnavailable || strings.Contains(writer.Body.String(), "sql") {
		t.Fatal(writer.Code, writer.Body.String())
	}
}

func TestEventsExposeOnlySafeSummary(t *testing.T) {
	view, database := setup(t, "")
	err := database.Write(context.Background(), func(transaction *store.Tx) error {
		return transaction.AddEvent(model.Event{ID: "failure", RoomID: "active", TurnID: "0", Kind: "TurnFailed",
			Payload:   json.RawMessage(`"stderr: Authorization: Bearer private-diagnostic-token"`),
			CreatedAt: time.Now().Add(time.Hour).Unix()})
	})
	if err != nil {
		t.Fatal(err)
	}
	writer := httptest.NewRecorder()
	view.ServeHTTP(writer, httptest.NewRequest("GET", "/api/state", nil))
	if writer.Code != http.StatusOK || strings.Contains(writer.Body.String(), "private-diagnostic-token") {
		t.Fatal(writer.Code, writer.Body.String())
	}
	var state struct {
		Events []map[string]any `json:"events"`
	}
	if err := json.Unmarshal(writer.Body.Bytes(), &state); err != nil {
		t.Fatal(err)
	}
	if len(state.Events) != 50 || state.Events[0]["id"] != "failure" || state.Events[0]["kind"] != "TurnFailed" {
		t.Fatal(state.Events)
	}
	for _, event := range state.Events {
		if len(event) != 5 {
			t.Fatal("event contains more than safe summary", event)
		}
		for _, field := range []string{"id", "room_id", "turn_id", "kind", "created_at"} {
			if _, ok := event[field]; !ok {
				t.Fatal("missing summary field", field, event)
			}
		}
	}
}

func TestEventLookupsUseIndexes(t *testing.T) {
	_, database := setup(t, "")
	for _, test := range []struct {
		query, index string
	}{
		{`SELECT COALESCE((SELECT MIN(created_at)*1000 FROM events WHERE turn_id=turns.turn_id AND kind='TurnStarted'),0)
FROM turns WHERE phase IN ('Queued','Running')`, "idx_events_turn_kind"},
		{`SELECT room_id,COALESCE((SELECT MAX(created_at) FROM events WHERE room_id=rooms.room_id),0) FROM rooms`, "idx_events_room_time"},
		{`SELECT id,room_id,turn_id,kind,created_at FROM events ORDER BY created_at DESC,rowid DESC LIMIT 50`, "event_time"},
		{`SELECT COALESCE(MAX(rowid),0) FROM events WHERE kind='TurnFailed'`, "idx_events_kind"},
	} {
		t.Run(test.index, func(t *testing.T) {
			rows, err := database.ReadDB.Query("EXPLAIN QUERY PLAN " + test.query)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			var plan []string
			for rows.Next() {
				var id, parent, unused int
				var detail string
				if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
					t.Fatal(err)
				}
				plan = append(plan, detail)
				if strings.Contains(detail, "SCAN events") && !strings.Contains(detail, "USING INDEX") {
					t.Fatal("events full table scan", detail)
				}
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(strings.Join(plan, "\n"), test.index) {
				t.Fatal("missing indexed lookup", plan)
			}
		})
	}
}

func TestFirstClassViewsAndProviderHealth(t *testing.T) {
	view, database := setup(t, "")
	now := time.Now()
	err := database.Write(context.Background(), func(transaction *store.Tx) error {
		if err := transaction.PutAgent(model.Agent{RoomID: "paused", RoleID: "worker-test", RoleType: "worker",
			Node: "boe-cn", Runner: "codex", Model: "shared", Provider: "model_hub", Enabled: false}); err != nil {
			return err
		}
		if err := transaction.AddEvent(model.Event{ID: "old-event", RoomID: "paused", Kind: "Paused",
			Payload: json.RawMessage(`null`), CreatedAt: now.Add(-time.Hour).Unix()}); err != nil {
			return err
		}
		for _, node := range []string{"mac", "boe-cn"} {
			if err := transaction.AddHealth(model.Agent{Node: node, Runner: "codex", Provider: "model_hub", Model: "shared"},
				model.ModelHealthSample{SignalVersion: 1, MaxWait: 60, SlowWaitCount: 1, Signals: model.HealthSignals{FairShare: 1, Queue: 2, Reconnect: 3}}, now); err != nil {
				return err
			}
		}
		for _, runner := range []string{"codex", "agy"} {
			if err := transaction.AddHealth(model.Agent{Node: "mac", Runner: runner, Provider: "other", Model: "shared"},
				model.ModelHealthSample{}, now); err != nil {
				return err
			}
		}
		return transaction.AddHealth(model.Agent{Node: "mac", Runner: "codex", Provider: "old", Model: "old"},
			model.ModelHealthSample{Error: true}, now.Add(-25*time.Hour))
	})
	if err != nil {
		t.Fatal(err)
	}
	state, err := view.snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Tasks) != 3 || len(state.Coordinators) != 1 || len(state.Workers) != 2 || len(state.Models24h) != 5 || len(state.Models10m) != 4 {
		t.Fatal(state)
	}
	task := state.Tasks[0]
	if task.RoomID != "active" || task.Slug != "room-active" || task.Kind != "concierge" || !task.Persistent ||
		task.CoordinatorModel != "test-model" || task.WorkerCount != 1 || task.ActiveTurns != 1 || task.LastEventAt == 0 {
		t.Fatal(task)
	}
	if state.Tasks[1].LastEventAt != now.Add(-time.Hour).Unix() {
		t.Fatal("last event was limited to the timeline", state.Tasks[1])
	}
	if state.Coordinators[0].TaskSlug != "room-active" || len(state.Coordinators[0].Turns) != 2 ||
		state.Workers[0].RoomID != "active" || state.Workers[1].RoomID != "paused" || state.Workers[1].Enabled {
		t.Fatal(state.Coordinators, state.Workers)
	}
	for _, health := range state.Models24h {
		if health.Status != "upgrade_required" || health.Turns != 0 || health.ErrorRate != nil {
			t.Fatal("legacy data mixed into request metric", health)
		}
		if health.Provider == "test-provider" {
			if health.Legacy != nil {
				t.Fatal("invented legacy samples", health)
			}
			continue
		}
		if health.Legacy == nil {
			t.Fatal("missing labelled legacy history", health)
		}
		health = *health.Legacy
		switch health.Provider {
		case "model_hub":
			if health.Status != "alert" || health.ErrorRate == nil || *health.ErrorRate != 100 || health.Turns != 2 || health.Errors != 0 || health.FairShare != 2 ||
				health.Queue != 4 || health.Reconnect != 6 || health.SlowWaitCount != 2 || health.PeakWait != 60 {
				t.Fatal(health)
			}
		case "other":
			if health.Status != "healthy" || health.Turns != 1 {
				t.Fatal(health)
			}
		case "":
			if health.Status != "degraded" || health.ErrorRate == nil || *health.ErrorRate != 10 || health.Turns != 20 || health.HTTP != 10 || health.Timeouts != 12 {
				t.Fatal(health)
			}
		default:
			t.Fatal("out-of-window health", health)
		}
	}
}

func TestOrphanTurnsDoNotIndexMissingRoomsOrRoles(t *testing.T) {
	view, database := setup(t, "")
	if _, err := database.WriteDB.Exec("PRAGMA foreign_keys=OFF"); err != nil {
		t.Fatal(err)
	}
	defer database.WriteDB.Exec("PRAGMA foreign_keys=ON")
	err := database.Write(context.Background(), func(transaction *store.Tx) error {
		for index, location := range [][2]string{{"missing", "coordinator"}, {"paused", "missing"}, {"active", "missing"}} {
			if err := transaction.PutTurn(model.Turn{TurnID: fmt.Sprint("orphan-", index), RoomID: location[0],
				RoleID: location[1], Phase: model.Queued, Trigger: "dispatch"}); err != nil {
				return err
			}
		}
		return transaction.PutAgent(model.Agent{RoomID: "missing", RoleID: "worker", RoleType: "worker", Node: "mac", Runner: "agy"})
	})
	if err != nil {
		t.Fatal(err)
	}
	state, err := view.snapshot(context.Background())
	if err != nil || len(state.Tasks) != 3 || len(state.Coordinators[0].Turns) != 2 || len(state.Workers) != 1 {
		t.Fatal(state, err)
	}
}

func TestConsoleHasFirstClassSectionsWithoutExternalAssets(t *testing.T) {
	view, _ := setup(t, "")
	writer := httptest.NewRecorder()
	view.ServeHTTP(writer, httptest.NewRequest("GET", "/", nil))
	page := writer.Body.String()
	for _, name := range []string{"tasks", "coordinators", "workers", "models"} {
		if !strings.Contains(page, `data-view="`+name+`"`) || !strings.Contains(page, `data-section="`+name+`"`) {
			t.Fatal("missing first-class section", name)
		}
	}
	for _, forbidden := range []string{"innerHTML", "<script src=", "<link ", "http://", "https://"} {
		if strings.Contains(page, forbidden) {
			t.Fatal("unsafe or external UI dependency", forbidden)
		}
	}
}

func TestOptionalSecretAndCookie(t *testing.T) {
	view, _ := setup(t, "read-only 测试口令")
	call := func(path string, cookie *http.Cookie) *httptest.ResponseRecorder {
		request := httptest.NewRequest("GET", path, nil)
		if cookie != nil {
			request.AddCookie(cookie)
		}
		writer := httptest.NewRecorder()
		view.ServeHTTP(writer, request)
		return writer
	}
	login := call("/", nil)
	if login.Code != http.StatusOK || !strings.Contains(login.Body.String(), `type="password"`) || strings.Contains(login.Body.String(), view.config.Secret) {
		t.Fatal("invalid login page")
	}
	for _, path := range []string{"/api/state", "/events"} {
		for _, cookie := range []*http.Cookie{nil, {Name: cookieName, Value: "forged"}, {Name: cookieName, Value: view.config.Secret}} {
			if response := call(path, cookie); response.Code != http.StatusUnauthorized {
				t.Fatal("unauthenticated access", path, response.Code)
			}
		}
	}
	for _, path := range []string{"/enter", "/enter?code=wrong", "/enter?code=" + url.QueryEscape(view.config.Secret+"x")} {
		if response := call(path, nil); response.Code != http.StatusUnauthorized || len(response.Result().Cookies()) != 0 {
			t.Fatal("invalid code accepted", response.Code)
		}
	}
	response := call("/enter?code="+url.QueryEscape(view.config.Secret), nil)
	cookies := response.Result().Cookies()
	if response.Code != http.StatusFound || response.Header().Get("Location") != "/" || len(cookies) != 1 {
		t.Fatal(response.Code, response.Header())
	}
	cookie := cookies[0]
	if !cookie.HttpOnly || cookie.SameSite != http.SameSiteStrictMode || cookie.Path != "/" || cookie.Secure || cookie.Value == view.config.Secret {
		t.Fatal(cookie)
	}
	for _, path := range []string{"/", "/api/state"} {
		if result := call(path, cookie); result.Code != http.StatusOK || strings.Contains(result.Body.String(), `type="password"`) {
			t.Fatal("valid cookie rejected", path)
		}
	}
	secure := call("https://console/enter?code="+url.QueryEscape(view.config.Secret), nil)
	if !secure.Result().Cookies()[0].Secure {
		t.Fatal("TLS cookie is not secure")
	}
	restarted := New(view.config)
	if restarted.cookie != cookie.Value {
		t.Fatal("hub restart invalidated console session")
	}
	changed := view.config
	changed.Secret = "different-read-code"
	if New(changed).cookie == cookie.Value {
		t.Fatal("old cookie survives secret change")
	}
}

func TestOnlyGETRoutes(t *testing.T) {
	view, _ := setup(t, "")
	for _, path := range []string{"/", "/enter?code=anything", "/api/state", "/events", "/ctl"} {
		for _, method := range []string{"POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"} {
			writer := httptest.NewRecorder()
			view.ServeHTTP(writer, httptest.NewRequest(method, path, nil))
			if writer.Code != http.StatusMethodNotAllowed || writer.Header().Get("Allow") != "GET" || len(writer.Result().Cookies()) != 0 {
				t.Fatal(method, path, writer.Code)
			}
		}
	}
	for path, status := range map[string]int{"/": 200, "/api/state": 200, "/enter": 302, "/ctl": 404, "/unknown": 404} {
		writer := httptest.NewRecorder()
		view.ServeHTTP(writer, httptest.NewRequest("GET", path, nil))
		if writer.Code != status || writer.Header().Get("Cache-Control") != "no-store" || writer.Header().Get("Referrer-Policy") != "no-referrer" {
			t.Fatal(path, writer.Code, writer.Header())
		}
	}
}

func nextState(t *testing.T, reader *bufio.Scanner) Snapshot {
	t.Helper()
	var state Snapshot
	for reader.Scan() {
		if strings.HasPrefix(reader.Text(), "data: ") {
			if err := json.Unmarshal([]byte(strings.TrimPrefix(reader.Text(), "data: ")), &state); err != nil {
				t.Fatal(err)
			}
			return state
		}
	}
	t.Fatal("SSE ended without state", reader.Err())
	return state
}

func TestSSEStreamsFreshSnapshots(t *testing.T) {
	view, database := setup(t, "console-code")
	if view.interval != 2*time.Second {
		t.Fatal("unexpected heartbeat interval", view.interval)
	}
	server := httptest.NewServer(view)
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	request, _ := http.NewRequestWithContext(ctx, "GET", server.URL+"/events", nil)
	request.AddCookie(&http.Cookie{Name: cookieName, Value: view.cookie})
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.Header.Get("Content-Type") != "text/event-stream" || response.Header.Get("X-Accel-Buffering") != "no" {
		t.Fatal(response.Header)
	}
	reader := bufio.NewScanner(response.Body)
	first := nextState(t, reader)
	if first.Rooms[0].Status != "active" {
		t.Fatal(first.Rooms)
	}
	if _, err := database.WriteDB.Exec("UPDATE rooms SET status='paused' WHERE room_id='active'"); err != nil {
		t.Fatal(err)
	}
	second := nextState(t, reader)
	if second.Rooms[0].Status != "paused" || !second.At.After(first.At) {
		t.Fatal("stale SSE snapshot", second)
	}
}

type blockedWriter struct {
	connection net.Conn
	started    chan struct{}
	result     chan error
	header     http.Header
}

func (writer *blockedWriter) Header() http.Header { return writer.header }
func (writer *blockedWriter) WriteHeader(int)     {}
func (writer *blockedWriter) Flush()              {}
func (writer *blockedWriter) SetWriteDeadline(deadline time.Time) error {
	return writer.connection.SetWriteDeadline(deadline)
}
func (writer *blockedWriter) Write(data []byte) (int, error) {
	close(writer.started)
	count, err := writer.connection.Write(data)
	writer.result <- err
	return count, err
}

func TestSlowClientTimesOutWithoutBlockingReadersOrWriter(t *testing.T) {
	view, database := setup(t, "")
	view.interval, view.writeTimeout = 10*time.Millisecond, 300*time.Millisecond
	connection, peer := net.Pipe()
	defer connection.Close()
	defer peer.Close()
	writer := &blockedWriter{connection: connection, started: make(chan struct{}), result: make(chan error, 1), header: make(http.Header)}
	done := make(chan struct{})
	go func() {
		view.ServeHTTP(writer, httptest.NewRequest("GET", "/events", nil))
		close(done)
	}()
	select {
	case <-writer.started:
	case <-time.After(time.Second):
		t.Fatal("slow client did not reach write")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := database.Write(ctx, func(transaction *store.Tx) error {
		return transaction.SetMeta("hub-progress", "unblocked")
	}); err != nil {
		t.Fatal("slow client blocked Hub writer", err)
	}
	if _, err := view.snapshot(ctx); err != nil {
		t.Fatal("slow client blocked state reader", err)
	}
	server := httptest.NewServer(view)
	defer server.Close()
	request, _ := http.NewRequestWithContext(ctx, "GET", server.URL+"/events", nil)
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatal("slow client blocked independent SSE", err)
	}
	nextState(t, bufio.NewScanner(response.Body))
	response.Body.Close()
	select {
	case <-done:
		err := <-writer.result
		if failure, ok := err.(net.Error); !ok || !failure.Timeout() {
			t.Fatal("slow write did not time out", err)
		}
	case <-time.After(time.Second):
		t.Fatal("slow client did not disconnect")
	}
}

func TestSSEStopsSnapshotsOnBackpressure(t *testing.T) {
	view, _ := setup(t, "")
	view.interval, view.writeTimeout = time.Millisecond, 50*time.Millisecond
	var reads atomic.Int32
	view.config.Connected = func() bool { reads.Add(1); return true }
	connection, peer := net.Pipe()
	defer connection.Close()
	defer peer.Close()
	writer := &blockedWriter{connection: connection, started: make(chan struct{}), result: make(chan error, 1), header: make(http.Header)}
	done := make(chan struct{})
	go func() {
		view.ServeHTTP(writer, httptest.NewRequest("GET", "/events", nil))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("SSE did not stop on backpressure")
	}
	if reads.Load() != 1 {
		t.Fatal("blocked client kept querying", reads.Load())
	}
}
