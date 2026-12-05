package main

import (
	"context"
	"encoding/json"
	"fmt"
	"go/parser"
	"go/token"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestImportsAreStandardLibraryOrBuildIdentity(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range files {
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, spec := range file.Imports {
			name, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			if name == "github.com/KevinYum/kevin-yum-agent-to-agent/internal/version" {
				continue
			}
			info, err := os.Stat(filepath.Join(runtime.GOROOT(), "src", filepath.FromSlash(name)))
			if err != nil || !info.IsDir() || strings.Contains(name, ".") || name == "C" {
				t.Errorf("%s imports non-standard package %s", path, name)
			}
		}
	}
}

func TestLivenessRollbackAndReadinessNeverRollback(t *testing.T) {
	now := time.Now()
	check := monitor{started: now}
	if action := check.observe(now.Add(29*time.Second), true, false, false, true); action.restart {
		t.Fatal("startup grace lost")
	}
	if action := check.observe(now.Add(30*time.Second), true, false, true, true); !action.rollback || !action.restart || !action.alert {
		t.Fatal(action)
	}
	check = monitor{started: now}
	for second := 0; second <= 1200; second++ {
		action := check.observe(now.Add(time.Duration(second)*time.Second), true, true, false, true)
		if action.restart || action.rollback {
			t.Fatal("readiness affected liveness", action)
		}
		if second == 600 && !action.promote {
			t.Fatal("healthy candidate not promoted after ten minutes")
		}
		if second == 601 && !action.alert {
			t.Fatal("long WS outage not alerted")
		}
		if second > 601 && action.alert {
			t.Fatal("repeated WS alerts")
		}
	}
	check.observe(now.Add(1201*time.Second), true, true, true, false)
	if !check.wsDown.IsZero() || check.wsAlerted {
		t.Fatal("WS episode was not reset")
	}
}

func TestUnlimitedCappedRetriesAndProcessDeath(t *testing.T) {
	now := time.Now()
	for failure := 1; failure <= 30; failure++ {
		check := monitor{started: now, failures: failure - 1}
		action := check.observe(now, false, false, false, false)
		if !action.restart || action.rollback || action.alert != (failure >= 3) {
			t.Fatal(failure, action)
		}
		expected := []time.Duration{5 * time.Second, 15 * time.Second, 60 * time.Second, 300 * time.Second}[min(failure-1, 3)]
		if backoff(failure) != expected {
			t.Fatal("retry schedule changed", failure)
		}
	}
}

// A healthy probe used to disarm rollback before last_good promotion.
func TestPostProbeCrashBeforeProbationRollsBack(t *testing.T) {
	now := time.Now()
	check := monitor{started: now, probation: 2 * time.Minute}
	check.observe(now, true, true, true, true)
	action := check.observe(now.Add(time.Minute), false, false, false, true)
	if !action.restart || !action.rollback || !action.alert {
		t.Fatal(action)
	}
	check = monitor{started: now, probation: 2 * time.Minute}
	check.observe(now, true, true, true, true)
	if !check.observe(now.Add(2*time.Minute), true, true, true, true).promote {
		t.Fatal("probation ignored")
	}
	if check.observe(now.Add(3*time.Minute), false, false, false, true).rollback {
		t.Fatal("promoted binary rolled back")
	}
}

func TestHealthyCandidateProcessCrashRestoresLastGood(t *testing.T) {
	directory, err := os.MkdirTemp("/tmp", "guard-probation-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(directory)
	gate := filepath.Join(directory, "crash")
	if err := os.WriteFile(filepath.Join(directory, "candidate"), []byte("#!/bin/sh\nwhile [ ! -f '"+gate+"' ]; do sleep 0.02; done\nexit 1\n"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "good"), []byte("#!/bin/sh\nexec sleep 60\n"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := replaceLink(filepath.Join(directory, "current"), "candidate"); err != nil {
		t.Fatal(err)
	}
	if err := replaceLink(filepath.Join(directory, "last_good"), "good"); err != nil {
		t.Fatal(err)
	}
	guard := guardian{directory: directory, socket: filepath.Join(directory, "guard.sock"), probation: time.Minute, client: &http.Client{Timeout: time.Second}, restarts: make(chan struct{}, 1)}
	var probes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"liveness":"ok","pid":%d,"readiness":{"ws_connected":true}}`, guard.pid.Load())
		probes.Add(1)
	}))
	defer server.Close()
	guard.healthURL = server.URL
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- guard.run(ctx) }()
	defer func() { cancel(); <-done }()
	deadline := time.Now().Add(8 * time.Second)
	for probes.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatal("missing healthy probes")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := os.WriteFile(gate, []byte("go"), 0600); err != nil {
		t.Fatal(err)
	}
	for {
		target, _ := filepath.EvalSymlinks(filepath.Join(directory, "current"))
		if target == filepath.Join(directory, "good") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("post-probe crash did not restore last_good")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestReadyFileHandshakeTimeoutAndEstablishedDisconnect(t *testing.T) {
	guard := guardian{readyFile: filepath.Join(t.TempDir(), "ready.json")}
	guard.pid.Store(42)
	write := func(pid int, connected bool) {
		t.Helper()
		if err := os.WriteFile(guard.readyFile, []byte(fmt.Sprintf(`{"pid":%d,"version":"test","connected":%t,"updated_at":1}`, pid, connected)), 0600); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now()
	check := monitor{started: now}
	write(41, true)
	live, connected := guard.probe(context.Background(), false)
	if live || connected {
		t.Fatal("stale PID accepted")
	}
	write(42, false)
	live, connected = guard.probe(context.Background(), false)
	if action := check.observe(now.Add(30*time.Second), true, live, connected, true); !action.rollback {
		t.Fatal("candidate handshake timeout did not roll back", action)
	}
	check = monitor{started: now, probation: 2 * time.Minute}
	write(42, true)
	live, connected = guard.probe(context.Background(), false)
	check.observe(now, true, live, connected, true)
	write(42, false)
	for second := 1; second <= 180; second++ {
		live, connected = guard.probe(context.Background(), check.passed)
		if action := check.observe(now.Add(time.Duration(second)*time.Second), true, live, connected, true); action.restart || action.rollback {
			t.Fatal("Hub disconnect restarted established node", action)
		}
	}
}

func TestExit75RestartsCurrentWithoutFailureOrRollback(t *testing.T) {
	directory, err := os.MkdirTemp("/tmp", "guard-handoff-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(directory)
	for name, body := range map[string]string{
		"old":     "#!/bin/sh\nexec sleep 60\n",
		"handoff": "#!/bin/sh\nln -sf new '" + directory + "/current'\nexit 75\n",
		"new":     "#!/bin/sh\necho started > '" + directory + "/started'\nexec sleep 60\n",
	} {
		if err := os.WriteFile(filepath.Join(directory, name), []byte(body), 0755); err != nil {
			t.Fatal(err)
		}
	}
	if err := replaceLink(filepath.Join(directory, "current"), "handoff"); err != nil {
		t.Fatal(err)
	}
	if err := replaceLink(filepath.Join(directory, "last_good"), "old"); err != nil {
		t.Fatal(err)
	}
	guard := guardian{directory: directory, socket: filepath.Join(directory, "guard.sock"), readyFile: filepath.Join(directory, "ready"), restarts: make(chan struct{}, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- guard.run(ctx) }()
	defer func() { cancel(); <-done }()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(directory, "started")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("handoff backed off or rolled back")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if link, _ := os.Readlink(filepath.Join(directory, "current")); link != "new" {
		t.Fatal(link)
	}
	if link, _ := os.Readlink(filepath.Join(directory, "last_good")); link != "old" {
		t.Fatal(link)
	}
}

func TestGuardianVersionAndHealthModeFlags(t *testing.T) {
	if err := run([]string{"version", "--json"}); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"run", "--ready-file", "/unused", "--health-url", "http://127.0.0.1:1", "--", "node"}); err == nil {
		t.Fatal("mutually exclusive health modes accepted")
	}
	if err := run([]string{"run", "--probation", "0s", "--", "node"}); err == nil {
		t.Fatal("zero probation accepted")
	}
}

func TestPassedHubRequiresThreeConsecutiveHealthFailures(t *testing.T) {
	now := time.Now()
	check := monitor{started: now}
	check.observe(now, true, true, true, false)
	for second := 1; second <= 2; second++ {
		if action := check.observe(now.Add(time.Duration(second)*time.Second), true, false, false, false); action.restart {
			t.Fatal("transient health failure restarted Hub", action)
		}
	}
	check.observe(now.Add(3*time.Second), true, true, true, false)
	for second := 4; second <= 6; second++ {
		action := check.observe(now.Add(time.Duration(second)*time.Second), true, false, false, true)
		if action.restart != (second == 6) || action.rollback != (second == 6) {
			t.Fatal("consecutive failure threshold or passed candidate handling", second, action)
		}
	}
}

func TestHealthyMinuteResetsFailuresIndependentlyOfPromotion(t *testing.T) {
	now := time.Now()
	check := monitor{started: now, failures: 8, promoted: true}
	check.observe(now, true, true, true, false)
	check.observe(now.Add(59*time.Second), true, true, true, false)
	if check.failures != 8 {
		t.Fatal("failures reset before a healthy minute")
	}
	check.observe(now.Add(60*time.Second), true, true, true, false)
	if check.failures != 0 {
		t.Fatal("promoted Hub retained historical failures")
	}
	check = monitor{started: now, failures: 7}
	check.observe(now, true, true, true, true)
	check.observe(now.Add(59*time.Second), true, false, false, true)
	check.observe(now.Add(60*time.Second), true, true, true, true)
	check.observe(now.Add(119*time.Second), true, true, true, true)
	if check.failures != 7 {
		t.Fatal("health interruption did not reset continuous duration")
	}
	action := check.observe(now.Add(120*time.Second), true, true, true, true)
	if check.failures != 0 || action.promote || check.promoted {
		t.Fatal("failure reset coupled to last_good promotion", check, action)
	}
	if action := check.observe(now.Add(660*time.Second), true, true, true, true); !action.promote {
		t.Fatal("last_good did not wait ten continuous minutes")
	}
}

func TestWebhookRejectsHTTP200APIErrors(t *testing.T) {
	for _, body := range []string{`{"code":19001,"msg":"sign failed"}`, `not json`} {
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			fmt.Fprint(writer, body)
		}))
		guard := guardian{webhook: server.URL, client: server.Client()}
		if err := guard.alert(context.Background(), "error"); err == nil {
			t.Fatal("webhook failure accepted", body)
		}
		server.Close()
	}
}

func TestRestartDrainsDuplicateRequestsAfterOldHubStops(t *testing.T) {
	directory, err := os.MkdirTemp("/tmp", "guard-restart-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(directory)
	count, stopping, release := filepath.Join(directory, "starts"), filepath.Join(directory, "stopping"), filepath.Join(directory, "release")
	binary := filepath.Join(directory, "hub")
	body := "#!/bin/sh\ntrap 'echo stopping > \"" + stopping + "\"; while [ ! -f \"" + release + "\" ]; do sleep 0.02; done; exit 0' TERM\n" +
		"echo $$ >> '" + count + "'\necho hub-stderr >&2\nwhile :; do sleep 0.02; done\n"
	if err := os.WriteFile(binary, []byte(body), 0700); err != nil {
		t.Fatal(err)
	}
	if err := replaceLink(filepath.Join(directory, "current"), binary); err != nil {
		t.Fatal(err)
	}
	guard := guardian{directory: directory, socket: filepath.Join(directory, "guard.sock"),
		client: &http.Client{Timeout: time.Second}, restarts: make(chan struct{}, 1)}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		fmt.Fprintf(writer, `{"liveness":"ok","pid":%d,"readiness":{"ws_connected":true}}`, guard.pid.Load())
	}))
	defer server.Close()
	guard.healthURL = server.URL
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- guard.run(ctx) }()
	defer func() {
		os.WriteFile(release, []byte("go"), 0600)
		cancel()
		<-done
	}()
	waitFor := func(check func() bool) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for !check() {
			if time.Now().After(deadline) {
				t.Fatal("Guardian transition timed out", guard.pid.Load(), guard.tail.String())
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	waitFor(func() bool { data, _ := os.ReadFile(count); return len(strings.Fields(string(data))) == 1 })
	oldPID := guard.pid.Load()
	client := &http.Client{Timeout: time.Second, Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", guard.socket)
		},
	}}
	defer client.CloseIdleConnections()
	restart := func() {
		t.Helper()
		request, _ := http.NewRequest("POST", "http://guardian/restart", nil)
		request.Header.Set("X-A2A-Hub-PID", strconv.FormatInt(oldPID, 10))
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusAccepted {
			t.Fatal(response.StatusCode)
		}
	}
	restart()
	waitFor(func() bool { _, err := os.Stat(stopping); return err == nil })
	restart()
	restart()
	if err := os.WriteFile(release, []byte("go"), 0600); err != nil {
		t.Fatal(err)
	}
	waitFor(func() bool { return guard.pid.Load() != 0 && guard.pid.Load() != oldPID })
	restart()
	time.Sleep(250 * time.Millisecond)
	data, err := os.ReadFile(count)
	if err != nil || len(strings.Fields(string(data))) != 2 {
		t.Fatal("duplicate restart killed fresh Hub", string(data), err)
	}
	log, err := os.ReadFile(filepath.Join(directory, "hub.stderr.log"))
	if err != nil || strings.Count(string(log), "hub-stderr") != 2 || strings.Count(guard.tail.String(), "hub-stderr") != 2 {
		t.Fatal("stderr not written to both disk and tail", string(log), guard.tail.String(), err)
	}
}

func TestGuardianDefaultProxyPolicy(t *testing.T) {
	if os.Getenv("A2A_PROXY_HELPER") == "1" {
		guard := guardian{webhook: "http://alerts.invalid/hook", client: &http.Client{Timeout: time.Second}}
		if err := guard.alert(context.Background(), "test"); err != nil {
			t.Fatal(err)
		}
		guard.healthURL = os.Getenv("A2A_TEST_HEALTH")
		guard.pid.Store(42)
		if live, _ := guard.health(context.Background()); !live {
			t.Fatal("NO_PROXY health check failed")
		}
		return
	}
	var proxied, local atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Host != "alerts.invalid" {
			t.Errorf("unexpected proxy destination %s", request.URL)
		}
		proxied.Add(1)
		fmt.Fprint(writer, `{"code":0}`)
	}))
	defer proxy.Close()
	health := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		local.Add(1)
		fmt.Fprint(writer, `{"liveness":"ok","pid":42}`)
	}))
	defer health.Close()
	child := exec.Command(os.Args[0], "-test.run=^TestGuardianDefaultProxyPolicy$")
	child.Env = append(os.Environ(), "A2A_PROXY_HELPER=1", "HTTP_PROXY="+proxy.URL, "HTTPS_PROXY="+proxy.URL,
		"NO_PROXY=127.0.0.1,localhost", "A2A_TEST_HEALTH="+health.URL)
	if output, err := child.CombinedOutput(); err != nil {
		t.Fatal(err, string(output))
	}
	if proxied.Load() != 1 || local.Load() != 1 {
		t.Fatal("proxy policy not applied", proxied.Load(), local.Load())
	}
}

func TestWebhookTailHealthAndAtomicVersionLinks(t *testing.T) {
	guard := guardian{client: &http.Client{Timeout: time.Second}}
	guard.pid.Store(42)
	for index := range 50 {
		fmt.Fprintf(&guard.tail, "stderr-%d\n", index)
	}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.Method {
		case "GET":
			fmt.Fprint(writer, `{"liveness":"ok","pid":42,"readiness":{"ws_connected":false,"nodes":{}}}`)
		case "POST":
			var body map[string]any
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			raw, _ := json.Marshal(body)
			if !strings.Contains(string(raw), `"template":"red"`) || !strings.Contains(string(raw), "stderr-49") ||
				strings.Contains(string(raw), "stderr-19") {
				t.Error(string(raw))
			}
			fmt.Fprint(writer, `{"code":0}`)
		}
	}))
	defer server.Close()
	guard.healthURL, guard.webhook = server.URL, server.URL
	live, ready := guard.health(context.Background())
	if !live || ready {
		t.Fatal(live, ready)
	}
	if err := guard.alert(context.Background(), "rollback"); err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	for _, name := range []string{"a2a-old", "a2a-new"} {
		os.WriteFile(filepath.Join(directory, name), []byte("binary"), 0700)
	}
	current := filepath.Join(directory, "current")
	if err := replaceLink(current, "a2a-new"); err != nil {
		t.Fatal(err)
	}
	if err := replaceLink(filepath.Join(directory, "last_good"), "a2a-old"); err != nil {
		t.Fatal(err)
	}
	good, _ := filepath.EvalSymlinks(filepath.Join(directory, "last_good"))
	if err := replaceLink(current, good); err != nil {
		t.Fatal(err)
	}
	target, _ := filepath.EvalSymlinks(current)
	if target != good {
		t.Fatal("rollback not atomic", target)
	}
}

func TestCandidateProcessFailureActuallyRollsBack(t *testing.T) {
	directory, err := os.MkdirTemp("/tmp", "a2a-guard-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(directory)
	os.WriteFile(filepath.Join(directory, "a2a-bad"), []byte("#!/bin/sh\necho injected-crash >&2\nexit 1\n"), 0700)
	os.WriteFile(filepath.Join(directory, "a2a-good"), []byte("#!/bin/sh\nexec sleep 60\n"), 0700)
	if err := replaceLink(filepath.Join(directory, "current"), "a2a-bad"); err != nil {
		t.Fatal(err)
	}
	if err := replaceLink(filepath.Join(directory, "last_good"), "a2a-good"); err != nil {
		t.Fatal(err)
	}
	alerted := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == "POST" {
			select {
			case alerted <- struct{}{}:
			default:
			}
		}
		fmt.Fprint(writer, `{"code":0}`)
	}))
	defer server.Close()
	guard := guardian{directory: directory, socket: filepath.Join(directory, "guardian.sock"), healthURL: server.URL,
		webhook: server.URL, client: &http.Client{Timeout: time.Second}, restarts: make(chan struct{}, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- guard.run(ctx) }()
	defer func() { cancel(); <-done }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		target, _ := os.Readlink(filepath.Join(directory, "current"))
		if strings.HasSuffix(target, "a2a-good") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Guardian did not roll back failed process")
		}
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case <-alerted:
	case <-time.After(time.Second):
		t.Fatal("rollback did not alert")
	}
}

func TestEnsureFlockAndNoLockLeakIntoHub(t *testing.T) {
	directory, err := os.MkdirTemp("/tmp", "a2a-ensure-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(directory)
	binary := filepath.Join(directory, "a2a-guardian")
	build := exec.Command("go", "build", "-o", binary, ".")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatal(err, string(output))
	}
	childPID := filepath.Join(directory, "hub.pid")
	version := filepath.Join(directory, "a2a-test")
	os.WriteFile(version, []byte("#!/bin/sh\necho $$ > '"+childPID+"'\nexec sleep 60\n"), 0700)
	replaceLink(filepath.Join(directory, "current"), version)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		data, _ := os.ReadFile(childPID)
		pid, _ := strconv.Atoi(strings.TrimSpace(string(data)))
		fmt.Fprintf(writer, `{"liveness":"ok","pid":%d,"readiness":{"ws_connected":false}}`, pid)
	}))
	defer server.Close()
	socket := filepath.Join(directory, "guard.sock")
	args := []string{"ensure", "--bin-dir", directory, "--socket", socket, "--health-url", server.URL, "--", "hub"}
	output, err := exec.Command(binary, args...).CombinedOutput()
	if err != nil {
		t.Fatal(err, string(output))
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(output)))
	if err != nil {
		t.Fatal(err, string(output))
	}
	guardianProcess, err := os.FindProcess(pid)
	if err != nil {
		t.Fatal(err)
	}
	defer guardianProcess.Kill()
	defer func() {
		data, _ := os.ReadFile(childPID)
		if pid, err := strconv.Atoi(strings.TrimSpace(string(data))); err == nil {
			syscall.Kill(pid, syscall.SIGKILL)
		}
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(childPID); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("ensure did not start Hub")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if output, err := exec.Command(binary, args...).CombinedOutput(); err != nil || len(output) != 0 {
		t.Fatal("ensure started duplicate Guardian", err, string(output))
	}
	lock, err := os.OpenFile(socket+".lock", os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) == nil {
		t.Fatal("Guardian did not retain flock")
	}
	if err := guardianProcess.Kill(); err != nil {
		t.Fatal(err)
	}
	for {
		if syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) == nil {
			syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Hub inherited Guardian lock")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
