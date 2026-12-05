package gptrouter

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const completedSSE = "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n"

type metric struct {
	turn, provider, model string
	ok                    bool
	tags                  MetricTags
	at                    time.Time
}

func routerFixture(t *testing.T, primary, fallback http.HandlerFunc, configure func(*Config)) (*Server, <-chan metric) {
	t.Helper()
	primaryServer := httptest.NewServer(primary)
	fallbackServer := httptest.NewServer(fallback)
	t.Cleanup(primaryServer.Close)
	t.Cleanup(fallbackServer.Close)
	metrics := make(chan metric, 256)
	config := Config{
		Primary:  Upstream{BaseURL: primaryServer.URL + "/v1", Headers: http.Header{"Authorization": {"Bearer fixture-primary"}}},
		Fallback: Upstream{BaseURL: fallbackServer.URL + "/v1", Headers: http.Header{"Authorization": {"Bearer fixture-fallback"}}},
		OnMetric: func(turn, provider, model string, ok bool, tags MetricTags, at time.Time) {
			metrics <- metric{turn, provider, model, ok, tags, at}
		},
	}
	if configure != nil {
		configure(&config)
	}
	router, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = router.Close() })
	return router, metrics
}

func callRouter(t *testing.T, router *Server, ctx context.Context) *http.Response {
	return callRouterTurn(t, router, ctx, "turn-one")
}

func callRouterTurn(t *testing.T, router *Server, ctx context.Context, turnID string) *http.Response {
	t.Helper()
	router.AssignTurn(turnID, "", "", false, nil)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, router.BaseURL(turnID)+"/responses",
		strings.NewReader(`{"model":"ignored","store":false,"previous_response_id":null,"input":[{"content":"preserve cache"}],"number":9007199254740993}`))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+router.Token())
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	return response
}

func failoverReason(t *testing.T, router *Server, turnID string) string {
	t.Helper()
	triggered, reason := router.TakeFailover(turnID)
	if triggered != (reason != "") {
		t.Fatal("inconsistent failover reason", triggered, reason)
	}
	return reason
}

func drain(t *testing.T, response *http.Response) string {
	t.Helper()
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func nextMetric(t *testing.T, metrics <-chan metric) metric {
	t.Helper()
	select {
	case value := <-metrics:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("missing request metric")
		return metric{}
	}
}

func success(writer http.ResponseWriter, _ *http.Request) {
	writer.Header().Set("Content-Type", "text/event-stream")
	_, _ = io.WriteString(writer, completedSSE)
}

func TestPreStreamFailoverAndExactMetrics(t *testing.T) {
	for _, failure := range []string{"429", "503", "500", "queue_json", "fair_share_sse", "transport", "headers_timeout", "body_timeout"} {
		t.Run(failure, func(t *testing.T) {
			var fallbackCalls atomic.Int32
			router, metrics := routerFixture(t, func(writer http.ResponseWriter, request *http.Request) {
				var payload map[string]json.RawMessage
				if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
					t.Error(err)
				}
				if string(payload["model"]) != `"gpt-6-astra"` || string(payload["store"]) != "false" ||
					string(payload["previous_response_id"]) != "null" || string(payload["number"]) != "9007199254740993" ||
					request.Header.Get("Authorization") != "Bearer fixture-primary" || request.URL.Path != "/v1/responses" {
					t.Error("primary rewrite/auth mismatch")
				}
				switch failure {
				case "429":
					writer.WriteHeader(429)
				case "503":
					writer.WriteHeader(503)
				case "500":
					writer.WriteHeader(500)
				case "queue_json":
					_, _ = io.WriteString(writer, `{"error":{"message":"queued for fair_share"}}`)
				case "fair_share_sse":
					writer.Header().Set("Content-Type", "text/event-stream")
					_, _ = io.WriteString(writer, "data: {\"type\":\"error\",\"error\":{\"code\":\"fair_")
					writer.(http.Flusher).Flush()
					_, _ = io.WriteString(writer, "share\"}}\n\n")
				case "transport":
					connection, _, _ := writer.(http.Hijacker).Hijack()
					_ = connection.Close()
				case "headers_timeout":
					<-request.Context().Done()
				case "body_timeout":
					writer.Header().Set("Content-Type", "text/event-stream")
					writer.WriteHeader(200)
					writer.(http.Flusher).Flush()
					<-request.Context().Done()
				}
			}, func(writer http.ResponseWriter, request *http.Request) {
				fallbackCalls.Add(1)
				var payload map[string]json.RawMessage
				_ = json.NewDecoder(request.Body).Decode(&payload)
				if string(payload["model"]) != `"ferry-gpt-6-astra-ap"` || string(payload["number"]) != "9007199254740993" ||
					request.Header.Get("Authorization") != "Bearer fixture-fallback" {
					t.Error("fallback rewrite/auth mismatch")
				}
				success(writer, request)
			}, func(config *Config) { config.FirstByteTimeout = 250 * time.Millisecond })
			var cancelled atomic.Int32
			router.AssignTurn("turn-one", "room", "worker", false, func() { cancelled.Add(1) })
			response := callRouter(t, router, context.Background())
			drain(t, response)
			if response.StatusCode != 503 || fallbackCalls.Load() != 0 || cancelled.Load() != 1 || failoverReason(t, router, "turn-one") != "congestion" {
				t.Fatal("primary request crossed providers", response.StatusCode, fallbackCalls.Load(), cancelled.Load())
			}
			router.ReleaseTurn("turn-one")
			router.AssignTurn("turn-one", "room", "worker", true, nil)
			response = callRouter(t, router, context.Background())
			if got := drain(t, response); got != completedSSE || response.StatusCode != 200 {
				t.Fatal(response.StatusCode, got)
			}
			first, second := nextMetric(t, metrics), nextMetric(t, metrics)
			if first.provider != "model_hub" || first.ok || second.provider != "ferry" || !second.ok ||
				first.turn != "turn-one" || second.turn != "turn-one" || second.tags.Reason != "failover" ||
				first.model != "gpt-6-astra" || second.model != "ferry-gpt-6-astra-ap" {
				t.Fatal(first, second)
			}
			if strings.HasSuffix(failure, "timeout") && !first.tags.FirstByteTimeout {
				t.Fatal(first)
			}
			if status := router.Status(); fallbackCalls.Load() != 1 || status.TotalFailover != 1 ||
				status.EffectiveLimit != 2 || status.InFlightModelHub != 0 || status.InFlightFerry != 0 {
				t.Fatal(status)
			}
		})
	}
}

func TestStreamingFlushAndNoRetryAfterExposure(t *testing.T) {
	for _, ending := range []string{"error", "truncated", "completed"} {
		t.Run(ending, func(t *testing.T) {
			release := make(chan struct{})
			defer close(release)
			var fallbackCalls atomic.Int32
			router, metrics := routerFixture(t, func(writer http.ResponseWriter, request *http.Request) {
				writer.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(writer, "data: {\"type\":\"response.created\"}\n\n")
				writer.(http.Flusher).Flush()
				select {
				case <-release:
				case <-request.Context().Done():
					return
				}
				switch ending {
				case "error":
					_, _ = io.WriteString(writer, "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"message\":\"fair_share queued\"}}}\n\n")
				case "completed":
					_, _ = io.WriteString(writer, completedSSE)
				}
			}, func(writer http.ResponseWriter, request *http.Request) {
				fallbackCalls.Add(1)
				success(writer, request)
			}, nil)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			response := callRouter(t, router, ctx)
			reader := bufio.NewReader(response.Body)
			line, err := reader.ReadString('\n')
			if err != nil || !strings.Contains(line, "response.created") {
				t.Fatal("first chunk not flushed", line, err)
			}
			release <- struct{}{}
			_, readErr := io.ReadAll(reader)
			response.Body.Close()
			value := nextMetric(t, metrics)
			if fallbackCalls.Load() != 0 || value.ok != (ending == "completed") {
				t.Fatal(value, fallbackCalls.Load())
			}
			if ending == "truncated" && readErr == nil {
				t.Fatal("truncated stream hidden from caller")
			}
			if ending == "error" && (!value.tags.Queue || !value.tags.FairShare) {
				t.Fatal(value)
			}
		})
	}
}

func TestFiveSlotsSpillAndRelease(t *testing.T) {
	entered, release := make(chan struct{}, 5), make(chan struct{})
	router, metrics := routerFixture(t, func(writer http.ResponseWriter, request *http.Request) {
		entered <- struct{}{}
		select {
		case <-release:
		case <-request.Context().Done():
			return
		}
		success(writer, request)
	}, success, nil)
	var workers sync.WaitGroup
	for index := range 5 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			drain(t, callRouterTurn(t, router, context.Background(), fmt.Sprintf("turn-%d", index)))
		}()
	}
	for range 5 {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("primary not admitted")
		}
	}
	drain(t, callRouter(t, router, context.Background()))
	value := nextMetric(t, metrics)
	if value.provider != "ferry" || value.tags.Reason != "overflow" {
		t.Fatal(value)
	}
	close(release)
	workers.Wait()
	for range 5 {
		nextMetric(t, metrics)
	}
	if status := router.Status(); status.InFlightModelHub != 0 || status.TotalPrimary != 5 || status.TotalOverflow != 1 {
		t.Fatal(status)
	}
}

func TestCancellationIsNotCongestion(t *testing.T) {
	entered := make(chan struct{})
	router, metrics := routerFixture(t, func(_ http.ResponseWriter, request *http.Request) {
		_, _ = io.Copy(io.Discard, request.Body)
		close(entered)
		<-request.Context().Done()
	}, success, nil)
	ctx, cancel := context.WithCancel(context.Background())
	router.AssignTurn("cancelled", "", "", false, nil)
	request, _ := http.NewRequestWithContext(ctx, "POST", router.BaseURL("cancelled")+"/responses", strings.NewReader(`{}`))
	request.Header.Set("Authorization", "Bearer "+router.Token())
	done := make(chan struct{})
	go func() {
		defer close(done)
		response, _ := http.DefaultClient.Do(request)
		if response != nil {
			response.Body.Close()
		}
	}()
	<-entered
	cancel()
	<-done
	value := nextMetric(t, metrics)
	if !value.tags.Cancelled || value.tags.FirstByteTimeout || value.ok {
		t.Fatal(value)
	}
	if status := router.Status(); status.EffectiveLimit != 5 || status.TotalFailover != 0 || status.InFlightModelHub != 0 {
		t.Fatal(status)
	}
}

func TestAuthenticationValidationAndNoRedirect(t *testing.T) {
	var primaryCalls atomic.Int32
	router, metrics := routerFixture(t, func(writer http.ResponseWriter, _ *http.Request) {
		primaryCalls.Add(1)
		writer.Header().Set("Location", "http://127.0.0.1:1/credential-theft")
		writer.WriteHeader(http.StatusTemporaryRedirect)
	}, success, nil)
	for _, test := range []struct {
		auth, method, path, body string
		status                   int
	}{
		{"", "POST", "/responses", `{}`, 401},
		{"Bearer wrong", "POST", "/responses", `{}`, 401},
		{"valid", "GET", "/responses", `{}`, 405},
		{"valid", "POST", "/responses", `null`, 400},
		{"valid", "POST", "/responses", `[]`, 400},
		{"valid", "POST", "/responses", `{`, 400},
		{"valid", "POST", "/responses", strings.Repeat(" ", maxRequestBytes+1), 413},
	} {
		request, _ := http.NewRequest(test.method, router.BaseURL("turn")+test.path, strings.NewReader(test.body))
		if test.auth == "valid" {
			request.Header.Set("Authorization", "Bearer "+router.Token())
		} else {
			request.Header.Set("Authorization", test.auth)
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		drain(t, response)
		if response.StatusCode != test.status {
			t.Fatal(test.status, response.StatusCode)
		}
	}
	if primaryCalls.Load() != 0 {
		t.Fatal("invalid request forwarded")
	}
	response := callRouter(t, router, context.Background())
	drain(t, response)
	if response.StatusCode != 307 || response.Header.Get("Location") != "" {
		t.Fatal("redirect followed or exposed")
	}
	value := nextMetric(t, metrics)
	if value.ok || value.tags.StatusCode != 307 || router.Status().TotalFailover != 0 {
		t.Fatal(value)
	}
}

func TestDiagnosticsNeverScanModelOrToolContent(t *testing.T) {
	for _, content := range []string{
		`{"type":"response.output_text.delta","delta":"HTTP 429 fair_share queue timeout"}`,
		`{"type":"response.completed","response":{"output":[{"text":"rate_limit queue"}]}}`,
		`{"type":"response.output_item.done","item":{"type":"function_call","arguments":"fair_share"}}`,
	} {
		if tags, failed := diagnostic([]byte(content)); failed || tags.congestion() {
			t.Fatal(tags, content)
		}
	}
}

func TestFallbackFailsOnlyOnce(t *testing.T) {
	fail := func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(503) }
	router, metrics := routerFixture(t, fail, fail, nil)
	response := callRouter(t, router, context.Background())
	drain(t, response)
	if response.StatusCode != 503 || failoverReason(t, router, "turn-one") != "congestion" {
		t.Fatal("primary failure did not request a session handoff")
	}
	router.ReleaseTurn("turn-one")
	router.AssignTurn("turn-one", "", "", true, nil)
	response = callRouter(t, router, context.Background())
	drain(t, response)
	first, second := nextMetric(t, metrics), nextMetric(t, metrics)
	if response.StatusCode != 503 || first.ok || second.ok || second.provider != "ferry" ||
		router.Status().TotalFailover != 1 || router.Status().InFlightFerry != 0 {
		t.Fatal(first, second, router.Status())
	}
}

// Non-2xx bodies used to lose both congestion evidence and the upstream explanation.
func TestHTTPErrorBodyTagsAndSummary(t *testing.T) {
	for _, test := range []struct {
		name, body   string
		status       int
		queue, quota bool
	}{
		{"plain-503", "fair-share retry budget exceeded; please retry", 503, false, false},
		{"json-429", `{"error":{"message":"queue full: fair_share retry budget exceeded"}}`, 429, true, true},
	} {
		for _, failover := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/failover=%t", test.name, failover), func(t *testing.T) {
				fail := func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Retry-After", "7")
					w.Header().Set("X-Request-Id", "request-test")
					w.WriteHeader(test.status)
					_, _ = io.WriteString(w, test.body)
				}
				router, metrics := routerFixture(t, fail, fail, nil)
				if failover {
					response := callRouter(t, router, context.Background())
					drain(t, response)
					if response.StatusCode != 503 || failoverReason(t, router, "turn-one") != "congestion" {
						t.Fatal("primary did not request failover")
					}
				}
				router.ReleaseTurn("turn-one")
				router.AssignTurn("turn-one", "", "", true, nil)
				response := callRouter(t, router, context.Background())
				if body := strings.TrimSpace(drain(t, response)); body != test.body || response.StatusCode != test.status || response.Header.Get("Retry-After") != "7" {
					t.Fatalf("upstream error lost: status=%d body=%q retry=%q", response.StatusCode, body, response.Header.Get("Retry-After"))
				}
				count := 1
				if failover {
					count++
				}
				for range count {
					value := nextMetric(t, metrics)
					if value.ok || !value.tags.HTTP || !value.tags.FairShare || value.tags.Queue != test.queue || value.tags.Quota != test.quota {
						t.Fatalf("HTTP error evidence lost: %+v", value)
					}
				}
			})
		}
	}
}

func TestClassifyErrorTextConfirmedKeywords(t *testing.T) {
	for _, test := range []struct {
		body   string
		status int
		want   MetricTags
	}{
		{"FAIR-SHARE", 503, MetricTags{FairShare: true}},
		{`{"message":"fair_share queue"}`, 429, MetricTags{FairShare: true, Queue: true, Quota: true}},
		{"fair share", 500, MetricTags{FairShare: true}},
		{"rate_limit", 500, MetricTags{Quota: true}},
		{"rate-limit", 500, MetricTags{Quota: true}},
		{"rate limit", 500, MetricTags{Quota: true}},
		{"quota", 503, MetricTags{Quota: true}},
		{"", 429, MetricTags{Quota: true}},
		{"timeout", 504, MetricTags{Timeout: true}},
		{"timed out", 504, MetricTags{Timeout: true}},
		{"service unavailable; capacity exhausted", 503, MetricTags{}},
	} {
		if got := classifyErrorText(test.status, []byte(test.body)); got != test.want {
			t.Errorf("%q: got %+v, want %+v", test.body, got, test.want)
		}
	}
}

func TestHTTPErrorSummaryAndDiagnosticsAreBounded(t *testing.T) {
	for _, text := range []string{"", " \n\t", strings.Repeat("x", 4096) + "fair-share queue"} {
		t.Run(fmt.Sprint(len(text)), func(t *testing.T) {
			var logs bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
			defer slog.SetDefault(previous)
			router, metrics := routerFixture(t, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Retry-After", "3")
				w.Header().Set("X-Request-Id", "bounded-test")
				w.WriteHeader(400)
				_, _ = io.WriteString(w, text)
			}, success, nil)
			body := strings.TrimSpace(drain(t, callRouter(t, router, context.Background())))
			value := nextMetric(t, metrics)
			want := strings.TrimSpace(text[:min(len(text), 512)])
			if want == "" {
				want = "GPT upstream rejected request"
			}
			if body != want || value.tags.FairShare || value.tags.Queue {
				t.Fatal(body, value)
			}
			var record map[string]any
			if err := json.Unmarshal(logs.Bytes(), &record); err != nil {
				t.Fatal(err, logs.String())
			}
			if record["provider"] != "model_hub" || record["status"] != float64(400) || record["retry_after"] != "3" ||
				record["request_id"] != "bounded-test" || record["body_snippet"] != text[:min(len(text), 256)] {
				t.Fatal(record)
			}
			for _, secret := range []string{"fixture-primary", "Authorization", "preserve cache", router.Token()} {
				if strings.Contains(logs.String(), secret) {
					t.Fatal("request data leaked into diagnostics")
				}
			}
		})
	}
}

func TestHTTPErrorBodyReadUsesFirstByteTimeout(t *testing.T) {
	router, metrics := routerFixture(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(503)
		_, _ = io.WriteString(w, "fair-share retry budget exceeded; please retry")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}, success, func(config *Config) { config.FirstByteTimeout = 50 * time.Millisecond })
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	response := callRouter(t, router, ctx)
	drain(t, response)
	if response.StatusCode != 503 || failoverReason(t, router, "turn-one") != "congestion" {
		t.Fatal(response.StatusCode)
	}
	first := nextMetric(t, metrics)
	if first.ok || !first.tags.FairShare || !first.tags.HTTP {
		t.Fatal(first)
	}
}

func TestSlowRequestCountsAsSecondaryLimitError(t *testing.T) {
	for _, seconds := range []int64{300, 301} {
		t.Run(fmt.Sprint(seconds), func(t *testing.T) {
			var logs bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
			defer slog.SetDefault(previous)
			var clock atomic.Int64
			clock.Store(time.Now().Unix())
			router, metrics := routerFixture(t, func(w http.ResponseWriter, r *http.Request) {
				clock.Add(seconds)
				success(w, r)
			}, success, func(config *Config) { config.Now = func() time.Time { return time.Unix(clock.Load(), 0) } })
			if body := drain(t, callRouter(t, router, context.Background())); body != completedSSE {
				t.Fatal(body)
			}
			value := nextMetric(t, metrics)
			if seconds == 300 {
				if !value.ok || value.tags.congestion() || logs.Len() != 0 {
					t.Fatal(value, logs.String())
				}
				return
			}
			if value.ok || !value.tags.Timeout || !value.tags.congestion() {
				t.Fatalf("expected >300s slow request to count as secondary limit error: %+v", value)
			}
			var record map[string]any
			if err := json.Unmarshal(logs.Bytes(), &record); err != nil {
				t.Fatal(err, logs.String())
			}
			if record["level"] != "WARN" || record["provider"] != "model_hub" || record["status"] != float64(200) ||
				record["prelude_ms"] != float64(301000) || record["total_ms"] != float64(301000) {
				t.Fatal(record)
			}
		})
	}
}

func TestBreakerProbeAndRampOverHTTP(t *testing.T) {
	var clock atomic.Int64
	clock.Store(time.Now().Unix())
	var failing atomic.Bool
	failing.Store(true)
	probeEntered, releaseProbe := make(chan struct{}, 1), make(chan struct{})
	var probing atomic.Bool
	router, metrics := routerFixture(t, func(writer http.ResponseWriter, request *http.Request) {
		if failing.Load() {
			writer.WriteHeader(503)
			return
		}
		if probing.Load() {
			probeEntered <- struct{}{}
			select {
			case <-releaseProbe:
			case <-request.Context().Done():
				return
			}
		}
		success(writer, request)
	}, success, func(config *Config) {
		config.Now = func() time.Time { return time.Unix(clock.Load(), 0) }
	})
	for i := range 2 {
		drain(t, callRouterTurn(t, router, context.Background(), fmt.Sprintf("trip-%d", i)))
		nextMetric(t, metrics)
		router.ReleaseTurn(fmt.Sprintf("trip-%d", i))
	}
	drain(t, callRouterTurn(t, router, context.Background(), "open-turn"))
	if value := nextMetric(t, metrics); value.tags.Reason != "breaker_open" || value.provider != "ferry" {
		t.Fatal(value)
	}
	clock.Add(120)
	failing.Store(false)
	probing.Store(true)
	drain(t, callRouterTurn(t, router, context.Background(), "open-turn"))
	if value := nextMetric(t, metrics); value.tags.Reason != "breaker_open" || value.provider != "ferry" {
		t.Fatal(value)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		drain(t, callRouterTurn(t, router, context.Background(), "probe-turn"))
	}()
	<-probeEntered
	drain(t, callRouterTurn(t, router, context.Background(), "overflow-turn"))
	if value := nextMetric(t, metrics); value.tags.Reason != "overflow" || value.provider != "ferry" {
		t.Fatal(value)
	}
	probing.Store(false)
	close(releaseProbe)
	<-done
	if value := nextMetric(t, metrics); value.tags.Reason != "half_open_probe" || !value.ok {
		t.Fatal(value)
	}
	if status := router.Status(); status.State != "closed" || status.EffectiveLimit != 1 {
		t.Fatal(status)
	}
	router.ReleaseTurn("probe-turn")
	for limit := 2; limit <= 5; limit++ {
		clock.Add(15)
		for j := range 3 {
			drain(t, callRouterTurn(t, router, context.Background(), fmt.Sprintf("ramp-%d-%d", limit, j)))
			nextMetric(t, metrics)
			router.ReleaseTurn(fmt.Sprintf("ramp-%d-%d", limit, j))
		}
		if status := router.Status(); status.EffectiveLimit != limit {
			t.Fatal(status)
		}
	}
}

func TestTurnNeverBouncesProvidersOverHTTP(t *testing.T) {
	var clock atomic.Int64
	clock.Store(time.Now().Unix())
	router, metrics := routerFixture(t, success, success, func(config *Config) {
		config.Now = func() time.Time { return time.Unix(clock.Load(), 0) }
	})
	router.ReleaseTurn("turn-one")
	router.AssignTurn("turn-one", "room", "worker", true, nil)
	for range 3 {
		clock.Add(3600)
		drain(t, callRouter(t, router, context.Background()))
		if value := nextMetric(t, metrics); value.provider != "ferry" || !value.ok {
			t.Fatal(value)
		}
	}
	router.ReleaseTurn("turn-one")
	drain(t, callRouterTurn(t, router, context.Background(), "next-turn"))
	if value := nextMetric(t, metrics); value.provider != "model_hub" || !value.ok {
		t.Fatal(value)
	}
}

func TestMultilineAndOversizeSSEDiagnostics(t *testing.T) {
	stream := &streamDiagnostics{}
	input := "event: error\r\ndata: {\"error\":\r\ndata: {\"message\":\"fair_share queued\"}}\r\n\r\n"
	for _, value := range []byte(input) {
		stream.observe([]byte{value})
	}
	if !stream.failed || !stream.tags.FairShare || !stream.tags.Queue {
		t.Fatal(stream)
	}
	stream = &streamDiagnostics{}
	stream.observe([]byte("data: " + strings.Repeat("x", diagnosticLimit+10) + "\n\n"))
	stream.observe([]byte(completedSSE))
	if stream.failed || !stream.terminal || len(stream.pending) > diagnosticLimit || len(stream.data) > diagnosticLimit {
		t.Fatal("oversize frame poisoned parser")
	}
}

func TestOversizeCompletedEventRemainsTerminal(t *testing.T) {
	for _, payload := range []string{
		"data: " + strings.Repeat("x", diagnosticLimit+10) + "\n",
		strings.Repeat("data: "+strings.Repeat("x", 1024)+"\n", 65),
	} {
		stream := &streamDiagnostics{}
		input := []byte("event: response.completed\n" + payload + "\n")
		for len(input) > 0 {
			count := min(4096, len(input))
			stream.observe(input[:count])
			input = input[count:]
		}
		if !stream.terminal || stream.failed {
			t.Fatalf("oversize completed event lost its successful terminal state: %+v", stream)
		}
	}
}

type disconnectTransport struct {
	body io.Reader
}

func (transport disconnectTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}},
		Body: io.NopCloser(transport.body)}, nil
}

type disconnectWriter struct {
	*httptest.ResponseRecorder
	cancel context.CancelFunc
	ending string
	reject bool
	closed bool
}

func (writer *disconnectWriter) Write(chunk []byte) (int, error) {
	terminal := strings.HasSuffix(writer.Body.String()+string(chunk), writer.ending)
	if writer.closed || (terminal && writer.reject) {
		writer.cancel()
		return 0, context.Canceled
	}
	count, err := writer.ResponseRecorder.Write(chunk)
	if terminal {
		writer.closed = true
		writer.cancel()
	}
	return count, err
}

func TestCompletedStreamDisconnectPreservesSuccess(t *testing.T) {
	created := "data: {\"type\":\"response.created\"}\n\n"
	oversize := "event: response.completed\ndata: {\"output\":\"" + strings.Repeat("x", diagnosticLimit+10) + "\"}\n\n"
	for _, test := range []struct {
		name, prefix, ending, trailer string
		reject, wantOK                bool
	}{
		{"prelude", completedSSE, "", "", false, true},
		{"stream", created, completedSSE, "", false, true},
		{"oversize", created, oversize, "", false, true},
		{"oversize_prelude", "", oversize, "", false, true},
		{"finish", created, strings.TrimRight(completedSSE, "\n"), "", false, true},
		{"trailing_write_error", created, completedSSE, ": keepalive\n\n", false, true},
		{"oversize_trailing_write_error", created, oversize, ": keepalive\n\n", false, true},
		{"terminal_write_error", created, completedSSE, "", true, false},
		{"incomplete", "", created, "", false, false},
		{"failed", created, "data: {\"type\":\"response.failed\"}\n\n" + completedSSE, "", false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			router, metrics := routerFixture(t, success, success, func(config *Config) {
				config.RampCleanCount = 1
			})
			router.client = &http.Client{Transport: disconnectTransport{io.MultiReader(
				strings.NewReader(test.prefix), strings.NewReader(test.ending), strings.NewReader(test.trailer))}}
			router.control.status.EffectiveLimit = 1
			router.AssignTurn("completed", "", "", false, nil)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ending := test.ending
			if ending == "" {
				ending = test.prefix
			}
			writer := &disconnectWriter{ResponseRecorder: httptest.NewRecorder(), cancel: cancel, ending: ending, reject: test.reject}
			request := httptest.NewRequest(http.MethodPost, router.BaseURL("completed")+"/responses", strings.NewReader(`{}`)).WithContext(ctx)
			request.Header.Set("Authorization", "Bearer "+router.Token())
			router.ServeHTTP(writer, request)
			value := nextMetric(t, metrics)
			if value.ok != test.wantOK || value.tags.Cancelled == test.wantOK || value.tags.Reason != "primary" {
				t.Fatalf("completion followed by disconnect misclassified: %+v", value)
			}
			if router.Status().InFlightModelHub != 0 {
				t.Fatal("request slot not released", router.Status())
			}
			if test.wantOK {
				if router.Status().EffectiveLimit != 2 {
					t.Fatal("successful completion did not ramp up", router.Status())
				}
				if writer.Body.String() != test.prefix+test.ending {
					t.Fatal("successful stream was not fully delivered")
				}
			}
		})
	}
}

func TestFirstByteTimerDoesNotLimitStreamDuration(t *testing.T) {
	router, metrics := routerFixture(t, func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(writer, "data: {\"type\":\"response.created\"}\n\n")
		writer.(http.Flusher).Flush()
		time.Sleep(250 * time.Millisecond)
		_, _ = io.WriteString(writer, completedSSE)
	}, success, func(config *Config) { config.FirstByteTimeout = 100 * time.Millisecond })
	drain(t, callRouter(t, router, context.Background()))
	if value := nextMetric(t, metrics); !value.ok || value.provider != "model_hub" {
		t.Fatal(value)
	}
}

func TestCloseCancelsActiveRequestAndReleasesSlot(t *testing.T) {
	entered := make(chan struct{})
	router, metrics := routerFixture(t, func(_ http.ResponseWriter, request *http.Request) {
		_, _ = io.Copy(io.Discard, request.Body)
		close(entered)
		<-request.Context().Done()
	}, success, nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		response := callRouter(t, router, context.Background())
		drain(t, response)
	}()
	<-entered
	if err := router.Close(); err != nil {
		t.Fatal(err)
	}
	<-done
	if value := nextMetric(t, metrics); !value.tags.Cancelled || router.Status().InFlightModelHub != 0 ||
		router.Status().TotalFailover != 0 {
		t.Fatal(value, router.Status())
	}
}

func TestCompactRequiresSeparateFerryProcess(t *testing.T) {
	for _, endpoint := range []string{"responses/compact", "other/compact"} {
		t.Run(endpoint, func(t *testing.T) {
			var primaryCalls, ferryCalls, callbacks atomic.Int32
			router, metrics := routerFixture(t, func(writer http.ResponseWriter, request *http.Request) {
				primaryCalls.Add(1)
				success(writer, request)
			}, func(writer http.ResponseWriter, request *http.Request) {
				ferryCalls.Add(1)
				if request.URL.Path != "/v1/"+endpoint {
					t.Error(request.URL.Path)
				}
				success(writer, request)
			}, nil)
			router.AssignTurn("compact", "room", "worker", false, func() { callbacks.Add(1) })
			call := func() int {
				request, _ := http.NewRequest(http.MethodPost, router.BaseURL("compact")+"/"+endpoint, strings.NewReader(`{}`))
				request.Header.Set("Authorization", "Bearer "+router.Token())
				response, err := http.DefaultClient.Do(request)
				if err != nil {
					t.Fatal(err)
				}
				drain(t, response)
				return response.StatusCode
			}
			if status := call(); status != 503 || callbacks.Load() != 1 || failoverReason(t, router, "compact") != "compact" || primaryCalls.Load() != 0 || ferryCalls.Load() != 0 {
				t.Fatal("compact crossed providers", status)
			}
			if status := router.Status(); status.State != "closed" || status.EffectiveLimit != 5 || len(router.RoomCeilings()) != 0 || status.TotalPrimary != 0 {
				t.Fatal("compact changed congestion state", status)
			}
			response := callRouterTurn(t, router, context.Background(), "compact")
			drain(t, response)
			if response.StatusCode != 503 || ferryCalls.Load() != 0 || callbacks.Load() != 1 {
				t.Fatal("dying process was allowed to continue")
			}
			router.ReleaseTurn("compact")
			router.AssignTurn("compact", "room", "worker", true, nil)
			if status := call(); status != 200 || ferryCalls.Load() != 1 {
				t.Fatal(status)
			}
			if value := nextMetric(t, metrics); !value.ok || value.provider != "ferry" {
				t.Fatal(value)
			}
		})
	}
}

func TestEncryptedHistory400PassesThroughWithoutCrossProviderReplay(t *testing.T) {
	for _, body := range []string{
		`{"error":{"message":"The encrypted content for item rs_47a0 could not be verified. Reason: Encrypted content could not be decrypted or parsed."}}`,
		`{"error":{"message":"Item with id 'rs_2c1d' not found. Items are not persisted when store is set to false."}}`,
	} {
		for _, forceFerry := range []bool{false, true} {
			t.Run(fmt.Sprint(forceFerry, body[:24]), func(t *testing.T) {
				var calls atomic.Int32
				failure := func(writer http.ResponseWriter, _ *http.Request) {
					calls.Add(1)
					writer.WriteHeader(400)
					_, _ = io.WriteString(writer, body)
				}
				router, metrics := routerFixture(t, failure, failure, nil)
				binding := router.AssignTurn("turn-one", "room", "worker", forceFerry, nil)
				response := callRouter(t, router, context.Background())
				if got := strings.TrimSpace(drain(t, response)); got != body || response.StatusCode != 400 || calls.Load() != 1 || failoverReason(t, router, "turn-one") != "" {
					t.Fatal(response.StatusCode, got, calls.Load())
				}
				if value := nextMetric(t, metrics); value.tags.Cancelled || value.provider != binding.Provider || value.ok {
					t.Fatal(value)
				}
				if status := router.Status(); status.State != "closed" || status.EffectiveLimit != 5 || status.TotalFailover != 0 {
					t.Fatal(status)
				}
			})
		}
	}
}

func TestUnknownReleasedAndLatePrimaryRoutesNeverReachFerry(t *testing.T) {
	var primaryCalls, ferryCalls atomic.Int32
	router, _ := routerFixture(t, func(writer http.ResponseWriter, request *http.Request) {
		primaryCalls.Add(1)
		success(writer, request)
	}, func(writer http.ResponseWriter, request *http.Request) {
		ferryCalls.Add(1)
		success(writer, request)
	}, nil)
	call := func(route, endpoint string) int {
		request, _ := http.NewRequest(http.MethodPost, router.BaseURL(route)+"/"+endpoint, strings.NewReader(`{}`))
		request.Header.Set("Authorization", "Bearer "+router.Token())
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		drain(t, response)
		return response.StatusCode
	}
	for _, endpoint := range []string{"responses", "responses/compact"} {
		if status := call("unknown", endpoint); status != http.StatusGone {
			t.Fatal("unknown route was registered", status)
		}
	}
	router.AssignTurn("turn#0", "room", "worker", false, nil)
	if status := call("turn#0", "responses/compact"); status != 503 || failoverReason(t, router, "turn#0") != "compact" {
		t.Fatal(status)
	}
	if binding := router.AssignTurn("turn#0", "room", "worker", true, nil); !binding.Primary {
		t.Fatal("existing route was rewritten to Ferry")
	}
	router.AssignTurn("turn#1", "room", "worker", true, nil)
	if status := call("turn#0", "responses"); status != 503 || primaryCalls.Load() != 0 || ferryCalls.Load() != 0 {
		t.Fatal("late primary request crossed providers", status)
	}
	router.ReleaseTurn("turn#0")
	if status := call("turn#0", "responses"); status != http.StatusGone {
		t.Fatal("released primary route was revived", status)
	}
	if status := call("turn#1", "responses"); status != 200 || ferryCalls.Load() != 1 {
		t.Fatal("replacement route failed", status)
	}
	router.ReleaseTurn("turn#1")
	if status := call("turn#1", "responses/compact"); status != http.StatusGone || ferryCalls.Load() != 1 || len(router.control.turns) != 0 {
		t.Fatal("released Ferry route was revived", status)
	}
}
