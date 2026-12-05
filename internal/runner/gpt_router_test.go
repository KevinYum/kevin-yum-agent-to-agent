package runner

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func TestRouterRuntimeOptionsAndResume(t *testing.T) {
	t.Setenv("A2A_GPT_ROUTER_KEY", "stale-parent-credential")
	for _, session := range []string{"", "resumed-session"} {
		start := model.Start{RouterBaseURL: "http://127.0.0.1:1234/t/turn/v1", RouterToken: "fixture-local-credential",
			Agent: model.Agent{Runner: "codex", Provider: "auto", SessionID: session}}
		executor := &Runner{}
		command, output, err := executor.command(start)
		if output != "" {
			defer os.Remove(output)
		}
		if err != nil {
			t.Fatal(err)
		}
		args := strings.Join(command.Args, " ")
		for _, required := range []string{
			"model_provider=a2a_gpt", `model_providers.a2a_gpt.wire_api="responses"`,
			`model_providers.a2a_gpt.base_url="http://127.0.0.1:1234/t/turn/v1"`,
			`model_providers.a2a_gpt.env_key="A2A_GPT_ROUTER_KEY"`, "--model gpt-6-astra",
		} {
			if !strings.Contains(args, required) {
				t.Fatal("missing runtime option", required)
			}
		}
		if strings.Contains(args, start.RouterToken) || strings.Contains(args, "model_provider=auto") ||
			!slices.Contains(command.Env, "A2A_GPT_ROUTER_KEY="+start.RouterToken) ||
			slices.Contains(command.Env, "A2A_GPT_ROUTER_KEY=stale-parent-credential") {
			t.Fatal("unsafe router credential propagation")
		}
		if session != "" && (!slices.Contains(command.Args, "resume") || !slices.Contains(command.Args, session)) {
			t.Fatal("lost resumed session")
		}
	}
}

func TestUnroutedProvidersKeepExistingCommand(t *testing.T) {
	t.Setenv("A2A_GPT_ROUTER_KEY", "stale-parent-credential")
	for _, provider := range []string{"", "auto", "ferry", "model_hub"} {
		start := model.Start{Agent: model.Agent{Runner: "codex", Provider: provider}}
		command, output, err := (&Runner{}).command(start)
		if output != "" {
			defer os.Remove(output)
		}
		if err != nil {
			t.Fatal(err)
		}
		args := strings.Join(command.Args, " ")
		if strings.Contains(args, "a2a_gpt") || strings.Contains(args, "model_provider=auto") ||
			((provider == "ferry" || provider == "model_hub") && !strings.Contains(args, "model_provider="+provider)) {
			t.Fatal(args)
		}
		for _, entry := range command.Env {
			if strings.HasPrefix(entry, "A2A_GPT_ROUTER_KEY=") {
				t.Fatal("router key inherited by an unrouted turn")
			}
		}
	}
}

func TestRouterUsesBoundActualModel(t *testing.T) {
	start := model.Start{RouterBaseURL: "http://127.0.0.1:1234/t/turn/v1", RouterToken: "fixture",
		Agent: model.Agent{Runner: "codex", Model: "ferry-gpt-6-astra-ap", SessionID: "ferry-only"}}
	command, output, err := (&Runner{}).command(start)
	if output != "" {
		defer os.Remove(output)
	}
	if err != nil {
		t.Fatal(err)
	}
	if args := strings.Join(command.Args, " "); !strings.Contains(args, "--model ferry-gpt-6-astra-ap ferry-only") || strings.Contains(args, "--model gpt-6-astra ") {
		t.Fatal(args)
	}
}

func TestRoutedCodexDoesNotPublishEstimatedRequestCounts(t *testing.T) {
	executor := Runner{Executables: map[string]string{"codex": script(t, `
printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","text":"done","id":"a"}}'
printf '%s\n' '{"type":"turn.completed"}'
`)}, HealthEvery: time.Millisecond}
	var count int
	executor.OnHealth = func(snapshots []model.RequestMetricSnapshot) { count += len(snapshots) }
	result := executor.Run(context.Background(), model.Start{RouterBaseURL: "http://127.0.0.1:1/t/turn/v1",
		RouterToken: "fixture", Agent: model.Agent{Runner: "codex", Provider: "auto"}}, nil)
	if result.Phase != model.Succeeded || count != 0 {
		t.Fatal(result, count)
	}
	health := NewRequestHealth(model.Start{RouterBaseURL: "loopback", Agent: model.Agent{Runner: "codex"}})
	health.Observe(map[string]any{"type": "error", "message": "HTTP 503 queued"}, time.Now())
	health.Stderr("HTTP 429 timeout", time.Now())
	health.Finish(time.Now(), model.Failed, "turn_timeout")
	if len(health.Snapshots()) != 0 {
		t.Fatal("routed failures counted twice")
	}
}
