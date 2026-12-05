package model

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestDomainAndEnvelopes(t *testing.T) {
	if _, exists := reflect.TypeFor[Agent]().FieldByName("Phase"); exists {
		t.Fatal("agent phase must be derived from turns")
	}
	for _, phase := range []Phase{Queued, Running, Succeeded, Failed, Interrupted} {
		if phase.Terminal() != (phase != Queued && phase != Running) {
			t.Fatal(phase)
		}
	}
	kinds := []MessageType{Hello, Ping, Pong, StartTurn, CancelTurn, Accepted, TurnResult, ResultAck}
	unique := map[MessageType]bool{}
	for _, kind := range kinds {
		unique[kind] = true
		envelope := Wrap(kind, "turn", 42, NodeHello{RunningTurns: []RunningTurn{{TurnID: "turn", SessionEpoch: 42}}})
		data, err := json.Marshal(envelope)
		if err != nil {
			t.Fatal(err)
		}
		var decoded Envelope
		if err := json.Unmarshal(data, &decoded); err != nil || decoded.Type != kind || decoded.SessionEpoch != 42 || decoded.ID == "" {
			t.Fatalf("%+v %v", decoded, err)
		}
	}
	if len(unique) != 8 {
		t.Fatal(unique)
	}
	status := NodeStatus{State: Ready, LastLeaseMono: time.Now()}
	if time.Since(status.LastLeaseMono) < 0 {
		t.Fatal("invalid monotonic lease")
	}
}

func TestRouterOptionsNeverSerializeOrDeserialize(t *testing.T) {
	start := Start{TurnID: "turn", RouterBaseURL: "fixture-private-url", RouterToken: "fixture-private-credential"}
	data, err := json.Marshal(start)
	if err != nil || strings.Contains(string(data), "fixture-private") || strings.Contains(string(data), "Router") {
		t.Fatal("runtime options serialized")
	}
	var decoded Start
	if err := json.Unmarshal([]byte(`{"RouterBaseURL":"injected","RouterToken":"injected","router_token":"injected"}`), &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.RouterBaseURL != "" || decoded.RouterToken != "" {
		t.Fatal("remote message injected runtime credentials")
	}
}

func TestSessionProtocolOptionalFieldsAndProgressMerge(t *testing.T) {
	for _, value := range []any{Start{}, Result{MadeProgress: true}} {
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"session_pool", "session_updates", "made_progress", `"guide"`} {
			if strings.Contains(string(data), key) {
				t.Fatal("optional or local-only field serialized", string(data))
			}
		}
	}
	pool := SessionPool{Epoch: 3}
	pool.Apply(SessionUpdate{Slot: "model_hub:model", ID: "primary", Path: "/primary", Node: "mac", MadeProgress: true})
	pool.Apply(SessionUpdate{Slot: "ferry:model", ID: "ferry", MadeProgress: true, HandoffFromID: "primary", HandoffFromSeq: 1, GuideHash: "guide"})
	pool.Apply(SessionUpdate{Slot: "ferry:model", ID: "ferry"})
	pool.Apply(SessionUpdate{Slot: "", MadeProgress: true})
	if pool.LastSeq != 2 || pool.Slots["ferry:model"].HandoffFromSeq != 1 || pool.Slots["ferry:model"].GuideHash != "guide" {
		t.Fatal(pool)
	}
	start := Start{SessionPool: &pool, Guide: "instructions"}
	data, _ := json.Marshal(start)
	var restored Start
	if err := json.Unmarshal(data, &restored); err != nil || !reflect.DeepEqual(start, restored) {
		t.Fatal(restored, err)
	}
	pool.Apply(SessionUpdate{Slot: "ferry:model", Clear: true})
	if len(pool.Slots) != 2 || pool.Slots["ferry:model"].ID != "" || pool.Slots["ferry:model"].GuideHash != "" || pool.Slots["ferry:model"].ProgressSeq != 2 || pool.Slots["model_hub:model"].ID != "primary" || pool.LastSeq != 2 {
		t.Fatal(pool)
	}
	pool.Apply(SessionUpdate{Slot: "new:model", ID: "broken", Path: "/new", Node: "mac", MadeProgress: true, Clear: true, GuideHash: "guide"})
	cleared := pool.Slots["new:model"]
	if cleared.ID != "" || cleared.GuideHash != "" || cleared.Path != "/new" || cleared.Node != "mac" || cleared.ProgressSeq != 3 || pool.LastSeq != 3 {
		t.Fatal("clearing a new slot lost readable history", pool)
	}
}
