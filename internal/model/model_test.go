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
