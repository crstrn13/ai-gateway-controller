package contract

import (
	"encoding/json"
	"github.com/opendatahub-io/ai-gateway-controller/pkg/envelope"
	"testing"
)

func TestConfiguredWeightsAreNotNormalizedOnWire(t *testing.T) {
	var wire envelope.Envelope
	if err := json.Unmarshal([]byte(`{"overlay":{"selection_policy":{"mode":"weightedRandom"},"candidates":[{"cluster":"a","selection_group":0,"traffic_weight":50},{"cluster":"b","selection_group":0,"traffic_weight":25},{"cluster":"c","selection_group":0,"traffic_weight":25}]}}`), &wire); err != nil {
		t.Fatal(err)
	}
	if !WeightsMatch(wire, map[string]int{"a": 50, "b": 25, "c": 25}) {
		t.Fatal("configured vector rejected")
	}
	if WeightsMatch(wire, map[string]int{"a": 2, "b": 1, "c": 1}) {
		t.Fatal("ratio-equivalent vector must have a different wire revision")
	}
	if WeightsMatch(wire, map[string]int{"a": 50, "b": 50, "c": 0}) {
		t.Fatal("disabled provider still on wire")
	}
	wire.Overlay.Candidates[1] = wire.Overlay.Candidates[0]
	if WeightsMatch(wire, map[string]int{"a": 50, "b": 25, "c": 25}) {
		t.Fatal("duplicate candidate accepted")
	}
}

func TestEqualWeightsRequireRandomPolicyAndNumericGroup(t *testing.T) {
	var wire envelope.Envelope
	if err := json.Unmarshal([]byte(`{"overlay":{"selection_policy":{"mode":"random"},"candidates":[{"cluster":"a","selection_group":0},{"cluster":"b","selection_group":0}]}}`), &wire); err != nil {
		t.Fatal(err)
	}
	weights := map[string]int{"a": 50, "b": 50, "c": 0}
	if !WeightsMatch(wire, weights) {
		t.Fatal("equal-weight random group rejected")
	}
	wire.Overlay.Candidates[1].SelectionGroup = nil
	if WeightsMatch(wire, weights) {
		t.Fatal("missing numeric group accepted")
	}
}
