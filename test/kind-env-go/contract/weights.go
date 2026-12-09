package contract

import (
	"encoding/json"
	"github.com/opendatahub-io/ai-gateway-controller/pkg/envelope"
)

// WeightsMatch checks the configured wire weights without normalizing them.
// Equal-weight groups use random selection; zero weights must be absent.
func WeightsMatch(wire envelope.Envelope, weights map[string]int) bool {
	active := 0
	first := -1
	equal := true
	for _, w := range weights {
		if w > 0 {
			active++
			if first < 0 {
				first = w
			} else if w != first {
				equal = false
			}
		}
	}
	if len(wire.Overlay.Candidates) != active {
		return false
	}
	var policy struct {
		Mode string `json:"mode"`
	}
	if len(wire.Overlay.SelectionPolicy) > 0 {
		if json.Unmarshal(wire.Overlay.SelectionPolicy, &policy) != nil {
			return false
		}
	}
	wantPolicy := ""
	if active > 1 {
		wantPolicy = "random"
		if !equal {
			wantPolicy = "weightedRandom"
		}
	}
	if policy.Mode != wantPolicy {
		return false
	}
	seen := map[string]bool{}
	for _, candidate := range wire.Overlay.Candidates {
		w, ok := weights[candidate.Cluster]
		if !ok || w <= 0 || seen[candidate.Cluster] {
			return false
		}
		seen[candidate.Cluster] = true
		if active > 1 && (candidate.SelectionGroup == nil || *candidate.SelectionGroup != 0) {
			return false
		}
		if !equal && (candidate.TrafficWeight == nil || int(*candidate.TrafficWeight) != w) {
			return false
		}
	}
	return true
}
