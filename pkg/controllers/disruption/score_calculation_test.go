/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package disruption

import (
	"math"
	"testing"
)

// The reference price is $0.03 per vCPUe-hour, about c7g.12xlarge's: $1.80/h for 48 vCPU and 96 GiB, 60 vCPUe.
func TestMoveValue(t *testing.T) {
	const referencePrice = 0.03
	cases := []struct {
		name         string
		inputs       moveScoreInputs
		gain         float64
		evictionCost float64
		score        float64
		feasible     bool
	}{
		{
			name:   "on-demand node deleted onto existing nodes",
			inputs: moveScoreInputs{Freed: atWeightOne(6), SourcePriceUSDPerHour: 0.30, EvictedMemoryGiB: 4},
			// 6 vCPUe freed plus $0.30/h ÷ $0.03 = 10 vCPUe; 4 GiB evicted is 0.5 vCPUe.
			gain: 16, evictionCost: 0.5, score: 32, feasible: true,
		},
		{
			name:   "reserved node emptied onto existing nodes",
			inputs: moveScoreInputs{Freed: atWeightOne(60), SourcePriceUSDPerHour: 1.8e-7, EvictedMemoryGiB: 16},
			// Reserved is priced at the on-demand price ÷ 10⁷, so it gains its capacity and next to nothing in savings.
			gain: 60.000006, evictionCost: 2, score: 30.000003, feasible: true,
		},
		{
			name:   "node replaced by a smaller new node",
			inputs: moveScoreInputs{Freed: atWeightOne(12), SourcePriceUSDPerHour: 0.60, BroughtIntoUse: atWeightOne(6), NewNodePriceUSDPerHour: 0.30, EvictedMemoryGiB: 24},
			// 12 − 6 + ($0.60 − $0.30) ÷ $0.03 = 16.
			gain: 16, evictionCost: 3, score: 16.0 / 3, feasible: true,
		},
		{
			name:   "move reactivating a standby node",
			inputs: moveScoreInputs{Freed: atWeightOne(12), SourcePriceUSDPerHour: 0.60, BroughtIntoUse: atWeightOne(6), StandbyPricesUSDPerHour: map[string]float64{"standby": 0.15}, EvictedMemoryGiB: 8},
			// 12 − 6 + ($0.60 − $0.15) ÷ $0.03 = 21.
			gain: 21, evictionCost: 1, score: 21, feasible: true,
		},
		{
			name:   "move whose pods request no memory",
			inputs: moveScoreInputs{Freed: atWeightOne(1), SourcePriceUSDPerHour: 0.03},
			// The least eviction cost is 1 GiB's worth.
			gain: 2, evictionCost: 0.125, score: 16, feasible: true,
		},
		{
			name:   "full reserved node evacuated onto an empty reserved node",
			inputs: moveScoreInputs{Freed: atWeightOne(60), SourcePriceUSDPerHour: 1.8e-7, BroughtIntoUse: atWeightOne(60), StandbyPricesUSDPerHour: map[string]float64{"standby": 1.8e-7}, EvictedMemoryGiB: 96},
			gain:   0, evictionCost: 12, score: 0, feasible: false,
		},
		{
			name: "on-demand node moved onto a reserved standby node in a NodePool with a lower weight",
			inputs: moveScoreInputs{
				Freed: []weightedCapacity{{CapacityVCPUe: 48, Weight: 0.4}}, SourcePriceUSDPerHour: 1.44,
				BroughtIntoUse: []weightedCapacity{{CapacityVCPUe: 72, Weight: 0.1}}, StandbyPricesUSDPerHour: map[string]float64{"standby": 0},
				EvictedMemoryGiB: 64,
			},
			// 0.4 × 48 − 0.1 × 72 + $1.44 ÷ $0.03 = 19.2 − 7.2 + 48 = 60.
			gain: 60, evictionCost: 8, score: 7.5, feasible: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := computeScore(tc.inputs, referencePrice)
			if !nearlyEqual(got.GainVCPUe, tc.gain) || !nearlyEqual(got.EvictionCostVCPUe, tc.evictionCost) || !nearlyEqual(got.Score, tc.score) {
				t.Fatalf("gain %v, eviction cost %v, score %v; want %v, %v, %v", got.GainVCPUe, got.EvictionCostVCPUe, got.Score, tc.gain, tc.evictionCost, tc.score)
			}
			if feasible := got.evaluationResult() == moveEvaluationFeasible; feasible != tc.feasible {
				t.Fatalf("feasible = %v, want %v", feasible, tc.feasible)
			}
		})
	}
}

func atWeightOne(capacityVCPUe float64) []weightedCapacity {
	return []weightedCapacity{{CapacityVCPUe: capacityVCPUe, Weight: 1}}
}

func nearlyEqual(a, b float64) bool {
	return math.Abs(a-b) < 1e-6
}
