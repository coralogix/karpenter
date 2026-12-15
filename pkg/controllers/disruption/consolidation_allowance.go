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
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/samber/lo"
	"k8s.io/utils/clock"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

const (
	invalidConsolidationAllowance           = "InvalidConsolidationAllowance"
	defaultAllowanceFromIdleCapacityPercent = 0.15
	defaultAllowanceFromMissedSavingPercent = 1.5
)

// allowanceFunc returns a NodePool's allowance, in vCPUe: the eviction cost it may spend on its next move.
type allowanceFunc func(nodePool string) float64

// consolidationAllowances is the in-memory pacing state of score-based NodePools (ADR-0016). Only the disruption loop
// uses it, so it needs no lock.
type consolidationAllowances struct {
	clock clock.Clock
	// start stands in for the last move of a NodePool that has not moved since the controller started.
	start    time.Time
	lastMove map[string]time.Time
	paces    map[string]nodePoolPace
}

// nodePoolPace holds what a NodePool's allowance grows from in this pass.
type nodePoolPace struct {
	idleCapacityPercentPerMinute float64
	missedSavingPercentPerMinute float64
	waste                        nodePoolWaste
	missedSavingVCPUe            float64
}

func newConsolidationAllowances(clk clock.Clock) *consolidationAllowances {
	return &consolidationAllowances{clock: clk, lastMove: map[string]time.Time{}}
}

// recordPass starts a pass with each NodePool's waste and no missed saving, until recordMissedSaving.
func (a *consolidationAllowances) recordPass(nodePools map[string]*v1.NodePool, waste map[string]nodePoolWaste, recorder events.Recorder) {
	if a.start.IsZero() {
		a.start = a.clock.Now()
	}
	a.paces = lo.MapValues(waste, func(w nodePoolWaste, pool string) nodePoolPace {
		return nodePoolPace{
			idleCapacityPercentPerMinute: readAllowanceShare(nodePools[pool], v1.ConsolidationAllowanceFromIdleCapacityAnnotationKey, defaultAllowanceFromIdleCapacityPercent, recorder),
			missedSavingPercentPerMinute: readAllowanceShare(nodePools[pool], v1.ConsolidationAllowanceFromMissedSavingAnnotationKey, defaultAllowanceFromMissedSavingPercent, recorder),
			waste:                        w,
		}
	})
}

func readAllowanceShare(np *v1.NodePool, annotation string, defaultPercent float64, recorder events.Recorder) float64 {
	raw, ok := np.Annotations[annotation]
	if !ok {
		return defaultPercent
	}
	share, err := parsePositiveFloat(strings.TrimSuffix(raw, "%"))
	if err != nil || !strings.HasSuffix(raw, "%") {
		recorder.Publish(disruptionevents.InvalidPercentage(np, annotation, raw, fmt.Sprintf("%g%%", defaultPercent), invalidConsolidationAllowance))
		return defaultPercent
	}
	return share
}

// ADR-0016 explains both limits.
func missedSavingVCPUe(score moveScore) float64 {
	return math.Max(0, math.Min(score.GainVCPUe, score.SavingsVCPUe))
}

func (a *consolidationAllowances) recordMissedSaving(missedSavingByPool map[string]float64) {
	for pool, pace := range a.paces {
		pace.missedSavingVCPUe = missedSavingByPool[pool]
		a.paces[pool] = pace
	}
}

func (a *consolidationAllowances) allowance(pool string) float64 {
	last, ok := a.lastMove[pool]
	if !ok {
		last = a.start
	}
	return a.paces[pool].earningRate() * math.Max(0, a.clock.Since(last).Minutes())
}

// earningRate is the larger rate, not their sum: a paid node's price already includes the idle capacity the waste counts.
func (p nodePoolPace) earningRate() float64 {
	return math.Max(p.idleCapacityRate(), p.missedSavingRate())
}

func (p nodePoolPace) idleCapacityRate() float64 {
	return p.idleCapacityPercentPerMinute / 100 * p.waste.vcpue()
}

func (p nodePoolPace) missedSavingRate() float64 {
	return p.missedSavingPercentPerMinute / 100 * p.missedSavingVCPUe
}

// appliedRate names the rate earningRate takes, for the decision log.
func (p nodePoolPace) appliedRate() string {
	return lo.Ternary(p.missedSavingRate() > p.idleCapacityRate(), "missed_saving", "idle_capacity")
}

// restart restarts the clock of every NodePool with a source in a started command, dropping its leftover allowance.
func (a *consolidationAllowances) restart(starts []DisruptionPacingSuccessfulStart) {
	for _, start := range starts {
		for _, c := range start.Command.Candidates {
			a.lastMove[c.NodePool.Name] = start.StartTime
		}
	}
}

// calculateEvictionCostPerPool gives each source NodePool the eviction cost of its own sources, so each share has the minimum.
func calculateEvictionCostPerPool(sources []*Candidate) map[string]float64 {
	memory := map[string]float64{}
	for _, c := range sources {
		memory[c.NodePool.Name] += memoryGiB(resources.RequestsForPods(c.reschedulablePods...))
	}
	return lo.MapValues(memory, func(m float64, _ string) float64 { return computeEvictionCost(m) })
}

func affordable(shares map[string]float64, allowance allowanceFunc) bool {
	return lo.EveryBy(lo.Keys(shares), func(pool string) bool { return shares[pool] <= allowance(pool) })
}
