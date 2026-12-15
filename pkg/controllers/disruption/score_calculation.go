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

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
	"sigs.k8s.io/karpenter/pkg/utils/standby"
)

// memoryGiBPerVCPUe makes CPU and memory one unit, the vCPUe: 1 vCPU or 8 GiB.
const memoryGiBPerVCPUe = 8

// savingsTolerance is the hourly dollar amount below which savings are float rounding noise, not money. Prices carry at
// most a few decimal places, while rounding error on sums of hourly prices stays many orders of magnitude below this.
const savingsTolerance = 1e-9

// gainTolerance is the gain, in vCPUe, below which a move's gain is float rounding noise.
const gainTolerance = 1e-9

// minEvictionCost is a move's least eviction cost, 1 GiB's worth, so a move whose pods request no memory still has a
// finite score.
const minEvictionCost = 1.0 / memoryGiBPerVCPUe

type moveScore struct {
	Score                   float64            `json:"score"`
	GainVCPUe               float64            `json:"gainVCPUe"`
	DefragmentationVCPUe    float64            `json:"defragmentationVCPUe"`
	SavingsUSDPerHour       float64            `json:"savingsUSDPerHour"`
	SavingsVCPUe            float64            `json:"savingsVCPUe"`
	EvictionCostVCPUe       float64            `json:"evictionCostVCPUe"`
	SourcePriceUSDPerHour   float64            `json:"sourcePriceUSDPerHour"`
	NewNodePriceUSDPerHour  float64            `json:"newNodePriceUSDPerHour"`
	StandbyPricesUSDPerHour map[string]float64 `json:"standbyPricesUSDPerHour"`
}

type moveScoreInputs struct {
	// Freed holds the nodes the move empties; BroughtIntoUse its new node and the standby nodes it reactivates.
	Freed                   []weightedCapacity
	BroughtIntoUse          []weightedCapacity
	SourcePriceUSDPerHour   float64
	NewNodePriceUSDPerHour  float64
	StandbyPricesUSDPerHour map[string]float64
	EvictedMemoryGiB        float64
}

// The defragmentation term counts each node as Weight × CapacityVCPUe (ADR-0019).
type weightedCapacity struct {
	CapacityVCPUe float64
	Weight        float64
}

type scoringInputs struct {
	referencePriceUSDPerVCPUeHour float64
	// A NodePool missing from defragmentationWeightByNodePool has the default weight.
	defragmentationWeightByNodePool map[string]float64
	// Pending pods and pods on deleting nodes reactivate standbyReactivatedWithoutMove whatever the move does.
	standbyReactivatedWithoutMove sets.Set[string]
}

// scoreMove reads the move's score inputs from the command and computeScore derives its score from them, so the formulas
// can be tested with plain numbers.
func scoreMove(cmd Command, inputs scoringInputs) moveScore {
	moveInputs := moveScoreInputs{
		StandbyPricesUSDPerHour: map[string]float64{},
		NewNodePriceUSDPerHour:  cmd.ReplacementCost(),
		BroughtIntoUse:          measureNewNodes(cmd, inputs),
	}
	for _, n := range cmd.Results.ExistingNodes {
		if len(n.Pods) > 0 && standby.HasStandbyTaint(n.Node) && !inputs.standbyReactivatedWithoutMove.Has(n.Name()) {
			moveInputs.StandbyPricesUSDPerHour[n.Name()] = n.Price
			moveInputs.BroughtIntoUse = append(moveInputs.BroughtIntoUse, inputs.weighCapacity(n.Labels()[v1.NodePoolLabelKey], n.Allocatable()))
		}
	}
	for _, c := range cmd.Candidates {
		moveInputs.SourcePriceUSDPerHour += c.Price
		moveInputs.Freed = append(moveInputs.Freed, inputs.weighCapacity(c.NodePool.Name, c.Allocatable()))
		moveInputs.EvictedMemoryGiB += memoryGiB(resources.RequestsForPods(c.reschedulablePods...))
	}
	return computeScore(moveInputs, inputs.referencePriceUSDPerVCPUeHour)
}

// measureNewNodes uses the instance type ReplacementCost prices.
func measureNewNodes(cmd Command, inputs scoringInputs) []weightedCapacity {
	if len(cmd.Replacements) == 0 {
		return nil
	}
	return lo.FilterMap(cmd.Results.NewNodeClaims, func(n *pscheduling.NodeClaim, _ int) (weightedCapacity, bool) {
		if len(n.InstanceTypeOptions) == 0 {
			return weightedCapacity{}, false
		}
		return inputs.weighCapacity(n.NodePoolName, n.InstanceTypeOptions[0].Allocatable()), true
	})
}

func (i scoringInputs) weighCapacity(nodePool string, resources corev1.ResourceList) weightedCapacity {
	return weightedCapacity{CapacityVCPUe: capacityVCPUe(resources), Weight: i.defragmentationWeight(nodePool)}
}

func (i scoringInputs) defragmentationWeight(nodePool string) float64 {
	return lo.ValueOr(i.defragmentationWeightByNodePool, nodePool, defaultDefragmentationScoreWeight)
}

func computeScore(inputs moveScoreInputs, referencePriceUSDPerVCPUeHour float64) moveScore {
	score := moveScore{
		DefragmentationVCPUe:    sumWeighted(inputs.Freed) - sumWeighted(inputs.BroughtIntoUse),
		SourcePriceUSDPerHour:   inputs.SourcePriceUSDPerHour,
		NewNodePriceUSDPerHour:  inputs.NewNodePriceUSDPerHour,
		StandbyPricesUSDPerHour: inputs.StandbyPricesUSDPerHour,
		EvictionCostVCPUe:       computeEvictionCost(inputs.EvictedMemoryGiB),
	}
	score.SavingsUSDPerHour = inputs.SourcePriceUSDPerHour - inputs.NewNodePriceUSDPerHour - lo.Sum(lo.Values(inputs.StandbyPricesUSDPerHour))
	if math.Abs(score.SavingsUSDPerHour) < savingsTolerance {
		score.SavingsUSDPerHour = 0
	}
	score.SavingsVCPUe = score.SavingsUSDPerHour / referencePriceUSDPerVCPUeHour
	score.GainVCPUe = score.DefragmentationVCPUe + score.SavingsVCPUe
	score.Score = score.GainVCPUe / score.EvictionCostVCPUe
	return score
}

func sumWeighted(nodes []weightedCapacity) float64 {
	return lo.SumBy(nodes, func(n weightedCapacity) float64 { return n.Weight * n.CapacityVCPUe })
}

func computeEvictionCost(memoryGiB float64) float64 {
	return math.Max(minEvictionCost, memoryGiB/memoryGiBPerVCPUe)
}

func capacityVCPUe(resources corev1.ResourceList) float64 {
	return cpuCores(resources) + memoryGiB(resources)/memoryGiBPerVCPUe
}

func cpuCores(resources corev1.ResourceList) float64 {
	return float64(resources.Cpu().MilliValue()) / 1000
}

func memoryGiB(resources corev1.ResourceList) float64 {
	return float64(resources.Memory().Value()) / (1 << 30)
}
