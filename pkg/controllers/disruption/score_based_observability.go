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
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	opmetrics "github.com/awslabs/operatorpkg/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/metrics"

	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	moveEvaluationResultLabel = "result"
	moveEvaluationFeasible    = "feasible"
	moveEvaluationNoOp        = "no_op"
	moveEvaluationNoGain      = "no_gain"
	moveEvaluationError       = "error"

	moveKindLabel = "kind"

	loggedMovesLimit = 3
)

type moveKind string

const (
	moveKindSingle moveKind = "single"
	moveKindBatch  moveKind = "batch"
	moveKindPair   moveKind = "pair"
)

var (
	ScoreBasedMoveEvaluationsTotal = opmetrics.NewPrometheusCounter(
		crmetrics.Registry,
		prometheus.CounterOpts{
			Namespace: metrics.Namespace,
			Subsystem: voluntaryDisruptionSubsystem,
			Name:      "score_based_move_evaluations_total",
			Help:      "Number of moves simulated by score-based consolidation, by the search and by batch growth. Labeled by result.",
		},
		[]opmetrics.Label{{Name: moveEvaluationResultLabel, Help: "The outcome of simulating the move, e.g. `feasible` or `no_gain`."}},
		opmetrics.Alpha,
	)
	ScoreBasedMovesSelectedTotal = opmetrics.NewPrometheusCounter(
		crmetrics.Registry,
		prometheus.CounterOpts{
			Namespace: metrics.Namespace,
			Subsystem: voluntaryDisruptionSubsystem,
			Name:      "score_based_moves_selected_total",
			Help:      "Number of moves chosen by score-based consolidation after validation. Labeled by move kind.",
		},
		[]opmetrics.Label{{Name: moveKindLabel, Help: "The kind of move: `single`, `batch` or `pair`."}},
		opmetrics.Alpha,
	)
)

func init() {
	for _, result := range []string{moveEvaluationFeasible, moveEvaluationNoOp, moveEvaluationNoGain, moveEvaluationError} {
		ScoreBasedMoveEvaluationsTotal.Add(0, map[string]string{moveEvaluationResultLabel: result})
	}
	for _, kind := range []moveKind{moveKindSingle, moveKindBatch, moveKindPair} {
		ScoreBasedMovesSelectedTotal.Add(0, map[string]string{moveKindLabel: string(kind)})
	}
}

func countMoveEvaluation(result string) {
	ScoreBasedMoveEvaluationsTotal.Inc(map[string]string{moveEvaluationResultLabel: result})
}

func logScoreDecision(ctx context.Context, choice moveChoice, stats searchStats, filtered filteredCandidates, allowances *consolidationAllowances, inputs scoringInputs, duration time.Duration) {
	fields := []interface{}{
		"eligibleCandidates", len(filtered.Eligible), "candidatesBlockedByDisruptionPacing", filtered.PacingHeld, "candidatesBlockedByDisruptionBudget", filtered.BudgetBlocked,
		"candidatesBlockedByNewPodProtection", filtered.WithNewPods,
		"evaluatedMoves", stats.Evaluated, "keptMoves", len(choice.Kept),
		"simulationErrors", stats.Errors, "noOp", stats.NoOp, "noGain", stats.NoGain,
		"pairsEvaluated", stats.PairsEvaluated, "deadlineHit", stats.TimedOut, "duration", duration,
		"budgetBlockedNodePools", filtered.BudgetBlockedPools, "pacingBlockedNodePools", filtered.PacingBlockedPools,
		"nodePools", nodePoolsLog(allowances, inputs, choice.Waiting), "waitingNodePools", slices.Sorted(maps.Keys(choice.Waiting)),
	}
	validationFailures := map[string]int{}
	for _, m := range choice.Kept {
		if m.validationRejected() {
			validationFailures[m.validationFailureReason()]++
		}
	}
	fields = append(fields, "validationAttempts", len(choice.Kept), "validationFailures", validationFailures)
	if choice.Chosen.Move != nil {
		alternatives := []map[string]interface{}{}
		for _, other := range choice.Kept {
			// The kept move a chosen batch move was built from is an alternative.
			if (other != choice.Chosen.Move || choice.Chosen.Kind == moveKindBatch) && len(alternatives) < loggedMovesLimit {
				alternatives = append(alternatives, moveLog(other))
			}
		}
		fields = append(fields, "move", chosenMoveLog(choice.Chosen), "rank", choice.rank(), "searchScore", choice.Chosen.Move.SearchScore.Score, "rescoredScore", choice.Chosen.Score.Score,
			"alternatives", alternatives)
		if choice.BatchSimulations > 0 {
			fields = append(fields, "batchSimulations", choice.BatchSimulations)
		}
		log.FromContext(ctx).Info("score-based consolidation move selected", fields...)
		return
	}
	// With no move chosen, every kept move was rejected by validation or has a source in a waiting NodePool.
	rejected := []map[string]interface{}{}
	for _, m := range choice.Kept[:min(len(choice.Kept), loggedMovesLimit)] {
		rejected = append(rejected, moveLog(m))
	}
	fields = append(fields, "reason", noMoveReason(choice, stats, filtered), "rejectedMoves", rejected)
	log.FromContext(ctx).Info("score-based consolidation found no move", fields...)
}

func nodePoolsLog(a *consolidationAllowances, inputs scoringInputs, waiting map[string]float64) map[string]map[string]interface{} {
	return lo.MapValues(a.paces, func(pace nodePoolPace, pool string) map[string]interface{} {
		allowance := a.allowance(pool)
		entry := map[string]interface{}{
			"wasteVCPUe": pace.waste.vcpue(), "idleCPUVCPUe": pace.waste.idleCores, "idleMemoryVCPUe": pace.waste.idleMemoryGiB / memoryGiBPerVCPUe,
			"missedSavingVCPUe": pace.missedSavingVCPUe, "allowanceVCPUe": allowance,
			"idleCapacityRateVCPUePerMinute": pace.idleCapacityRate(), "missedSavingRateVCPUePerMinute": pace.missedSavingRate(),
			"rateApplied": pace.appliedRate(), "defragmentationScoreWeight": inputs.defragmentationWeight(pool),
		}
		if share, ok := waiting[pool]; ok && pace.earningRate() > 0 {
			minutes := math.Max(0, share-allowance) / pace.earningRate()
			entry["wait"] = time.Duration(minutes * float64(time.Minute)).Round(time.Second).String()
		}
		return entry
	})
}

// noMoveReason assumes kept moves were all validated, since a pass that errors before validating them logs nothing.
// A validated move left unchosen means its NodePools wait for allowance. Budgets, pacing, waiting for allowance and
// new-pod protection explain a pass only when its search finished cleanly and found nothing among the candidates they
// left; errors, validation rejections and timeouts are more direct causes. They go in the order they are applied,
// budgets first as the hard limit.
func noMoveReason(choice moveChoice, stats searchStats, filtered filteredCandidates) string {
	switch {
	case stats.NoReferencePrice:
		return "no_reference_price"
	case stats.Errors > 0:
		return "simulation_error"
	case len(choice.Waiting) > 0:
		return "waiting_for_allowance"
	case len(choice.Kept) > 0:
		return "all_rejected_by_validation"
	case stats.TimedOut:
		return "timed_out"
	case filtered.BudgetBlocked > 0:
		return "blocked_by_budget"
	case filtered.PacingHeld > 0:
		return "held_by_pacing"
	case filtered.WithNewPods > 0:
		return "held_by_new_pod_protection"
	case len(filtered.Eligible) == 0:
		return "no_candidates"
	}
	return "no_gain_move"
}

func chosenMoveLog(chosen validatedMove) map[string]interface{} {
	if chosen.Kind != moveKindBatch {
		return moveLog(chosen.Move)
	}
	return commandLog(chosen.Kind, chosen.Command, chosen.Score, "passed")
}

func moveLog(m *move) map[string]interface{} {
	rescored := m.Validation != validationFailed
	entry := commandLog(m.kind(), m.Command, lo.Ternary(rescored, m.ValidationScore, m.SearchScore), m.validationText())
	if rescored && m.SearchScore.Score != m.ValidationScore.Score {
		entry["searchScore"] = m.SearchScore.Score
	}
	return entry
}

func (m *move) validationText() string {
	switch {
	case !m.validationRejected():
		return "passed"
	case m.FailureMessage != "":
		return fmt.Sprintf("failed: %s (%s)", m.validationFailureReason(), m.FailureMessage)
	}
	return "failed: " + m.validationFailureReason()
}

func commandLog(kind moveKind, cmd Command, score moveScore, validation string) map[string]interface{} {
	sources := []map[string]interface{}{}
	for _, c := range cmd.Candidates {
		sources = append(sources, map[string]interface{}{"node": c.Name(), "nodePool": c.NodePool.Name, "instanceType": c.Labels()[corev1.LabelInstanceTypeStable], "capacityType": c.Labels()[v1.CapacityTypeLabelKey], "price": c.Price,
			"capacityVCPUe": capacityVCPUe(c.Allocatable())})
	}
	existing := lo.KeyBy(cmd.Results.ExistingNodes, func(n *pscheduling.ExistingNode) string { return n.Name() })
	destinations := []map[string]interface{}{}
	for _, name := range slices.Sorted(maps.Keys(score.StandbyPricesUSDPerHour)) {
		destinations = append(destinations, map[string]interface{}{"node": name, "nodePool": existing[name].Labels()[v1.NodePoolLabelKey], "price": score.StandbyPricesUSDPerHour[name],
			"capacityVCPUe": capacityVCPUe(existing[name].Allocatable())})
	}
	var newNode interface{}
	for _, n := range cmd.Results.NewNodeClaims {
		if len(n.InstanceTypeOptions) > 0 {
			newNode = map[string]interface{}{"instanceType": n.InstanceTypeOptions[0].Name, "nodePool": n.NodePoolName, "price": score.NewNodePriceUSDPerHour,
				"capacityVCPUe": capacityVCPUe(n.InstanceTypeOptions[0].Allocatable())}
		}
	}
	return map[string]interface{}{"kind": kind, "sources": sources, "newNode": newNode, "reactivatedStandbyNodes": destinations, "score": score, "validation": validation}
}

func (c Command) savingsSuffix() string {
	if c.Decision() == StandbyDecision {
		return ""
	}
	return fmt.Sprintf(" (savings: $%.2f)", c.reportedSavings())
}

// reportedSavings is the savings a command reports in its string and events: a score-based move's score savings, which
// include reactivated standby nodes, otherwise upstream's EstimatedSavings.
func (c Command) reportedSavings() float64 {
	if c.scoreSavings != nil {
		return *c.scoreSavings
	}
	return c.EstimatedSavings()
}
