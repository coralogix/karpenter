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
	"errors"
	"slices"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/karpenter/pkg/cxtracing"
)

var scoreBasedBatchSimulations = 32

// Pairs share nodes, so only single-node moves join a batch.
func filterBatchable(feasible []*move) []*move {
	return lo.Filter(feasible, func(e *move, _ int) bool { return e.kind() == moveKindSingle && len(e.Command.Replacements) == 0 })
}

// growBatchMove adds moves to the seed, in score order. An addition sticks if the joint simulation still needs no new
// node, the joint gain rises, and each source NodePool can afford its share of the joint eviction cost. A NodePool stops
// contributing at its first addition it cannot afford. It returns the grown move and the joint simulations it ran.
func growBatchMove(ctx context.Context, evaluator moveEvaluator, seed validatedMove, additions []*move, allowance allowanceFunc) (validatedMove, int) {
	ctx, endSpan := cxtracing.Start(ctx, scoreBasedSpanName+".batch")
	defer endSpan()
	current := seed
	simulations := 0
	stopped := sets.New[string]()
	for _, addition := range additions {
		if simulations == scoreBasedBatchSimulations {
			break
		}
		pool := addition.Command.Candidates[0].NodePool.Name
		if addition == seed.Move || addition.validationRejected() || stopped.Has(pool) {
			continue
		}
		sources := slices.Concat(current.Command.Candidates, addition.Command.Candidates)
		if !affordable(calculateEvictionCostPerPool(sources), allowance) {
			stopped.Insert(pool)
			continue
		}
		grown, simulated := simulateJointly(ctx, evaluator, sources)
		if simulated {
			simulations++
		}
		if grown == nil || grown.Score.GainVCPUe <= current.Score.GainVCPUe+gainTolerance {
			continue
		}
		current = validatedMove{Move: seed.Move, Kind: moveKindBatch, Command: grown.Command, Score: grown.Score}
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.Int("joint_simulations", simulations))
	return current, simulations
}

// simulateJointly returns the batch move of the sources if it is feasible and needs no new node, and whether a joint
// simulation ran.
func simulateJointly(ctx context.Context, evaluator moveEvaluator, sources []*Candidate) (*scoredCommand, bool) {
	grown, err := evaluator.evaluate(ctx, sources)
	var notSimulated notSimulatedError
	if errors.As(err, &notSimulated) {
		return nil, false
	}
	// The nomination recheck after compute rejects churn, not a failed simulation, so it is not an evaluation.
	if IsValidationError(err) {
		return nil, true
	}
	result := classifyEvaluation(grown, err)
	countMoveEvaluation(result)
	if err != nil {
		log.FromContext(ctx).Error(err, "failed computing score-based consolidation")
	}
	if result != moveEvaluationFeasible || len(grown.Command.Replacements) > 0 {
		return nil, true
	}
	return grown, true
}
