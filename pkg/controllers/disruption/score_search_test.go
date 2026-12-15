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
	"math/rand"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/clock"

	"github.com/samber/lo"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
)

func TestSearchMovesRejectsUnprofitableAndMultipleReplacements(t *testing.T) {
	sources := [][]*Candidate{
		[]*Candidate{candidateWithPrice(t, 0)},
		[]*Candidate{candidateWithPrice(t, 2)},
		[]*Candidate{candidateWithPrice(t, 3)},
	}
	moves, stats := newTestSearch(moveEvaluator{compute: func(_ context.Context, c ...*Candidate) (Command, error) {
		cmd := Command{Candidates: c}
		if c[0].Price == 2 {
			cmd.Replacements = []*Replacement{{}, {}}
		}
		return cmd, nil
	}, inputs: withoutCapacityOnFreeSources(sources)}).simulate(context.Background(), sources)
	if len(moves) != 1 || moves[0].SearchScore.Score != 32 || stats.Evaluated != 3 {
		t.Fatalf("got %v, stats %+v", moves, stats)
	}
}

// withoutCapacityOnFreeSources gives every source one CPU, except a $0 source, which has no capacity and so frees nothing.
func withoutCapacityOnFreeSources(sources [][]*Candidate) scoringInputs {
	inputs := testScoringInputs(sources)
	for _, nodes := range sources {
		for _, c := range nodes {
			if c.Price == 0 {
				c.Node.Status.Allocatable = nil
			}
		}
	}
	return inputs
}

func TestSearchMovesPreservesSuccessOnSimulationError(t *testing.T) {
	sources := [][]*Candidate{[]*Candidate{candidateWithPrice(t, 1)}, []*Candidate{candidateWithPrice(t, 2)}}
	moves, stats := newTestSearch(moveEvaluator{compute: func(_ context.Context, c ...*Candidate) (Command, error) {
		if c[0].Price == 2 {
			return Command{}, fmt.Errorf("simulation failed")
		}
		return Command{Candidates: c}, nil
	}, inputs: testScoringInputs(sources)}).simulate(context.Background(), sources)
	if len(moves) != 1 || moves[0].SearchScore.Score != 16 || stats.Errors != 1 || stats.Evaluated != 2 {
		t.Fatalf("got %v, stats %+v", moves, stats)
	}
}

func TestSearchMovesErrorPreventsConsolidatedState(t *testing.T) {
	_, stats := newTestSearch(moveEvaluator{compute: func(context.Context, ...*Candidate) (Command, error) {
		return Command{}, fmt.Errorf("simulation failed")
	}}).simulate(context.Background(), [][]*Candidate{[]*Candidate{candidateWithPrice(t, 1)}})
	if stats.canMarkConsolidated(1, false) {
		t.Fatal("failed search must not mark cluster consolidated")
	}
}

func TestSearchMovesFiltersMoveWhenStandbyCostExceedsGain(t *testing.T) {
	expensive := candidateWithPrice(t, 10)
	cheap := candidateWithPrice(t, 5)
	sources := [][]*Candidate{[]*Candidate{expensive}, []*Candidate{cheap}}
	moves, stats := newTestSearch(moveEvaluator{compute: func(_ context.Context, c ...*Candidate) (Command, error) {
		if c[0].Price == 10 {
			cmd := Command{Candidates: c}
			cmd.Results.ExistingNodes = standbyReactivationResults("standby-a", 12)
			return cmd, nil
		}
		return Command{Candidates: c}, nil
	}, inputs: testScoringInputs(sources)}).simulate(context.Background(), sources)
	if len(moves) != 1 || moves[0].SearchScore.Score != 48 || stats.NoGain != 1 {
		t.Fatalf("got %v, stats %+v", moves, stats)
	}
}

func standbyReactivationResults(standbyName string, price float64) []*pscheduling.ExistingNode {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: standbyName},
		Spec:       corev1.NodeSpec{Taints: []corev1.Taint{v1.StandbyNoScheduleTaint}},
	}
	sn := state.NewNode()
	sn.Node = node
	return []*pscheduling.ExistingNode{{StateNode: sn, Pods: []*corev1.Pod{{}}, Price: price}}
}

func TestSearchMovesCountsEvaluationResults(t *testing.T) {
	sources := [][]*Candidate{
		[]*Candidate{candidateWithPrice(t, 1)},
		[]*Candidate{candidateWithPrice(t, 2)},
		[]*Candidate{candidateWithPrice(t, 3)},
		[]*Candidate{candidateWithPrice(t, 4)},
	}
	inputs := testScoringInputs(sources)
	before := moveEvaluationCounts(t)

	newTestSearch(moveEvaluator{compute: func(_ context.Context, c ...*Candidate) (Command, error) {
		switch c[0].Price {
		case 1:
			return Command{}, nil
		case 2:
			// The standby node costs $1/h more than the source, which cancels the source's freed CPU.
			return Command{Candidates: c, Results: pscheduling.Results{ExistingNodes: standbyReactivationResults("standby-a", 3)}}, nil
		case 3:
			return Command{}, fmt.Errorf("simulation failed")
		}
		return Command{Candidates: c}, nil
	}, inputs: inputs}).simulate(context.Background(), sources)

	got := moveEvaluationCounts(t)
	for result, want := range map[string]float64{"feasible": 1, "no_op": 1, "no_gain": 1, "error": 1} {
		if delta := got[result] - before[result]; delta != want {
			t.Errorf("%s evaluations = %v, want %v", result, delta, want)
		}
	}
}

func TestSearch_nearlyEmptyReservedNodeOutranksFullOnDemandNodeThatGainsMore(t *testing.T) {
	reserved := namedCandidate(t, "reserved", 4e-7)
	onDemand := namedCandidate(t, "on-demand", 1)
	withPodsRequestingMemory(reserved, "1Gi")
	withPodsRequestingMemory(onDemand, "30Gi")
	sources := [][]*Candidate{{onDemand}, {reserved}}
	for _, c := range []*Candidate{reserved, onDemand} {
		c.Node.Status.Allocatable = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}
	}

	moves, _ := newTestSearch(moveEvaluator{compute: func(_ context.Context, c ...*Candidate) (Command, error) {
		return Command{Candidates: c}, nil
	}, inputs: scoringInputs{referencePriceUSDPerVCPUeHour: 0.1}}).simulate(context.Background(), sources)

	// At the default weight of 0.4, the reserved node gains 0.4 × 4 = 1.6 vCPUe for 1 GiB, a score of 12.8. The on-demand
	// node gains 1.6 + $1/h ÷ $0.1 = 11.6 vCPUe for 30 GiB, 3.75 vCPUe, a score of 3.09.
	got := lo.Map(moves, func(m *move, _ int) string { return m.Command.Candidates[0].Name() })
	if !slices.Equal(got, []string{"reserved", "on-demand"}) {
		t.Fatalf("moves in order %v, want the reserved node first", got)
	}
}

func withPodsRequestingMemory(c *Candidate, memory string) {
	c.reschedulablePods = []*corev1.Pod{{Spec: corev1.PodSpec{Containers: []corev1.Container{{Resources: corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(memory)},
	}}}}}}
}

func moveEvaluationCounts(t *testing.T) map[string]float64 {
	t.Helper()
	return counterValuesByLabel(t, "karpenter_voluntary_disruption_score_based_move_evaluations_total", "result")
}

func newTestSearch(evaluator moveEvaluator) moveSearch {
	return moveSearch{evaluator: evaluator, deadline: time.Now().Add(time.Second), random: rand.New(rand.NewSource(1)), clk: clock.RealClock{}} //nolint:gosec
}

func TestSearch_skipsPairsWhenASingleNodeMoveIsFeasible(t *testing.T) {
	candidates, inputs := pairTestCandidates(t, 2)

	_, stats, pairsComputed := runSearchWith(candidates, inputs, func(_ context.Context, c ...*Candidate) (Command, error) {
		return Command{Candidates: c}, nil
	}, budgetsForAll(candidates))

	if pairsComputed != 0 || stats.PairsEvaluated != 0 {
		t.Fatalf("simulated %d pairs, stats %+v, want no pair phase", pairsComputed, stats)
	}
}

func TestSearch_triesPairsWhenNoSingleNodeMoveHasPositiveGain(t *testing.T) {
	candidates, inputs := pairTestCandidates(t, 2)
	for _, c := range candidates {
		// Without capacity or price, a move frees and saves nothing.
		c.Node.Status.Allocatable = nil
		c.Price = 0
	}

	_, stats, pairsComputed := runSearchWith(candidates, inputs, func(_ context.Context, c ...*Candidate) (Command, error) {
		return Command{Candidates: c}, nil
	}, budgetsForAll(candidates))

	if stats.NoGain != 3 || pairsComputed != 1 || stats.PairsEvaluated != 1 {
		t.Fatalf("simulated %d pairs, stats %+v, want the one pair tried after two single-node moves without gain, and without gain too", pairsComputed, stats)
	}
}

func TestSearch_keepsAPairOntoAtMostOneNewNode(t *testing.T) {
	for _, tc := range []struct {
		newNodes int
		kept     bool
	}{{newNodes: 0, kept: true}, {newNodes: 1, kept: true}, {newNodes: 2}} {
		t.Run(fmt.Sprintf("%d new nodes", tc.newNodes), func(t *testing.T) {
			candidates, inputs := pairTestCandidates(t, 2)

			moves, stats, _ := runSearchWith(candidates, inputs, pairsOnto(tc.newNodes), budgetsForAll(candidates))

			if kept := len(moves) == 1 && len(moves[0].Command.Candidates) == 2; kept != tc.kept || stats.NoOp != 3-len(moves) {
				t.Fatalf("kept %d moves, stats %+v, want pair kept %v and every other move counted as no-op", len(moves), stats, tc.kept)
			}
		})
	}
}

func TestSearch_simulatesOnlyPairsWithinDisruptionBudgets(t *testing.T) {
	candidates, inputs := pairTestCandidates(t, 4, "a", "a", "b", "b")
	oneNodePerPool := map[string]int{"a": 1, "b": 1}

	_, stats, pairsComputed := runSearchWith(candidates, inputs, pairsOnto(1), oneNodePerPool)

	if pairsComputed != 4 || stats.PairsEvaluated != 4 {
		t.Fatalf("simulated %d pairs, stats %+v, want only the 4 mixed-pool pairs", pairsComputed, stats)
	}
}

func TestSearch_samplesAtMost256Pairs(t *testing.T) {
	// 24 candidates in one pool make 276 admissible pairs.
	candidates, inputs := pairTestCandidates(t, 24)

	_, stats, pairsComputed := runSearchWith(candidates, inputs, pairsOnto(0), budgetsForAll(candidates))

	if pairsComputed != 256 || stats.PairsEvaluated != 256 {
		t.Fatalf("simulated %d pairs, stats %+v, want 256 sampled pairs", pairsComputed, stats)
	}
}

func TestSearch_sampledPairPhaseThatFindsNothingMarksTheClusterConsolidated(t *testing.T) {
	candidates, inputs := pairTestCandidates(t, 24)

	moves, stats, _ := runSearchWith(candidates, inputs, pairsOnto(2), budgetsForAll(candidates))

	if len(moves) != 0 || stats.PairsEvaluated != 256 || !stats.canMarkConsolidated(len(candidates), false) {
		t.Fatalf("kept %d moves, stats %+v, want a sampled pair phase that keeps nothing to mark the cluster consolidated", len(moves), stats)
	}
}

func TestChooseMove_pairRescoredOntoNoNewNodeRunsAsPair(t *testing.T) {
	pair := keptPair(t)

	chosen := chooseMove(moveEvaluator{compute: pairsOnto(0), inputs: testScoringInputs(sourcesOf([]*move{pair}))}, events.NewRecorder(record.NewFakeRecorder(10)), []*move{pair}, nil)

	if chosen.Move != pair || chosen.Kind != moveKindPair || len(chosen.Command.Replacements) != 0 {
		t.Fatalf("chose %+v, want the pair as kind pair on no new node", chosen)
	}
}

func TestChooseMove_pairRescoredOntoTwoNewNodesFailsWithScheduling(t *testing.T) {
	pair := keptPair(t)

	chosen := chooseMove(moveEvaluator{compute: pairsOnto(2), inputs: testScoringInputs(sourcesOf([]*move{pair}))}, events.NewRecorder(record.NewFakeRecorder(10)), []*move{pair}, nil)

	if chosen.Move != nil || pair.validationFailureReason() != "scheduling" {
		t.Fatalf("chose %+v, validation failure %q, want no move and scheduling", chosen, pair.validationFailureReason())
	}
}

func keptPair(t *testing.T) *move {
	t.Helper()
	candidates, _ := pairTestCandidates(t, 2)
	return &move{Command: Command{Candidates: candidates, Replacements: make([]*Replacement, 1)}, SearchScore: moveScore{Score: 2}}
}

// pairsOnto makes every single-node move a no-op and every pair land on newNodes new nodes.
func pairsOnto(newNodes int) consolidationComputer {
	return func(_ context.Context, c ...*Candidate) (Command, error) {
		if len(c) == 1 {
			return Command{}, nil
		}
		return Command{Candidates: c, Replacements: make([]*Replacement, newNodes)}, nil
	}
}

// The i-th candidate is in pools[i], or all share one pool when no pools are given.
func pairTestCandidates(t *testing.T, n int, pools ...string) ([]*Candidate, scoringInputs) {
	t.Helper()
	candidates := make([]*Candidate, n)
	singles := make([][]*Candidate, n)
	for i := range candidates {
		candidates[i] = namedCandidate(t, fmt.Sprintf("node-%d", i), 1)
		if len(pools) > 0 {
			candidates[i].NodePool = &v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: pools[i]}}
		}
		singles[i] = []*Candidate{candidates[i]}
	}
	return candidates, testScoringInputs(singles)
}

func budgetsForAll(candidates []*Candidate) map[string]int {
	return lo.SliceToMap(candidates, func(c *Candidate) (string, int) { return c.NodePool.Name, len(candidates) })
}

// runSearchWith runs the search with every move simulated by compute and returns how many pairs were simulated.
func runSearchWith(candidates []*Candidate, inputs scoringInputs, compute consolidationComputer, budgets map[string]int) ([]*move, searchStats, int) {
	var pairsComputed atomic.Int32
	counting := func(ctx context.Context, c ...*Candidate) (Command, error) {
		if len(c) == 2 {
			pairsComputed.Add(1)
		}
		return compute(ctx, c...)
	}
	search := newTestSearch(moveEvaluator{compute: counting, inputs: inputs})
	search.budgets = budgets
	moves, stats := search.run(context.Background(), candidates)
	return moves, stats, int(pairsComputed.Load())
}
