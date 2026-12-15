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
	"cmp"
	"context"
	"fmt"
	"math/rand"
	"slices"
	"time"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/cxtracing"
	"sigs.k8s.io/karpenter/pkg/events"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
	"sigs.k8s.io/karpenter/pkg/utils/standby"
)

var ScoreBasedConsolidationTimeoutDuration = 15 * time.Second

const ScoreBasedConsolidationType = "score-based"

const scoreBasedSpanName = "karpenter.disruption.score_based_consolidation"

func NodePoolUsesScoreBasedConsolidation(np *v1.NodePool) bool {
	if np == nil {
		return false
	}
	_, ok := np.Annotations[v1.ScoreBasedConsolidationAnnotationKey]
	return ok
}

type ScoreBasedConsolidation struct {
	consolidation
	allowances *consolidationAllowances
}

func NewScoreBasedConsolidation(c consolidation) *ScoreBasedConsolidation {
	return &ScoreBasedConsolidation{consolidation: c, allowances: newConsolidationAllowances(c.clock)}
}

func (s *ScoreBasedConsolidation) ShouldDisrupt(ctx context.Context, cn *Candidate) bool {
	if !NodePoolUsesScoreBasedConsolidation(cn.NodePool) {
		return false
	}
	for _, pod := range cn.reschedulablePods {
		if podutils.ToleratesDisruptedNoScheduleTaint(pod) {
			s.recorder.Publish(disruptionevents.Unconsolidatable(cn.Node, cn.NodeClaim, fmt.Sprintf("Pod %s/%s tolerates the disruption taint", pod.Namespace, pod.Name))...)
			return false
		}
	}
	return s.consolidation.ShouldDisrupt(ctx, cn)
}

// ComputeCommands builds its candidates and budgets from its own snapshot, so it ignores the controller's.
//
// nolint:gocyclo
func (s *ScoreBasedConsolidation) ComputeCommands(ctx context.Context, _ map[string]int, _ ...*Candidate) (_ []Command, err error) {
	ctx, endSpan := cxtracing.Start(ctx, scoreBasedSpanName)
	defer endSpan()
	if s.IsConsolidated() {
		return []Command{}, nil
	}

	start := s.clock.Now()
	deadline := start.Add(ScoreBasedConsolidationTimeoutDuration)
	snapshot, err := s.prepare(ctx, nil)
	if err != nil {
		return []Command{}, err
	}
	filtered := s.filterCandidates(snapshot)
	var choice moveChoice
	var stats searchStats
	var searchDuration time.Duration
	defer func() {
		// A failed pass writes no decision log; the controller reports the error.
		if err == nil {
			logScoreDecision(ctx, choice, stats, filtered, s.allowances, snapshot.scoringInputs, searchDuration)
		}
	}()

	if len(filtered.Eligible) > 0 && snapshot.referencePriceErr != nil {
		log.FromContext(ctx).Error(snapshot.referencePriceErr, "score-based consolidation makes no move without a reference price")
		stats.NoReferencePrice = true
		return []Command{}, nil
	}
	var feasible []*move
	feasible, stats, err = s.searchForMoves(ctx, filtered.Eligible, snapshot, deadline)
	searchDuration = s.clock.Since(start)
	if err != nil {
		return []Command{}, err
	}
	if stats.TimedOut {
		ConsolidationTimeoutsTotal.Inc(map[string]string{ConsolidationTypeLabel: ScoreBasedConsolidationType})
	}
	if len(feasible) == 0 {
		if stats.canMarkConsolidated(len(filtered.Eligible), filtered.blocked()) {
			s.markConsolidated()
		}
		return []Command{}, nil
	}

	if err := s.waitForValidation(ctx, start); err != nil {
		return []Command{}, err
	}
	batchable := filterBatchable(feasible)
	var evaluator moveEvaluator
	evaluator, choice.Kept, err = s.validate(ctx, snapshot.scoringInputs, feasible, batchable)
	if err != nil {
		return []Command{}, err
	}
	s.allowances.recordMissedSaving(lo.MapValues(findBestMoves(sortPassedByScore(choice.Kept)), func(m *move, _ string) float64 { return missedSavingVCPUe(m.ValidationScore) }))
	choice = selectMove(ctx, evaluator, s.recorder, choice.Kept, batchable, s.allowances.allowance)
	if choice.Chosen.Move == nil {
		// Every kept move passing validation means nothing ran only because NodePools wait for allowance. They are searched
		// again when the cluster changes, or at least every 5 minutes, when the cluster state expires.
		if lo.EveryBy(choice.Kept, func(m *move) bool { return m.Validation == validationPassed }) &&
			stats.canMarkConsolidated(len(filtered.Eligible), filtered.blocked()) {
			s.markConsolidated()
		}
		return []Command{}, nil
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.Int("rank", choice.rank()), attribute.String("kind", string(choice.Chosen.Kind)))
	return choice.Chosen.splitBySource(), nil
}

type filteredCandidates struct {
	Eligible           []*Candidate
	BudgetBlocked      int
	PacingHeld         int
	WithNewPods        int
	BudgetBlockedPools []string
	// PacingBlockedPools also lists paced pools whose candidates were all empty and so stayed eligible.
	PacingBlockedPools []string
}

// blocked says whether budgets, pacing, waiting for allowance or new-pod protection held back any candidate, so a later
// pass may find a move without the cluster changing.
func (f filteredCandidates) blocked() bool {
	return len(f.BudgetBlockedPools) > 0 || len(f.PacingBlockedPools) > 0 || f.WithNewPods > 0
}

func sourcePools(sources []*Candidate) []string {
	return lo.Uniq(lo.Map(sources, func(c *Candidate, _ int) string { return c.NodePool.Name }))
}

func (s *ScoreBasedConsolidation) filterCandidates(snapshot clusterSnapshot) filteredCandidates {
	var filtered filteredCandidates
	nodePools := map[string]*v1.NodePool{}
	budgetBlockedPools := sets.New[string]()
	pacingBlockedPools := sets.New[string]()
	poolsWithValidCandidates := sets.New[string]()
	for _, candidate := range snapshot.candidates {
		pool := candidate.NodePool.Name
		nodePools[pool] = candidate.NodePool
		if snapshot.disruptionBudgetByNodePool[pool] == 0 {
			budgetBlockedPools.Insert(pool)
			filtered.BudgetBlocked++
			continue
		}
		if !s.disruptionPacing.CandidateAllowed(candidate.NodePool, 0) {
			pacingBlockedPools.Insert(pool)
			if len(candidate.reschedulablePods) > 0 {
				filtered.PacingHeld++
				continue
			}
		}
		if hasNewPods(candidate, s.clock, s.recorder) {
			filtered.WithNewPods++
			continue
		}
		poolsWithValidCandidates.Insert(pool)
		filtered.Eligible = append(filtered.Eligible, candidate)
	}
	for pool := range budgetBlockedPools {
		if inProgress := snapshot.budgetUsedUpByDisruptionsInProgress[pool]; inProgress > 0 {
			s.recorder.Publish(disruptionevents.NodePoolBudgetUsedByDisruptionsInProgress(nodePools[pool], s.Reason(), inProgress))
		}
	}
	for pool := range pacingBlockedPools.Difference(poolsWithValidCandidates) {
		s.recorder.Publish(disruptionevents.NodePoolHeldBackByPacing(nodePools[pool], s.Reason()))
	}
	filtered.BudgetBlockedPools, filtered.PacingBlockedPools = sets.List(budgetBlockedPools), sets.List(pacingBlockedPools)
	return filtered
}

func (s *ScoreBasedConsolidation) waitForValidation(ctx context.Context, start time.Time) error {
	_, endSpan := cxtracing.Start(ctx, scoreBasedSpanName+".validation_wait")
	defer endSpan()
	remainingValidationDelay := commandValidationDelay - s.clock.Since(start)
	if remainingValidationDelay > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.clock.After(remainingValidationDelay):
		}
	}
	return nil
}

func (s *ScoreBasedConsolidation) searchForMoves(ctx context.Context, candidates []*Candidate, snapshot clusterSnapshot, deadline time.Time) ([]*move, searchStats, error) {
	ctx, endSpan := cxtracing.Start(ctx, scoreBasedSpanName+".search")
	defer endSpan()
	if len(candidates) == 0 {
		return nil, searchStats{}, nil
	}
	evaluator, err := s.newEvaluator(ctx, candidates, snapshot.scoringInputs)
	if err != nil {
		return nil, searchStats{}, err
	}
	search := moveSearch{
		evaluator: evaluator,
		budgets:   snapshot.disruptionBudgetByNodePool,
		pacing:    s.disruptionPacing,
		deadline:  deadline,
		random:    rand.New(rand.NewSource(time.Now().UnixNano())), //nolint:gosec
		clk:       s.clock,
	}
	moves, stats := search.run(ctx, candidates)
	return moves, stats, nil
}

func (s *ScoreBasedConsolidation) newEvaluator(ctx context.Context, candidates []*Candidate, inputs scoringInputs) (moveEvaluator, error) {
	simulator, err := NewConsolidationSchedulingSimulator(ctx, s.kubeClient, s.cluster, s.provisioner, s.clock, s.recorder, candidates...)
	if err != nil {
		return moveEvaluator{}, err
	}
	withoutMove, err := simulator.Simulate(ctx)
	if err != nil {
		return moveEvaluator{}, err
	}
	inputs.standbyReactivatedWithoutMove = sets.New[string]()
	for _, n := range withoutMove.ExistingNodes {
		if len(n.Pods) > 0 && standby.HasStandbyTaint(n.Node) {
			inputs.standbyReactivatedWithoutMove.Insert(n.Name())
		}
	}
	// Simulation announces every move it computes, but only the chosen move's sources get ConsolidationCandidate.
	consolidationWithoutCandidateEvents := s.consolidation
	consolidationWithoutCandidateEvents.recorder = withoutCandidateEvents{Recorder: s.recorder}
	compute := func(ctx context.Context, candidates ...*Candidate) (Command, error) {
		return consolidationWithoutCandidateEvents.computeConsolidation(ctx, simulator, candidates...)
	}
	return moveEvaluator{compute: compute, inputs: inputs}, nil
}

type withoutCandidateEvents struct {
	events.Recorder
}

func (r withoutCandidateEvents) Publish(evts ...events.Event) {
	r.Recorder.Publish(lo.Reject(evts, func(evt events.Event, _ int) bool { return evt.Reason == events.ConsolidationCandidate })...)
}

type moveChoice struct {
	Chosen           validatedMove
	Kept             []*move
	BatchSimulations int
	// Waiting holds each NodePool whose best move is not affordable, with its share of that move's eviction cost.
	Waiting map[string]float64
}

// selectMove chooses, among the affordable options, the one with the most gain: a validated move, or a batch move grown
// from the highest-scoring validated move without a new node. Every source NodePool of an option can
// afford its best move. A NodePool whose best move is not affordable waits.
func selectMove(ctx context.Context, evaluator moveEvaluator, recorder events.Recorder, kept, batchable []*move, allowance allowanceFunc) moveChoice {
	choice := moveChoice{Kept: kept}
	passed := sortPassedByScore(kept)
	var affording sets.Set[string]
	affording, choice.Waiting = pickBestMoves(findBestMoves(passed), allowance)
	fromAffording := func(sources []*Candidate) bool { return affording.HasAll(sourcePools(sources)...) }
	options := lo.FilterMap(passed, func(m *move, _ int) (validatedMove, bool) {
		return m.validated(), fromAffording(m.Command.Candidates) && affordable(calculateEvictionCostPerPool(m.Command.Candidates), allowance)
	})
	if seed, ok := lo.Find(options, func(m validatedMove) bool { return len(m.Command.Replacements) == 0 }); ok {
		additions := lo.Filter(batchable, func(m *move, _ int) bool { return fromAffording(m.Command.Candidates) })
		var batch validatedMove
		batch, choice.BatchSimulations = growBatchMove(ctx, evaluator, seed, additions, allowance)
		options = append(options, batch)
	}
	if len(options) == 0 {
		return choice
	}
	best := options[0]
	for _, option := range options[1:] {
		if option.Score.GainVCPUe > best.Score.GainVCPUe+gainTolerance {
			best = option
		}
	}
	choice.Chosen = best
	best.Command.EmitCandidateEvents(recorder)
	ScoreBasedMovesSelectedTotal.Inc(map[string]string{moveKindLabel: string(best.Kind)})
	return choice
}

// sortPassedByScore returns the kept moves that passed validation, highest validation score first.
func sortPassedByScore(kept []*move) []*move {
	passed := lo.Filter(kept, func(m *move, _ int) bool { return m.Validation == validationPassed })
	slices.SortStableFunc(passed, func(a, b *move) int { return cmp.Compare(b.ValidationScore.Score, a.ValidationScore.Score) })
	return passed
}

// findBestMoves returns each source NodePool's best move: the first of the highest-scoring passed moves with a source in it.
func findBestMoves(passed []*move) map[string]*move {
	best := map[string]*move{}
	for _, m := range passed {
		for _, c := range m.Command.Candidates {
			if b, ok := best[c.NodePool.Name]; !ok || m.ValidationScore.Score > b.ValidationScore.Score {
				best[c.NodePool.Name] = m
			}
		}
	}
	return best
}

// pickBestMoves returns the NodePools that can afford their best move, and the share each other NodePool waits for.
func pickBestMoves(best map[string]*move, allowance allowanceFunc) (sets.Set[string], map[string]float64) {
	affording := sets.New[string]()
	waiting := map[string]float64{}
	for pool, m := range best {
		if shares := calculateEvictionCostPerPool(m.Command.Candidates); affordable(shares, allowance) {
			affording.Insert(pool)
		} else {
			waiting[pool] = shares[pool]
		}
	}
	return affording, waiting
}

// rank is the chosen move's position by search score. A batch move ranks as the kept move it was built from.
func (c moveChoice) rank() int {
	return slices.Index(c.Kept, c.Chosen.Move) + 1
}

// validatedMove is a kept move that passed validation, or a batch move built from it. The zero value is no move.
type validatedMove struct {
	Move    *move
	Kind    moveKind
	Command Command
	Score   moveScore
}

// splitBySource splits a move without a new node into one command per source, so each source ends on its own
// (ADR-0014), and leaves a move with a new node as one command. Every split command carries the whole placement and
// reports its source's share of the savings, in proportion to source price.
func (m validatedMove) splitBySource() []Command {
	if len(m.Command.Replacements) > 0 {
		return []Command{m.Command}
	}
	return lo.Map(m.Command.Candidates, func(candidate *Candidate, _ int) Command {
		cmd := m.Command
		cmd.Candidates = []*Candidate{candidate}
		savings := m.Score.SavingsUSDPerHour * candidate.Price / m.Score.SourcePriceUSDPerHour
		cmd.scoreSavings = &savings
		return cmd
	})
}

func (m *move) validated() validatedMove {
	return validatedMove{Move: m, Kind: m.kind(), Command: m.Command, Score: m.ValidationScore}
}

func (m *move) kind() moveKind {
	return lo.Ternary(len(m.Command.Candidates) == 2, moveKindPair, moveKindSingle)
}

func (s *ScoreBasedConsolidation) Reason() v1.DisruptionReason {
	return v1.DisruptionReasonUnderutilized
}

func (s *ScoreBasedConsolidation) Class() string {
	return GracefulDisruptionClass
}

func (s *ScoreBasedConsolidation) ConsolidationType() string {
	return ScoreBasedConsolidationType
}
