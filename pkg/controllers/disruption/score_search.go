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
	"math/rand"
	"runtime"
	"slices"
	"sort"
	"sync"
	"time"

	"k8s.io/utils/clock"

	"github.com/destel/rill"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"sigs.k8s.io/controller-runtime/pkg/log"

	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/cxtracing"
)

var scoreBasedSearchParallelism = runtime.GOMAXPROCS(0)

const scoreBasedPairLimit = 256

type move struct {
	Command         Command
	SearchScore     moveScore
	ValidationScore moveScore
	Validation      validationStatus
	FailureReason   string
	FailureMessage  string
}

type consolidationComputer func(ctx context.Context, candidates ...*Candidate) (Command, error)

// moveEvaluator scores moves with the inputs taken from the same snapshot as the computer simulating them.
type moveEvaluator struct {
	compute consolidationComputer
	inputs  scoringInputs
}

type searchStats struct {
	Evaluated      int
	Errors         int
	NoOp           int
	NoGain         int
	TimedOut       bool
	PairsEvaluated int
	// NoReferencePrice means the search did not run, because no reference price converts savings into vCPUe.
	NoReferencePrice bool
}

type moveSearch struct {
	evaluator moveEvaluator
	budgets   map[string]int
	pacing    *DisruptionPacing
	deadline  time.Time
	random    *rand.Rand
	clk       clock.Clock
}

func (s moveSearch) run(ctx context.Context, candidates []*Candidate) ([]*move, searchStats) {
	singles := make([][]*Candidate, len(candidates))
	for i, c := range candidates {
		singles[i] = []*Candidate{c}
	}
	singleCtx, endSingle := startSearchPhaseSpan(ctx, "single", len(candidates))
	moves, stats := s.simulate(singleCtx, singles)
	endSingle(stats)
	if len(moves) > 0 || stats.TimedOut {
		return moves, stats
	}
	pairCtx, endPair := startSearchPhaseSpan(ctx, "pair", len(candidates))
	pairs, pairStats := s.simulate(pairCtx, s.choosePairs(candidates))
	endPair(pairStats)
	return pairs, stats.addPairPhase(pairStats)
}

func startSearchPhaseSpan(ctx context.Context, phase string, candidates int) (context.Context, func(searchStats)) {
	ctx, endSpan := cxtracing.Start(ctx, scoreBasedSpanName+".search."+phase, attribute.Int("candidates", candidates))
	return ctx, func(stats searchStats) {
		trace.SpanFromContext(ctx).SetAttributes(attribute.Int("evaluated_moves", stats.Evaluated), attribute.Bool("deadline_hit", stats.TimedOut))
		endSpan()
	}
}

// simulate simulates every move and returns the feasible ones, highest search score first.
func (s moveSearch) simulate(ctx context.Context, sources [][]*Candidate) ([]*move, searchStats) {
	sources = slices.Clone(sources)
	s.random.Shuffle(len(sources), func(i, j int) { sources[i], sources[j] = sources[j], sources[i] })
	var stats searchStats
	var mu sync.Mutex
	pending := rill.Generate(func(send func([]*Candidate), _ func(error)) {
		for _, nodes := range sources {
			if ctx.Err() != nil {
				return
			}
			if s.clk.Now().After(s.deadline) {
				mu.Lock()
				stats.TimedOut = true
				mu.Unlock()
				return
			}
			send(nodes)
		}
	})
	valid := rill.FilterMap(pending, scoreBasedSearchParallelism, func(nodes []*Candidate) (*move, bool, error) {
		scored, err := s.evaluator.evaluate(ctx, nodes)
		mu.Lock()
		defer mu.Unlock()
		stats.Evaluated++
		result := classifyEvaluation(scored, err)
		countMoveEvaluation(result)
		switch result {
		case moveEvaluationError:
			stats.Errors++
			log.FromContext(ctx).Error(err, "failed computing score-based consolidation")
		case moveEvaluationNoOp:
			stats.NoOp++
		case moveEvaluationNoGain:
			stats.NoGain++
		default:
			return &move{Command: scored.Command, SearchScore: scored.Score}, true, nil
		}
		return nil, false, nil
	})
	return collectMovesByScore(valid), stats
}

// scoredCommand is scored on whichever snapshot the evaluator simulates on, so each caller names the score by phase.
type scoredCommand struct {
	Command Command
	Score   moveScore
}

// evaluate is the per-move step shared by the search and the rescore: compute the command and score it.
// It returns nil when the move is a no-op or needs more than one new node.
func (e moveEvaluator) evaluate(ctx context.Context, nodes []*Candidate) (*scoredCommand, error) {
	cmd, err := e.compute(ctx, nodes...)
	if err != nil {
		return nil, err
	}
	if cmd.Decision() == NoOpDecision || len(cmd.Replacements) > 1 || hasUnpricedNewNode(cmd) {
		return nil, nil
	}
	score := scoreMove(cmd, e.inputs)
	cmd.scoreSavings = &score.SavingsUSDPerHour
	return &scoredCommand{Command: cmd, Score: score}, nil
}

// ReplacementCost counts a new node without a launchable offering as free, which would overstate the move's savings.
func hasUnpricedNewNode(cmd Command) bool {
	return len(cmd.Replacements) > 0 && lo.SomeBy(cmd.Results.NewNodeClaims, func(n *pscheduling.NodeClaim) bool {
		return len(n.InstanceTypeOptions) == 0 || len(n.InstanceTypeOptions[0].Offerings.Launchable().Compatible(n.Requirements)) == 0
	})
}

func classifyEvaluation(s *scoredCommand, err error) string {
	switch {
	case err != nil:
		return moveEvaluationError
	case s == nil:
		return moveEvaluationNoOp
	}
	return s.Score.evaluationResult()
}

// evaluationResult is the rule for keeping a move, shared by the search and the rescore: a move is feasible only if its
// gain is positive.
func (s moveScore) evaluationResult() string {
	if s.GainVCPUe <= gainTolerance {
		return moveEvaluationNoGain
	}
	return moveEvaluationFeasible
}

func collectMovesByScore(valid <-chan rill.Try[*move]) []*move {
	moves := []*move{}
	for a := range valid {
		moves = append(moves, a.Value)
	}
	sort.SliceStable(moves, func(i, j int) bool { return moves[i].SearchScore.Score > moves[j].SearchScore.Score })
	return moves
}

func (s searchStats) addPairPhase(pairs searchStats) searchStats {
	s.Evaluated += pairs.Evaluated
	s.Errors += pairs.Errors
	s.NoOp += pairs.NoOp
	s.NoGain += pairs.NoGain
	s.TimedOut = pairs.TimedOut
	s.PairsEvaluated = pairs.Evaluated
	return s
}

// A pair phase that sampled does not prevent marking.
func (s searchStats) canMarkConsolidated(eligible int, blocked bool) bool {
	return s.Evaluated-s.PairsEvaluated == eligible && !s.TimedOut && s.Errors == 0 && !blocked
}
