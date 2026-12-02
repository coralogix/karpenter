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
	"math"
	"sort"

	"github.com/samber/lo"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/operator/options"

	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// StaticDrift is a subreconciler that deletes drifted static candidates.
type StaticDrift struct {
	cluster          *state.Cluster
	provisioner      *provisioning.Provisioner
	cloudprovider    cloudprovider.CloudProvider
	recorder         events.Recorder
	disruptionPacing *DisruptionPacing
}

func NewStaticDrift(cluster *state.Cluster, provisioner *provisioning.Provisioner, cloudprovider cloudprovider.CloudProvider, recorder events.Recorder, paces ...*DisruptionPacing) *StaticDrift {
	var pace *DisruptionPacing
	if len(paces) > 0 {
		pace = paces[0]
	}
	return &StaticDrift{
		cluster:          cluster,
		provisioner:      provisioner,
		cloudprovider:    cloudprovider,
		recorder:         recorder,
		disruptionPacing: pace,
	}
}

// ShouldDisrupt is a predicate used to filter candidates
func (d *StaticDrift) ShouldDisrupt(_ context.Context, c *Candidate) bool {
	return c.OwnedByStaticNodePool() && c.NodeClaim.StatusConditions().Get(v1.ConditionTypeDrifted).IsTrue()
}

func (d *StaticDrift) ComputeCommands(ctx context.Context, disruptionBudgetMapping map[string]int, candidates ...*Candidate) ([]Command, error) {
	// Group candidates by nodepool name
	candidatesByNodePool := lo.GroupBy(candidates, func(candidate *Candidate) string {
		return candidate.NodePool.Name
	})

	var cmds []Command
	nodePoolNames := make([]string, 0, len(candidatesByNodePool))
	for npName := range candidatesByNodePool {
		nodePoolNames = append(nodePoolNames, npName)
	}
	sort.Strings(nodePoolNames)
	scopeBatchCounts := map[string]int{}
	for _, npName := range nodePoolNames {
		cmds = append(cmds, d.computeCommandsForNodePool(ctx, npName, candidatesByNodePool[npName], disruptionBudgetMapping[npName], scopeBatchCounts)...)
	}
	return cmds, nil
}

func (d *StaticDrift) computeCommandsForNodePool(ctx context.Context, npName string, npCandidates []*Candidate, disruptionBudget int, scopeBatchCounts map[string]int) []Command {
	if disruptionBudget == 0 {
		return nil
	}
	np := npCandidates[0].NodePool
	// Current nodes (includes in-flight per your cluster state)
	runningNodes, _, nodesPendingDisruptionCount := d.cluster.NodePoolState.GetNodeCount(npName)
	// We dont want to disrupt nodes until scale down is complete
	if int64(runningNodes+nodesPendingDisruptionCount) > lo.FromPtr(np.Spec.Replicas) {
		return nil
	}

	scope := d.disruptionPacing.Scope(np)
	pacedCandidates := make([]*Candidate, 0, len(npCandidates))
	selectedNonEmpty := scopeBatchCounts[scope]
	for _, candidate := range npCandidates {
		if len(candidate.reschedulablePods) > 0 && !d.disruptionPacing.CandidateAllowed(np, selectedNonEmpty) {
			continue
		}
		pacedCandidates = append(pacedCandidates, candidate)
		if len(candidate.reschedulablePods) > 0 {
			selectedNonEmpty++
		}
	}
	if len(pacedCandidates) == 0 {
		return nil
	}

	maxDrifts := lo.Min([]int64{
		int64(disruptionBudget),
		int64(len(pacedCandidates)),
	})
	commands := d.driftCommands(ctx, np, pacedCandidates, maxDrifts)
	for _, cmd := range commands {
		if len(cmd.Candidates[0].reschedulablePods) > 0 {
			scopeBatchCounts[scope]++
		}
	}
	return commands
}

// driftCommands drifts up to maxDrifts of the NodePool's candidates, replacing first when the NodePool can stage a
// replacement and otherwise terminating first or reporting the candidates blocked.
func (d *StaticDrift) driftCommands(ctx context.Context, np *v1.NodePool, candidates []*Candidate, maxDrifts int64) []Command {
	// Full reservations are checked before reserving limits.nodes so the delete-only path never takes a slot. Checked
	// only with terminate-first enabled, since without it there's nothing to do but replace first.
	nct := scheduling.NewNodeClaimTemplate(np)
	if options.FromContext(ctx).FeatureGates.TerminateFirstDrift {
		reservationsFull, offered, err := staticReservations(ctx, d.cloudprovider, np, nct)
		// Other NodePools don't depend on this one, and returning an error would discard their commands while keeping the
		// limits.nodes slots they reserved.
		if err != nil {
			log.FromContext(ctx).Error(err, "skipping static nodepool, failed checking capacity reservations")
			return nil
		}
		if reservationsFull {
			// Only a candidate holding a slot in a still-offered reservation frees a slot the refill can use, so it goes
			// first and is the only one that can terminate first; the rest can't be replaced either way.
			holdsSlot := func(c *Candidate) bool { return holdsOfferedReservation(c, offered) }
			eligible, rest := lo.FilterReject(candidates, func(c *Candidate, _ int) bool { return holdsSlot(c) })
			return d.unreplaceableCommands(ctx, np, append(eligible, rest...)[:maxDrifts], holdsSlot, TerminateFirstNoReservedCapacity,
				"static NodePool's capacity reservations are full and cannot stage a replacement")
		}
	}

	// Acquire limits from cluster state without bursting over. maxAllowedDrifts is how many candidates we can drift
	// while staging a replacement for each without exceeding the NodePool's node limit; 0 means the pool is at its
	// limit and can't stage any replacement.
	limit, ok := np.Spec.Limits[resources.Node]
	nodeLimit := lo.Ternary(ok, limit.Value(), int64(math.MaxInt64))
	maxAllowedDrifts := d.cluster.NodePoolState.ReserveNodeCount(np.Name, nodeLimit, maxDrifts)

	// Terminate-first (RFC #3203): when the NodePool is at its node limit it can't stage a replacement first — a
	// pre-spun replacement would be an (N+1)th node the operator capped out. Issue budget-paced delete-only commands;
	// once the freed slot is released the static.provisioning controller refills the pool back to Spec.Replicas. The
	// drain still honors PDBs and is bounded by TGP. When the pool has room under its limit, fall through to the
	// normal replace-first path below. No replacement is reserved for terminate-first, so the reservation above is a
	// no-op in that case (it reserved nothing).
	// We will not get a negative value here
	if maxAllowedDrifts == 0 {
		return d.unreplaceableCommands(ctx, np, candidates[:maxDrifts], func(*Candidate) bool { return true }, TerminateFirstStaticAtLimit,
			"static NodePool is at its node limit and cannot stage a replacement")
	}

	commands := make([]Command, 0, maxAllowedDrifts)
	for _, candidate := range candidates[:maxAllowedDrifts] {
		result := scheduling.Results{
			NewNodeClaims: []*scheduling.NodeClaim{{NodeClaimTemplate: *nct}},
		}
		commands = append(commands, Command{
			Candidates:          []*Candidate{candidate},
			Replacements:        replacementsFromNodeClaims(result.NewNodeClaims...),
			Results:             result,
			PoolDisruptionCosts: computePoolDisruptionCosts([]*Candidate{candidate}),
		})
	}
	return commands
}

// unreplaceableCommands handles a NodePool's candidates when it can't stage a replacement: with TerminateFirstDrift, each
// candidate that canTerminateFirst gets a delete-only command; every other candidate is reported blocked.
func (d *StaticDrift) unreplaceableCommands(ctx context.Context, np *v1.NodePool, candidates []*Candidate, canTerminateFirst func(*Candidate) bool,
	reason TerminateFirstReason, blockedReason string) []Command {
	// Static provisioning refuses NotReady or deleting NodePools, so terminating first there would strand the workload
	// with no replacement.
	terminateFirst := options.FromContext(ctx).FeatureGates.TerminateFirstDrift && np.StatusConditions().Root().IsTrue() && np.DeletionTimestamp.IsZero()
	var cmds []Command
	for _, c := range candidates {
		if terminateFirst && canTerminateFirst(c) {
			cmds = append(cmds, Command{
				Candidates:           []*Candidate{c},
				PoolDisruptionCosts:  computePoolDisruptionCosts([]*Candidate{c}),
				TerminateFirstReason: reason,
			})
			continue
		}
		d.recorder.Publish(disruptionevents.Blocked(c.Node, c.NodeClaim, blockedReason)...)
	}
	return cmds
}

func (d *StaticDrift) Reason() v1.DisruptionReason {
	return v1.DisruptionReasonDrifted
}

func (d *StaticDrift) Class() string {
	return EventualDisruptionClass
}

func (d *StaticDrift) ConsolidationType() string {
	return ""
}
