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
	"fmt"
	"time"

	opmetrics "github.com/awslabs/operatorpkg/metrics"
	"github.com/awslabs/operatorpkg/serrors"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/multierr"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	terminatorevents "sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator/events"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	nodeutils "sigs.k8s.io/karpenter/pkg/utils/node"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
	"sigs.k8s.io/karpenter/pkg/utils/standby"
)

var (
	// NodeClaimsEvacuatedTotal counts sources handed to standby. Evacuations delete nothing, so they never appear in
	// nodeclaims_disrupted_total.
	NodeClaimsEvacuatedTotal = opmetrics.NewPrometheusCounter(
		crmetrics.Registry,
		prometheus.CounterOpts{
			Namespace: metrics.Namespace,
			Subsystem: metrics.NodeClaimSubsystem,
			Name:      "evacuated_total",
			Help:      "Number of nodeclaims evacuated and handed to standby. Labeled by NodePool and capacity type.",
		},
		[]opmetrics.Label{metrics.NodePool, metrics.CapacityType},
		opmetrics.Alpha,
	)
	EvacuationDurationSeconds = opmetrics.NewPrometheusHistogram(
		crmetrics.Registry,
		prometheus.HistogramOpts{
			Namespace: metrics.Namespace,
			Subsystem: voluntaryDisruptionSubsystem,
			Name:      "evacuation_duration_seconds",
			Help:      "Duration of evacuation commands from start until every source is standby, or until the command fails. Labeled by outcome.",
			Buckets:   metrics.DurationBuckets(),
		},
		[]opmetrics.Label{{Name: evacuationOutcomeLabel, Help: "Whether the evacuation command succeeded or failed."}},
		opmetrics.Alpha,
	)
)

const evacuationOutcomeLabel = "outcome"

const defaultEvacuationTimeout = 5 * time.Minute

type evacuationProgress int

const (
	evacuationStandby evacuationProgress = iota + 1
	evacuationFinished
)

// evacuate works on every source that is not finished, so all sources of a command drain at the same time. Only a move
// with a new node puts several sources in one command (ADR-0014). An error on one source does not stop the others.
func (q *Queue) evacuate(ctx context.Context, cmd *Command) error {
	if cmd.evacuationProgressByProviderID == nil {
		cmd.evacuationProgressByProviderID = map[string]evacuationProgress{}
	}
	var errs error
	for _, candidate := range cmd.Candidates {
		// A finished source is never marked standby again, which would reset its standby timestamp, nor evacuated
		// again after reactivation.
		if cmd.evacuationProgressByProviderID[candidate.ProviderID()] == evacuationFinished {
			continue
		}
		if err := q.evacuateSource(ctx, cmd, candidate); err != nil {
			errs = multierr.Append(errs, err)
			continue
		}
		cmd.evacuationProgressByProviderID[candidate.ProviderID()] = evacuationFinished
	}
	cmd.lastEvacuationErr = errs
	return errs
}

//nolint:gocyclo
func (q *Queue) evacuateSource(ctx context.Context, cmd *Command, candidate *Candidate) error {
	if cmd.evacuationProgressByProviderID[candidate.ProviderID()] != evacuationStandby {
		pods, err := nodeutils.GetPods(ctx, q.kubeClient, candidate.Node.Name)
		if err != nil {
			return fmt.Errorf("listing evacuation pods, %w", err)
		}
		waiting := lo.Filter(pods, func(p *corev1.Pod, _ int) bool {
			return !podutils.IsOwnedByDaemonSet(p) && (podutils.IsReschedulable(p) || podutils.IsWaitingEviction(p, q.clock))
		})
		if len(waiting) > 0 {
			// Drain ordinary workloads before system-critical workloads, as termination does.
			ordinary := lo.Reject(waiting, func(p *corev1.Pod, _ int) bool {
				return p.Spec.PriorityClassName == "system-cluster-critical" || p.Spec.PriorityClassName == "system-node-critical"
			})
			if len(ordinary) > 0 {
				waiting = ordinary
			}
			evictable := lo.Filter(waiting, func(p *corev1.Pod, _ int) bool {
				return podutils.IsEvictable(p, q.clock, q.recorder)
			})
			for _, pod := range evictable {
				if err := q.evictEvacuationPod(ctx, candidate.Node, pod, string(cmd.Reason())); err != nil {
					return err
				}
			}
			return serrors.Wrap(fmt.Errorf("waiting for %d evacuation pods", len(waiting)), "Node", klog.KObj(candidate.Node), "Pods", klog.KObjSlice(waiting))
		}
		// Persist standby before removing the temporary disruption taint, so the
		// source never opens to ordinary scheduling between the two states.
		if err := standby.Mark(ctx, q.kubeClient, candidate.Node, q.clock.Now()); err != nil {
			return fmt.Errorf("marking evacuated node standby, %w", err)
		}
		cmd.evacuationProgressByProviderID[candidate.ProviderID()] = evacuationStandby
		NodeClaimsEvacuatedTotal.Inc(map[string]string{
			metrics.NodePoolLabel:     candidate.NodeClaim.Labels[v1.NodePoolLabelKey],
			metrics.CapacityTypeLabel: candidate.NodeClaim.Labels[v1.CapacityTypeLabelKey],
		})
	}
	if err := state.RequireNoScheduleTaint(ctx, q.kubeClient, false, candidate.StateNode); err != nil {
		return err
	}
	return state.ClearNodeClaimsCondition(ctx, q.kubeClient, q.clock, v1.ConditionTypeDisruptionReason, candidate.StateNode)
}

func (q *Queue) evictEvacuationPod(ctx context.Context, node *corev1.Node, pod *corev1.Pod, reason string) error {
	err := q.kubeClient.SubResource("eviction").Create(ctx, pod, &policyv1.Eviction{
		DeleteOptions: &metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pod.UID}},
	})
	if err == nil {
		terminator.PodsEvictionRequestsTotal.Inc(map[string]string{terminator.CodeLabel: "200"})
		terminator.PodsDrainedTotal.Inc(map[string]string{metrics.ReasonLabel: reason})
		q.recorder.Publish(terminatorevents.EvictPod(pod, reason))
		return nil
	}
	var status apierrors.APIStatus
	hasStatus := errors.As(err, &status)
	if hasStatus {
		terminator.PodsEvictionRequestsTotal.Inc(map[string]string{terminator.CodeLabel: fmt.Sprint(status.Status().Code)})
	}
	if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
		return nil
	}
	multiplePDBs := hasStatus && status.Status().Message == "This pod has more than one PodDisruptionBudget, which the eviction subresource does not support."
	if apierrors.IsTooManyRequests(err) || multiplePDBs {
		message := "evicting pod violates a PDB"
		if multiplePDBs {
			message = "eviction does not support multiple PDBs"
		}
		q.recorder.Publish(terminatorevents.NodeFailedToDrain(node, serrors.Wrap(errors.New(message), "Pod", klog.KRef(pod.Namespace, pod.Name))))
		return nil
	}
	return err
}

// observeEvacuationDuration records a finished evacuation command. A command that failed counts as failed even when
// some of its sources already reached standby.
func observeEvacuationDuration(cmd *Command, clk clock.Clock) {
	if !cmd.isScoreBasedEvacuation() {
		return
	}
	EvacuationDurationSeconds.Observe(clk.Since(cmd.CreationTimestamp).Seconds(), map[string]string{
		evacuationOutcomeLabel: lo.Ternary(cmd.Succeeded, "succeeded", "failed"),
	})
}

func (c Command) isScoreBasedEvacuation() bool {
	return c.Method != nil && c.ConsolidationType() == ScoreBasedConsolidationType
}

func commandEvacuationTimeout(cmd *Command, recorder events.Recorder) time.Duration {
	pools := lo.UniqBy(lo.Map(cmd.Candidates, func(c *Candidate, _ int) *v1.NodePool { return c.NodePool }), func(np *v1.NodePool) string { return np.Name })
	return lo.Max(lo.Map(pools, func(np *v1.NodePool, _ int) time.Duration { return evacuationTimeout(np, recorder) }))
}

func evacuationTimeout(np *v1.NodePool, recorder events.Recorder) time.Duration {
	return lo.FromPtrOr(readDurationAnnotation(np, recorder, v1.EvacuationTimeoutAnnotationKey, events.InvalidEvacuationTimeout, defaultEvacuationTimeout.String()), defaultEvacuationTimeout)
}
