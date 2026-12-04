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

package disruption_test

import (
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

const moveSourceLabel = "move-source"

var _ = Describe("Batch move evacuation", func() {
	BeforeEach(func() {
		disruption.EvacuationDurationSeconds.Reset()
	})

	It("drains each source in its own command and releases a source as soon as it is on standby", func() {
		pool := moveNodePool(nil)
		givenBatchMoveSourcesAndStandbyDestination(pool, pool)

		reconcileThroughValidationDelay(disruptionController)

		sources := expectOneCommandPerSource(2)
		expectSavingsSplitEvenly()
		held, other := sources[0], sources[1]
		heldPod, otherPod := podOnNode(held.Node), podOnNode(other.Node)
		blockEvictions(held)
		reconcileQueue(held, other)
		EventuallyExpectTerminating(ctx, env.Client, otherPod)
		ExpectDeleted(ctx, env.Client, otherPod)
		reconcileQueue(other)

		expectMarkedStandby(other.Node)
		expectNoDisruptedTaint(other.Node)
		expectReleased(other)
		expectStillDraining(held)
		expectNotEvicted(heldPod)
	})

	It("abandons each source on its own NodePool's evacuation timeout", func() {
		shortTimeoutPool := moveNodePool(nil)
		longTimeoutPool := moveNodePool(map[string]string{v1.EvacuationTimeoutAnnotationKey: "10m"})
		givenBatchMoveSourcesAndStandbyDestination(shortTimeoutPool, longTimeoutPool)

		reconcileThroughValidationDelay(disruptionController)

		sources := lo.KeyBy(expectOneCommandPerSource(2), func(c *disruption.Candidate) string { return c.NodePool.Name })
		shortTimeoutSource, longTimeoutSource := sources[shortTimeoutPool.Name], sources[longTimeoutPool.Name]
		shortTimeoutPod := podOnNode(shortTimeoutSource.Node)
		blockEvictions(shortTimeoutSource, longTimeoutSource)
		reconcileQueue(shortTimeoutSource, longTimeoutSource)
		env.Clock.Step(5*time.Minute + time.Second)
		reconcileQueue(shortTimeoutSource, longTimeoutSource)

		expectNoDisruptedTaint(shortTimeoutSource.Node)
		expectNotEvicted(shortTimeoutPod)
		ExpectMetricHistogramSampleCountValue("karpenter_voluntary_disruption_evacuation_duration_seconds", 1, map[string]string{"outcome": "failed"})
		expectStillDraining(longTimeoutSource)
	})
})

// moveNodePool gives a score-based NodePool of on-demand nodes whose budget lets every node be disrupted at once and whose
// standby nodes are not reclaimed during a spec. Without the on-demand requirement, the fake cloud provider finds no
// instance type for a pair move's new node.
func moveNodePool(annotations map[string]string) *v1.NodePool {
	pool := scoreBasedStandbyNodePool(v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
		lo.Assign(map[string]string{v1.ReclamationDelayAnnotationKey: "1h"}, annotations), []v1.Budget{{Nodes: "100%"}})
	pool.Spec.Template.Spec.Requirements = append(pool.Spec.Template.Spec.Requirements, v1.NodeSelectorRequirementWithMinValues{
		Key: v1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{v1.CapacityTypeOnDemand},
	})
	return pool
}

// givenBatchMoveSourcesAndStandbyDestination gives two expensive sources with one pod each and a cheaper standby node that
// can host both pods, so moving both sources at once outscores moving either. The destination belongs to firstSourcePool.
func givenBatchMoveSourcesAndStandbyDestination(firstSourcePool, secondSourcePool *v1.NodePool) {
	GinkgoHelper()
	claims, nodes := standbyTestNodeClaims(firstSourcePool, 3)
	claims[2].Labels[v1.NodePoolLabelKey] = secondSourcePool.Name
	nodes[2].Labels[v1.NodePoolLabelKey] = secondSourcePool.Name
	expensive := leastExpensiveInstance.DeepCopy()
	expensive.Name = "batch-source"
	expensive.Offerings = make(cloudprovider.Offerings, len(leastExpensiveInstance.Offerings))
	for i, offering := range leastExpensiveInstance.Offerings {
		offeringCopy := *offering
		offeringCopy.Price += 1
		expensive.Offerings[i] = &offeringCopy
	}
	cloudProvider.InstanceTypes = append(cloudProvider.InstanceTypes, expensive)
	for _, i := range []int{1, 2} {
		claims[i].Labels[corev1.LabelInstanceTypeStable] = expensive.Name
		nodes[i].Labels[corev1.LabelInstanceTypeStable] = expensive.Name
	}
	clusterCost.Reset()
	ExpectSingletonReconciled(ctx, pricingController)
	rs := test.ReplicaSet()
	ExpectApplied(ctx, env.Client, rs, firstSourcePool, secondSourcePool)
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(rs), rs)).To(Succeed())
	for i := range nodes {
		ExpectApplied(ctx, env.Client, claims[i], nodes[i])
	}
	for i, pod := range paceReplicaSetPods(rs, 2) {
		source := nodes[i+1]
		pod.Labels[moveSourceLabel] = source.Name
		ExpectApplied(ctx, env.Client, pod)
		ExpectManualBinding(ctx, env.Client, pod, source)
	}
	refreshStandbyStates(nodes, claims)
	reconcileStandby()
	expectMarkedStandby(nodes[0])
	refreshStandbyStates(nodes, claims)
}

// expectOneCommandPerSource expects the queue to hold count commands of one source each, and returns their sources.
func expectOneCommandPerSource(count int) []*disruption.Candidate {
	GinkgoHelper()
	commands := queue.GetCommands()
	Expect(commands).To(HaveLen(count))
	return lo.Map(commands, func(cmd *disruption.Command, _ int) *disruption.Candidate {
		Expect(cmd.Candidates).To(HaveLen(1))
		return cmd.Candidates[0]
	})
}

// expectSavingsSplitEvenly expects each command of the batch move to report half of the move's savings: its two sources
// cost the same, and the standby destination costs 1 less than one source.
func expectSavingsSplitEvenly() {
	GinkgoHelper()
	for _, cmd := range queue.GetCommands() {
		sourcePrice := cmd.Candidates[0].Price
		moveSavings := 2*sourcePrice - (sourcePrice - 1)
		Expect(cmd.String()).To(ContainSubstring(fmt.Sprintf("(savings: $%.2f)", moveSavings/2)))
	}
}

func podOnNode(node *corev1.Node) *corev1.Pod {
	GinkgoHelper()
	pods := &corev1.PodList{}
	Expect(env.Client.List(ctx, pods, client.MatchingLabels{moveSourceLabel: node.Name})).To(Succeed())
	Expect(pods.Items).To(HaveLen(1))
	return &pods.Items[0]
}

// blockEvictions applies, for each source, a PDB that allows no disruption of the pods placed on it.
func blockEvictions(sources ...*disruption.Candidate) {
	GinkgoHelper()
	for _, source := range sources {
		ExpectApplied(ctx, env.Client, test.PodDisruptionBudget(test.PDBOptions{
			Labels: map[string]string{moveSourceLabel: source.Node.Name}, MaxUnavailable: lo.ToPtr(intstr.FromInt(0)),
		}))
	}
}

func reconcileQueue(sources ...*disruption.Candidate) {
	GinkgoHelper()
	for _, source := range sources {
		ExpectObjectReconciled(ctx, env.Client, queue, source.NodeClaim)
	}
}

// expectReleased expects the source's command to have ended: the queue no longer holds the source and cluster state
// no longer counts it as being deleted.
func expectReleased(source *disruption.Candidate) {
	GinkgoHelper()
	Expect(queue.HasAny(source.ProviderID())).To(BeFalse())
	Expect(ExpectStateNodeExists(cluster, source.Node).MarkedForDeletion()).To(BeFalse())
}

// expectStillDraining expects the source's command to still hold the source, with new pods kept off it.
func expectStillDraining(source *disruption.Candidate) {
	GinkgoHelper()
	Expect(queue.HasAny(source.ProviderID())).To(BeTrue())
	node := &corev1.Node{}
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(source.Node), node)).To(Succeed())
	Expect(node.Spec.Taints).To(ContainElement(v1.DisruptedNoScheduleTaint))
}

func expectNotEvicted(pod *corev1.Pod) {
	GinkgoHelper()
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(pod), pod)).To(Succeed())
	Expect(pod.DeletionTimestamp.IsZero()).To(BeTrue(), "expected pod %s not to be evicted", pod.Name)
}
