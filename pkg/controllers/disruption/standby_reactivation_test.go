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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("Standby reactivation", func() {
	It("clears standby on an evacuation destination and leaves the source standby", func() {
		nodePool, destinationNode, source := givenStandbyDestinationAndSource()

		reconcileThroughValidationDelay(disruptionController)

		Expect(queue.GetCommands()).To(HaveLen(1))
		expectNotStandby(destinationNode)
		ExpectMetricCounterValue(provisioning.StandbyReactivatedTotal, 1, map[string]string{metrics.NodePoolLabel: nodePool.Name, "source": "disruption"})
		queueSourceNode := queuedSourceNode()
		ExpectObjectReconciled(ctx, env.Client, queue, source)
		finishEvacuation(source)
		expectMarkedStandby(queueSourceNode)
	})

	It("leaves standby unchanged when validation rejects the consolidation", func() {
		nodePool, destinationNode, _ := givenStandbyDestinationAndSource()

		reconcileThroughValidationDelay(disruptionController, func() {
			nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "0"}}
			ExpectApplied(ctx, env.Client, nodePool)
		})

		Expect(queue.GetCommands()).To(BeEmpty())
		expectMarkedStandby(destinationNode)
	})

	It("does not charge a move for a standby node that a pending pod reactivates anyway", func() {
		source, standbyNode := givenSourceAndStandbyNodeAPendingPodNeeds()

		reconcileThroughValidationDelay(disruptionController)

		Expect(queue.GetCommands()).To(HaveLen(1))
		Expect(queuedSourceNode().Name).To(Equal(source.Name))
		expectNotStandby(standbyNode)
	})
})

// givenStandbyDestinationAndSource returns a standby node and a score-based source node running one pod.
// The pod is owned by a ReplicaSet so consolidation may move it.
func givenStandbyDestinationAndSource() (nodePool *v1.NodePool, destinationNode *corev1.Node, source *v1.NodeClaim) {
	nodePool = scoreBasedStandbyNodePool(v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
		map[string]string{v1.ReclamationDelayAnnotationKey: "1h"}, []v1.Budget{{Nodes: "100%"}})
	nodeClaims, nodes := standbyTestNodeClaims(nodePool, 2)
	// Reactivating standby must cost less than retaining the source.
	expensive := leastExpensiveInstance.DeepCopy()
	expensive.Name = "standby-reactivation-source"
	expensive.Offerings = make(cloudprovider.Offerings, len(leastExpensiveInstance.Offerings))
	for i, offering := range leastExpensiveInstance.Offerings {
		offeringCopy := *offering
		offeringCopy.Price += 1
		expensive.Offerings[i] = &offeringCopy
	}
	cloudProvider.InstanceTypes = append(cloudProvider.InstanceTypes, expensive)
	nodeClaims[1].Labels[corev1.LabelInstanceTypeStable] = expensive.Name
	nodes[1].Labels[corev1.LabelInstanceTypeStable] = expensive.Name
	clusterCost.Reset()
	ExpectSingletonReconciled(ctx, pricingController)

	rs := test.ReplicaSet()
	ExpectApplied(ctx, env.Client, rs)
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(rs), rs)).To(Succeed())
	ExpectApplied(ctx, env.Client, nodePool, nodeClaims[0], nodes[0], nodeClaims[1], nodes[1])
	pod := paceReplicaSetPods(rs, 1)[0]
	ExpectApplied(ctx, env.Client, pod)
	ExpectManualBinding(ctx, env.Client, pod, nodes[1])
	refreshStandbyStates(nodes, nodeClaims)
	reconcileStandby()
	expectMarkedStandby(nodes[0])
	refreshStandbyStates(nodes, nodeClaims)
	return nodePool, nodes[0], nodeClaims[1]
}

// reconcileThroughValidationDelay runs a disruption pass that waits out the score-based validation delay, applying
// duringDelay between the search and the rescore.
func reconcileThroughValidationDelay(controller *disruption.Controller, duringDelay ...func()) {
	ExpectParallelized(func() { ExpectSingletonReconciled(ctx, controller) }, func() {
		Eventually(env.Clock.HasWaiters, 10*time.Second).Should(BeTrue())
		for _, f := range duringDelay {
			f()
		}
		env.Clock.Step(15 * time.Second)
	})
}

func expectNotStandby(node *corev1.Node) {
	GinkgoHelper()
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(node), node)).To(Succeed())
	expectNodeWithoutStandbyTaint(node)
	Expect(node.Annotations).NotTo(HaveKey(v1.StandbyNodeAnnotationKey))
}

// givenSourceAndStandbyNodeAPendingPodNeeds returns a source node whose pod fits on another active node, and a standby
// node of the same instance type that a pending pod fits only on. Charging the move for the standby node cancels the
// source's saving exactly.
func givenSourceAndStandbyNodeAPendingPodNeeds() (source *corev1.Node, standbyNode *corev1.Node) {
	nodePool := scoreBasedStandbyNodePool(v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
		map[string]string{v1.ReclamationDelayAnnotationKey: "1h"}, []v1.Budget{{Nodes: "100%"}})
	nodeClaims, nodes := standbyTestNodeClaims(nodePool, 3)
	active, source, standbyNode := nodes[0], nodes[1], nodes[2]
	active.Annotations = map[string]string{v1.DoNotDisruptAnnotationKey: "true"}
	standbyNode.Labels["standby-only"] = "true"

	rs := test.ReplicaSet()
	ExpectApplied(ctx, env.Client, rs)
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(rs), rs)).To(Succeed())
	ExpectApplied(ctx, env.Client, nodePool, nodeClaims[0], active, nodeClaims[1], source, nodeClaims[2], standbyNode)
	pods := paceReplicaSetPods(rs, 2)
	ExpectApplied(ctx, env.Client, pods[0], pods[1])
	ExpectManualBinding(ctx, env.Client, pods[0], active)
	ExpectManualBinding(ctx, env.Client, pods[1], source)
	refreshStandbyStates(nodes, nodeClaims)
	reconcileStandby()
	expectMarkedStandby(standbyNode)
	ExpectApplied(ctx, env.Client, test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{"standby-only": "true"}}))
	refreshStandbyStates(nodes, nodeClaims)
	return source, standbyNode
}
