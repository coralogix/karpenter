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
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("Consolidation allowance", func() {
	It("starts a NodePool's best move once its allowance covers the move's eviction cost", func() {
		source, _, _ := givenEvacuationSource()
		// The source wastes 31 vCPUe: 32 cores, 1 requested. At 0.1% a minute the NodePool earns 0.031 vCPUe a minute,
		// so the move's eviction cost, the 0.125 vCPUe minimum, takes a little over 4 minutes. A pass that only waits
		// marks the cluster consolidated, so the NodePool is searched again when the cluster state expires after 5.
		setAllowanceShares(source.Labels[v1.NodePoolLabelKey], "0.1%", negligibleShare)

		reconcileThroughValidationDelay(disruptionController)
		Expect(queue.GetCommands()).To(BeEmpty())

		env.Clock.Step(5 * time.Minute)
		reconcileThroughValidationDelay(disruptionController)
		Expect(queue.GetCommands()).To(HaveLen(1))
	})

	It("starts a batch move with sources in two NodePools once each can afford its share", func() {
		slowPool := moveNodePool(map[string]string{v1.ConsolidationAllowanceFromIdleCapacityAnnotationKey: "0.1%",
			v1.ConsolidationAllowanceFromMissedSavingAnnotationKey: negligibleShare})
		fastPool := moveNodePool(map[string]string{v1.ConsolidationAllowanceFromIdleCapacityAnnotationKey: "0.2%",
			v1.ConsolidationAllowanceFromMissedSavingAnnotationKey: negligibleShare})
		// Each NodePool's source wastes 32 vCPUe, and its share of the batch is the 0.125 vCPUe minimum: the fast
		// NodePool affords it after about 2 minutes, the slow one after about 4. The pass after the cluster state expires
		// at 5 minutes finds both affording.
		givenBatchMoveSourcesAndStandbyDestination(slowPool, fastPool)

		reconcileThroughValidationDelay(disruptionController)
		Expect(queue.GetCommands()).To(BeEmpty())

		env.Clock.Step(5 * time.Minute)
		reconcileThroughValidationDelay(disruptionController)
		expectOneCommandPerSource(2)
	})

	It("starts the best move of a NodePool without waste once the missed saving covers its eviction cost", func() {
		source := givenEvacuationSourceWithoutWaste()
		// The missed saving is the move's gain, about 39 vCPUe, as its $9/h bill saving is more. At 0.1% a minute the
		// 0.125 vCPUe eviction cost takes about 3.2 minutes: longer than the first pass's validation delay, shorter than
		// the 5 minutes until the cluster state expires.
		setAllowanceShares(source.Labels[v1.NodePoolLabelKey], "0.3%", "0.1%")

		reconcileThroughValidationDelay(disruptionController)
		Expect(queue.GetCommands()).To(BeEmpty())

		env.Clock.Step(5 * time.Minute)
		reconcileThroughValidationDelay(disruptionController)
		Expect(queue.GetCommands()).To(HaveLen(1))
	})

	It("does not earn allowance from a best move that saves no money", func() {
		source := givenFreeSourceWithoutWaste()
		// Emptying the source gains 0.4 vCPUe and saves nothing. Had the whole gain counted, 10% a minute would earn
		// 0.04 vCPUe a minute and afford the 0.125 vCPUe eviction cost in about 3 minutes.
		setAllowanceShares(source.Labels[v1.NodePoolLabelKey], negligibleShare, "10%")

		reconcileThroughValidationDelay(disruptionController)
		env.Clock.Step(5 * time.Minute)
		reconcileThroughValidationDelay(disruptionController)
		Expect(queue.GetCommands()).To(BeEmpty())
	})
})

// negligibleShare keeps a NodePool's allowance from growing noticeably from that source.
const negligibleShare = "0.001%"

func setAllowanceShares(nodePoolName, idleCapacity, missedSaving string) {
	GinkgoHelper()
	pool := &v1.NodePool{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: nodePoolName}, pool)).To(Succeed())
	pool.Annotations[v1.ConsolidationAllowanceFromIdleCapacityAnnotationKey] = idleCapacity
	pool.Annotations[v1.ConsolidationAllowanceFromMissedSavingAnnotationKey] = missedSaving
	ExpectApplied(ctx, env.Client, pool)
}

// givenEvacuationSourceWithoutWaste gives givenEvacuationSource's source with its allocatable CPU cut to its pod's
// 1 core, so its NodePool has no waste.
func givenEvacuationSourceWithoutWaste() *v1.NodeClaim {
	GinkgoHelper()
	source, node, _ := givenEvacuationSource()
	source.Status.Allocatable[corev1.ResourceCPU] = resource.MustParse("1")
	node.Status.Allocatable[corev1.ResourceCPU] = resource.MustParse("1")
	ExpectApplied(ctx, env.Client, source, node)
	refreshStandbyState(node, source)
	return source
}

// givenFreeSourceWithoutWaste gives a $0 source of 1 CPU, full with a 1 CPU pod, and a 4 CPU node of another NodePool
// with room for that pod. The other NodePool allows only the 4 CPU instance type, so it has no move of its own.
func givenFreeSourceWithoutWaste() *v1.NodeClaim {
	GinkgoHelper()
	free := cpuOnlyInstanceType("free-source", "1", 0)
	destination := cpuOnlyInstanceType("paid-destination", "4", 0.2)
	reference := cpuOnlyInstanceType("free-source-reference", "1", 0.2)
	cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{free, destination, reference}
	useReferenceInstanceType(reference)
	clusterCost.Reset()
	ExpectSingletonReconciled(ctx, pricingController)

	sourcePool := moveNodePool(nil)
	destinationPool := moveNodePool(nil)
	destinationPool.Spec.Template.Spec.Requirements = append(destinationPool.Spec.Template.Spec.Requirements, v1.NodeSelectorRequirementWithMinValues{
		Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{destination.Name},
	})
	rs := test.ReplicaSet()
	ExpectApplied(ctx, env.Client, sourcePool, destinationPool, rs)
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(rs), rs)).To(Succeed())
	claims, nodes := standbyTestNodeClaims(sourcePool, 2)
	pods := paceReplicaSetPods(rs, 2)
	for i, node := range []struct {
		pool         *v1.NodePool
		instanceType *cloudprovider.InstanceType
	}{{sourcePool, free}, {destinationPool, destination}} {
		claims[i].Labels[v1.NodePoolLabelKey] = node.pool.Name
		claims[i].Labels[corev1.LabelInstanceTypeStable] = node.instanceType.Name
		claims[i].Labels[corev1.LabelTopologyZone] = "test-zone-1a"
		claims[i].Labels[v1.CapacityTypeLabelKey] = v1.CapacityTypeOnDemand
		allocatable := corev1.ResourceList{corev1.ResourceCPU: node.instanceType.Capacity[corev1.ResourceCPU], corev1.ResourcePods: resource.MustParse("10")}
		claims[i].Status.Allocatable = allocatable
		nodes[i].Status.Allocatable = allocatable
		nodes[i].Labels = claims[i].Labels
		pods[i].Spec.Containers[0].Resources.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}
		ExpectApplied(ctx, env.Client, claims[i], nodes[i], pods[i])
		ExpectManualBinding(ctx, env.Client, pods[i], nodes[i])
	}
	refreshStandbyStates(nodes, claims)
	return claims[0]
}
