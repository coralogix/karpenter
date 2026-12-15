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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("Defragmentation score weight", func() {
	It("moves an on-demand node onto a reserved standby node rather than reshuffling reserved nodes", func() {
		onDemandNode := givenOnDemandNodeAndReservedNodes(map[string]string{v1.DefragmentationScoreWeightAnnotationKey: "0.1"})

		reconcileThroughValidationDelay(disruptionController)

		Expect(expectOneCommandPerSource(1)[0].Name()).To(Equal(onDemandNode.Name))
	})
})

// givenOnDemandNodeAndReservedNodes gives three nodes, all CPU only:
//   - an on-demand node of 16 CPU at $0.20/h running a 6 CPU pod, whose pod fits only the reserved standby node;
//   - a full reserved node of 12 CPU running a 10 CPU pod, whose pod fits only the on-demand node's gap;
//   - a reserved standby node of 8 CPU.
//
// The reference price is $0.20 per vCPUe-hour, so removing the on-demand node saves 1 vCPUe. At the default weight
// of 0.4, moving the on-demand node onto the standby node gains 0.4 × 16 − 0.4 × 8 + 1 = 4.2, and moving the reserved
// node's pod into the gap gains 0.4 × 12 = 4.8. With the reserved NodePool at 0.1 they gain 6.6 and 1.2. The two moves
// can't run together, and the reserved NodePool's limit allows it no new node.
func givenOnDemandNodeAndReservedNodes(reservedAnnotations map[string]string) *corev1.Node {
	GinkgoHelper()
	onDemand := cpuOnlyInstanceType("defragmentation-on-demand", "16", 0.2)
	reservedFull := cpuOnlyInstanceType("defragmentation-reserved-full", "12", 1e-7)
	reservedStandby := cpuOnlyInstanceType("defragmentation-reserved-standby", "8", 1e-7)
	reference := cpuOnlyInstanceType("defragmentation-reference", "1", 0.2)
	cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{onDemand, reservedFull, reservedStandby, reference}
	useReferenceInstanceType(reference)
	clusterCost.Reset()
	ExpectSingletonReconciled(ctx, pricingController)

	onDemandPool := moveNodePool(nil)
	onDemandPool.Spec.Template.Spec.Requirements = append(onDemandPool.Spec.Template.Spec.Requirements, v1.NodeSelectorRequirementWithMinValues{
		Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{onDemand.Name},
	})
	reservedPool := moveNodePool(reservedAnnotations)
	reservedPool.Spec.Limits = v1.Limits{corev1.ResourceCPU: resource.MustParse("20")}
	ExpectApplied(ctx, env.Client, onDemandPool, reservedPool)

	claims, nodes := standbyTestNodeClaims(onDemandPool, 3)
	rs := test.ReplicaSet()
	ExpectApplied(ctx, env.Client, rs)
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(rs), rs)).To(Succeed())
	pods := paceReplicaSetPods(rs, 2)
	for i, node := range []struct {
		pool         *v1.NodePool
		instanceType *cloudprovider.InstanceType
		podCPU       string
	}{{onDemandPool, onDemand, "6"}, {reservedPool, reservedFull, "10"}, {reservedPool, reservedStandby, ""}} {
		claims[i].Labels[v1.NodePoolLabelKey] = node.pool.Name
		claims[i].Labels[corev1.LabelInstanceTypeStable] = node.instanceType.Name
		claims[i].Labels[corev1.LabelTopologyZone] = "test-zone-1a"
		claims[i].Labels[v1.CapacityTypeLabelKey] = v1.CapacityTypeOnDemand
		allocatable := corev1.ResourceList{corev1.ResourceCPU: node.instanceType.Capacity[corev1.ResourceCPU], corev1.ResourcePods: resource.MustParse("10")}
		claims[i].Status.Allocatable = allocatable
		nodes[i].Status.Allocatable = allocatable
		nodes[i].Labels = claims[i].Labels
		ExpectApplied(ctx, env.Client, claims[i], nodes[i])
		if node.podCPU != "" {
			pods[i].Spec.Containers[0].Resources.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(node.podCPU)}
			ExpectApplied(ctx, env.Client, pods[i])
			ExpectManualBinding(ctx, env.Client, pods[i], nodes[i])
		}
	}
	refreshStandbyStates(nodes, claims)
	reconcileStandby()
	expectMarkedStandby(nodes[2])
	refreshStandbyStates(nodes, claims)
	return nodes[0]
}

// cpuOnlyInstanceType has 1 byte of memory, since the fake fills in 4Gi for none, so its capacity in vCPUe is its CPU
// count.
func cpuOnlyInstanceType(name, cpu string, price float64) *cloudprovider.InstanceType {
	return fake.NewInstanceType(name,
		fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse("1")}),
		fake.WithOfferings(cloudprovider.Offering{
			Available:    true,
			Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeOnDemand, corev1.LabelTopologyZone: "test-zone-1a"}),
			Price:        price,
		}))
}
