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
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("NodePool waste", func() {
	It("reports the idle capacity of the scarcer resource on nodes that run pods, leaving out empty and standby nodes", func() {
		// A zero budget keeps the pass from disrupting any node, so only the report changes.
		pool := scoreBasedStandbyNodePool(v1.ConsolidationPolicyWhenEmptyOrUnderutilized, nil, []v1.Budget{{Nodes: "0"}})
		nodeClaims, nodes := wasteTestNodes(pool, 3)
		busy := nodes[0]
		empty := nodes[1]
		standbyNode := nodes[2]
		markStandby(standbyNode, env.Clock.Now())
		rs := test.ReplicaSet()
		ds := test.DaemonSet()
		ExpectApplied(ctx, env.Client, pool, rs, ds, nodeClaims[0], nodeClaims[1], nodeClaims[2], busy, empty, standbyNode)
		bindWastePod(ownedPod("ReplicaSet", rs, "13", "16Gi"), busy)
		bindWastePod(ownedPod("DaemonSet", ds, "1", "8Gi"), busy)
		bindWastePod(ownedPod("DaemonSet", ds, "1", "8Gi"), empty)
		bindWastePod(ownedPod("ReplicaSet", rs, "4", "16Gi"), standbyNode)
		refreshStandbyStates(nodes, nodeClaims)

		reconcileDisruption()

		// busy has 16 cores + 64 GiB / 8 = 24 vCPUe. CPU is the scarcer resource: 2 of 16 cores idle (12.5%) against 40 of
		// 64 GiB (62.5%). So the waste is 12.5% of 24 = 3 vCPUe, not the 2 + 40 / 8 = 7 the idle amounts sum to.
		ExpectMetricGaugeValue(disruption.NodePoolConsolidationWaste, 3, map[string]string{metrics.NodePoolLabel: pool.Name})
	})
})

func wasteTestNodes(nodePool *v1.NodePool, count int) ([]*v1.NodeClaim, []*corev1.Node) {
	nodeClaims, nodes := standbyTestNodeClaims(nodePool, count)
	allocatable := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("16"),
		corev1.ResourceMemory: resource.MustParse("64Gi"),
		corev1.ResourcePods:   resource.MustParse("100"),
	}
	for i := range nodes {
		nodeClaims[i].Status.Allocatable = allocatable
		nodeClaims[i].Status.Capacity = allocatable
		nodes[i].Status.Allocatable = allocatable
		nodes[i].Status.Capacity = allocatable
	}
	return nodeClaims, nodes
}

func ownedPod(kind string, owner metav1.Object, cpu, memory string) *corev1.Pod {
	return test.Pod(test.PodOptions{
		ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{
			APIVersion: "apps/v1", Kind: kind, Name: owner.GetName(), UID: owner.GetUID(), Controller: lo.ToPtr(true),
		}}},
		ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(memory),
		}},
	})
}

func bindWastePod(pod *corev1.Pod, node *corev1.Node) {
	ExpectApplied(ctx, env.Client, pod)
	ExpectManualBinding(ctx, env.Client, pod, node)
}
