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
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("Pair move evacuation", func() {
	It("launches one new node, then drains both sources into standby", func() {
		pool := moveNodePool(nil)
		givenPairMoveSources(pool, pool)

		reconcileThroughValidationDelay(disruptionController)

		cmd := expectOneCommandWithNewNode()
		sources := cmd.Candidates
		pods := []*corev1.Pod{podOnNode(sources[0].Node), podOnNode(sources[1].Node)}
		reconcileQueue(sources[0])
		expectNotEvicted(pods[0])
		expectNotEvicted(pods[1])

		startDrainingOnNewNode(cmd)
		for _, pod := range pods {
			EventuallyExpectTerminating(ctx, env.Client, pod)
			ExpectDeleted(ctx, env.Client, pod)
		}
		reconcileQueue(sources[0])

		expectMarkedStandby(sources[0].Node)
		expectMarkedStandby(sources[1].Node)
		Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(3))
		Expect(queue.IsEmpty()).To(BeTrue())
	})

	It("keeps draining past the shorter evacuation timeout when its sources come from NodePools with different timeouts", func() {
		givenPairMoveSources(moveNodePool(map[string]string{v1.EvacuationTimeoutAnnotationKey: "10m"}), moveNodePool(nil))
		reconcileThroughValidationDelay(disruptionController)
		cmd := expectOneCommandWithNewNode()
		sources := cmd.Candidates
		blockEvictions(sources...)
		startDrainingOnNewNode(cmd)

		env.Clock.Step(6 * time.Minute)
		reconcileQueue(sources[0])

		expectStillDraining(sources[0])
		expectStillDraining(sources[1])
	})
})

// givenPairMoveSources gives two nodes of the cheapest instance type, each too full to take the other's pod. Neither can
// move alone, but both pods fit on one larger node that costs less than the two sources.
func givenPairMoveSources(firstSourcePool, secondSourcePool *v1.NodePool) {
	GinkgoHelper()
	small := pairMoveInstanceType("pair-source", "2", 1)
	large := pairMoveInstanceType("pair-destination", "4", 1.5)
	cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{small, large}
	useReferenceInstanceType(small)
	clusterCost.Reset()
	ExpectSingletonReconciled(ctx, pricingController)
	pools := []*v1.NodePool{firstSourcePool, secondSourcePool}
	claims, nodes := standbyTestNodeClaims(firstSourcePool, 2)
	rs := test.ReplicaSet()
	ExpectApplied(ctx, env.Client, rs)
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(rs), rs)).To(Succeed())
	for i, pod := range paceReplicaSetPods(rs, 2) {
		allocatable := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourcePods: resource.MustParse("10")}
		claims[i].Labels[corev1.LabelInstanceTypeStable], claims[i].Labels[corev1.LabelTopologyZone] = small.Name, "test-zone-1a"
		claims[i].Labels[v1.NodePoolLabelKey] = pools[i].Name
		claims[i].Status.Allocatable, nodes[i].Status.Allocatable = allocatable, allocatable
		nodes[i].Labels = claims[i].Labels
		pod.Labels[moveSourceLabel] = nodes[i].Name
		pod.Spec.Containers[0].Resources.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1500m")}
		ExpectApplied(ctx, env.Client, pools[i], claims[i], nodes[i], pod)
		ExpectManualBinding(ctx, env.Client, pod, nodes[i])
	}
	refreshStandbyStates(nodes, claims)
}

func pairMoveInstanceType(name, cpu string, price float64) *cloudprovider.InstanceType {
	instanceType := paceOnDemandInstanceType(name, price)
	return fake.NewInstanceType(name, fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)}), fake.WithOfferings(*instanceType.Offerings[0]))
}

// expectOneCommandWithNewNode expects the queue to hold one command with both sources and one new node, and returns it.
func expectOneCommandWithNewNode() *disruption.Command {
	GinkgoHelper()
	commands := queue.GetCommands()
	Expect(commands).To(HaveLen(1))
	Expect(commands[0].Candidates).To(HaveLen(2))
	Expect(commands[0].Replacements).To(HaveLen(1))
	return commands[0]
}

// startDrainingOnNewNode launches the command's new node and makes it ready, then runs the queue, which starts evicting
// from the sources.
func startDrainingOnNewNode(cmd *disruption.Command) {
	GinkgoHelper()
	newNodeClaim := &v1.NodeClaim{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: cmd.Replacements[0].Name}, newNodeClaim)).To(Succeed())
	newNodeClaim, newNode := ExpectNodeClaimDeployedAndStateUpdated(ctx, env.Client, cluster, cloudProvider, newNodeClaim)
	refreshStandbyState(newNode, newNodeClaim)
	reconcileQueue(cmd.Candidates[0])
}
