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
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("Consolidation allowance", func() {
	It("starts a NodePool's best move once its allowance covers the move's eviction cost", func() {
		source, _, _ := givenEvacuationSource()
		// The source wastes 31 vCPUe: 32 cores, 1 requested. At 0.1% a minute the NodePool earns 0.031 vCPUe a minute,
		// so the move's eviction cost, the 0.125 vCPUe minimum, takes a little over 4 minutes. A pass that only waits
		// marks the cluster consolidated, so the NodePool is searched again when the cluster state expires after 5.
		setAllowanceFromIdleCapacity(source.Labels[v1.NodePoolLabelKey], "0.1%")

		reconcileThroughValidationDelay(disruptionController)
		Expect(queue.GetCommands()).To(BeEmpty())

		env.Clock.Step(5 * time.Minute)
		reconcileThroughValidationDelay(disruptionController)
		Expect(queue.GetCommands()).To(HaveLen(1))
	})

	It("starts a batch move with sources in two NodePools once each can afford its share", func() {
		slowPool := moveNodePool(map[string]string{v1.ConsolidationAllowanceFromIdleCapacityAnnotationKey: "0.1%"})
		fastPool := moveNodePool(map[string]string{v1.ConsolidationAllowanceFromIdleCapacityAnnotationKey: "0.2%"})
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

})

func setAllowanceFromIdleCapacity(nodePoolName, share string) {
	GinkgoHelper()
	pool := &v1.NodePool{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: nodePoolName}, pool)).To(Succeed())
	pool.Annotations[v1.ConsolidationAllowanceFromIdleCapacityAnnotationKey] = share
	ExpectApplied(ctx, env.Client, pool)
}
