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
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("New-pod protection", func() {
	It("evacuates a node only once its newest pod has been on it for the protection time", func() {
		source, _, pod := givenEvacuationSource()
		givenNewPodProtection(source, "3m")
		givenArrived(pod, time.Minute)

		reconcileDisruption()
		Expect(queue.IsEmpty()).To(BeTrue())

		env.Clock.Step(2 * time.Minute)
		reconcileThroughValidationDelay(disruptionController)
		Expect(queue.GetCommands()).To(HaveLen(1))
	})

	It("evacuates a node a pod is leaving when its remaining pods arrived before the protection time", func() {
		source, node, pod := givenEvacuationSource()
		givenNewPodProtection(source, "3m")
		givenArrived(pod, 5*time.Minute)
		givenPodLeaving(node)

		reconcileThroughValidationDelay(disruptionController)

		Expect(queue.GetCommands()).To(HaveLen(1))
	})
})

func givenNewPodProtection(source *v1.NodeClaim, protection string) {
	GinkgoHelper()
	pool := &v1.NodePool{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: source.Labels[v1.NodePoolLabelKey]}, pool)).To(Succeed())
	pool.Annotations[disruption.NewPodProtectionAnnotationKey] = protection
	ExpectApplied(ctx, env.Client, pool)
}

// givenArrived makes the pod look scheduled onto its node the given time ago.
func givenArrived(pod *corev1.Pod, ago time.Duration) {
	GinkgoHelper()
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(pod), pod)).To(Succeed())
	pod.Status.Conditions = append(lo.Reject(pod.Status.Conditions, func(c corev1.PodCondition, _ int) bool { return c.Type == corev1.PodScheduled }),
		corev1.PodCondition{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(env.Clock.Now().Add(-ago))})
	Expect(env.Client.Status().Update(ctx, pod)).To(Succeed())
}

// givenPodLeaving puts a StatefulSet pod that arrived seconds ago on the node and starts deleting it. A finalizer keeps
// it terminating, and terminating StatefulSet pods still count as reschedulable.
func givenPodLeaving(node *corev1.Node) {
	GinkgoHelper()
	ss := test.StatefulSet()
	ExpectApplied(ctx, env.Client, ss)
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(ss), ss)).To(Succeed())
	pod := test.Pod(test.PodOptions{
		ObjectMeta: metav1.ObjectMeta{
			Finalizers: []string{"test.karpenter.sh/leaving"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "StatefulSet", Name: ss.Name, UID: ss.UID, Controller: lo.ToPtr(true), BlockOwnerDeletion: lo.ToPtr(true),
			}},
		},
		ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")}},
	})
	ExpectApplied(ctx, env.Client, pod)
	ExpectManualBinding(ctx, env.Client, pod, node)
	givenArrived(pod, 10*time.Second)
	Expect(env.Client.Delete(ctx, pod)).To(Succeed())
	DeferCleanup(func() {
		Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(pod), pod)).To(Succeed())
		pod.Finalizers = nil
		Expect(env.Client.Update(ctx, pod)).To(Succeed())
	})
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(pod), pod)).To(Succeed())
	Expect(pod.DeletionTimestamp.IsZero()).To(BeFalse())
}
