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
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/events"
)

// With testScoringInputs, a source's move gains 1 plus its price, and costs its pod's memory / 8 GiB.

func TestSelectMove_nodePoolWaitsForBestMoveInsteadOfRunningCheaperOne(t *testing.T) {
	best := allowanceTestCandidate(t, "best", 9, "8Gi")       // gain 10, cost 1, score 10
	cheaper := allowanceTestCandidate(t, "cheaper", 0, "1Gi") // gain 1, cost 0.125, score 8
	moves := []*move{singleMove(best, 10), singleMove(cheaper, 8)}

	cmd := chooseMoveWithFlatAllowance(t, jointlyResimulatedTo(map[string]pscheduling.Results{"best": {}, "cheaper": {}}, nil), moves, moves, 0.5)

	expectSources(t, cmd)
}

func TestSelectMove_batchAdditionStaysOutWhenItsNodePoolCannotAffordItsShare(t *testing.T) {
	a := allowanceTestCandidate(t, "a", 1, "8Gi") // cost 1
	b := allowanceTestCandidate(t, "b", 1, "8Gi") // cost 1; a and b together cost 2
	moves := []*move{singleMove(a, 2), singleMove(b, 2)}

	cmd := chooseMoveWithFlatAllowance(t, jointlyResimulatedTo(map[string]pscheduling.Results{"a": {}, "b": {}, "a+b": {}}, nil), moves[:1], moves, 1.5)

	expectSources(t, cmd, "a")
}

func allowanceTestCandidate(t *testing.T, name string, price float64, memory string) *Candidate {
	t.Helper()
	c := namedCandidate(t, name, price)
	c.NodePool = &v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "pool"}}
	pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{}}}}
	if memory != "" {
		pod.Spec.Containers[0].Resources.Requests = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(memory)}
	}
	c.reschedulablePods = []*corev1.Pod{pod}
	return c
}

func chooseMoveWithFlatAllowance(t *testing.T, compute consolidationComputer, kept, batchable []*move, allowance float64) Command {
	t.Helper()
	moves := sourcesOf(slices.Concat(kept, batchable))
	evaluator := moveEvaluator{compute: compute, inputs: testScoringInputs(moves)}
	recorder := events.NewRecorder(record.NewFakeRecorder(100))
	return chooseMoveWithAllowances(evaluator, recorder, kept, batchable, func(string) float64 { return allowance }).Command
}
