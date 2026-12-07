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
	"time"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/clock"

	"sigs.k8s.io/karpenter/pkg/events"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
)

const (
	NewPodProtectionAnnotationKey = "karpenter.coralogix.net/new-pod-protection"
	InvalidNewPodProtection       = "InvalidNewPodProtection"
)

func hasNewPods(c *Candidate, clk clock.Clock, recorder events.Recorder) bool {
	protection := lo.FromPtr(readDurationAnnotation(c.NodePool, recorder, NewPodProtectionAnnotationKey, InvalidNewPodProtection, "0s"))
	if protection == 0 {
		return false
	}
	return lo.ContainsBy(c.reschedulablePods, func(pod *corev1.Pod) bool {
		return !podutils.IsTerminating(pod) && clk.Since(arrivalTime(pod)) < protection
	})
}

func arrivalTime(pod *corev1.Pod) time.Time {
	scheduled, _ := lo.Find(pod.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodScheduled && c.Status == corev1.ConditionTrue
	})
	return lo.Ternary(scheduled.LastTransitionTime.IsZero(), pod.CreationTimestamp.Time, scheduled.LastTransitionTime.Time)
}
