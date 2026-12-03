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
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
)

func paceTestNodePool(rate, maxNodes string) *v1.NodePool {
	annotations := map[string]string{
		v1.DisruptionPacingPerMinuteAnnotationKey: rate,
	}
	if maxNodes != "" {
		annotations[v1.DisruptionPacingPerBatchAnnotationKey] = maxNodes
	}
	return &v1.NodePool{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "default",
			Annotations: annotations,
		},
	}
}

func paceCommand(np *v1.NodePool) *Command {
	return &Command{Candidates: []*Candidate{{NodePool: np}}}
}

func paceCommandWithPods(np *v1.NodePool, count int) *Command {
	candidates := make([]*Candidate, count)
	for i := range candidates {
		candidates[i] = &Candidate{
			NodePool:          np,
			reschedulablePods: []*corev1.Pod{{}},
		}
	}
	return &Command{Candidates: candidates}
}

func completePacingCommand(pacing *DisruptionPacing, command *Command) bool {
	return completePacingCommandWithNodes(pacing, command, nil)
}

func completePacingCommandWithNodes(pacing *DisruptionPacing, command *Command, nodeCounts map[string]int) bool {
	if pacing == nil || command == nil {
		return false
	}
	accepted := pacing.AdmitCommands([]Command{*command})
	if len(accepted) == 0 {
		return false
	}
	pacing.ChargePass([]DisruptionPacingSuccessfulStart{{Command: command, StartTime: pacing.clock.Now()}}, nodeCounts)
	return true
}

func TestCandidateAllowedBatchCap(t *testing.T) {
	cases := []struct {
		name           string
		rate, maxNodes string
		selectedCount  int
		allowed        bool
	}{
		{name: "below cap", rate: "100", maxNodes: "2", selectedCount: 1, allowed: true},
		{name: "at cap", rate: "100", maxNodes: "2", selectedCount: 2, allowed: false},
		{name: "single-node cap allows first", rate: "1", maxNodes: "1", selectedCount: 0, allowed: true},
		{name: "single-node cap blocks second", rate: "1", maxNodes: "1", selectedCount: 1, allowed: false},
		{name: "no cap when unset", rate: "1", maxNodes: "", selectedCount: 99, allowed: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pace := NewDisruptionPacing(clocktesting.NewFakeClock(time.Now()))
			np := paceTestNodePool(tc.rate, tc.maxNodes)
			if got := pace.CandidateAllowed(np, tc.selectedCount); got != tc.allowed {
				t.Fatalf("CandidateAllowed(selectedCount=%d) = %v, want %v", tc.selectedCount, got, tc.allowed)
			}
		})
	}
}

func TestCandidateAllowedRateCooldown(t *testing.T) {
	cases := []struct {
		name              string
		rate, maxNodes    string
		chargeCount       int
		poolNodes         int
		stillBlockedAfter time.Duration
		allowedAfter      time.Duration
	}{
		{name: "unit rate", rate: "1", maxNodes: "", chargeCount: 1, stillBlockedAfter: 30 * time.Second, allowedAfter: 61 * time.Second},
		{name: "fractional rate", rate: "0.5", maxNodes: "100", chargeCount: 1, stillBlockedAfter: 1 * time.Minute, allowedAfter: 2 * time.Minute},
		{name: "weighted by node count", rate: "1", maxNodes: "100", chargeCount: 2, stillBlockedAfter: 1 * time.Minute, allowedAfter: 2 * time.Minute},
		{name: "scaled rate lower bound for a small pool", rate: "0.4:1%:2", chargeCount: 1, poolNodes: 10, stillBlockedAfter: 149 * time.Second, allowedAfter: 151 * time.Second},
		{name: "scaled rate between bounds", rate: "0.4:1%:2", chargeCount: 1, poolNodes: 120, stillBlockedAfter: 49 * time.Second, allowedAfter: 51 * time.Second},
		{name: "scaled rate upper bound for a large pool", rate: "0.4:1%:2", chargeCount: 1, poolNodes: 1000, stillBlockedAfter: 29 * time.Second, allowedAfter: 31 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			testClock := clocktesting.NewFakeClock(time.Now())
			pace := NewDisruptionPacing(testClock)
			np := paceTestNodePool(tc.rate, tc.maxNodes)
			pace.Refresh([]*v1.NodePool{np}, nil)

			if !pace.CandidateAllowed(np, 0) {
				t.Fatal("expected first admission before any charge")
			}
			if !completePacingCommandWithNodes(pace, paceCommandWithPods(np, tc.chargeCount), map[string]int{np.Name: tc.poolNodes}) {
				t.Fatal("expected command to be admitted")
			}
			if pace.CandidateAllowed(np, 0) {
				t.Fatal("expected admission to be blocked immediately after charge")
			}

			testClock.Step(tc.stillBlockedAfter)
			if pace.CandidateAllowed(np, 0) {
				t.Fatalf("expected admission to remain blocked after %s", tc.stillBlockedAfter)
			}
			testClock.Step(tc.allowedAfter - tc.stillBlockedAfter)
			if !pace.CandidateAllowed(np, 0) {
				t.Fatalf("expected admission after %s elapsed", tc.allowedAfter)
			}
		})
	}
}

func TestCandidateAllowedUnconfigured(t *testing.T) {
	cases := []struct {
		name string
		np   *v1.NodePool
	}{
		{name: "unset", np: &v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "default"}}},
		{name: "invalid rate fails open", np: paceTestNodePool("0", "1")},
		{name: "scaled rate missing percent sign", np: paceTestNodePool("0.4:1:2", "1")},
		{name: "scaled rate with two parts", np: paceTestNodePool("0.4:1%", "1")},
		{name: "scaled rate with four parts", np: paceTestNodePool("0.4:1%:2:3", "1")},
		{name: "scaled rate with zero part", np: paceTestNodePool("0:1%:2", "1")},
		{name: "scaled rate with negative part", np: paceTestNodePool("0.4:-1%:2", "1")},
		{name: "scaled rate with non-finite part", np: paceTestNodePool("0.4:1%:Inf", "1")},
		{name: "scaled rate with lower above upper", np: paceTestNodePool("2:1%:0.4", "1")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pace := NewDisruptionPacing(clocktesting.NewFakeClock(time.Now()))
			if !pace.CandidateAllowed(tc.np, 100) {
				t.Fatal("expected unconfigured pace to ignore batch cap and allow candidates")
			}
			if !completePacingCommand(pace, paceCommandWithPods(tc.np, 1)) {
				t.Fatal("expected unconfigured command to be admitted")
			}
			if !pace.CandidateAllowed(tc.np, 100) {
				t.Fatal("expected charge to be a no-op for unconfigured pace")
			}
		})
	}
}

func TestCandidateAllowedNilPace(t *testing.T) {
	var pace *DisruptionPacing
	if !pace.CandidateAllowed(paceTestNodePool("0", "1"), 100) {
		t.Fatal("expected nil pace to disable planning-time checks")
	}
}

func TestBatchCompletionSkipsEmptyCandidates(t *testing.T) {
	testClock := clocktesting.NewFakeClock(time.Now())
	pace := NewDisruptionPacing(testClock)
	np := paceTestNodePool("1", "")

	if !completePacingCommand(pace, paceCommand(np)) {
		t.Fatal("expected empty-only command to be admitted")
	}
	if !pace.CandidateAllowed(np, 0) {
		t.Fatal("expected empty-only charge to be a no-op")
	}

	if !completePacingCommand(pace, paceCommandWithPods(np, 1)) {
		t.Fatal("expected non-empty command to be admitted")
	}
	if pace.CandidateAllowed(np, 0) {
		t.Fatal("expected admission to be blocked after charging non-empty candidate")
	}
	testClock.Step(61 * time.Second)
	if !pace.CandidateAllowed(np, 0) {
		t.Fatal("expected admission after cooldown from non-empty charge")
	}

	if !completePacingCommand(pace, &Command{Candidates: []*Candidate{
		{NodePool: np},
		{NodePool: np, reschedulablePods: []*corev1.Pod{{}}},
	}}) {
		t.Fatal("expected mixed command to be admitted")
	}
	if pace.CandidateAllowed(np, 0) {
		t.Fatal("expected mixed command to charge only the non-empty candidate")
	}
	testClock.Step(61 * time.Second)
	if !pace.CandidateAllowed(np, 0) {
		t.Fatal("expected admission after cooldown from mixed charge")
	}
}

func TestDriftSkipsSimulationWhenAllCandidatesArePaced(t *testing.T) {
	clk := clocktesting.NewFakeClock(time.Now())
	pace := NewDisruptionPacing(clk)
	np := paceTestNodePool("1", "")
	if !completePacingCommand(pace, paceCommandWithPods(np, 1)) {
		t.Fatal("expected command to be admitted")
	}

	// Nil simulation dependencies make this fail if ComputeCommands prepares a simulator.
	drift := NewDrift(nil, nil, nil, nil, clk, pace)
	commands, err := drift.ComputeCommands(context.Background(), map[string]int{np.Name: 1}, &Candidate{
		NodePool:          np,
		reschedulablePods: []*corev1.Pod{{}},
	})
	if err != nil {
		t.Fatalf("ComputeCommands() error = %v, want nil", err)
	}
	if len(commands) != 0 {
		t.Fatalf("ComputeCommands() returned %d commands, want none", len(commands))
	}
}
