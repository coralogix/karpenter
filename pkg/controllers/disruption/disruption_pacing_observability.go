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
	opmetrics "github.com/awslabs/operatorpkg/metrics"
	"github.com/prometheus/client_golang/prometheus"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"sigs.k8s.io/karpenter/pkg/metrics"
)

const pacingScopeLabel = "scope"

var (
	pacingScope = opmetrics.Label{
		Name: pacingScopeLabel,
		Help: "The pacing scope: `pool/<nodepool>` for a NodePool paced on its own, or `group/<group>` for a pacing group.",
	}
	DisruptionPacingRatePerMinute = opmetrics.NewPrometheusGauge(
		crmetrics.Registry,
		prometheus.GaugeOpts{
			Namespace: metrics.Namespace,
			Subsystem: voluntaryDisruptionSubsystem,
			Name:      "pacing_rate_per_minute",
			Help:      "The non-empty disruption pacing rate in effect, in nodes per minute, for a scaled pacing rate resolved from the current node count. Labeled by pacing scope.",
		},
		[]opmetrics.Label{pacingScope},
		opmetrics.Alpha,
	)
	DisruptionPacingChargedNodesTotal = opmetrics.NewPrometheusCounter(
		crmetrics.Registry,
		prometheus.CounterOpts{
			Namespace: metrics.Namespace,
			Subsystem: voluntaryDisruptionSubsystem,
			Name:      "pacing_charged_nodes_total",
			Help:      "The number of non-empty disruption candidates charged against a pacing scope when their commands started. Labeled by pacing scope.",
		},
		[]opmetrics.Label{pacingScope},
		opmetrics.Alpha,
	)
	pacingRateMetricStore = metrics.NewStore()
)

// recordRates sets the rate gauge of every scope with a configured, unblocked rate, at the rate the next charge would
// use, and removes the series of other scopes. nodeCounts is measured as for ChargePass.
func (p *DisruptionPacing) recordRates(nodeCounts map[string]int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	scopeNodes := p.scopeNodeCountsLocked(nodeCounts)
	rateMetricsByScope := map[string][]*metrics.StoreMetric{}
	for _, policy := range p.policies {
		if policy.config.configured && !policy.config.blocked {
			rateMetricsByScope[policy.scope] = []*metrics.StoreMetric{{
				GaugeMetric: DisruptionPacingRatePerMinute,
				Value:       policy.config.rate.rateFor(scopeNodes[policy.scope]),
				Labels:      map[string]string{pacingScopeLabel: policy.scope},
			}}
		}
	}
	pacingRateMetricStore.ReplaceAll(rateMetricsByScope)
}
