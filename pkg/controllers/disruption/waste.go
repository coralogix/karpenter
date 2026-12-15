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
	"math"

	opmetrics "github.com/awslabs/operatorpkg/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/samber/lo"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/utils/standby"
)

// memoryGiBPerVCPUe makes CPU and memory one unit, the vCPUe: 1 vCPU or 8 GiB.
const memoryGiBPerVCPUe = 8

var (
	NodePoolConsolidationWaste = opmetrics.NewPrometheusGauge(
		crmetrics.Registry,
		prometheus.GaugeOpts{
			Namespace: metrics.Namespace,
			Subsystem: metrics.NodePoolSubsystem,
			Name:      "consolidation_waste_vcpue",
			Help:      "The idle capacity better packing could free, in vCPUe (1 vCPU or 8 GiB), on the nodes of a score-based NodePool that run pods. Labeled by NodePool.",
		},
		[]opmetrics.Label{metrics.NodePool},
		opmetrics.Alpha,
	)
	wasteMetricStore = metrics.NewStore()
)

// recordNodePoolWaste sets the waste gauge of every score-based NodePool, and removes the series of NodePools that no
// longer use score-based consolidation or were deleted.
func (c *Controller) recordNodePoolWaste(nodePools []*v1.NodePool) {
	waste := measureNodePoolWaste(c.cluster.DeepCopyNodes(), lo.SliceToMap(nodePools, func(np *v1.NodePool) (string, *v1.NodePool) { return np.Name, np }))
	wasteMetricStore.ReplaceAll(lo.MapValues(waste, func(w nodePoolWaste, pool string) []*metrics.StoreMetric {
		return []*metrics.StoreMetric{{GaugeMetric: NodePoolConsolidationWaste, Value: w.vcpue(), Labels: map[string]string{metrics.NodePoolLabel: pool}}}
	}))
}

// nodePoolWaste sums the allocatable and idle CPU and memory of a NodePool's nodes that run pods.
type nodePoolWaste struct {
	allocatableCores     float64
	allocatableMemoryGiB float64
	idleCores            float64
	idleMemoryGiB        float64
}

// measureNodePoolWaste returns the waste of each score-based NodePool over its nodes that run pods. Requests include
// DaemonSet pods. Empty, standby, deleting and uninitialized nodes don't count.
func measureNodePoolWaste(nodes state.StateNodes, nodePools map[string]*v1.NodePool) map[string]nodePoolWaste {
	waste := map[string]nodePoolWaste{}
	for name, np := range nodePools {
		if NodePoolUsesScoreBasedConsolidation(np) {
			waste[name] = nodePoolWaste{}
		}
	}
	for _, n := range nodes {
		pool := n.Labels()[v1.NodePoolLabelKey]
		w, ok := waste[pool]
		if !ok || !n.Managed() || !n.Initialized() || n.MarkedForDeletion() || standby.HasStandbyTaint(n.Node) {
			continue
		}
		requests := n.PodRequests()
		daemonSetRequests := n.DaemonSetRequests()
		// An empty node, one that runs only DaemonSet pods, is not waste. Request lists count pods, so equal counts mean
		// the node is empty.
		if requests.Pods().Cmp(*daemonSetRequests.Pods()) <= 0 {
			continue
		}
		allocatable := n.Allocatable()
		w.allocatableCores += cpuCores(allocatable)
		w.allocatableMemoryGiB += memoryGiB(allocatable)
		w.idleCores += math.Max(0, cpuCores(allocatable)-cpuCores(requests))
		w.idleMemoryGiB += math.Max(0, memoryGiB(allocatable)-memoryGiB(requests))
		waste[pool] = w
	}
	return waste
}

// vcpue is the idle capacity better packing could free (ADR-0016). A node can be removed only when both its CPU and its
// memory fit elsewhere, so the resource with the smaller idle share limits it.
func (w nodePoolWaste) vcpue() float64 {
	capacity := w.allocatableCores + w.allocatableMemoryGiB/memoryGiBPerVCPUe
	return capacity * math.Min(idleShare(w.idleCores, w.allocatableCores), idleShare(w.idleMemoryGiB, w.allocatableMemoryGiB))
}

// idleShare treats a resource the nodes have none of as fully idle, so it doesn't limit the other. A NodePool with no
// counted nodes has neither, and its waste is 0.
func idleShare(idle, allocatable float64) float64 {
	if allocatable == 0 {
		return 1
	}
	return idle / allocatable
}
