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
	"errors"
	"fmt"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/scheduling"
)

type instanceTypesByNodePoolAndName map[string]map[string]*cloudprovider.InstanceType

// lookUpReferencePrice returns the reference instance type's cheapest on-demand price, among the instance types offered to
// score-based NodePools, divided by its capacity in vCPUe.
func lookUpReferencePrice(name string, nodePools map[string]*v1.NodePool, instanceTypes instanceTypesByNodePoolAndName) (float64, error) {
	if name == "" {
		return 0, errors.New("the reference instance type is not set")
	}
	onDemand := scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeOnDemand})
	var price, capacity float64
	for pool, types := range instanceTypes {
		it, ok := types[name]
		if !ok || !NodePoolUsesScoreBasedConsolidation(nodePools[pool]) {
			continue
		}
		if offerings := it.Offerings.Compatible(onDemand); len(offerings) > 0 && (price == 0 || offerings.Cheapest().Price < price) {
			price = offerings.Cheapest().Price
			capacity = capacityVCPUe(it.Capacity)
		}
	}
	if price <= 0 || capacity <= 0 {
		return 0, fmt.Errorf("the reference instance type %q has no on-demand price among the instance types of score-based NodePools", name)
	}
	return price / capacity, nil
}
