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
	"fmt"
	"math"
	"strconv"
	"time"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/events"
)

const (
	invalidDefragmentationScoreWeight = "InvalidDefragmentationScoreWeight"
	defaultDefragmentationScoreWeight = 0.4
)

// readDurationAnnotation returns the annotation's duration, or nil when the annotation is absent or invalid. An invalid
// value raises an event naming fallbackDescription as what is used instead.
func readDurationAnnotation(np *v1.NodePool, recorder events.Recorder, key, reason, fallbackDescription string) *time.Duration {
	raw, ok := np.Annotations[key]
	if !ok {
		return nil
	}
	duration, err := time.ParseDuration(raw)
	if err != nil || duration < 0 {
		recorder.Publish(disruptionevents.InvalidDuration(np, key, raw, fallbackDescription, reason))
		return nil
	}
	return &duration
}

func readDefragmentationScoreWeight(np *v1.NodePool, recorder events.Recorder) float64 {
	raw, ok := np.Annotations[v1.DefragmentationScoreWeightAnnotationKey]
	if !ok {
		return defaultDefragmentationScoreWeight
	}
	weight, err := parseNonNegativeFloat(raw)
	if err != nil {
		recorder.Publish(disruptionevents.InvalidNumber(np, v1.DefragmentationScoreWeightAnnotationKey, raw, fmt.Sprintf("%g", defaultDefragmentationScoreWeight), invalidDefragmentationScoreWeight))
		return defaultDefragmentationScoreWeight
	}
	return weight
}

func parseNonNegativeFloat(raw string) (float64, error) {
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
		return 0, fmt.Errorf("value must be finite and not negative")
	}
	return value, nil
}

func parsePositiveFloat(raw string) (float64, error) {
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value <= 0 {
		return 0, fmt.Errorf("rate must be finite and positive")
	}
	return value, nil
}
