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

package options

import (
	"context"
	"fmt"

	"sigs.k8s.io/karpenter/pkg/utils/env"
)

func init() {
	Injectables = append(Injectables, &CoralogixOptions{})
}

type coralogixOptionsKey struct{}

// CoralogixOptions are the fork's controller options. They are kept apart from core's Options, so upstream changes to
// core's option file merge cleanly.
type CoralogixOptions struct {
	// ScoreBasedConsolidationReferenceInstanceType names the instance type whose on-demand price per vCPUe converts a
	// move's bill saving into vCPUe. Empty means unset.
	ScoreBasedConsolidationReferenceInstanceType string
}

func (o *CoralogixOptions) AddFlags(fs *FlagSet) {
	fs.StringVar(&o.ScoreBasedConsolidationReferenceInstanceType, "score-based-consolidation-reference-instance-type", env.WithDefaultString("SCORE_BASED_CONSOLIDATION_REFERENCE_INSTANCE_TYPE", ""), "The instance type whose cheapest on-demand price per vCPUe (1 vCPU or 8 GiB) converts a score-based consolidation move's bill saving into capacity, such as c7g.12xlarge. Without it, score-based consolidation makes no move.")
}

func (o *CoralogixOptions) Parse(fs *FlagSet, args ...string) error {
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("parsing flags, %w", err)
	}
	return nil
}

func (o *CoralogixOptions) ToContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, coralogixOptionsKey{}, o)
}

// CoralogixFromContext returns the fork's options, or unset options when the context has none.
func CoralogixFromContext(ctx context.Context) *CoralogixOptions {
	if o, ok := ctx.Value(coralogixOptionsKey{}).(*CoralogixOptions); ok {
		return o
	}
	return &CoralogixOptions{}
}
