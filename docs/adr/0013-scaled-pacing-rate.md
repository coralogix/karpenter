# Scaled pacing rate

Status: accepted

Disruption pacing limits how often non-empty disruptions start in a NodePool or pacing group, so workloads have time to settle between disruptions. Percentage disruption budgets can't do that, because they limit only how many nodes are disrupting at once. We want one pacing configuration that works for clusters of very different sizes, so `karpenter.coralogix.net/disruption-pacing-per-minute` also accepts a scaled pacing rate, `lower:pct%:upper`. The rate is `clamp(pct/100 × N, lower, upper)` nodes per minute, where N is the node count of the pool, or the sum over a pacing group's members. A plain number keeps its fixed-rate meaning.

The decisions a later reader would question:

- **One annotation with its own grammar.** [ADR-0011](0011-reclamation-by-capacity-decay.md) rejected a custom grammar for capacity decay in favour of separate plain annotations. Here the three values only make sense together, and a pool needs either a fixed or a scaled rate, never both. One value lets a pool switch modes with one edit, needs no precedence rules between annotations, and lets the group consistency check keep comparing one parsed setting per member. All three parts are required, with no defaults or shorthand. Anything malformed is an invalid rate under the existing rules.
- **N is the budget node count.** N uses the count percentage budgets use: managed, initialized, not terminating, including standby nodes and nodes already being disrupted. "Percent of the pool" then means the same thing in budgets and in pacing, at the cost of a higher rate while a pool holds a lot of standby capacity. The upper bound limits that.
- **The rate is fixed when charged.** The rate is computed only when a pass's successful starts are charged, from the node count at that moment. An existing deadline is never recalculated when N changes, just as configuration changes don't move one today. Admission compares only against the deadline, so it doesn't change. The pace slows as consolidation shrinks a pool, down to the lower bound.
- **The reported rate is the next charge's rate.** Since the rate isn't fixed until a charge, the `karpenter_voluntary_disruption_pacing_rate_per_minute{scope}` gauge reports, on every disruption loop pass, the rate a charge would use at that moment, from the same N. Next to `karpenter_voluntary_disruption_pacing_charged_nodes_total{scope}`, which counts the same candidates that move the deadline, it shows whether pacing is the limit. Both are labelled by pacing scope, so a group is reported once.
- **Fixed and scaled members conflict.** Group members must still have identical parsed settings, so a fixed rate next to a scaled one blocks the group.
- **Older fork images.** An image from before this decision reads a scaled value as an invalid rate: an ungrouped pool goes unpaced and a group is blocked. We deploy the image and the configuration together and do nothing about it. Upstream Karpenter still ignores the annotation.

## Considered Options

- **Percentage disruption budgets alone.** Rejected because they limit concurrency, not the time between disruption starts.
- **Separate annotations for the percentage and the bounds.** Rejected because they need precedence rules alongside the fixed rate. Their only gain would be that older fork images fall back to the fixed rate, which we don't need.
- **Counting only active (non-standby) nodes.** Rejected because it makes pacing depend on score-based consolidation state and departs from the budget count.
- **Scaling the batch cap as well.** Rejected because a fixed cap of 1 still reaches the upper bound with one start per pass.
