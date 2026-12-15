# Observability of score-based consolidation

Status: accepted

The per-decision log is the record of why score-based consolidation acted or did not. Each pass in which a search ran writes exactly one Info log. If a move was chosen, the log carries everything needed to recompute its value by hand (ADR-0015):
- the move's kind and sources;
- the new node and any reactivated standby nodes;
- the savings (from the rescored simulation when a move is chosen);
- the gain with its parts (capacity freed, capacity brought into use, bill saving in $/h and in vCPUe), the eviction cost and the score;
- search counts and duration, including pairs simulated (`pairsEvaluated`);
- the chosen move's rank by search score, its search and rescored scores, and how many kept moves validation rejected, by reason (`validationFailures`); a batch move ranks as the move it grew from, with that move's search score, and adds the joint simulations of batch growth;
- up to three alternatives, each with its validation result and error.

A pass that fails with an error writes no decision log, because the controller reports the error. If nothing was chosen, the log gives one reason with the search counts, and up to three kept moves that validation rejected (`rejectedMoves`), each with its validation error. The reason is `no_gain_move` when no move had positive gain, and `no_reference_price` when the pass had candidates but no reference price to value them with. When `Underutilized` budgets or pacing removed a candidate before the search, and the search ended without error, timeout or kept move, the reason is `blocked_by_budget`, or `held_by_pacing` if no budget removed one: the move may have been among the removed candidates, while errors, validation rejections and timeouts are more direct causes. The log counts the removed candidates (`budgetBlockedCandidates`, `pacingHeldCandidates`) and lists blocked pools in `budgetBlockedNodePools` (no remaining `Underutilized` disruption budget) and `pacingBlockedNodePools` (pool-scoped pacing: invalid configuration or rate cooldown). Per-pass batch caps and whole-command pacing admission are not reflected in those lists. A pass skipped because nothing changed since the last empty result logs nothing, so an idle cluster stays quiet. Logs carry no pod names. Score-based consolidation does not receive empty-node candidates; empty capacity uses standby marking and reclamation.

Events describe only decisions that were made. Upstream simulation emits `ConsolidationCandidate` for every move it simulates, so score-based consolidation suppresses those during the search. It emits `ConsolidationCandidate` for the chosen move's sources only, and `ConsolidationRejected` for each kept move that failed validation. Upstream `Unconsolidatable` events are unchanged. A deduplicated `DisruptionBlocked` event on the NodePool covers the two cases upstream leaves silent: an `Underutilized` budget used up by disruptions already in progress, and pacing holding back all of a pool's candidates.

Metrics reuse upstream disruption metrics with `consolidation_type="score-based"`. `consolidation_timeouts_total` counts every search the deadline cut short, not only searches that found nothing. Evacuation requests its own evictions (ADR-0005) but counts them in termination's `karpenter_pods_eviction_requests_total{code}` and `karpenter_pods_drained_total{reason}`, the same way termination does, so pod disruption panels include evacuations without new pod eviction metrics. `karpenter_pods_disruption_initiated_total` keeps its upstream meaning of pods on deleted NodeClaims. The fork adds:
- `karpenter_voluntary_disruption_score_based_move_evaluations_total{result}`, for what the search rejects; `no_op` means nothing to do, needs more than one new node, such as a pair on two new nodes, or needs a new node it cannot price;
- `karpenter_voluntary_disruption_score_based_moves_selected_total{kind}`, for whether batch and pair moves are used;
- `karpenter_nodeclaims_evacuated_total{nodepool, capacity_type}`, because evacuations delete nothing and so never appear in `nodeclaims_disrupted_total`;
- `karpenter_voluntary_disruption_evacuation_duration_seconds{outcome}`;
- `karpenter_nodes_standby_reactivated_total{nodepool, source}`, where the caller that clears standby supplies `source`, so nothing is stored on the node (ADR-0001);
- `karpenter_nodes_standby_duration_seconds{nodepool, outcome}`, observed once when a node leaves standby: when it is reactivated, when standby is repaired, or when a reclamation command succeeds, measured up to when that command started. A failed reclamation records nothing, so a node it leaves on standby is not recorded twice. Nodes deleted by other methods are not recorded;
- `karpenter_nodepools_standby_nodes{nodepool}`;
- `karpenter_nodepools_standby_allocatable{nodepool, resource_type}`, the allocatable CPU and memory of those same standby nodes, so utilisation queries can leave standby capacity out. Only `cpu` and `memory` are exported, because no panel needs other resources;
- `karpenter_nodepools_consolidation_waste_vcpue{nodepool}`, the waste of each score-based NodePool, set every pass (ADR-0016).

Tracing has one span per disruption controller pass, with a child span for each method and its outcome. The score-based method's span contains the search phases, the validation wait, validation, and batch growth.

## Considered Options

The earlier implementation emitted much more. The following were dropped deliberately:
- score values as metrics, which belong in the log;
- separate counters for evacuation commands, standby marking, and reclamation, which the duration histogram, the gauge, and `nodeclaims_disrupted_total{reason="empty"}` already cover;
- a gauge of empty nodes with a state label;
- a disruption loop iteration counter;
- a separate search-complete log;
- spans for short phases, whose counts are in the log;
- an extra "no positive savings" event, which upstream's "can't replace with a cheaper node" already covers.
