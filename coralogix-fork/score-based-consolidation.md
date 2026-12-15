# Score-based consolidation

This fork adds an alternate consolidation disruption method for NodePools that opt in via annotation.
It simulates single-node moves, merges pairs of nodes onto one new node when no single-node move helps, grows batch moves that empty several nodes at once, and ranks moves by how much they improve the cluster per unit of memory they evict.
Empty nodes are not deleted right away; they go on **standby** and are reclaimed later.

## NodePool configuration

```yaml
apiVersion: karpenter.sh/v1
kind: NodePool
metadata:
  name: example
  annotations:
    karpenter.coralogix.net/score-based-consolidation: ""
spec:
  disruption:
    consolidationPolicy: WhenEmptyOrUnderutilized
    consolidateAfter: 0s
```

| Annotation | Meaning |
|------------|---------|
| `karpenter.coralogix.net/score-based-consolidation` | Opts the NodePool in (presence is enough; value is ignored). |
| `karpenter.coralogix.net/consolidation-allowance-from-idle-capacity` | The share of the NodePool's waste its allowance grows by per minute, as a percentage such as `0.15%`. Default **0.15%**. An invalid value, such as one without `%` or not positive, uses the default and raises a Warning event on the NodePool. Set per NodePool, also within a pacing group. See [consolidation allowance](#consolidation-allowance). |
| `karpenter.coralogix.net/consolidation-allowance-from-missed-saving` | The share of the NodePool's missed saving its allowance grows by per minute, as a percentage such as `1.5%`. Default **1.5%**. Invalid values are handled as for `consolidation-allowance-from-idle-capacity`. Set per NodePool, also within a pacing group. See [consolidation allowance](#consolidation-allowance). |
| `karpenter.coralogix.net/defragmentation-score-weight` | How much the NodePool's capacity counts in a move's [defragmentation term](#score), as a plain number such as `0.1`. Default **0.4**. `0` is valid: the NodePool's capacity then counts for nothing. An invalid value, such as a negative number or a percentage, uses the default and raises a Warning event on the NodePool. |
| `karpenter.coralogix.net/reclamation-delay` | How long a node stays on standby before it may be deleted, with or without capacity decay. Default **15s**. |
| `karpenter.coralogix.net/new-pod-protection` | How long after a pod is scheduled onto a node that node may not be evacuated. Default **0s**, no protection; an invalid value also means no protection and raises an event on the NodePool. See [new-pod protection](#new-pod-protection). |
| `karpenter.coralogix.net/evacuation-timeout` | How long an evacuation may run before it is abandoned. Default **5m**. A move with a new node whose sources span NodePools uses the longest; a move without a new node gives each source its own NodePool's timeout. |
| `karpenter.coralogix.net/reclamation-capacity-decay-half-life` | Turns on [capacity decay](#capacity-decay). How long the kept capacity takes to lose half its excess over active capacity. No default: without a valid value the pool reclaims every standby node after `reclamation-delay`. |
| `karpenter.coralogix.net/reclamation-capacity-decay-insufficient-capacity-half-life` | The half-life while the pool's own NodeClaims have failed to launch for insufficient capacity within the insufficient-capacity window. Defaults to `reclamation-capacity-decay-half-life`. |
| `karpenter.coralogix.net/reclamation-capacity-decay-insufficient-capacity-window` | How long after the pool's last insufficient-capacity launch failure the insufficient-capacity half-life applies. Default **1h**. |
| `karpenter.coralogix.net/reclamation-capacity-decay-pools` | Comma-separated NodePool names whose active capacity counts toward this pool's kept capacity, such as an on-demand fallback pool. Ignored without a valid half-life. |

The durations are Go durations.
`0s` is taken literally; empty, malformed, or negative values fall back to the default and raise a Warning event on the NodePool.
An invalid half-life turns capacity decay off, and an invalid insufficient-capacity half-life falls back to the normal half-life.

Optional [disruption pacing](disruption-pacing.md) annotations apply as well.

`karpenter.coralogix.net/utilization-weight` no longer has any effect. A NodePool that still sets it raises no event.

## Controller configuration

| Flag | Environment variable | Meaning |
|------|----------------------|---------|
| `--score-based-consolidation-reference-instance-type` | `SCORE_BASED_CONSOLIDATION_REFERENCE_INSTANCE_TYPE` | The [reference instance type](#score), such as `c7g.12xlarge`. No default. |

The reference instance type is set once for the cluster, so moves in every NodePool are valued the same way.
Its price is its cheapest on-demand offering among the instance types the cloud provider offers to score-based NodePools.
If it is unset or has no on-demand price there, score-based consolidation makes no move: each pass that has candidates logs an error and reports reason `no_reference_price`.
Other disruption methods are not affected.

## How it works

Annotated NodePools are handled by the score-based method instead of standard emptiness, single-node and multi-node consolidation.
Drift is unchanged and still uses the standard drift methods and `Drifted` budgets.

The fork limits single-node consolidation of other NodePools to one minute per search (upstream: three), because it runs in the same disruption loop and delays the score-based method while it runs.

### Standby and reclamation

Empty nodes are tainted `karpenter.coralogix.net/standby:NoSchedule` and annotated with the time they entered standby, rather than deleted.
Marking a node that is already on standby, such as an evacuation source that emptied earlier, keeps that time.
Standby requires `spec.disruption.consolidateAfter` to be set.
Karpenter manages these marks; do not set them in manifests.
Marking evicts nothing and uses no disruption budget.
A node running a static pod is never marked, and a node with terminating pods is marked once they are gone.

**Reclamation** deletes a node that is still empty and has been on standby for `reclamation-delay`.
On a pool with capacity decay, it deletes only such nodes beyond the pool's kept capacity.
The delay gives the scheduler time to see the standby taint, so a node is not deleted while a pod is being scheduled onto it.
It uses the `Empty` reason and budgets and is not paced.

Standby marking and reclamation run in their own loop, apart from the disruption loop, so score-based consolidation does not delay them.
The loop runs a pass every second, and the next pass at once after it starts a command; a command that fails is retried on the next pass.
Each pass also repairs standby marks, such as clearing standby from a node that gained a pod.
Both loops compute disruption budgets from their own view of the cluster, so a pool can briefly exceed a budget by the nodes the other loop started in the meantime.

#### Capacity decay

```yaml
metadata:
  annotations:
    karpenter.coralogix.net/reclamation-capacity-decay-half-life: "2m"
    karpenter.coralogix.net/reclamation-capacity-decay-insufficient-capacity-half-life: "10m"
    karpenter.coralogix.net/reclamation-capacity-decay-pools: "ondemand-fallback-node-pool"
```

On every standby loop pass, about once a second, a pool with capacity decay measures its **active capacity**: the allocatable CPU of initialized nodes that are neither standby nor being deleted, in the pool itself and in the pools it lists.
Its **kept capacity** rises at once to any higher active capacity.
Otherwise it falls toward the current active capacity, and the excess halves every half-life.

The pool may keep standby nodes up to its kept capacity minus its own active capacity.
Standby nodes that reclamation may not delete, such as nodes with `karpenter.sh/do-not-disrupt`, nominated nodes, nodes with buffer pods or nodes on standby for less than `reclamation-delay`, use up this allowance first.
Then the newest standby nodes are kept while the remaining allowance covers at least half of each node's cores.
The others are reclaimed, oldest first, within the `Empty` budget.
A lone freed node therefore stays on standby for about one half-life, and never less than `reclamation-delay`.

The insufficient-capacity half-life applies while the pool's own NodeClaims have failed to launch for insufficient capacity within the insufficient-capacity window (default 1h); failures in listed pools do not count.
Core sees only launches that fail as a whole, not instance types the provider refuses within a launch that succeeds.

Both the kept capacity and the failure record are in memory.
After a restart, the kept capacity starts at the larger of the active capacity and the pool's own active and standby capacity, so a restart can only delay reclamation, and the normal half-life applies until the next failure.

Capacity decay applies only to the pool that sets the half-life. Listed pools keep their own reclamation.

### Reactivation

A standby node counts as existing capacity for provisioning and disruption.
If a scheduling result places pods on it, Karpenter clears the standby marks so the pods can bind, instead of launching a new node.
Scheduling tries active nodes before standby nodes, and standby nodes cheapest first, so a pod reactivates a standby node only when no active node fits it, and then the cheapest standby node that fits.
Upstream orders existing nodes by name; this fork keeps that order among active nodes and among standby nodes of the same price.

### Evacuation

On `WhenEmptyOrUnderutilized` pools, the method picks a move, as [consolidation allowance](#consolidation-allowance) describes, and evacuates its source nodes: they are tainted, their workloads are evicted (respecting PodDisruptionBudgets, after any replacement is ready), and each is left on standby with its NodeClaim intact until it is reactivated or reclaimed.
Evacuation uses `Underutilized` budgets and pacing, which counts one node per source.
A move without a new node runs as one command per source, so each source ends on its own: as soon as it is empty it goes on standby, stops counting against its NodePool's budget, and can be reactivated or reclaimed.
If it is not empty within its own NodePool's `evacuation-timeout`, counted from the start of the move, its evacuation is abandoned and it takes pods again.
A move with a new node is one command: its sources drain at the same time once the new node is ready, and each goes on standby as soon as it is empty.
If they are not all empty within `evacuation-timeout`, the command is abandoned: sources already on standby stay there, and the rest take pods again.
The abandonment is logged as `failed terminating nodes while executing a disruption command` with the timeout and what each unfinished source's last pass reported: normally its node and the pods it was waiting on (system-critical pods are listed only once ordinary pods are gone), otherwise the error that stopped that pass.

Moves needing more than one new node are rejected.

When no single-node move has positive gain, and the search's 15-second deadline has not passed, the method tries **pair moves**: two source nodes whose pods fit together on at most one new node, such as two half-full nodes that cannot move anywhere cheaper alone.
A pair is tried only if it fits each source pool's `Underutilized` budget and [disruption pacing](disruption-pacing.md).
When more than 256 pairs qualify, 256 are sampled, favouring nodes with low CPU or memory use, whichever of the two is more used, so each pass tries a different sample.
Half of the 256 go to pairs from one NodePool, because pods already running on a pool are likelier to fit on one replacement together than pods split across pools for a reason; when either kind has fewer pairs than its half, the other kind gets the rest.
A pair moves like any other move: any new node launches first, then both sources drain and go on standby.

After the 15-second validation delay, the method re-simulates the best move of each NodePool on a fresh view of the cluster.
If a NodePool's best move fails, the NodePool has no move in that pass and is searched again in the next one.
Batch moves can still add other nodes of the NodePool, as described there.
Which of them runs depends on the NodePools' [allowances](#consolidation-allowance) and on batch moves, described there.

#### New-pod protection

A node is not evacuated while any of its pods was scheduled onto it less than `new-pod-protection` ago.
This keeps a pod that has just started from being evicted, and stops pods displaced by one move from being moved again right away, which could otherwise repeat as a loop.
A pod's arrival is the time of its `PodScheduled` condition, or its creation time if it has none.
DaemonSet and static pods don't count.
Pods leaving a node never protect it: a node that is emptying is becoming a better candidate.
The check runs before the search and again after the validation delay, so a pod that arrives on a source during the delay cancels the move.
It applies only to evacuation; standby marking, reclamation and other disruption methods are not affected.
It replaces what `consolidateAfter` was used for on these NodePools, which can set `consolidateAfter: 0s`.
While any candidate is protected, the cluster is not treated as consolidated, because protection ends without a cluster change.

#### Decision log

Each searched pass logs its decision, including why no move was chosen and how the chosen move's score was computed.

- `validationFailures` counts kept moves rejected by validation, by reason.
- `alternatives` (or `rejectedMoves` when none was chosen) shows up to three kept moves besides the chosen one, each with its validation result and the validation error, such as which source node is no longer a candidate.
- `candidatesBlockedByDisruptionBudget`, `candidatesBlockedByDisruptionPacing` and `candidatesBlockedByNewPodProtection` count the candidates that `Underutilized` budgets, pacing and new-pod protection removed before the search.
- `nodePools` shows, for each score-based NodePool:
  - its [waste](#waste) (`wasteVCPUe`) and its [missed saving](#consolidation-allowance) (`missedSavingVCPUe`), the bill saving of its best move, never below 0 and never above that move's gain; the logged move still shows its whole `gainVCPUe` and `savingsVCPUe`;
  - the idle CPU and idle memory its waste is measured from, summed over its nodes, in vCPUe: `idleCPUVCPUe` (idle cores) and `idleMemoryVCPUe` (idle GiB ÷ 8). Waste counts only the scarcer of the two, so these show how much idle capacity of the other resource it leaves out;
  - the allowance it earns a minute from each, `idleCapacityRateVCPUePerMinute` and `missedSavingRateVCPUePerMinute`, and which of them applies (`rateApplied`: `idle_capacity` or `missed_saving`);
  - its allowance (`allowanceVCPUe`);
  - its [defragmentation score weight](#score) (`defragmentationScoreWeight`);
  - while it waits, how long until it can afford its share of the move it waits for (`wait`).
- `waitingNodePools` lists the NodePools that waited in this pass.
- Each logged move lists its `sources`, its `newNode` and its `reactivatedStandbyNodes`, each with its NodePool, price and unweighted capacity in vCPUe (`capacityVCPUe`).
  `reactivatedStandbyNodes` lists only the standby nodes the move is [charged for](#score).
  Each node's capacity times its NodePool's `defragmentationScoreWeight`, added for sources and subtracted for the others, gives the move's `defragmentationVCPUe`.
- Each logged move's `score` object shows:
  - its `score` and its gain (`gainVCPUe`);
  - the two terms of the gain: the defragmentation term (`defragmentationVCPUe`) and the bill saving (`savingsUSDPerHour`, and `savingsVCPUe` converted);
  - its eviction cost (`evictionCostVCPUe`);
  - the prices behind the saving: `sourcePriceUSDPerHour`, `newNodePriceUSDPerHour`, `standbyPricesUSDPerHour`.

When no move runs, `reason` is the first of these that applies:

1. `no_reference_price`: there is no [reference price](#controller-configuration).
2. `simulation_error`: the search had a simulation error.
3. `waiting_for_allowance`: moves passed validation, but none ran because their NodePools wait for allowance.
4. `all_rejected_by_validation`: validation rejected every kept move.
5. `timed_out`: the search ran out of time.
6. `blocked_by_budget`, `held_by_pacing` or `held_by_new_pod_protection`: budgets, pacing or new-pod protection removed a candidate, checked in that order.
7. `no_candidates`: there were no candidates.
8. `no_gain_move`: no move has positive gain.

### Score

A move is worth making when it leaves the cluster with less capacity holding pods, or with a smaller bill, and it costs the memory contents of the pods it evicts.
Both are measured in **vCPUe**, one unit for CPU and memory: 1 vCPU or 8 GiB of memory.
A node's capacity in vCPUe is its allocatable CPU in cores plus its allocatable memory in GiB divided by 8.

- **Gain**: the move's defragmentation term plus its bill saving.
  - The **defragmentation term** values packing pods onto fewer nodes: the capacity of the nodes the move empties, minus the capacity of any new node and of the standby nodes the move is charged for, described below.
    Each node's capacity counts at its own NodePool's **defragmentation score weight**, set with `defragmentation-score-weight`; a new node uses the weight of the NodePool it would launch in.
    The new node's capacity is that of the instance type its price was estimated from.
  - The **bill saving** is the source nodes' hourly prices minus the estimated price of any new node and of the standby nodes the move is charged for, described below.
    It is converted into vCPUe at the reference instance type's on-demand price per vCPUe, set with the [controller option](#controller-configuration).

  As a formula, gain = Σ weight × capacity of emptied nodes − Σ weight × capacity of nodes brought into use + bill saving ÷ reference price.

  A move is charged only for the standby nodes it reactivates beyond those that pending pods would reactivate anyway.
  Every simulation of a move also places the pending pods, and pods of nodes being deleted, so during a provisioning burst they land on standby nodes whatever the move does.
  Karpenter simulates with no move, once for the search and once for validation, to find those standby nodes, and charges no move for them.
- **Eviction cost**: the memory requests of the pods the move evicts from its sources, divided by 8 GiB.
  DaemonSet pods are not evicted and don't count.
  A move costs at least 0.125 vCPUe, the cost of 1 GiB, so a move whose pods request no memory still has a finite score.
- **Score**: gain divided by eviction cost.

A move is chosen only if its gain is positive.
Moves are ranked by score in the search and in validation, and a NodePool's best move is its highest-scoring one; the final choice among affordable moves and batches is by gain (see [consolidation allowance](#consolidation-allowance)).

The weight says how much a vCPUe of the NodePool's capacity is worth next to a vCPUe-hour bought at the reference price.
At the default 0.4, a freed node is worth about what spot capacity costs, since pending pods that would otherwise need a new node usually refill it.
A move is charged for capacity it brings into use at the same weight it is credited for emptying it, so moving pods off a node and back again never gains twice.

Karpenter prices reserved capacity at almost nothing, so emptying a reserved node gains only its weighted capacity.
Emptying a nearly idle reserved node into gaps on other nodes has positive gain, while moving a full reserved node's pods onto an empty standby node of the same NodePool gains nothing and never runs.
Removing a paid node gains both its weighted capacity and its price.
A move may raise the bill when its defragmentation term is larger than the extra cost at the reference price.
Freeing a reserved node counts only its weighted capacity, so with a low weight on the reserved NodePool, a move that raises the bill to free a reserved node, such as a reserved node and a spot node merged onto one new larger spot node, usually no longer has positive gain.

For example, with c7g.12xlarge as the reference type (48 vCPU and 96 GiB, about 60 vCPUe, at $1.80/h), a vCPUe costs about $0.03/h.
The reference capacity is what the cloud provider reports for the type, which on AWS is a little below the nominal memory.
Moving an on-demand node of 48 vCPUe, priced $1.44/h, in a NodePool with weight 0.4, onto a reserved standby node of 72 vCPUe in a NodePool with weight 0.1, gains 0.4 × 48 − 0.1 × 72 + 1.44 ÷ 0.03 = 19.2 − 7.2 + 48 = 60 vCPUe.
If its pods request 64 GiB, its eviction cost is 8 and its score 7.5.
At the default weight on the reserved NodePool, the same move gains 19.2 − 28.8 + 48 = 38.4: a third of the standby node stays empty, and that is charged against the move.
A low weight on a reserved NodePool makes occupying its standby nodes cheap, so moving paid nodes onto reserved capacity wins over reshuffling reserved nodes, which saves nothing.

### Waste

A NodePool's **waste** is the idle capacity on its nodes that better packing could free, counted only on nodes that run pods.
Empty and standby nodes don't count, nor do nodes that are being deleted or not yet initialized.
A node counts when it runs at least one pod that no DaemonSet owns.
On such a node, both CPU and memory requests include DaemonSet pods, and each resource counts as zero when requests exceed what the node can allocate.

A node can be removed only when both its CPU and its memory fit elsewhere, so the resource with less idle room limits what consolidation can free.
Waste therefore takes the share of the NodePool's CPU that is idle and the share of its memory that is idle, and counts only the smaller one.
Idle amounts and capacity are summed over the counted nodes before the shares are taken.
Idle memory on a NodePool whose CPU is full, or the reverse, is not waste: no move can recover it.

Waste is measured in [vCPUe](#score).
As a formula, waste = capacity × min(idle cores ÷ allocatable cores, idle memory ÷ allocatable memory), where capacity is the allocatable cores plus the allocatable memory in GiB divided by 8.
For example, a node with 16 cores and 64 GiB (24 vCPUe), whose pods (DaemonSets included) request 14 cores and 24 GiB, has 12.5% of its CPU and 62.5% of its memory idle.
It wastes 12.5% × 24 = 3 vCPUe, not the 2 + 5 = 7 the idle amounts add up to.
A NodePool with no counted nodes wastes 0.

Waste, with the missed saving, sets how fast the NodePool consolidates, below.

### Consolidation allowance

Each NodePool consolidates at a pace set by what it loses by not consolidating: its idle capacity, and the saving its best move would bring.
It waits until what it has lost since its last move pays for its best move, then runs it.
A wasteful NodePool, or one whose best move saves a lot, moves often; a tidy one moves rarely but never stops.

- **Missed saving**: the money the NodePool's best move in this pass would save, or 0 when it has none.
  Every hour the NodePool doesn't make that move, it pays that much more than it needs to.
  It lets a NodePool whose pods fill its nodes, and so has little waste, still make a move that runs those pods cheaper elsewhere.
  Only the bill saving counts, not the defragmentation term of the move's gain: idle capacity already earns allowance through waste.
  A move that saves no money, or raises the bill, has a missed saving of 0.
  A move whose bill saving is larger than its gain, such as a replacement whose new node takes back capacity, counts only its gain.
  As a formula, missed saving = max(0, min(gain, bill saving ÷ reference price)), in vCPUe.
  A move with sources in several NodePools counts its whole bill saving as the missed saving of each NodePool whose best move it is.
- **Allowance**: the eviction cost a NodePool may spend now.
  It grows with the time since its last move, at the larger of two rates:
  - from idle capacity: a share of its current waste, set by `consolidation-allowance-from-idle-capacity`;
  - from missed saving: a share of its current missed saving, set by `consolidation-allowance-from-missed-saving`.

  The larger rate applies, not their sum: when the best move deletes a partly idle paid node, its bill saving already includes the price of the idle capacity the waste counts.
  As a formula, the allowance is minutes since its last move × the larger of idle-capacity share × waste and missed-saving share × missed saving.
  At the default 0.15%, a NodePool wasting 100 vCPUe earns 0.15 vCPUe of allowance a minute from idle capacity, so a move evicting 8 GiB (1 vCPUe) waits about 6 minutes 40 seconds.
  If that move's bill saving is 60 vCPUe, the default 1.5% earns 0.9 vCPUe a minute from missed saving, which applies instead, and the move waits about 1 minute 7 seconds.
- **Its clock** restarts whenever a command with a source in the NodePool starts, and any allowance left over is dropped, so a long quiet period buys one move, not a burst.
  The clock is kept in memory; after a restart every NodePool counts from the first disruption pass, which can only delay a move.
- **Pick first, then wait**: a NodePool's best move is its highest-scoring move in the search, once it passes validation.
  While its allowance doesn't cover that move, the NodePool waits, and doesn't run a cheaper move meanwhile, which would restart its clock and push the best move back.
  A move with sources in several NodePools runs only if none of them is waiting: while one waits for its own best move, the shared move is left out, and the other source NodePools may run other moves meanwhile.
- **Moves across NodePools**: a move with sources in several NodePools runs only when each covers its own share, the eviction cost of its own sources.
  Each share is at least the 0.125 vCPUe minimum, so the shares of a move evicting little memory can add up to more than its eviction cost.
  Each restarts its clock.
- **Searching again**: a waiting NodePool is searched again in each pass and picks its best move afresh, so it never waits for a move that is no longer possible.
  A pass in which moves passed validation but none ran only because their NodePools wait treats the cluster as consolidated, like a pass that finds no move.
  The next search then comes with the next cluster change, or within 5 minutes, which can only delay a move.

**Batch moves** spend the allowance a NodePool has built up.
The highest-scoring affordable move that passed validation and needs no new node, from NodePools that can afford their best move, is grown into a batch: other single-node moves that need no new node, from such NodePools, are added one at a time, best score first.
An addition is kept only if the whole batch still fits on existing or standby nodes, its gain is higher than before, and each source NodePool can still afford its share of the batch's eviction cost.
A NodePool stops contributing at its first addition it can't afford; it doesn't skip to a cheaper one.
A batch never exceeds a source pool's `Underutilized` budget or the [disruption pacing](disruption-pacing.md) per-batch cap, and runs at most 32 joint simulations.
The pass then runs whichever affordable move or batch gains the most.
Leftover allowance is dropped anyway, so the most gain for it is the right measure.

Disruption budgets and [disruption pacing](disruption-pacing.md) still apply on top, as upper limits: `Underutilized` budgets, the pacing rate charged one node per source, and the per-batch cap.

## Events

| Event | On | When |
|-------|----|------|
| `ConsolidationCandidate` | Nodes and NodeClaims | The node is a source of the chosen move, after validation; for a batch or pair move, every source. Moves simulated during the search or batch growth raise no candidate events. |
| `ConsolidationRejected` | Nodes and NodeClaims | The node is a source of a kept move that failed validation. The message gives the reason, such as `scheduling`, `budget`, `pacing` or `no_gain`. |
| `Unconsolidatable` | Nodes and NodeClaims | Unchanged from upstream: simulation found the node cannot be consolidated. |
| `DisruptionBlocked` | NodePool | The pool's `Underutilized` budget is used up by disruptions already in progress, such as running evacuations. A budget that allows no disruptions at all raises upstream's budget event instead. |
| `DisruptionBlocked` | NodePool | [Disruption pacing](disruption-pacing.md) holds back all of the pool's candidates. |

`DisruptionBlocked` events are deduplicated for one minute.

The savings in `ConsolidationCandidate` and `ConsolidationRejected` messages are the move's bill saving as defined above, including the standby nodes the move is charged for.
So are the savings in the `disrupting node(s)` log of a move with a new node.
A move without a new node writes one `disrupting node(s)` line per source instead, each with that source's share of the move's savings in proportion to its price, so the shares add up to the move's savings.
The `disrupting node(s)` log of standby marking shows no savings, since marking removes no node.

## Metrics

Upstream disruption metrics are filled with `consolidation_type="score-based"`:

- `karpenter_voluntary_disruption_decision_evaluation_duration_seconds`: duration of each pass.
- `karpenter_voluntary_disruption_decisions_total`: commands started.
  A move without a new node starts one command per source, so it counts once per source, here and in `karpenter_voluntary_disruption_decisions_by_nodepool_total`.
- `karpenter_voluntary_disruption_failed_validations_total`: once per kept move that fails validation.
- `karpenter_voluntary_disruption_consolidation_timeouts_total`: every search the 15-second deadline cut short, including searches that still found moves.

Evacuation counts its evictions in the upstream pod metrics that termination uses:

- `karpenter_pods_eviction_requests_total{code}`: every eviction request with an API status, by HTTP status code.
  A request refused by a PodDisruptionBudget counts as `429` on every evacuation pass that retries it.
  Pods already gone or replaced count as `404` or `409`.
- `karpenter_pods_drained_total{reason}`: once per pod whose eviction was accepted, with `reason="Underutilized"`.

`karpenter_pods_disruption_initiated_total` is unchanged: it counts at NodeClaim deletion, which evacuation never does.

The fork adds:

- `karpenter_voluntary_disruption_score_based_move_evaluations_total{result}`: moves simulated by the search and by batch growth.
  `result` is `feasible` (positive gain), `no_op` (nothing to do, needs more than one new node, or needs a new node whose instance type has no launchable offering to price it by), `no_gain`, or `error`.
  A batch growth addition that validation rejects is not counted.
- `karpenter_voluntary_disruption_score_based_moves_selected_total{kind}`: chosen moves. `kind` is `single`, `batch`, or `pair`.
- `karpenter_nodeclaims_evacuated_total{nodepool, capacity_type}`: sources put on standby by an evacuation, once each.
  Evacuations delete nothing, so they never appear in `karpenter_nodeclaims_disrupted_total`.
- `karpenter_voluntary_disruption_evacuation_duration_seconds{outcome}`: time from the start of an evacuation until it ends.
  For a move without a new node, each source is its own observation.
  `outcome` is `succeeded` when every source is on standby, or `failed` on timeout or another failure, even if some sources already reached standby.
- `karpenter_nodes_standby_reactivated_total{nodepool, source}`: standby nodes reactivated. `source` is `provisioning` or `disruption`, whichever decision placed pods on the node.
- `karpenter_nodes_standby_duration_seconds{nodepool, outcome}`: how long a node stayed on standby, recorded once when standby ends.
  `outcome` is `reactivated` when pods were placed on the node, `reclaimed` when a reclamation deletes it (measured up to when the reclamation started; a reclamation that fails records none of its nodes, and any it left on standby are recorded when they later leave it), or `repaired` when Karpenter cleared standby for another reason, such as a pod reaching the node without a scheduling result, or the NodePool no longer allowing standby nodes.
  Standby nodes deleted for other reasons, such as drift or expiration, are not recorded.
- `karpenter_nodepools_standby_nodes{nodepool}`: standby nodes per NodePool, set on every standby loop pass.
  A NodePool's series disappears when the pool is deleted, stops using score-based consolidation, or can no longer hold standby nodes (`consolidateAfter: Never`).
- `karpenter_nodepools_standby_allocatable{nodepool, resource_type}`: the summed allocatable capacity of the nodes `karpenter_nodepools_standby_nodes` counts, with `resource_type` `cpu` (cores) or `memory` (bytes), spelled as in `karpenter_nodes_allocatable`.
  It is 0 for a pool with no standby nodes, and its series appear and disappear with the pool's `standby_nodes` series.
  Subtract it from `karpenter_nodes_allocatable` so standby capacity doesn't count as unused capacity.
- `karpenter_nodepools_consolidation_waste_vcpue{nodepool}`: each score-based NodePool's [waste](#waste) in vCPUe, set on every disruption pass.
  A NodePool's series disappears when the pool is deleted or stops using score-based consolidation.
- `karpenter_nodepools_reclamation_kept_cpu{nodepool}`: the kept capacity in CPU cores of each NodePool with [capacity decay](#capacity-decay), set on every standby loop pass.
  A NodePool's series disappears when the pool is deleted or capacity decay turns off.

## Spans

Each disruption controller pass has one `karpenter.disruption.loop` span.
Each method that runs in the pass has a child span named after the method, such as `karpenter.disruption.loop.ScoreBasedConsolidation` or `karpenter.disruption.loop.Emptiness`, with `outcome`: `command` when it started a command; `none` when it started nothing, including when pacing held back every command it computed; or `failed` with the error as the span status, even when some commands started.
`command` and `failed` end the pass, so later methods have no span.
Upstream methods' `karpenter.disruption.simulate_scheduling` spans nest directly under their method span.

Each standby loop pass has one `karpenter.disruption.standby` span, with a child span per method in the same form: `karpenter.disruption.standby.StandbyMarking` and `karpenter.disruption.standby.Reclamation`, each with `outcome`.
A pass that starts a command ends there, so reclamation has no span when marking started one; unlike in the disruption loop, a `failed` method does not end the pass.

Each score-based pass has one `karpenter.disruption.score_based_consolidation` span, nested under `karpenter.disruption.loop.ScoreBasedConsolidation`.
It carries the chosen move's `rank` (its position by search score; a batch move ranks as the move it grew from) and `kind`.
Its children, prefixed with the pass span's name:

- `.search`: building the simulator and the search.
  It has no children when no candidate is eligible.
  Otherwise its children `.search.single` and `.search.pair` (when the single phase found nothing before the deadline) carry `candidates`, `evaluated_moves` and `deadline_hit`.
- `.validation_wait`: the rest of the validation delay after the search.
- `.validate`: the fresh snapshot, candidate preparation and rescoring of the kept moves.
- `.batch`: growing one move into a batch move, with `joint_simulations`.

`karpenter.disruption.simulate_scheduling` spans nest under the phase that ran them.

## Rollback to upstream

Rolling back to upstream Karpenter is safe and needs no manifest or CRD changes.
Upstream ignores the annotations, and the NodePools resume standard emptiness and consolidation.
Nodes may keep the standby taint; remove it manually so scheduling is not blocked:

```sh
kubectl taint nodes <node> karpenter.coralogix.net/standby:NoSchedule-
```

Leftover standby annotations are inert and disappear with the Node.
