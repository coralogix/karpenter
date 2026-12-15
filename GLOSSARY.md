# Karpenter disruption

Decisions about taking pods off a node, holding that node, and either deleting it or putting it back into service.

## Language

**Evacuation**:
A decision to take the pods off one node so that node can become standby.
_Avoid_: compaction, consolidation

**Evacuation timeout**:
The longest an evacuation may run, counted from the start of its move, before it is abandoned and its node takes pods again.
_Avoid_: drain timeout

**Standby**:
A node that stays in the cluster and is held back from ordinary scheduling until it is reclaimed or reactivated.
_Avoid_: empty node, cordoned node

**Reclamation**:
The decision to delete a standby node.
_Avoid_: emptiness, empty consolidation

**Reclamation delay**:
The time a node must stay in standby before reclamation may delete it.
_Avoid_: consolidateAfter

**Kept capacity**:
The CPU a NodePool holds, its active and standby nodes together.

**Active capacity**:
The CPU of nodes that are not standby, whether or not pods use all of it. For capacity decay it includes the NodePool's own nodes and those of the NodePools whose work it should be ready to take over.
_Avoid_: in-use capacity, requested CPU

**Capacity decay**:
How a NodePool's kept capacity falls from a recent peak of active capacity back toward the current active capacity, faster or slower depending on whether new capacity was recently hard to get. Standby nodes beyond the kept capacity are reclaimed.
_Avoid_: standby decay, exponential reclamation

**Standby loop**:
The loop that marks nodes as standby and reclaims them, apart from the disruption loop that runs consolidation and the other disruption methods. Each pass also repairs standby state and samples active capacity for capacity decay.

**Reactivation**:
The decision to let a standby node take pods again. Provisioning and evacuation make this decision in the same way.
_Avoid_: activation

**Consolidation**:
A disruption method that moves pods onto cheaper or better-packed capacity. Upstream consolidation deletes its source nodes in the same action; score-based consolidation evacuates them.
_Avoid_: compaction

**Score-based consolidation**:
The consolidation method for opted-in NodePools that ranks moves by score, paces each NodePool by its waste or its missed saving, whichever earns allowance faster, and carries out the chosen move as evacuations.
_Avoid_: compaction, score-based evacuation

**Move**:
One or more source nodes chosen to be evacuated together, with the simulated placement of their pods.
_Avoid_: move set, compaction

**Batch move**:
A move of several source nodes whose pods all fit on existing or standby nodes, with no new node.
_Avoid_: batch

**Pair move**:
A move of exactly two source nodes whose pods fit on at most one new node.
_Avoid_: pair, 2→1 move

**vCPUe**:
The unit for comparing CPU and memory: one vCPU, or 8 GiB of memory.
_Avoid_: core equivalent, normalized CPU

**Gain**:
How much better a move leaves the cluster, in vCPUe: its defragmentation term plus its bill saving converted at the reference instance type's price.
_Avoid_: benefit, savings (savings is only the bill part)

**Defragmentation term**:
The part of a move's gain that counts capacity: the capacity of the nodes it empties minus the capacity of the empty nodes it brings into use, each multiplied by its NodePool's defragmentation score weight.
_Avoid_: capacity term, capacity freed

**Defragmentation score weight**:
How much a NodePool's capacity counts in the defragmentation term, set per NodePool.
_Avoid_: capacity weight, defragmentation factor

**Reference instance type**:
The instance type whose on-demand price per vCPUe converts money into vCPUe, set once for the cluster.
_Avoid_: baseline, reference price

**Eviction cost**:
What a move loses by evicting pods: the memory of the pods it evicts, in vCPUe.
_Avoid_: disruption cost (upstream uses it for a different measure)

**Score**:
A move's gain per eviction cost. It ranks moves; a move whose gain is not positive is never chosen.
_Avoid_: priority, nodePriorityScore

**Waste**:
The idle capacity, in vCPUe, that better packing of a NodePool's nodes that run pods could free: their capacity times the smaller of their idle CPU share and idle memory share. Empty and standby nodes don't count.
_Avoid_: slack, free capacity

**Missed saving**:
The money a NodePool's best move would save, in vCPUe and never more than that move's gain, which the NodePool loses for as long as it does not make that move.
_Avoid_: opportunity cost, price waste, missed gain

**Allowance**:
The eviction cost a NodePool can afford now. It grows from the NodePool's last move, each minute by a set share of its waste or of its missed saving, whichever is larger.
_Avoid_: budget (a disruption budget is something else), credit, consolidation speed

**New-pod protection**:
How long a node is kept from evacuation after a pod is scheduled onto it. Pods leaving a node don't extend it.
_Avoid_: consolidateAfter, cooldown

**Budget-blocked pool**:
A NodePool that cannot start further scored consolidation moves in this pass because its configurable disruption budget for the relevant reason allows none.
_Avoid_: blocked pool

**Pacing group**:
A set of NodePools that share one pacing rate, batch cap and cooldown, because they carry the same `disruption-pacing-group` annotation.
_Avoid_: pacing pool, shared pacing

**Scaled pacing rate**:
A pacing rate written `lower:pct%:upper`: `pct` percent of the nodes in the NodePool or pacing group per minute, kept between `lower` and `upper`.
_Avoid_: dynamic rate, percentage pacing

**Pacing-blocked pool**:
A NodePool whose non-empty disruption is held back by pool-scoped pacing: invalid pacing configuration or an active rate cooldown for its pacing scope.
_Avoid_: blocked pool, throttled pool
