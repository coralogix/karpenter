# Moves are valued in vCPUe

Status: accepted; supersedes [ADR-0008](0008-move-score.md); amended by [ADR-0019](0019-the-defragmentation-term-has-a-weight-per-nodepool.md) (each NodePool weights its capacity in the gain)

Score-based consolidation moves the cluster towards fully used capacity on the cheapest hardware. ADR-0008's score did not express that:

- It divided each node's price by the average price per CPU of its NodePool and capacity type. That removed the dollars, so a reserved node, priced by Karpenter at the on-demand price ÷ 10⁷, scored like an on-demand node.
- Its utilization term rewarded free capacity on the sources, whether or not the move removed it.
- It ignored what evicting pods costs.

In the 24 hours to 2026-12-03, 863 reserved evacuations evicted about 14,900 pods and saved about $0. They took most of the shared pacing slots, and sometimes ran instead of moves worth $1–2/h.

Moves are now valued in **vCPUe**, one unit for CPU and memory: 1 vCPU or 8 GiB.

- **Gain:** the capacity of the nodes a move empties, minus the capacity of empty nodes it brings into use, plus its bill saving converted to vCPUe at the on-demand price of a **reference instance type**.
- **Eviction cost:** the memory of the pods it evicts, ÷ 8 GiB.
- **Score:** gain ÷ eviction cost. A move is accepted only if its gain is positive.

ADR-0019 multiplies each node's capacity in the gain by its NodePool's defragmentation score weight, 0.4 by default. The gains below are those at weight 1.

The reference instance type is a cluster-wide controller option, not a NodePool annotation. Gains must use one conversion to be comparable, and a move's bill saving includes new and reactivated nodes that belong to no single NodePool. The option has no default. Without a usable price, score-based consolidation makes no move and says why, rather than silently changing every gain.

## Consequences

- **Reserved moves count only through the capacity they free,** because reserved is prepaid. Emptying a nearly idle reserved node into gaps elsewhere scores high; moving a full node's pods onto an empty node gains nothing.
- **Gain is a difference of a property of the cluster's state:** the capacity of nodes that hold pods plus their bill. Moves cannot undo each other while workloads stay the same. Where pods land among nodes that already hold pods does not change the gain, so the gain doesn't depend on placements kube-scheduler may not follow.
- **A move may raise the bill** if it frees more capacity than it buys at the reference price, for example two half-used reserved nodes onto one new spot node. The rule "a move must save money" is dropped on purpose: it would also block reserved defragmentation, which saves no money.
- **Bill savings are still computed and reported** in events and logs.

## Considered Options

- **Dollars only, with Karpenter's prices.** Rejected: reserved moves would always be worth $0, so reserved free capacity would fragment with nothing to tidy it.
- **Price reserved sources at the spot price.** Rejected: the saving exists only on paper, because the node is never deleted. In a replay, 610 of 641 reserved-only moves came back.
- **Charge idle reserved capacity at its replacement price.** Rejected: it counts the value of a freed reserved node twice, once on its own and again when a paid node's pods move onto it. It also needs to know which sources get deleted.
- **Penalise half-used nodes (idle × used, priced at a market price).** Rejected: its value depends on which gaps pods land in, which kube-scheduler decides, and it needs a market price for every node.
- **Eviction cost by pod count.** Rejected: it charges a 180 GiB pod the same as a 1 GiB one, while memory contents are what an eviction loses.
- **Eviction cost as the evicted capacity's share of the node price.** Rejected: the same pod would cost a different amount depending on its node.
- **Weight eviction cost by time to become Ready.** Rejected: on cx972, readiness time follows probe settings and not size, and large stateful pods report Ready within about 10s.
- **A reference price per NodePool, or the cluster's bill ÷ its capacity.** Rejected: the first makes gains incomparable across NodePools. The second changes with the reserved share of the cluster, so the same move would be worth a different amount over time.
