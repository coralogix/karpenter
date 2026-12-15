# The defragmentation term has a weight per NodePool

Status: accepted; amends [ADR-0015](0015-moves-are-valued-in-vcpue.md) (how capacity counts in a move's gain)

The part of a move's gain that counts capacity is now called the **defragmentation term**, and each NodePool sets how much its capacity counts in it. A move's gain is its defragmentation term plus its bill saving.

ADR-0015 counted every vCPUe of capacity as much as a vCPUe-hour bought at the on-demand reference price. That term was meant to give reserved defragmentation a value, since it saves no money. It did more than that. Measured on cx777, with the reference at about $0.031 per vCPUe-hour:

- **Paid nodes counted twice.** Removing an on-demand 8xlarge gained 47 vCPUe for its capacity and 47 for its $1.46/h. Removing a spot 12xlarge ($0.90/h) scored higher, 8.0 against 6.9, because it is the larger node.
- **Using a reserved node was charged.** An on-demand 8xlarge moving onto a reserved 12xlarge standby node gained 47 − 71 + 47 = 23: the third of the reserved node left empty cost it 24. That is the move that gets pods that can't run on spot off paid capacity.
- **Reshuffling reserved looked profitable.** Evacuating a full reserved node gained 71 and scored 4.0, more than twice the move above, though it saves $0 and pending pods refill the node within about 100 seconds.

On cx777 and cx365, pods that can't run on spot lost about 1,000 cores of reserved capacity to spot-tolerant pods after 2026-11-30, and the on-demand NodePool grew by as much.

## The rule

Each node's capacity is multiplied by its own NodePool's **defragmentation score weight**, both when a move empties the node and when a move brings it into use. A new node uses the weight of the NodePool it would launch in.

`gain = Σ weight × capacity of emptied nodes − Σ weight × capacity of nodes brought into use + bill saving ÷ reference price`

The weight is the NodePool annotation `karpenter.coralogix.net/defragmentation-score-weight`, a number that is finite and not negative. The default is 0.4. `reserved-node-pool` is set to 0.1 in each cluster.

| Move on cx777 | Score before | Score now |
|---|---|---|
| Remove an on-demand 8xlarge | 6.9 | 4.8 |
| On-demand 8xlarge onto a reserved standby node | 1.7 | 4.3 |
| Remove a spot 12xlarge | 8.0 | 4.8 |
| Spot 12xlarge onto a reserved standby node | 1.6 | 4.1 |
| Evacuate a full reserved 12xlarge | 4.0 | 0.4 |

The decisions a later reader would question:

- **Why 0.4.** A freed reserved node is usually refilled by pending pods that would otherwise need a new spot node, so it is worth about what spot capacity costs. On cx777 that is 0.4–0.5 of the on-demand reference.
- **Why a fixed weight, not the spot price as the reference.** The two give the same ranking. Spot prices change by zone and over time, so the same move's gain would change with them.
- **Why the charge for bringing capacity into use stays.** It is the mirror image of the credit for packing pods into gaps. Without it, at ADR-0015's weights, a spot 4xlarge moving onto a reserved standby node gains 12, and moving that reserved node's pods back onto a new spot 4xlarge gains 40: the cluster returns to where it started and both moves score positive. Because a node's weight is the same when it is emptied and when it is brought into use, gain stays a difference of a property of the cluster's state.
- **Why per NodePool.** One weight for the cluster can't lower what a move is charged for occupying a reserved node without also lowering the credit for emptying paid nodes. This is a deliberate exception to ADR-0015's single conversion; the bill saving is still converted once for the cluster.
- **Why 0.1 for reserved.** A move is then charged little for occupying a reserved node: the on-demand move onto reserved gains 89% of what removing that node into gaps gains, up from 25%. Reserved's own moves keep a small positive gain, so they don't stop.
- **It is configuration.** The code default is the same for every NodePool. Reserved's 0.1 is an annotation, not a rule by capacity type.

## Consequences

- **Moves that raise the bill to free a reserved node stop.** A reserved node and a spot 12xlarge merged onto one new spot 16xlarge goes from a gain of about +39 to about −13. cx777 made 120 such moves in three days.
- **Reserved's own moves may be left out of passes.** A pass runs the affordable option with the most gain, and evacuating a full reserved node now gains about 7. It runs when nothing larger is affordable or when it joins a batch. This was not measured beforehand.
- **Pace is unchanged.** Waste is not weighted, and missed saving counts only the bill saving ([ADR-0016](0016-waste-paced-consolidation.md)), so a weight changes how moves rank, not how fast a NodePool moves. Where reserved has much waste, as on cx972, the weight does not slow it.

## Watch

No replay was done beforehand. Watch:

- on-demand moves onto reserved standby nodes, and the size of `on-demand-node-pool`;
- reserved evacuations per day, and how long reserved waits for its best move.

## Not addressed

- The defragmentation term still adds CPU and memory independently, unlike waste ([ADR-0016](0016-waste-paced-consolidation.md)). A spot c7g.12xlarge moving onto a reserved m7g.12xlarge is charged for memory left idle.
- Nothing holds a freed reserved node for an on-demand move; pending pods can still take it first.
- How a pass chooses among affordable moves is unchanged.

## Considered Options

- **The spot price as the reference.** Rejected: the same ranking, but the gain would follow the spot market.
- **One weight for the cluster.** Rejected: it can't make occupying reserved cheaper on its own.
- **Dropping the charge for capacity brought into use.** Rejected: moves could alternate at a profit, as above.
- **Weighting waste as well.** Rejected: more consistent, but every idle-capacity share would need recalibrating.
