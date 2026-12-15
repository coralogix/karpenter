# Waste-paced consolidation

Status: accepted; partly supersedes [ADR-0009](0009-move-search-and-selection.md) (selection and batch growth)

Score-based consolidation ran the best move it found whenever pacing allowed, whether a NodePool was badly packed or nearly tidy. Pacing is configured per NodePool or group and does not follow need: today's evicted volume per unit of waste differs 8× between on-demand NodePools.

Each NodePool now consolidates at a pace set by what it loses by not consolidating, in vCPUe ([ADR-0015](0015-moves-are-valued-in-vcpue.md)):

- its **waste**: the idle capacity, on its nodes that run pods, that better packing could free;
- its **missed saving**: the bill saving of its best move, which it pays for every hour it doesn't make that move.

How it works:

- **Allowance.** A NodePool builds one up over the minutes since its last move, at the larger of two rates:
  - `karpenter.coralogix.net/consolidation-allowance-from-idle-capacity` (a percentage per minute, default 0.15%) times its current waste;
  - `karpenter.coralogix.net/consolidation-allowance-from-missed-saving` (a percentage per minute, default 1.5%) times its current missed saving.
- **When it moves.** It runs its best move, by score, once the allowance covers that move's eviction cost. Its clock then restarts, and leftover allowance is dropped.
- **The result.** A wasteful NodePool moves often; a tidy one moves rarely but never stops. "Acceptable waste" gets a meaning: a NodePool tolerates waste until it has cost as much as fixing it.

## Waste counts the scarcer resource

A node can be removed only when both its CPU and its memory fit elsewhere, so the resource with less idle room limits what consolidation can recover. Idle memory on a pool whose CPU is full is a property of its instance mix, not something a move can recover, so it earns no allowance.

`waste = capacity (vCPUe) × min(idle CPU ÷ CPU, idle memory ÷ memory)`, summed over the counted nodes before dividing. The counted nodes are initialized nodes that run pods and are neither on standby nor being deleted. A resource the nodes have none of counts as fully idle, so it doesn't limit the other. That covers a NodePool with no counted nodes, whose waste is then 0, and test nodes without memory.

For example, a node with 16 cores and 64 GiB (24 vCPUe), whose pods request 14 cores and 24 GiB, has 12.5% of its CPU and 62.5% of its memory idle. Its waste is 12.5% × 24 = 3 vCPUe, where adding idle CPU and idle memory gives 2 + 5 = 7.

A first version added idle CPU and idle memory. On cx972, `reserved-node-pool` then reported 1,200–1,650 vCPUe of waste, and the figure never went down:

- **The pool can't shrink.** It is 302 nodes from two `default` capacity reservations, billed whether used or not. Over 64 hours it never launched or deleted a node.
- **Most of its waste is memory.** About 940 vCPUe was idle memory and about 480 was idle CPU. Its pods request about 2.6 GiB per core, while its nodes offer about 3.06 GiB per core. At peak, idle CPU fell to about 50–130 cores while about 6,000 GiB of memory stayed idle.
- **The moves were undone.** Reserved ran 1,066 moves in 64 hours, from only 92 distinct nodes. Provisioning reactivated reserved standby nodes after a median of about 100 seconds on standby.
- **It crowded the shared pacing.** The inflated waste gave reserved about 4.3 vCPUe of allowance a minute, so the pacing group, not the allowance, limited it. Reserved took 97.5% of the node budget of the `stable-workloads` pacing group it shares with `on-demand-node-pool`.

Counting the scarcer resource puts reserved on cx972 at about 660 vCPUe instead of about 1,420, and `shared-spot-node-pool` at about 534 instead of 659. The idle CPU and idle memory are still logged separately, so the memory that `min` leaves out stays visible.

## Missed saving counts only the bill saving

- **Why waste alone isn't enough.** Waste counts only idle capacity, so it misses capacity that is fully used but could run cheaper elsewhere. On cx972, `on-demand-node-pool` had 5.2 vCPUe of waste. It waited about 24 hours for a move that would put an on-demand m7g.12xlarge's pods on a reserved standby node and save $2.08/h.
- **The rule.** Missed saving is the bill saving of the NodePool's best move, converted to vCPUe at the reference instance type's price, never below 0 and never above that move's gain: `missed saving = max(0, min(gain, bill saving ÷ reference price))`. On cx365, with a reference price of $0.0291 per vCPUe-hour, an on-demand m7g.12xlarge at $1.96/h moving onto a reserved standby node has a gain of 88.5 vCPUe and a missed saving of 67.3. A full reserved node emptied into gaps gains 7.1 vCPUe and saves $0, so its missed saving is 0.
- **Why not the whole gain.** A first version used the best move's gain. Then the same idle capacity fed both rates, through waste and again through the move's defragmentation term; the defragmentation score weights ([ADR-0019](0019-the-defragmentation-term-has-a-weight-per-nodepool.md)) changed how fast NodePools moved, so every weight needed a matching rate; and reserved earned allowance from a saving of $0. With the bill saving, a weight changes only how moves rank.
- **Why never below 0.** A best move can have positive gain and raise the bill. It has no saving to miss, so its NodePool earns from idle capacity only.
- **Why never above the gain.** A replacement onto a new node can have a bill saving larger than its gain, because the new node's capacity is charged in the defragmentation term. One on cx365 had a gain of 4.8 vCPUe and a bill saving of 17.5. Without the limit it would earn allowance 3.6 times faster than the move is worth.
- **Why the best move's own bill saving, not the largest among the NodePool's moves.** The allowance pays for the best move, so it is earned from that move. A NodePool whose top-scoring move saves no money earns from idle capacity only, even if another of its moves saves money. On paid NodePools that is rare, because emptying a paid node nearly always removes its bill.
- **A move with sources in several NodePools** counts its whole bill saving for each NodePool whose best move it is.
- **Why the larger rate, not their sum.** When the best move deletes a partly idle paid node, its bill saving already includes the price of the idle capacity the waste counts.
- **Why its own setting.** How soon such moves happen can then be tuned apart from consolidation driven by idle capacity. At 1.5%, a NodePool may evict about 4 GiB of pod memory a minute for each $1/h its best move would save.

## Other decisions a later reader would question

- **Pick first, then wait.** A NodePool that cannot yet afford its best move waits, rather than running a cheaper, worse move that would restart its clock and push the best move back again. A move with sources in several NodePools runs only when none of them is waiting; while one waits, the others may run other moves.
- **One clock per NodePool, not per pacing group.** In a shared clock, on-demand moves, which also save money, would always outrank reserved defragmentation, and reserved would never get a turn.
- **Moves from several NodePools.** Each source NodePool must afford its own sources' share.
- **Leftover allowance is dropped.** A long quiet period buys one move, not a burst. No stored balance or cap is needed: the clock is one timestamp per NodePool, kept in memory and reset to the first disruption pass after a restart, which can only delay a move.
- **Batches spend the allowance.**
  - The best affordable move without a new node, from NodePools that can afford their best move, grows within each source NodePool's allowance.
  - A NodePool contributes its moves best first and stops at its first addition it cannot afford.
  - The option with the most total gain runs. Leftover allowance is dropped anyway, so the most gain for it is the right measure.
- **No hold between passes.** A waiting NodePool is searched again each time and picks its best move afresh, so it never waits for a move that is no longer possible. A pass that ran nothing only because NodePools wait marks the cluster consolidated, so the next search comes with the next cluster change or within 5 minutes. Holding a waiting NodePool out of the search until it could afford the move it waited for would save simulations, at the cost of state kept between passes and of waiting for moves that may have gone; it can be added if the searches cost too much.
- **One batch seed.** Growing several seeds catches a best move that uses a gap two other moves need. That case has not been seen yet; more seeds can be added if it shows up.
- **Budgets and pacing stay** as upper limits. They govern drift too, and operators already rely on them.

## Rates

The defaults do not try to keep today's evicted volume. Evictions move on purpose from reserved and on-demand, which run workloads that tolerate eviction poorly, to spot, where evictions are expected. The rates are configuration, not rules by capacity type.

| | idle capacity | missed saving |
|---|---|---|
| Default, so `on-demand-node-pool` and pools without annotations | **0.15%** | **1.5%** |
| `shared-spot-node-pool`, by annotation | 0.6% | 7% |
| `reserved-node-pool`, by annotation | 0.6% | the default |

Decision logs of cx365 (13.1 hours) and cx972 (10.4 hours) show which rate paces each NodePool. Each figure is cx365 / cx972:

| NodePool | Passes with a best move | Missed saving was the faster rate | Bill saving ÷ gain |
|---|---|---|---|
| `on-demand-node-pool` | 470 / 448 | 464 / 448 | 0.70 / 0.70 |
| `shared-spot-node-pool` | 513 / 678 | 25 / 61 | 0.49 / 0.31 |
| `reserved-node-pool` | 812 / 322 | 3 / 0 | 0 / 0 |

- **On-demand** is paced almost entirely by missed saving. Its moves that remove paid nodes are therefore not slowed by the low idle-capacity default. Its bill saving is 0.70 of its gain, so 1.5% keeps its pace within about 5% of the version cx365 was validating, which counted the whole gain. This matters on clusters such as cx743, cx530, cx365 and cx777, where `on-demand-node-pool` has 27–56 nodes.
- **Spot** is paced almost entirely by idle capacity. 7% holds its pace from missed saving on cx365. On cx972, where spot is cheaper, it is about 40% slower in the 9% of passes where missed saving is its faster rate. One value for every cluster was preferred to one per region.
- **Reserved** has a missed saving of 0 unless its best move is a batch with paid sources, so its pace is its idle-capacity share alone. Its 0.6% earns about 0.30 vCPUe a minute on cx365, 0.95 on cx777 and 4 on cx972, against about 18 to evacuate a full node. On cx972 that brings back roughly the pace at which a sum-based waste had reserved's moves undone within minutes.
- **Pools without annotations,** such as `ondemand-fallback-node-pool` and `cxts-select-node-pool`, take the defaults.

No replay of logged decisions was done beforehand. Watch after rollout:

- reserved and on-demand evictions, and spot paid node-hours;
- on-demand moves per hour, how often on-demand waits for allowance, and the size of `on-demand-node-pool`;
- reserved's pace on cx972.

## Not addressed

- Nothing holds a freed reserved node for an on-demand move. In the logs above, every reserved standby node that on-demand's search saw and did not use was missed while on-demand waited for allowance.
- On cx972 reserved ran about 21 moves an hour that each freed a node which provisioning took back after a median of 88 seconds, measured while reserved's pacing was temporarily raised to 1 a minute.

## Considered Options

- **Adaptive pacing: compute the existing pacing rate from waste.** Rejected: pacing counts nodes, so a full node costs the same as a nearly empty one. Its tokens are shared by a pacing group, and it also governs drift.
- **A per-move minimum, such as dollars saved per evicted pod.** Rejected: it cannot see the NodePool's state, and it is a cliff: a tidy NodePool stops entirely instead of slowing down.
- **A waste target: consolidate fast above it, trickle below it.** Rejected: it needs three settings. On cx972, reserved waste is about 1% of its value, so any sensible target would leave it permanently on the trickle rate, which then becomes the real setting.
- **A clock driven by the best move's saving alone, instead of the NodePool's waste.** Rejected: it ignores how many opportunities exist, so a large NodePool would move as slowly as a small one. It is the second rate instead.
- **The sum of the two rates, or adding the missed saving to the waste.** Rejected: a paid node's price includes the idle capacity the waste already counts, so it would count twice.
- **One setting for both rates.** Rejected: moves driven by price, rather than by idle capacity, need their own pace.
- **A waiting time per candidate, from its last pod event or from accumulated gain.** Rejected:
  - pod events reset on every rollout, so they measure deploy cadence, not how long an opportunity has lasted;
  - per-candidate sums count shared gaps once per candidate, so many candidates become due at once;
  - both need every candidate simulated every pass.
- **Waste and allowance in dollars.** Rejected: Karpenter prices idle reserved capacity at about $0, so reserved waste would be invisible without inventing a price for it.
- **A stored balance with a cap instead of a timestamp.** Rejected: it adds state and a cap setting for no behaviour the operator asked for.
- **Batch additions from any NodePool.** Rejected: a cheap addition from a NodePool that is waiting would restart its clock and starve its best move.
- **Waste as `min` per node, then summed.** Rejected: it misses a CPU gap on one node that fits a memory gap on another, which consolidation exploits.
- **Waste as `min` converted to vCPUe through a reference node shape.** Rejected: mixed pools make the choice of shape arbitrary. Shares need no shape.
- **Waste as the sum, with reserved's share lowered by annotation.** Rejected: the waste figure would still claim about 1,400 vCPUe that no move can recover; each cluster would need its own value; and the value would not follow changes in pod or instance shape.
- **Default shares by capacity type.** Rejected: it is the reserved-specific rule this design avoids. A pool slows because its shape doesn't match its pods, not because of how it is bought.
- **Missed saving as the bill saving with no limit at the gain.** Rejected: a replacement whose new node costs capacity would earn faster than the move is worth.
- **Missed saving as the largest bill saving among the NodePool's moves.** Rejected: allowance earned from one move would be spent on another.
- **Splitting a several-NodePool move's bill saving between its NodePools.** Rejected: it needs a rule for which NodePool saved what, for 8 cases in 13 hours on cx365.
