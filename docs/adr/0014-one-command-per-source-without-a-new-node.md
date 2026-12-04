# A move without a new node starts one command per source

Status: accepted

The evacuation timeout is set per NodePool ([ADR-0005](0005-evacuation-has-its-own-timeout-and-evictions.md)), but a command whose sources came from several NodePools used the shortest of their timeouts. So a NodePool whose pods take longer to leave could not get a longer timeout whenever its nodes shared a move with another NodePool. In the 24 hours to 2026-12-03, 332 of 1,579 moves with a source in `on-demand-node-pool` or `reserved-node-pool` also took a `shared-spot-node-pool` node, and `eng-svc-dataprime-api` needs about 7.5 minutes to leave a node: a 390-second grace period plus the minute evacuation waits for a pod stuck terminating. A command also held every source until its last source finished, so a source already on standby still counted against its disruption budget and could be neither reactivated nor reclaimed.

When the chosen move needs no new node, score-based consolidation now returns one single-node command per source. Search, validation, scoring, selection and the decision log still treat the move as one. Each command then ends like a single-node move: its source gets its own NodePool's timeout, counted from the start of the move, is abandoned alone, and is released as soon as its command ends. A move with a new node stays one command, because its sources must wait for that node before evicting. It uses the longest timeout among its sources' NodePools: the new node only pays off when every source leaves, and the slow pod may be on any of them.

Every command of a move carries the whole move's placement. Clearing standby on a destination and nominating pods are safe to repeat, and giving each command only its own pods' destinations would drop guarantees the joint simulation gave, such as anti-affinity between pods from different sources. Each command reports its source's share of the move's savings, in proportion to source price, so the shares add up to the move's savings.

## Consequences

- A move of N sources counts as N decisions in `karpenter_voluntary_disruption_decisions_total` and `karpenter_voluntary_disruption_decisions_by_nodepool_total`, and writes N `disrupting node(s)` lines, which match the decision log by node name. `karpenter_voluntary_disruption_score_based_moves_selected_total` still counts the move once.
- `karpenter_voluntary_disruption_evacuation_duration_seconds` and the abandonment log are per source for these moves, and per command for moves with a new node.
- Part of a move can start without the rest: when the standby loop has already taken a source ([ADR-0012](0012-standby-work-runs-in-its-own-loop.md)), or when pacing admits only some of the commands after a policy refresh. The commands that started may still reactivate the destination meant for the missing source's pods; standby marking marks it again if it stays empty. The pass is reported as failed, while the commands that started carry on.
- A source that has finished may receive pods evicted from another source of the same move that is still draining.

## Considered Options

- **The shortest timeout for the whole command** (the previous behaviour). Rejected: a NodePool's timeout silently did not apply whenever its nodes shared a move with a NodePool that had a shorter one.
- **The longest timeout for the whole command, for every move.** Rejected: finished sources would stay held until the slowest source ended, up to the longest timeout.
- **One command per move, with a deadline per source and finished sources released early.** Rejected: it needs per-source deadlines and abandonment in the evacuation loop, and releasing a source's queue hold early needs changes to the queue, which finds a command through its first source and releases all of a command's sources when it ends.
