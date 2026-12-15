# New-pod protection

Status: accepted

`consolidateAfter` keeps a node from being consolidated until no pod has arrived on it or left it for the configured time.

- **Departures protect it too.** A node that is losing pods, and is becoming a better candidate, is protected again each time one leaves. On cx972, 3,191 chosen moves failed validation because a pod event during the 15-second wait made the source stop being a candidate.
- **Without it, loops appear.** With `consolidateAfter: 0`, the operator saw a node evacuated, its pods land on a new node, and that node evacuated minutes later. On cx972's `on-demand-node-pool`, nodes launched for displaced pods were evacuated again 4–14 minutes later, and Spark test jobs were evacuated mid-run.

Score-based evacuation now uses **new-pod protection**. A node is not a candidate while any of its reschedulable pods was scheduled onto it less than the NodePool's `karpenter.coralogix.net/new-pod-protection` ago. The arrival time is the pod's `PodScheduled` time. Pods leaving never protect a node. The NodePools then set `consolidateAfter: 0`; its upstream check stays, it just stops holding anything back.

## Consequences

- **The loop repeats at most once per protection time.** Evicting a pod that just started, the most wasteful eviction, is avoided.
- **New and reactivated standby nodes are both covered,** because what is protected is their newly arrived pods.
- **Validation:** a pod arriving on a source during the validation wait still cancels the move. With `consolidateAfter: 0`, a pod leaving no longer does.
- **What it does not fix:**
  - provisioning launching nodes that never receive a pod;
  - the simulation placing evicted pods in gaps that kube-scheduler doesn't use.
- **Scope:** it applies only to score-based evacuation. Standby marking and reclamation handle empty nodes, so there's nothing to protect there.

## Considered Options

- **Keep `consolidateAfter`.** Rejected: departures re-protect nodes that are emptying, and the setting cannot tell an emptying node from a filling one.
- **Protect nodes by their age.** Rejected: reactivated standby nodes are old nodes with new pods, and that is where the reserved round trips happen.
- **Give `consolidateAfter` the new meaning on score-based NodePools.** Rejected: an upstream field would mean different things on different NodePools.
- **Make young pods more expensive to evict instead of protecting them.** Rejected: the loop needs a hard stop. A higher cost only delays moves while there is allowance for them.
