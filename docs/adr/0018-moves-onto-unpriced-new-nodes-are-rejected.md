# Moves onto unpriced new nodes are rejected

Status: accepted

Score-based consolidation rejects a move that needs a new node it cannot price, that is, one whose instance type has no launchable offering compatible with the node's requirements. The search and validation count such a move as `no_op`.

Karpenter prices that node at $0. Under ADR-0015 a move's gain counts the new node's capacity against the move and its price as a bill saving, so a $0 price would turn the replacement into a saving it never makes. A move that should lose would then win on a price that does not exist.

## Considered Options

- **Keep the move at a $0 price, as before.** Rejected: it overstates the bill saving by the whole price of the new node, and the move would be chosen for that.
- **Price the node at its cheapest offering, ignoring launchability.** Rejected: if no offering can be launched, the move cannot run anyway, so valuing it only wastes a validation slot.
