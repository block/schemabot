---
paths:
  - "pkg/webhook/**"
  - "pkg/tern/**"
  - "pkg/api/**"
  - "pkg/state/**"
  - "pkg/storage/**"
---

# Control operations

Every operator control operation (stop, start, cutover, cancel, revert, skip-revert — and any new ones) must provide, on every engine:

- **A durable request path.** Record the request in storage (`apply_control_requests`) before acknowledging it, and have the driver consume it from storage. A pod restart, lease handover, or webhook redelivery must never lose an acknowledged command. In-memory flags are per-drive optimizations layered over the durable record, never the source of truth.
- **Comment rotation when the effect lands.** When the operation takes effect on a still-active apply, the comment observer posts a fresh progress comment at the bottom of the PR timeline and freezes the superseded comment into a collapsed details block pointing at its successor — operators look at the bottom of the PR for the effect of the command they just issued, not at an older edited comment. The rotation signal must be durable and cross-pod safe (recorded on the tracked comment row, e.g. `posted_phase`), so a fresh observer on a later drive claim rotates at most once per recorded signal value. Rotation exists to surface an operator's command: when the same apply state is also reachable without one (e.g. skipping-revert via revert-window expiry), gate the rotation on the operator-origin signal — the durable control request — so routine applies transition in place. Operations that resolve directly to a terminal state (e.g. cancel) surface through the terminal summary comment instead, which already lands at the bottom of the PR — do not rotate on top of it.
- **Engine-agnostic rotation signals.** Key rotation on apply state (`pkg/state`) or other engine-agnostic stored fields, not engine-specific metadata, so every engine gets the same PR UX.
