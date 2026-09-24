# Roll forward every target: disclose + confirm member copy discards (replaces #1900)

Armand 11-04 night: "id rather not hold back", "why cant we just discard and apply", "an apply should roll forward", "everything".
#1900 converted back to DRAFT (superseded; Armand to close). New branch from main: `armand/discard-member-copies-on-confirm`, worktree `~/Development/schemabot-trees/discard-member-copies`.

## Today on main
- `api.PlanRollup.MemberCopyAtStake()` (pkg/api/plan_rollup_work.go:39) -> webhook `check_records.go:142` sets `work.copyAtStake` -> `memberWorkRefusal` (apply_member_work.go:154) refuses the WHOLE apply. Reason: comment discloses only the primary plan's discarded copies.
- Consent = lock column `disclosed_copy_discard` (bool) set by repinPendingConfirmation; checked in executeApply (apply_execute.go ~424) via `planResp.DiscardedCopies()` (primary only). Auto apply downgrades to two-step when primary discards (apply_handlers.go:603).
- No server-side consent gate: member engines discard on their own when applying. So the webhook is the whole gate.

## Change
1. api: split MemberCopyAtStake -> `MemberCopiesUnreported()` (still refuses: nothing to disclose) + `MemberDiscardedCopies()` (target, copy).
2. check_records: copyAtStake refusal only for unreported.
3. Plan comment: member discards appended to DiscardedCopies with `Targets` (mirror TargetPlanUnsafeChanges); render "on target `us`".
4. Consent everywhere primary-only `planResp.DiscardedCopies()` is used -> rollout-wide helper: auto-apply downgrade, 3 repin sites, re-plan stop check.
5. Specific consent (RV-3): new lock column `disclosed_copy_discards` (TEXT JSON list of "target|namespace|tables"), MySQL + Postgres schema; re-plan proceeds only when current discards ⊆ disclosed. Legacy row (bool true, list empty) = primary-only discards disclosed.
6. Verify successor stamp (markTakenOver, sqlstore/applies.go:1263) covers a stopped apply on a member target.
7. Docs: invariants RV-3 Enforced line; TEMPLATES/preview for multi-target copy discard; PR summary with before/after + rendered comment.
