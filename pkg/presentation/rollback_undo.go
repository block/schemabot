package presentation

// RollbackUndoReserve is the room, in runes, a rollback refusal keeps for the
// sentence that says how to undo the apply without a rollback. The refusal's
// variable details are cut to fit beside it, so whichever wording a surface
// renders, the next step is never truncated away.
const RollbackUndoReserve = 200
