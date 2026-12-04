package apitypes

import "time"

// PlanRequestBudget bounds one plan, apply, or rollback-plan request. Each
// plans the schema files before answering, and planning grows with the number
// of tables, so a large schema takes minutes where a small one takes seconds.
// The server holds its write deadline open for this long, and the CLI waits
// for it plus a margin, so neither drops an answer the other is still
// working on.
const PlanRequestBudget = 10 * time.Minute
