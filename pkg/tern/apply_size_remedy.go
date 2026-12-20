package tern

// ApplySizeRemedy is what an operator does about an apply request that is over
// the data plane's message size limit. The plan-time refusal and the refusal of
// a dispatch both end with it, so the operator reads the same advice whichever
// one stops the apply.
//
// The request carries the schema files of every namespace the plan covers, not
// only the ones that changed, so changing less does not bring a later plan
// under the limit. The limit is DefaultMaxRecvMsgBytes on both sides: the Tern
// gRPC server serve.Run starts receives at most that much, and the plan-time
// check measures against the same value, with no setting for either. So the
// remedy says the limit is fixed and that applying the database needs a
// SchemaBot change, rather than naming a setting that would leave the plan
// refused. A multi-target database whose namespaces live on separate targets
// already plans each target's namespaces alone; that is a property of where
// the namespaces live, not a step an operator takes, so the remedy leaves it
// out.
//
// The next step comes before the explanation, because a rollout member's
// refusal is clamped to one line on the CLI and the pull request, and the
// clamp must cut the explanation rather than what to do.
const ApplySizeRemedy = "This release of SchemaBot has no setting that raises the limit, so these schema changes cannot be applied until a release raises it. " +
	"Open an issue on SchemaBot saying this database has outgrown the limit. " +
	"Every apply carries the schema files of every namespace it plans, not only the ones that changed."
