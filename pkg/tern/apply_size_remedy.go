package tern

// ApplySizeRemedy is what an operator does about an apply request that is over
// the data plane's message size limit. The plan-time refusal and the refusal of
// a dispatch both end with it, so the operator reads the same advice whichever
// one stops the apply.
//
// The request carries the schema files of every namespace the plan covers, not
// only the ones a pull request changes, so changing less or planning fewer
// namespaces does not bring a later plan under the limit; only a higher limit
// does. The Tern gRPC server serve.Run starts fixes the limit at
// DefaultMaxRecvMsgBytes with no setting for it, so the higher limit comes
// from a gRPC server that embeds the Tern service and chooses its own.
const ApplySizeRemedy = "Every apply carries the schema files of every namespace it plans, not only the ones this pull request changes. " +
	"The gRPC server SchemaBot starts for its data plane has no setting for that limit, " +
	"so ask whoever runs SchemaBot to host the data plane's Tern service in a gRPC server with a higher `grpc.MaxRecvMsgSize`."
