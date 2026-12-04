package apitypes

// CancelDeclineMetadataKey is the progress metadata key an engine sets while
// a cancel sent now would be declined: the running step cannot be
// interrupted and ends on its own. Its value is the reason the engine would
// give, the same text a declined cancel reports. The key is absent while a
// cancel can act, and on engines that never decline one. It describes the
// step at the time of the poll, so the cancel itself stays the authority:
// the engine still decides when the request arrives.
const CancelDeclineMetadataKey = "cancel_decline"
