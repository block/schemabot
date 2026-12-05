package tern

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/engine"
)

// A refusal of a namespace the target does not have crosses the data plane
// boundary as FailedPrecondition, the code every refusal of a pull uses, with
// an ErrorInfo detail that names the namespace and the ones the target has.
// The detail is what lets the control plane answer with the namespaces to ask
// for instead of only the refusal's text. A peer that does not read it still
// gets the same status code and message.
const (
	missingNamespaceErrorDomain = "tern.schemabot"
	missingNamespaceErrorReason = "NAMESPACE_NOT_FOUND"
	missingNamespaceKey         = "namespace"
	availableNamespacesKey      = "available_namespaces"
)

// missingNamespaceStatusError builds the status a data plane answers a pull of
// a missing namespace with, carrying text as the status message.
func missingNamespaceStatusError(missing *engine.MissingNamespaceError, text string) error {
	available, err := json.Marshal(missing.Available)
	if err != nil {
		// A list of strings always marshals, so this is a defect rather than a
		// condition to degrade around. The refusal still carries its message.
		slog.Error("encode the namespaces a pull refusal names; the refusal will not carry them",
			"namespace", missing.Namespace, "error", err)
		return status.Error(codes.FailedPrecondition, text)
	}
	st, err := status.New(codes.FailedPrecondition, text).WithDetails(&errdetails.ErrorInfo{
		Domain: missingNamespaceErrorDomain,
		Reason: missingNamespaceErrorReason,
		Metadata: map[string]string{
			missingNamespaceKey:    missing.Namespace,
			availableNamespacesKey: string(available),
		},
	})
	if err != nil {
		slog.Error("attach the namespaces a pull refusal names to its status; the refusal will not carry them",
			"namespace", missing.Namespace, "error", err)
		return status.Error(codes.FailedPrecondition, text)
	}
	return st.Err()
}

// missingNamespaceFromStatus reads the missing namespace a data plane's
// refusal of a pull names. It reports false for any other error, including a
// refusal from a data plane that does not send the detail.
func missingNamespaceFromStatus(err error) (*engine.MissingNamespaceError, bool) {
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.FailedPrecondition {
		return nil, false
	}
	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if !ok || info.GetDomain() != missingNamespaceErrorDomain || info.GetReason() != missingNamespaceErrorReason {
			continue
		}
		missing := &engine.MissingNamespaceError{Namespace: info.GetMetadata()[missingNamespaceKey]}
		if encoded := info.GetMetadata()[availableNamespacesKey]; encoded != "" {
			if err := json.Unmarshal([]byte(encoded), &missing.Available); err != nil {
				slog.Warn("a data plane's missing namespace refusal carries a namespace list this client cannot read; the answer will not name them",
					"namespace", missing.Namespace, "error", errors.Join(fmt.Errorf("decode %s", availableNamespacesKey), err))
				missing.Available = nil
			}
		}
		return missing, true
	}
	return nil, false
}
