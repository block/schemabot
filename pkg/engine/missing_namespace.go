package engine

import (
	"errors"
	"fmt"
)

// MissingNamespaceListed is how many of a target's namespaces a refusal of a
// missing namespace names before it counts the rest. Every refusal of one uses
// it, so the engine's answer and SchemaBot's list the same names.
const MissingNamespaceListed = 10

// MissingNamespaceError is a requested namespace the target does not have.
// Available lists the namespaces the target does have, in name order, so a
// caller can say which to ask for instead. A caller that maps namespaces, such
// as through schema overrides, rewords the refusal in its own names, since the
// engine sees only the physical ones.
type MissingNamespaceError struct {
	Namespace string
	Available []string
}

func (e *MissingNamespaceError) Error() string {
	return fmt.Sprintf("namespace %q does not exist on the target", e.Namespace)
}

// ConfigurationRefusalError marks a refusal that is the target's configuration
// to fix, not a namespace the caller can ask for instead. The cause stays in
// the chain for errors.Is and errors.As, but CallerMissingNamespace does not
// report a MissingNamespaceError behind it, since the namespaces it names are
// the engine's physical ones.
type ConfigurationRefusalError struct {
	Err error
}

func (e *ConfigurationRefusalError) Error() string { return e.Err.Error() }

func (e *ConfigurationRefusalError) Unwrap() error { return e.Err }

// CallerMissingNamespace returns the missing namespace in err's chain when the
// caller can correct it by asking for another, and false when err carries none
// or is a ConfigurationRefusalError.
func CallerMissingNamespace(err error) (*MissingNamespaceError, bool) {
	if _, configuration := errors.AsType[*ConfigurationRefusalError](err); configuration {
		return nil, false
	}
	return errors.AsType[*MissingNamespaceError](err)
}
