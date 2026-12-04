package engine

import "fmt"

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
