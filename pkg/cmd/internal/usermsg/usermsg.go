// Package usermsg is how an error the CLI returns says what the operator reads.
// An error that implements Messager carries a message SchemaBot wrote, and the
// CLI's top-level printer shows that message alone, so the wrap prefixes
// added above it on the way up the call stack never reach the terminal.
package usermsg

import "strings"

// Messager is implemented by an error whose message SchemaBot wrote for the
// operator: complete sentences that end in the next action (UX-4). An error
// must never implement it over text SchemaBot did not author, such as a dial
// failure or an engine's output (AV-8). Returning "" declines: the error has
// nothing of its own to say, and the printer shows the whole chain as it is.
//
// Every implementer is listed in the registry in
// pkg/cmd/commands/user_message_test.go, which holds each message to the shape
// UX-4 asks for; a type missing from that registry fails the test.
type Messager interface {
	UserMessage() string
}

// Of returns the message of the outermost error in err's chain that
// implements Messager. The second result is false when no error in the chain
// does, when the one that does declines, or when a joined error with more than
// one member sits above it. A join is several failures reported together, such
// as a refusal and the failure of the clean-up that followed it, and one
// member's message would hide the others, so the caller prints err as it is.
func Of(err error) (string, bool) {
	for err != nil {
		if messager, ok := err.(Messager); ok {
			message := messager.UserMessage()
			return message, message != ""
		}
		inner := wrappedErrors(err)
		if len(inner) != 1 {
			return "", false
		}
		err = inner[0]
	}
	return "", false
}

// wrappedErrors returns the errors err wraps: none for an error that wraps
// nothing, one for a plain wrap, and every member of a join.
func wrappedErrors(err error) []error {
	switch wrapper := any(err).(type) {
	case interface{ Unwrap() error }:
		return []error{wrapper.Unwrap()}
	case interface{ Unwrap() []error }:
		return wrapper.Unwrap()
	}
	return nil
}

// EndSentence returns s with trailing white space removed and a full stop
// added when it does not already end a sentence, so a message built from a
// clause reads as one.
func EndSentence(s string) string {
	s = strings.TrimRight(s, " \t\r\n")
	if s == "" {
		return ""
	}
	switch s[len(s)-1] {
	case '.', '!', '?':
		return s
	}
	return s + "."
}
