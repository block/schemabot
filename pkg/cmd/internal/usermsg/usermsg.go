// Package usermsg is how an error the CLI returns says what the operator reads.
// An error that implements Messager carries a message SchemaBot wrote, and the
// CLI's top-level printer shows that message alone, so the wrap prefixes
// added above it on the way up the call stack never reach the terminal.
package usermsg

import (
	"errors"
	"strings"
)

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
// does, or the one that does declines, and the caller prints err as it is.
func Of(err error) (string, bool) {
	var messager Messager
	if err == nil || !errors.As(err, &messager) {
		return "", false
	}
	message := messager.UserMessage()
	return message, message != ""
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
