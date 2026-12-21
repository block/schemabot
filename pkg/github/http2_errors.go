package github

import (
	"errors"
	"reflect"
	"slices"
	"strings"
)

// GitHub requests go out over HTTP/2 (see githubTransport). An HTTP/2 answer
// can end partway through in three ways that the transport does not report as
// an unexpected end of file:
//
//   - the server resets the stream,
//   - the server announces a shutdown (GOAWAY) and closes the connection, or
//   - the connection stops answering health-check pings and the transport
//     closes it.
//
// net/http reports each of these with an unexported error type, so they are
// recognized by message. The messages are the transport's own; the tests in
// http2_errors_test.go produce each one from a real HTTP/2 exchange, so a Go
// release that changes one fails the tests rather than silently stopping the
// retry.
const (
	// http2LostConnectionMessage is the whole message a body read returns once
	// the transport closes a connection whose health-check ping went
	// unanswered.
	http2LostConnectionMessage = "http2: client connection lost"

	// http2GoAwayClosedPrefix starts the message a body read returns when the
	// server sent GOAWAY and then closed the connection. The message continues
	// "; LastStreamID=<id>, ErrCode=<code>, debug=<text>".
	http2GoAwayClosedPrefix = "http2: server sent GOAWAY and closed the connection; "

	// http2StreamResetPrefix starts the message a body read returns when the
	// stream was reset. A reset the server sent reads
	// "stream error: stream ID <id>; <code>; received from peer"; one the
	// transport raised itself has no "received from peer" part.
	http2StreamResetPrefix = "stream error: stream ID "
	http2ResetFromPeer     = "received from peer"
)

// http2TransientErrCodes are the HTTP/2 error codes with which a server says
// it stopped serving a request for its own reasons: it refused the stream
// without processing it, cancelled it, failed internally, or is shedding load.
// A graceful shutdown carries NO_ERROR. The same request can succeed on a new
// attempt, so reads repeat it. Only REFUSED_STREAM promises the server did not
// process the request: after any other of these codes, a lost ping, or a
// shutdown, GitHub may already have applied a write, and a caller that repeats
// the write can apply it twice. The comment post is the only write that
// repeats on GitHub being unavailable, and it is documented to deliver at
// least once. The other codes say the exchange itself was malformed, which a
// retry would repeat, so they stay final.
var http2TransientErrCodes = []string{
	"NO_ERROR",
	"REFUSED_STREAM",
	"CANCEL",
	"INTERNAL_ERROR",
	"ENHANCE_YOUR_CALM",
}

// isAbortedHTTP2Answer reports whether err, or any error it wraps, says the
// HTTP/2 connection or stream carrying the answer went away for a reason a
// retry can clear.
func isAbortedHTTP2Answer(err error) bool {
	for _, e := range errorTree(err) {
		if isTransportError(e) && isAbortedHTTP2Message(e.Error()) {
			return true
		}
	}
	return false
}

func isAbortedHTTP2Message(msg string) bool {
	if msg == http2LostConnectionMessage {
		return true
	}
	if code, ok := goAwayClosedErrCode(msg); ok {
		return isTransientHTTP2ErrCode(code)
	}
	if code, ok := peerStreamResetErrCode(msg); ok {
		return isTransientHTTP2ErrCode(code)
	}
	return false
}

// isTransportError reports whether e could have come from the HTTP/2
// transport: one of net/http's own error types, or a plain message made with
// errors.New. Only those are read by message. Other error types, go-github's
// among them, build their message from fields a caller may have left unset.
func isTransportError(e error) bool {
	t := reflect.TypeOf(e)
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	pkg := t.PkgPath()
	return pkg == "errors" || pkg == "net/http" || strings.HasPrefix(pkg, "net/http/")
}

// goAwayClosedErrCode returns the error code of a GOAWAY-then-close message.
func goAwayClosedErrCode(msg string) (string, bool) {
	rest, ok := strings.CutPrefix(msg, http2GoAwayClosedPrefix)
	if !ok {
		return "", false
	}
	_, afterCode, ok := strings.Cut(rest, "ErrCode=")
	if !ok {
		return "", false
	}
	code, _, ok := strings.Cut(afterCode, ",")
	return code, ok
}

// peerStreamResetErrCode returns the error code of a stream reset the server
// sent. A reset the transport raised itself means the server broke the
// protocol, so it does not match.
func peerStreamResetErrCode(msg string) (string, bool) {
	if !strings.HasPrefix(msg, http2StreamResetPrefix) {
		return "", false
	}
	parts := strings.Split(msg, "; ")
	if len(parts) != 3 || parts[2] != http2ResetFromPeer {
		return "", false
	}
	return parts[1], true
}

func isTransientHTTP2ErrCode(code string) bool {
	return slices.Contains(http2TransientErrCodes, code)
}

// errorTree returns err and every error it wraps.
func errorTree(err error) []error {
	var tree []error
	pending := []error{err}
	for len(pending) > 0 {
		e := pending[0]
		pending = pending[1:]
		if e == nil {
			continue
		}
		tree = append(tree, e)
		if joined, ok := e.(interface{ Unwrap() []error }); ok {
			pending = append(pending, joined.Unwrap()...)
			continue
		}
		pending = append(pending, errors.Unwrap(e))
	}
	return tree
}
