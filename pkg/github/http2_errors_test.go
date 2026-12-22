package github

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

const (
	pullRequestAnswer        = `{"number":1,"state":"closed","head":{"sha":"abc123","ref":"topic"},"base":{"ref":"main","repo":{"default_branch":"main"}}}`
	partialPullRequestAnswer = `{"number":1,"state":`
)

// http2Cutoff ends the first answer partway through, after the response
// headers and the start of the body have been sent.
type http2Cutoff struct {
	name string
	// cut runs on the first answer's stream once its partial body is sent.
	// It returns errHangUp to have the server close the connection.
	cut func(fr *http2.Framer, streamID uint32) error
	// stopAnswering leaves the connection open but unanswered, pings included,
	// once the partial body is sent.
	stopAnswering bool
	// retried is whether the read should try again and succeed.
	retried bool
}

// errHangUp asks the test server to close the connection.
var errHangUp = errors.New("close the connection")

func resetStream(code http2.ErrCode) func(*http2.Framer, uint32) error {
	return func(fr *http2.Framer, streamID uint32) error {
		return fr.WriteRSTStream(streamID, code)
	}
}

func goAwayAndClose(code http2.ErrCode) func(*http2.Framer, uint32) error {
	return func(fr *http2.Framer, streamID uint32) error {
		if err := fr.WriteGoAway(streamID, code, nil); err != nil {
			return err
		}
		return errHangUp
	}
}

// A pull request read goes out over HTTP/2 and the server ends the answer
// partway through. When the server says it stopped for its own reasons (it
// refused or cancelled the stream, failed internally, shed load, or shut down
// gracefully), or the connection stops answering health-check pings, the read
// tries again and gets the whole answer. When the server says the exchange was
// malformed, the read fails at once and is not reported as GitHub being
// unavailable.
func TestFetchPullRequestOverHTTP2RetriesAnAbortedAnswer(t *testing.T) {
	t.Cleanup(SetUnavailableReadRetryDelayForTest(time.Millisecond))
	for _, tc := range []http2Cutoff{
		{name: "stream refused", cut: resetStream(http2.ErrCodeRefusedStream), retried: true},
		{name: "stream cancelled", cut: resetStream(http2.ErrCodeCancel), retried: true},
		{name: "stream reset after an internal error", cut: resetStream(http2.ErrCodeInternal), retried: true},
		{name: "stream reset to shed load", cut: resetStream(http2.ErrCodeEnhanceYourCalm), retried: true},
		{name: "stream reset with no error", cut: resetStream(http2.ErrCodeNo), retried: true},
		{name: "stream reset for a protocol error", cut: resetStream(http2.ErrCodeProtocol)},
		{name: "graceful shutdown then close", cut: goAwayAndClose(http2.ErrCodeNo), retried: true},
		{name: "shutdown for an internal error then close", cut: goAwayAndClose(http2.ErrCodeInternal), retried: true},
		{name: "shutdown for a protocol error then close", cut: goAwayAndClose(http2.ErrCodeProtocol)},
		{name: "connection stops answering pings", stopAnswering: true, retried: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			serverURL, reads := startHTTP2PullRequestServer(t, tc)
			ic := NewInstallationClient(newHTTP2TestGitHubClient(t, serverURL), slog.New(slog.NewTextHandler(io.Discard, nil)))

			info, err := ic.FetchPullRequest(t.Context(), "octocat/hello-world", 1)

			if tc.retried {
				require.NoError(t, err)
				assert.Equal(t, "abc123", info.HeadSHA)
				assert.Equal(t, int32(2), reads.Load())
				return
			}
			require.ErrorContains(t, err, "PROTOCOL_ERROR")
			assert.NotErrorIs(t, err, ErrGitHubUnavailable)
			assert.Equal(t, int32(1), reads.Load())
		})
	}
}

// newHTTP2TestGitHubClient builds a client on the server's own GitHub
// transport, speaking HTTP/2 without TLS so the test server can write raw
// frames, with health-check pings short enough for a test to see one go
// unanswered. The request timeout bounds a read whose connection is never
// closed.
func newHTTP2TestGitHubClient(t *testing.T, serverURL string) *gh.Client {
	t.Helper()
	transport := newGitHubTransport()
	transport.Protocols = new(http.Protocols)
	transport.Protocols.SetUnencryptedHTTP2(true)
	transport.HTTP2.SendPingTimeout = 50 * time.Millisecond
	transport.HTTP2.PingTimeout = 50 * time.Millisecond
	httpClient := &http.Client{Transport: newGitHubRateLimitTransport(transport), Timeout: 10 * time.Second}
	return newGitHubClient(t, gh.WithHTTPClient(httpClient), gh.WithDisableRateLimitCheck(), gh.WithURLs(new(serverURL+"/"), nil))
}

// startHTTP2PullRequestServer serves pull request reads over unencrypted
// HTTP/2, writing frames directly so it can end an answer in ways net/http's
// server never does. The first read is cut off as tc describes; every later
// read gets the whole answer. It returns the server URL and the read count.
func startHTTP2PullRequestServer(t *testing.T, tc http2Cutoff) (string, *atomic.Int32) {
	t.Helper()
	ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var reads atomic.Int32
	var wg sync.WaitGroup
	var mu sync.Mutex
	open := map[net.Conn]struct{}{}
	t.Cleanup(func() {
		utils.CloseAndLog(ln)
		// Unblock every connection still being served; each one's goroutine
		// closes it on the way out.
		mu.Lock()
		for conn := range open {
			assert.NoError(t, conn.SetReadDeadline(time.Now()))
		}
		mu.Unlock()
		wg.Wait()
	})
	wg.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			open[conn] = struct{}{}
			mu.Unlock()
			wg.Go(func() {
				defer func() {
					mu.Lock()
					delete(open, conn)
					mu.Unlock()
					utils.CloseAndLog(conn)
				}()
				serveHTTP2PullRequests(t, conn, tc, &reads)
			})
		}
	})
	return "http://" + ln.Addr().String(), &reads
}

// http2PullRequestConn is one client connection to the test server.
type http2PullRequestConn struct {
	fr          *http2.Framer
	headerBlock bytes.Buffer
	encoder     *hpack.Encoder
	tc          http2Cutoff
	reads       *atomic.Int32
	// silent is set once the connection stops answering.
	silent bool
}

func serveHTTP2PullRequests(t *testing.T, conn net.Conn, tc http2Cutoff, reads *atomic.Int32) {
	preface := make([]byte, len(http2.ClientPreface))
	if _, err := io.ReadFull(conn, preface); err != nil {
		return
	}
	c := &http2PullRequestConn{fr: http2.NewFramer(conn, conn), tc: tc, reads: reads}
	c.encoder = hpack.NewEncoder(&c.headerBlock)
	if !assert.NoError(t, c.fr.WriteSettings()) {
		return
	}
	for {
		frame, err := c.fr.ReadFrame()
		if err != nil {
			return
		}
		if err := c.handle(frame); err != nil {
			if !errors.Is(err, errHangUp) {
				assert.NoError(t, err)
			}
			return
		}
	}
}

func (c *http2PullRequestConn) handle(frame http2.Frame) error {
	if c.silent {
		return nil
	}
	switch f := frame.(type) {
	case *http2.SettingsFrame:
		if f.IsAck() {
			return nil
		}
		return c.fr.WriteSettingsAck()
	case *http2.PingFrame:
		if f.IsAck() {
			return nil
		}
		return c.fr.WritePing(true, f.Data)
	case *http2.HeadersFrame:
		return c.answer(f.StreamID)
	}
	return nil
}

// answer sends the whole pull request on every read but the first, which it
// cuts off as the test case describes.
func (c *http2PullRequestConn) answer(streamID uint32) error {
	if err := c.writeResponseHeaders(streamID); err != nil {
		return err
	}
	if c.reads.Add(1) > 1 {
		return c.fr.WriteData(streamID, true, []byte(pullRequestAnswer))
	}
	if err := c.fr.WriteData(streamID, false, []byte(partialPullRequestAnswer)); err != nil {
		return err
	}
	if c.tc.stopAnswering {
		c.silent = true
		return nil
	}
	return c.tc.cut(c.fr, streamID)
}

func (c *http2PullRequestConn) writeResponseHeaders(streamID uint32) error {
	c.headerBlock.Reset()
	for _, field := range []hpack.HeaderField{
		{Name: ":status", Value: "200"},
		{Name: "content-type", Value: "application/json"},
	} {
		if err := c.encoder.WriteField(field); err != nil {
			return err
		}
	}
	return c.fr.WriteHeaders(http2.HeadersFrameParam{StreamID: streamID, BlockFragment: c.headerBlock.Bytes(), EndHeaders: true})
}
