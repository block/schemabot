package github

import (
	"net/http"
	"time"
)

// githubConnIdleBeforePing is how long a GitHub connection may go without
// receiving a frame before it is pinged, and githubConnPingTimeout how long
// the ping may go unanswered before the connection is closed.
const (
	githubConnIdleBeforePing = 15 * time.Second
	githubConnPingTimeout    = 10 * time.Second
)

// githubTransport is the HTTP transport every GitHub request the server makes
// goes out on. It is http.DefaultTransport with HTTP/2 health checks. All of a
// process's requests to api.github.com share one HTTP/2 connection, so a
// connection that dies without being closed would otherwise hang every GitHub
// request until each one times out, for as long as the operating system takes
// to give up on it. With health checks the connection is pinged when it goes
// quiet and closed when the ping goes unanswered, and the next request dials a
// new one.
var githubTransport http.RoundTripper = newGitHubTransport()

func newGitHubTransport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.HTTP2 = &http.HTTP2Config{
		SendPingTimeout: githubConnIdleBeforePing,
		PingTimeout:     githubConnPingTimeout,
	}
	return t
}
