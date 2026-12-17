package github

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"

	gh "github.com/google/go-github/v86/github"
)

// HookDeliveryPage is one page of the App's webhook delivery log, newest
// delivery first.
type HookDeliveryPage struct {
	Deliveries []*gh.HookDelivery
	// ETag identifies this page's content. Passing it back on the next read
	// lets GitHub answer "not modified" while the log has not changed.
	ETag string
	// NotModified reports that the log has not changed since the ETag the
	// read passed; Deliveries is empty then.
	NotModified bool
	// NextCursor reads the next, older page. It is empty on the last page.
	NextCursor string
}

// HookDeliveries reads one page of the App's webhook delivery log. GitHub
// records every delivery it attempts there, whether or not the webhook URL
// answered, so a server GitHub cannot reach can still read each event.
//
// etag, when set, makes the read conditional: GitHub answers 304 while the
// first page has not changed, which costs no rate limit. cursor reads an older
// page and is empty for the newest one.
func (c *Client) HookDeliveries(ctx context.Context, etag, cursor string) (HookDeliveryPage, error) {
	client, err := c.jwtClient()
	if err != nil {
		return HookDeliveryPage{}, err
	}
	query := url.Values{"per_page": {"100"}}
	if cursor != "" {
		query.Set("cursor", cursor)
	}
	path := "app/hook/deliveries?" + query.Encode()
	req, err := client.NewRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return HookDeliveryPage{}, fmt.Errorf("build the delivery log request for GitHub App %d: %w", c.appID, err)
	}
	if etag != "" {
		req.Header.Set("If-None-Match", etag)
	}
	var deliveries []*gh.HookDelivery
	resp, err := client.Do(req, &deliveries)
	if resp != nil && resp.StatusCode == http.StatusNotModified {
		return HookDeliveryPage{ETag: etag, NotModified: true}, nil
	}
	if err != nil {
		return HookDeliveryPage{}, fmt.Errorf("read the webhook delivery log of GitHub App %d: %w", c.appID, err)
	}
	return HookDeliveryPage{
		Deliveries: deliveries,
		ETag:       resp.Header.Get("ETag"),
		NextCursor: resp.Cursor,
	}, nil
}

// ErrDeliveryNotRecorded means the delivery log holds no request for a
// delivery, so reading it again returns the same nothing.
var ErrDeliveryNotRecorded = errors.New("the delivery log holds no recorded request for it")

// HookDelivery reads one delivery from the App's webhook delivery log,
// including the headers and payload GitHub sent.
func (c *Client) HookDelivery(ctx context.Context, deliveryID int64) (*gh.HookDelivery, error) {
	client, err := c.jwtClient()
	if err != nil {
		return nil, err
	}
	delivery, _, err := client.Apps.GetHookDelivery(ctx, deliveryID)
	if err != nil {
		return nil, fmt.Errorf("read delivery %d from the webhook delivery log of GitHub App %d: %w", deliveryID, c.appID, err)
	}
	if delivery == nil || delivery.Request == nil || delivery.Request.RawPayload == nil {
		return nil, fmt.Errorf("delivery %d in the webhook delivery log of GitHub App %d: %w", deliveryID, c.appID, ErrDeliveryNotRecorded)
	}
	return delivery, nil
}
