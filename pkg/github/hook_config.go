package github

import (
	"context"
	"fmt"

	gh "github.com/google/go-github/v86/github"
)

// PointWebhook makes the App send its webhooks to webhookURL, and reports
// whether that changed anything. An App has one webhook URL, so a server
// whose address changes each run, such as one behind a quick tunnel, points
// its App at itself when it starts.
func (c *Client) PointWebhook(ctx context.Context, webhookURL string) (bool, error) {
	client, err := c.jwtClient()
	if err != nil {
		return false, err
	}
	current, _, err := client.Apps.GetHookConfig(ctx)
	if err != nil {
		return false, fmt.Errorf("read the webhook URL of GitHub App %d: %w", c.appID, err)
	}
	if current.GetURL() == webhookURL {
		return false, nil
	}
	if _, _, err := client.Apps.UpdateHookConfig(ctx, &gh.HookConfig{URL: new(webhookURL)}); err != nil {
		return false, fmt.Errorf("point the webhook of GitHub App %d at %s: %w", c.appID, webhookURL, err)
	}
	return true, nil
}
