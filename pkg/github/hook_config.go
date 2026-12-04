package github

import (
	"context"
	"fmt"

	gh "github.com/google/go-github/v86/github"
)

// WebhookURL returns where the App sends its webhooks.
func (c *Client) WebhookURL(ctx context.Context) (string, error) {
	client, err := c.jwtClient()
	if err != nil {
		return "", err
	}
	current, _, err := client.Apps.GetHookConfig(ctx)
	if err != nil {
		return "", fmt.Errorf("read the webhook URL of GitHub App %d: %w", c.appID, err)
	}
	return current.GetURL(), nil
}

// SetWebhookURL makes the App send its webhooks to webhookURL. An App has one
// webhook URL, so a server whose address changes each run, such as one behind
// a quick tunnel, points its App at itself when it starts.
func (c *Client) SetWebhookURL(ctx context.Context, webhookURL string) error {
	client, err := c.jwtClient()
	if err != nil {
		return err
	}
	if _, _, err := client.Apps.UpdateHookConfig(ctx, &gh.HookConfig{URL: new(webhookURL)}); err != nil {
		return fmt.Errorf("point the webhook of GitHub App %d at %s: %w", c.appID, webhookURL, err)
	}
	return nil
}
