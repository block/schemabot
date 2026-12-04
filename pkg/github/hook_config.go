package github

import (
	"context"
	"fmt"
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
