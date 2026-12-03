package githubmanifest

import (
	"context"
	"fmt"
	"net/url"

	"github.com/google/go-github/v86/github"
)

// PointWebhook makes the App send its webhooks to webhookURL, and reports
// whether that changed anything. An App has one webhook URL, so a server
// that moved gets no events until its App points at the new address.
func PointWebhook(ctx context.Context, apiURL *url.URL, saved Saved, webhookURL string) (bool, error) {
	client, _, err := clientAsApp(apiURL, saved)
	if err != nil {
		return false, err
	}
	current, _, err := client.Apps.GetHookConfig(ctx)
	if err != nil {
		return false, fmt.Errorf("read the webhook URL of app %s: %w", saved.App.Slug, err)
	}
	if current.GetURL() == webhookURL {
		return false, nil
	}
	if _, _, err := client.Apps.UpdateHookConfig(ctx, &github.HookConfig{URL: new(webhookURL)}); err != nil {
		return false, fmt.Errorf("point the webhook of app %s at %s: %w", saved.App.Slug, webhookURL, err)
	}
	return true, nil
}
