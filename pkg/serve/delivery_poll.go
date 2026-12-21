package serve

import (
	"context"
	"errors"
	"fmt"

	"github.com/block/schemabot/pkg/webhook"
)

// openDeliveryPoller builds the reader of the GitHub App's delivery log and
// opens it. It runs before Start, so an App whose events another server
// already acts on ends startup before this one has claimed any work.
func (s *Server) openDeliveryPoller(ctx context.Context) (*webhook.DeliveryPoller, error) {
	if s.webhook.newDeliveryPoller == nil || s.webhook.appID == 0 {
		return nil, errors.New("reading GitHub events from the App's delivery log needs exactly one GitHub App configured with credentials, but the server has none, or several")
	}
	poller, err := s.webhook.newDeliveryPoller(s.webhook.appName, s.webhook.appID)
	if err != nil {
		return nil, fmt.Errorf("read GitHub events from the App's delivery log: %w", err)
	}
	if err := poller.Open(ctx); err != nil {
		return nil, err
	}
	return poller, nil
}
