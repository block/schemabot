package webhook

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// A delivery read from an App's delivery log skips only the signature check.
// The check that the App owns the repository still runs, so a delivery from
// one App's log about a repository another App owns is refused exactly as a
// signed webhook would be.
func TestHandlePolledDelivery_KeepsTheAppOwnershipCheck(t *testing.T) {
	h, _ := newMultiAppTestHandler(t)
	ping := func(repo string) polledDelivery {
		return polledDelivery{
			appName:    "app-a",
			appID:      1001,
			deliveryID: "polled-1",
			event:      "ping",
			payload:    []byte(`{"action":"","repository":{"full_name":"` + repo + `"}}`),
		}
	}

	assert.Equal(t, http.StatusOK, h.handlePolledDelivery(t.Context(), ping("org-a/repo-x")),
		"a delivery about a repository the App owns is handled")
	assert.Equal(t, http.StatusUnauthorized, h.handlePolledDelivery(t.Context(), ping("org-b/repo-y")),
		"a delivery about a repository another App owns is refused")
}

// A delivery read from an App's delivery log is held to the same size limit as
// a webhook request, and one over it is refused before anything parses it.
func TestHandlePolledDelivery_RefusesAPayloadOverTheWebhookLimit(t *testing.T) {
	h, _ := newMultiAppTestHandler(t)
	oversized := polledDelivery{
		appName:    "app-a",
		appID:      1001,
		deliveryID: "polled-large",
		event:      "ping",
		payload:    []byte(`{"pad":"` + strings.Repeat("a", maxWebhookBodyBytes) + `"}`),
	}

	assert.Equal(t, http.StatusRequestEntityTooLarge, h.handlePolledDelivery(t.Context(), oversized))
}
