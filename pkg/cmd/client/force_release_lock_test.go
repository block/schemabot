package client

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
)

// A forced release names the lock row the operator was shown, and each answer
// the server can give maps to the error the caller acts on. A 400 means the
// server cannot pin a forced release to a lock row, and the request is sent
// once, never repeated without the ID.
func TestForceReleaseLockByID(t *testing.T) {
	tests := []struct {
		name    string
		status  int
		body    any
		wantErr error
	}{
		{"released", http.StatusOK, map[string]string{"status": "released"}, nil},
		{"no lock held", http.StatusNotFound, apitypes.ErrorResponse{Error: "lock not found"}, ErrLockNotFound},
		{
			"a different lock is held", http.StatusConflict,
			apitypes.ErrorResponse{Error: "lock replaced", ErrorCode: apitypes.ErrCodeLockReplaced}, ErrLockReplaced,
		},
		{
			"an older server refuses the ID", http.StatusBadRequest,
			apitypes.ErrorResponse{Error: "id cannot be combined with force: a forced release removes whichever lock is held"},
			ErrForceReleaseByIDUnsupported,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var requests []map[string]any
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodDelete, r.Method)
				assert.Equal(t, "/api/locks", r.URL.Path)
				var body map[string]any
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				requests = append(requests, body)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tt.status)
				assert.NoError(t, json.NewEncoder(w).Encode(tt.body))
			}))
			t.Cleanup(server.Close)

			err := ForceReleaseLockByID(server.URL, "orders", "mysql", 3)
			if tt.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.wantErr)
			}
			assert.Equal(t, []map[string]any{{
				"database":      "orders",
				"database_type": "mysql",
				"force":         true,
				"id":            float64(3),
			}}, requests)
		})
	}
}

// A conflict that is not a replaced lock, and a server error, are returned as
// the server's own error rather than read as a changed lock or an old server.
func TestForceReleaseLockByIDLeavesOtherRefusalsAlone(t *testing.T) {
	for name, status := range map[string]int{"conflict without the replaced code": http.StatusConflict, "server error": http.StatusInternalServerError} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(status)
				assert.NoError(t, json.NewEncoder(w).Encode(apitypes.ErrorResponse{Error: "storage unavailable"}))
			}))
			t.Cleanup(server.Close)

			err := ForceReleaseLockByID(server.URL, "orders", "mysql", 3)
			require.Error(t, err)
			assert.NotErrorIs(t, err, ErrLockReplaced)
			assert.NotErrorIs(t, err, ErrForceReleaseByIDUnsupported)
			assert.Contains(t, err.Error(), "storage unavailable")
		})
	}
}
