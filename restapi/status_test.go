package restapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/events/pauser"
	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/kvprovider"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestGetStatus(t *testing.T) {
	gin.SetMode(gin.TestMode)

	tests := []struct {
		name             string
		pauseTime        time.Time
		setPause         bool
		expectedStatuses []StatusEvent
	}{
		{
			name:             "No pause",
			expectedStatuses: []StatusEvent{},
		},
		{
			name:      "Active pause",
			setPause:  true,
			pauseTime: time.Now(),
			expectedStatuses: []StatusEvent{
				{
					Type:    "plugins_paused",
					Reason:  "restore",
					Message: "Plugin processing is temporarily paused",
				},
			},
		},
		{
			name:             "Expired pause",
			setPause:         true,
			pauseTime:        time.Now().Add(-11 * time.Minute),
			expectedStatuses: []StatusEvent{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Initialise an isolated in-memory provider.
			// Replace this constructor with the repository's
			// existing memory provider setup.
			kvprov, err := kvprovider.NewMemoryProviders()
			require.NoError(t, err)

			if tt.setPause {
				err := kvprov.PausePluginProcessingStartTime.Set(
					context.Background(),
					pauser.PAUSE_PLUGIN_FLAG_KEY,
					tt.pauseTime,
					30*time.Minute,
				)
				require.NoError(t, err)
			}

			router := gin.New()
			router.GET("/status", GetStatus(kvprov))

			req := httptest.NewRequest(http.MethodGet, "/status", nil)
			rec := httptest.NewRecorder()

			router.ServeHTTP(rec, req)

			require.Equal(t, http.StatusOK, rec.Code)

			var response StatusResponse
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &response))
			require.Equal(t, tt.expectedStatuses, response.Statuses)
		})
	}
}
