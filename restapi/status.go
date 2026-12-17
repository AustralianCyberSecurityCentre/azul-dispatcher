package restapi

import (
	"net/http"

	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/events/pauser"
	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/kvprovider"
	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/restapi/restapi_handlers"
	"github.com/gin-gonic/gin"
)

type StatusEvent struct {
	Type    string `json:"type"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

type StatusResponse struct {
	Statuses []StatusEvent `json:"statuses"`
}

func GetStatus(kvprov *kvprovider.KVMulti) gin.HandlerFunc {
	return func(c *gin.Context) {
		paused, err := pauser.IsPluginProcessingPaused(
			c.Request.Context(),
			kvprov,
		)

		if err != nil {
			restapi_handlers.JSONError(c, http.StatusInternalServerError, "Failed to retrieve dispatcher status", err)
			return
		}

		statuses := []StatusEvent{}

		if paused {
			statuses = append(statuses, StatusEvent{
				Type:    "plugins_paused",
				Reason:  "restore",
				Message: "Plugin processing is temporarily paused",
			})
		}

		c.JSON(http.StatusOK, StatusResponse{
			Statuses: statuses,
		})
	}
}
